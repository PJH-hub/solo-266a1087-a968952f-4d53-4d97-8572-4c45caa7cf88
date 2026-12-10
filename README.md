# 录波派单与队列切流服务（双活版）

变电站采集端持续上报故障录波单，解算端按租期领单并回填跳闸等级；运维可在
**不停写、不丢在途单** 的前提下把派单流量从旧消息队列切到新队列。派单服务已
扩为 **8000 / 8001 两个双活容器**，两端共享同一个数据库与同一对 Redis 队列，
切流状态以数据库为唯一事实源，任何一端发起切流都不会再出现"双端队列分裂、
另一端续写旧队列"。

## 组成（6 个独立容器，`docker compose up` 一键启动）

| 容器 / 服务 | 镜像 | 角色 |
|---|---|---|
| `gsb-db` (`db`) | `postgres:16-alpine`（`max_connections=200`） | 订单与**队列指针/切流状态**的唯一事实源 |
| `gsb-mq-old` (`mq-old`) | `redis:7-alpine` | 旧消息队列（初始当前队列） |
| `gsb-mq-new` (`mq-new`) | `redis:7-alpine` | 新消息队列（切流目标） |
| `gsb-dispatch-8000` (`dispatch-a`) | 自建 `dispatch/`（`gsb-dispatch:latest`） | 派单 HTTP 端 A，宿主 `8000→容器8000`，gunicorn 1 进程 128 线程 |
| `gsb-dispatch-8001` (`dispatch-b`) | 同一镜像 | 派单 HTTP 端 B，宿主 `8001→容器8000`，配置与 A 完全一致 |
| `gsb-stress` (`stress`) | 自建 `stress/` | 并发压测/验收端，同时打两个派单端，跑完打印 `RESULT: PASS` |

所有运行时依赖都在 Compose 网络内，不访问任何外部服务；两个自建镜像只在构建
时安装 `requirements.txt` 与 `docker-cli`。无命名卷，`docker compose down` 即
重置全部状态。

## 双活一致性与切流协议

- `queue_meta` 单行表保存 `current_queue`（`old/new`）与切流状态
  （`idle/in_progress/completed`）。**指针先在数据库里翻转并提交**，此后
  两个派单容器的上报、超时重派都按新指针入新队列。
- 每个派单进程内有一个 **20ms 刷新一次的指针缓存线程**，热路径（上报入队、
  sweeper 重推）只读缓存、不打数据库；发起切流的一端会立即把本地缓存置为
  目标队列，其余端最迟 ~20ms 收敛。
- `POST /cutover` 用 PostgreSQL **咨询锁 `pg_try_advisory_lock`** 做跨容器
  选主：
  - 已在目标队列且 `completed` → 两端重复调用都 **200 幂等**；
  - 已有切流在 `in_progress` → 并发调用 **409 `cutover_in_progress`**；
  - 当选 leader：先 `UPDATE queue_meta` 翻转指针并置 `in_progress`，再用
    **`RPOP key 500` 原子批量从旧队列取消息、pipeline `LPUSH` 到新队列**，
    连续 4 轮空（每轮间隔 15ms）收敛可能被尚未刷新的对端缓存迟到写入旧队列
    的消息，最后写 `completed` 与 `duration_ms` 并释放咨询锁。5000+ 积压
    实测切流服务端耗时约 70–320ms（要求 < 1000ms）。
  - 目标 Redis 不可达 → `502` 且指针/状态不变。
- 领单长轮询按 **250ms 切片** `BRPOP`：切流翻转后，挂在旧队列上的领单最多
  一个切片 + 指针刷新周期就改听新队列，因此"切前挂起的领单"能在剩余等待期
  内领走新队列来单。
- gunicorn `--threads 128`：40 路等待领单各自占用一个线程阻塞在 Redis 上，
  同端的 `/report`、`/status`、`/ack` 仍立即拿到线程（实测 40 路等待时
  上报/查状态 1–11ms，远低于 0.5s 上限），不会再出现线程池被长轮询占满、
  短租约回执被拖到过期误报 409。
- 数据库仍是状态源、Redis 只是派单通道：队列里只放派单号；租期超时由每个
  派单进程的 sweeper（100ms 一拍，条件 `UPDATE ... RETURNING` 跨进程原子）
  置回 `PENDING` 并批量重推**当时的当前队列**；领单另有
  `FOR UPDATE SKIP LOCKED` 的 DB 兜底扫描，任何"库里 PENDING 但队列消息
  缺失/陈旧"的单子都不会卡死。旧队列容器停掉后，在途与积压单照样经新队列/
  DB 兜底结单。

## API（契约不变，仅新增两个无害字段）

两个端口、两个容器的路由完全一致：

- `POST /report` `{station_id, rec_seq, channel, peak_mv}`
  - 新单 → `200 {dispatch_no:"DSP%08d", duplicated:false, status:"PENDING", instance}`；
    派单号由共享 PostgreSQL 序列 `dispatch_seq` 分配，双端绝不碰撞；
  - 同站同序号、参数原样 → `200 {dispatch_no, duplicated:true}` 返回原号；
  - 同站同序号、参数不同 → `409 conflict`。
- `POST /claim` `{lease_ms, wait_ms?}` → `200 {dispatch_no, ..., lease_token,
  lease_ms, lease_remaining_ms（新增，服务端按 DB 租期计算的剩余毫秒）,
  lease_expires_at, instance}`；无单等待超时 → `404 no_order_available`。
- `POST /ack` `{dispatch_no, lease_token, trip_level}`：凭据有效且未过期 →
  `200 {ok:true, status:"DONE", trip_level}`；旧/过期凭据 → `409
  stale_or_expired_token`，不改任何状态。
- `POST /cutover` `{target:"new"}`：如上协议；并发排空期 → `409`，完成后
  重复/双端调用 → `200`。
- `GET /status`：`current_queue`、`instance`、`cutover`（state/from/to/
  started_at/completed_at/duration_ms/drained/cutover_seq）、两队列深度
  （队列容器停掉后为 `null`）、各状态单数。
- `GET /reconcile`：当前队列、切流信息与**每单**派单号/站号/序号/通道/峰值/
  状态/跳闸等级，供双端对账。
- `GET /health`：`{ok, current_queue, instance}`。

## 压测端流程（`stress/stress.py`）

压测端通过 `DISPATCH_URLS=http://dispatch-a:8000,http://dispatch-b:8000`
轮询打两个端，支持三种场景（`SCENARIO` 环境变量）：

- `micro`：
  1. **延迟闸门**：在 A 端无单时挂 **40 路 `wait_ms=3000`** 领单；等待就位后
     并发向 **同一端** 发 `/report` 与 `/status`，断言两者均在 **0.5s** 内
     返回；恰好一路等待领到该单（`lease_ms=2000`，回执时余租 ≥ 300ms），
     立即 `/ack` 必须 200 结单；其余 39 路必须 404。
  2. **跨切流等待**：10 路领单（`wait_ms=4000`）在切前挂在 A 端；从 **B 端**
     发起切流；完成后向 A 端上报新单（进新队列），断言挂起的领单在剩余等待
     期内领走该新单并正常回执。
- `big`（默认主验收）：
  1. 先跑上面的 40 路延迟闸门；
  2. 16 个上报线程（Compose 默认；sim 里 8）双端并发上报 **6000** 单，夹杂
     25% 原样重发与 15% 冲突参数，轮询 `/status` 直到**旧队列深度 ≥ 5000**；
  3. 40 个工作线程双端持续**上报/重发/领单/回执**，并故意让 ~20% 租期过期以
     触发 sweeper 重派；
  4. 6 路同步切流突发 + 2 个高频切流轮询线程同时打两端：断言排空期间出现
     **409 `cutover_in_progress`**、所有响应只可能是 200/409、至少一个 200、
     服务端 `duration_ms < 1000`、合法请求零失败、派单号无碰撞；完成后对
     A、B 各再调一次 `/cutover`，均 **200**；
  5. 轮询两端 `/status`：`current_queue`/切流字段/旧深度完全一致，切流耗时
     < 1s，旧深度为 **0** 并在 **3s 观察窗**内持续为 0；
  6. 持有 4 张 `lease_ms=3000` 的单跨停旧队列；经挂载的 docker.sock 执行
     `docker stop gsb-mq-old`（本地 sim 用文件信号由 runner 杀死假旧队列），
     两端 `/status` 的旧深度变为 `null`；
  7. 等全部单子 DONE（含积压与超时在途重派），把所有记录过的旧令牌逐一回执，
     必须全部 **409**；
  8. 分别从 **A、B** 调 `/reconcile`，逐单比对压测端确认的回执（站号/序号/
     参数/派单号/状态/跳闸等级），且两端账本 JSON 完全一致。
- `all`（Compose 中 `SCENARIO=all`）：先跑 `micro`，再通过 docker.sock
  `docker exec gsb-db psql ... TRUNCATE/重置 queue_meta` 与
  `docker exec gsb-mq-old/mq-new redis-cli FLUSHALL` 把栈重置回初始态，然后
  跑 `big`；任一子场景失败则容器以非 0 退出，末尾打印 `RESULT: PASS`。

## 运行

```bash
docker compose up --build          # 前台起栈；压测端自动跑 SCENARIO=all
docker logs -f gsb-stress         # 观察验收过程
# 宿主也可直接探两个双活端： http://localhost:8000/health 与 http://localhost:8001/health
docker compose down               # 清理（无卷，状态全重置）
```

压测端关键环境变量（`docker-compose.yml` 已给默认值）：

| 变量 | 默认 | 说明 |
|---|---|---|
| `DISPATCH_URLS` | `http://dispatch-a:8000,http://dispatch-b:8000` | 两个双活端 |
| `SCENARIO` | `all` | `micro` / `big` / `all` |
| `NUM_ORDERS` | `6000` | big 场景上报单数（旧队列深度阈值另算） |
| `MIN_OLD_DEPTH` | `5000` | 触发切流前旧队列必须达到的深度 |
| `WORKERS` / `REPORT_WORKERS` | `40` / `16` | 领结单线程数 / 上报线程数 |
| `CUT_BURST` | `6` | 同步切流突发并发数 |
| `STOP_OLD_MQ` | `1` | `1`=docker stop；`0`=跳过；`file:<path>`=写信号文件 |
| `DOCKER_RESET` | `1` | `all` 场景两阶段间是否经 docker.sock 重置栈 |
| `SEED` | `20261210` | 随机序列种子（每轮 run_base 也由种子决定） |
| `GLOBAL_DEADLINE_S` | `300` | 全部结单的等待上限 |
| `LATENCY_LIMIT_S` | `0.5` | 40 路等待下同端上报/查状态延迟上限 |
| `CUTOVER_MAX_MS` | `1000` | 服务端切流耗时上限 |

派单容器可调：`GUNICORN_THREADS`（默认 128）、`DB_POOL_MAX`（Compose 给
48）、`POINTER_REFRESH_MS`（20）、`CLAIM_POLL_MS`（250）、
`SWEEP_INTERVAL_MS`（100）、`DRAIN_BATCH`（500）。

## 本地无 Docker 验证

`tests/sim/` 用标准库假件（flask/redis/psycopg2 的语义等价实现，含队列
pipeline、`RPOP count`、PG 咨询锁与 `queue_meta`）把**真实的**
`dispatch/app.py` 起在**两个真实 HTTP 端口**（18000/18001，共享同一套假
DB/Redis，等价两个双活容器），再以子进程运行**真实的** `stress/stress.py`
依次跑 `micro` 与 `big`（两场景间重置假库/假队列），big 用文件信号让
runner 把假旧队列"停掉"：

```bash
python3 tests/sim/run_sim.py          # 两个场景都 PASS 才退出 0
# 可调规模/并发/种子：
SIM_SEED=7 SIM_ORDERS=5400 SIM_WORKERS=40 SIM_REPORT_WORKERS=16 \
  python3 tests/sim/run_sim.py
```

已在本机用真实 PostgreSQL 15 + Redis 7.2 + gunicorn（128 线程 × 两端）按
Compose 同款环境跑通：micro（40 路等待延迟闸门 + 跨切流领取）与 big
（6000 单、旧深度 5005、切流 276ms、14 次并发 409、停旧 Redis 后
6001/6001 结单、1464 旧令牌全 409、双端对账一致）均 `RESULT: PASS`、
零服务端 traceback。
