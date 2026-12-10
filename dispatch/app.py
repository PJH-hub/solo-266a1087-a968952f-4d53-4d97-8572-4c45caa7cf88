"""
Fault-recorder dispatch service (录波派单服务) — active-active edition.

Two identical containers (ports 8000 / 8001 in the compose stack) serve the
same API contract. The queue pointer and cutover state live in PostgreSQL
(the single source of truth); each process keeps a 20ms-refreshed local cache
of the pointer so the hot report/claim path never blocks on state coordination.

Responsibilities (contract unchanged):
  - /report    : ingest fault records. New -> unique DSP%08d and push to the
                 *current* queue; same station+seq + same params -> original
                 number (duplicated:true); same key + different params -> 409.
  - /claim     : lease an order for lease_ms; one-time lease_token. Long-polls
                 the current queue in short slices so a cutover flips the
                 queue a parked claim waits on within ~one slice.
  - /ack       : valid unexpired token closes the order; anything else -> 409
                 and never mutates state.
  - /cutover   : old -> new, cluster-wide serialized via a Postgres advisory
                 lock. The pointer is flipped in the shared row FIRST (so all
                 containers route new writes to the new queue), then the source
                 queue is drained in atomic RPOP-count batches into the target.
                 Concurrent callers while draining get 409; repeated calls
                 after completion get 200 (idempotent).
  - /status, /reconcile, /health.

The lease sweeper runs one thread per process; its conditional UPDATE is
atomic across processes, so expired leases are returned to exactly one
sweeper and re-pushed to the then-current queue. The DB claim scan
(FOR UPDATE SKIP LOCKED) is the safety net for any queue message that is
missing or stale.
"""

import os
import socket
import threading
import time
import uuid
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras
import redis
from flask import Flask, jsonify, request
from psycopg2 import pool

DB_DSN = os.environ.get("DB_DSN", "postgresql://postgres:postgres@localhost:5432/dispatch")
REDIS_OLD_URL = os.environ.get("REDIS_OLD_URL", "redis://localhost:6390/0")
REDIS_NEW_URL = os.environ.get("REDIS_NEW_URL", "redis://localhost:6391/0")
SWEEP_INTERVAL = float(os.environ.get("SWEEP_INTERVAL_MS", "100")) / 1000.0
POINTER_REFRESH_S = float(os.environ.get("POINTER_REFRESH_MS", "20")) / 1000.0
CLAIM_POLL_S = float(os.environ.get("CLAIM_POLL_MS", "250")) / 1000.0
DRAIN_BATCH = int(os.environ.get("DRAIN_BATCH", "500"))
DRAIN_SETTLE_ROUNDS = int(os.environ.get("DRAIN_SETTLE_ROUNDS", "4"))
DRAIN_SETTLE_S = float(os.environ.get("DRAIN_SETTLE_MS", "15")) / 1000.0
DB_POOL_MAX = int(os.environ.get("DB_POOL_MAX", "96"))
INSTANCE_ID = os.environ.get("DISPATCH_INSTANCE", socket.gethostname())
QUEUE_KEY = os.environ.get("QUEUE_KEY", "dispatch:orders")

# Cluster-wide cutover mutex (bigint advisory key, fixed for the service).
CUTOVER_LOCK_KEY = 872349105

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    id BIGSERIAL PRIMARY KEY,
    dispatch_no TEXT NOT NULL UNIQUE,
    station_id TEXT NOT NULL,
    rec_seq BIGINT NOT NULL,
    channel TEXT NOT NULL,
    peak_mv DOUBLE PRECISION NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    trip_level INTEGER,
    lease_token TEXT,
    lease_expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_station_seq UNIQUE (station_id, rec_seq)
);
CREATE SEQUENCE IF NOT EXISTS dispatch_seq;
CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
CREATE TABLE IF NOT EXISTS queue_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    current_queue TEXT NOT NULL DEFAULT 'old',
    cutover_state TEXT NOT NULL DEFAULT 'idle',
    from_queue TEXT,
    to_queue TEXT,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    duration_ms DOUBLE PRECISION,
    drained BIGINT NOT NULL DEFAULT 0,
    cutover_seq BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO queue_meta (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
"""

META_COLS = (
    "id, current_queue, cutover_state, from_queue, to_queue, "
    "started_at, completed_at, duration_ms, drained, cutover_seq, updated_at"
)

app = Flask(__name__)


# ---------------------------------------------------------------------------
# infrastructure
# ---------------------------------------------------------------------------

def wait_for_db():
    for _ in range(120):
        try:
            conn = psycopg2.connect(DB_DSN)
            conn.close()
            return
        except psycopg2.OperationalError:
            time.sleep(0.5)
    raise RuntimeError("database not reachable")


wait_for_db()
dbpool = pool.ThreadedConnectionPool(2, DB_POOL_MAX, dsn=DB_DSN)


def init_db():
    conn = dbpool.getconn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(SCHEMA)
    finally:
        dbpool.putconn(conn)


init_db()


def make_redis(url):
    return redis.Redis.from_url(
        url,
        decode_responses=True,
        socket_timeout=2.0,
        socket_connect_timeout=2.0,
    )


QUEUES = {"old": make_redis(REDIS_OLD_URL), "new": make_redis(REDIS_NEW_URL)}


# ---------------------------------------------------------------------------
# shared queue pointer (Postgres is the source of truth; local cache is hot)
# ---------------------------------------------------------------------------

_pointer_lock = threading.Lock()
_pointer = {"current": "old"}


def current_queue_name():
    with _pointer_lock:
        return _pointer["current"]


def set_local_pointer(name):
    with _pointer_lock:
        _pointer["current"] = name


def load_meta(cur):
    cur.execute("SELECT " + META_COLS + " FROM queue_meta WHERE id = 1")
    return cur.fetchone()


def meta_public(m):
    if not m:
        return None

    def iso(v):
        return v.isoformat() if isinstance(v, datetime) else v

    return {
        "state": m["cutover_state"],
        "from": m["from_queue"],
        "to": m["to_queue"],
        "started_at": iso(m["started_at"]),
        "completed_at": iso(m["completed_at"]),
        "duration_ms": m["duration_ms"],
        "drained": m["drained"],
        "cutover_seq": m["cutover_seq"],
    }


def read_meta_now():
    conn = dbpool.getconn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            return load_meta(cur)
    finally:
        dbpool.putconn(conn)


def pointer_refresher():
    """Keep the hot pointer cache within POINTER_REFRESH_S of the DB row."""
    while True:
        try:
            m = read_meta_now()
            if m is not None and m["current_queue"] in QUEUES:
                set_local_pointer(m["current_queue"])
        except Exception as exc:  # never die; last known pointer keeps working
            app.logger.warning("pointer refresh error: %s", exc)
        time.sleep(POINTER_REFRESH_S)


threading.Thread(target=pointer_refresher, daemon=True,
                 name="pointer-refresh").start()
set_local_pointer(read_meta_now()["current_queue"])


def push_current(dispatch_no):
    """Push one order to the queue named by the cached shared pointer."""
    name = current_queue_name()
    QUEUES[name].lpush(QUEUE_KEY, dispatch_no)
    return name


def push_many(dispatch_nos):
    """Batch re-push (sweeper) using pipelines to stay fast for thousands."""
    if not dispatch_nos:
        return
    name = current_queue_name()
    q = QUEUES[name]
    for i in range(0, len(dispatch_nos), DRAIN_BATCH):
        chunk = dispatch_nos[i:i + DRAIN_BATCH]
        try:
            pipe = q.pipeline()
            for dno in chunk:
                pipe.lpush(QUEUE_KEY, dno)
            pipe.execute()
        except redis.RedisError:
            for dno in chunk:  # fallback: one by one
                try:
                    q.lpush(QUEUE_KEY, dno)
                except redis.RedisError:
                    pass  # still PENDING in DB; claim fallback will find it


def order_dict(row):
    return {
        "dispatch_no": row["dispatch_no"],
        "station_id": row["station_id"],
        "rec_seq": row["rec_seq"],
        "channel": row["channel"],
        "peak_mv": row["peak_mv"],
        "status": row["status"],
        "trip_level": row["trip_level"],
    }


# ---------------------------------------------------------------------------
# /report
# ---------------------------------------------------------------------------

@app.post("/report")
def report():
    body = request.get_json(force=True, silent=True) or {}
    try:
        station = str(body["station_id"])
        seq = int(body["rec_seq"])
        channel = str(body["channel"])
        peak = float(body["peak_mv"])
    except (KeyError, TypeError, ValueError):
        return jsonify({"error": "invalid_params",
                        "required": ["station_id", "rec_seq", "channel", "peak_mv"]}), 400

    conn = dbpool.getconn()
    try:
        with conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute("SELECT nextval('dispatch_seq') AS n")
                dno = "DSP%08d" % cur.fetchone()["n"]
                cur.execute(
                    """
                    INSERT INTO orders (dispatch_no, station_id, rec_seq, channel, peak_mv)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT ON CONSTRAINT uq_station_seq DO NOTHING
                    RETURNING dispatch_no
                    """,
                    (dno, station, seq, channel, peak),
                )
                created = cur.fetchone() is not None
                if not created:
                    cur.execute(
                        "SELECT * FROM orders WHERE station_id=%s AND rec_seq=%s",
                        (station, seq),
                    )
                    existing = cur.fetchone()
    finally:
        dbpool.putconn(conn)

    if created:
        try:
            push_current(dno)
        except redis.RedisError:
            # Order is safely PENDING in the DB; the claim path falls back to
            # a DB scan when the queue comes up short, so nothing is lost.
            app.logger.warning("queue push failed for %s", dno)
        return jsonify({"dispatch_no": dno, "duplicated": False, "status": "PENDING",
                         "instance": INSTANCE_ID}), 200

    if existing["channel"] == channel and float(existing["peak_mv"]) == peak:
        return jsonify({"dispatch_no": existing["dispatch_no"],
                        "duplicated": True,
                        "status": existing["status"],
                        "instance": INSTANCE_ID}), 200
    return jsonify({"error": "conflict",
                    "message": "station_id+rec_seq already reported with different params",
                    "dispatch_no": existing["dispatch_no"]}), 409


# ---------------------------------------------------------------------------
# /claim
# ---------------------------------------------------------------------------

CLAIM_COLS = "dispatch_no, station_id, rec_seq, channel, peak_mv, lease_expires_at"


def try_claim_one(cur, dno, token, lease_s):
    cur.execute(
        """
        UPDATE orders
        SET status='CLAIMED', lease_token=%s,
            lease_expires_at = now() + make_interval(secs => %s),
            updated_at = now()
        WHERE dispatch_no=%s AND status='PENDING'
        RETURNING """ + CLAIM_COLS,
        (token, lease_s, dno),
    )
    return cur.fetchone()


def try_claim_any(cur, token, lease_s):
    cur.execute(
        """
        UPDATE orders o
        SET status='CLAIMED', lease_token=%s,
            lease_expires_at = now() + make_interval(secs => %s),
            updated_at = now()
        WHERE o.dispatch_no = (
            SELECT dispatch_no FROM orders
            WHERE status='PENDING'
            ORDER BY id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
        )
        RETURNING """ + ", ".join("o." + c for c in CLAIM_COLS.split(", ")),
        (token, lease_s),
    )
    return cur.fetchone()


def claim_response(row, token, lease_ms):
    remaining_ms = max(
        0.0,
        (row["lease_expires_at"] - datetime.now(timezone.utc)).total_seconds() * 1000.0,
    )
    return jsonify({
        "dispatch_no": row["dispatch_no"],
        "station_id": row["station_id"],
        "rec_seq": row["rec_seq"],
        "channel": row["channel"],
        "peak_mv": row["peak_mv"],
        "lease_token": token,
        "lease_ms": lease_ms,
        "lease_remaining_ms": round(remaining_ms, 1),
        "lease_expires_at": row["lease_expires_at"].isoformat(),
        "instance": INSTANCE_ID,
    }), 200


@app.post("/claim")
def claim():
    body = request.get_json(force=True, silent=True) or {}
    try:
        lease_ms = int(body.get("lease_ms", 1000))
        wait_ms = int(body.get("wait_ms", 3000))
    except (TypeError, ValueError):
        return jsonify({"error": "invalid_params"}), 400
    lease_ms = max(50, min(lease_ms, 60000))
    wait_ms = max(0, min(wait_ms, 30000))
    lease_s = lease_ms / 1000.0
    deadline = time.monotonic() + wait_ms / 1000.0

    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return jsonify({"error": "no_order_available"}), 404

        qname = current_queue_name()
        poll = min(CLAIM_POLL_S, max(0.02, remaining))
        dno = None
        try:
            item = QUEUES[qname].brpop(QUEUE_KEY, timeout=poll)
            if item:
                dno = item[1]
        except redis.RedisError:
            # Queue unreachable: rely on the DB fallback scan below.
            time.sleep(0.02)

        token = uuid.uuid4().hex
        conn = dbpool.getconn()
        try:
            with conn:
                with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    row = None
                    if dno is not None:
                        row = try_claim_one(cur, dno, token, lease_s)
                    if row is None:
                        # Empty poll, queue error, or a stale/duplicate queue
                        # message: the DB scan claims the oldest PENDING order
                        # (FOR UPDATE SKIP LOCKED), so nothing sticks.
                        row = try_claim_any(cur, token, lease_s)
                    if row:
                        return claim_response(row, token, lease_ms)
        finally:
            dbpool.putconn(conn)

        if time.monotonic() >= deadline:
            return jsonify({"error": "no_order_available"}), 404


# ---------------------------------------------------------------------------
# /ack
# ---------------------------------------------------------------------------

@app.post("/ack")
def ack():
    body = request.get_json(force=True, silent=True) or {}
    try:
        dno = str(body["dispatch_no"])
        token = str(body["lease_token"])
        level = int(body["trip_level"])
    except (KeyError, TypeError, ValueError):
        return jsonify({"error": "invalid_params",
                        "required": ["dispatch_no", "lease_token", "trip_level"]}), 400

    conn = dbpool.getconn()
    try:
        with conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                # Single conditional UPDATE: only a live, matching, unexpired
                # credential closes the order. Anything else changes nothing.
                cur.execute(
                    """
                    UPDATE orders
                    SET status='DONE', trip_level=%s,
                        lease_token=NULL, lease_expires_at=NULL, updated_at=now()
                    WHERE dispatch_no=%s
                      AND status='CLAIMED'
                      AND lease_token=%s
                      AND lease_expires_at > now()
                    """,
                    (level, dno, token),
                )
                if cur.rowcount == 1:
                    return jsonify({"ok": True, "dispatch_no": dno,
                                    "trip_level": level, "status": "DONE",
                                    "instance": INSTANCE_ID}), 200
                cur.execute("SELECT status, trip_level FROM orders WHERE dispatch_no=%s", (dno,))
                row = cur.fetchone()
                if not row:
                    return jsonify({"error": "unknown_dispatch_no"}), 404
                return jsonify({"error": "stale_or_expired_token",
                                "dispatch_no": dno,
                                "status": row["status"],
                                "trip_level": row["trip_level"]}), 409
    finally:
        dbpool.putconn(conn)


# ---------------------------------------------------------------------------
# /cutover — shared pointer + cluster-wide advisory-lock serialization
# ---------------------------------------------------------------------------

FLIP_SQL = """
UPDATE queue_meta
SET current_queue=%s,
    cutover_state='in_progress',
    from_queue=%s,
    to_queue=%s,
    started_at=now(),
    completed_at=NULL,
    duration_ms=NULL,
    drained=0,
    cutover_seq=cutover_seq + 1,
    updated_at=now()
WHERE id=1
"""

COMPLETE_SQL = """
UPDATE queue_meta
SET cutover_state='completed',
    completed_at=now(),
    duration_ms=%s,
    drained=%s,
    updated_at=now()
WHERE id=1
"""

PROGRESS_S = "UPDATE queue_meta SET drained=%s, updated_at=now() WHERE id=1"


def wait_for_cutover_outcome(target, timeout=2.0):
    """Loser path: wait for the leader's in_progress/completed transition."""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = read_meta_now()
        except Exception:
            pass
        if last is not None and (
            last["cutover_state"] == "in_progress"
            or (last["cutover_state"] == "completed"
                and last["current_queue"] == target)
        ):
            return last
        time.sleep(0.01)
    return last


def drain_queue(src, dst, lock_conn):
    """Move every message from src to dst in atomic RPOP-count batches.

    RPOP count removes exactly the returned elements (no copy/delete window),
    and the destination pushes are pipelined. Extra settle rounds drain any
    message a not-yet-refreshed peer cache still pushed to the source.
    """
    drained = 0
    empty_streak = 0
    batch_index = 0
    while True:
        try:
            popped = src.rpop(QUEUE_KEY, DRAIN_BATCH)
        except redis.RedisError:
            # Source unreachable mid-drain (e.g. its container was stopped):
            # anything left is PENDING in the DB and reachable via the claim
            # fallback / sweeper, so the cutover can still be reported done.
            break
        if not popped:
            empty_streak += 1
            if empty_streak >= DRAIN_SETTLE_ROUNDS:
                break
            time.sleep(DRAIN_SETTLE_S)
            continue
        empty_streak = 0
        try:
            pipe = dst.pipeline()
            for dno in popped:
                pipe.lpush(QUEUE_KEY, dno)
            pipe.execute()
        except redis.RedisError:
            # Put the batch back so no queue message is lost; the DB row is
            # PENDING anyway and the claim fallback covers the rest.
            try:
                for dno in popped:
                    src.rpush(QUEUE_KEY, dno)
            except redis.RedisError:
                pass
            raise
        drained += len(popped)
        batch_index += 1
        if batch_index % 4 == 0:
            try:
                with lock_conn.cursor() as cur:
                    cur.execute(PROGRESS_S, (drained,))
                lock_conn.commit()
            except Exception:
                lock_conn.rollback()
    return drained


def cutover_409(meta):
    return jsonify({"error": "cutover_in_progress",
                    "message": "another cutover is draining the source queue",
                    "current_queue": meta["current_queue"] if meta else current_queue_name(),
                    "cutover": meta_public(meta),
                    "instance": INSTANCE_ID}), 409


@app.post("/cutover")
def cutover():
    body = request.get_json(force=True, silent=True) or {}
    target = body.get("target", "new")
    if target not in QUEUES:
        return jsonify({"error": "unknown_queue", "queues": sorted(QUEUES)}), 400

    meta = read_meta_now()
    if meta is None:
        return jsonify({"error": "state_unavailable"}), 503

    # Fast paths against the shared row: completed idempotency / active drain.
    if meta["current_queue"] == target and meta["cutover_state"] == "completed":
        return jsonify({"message": "already_on_target",
                        "current_queue": target,
                        "cutover": meta_public(meta),
                        "instance": INSTANCE_ID}), 200
    if meta["cutover_state"] == "in_progress":
        return cutover_409(meta)

    # Acquire the cluster-wide leader lock (session-level on one dedicated
    # connection, held for the whole drain).
    lock_conn = dbpool.getconn()
    locked = False
    try:
        with lock_conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s)", (CUTOVER_LOCK_KEY,))
            got_lock = cur.fetchone()[0]
        if not got_lock:
            meta = wait_for_cutover_outcome(target)
            if meta is not None and meta["cutover_state"] == "in_progress":
                return cutover_409(meta)
            if meta is not None and meta["current_queue"] == target \
                    and meta["cutover_state"] == "completed":
                return jsonify({"message": "already_on_target",
                                "current_queue": target,
                                "cutover": meta_public(meta),
                                "instance": INSTANCE_ID}), 200
            return cutover_409(meta)

        locked = True
        with lock_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            meta = load_meta(cur)

        if meta["current_queue"] == target and meta["cutover_state"] == "completed":
            return jsonify({"message": "already_on_target",
                            "current_queue": target,
                            "cutover": meta_public(meta),
                            "instance": INSTANCE_ID}), 200

        if meta["cutover_state"] == "in_progress" and meta["from_queue"]:
            # A previous leader died after flipping but before finishing:
            # resume draining the recorded source toward the recorded target.
            source = meta["from_queue"]
            target = meta["to_queue"] or target
        else:
            source = meta["current_queue"]

        if source == target:
            return jsonify({"message": "already_on_target",
                            "current_queue": target,
                            "cutover": meta_public(meta),
                            "instance": INSTANCE_ID}), 200

        try:
            QUEUES[target].ping()
        except redis.RedisError:
            # Target unreachable: pointer and state stay untouched.
            return jsonify({"error": "target_queue_unreachable", "target": target}), 502

        t_start = time.monotonic()
        with lock_conn.cursor() as cur:
            cur.execute(FLIP_SQL, (target, source, target))
        lock_conn.commit()
        # This process routes immediately; peers converge via the refresher.
        set_local_pointer(target)

        drained = drain_queue(QUEUES[source], QUEUES[target], lock_conn)

        duration_ms = (time.monotonic() - t_start) * 1000.0
        with lock_conn.cursor() as cur:
            cur.execute(COMPLETE_SQL, (duration_ms, drained))
        lock_conn.commit()

        with lock_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            meta = load_meta(cur)
        app.logger.info("cutover %s->%s done drained=%s %.1fms instance=%s",
                        source, target, drained, duration_ms, INSTANCE_ID)
        return jsonify({"message": "cutover_completed",
                        "current_queue": target,
                        "drained": drained,
                        "cutover": meta_public(meta),
                        "instance": INSTANCE_ID}), 200
    finally:
        if locked:
            try:
                with lock_conn.cursor() as cur:
                    cur.execute("SELECT pg_advisory_unlock(%s)", (CUTOVER_LOCK_KEY,))
                lock_conn.commit()
            except Exception:
                try:
                    lock_conn.rollback()
                except Exception:
                    pass
        dbpool.putconn(lock_conn)


# ---------------------------------------------------------------------------
# /status, /reconcile, /health
# ---------------------------------------------------------------------------

@app.get("/status")
def status():
    meta = read_meta_now()
    snapshot = {
        "current_queue": meta["current_queue"] if meta else current_queue_name(),
        "instance": INSTANCE_ID,
        "cutover": meta_public(meta),
    }
    depths = {}
    for name, q in QUEUES.items():
        try:
            depths[name] = q.llen(QUEUE_KEY)
        except redis.RedisError:
            depths[name] = None  # queue unreachable (e.g. old MQ stopped)
    counts = {}
    conn = dbpool.getconn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT status, count(*) FROM orders GROUP BY status")
                for st, c in cur.fetchall():
                    counts[st] = c
    finally:
        dbpool.putconn(conn)
    return jsonify({**snapshot, "queue_depths": depths, "order_counts": counts})


@app.get("/reconcile")
def reconcile():
    conn = dbpool.getconn()
    try:
        with conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT dispatch_no, station_id, rec_seq, channel, peak_mv,
                           status, trip_level
                    FROM orders ORDER BY id
                    """
                )
                orders = [order_dict(r) for r in cur.fetchall()]
    finally:
        dbpool.putconn(conn)
    meta = read_meta_now()
    cov = meta_public(meta)
    return jsonify({
        "current_queue": meta["current_queue"] if meta else current_queue_name(),
        "instance": INSTANCE_ID,
        "cutover": cov,
        "cutover_duration_ms": cov["duration_ms"] if cov else None,
        "orders": orders,
    })


@app.get("/health")
def health():
    return jsonify({"ok": True, "current_queue": current_queue_name(),
                    "instance": INSTANCE_ID})


# ---------------------------------------------------------------------------
# lease sweeper: expired leases -> PENDING -> re-pushed to the current queue
# ---------------------------------------------------------------------------

def sweeper():
    while True:
        try:
            conn = dbpool.getconn()
            try:
                with conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            UPDATE orders
                            SET status='PENDING', lease_token=NULL,
                                lease_expires_at=NULL, updated_at=now()
                            WHERE status='CLAIMED'
                              AND lease_expires_at IS NOT NULL
                              AND lease_expires_at <= now()
                            RETURNING dispatch_no
                            """
                        )
                        expired = [r[0] for r in cur.fetchall()]
            finally:
                dbpool.putconn(conn)
            if expired:
                push_many(expired)
        except Exception as exc:  # keep the sweeper alive no matter what
            app.logger.warning("sweeper error: %s", exc)
        time.sleep(SWEEP_INTERVAL)


threading.Thread(target=sweeper, daemon=True, name="lease-sweeper").start()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), threaded=True)
