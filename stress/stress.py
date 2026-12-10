"""
Concurrent stress / acceptance client for the active-active dispatch service.

Targets TWO dispatch containers (DISPATCH_URLS, comma separated; e.g.
http://dispatch-a:8000,http://dispatch-b:8000 — the host ports 8000/8001 map to
the same in-container port) and drives the full acceptance spec:

  micro scenario (SCENARIO=micro):
    M1  One end is idle with 40 concurrent 3s waiting claims. A report and a
        status query on the SAME end must both return within 0.5s; exactly one
        waiter wins the reported order and its valid ack (>=0.3s lease left)
        closes it; the other 39 get 404.
    M2  A cohort of claims is suspended before the cutover; the cutover is
        issued on the OTHER end; a report to the new queue is picked by one of
        the still-waiting claims inside its remaining wait and acked.

  big scenario (SCENARIO=big):
    B1  The M1 latency gate again (self-contained runs).
    B2  Dual-end multi-thread reporters build an old-queue backlog of >= 5000
        (with exact resends and conflicting re-sends).
    B3  Dual-end workers continuously claim/ack/let leases expire while a
        synchronized cutover burst + race pollers hit both ends: during drain
        concurrent cutovers get 409 cutover_in_progress; after completion both
        ends return 200 idempotently; server cutover duration < 1s; every
        legitimate request succeeds; dispatch numbers never collide.
    B4  Both ends report identical consistent status; old depth is exactly 0
        and stays 0 for a 3s observation window under continued traffic.
    B5  Four 3s leases are held across the old-queue shutdown; the old queue
        container is stopped (docker, or a sim/file signal); backlog and
        expired in-flight orders all settle to DONE.
    B6  Every stale token is rejected 409; /reconcile on BOTH ends matches the
        client's confirmed acks exactly and the two ends agree byte-for-byte.

  all (default in compose): micro -> docker stack reset -> big; exits non-zero
  if any scenario fails. run_sim.py runs micro and big as separate subprocesses
  against a reset in-process simulation of the two containers.

Exit code 0 = all checks passed (last line of the big scenario is RESULT: PASS).
"""

import json
import os
import random
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

# ---------------------------------------------------------------------------
# configuration
# ---------------------------------------------------------------------------

_URLS = os.environ.get("DISPATCH_URLS",
                       os.environ.get("DISPATCH_URL", "http://localhost:8000"))
BASES = [u.strip().rstrip("/") for u in _URLS.split(",") if u.strip()]
BASE_A = BASES[0]
BASE_B = BASES[1] if len(BASES) > 1 else BASES[0]

SCENARIO = os.environ.get("SCENARIO", "all").strip().lower()
NUM_ORDERS = int(os.environ.get("NUM_ORDERS", "6000"))
MIN_OLD_DEPTH = int(os.environ.get("MIN_OLD_DEPTH", "5000"))
WORKERS = int(os.environ.get("WORKERS", "40"))
REPORT_WORKERS = int(os.environ.get("REPORT_WORKERS", "16"))
CUT_BURST = int(os.environ.get("CUT_BURST", "6"))
HOLD_WINDOW_S = float(os.environ.get("HOLD_WINDOW_S", "3.0"))
GLOBAL_DEADLINE_S = float(os.environ.get("GLOBAL_DEADLINE_S", "300"))
LATENCY_LIMIT_S = float(os.environ.get("LATENCY_LIMIT_S", "0.5"))
ACK_REMAIN_MIN_MS = float(os.environ.get("ACK_REMAIN_MIN_MS", "300"))
CUTOVER_MAX_MS = float(os.environ.get("CUTOVER_MAX_MS", "1000"))
# End-to-end client wall clock is allowed more slack than the server-measured
# cutover duration (thread scheduling / network); the 1s spec is enforced on
# the server-reported duration_ms above.
CUTOVER_CLIENT_MAX_S = float(os.environ.get("CUTOVER_CLIENT_MAX_S", "2.0"))
MICRO_WAITERS = int(os.environ.get("MICRO_WAITERS", "40"))
MICRO_WAIT_MS = int(os.environ.get("MICRO_WAIT_MS", "3000"))
XCROSS_WAIT_MS = int(os.environ.get("XCROSS_WAIT_MS", "4000"))
SEED = int(os.environ.get("SEED", str(int(time.time()))))

STOP_OLD_MQ = os.environ.get("STOP_OLD_MQ", "1")   # 1|docker, 0, file:<path>
DOCKER_RESET = os.environ.get("DOCKER_RESET", "0") == "1"
OLD_MQ_CONTAINER = os.environ.get("OLD_MQ_CONTAINER", "gsb-mq-old")
MQ_OLD_CONTAINER = os.environ.get("MQ_OLD_CONTAINER", OLD_MQ_CONTAINER)
MQ_NEW_CONTAINER = os.environ.get("MQ_NEW_CONTAINER", "gsb-mq-new")
DB_CONTAINER = os.environ.get("DB_CONTAINER", "gsb-db")

_rnd = random.Random(SEED)
RUN_BASE = _rnd.randint(1, 900) * 100000  # unique rec_seq space per run
DSP_RE = re.compile(r"^DSP\d{8}$")


# ---------------------------------------------------------------------------
# context / HTTP
# ---------------------------------------------------------------------------

class Ctx:
    def __init__(self, name):
        self.name = name
        self.lock = threading.Lock()
        self.errors = []
        self.reported = {}     # (station, seq) -> {dispatch_no, channel, peak_mv}
        self.dispatch_nos = {}  # dispatch_no -> (station, seq)
        self.acks = {}         # dispatch_no -> trip_level confirmed 200
        self.stale_tokens = {}  # dispatch_no -> [tokens that must be rejected]
        self.expire_counts = {}
        self.counters = {"report": 0, "dup": 0, "conflict": 0, "claim": 0,
                         "claim_empty": 0, "ack": 0, "lease_expired": 0,
                         "stale_rejected": 0, "cutover_409": 0,
                         "cutover_200": 0}
        self._rr = 0
        self.workers_stop = threading.Event()
        self.cutover_done = threading.Event()

    def note(self, msg):
        with self.lock:
            self.errors.append(msg)
        print(f"[ERROR][{self.name}] {msg}", flush=True)

    def bump(self, key, n=1):
        with self.lock:
            self.counters[key] = self.counters.get(key, 0) + n

    def next_base(self):
        with self.lock:
            b = BASES[self._rr % len(BASES)]
            self._rr += 1
            return b

    def register_report(self, station, seq, channel, peak, dno):
        key = (station, seq)
        with self.lock:
            self.reported[key] = {"dispatch_no": dno, "channel": channel,
                                 "peak_mv": peak}
            if dno in self.dispatch_nos:
                self.errors.append(f"dispatch_no collision: {dno}")
            self.dispatch_nos[dno] = key
            self.counters["report"] += 1


def call(base, method, path, body=None, timeout=20):
    """Return (status, json_payload, elapsed_s). Never raises."""
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        base + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode()
            dt = time.perf_counter() - t0
            return resp.status, (json.loads(raw) if raw else {}), dt
    except urllib.error.HTTPError as e:
        raw = e.read().decode()
        dt = time.perf_counter() - t0
        try:
            payload = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            payload = {"raw": raw}
        return e.code, payload, dt
    except Exception as e:  # transport / timeout
        dt = time.perf_counter() - t0
        return -1, {"error": f"transport: {e!r}"}, dt


def wait_health(ctx, timeout_s=120):
    deadline = time.time() + timeout_s
    ok = True
    while time.time() < deadline:
        states = []
        for b in BASES:
            st, r, _ = call(b, "GET", "/health", timeout=5)
            states.append((b, st, r))
        if all(st == 200 for _, st, _ in states):
            print(f"[health] all {len(BASES)} dispatch end(s) healthy: "
                  f"{[r.get('current_queue') for _, _, r in states]}", flush=True)
            return True
        time.sleep(1)
    for b, st, r in states:
        ctx.note(f"health not ok: {b} st={st} resp={r}")
    return False


def wait_status_new(timeout_s=15):
    deadline = time.time() + timeout_s
    last = {}
    while time.time() < deadline:
        all_new = True
        for b in BASES:
            st, s, _ = call(b, "GET", "/status", timeout=5)
            last[b] = (st, s)
            cov = s.get("cutover") or {}
            if not (st == 200 and s.get("current_queue") == "new"
                    and cov.get("state") == "completed"):
                all_new = False
        if all_new:
            return last
        time.sleep(0.05)
    return last


# ---------------------------------------------------------------------------
# Phase M1/B1: 40 waiting claims must not block same-end report/status/ack
# ---------------------------------------------------------------------------

def phase_latency_gate(ctx, tag="LAT"):
    print(f"[{tag}] === latency gate: {MICRO_WAITERS} waiting claims x "
          f"{MICRO_WAIT_MS}ms on {BASE_A} ===", flush=True)
    results = []
    rlock = threading.Lock()

    def waiter(i):
        st, r, _ = call(BASE_A, "POST", "/claim",
                        {"lease_ms": 2000, "wait_ms": MICRO_WAIT_MS},
                        timeout=MICRO_WAIT_MS / 1000.0 + 10)
        with rlock:
            results.append((i, st, r))

    threads = [threading.Thread(target=waiter, args=(i,), daemon=True)
               for i in range(MICRO_WAITERS)]
    for t in threads:
        t.start()
    time.sleep(1.0)  # let every waiter park inside its BRPOP slice

    lat = {}

    def do_report():
        station = f"ST-{tag}-001"
        seq = RUN_BASE + 9_000_000 + (0 if tag == "LAT" else 1)
        body = {"station_id": station, "rec_seq": seq,
                "channel": "CH-LAT", "peak_mv": 1234.56}
        st, r, dt = call(BASE_A, "POST", "/report", body, timeout=10)
        lat["report"] = (dt, st, r, body)

    def do_status():
        st, s, dt = call(BASE_A, "GET", "/status", timeout=10)
        lat["status"] = (dt, st, s)

    tr = threading.Thread(target=do_report)
    ts = threading.Thread(target=do_status)
    tr.start(); ts.start(); tr.join(); ts.join()

    ok = True
    dt_rep, st_rep, rep, body = lat.get("report", (99, -1, {}, {}))
    dt_st, st_st, status = lat.get("status", (99, -1, {}))
    print(f"[{tag}] same-end report: st={st_rep} {dt_rep*1000:.1f}ms "
          f"(limit {LATENCY_LIMIT_S*1000:.0f}ms) dno={rep.get('dispatch_no')}",
          flush=True)
    print(f"[{tag}] same-end status: st={st_st} {dt_st*1000:.1f}ms "
          f"(limit {LATENCY_LIMIT_S*1000:.0f}ms)", flush=True)

    if st_rep != 200 or rep.get("duplicated") or not rep.get("dispatch_no"):
        ctx.note(f"[{tag}] report under waiter load failed: st={st_rep} resp={rep}")
        ok = False
    if dt_rep > LATENCY_LIMIT_S:
        ctx.note(f"[{tag}] report latency {dt_rep:.3f}s > {LATENCY_LIMIT_S}s")
        ok = False
    if st_st != 200:
        ctx.note(f"[{tag}] status under waiter load failed: st={st_st}")
        ok = False
    if dt_st > LATENCY_LIMIT_S:
        ctx.note(f"[{tag}] status latency {dt_st:.3f}s > {LATENCY_LIMIT_S}s")
        ok = False

    dno = rep.get("dispatch_no")
    if dno:
        ctx.register_report(body["station_id"], body["rec_seq"],
                            body["channel"], body["peak_mv"], dno)

    # Exactly one parked waiter must win the reported order.
    winner = None
    deadline = time.time() + 3
    while time.time() < deadline and winner is None:
        with rlock:
            wins = [x for x in results if x[1] == 200]
        if wins:
            winner = wins[0]
        else:
            time.sleep(0.02)

    if winner is None:
        ctx.note(f"[{tag}] none of the {MICRO_WAITERS} waiting claims got the report")
        ok = False
    else:
        _, wst, wr = winner
        wdno = wr.get("dispatch_no")
        if wdno != dno:
            ctx.note(f"[{tag}] winning claim dno={wdno} != reported {dno}")
            ok = False
        rem = wr.get("lease_remaining_ms")
        print(f"[{tag}] waiter won {wdno} lease_remaining_ms={rem} "
              f"token={'yes' if wr.get('lease_token') else 'no'}", flush=True)
        if rem is None or rem < ACK_REMAIN_MIN_MS:
            ctx.note(f"[{tag}] remaining lease {rem}ms < {ACK_REMAIN_MIN_MS}ms")
            ok = False
        # The valid receipt with >=0.3s lease left must close normally.
        st_a, ar, dt_a = call(BASE_A, "POST", "/ack",
                               {"dispatch_no": wdno,
                                "lease_token": wr.get("lease_token"),
                                "trip_level": 4}, timeout=10)
        print(f"[{tag}] valid ack: st={st_a} {dt_a*1000:.1f}ms resp={ar}", flush=True)
        if st_a == 200 and ar.get("status") == "DONE":
            with ctx.lock:
                ctx.acks[wdno] = 4
            ctx.bump("ack")
        else:
            ctx.note(f"[{tag}] legal ack rejected: st={st_a} resp={ar}")
            ok = False

    for t in threads:
        t.join(timeout=8)
    with rlock:
        done = len(results)
        n200 = sum(1 for _, st, _ in results if st == 200)
        n404 = sum(1 for _, st, _ in results if st == 404)
        nother = [(i, st, r) for i, st, r in results if st not in (200, 404)]
    print(f"[{tag}] waiters settled: total={done} won={n200} empty404={n404} "
          f"other={len(nother)}", flush=True)
    if done != MICRO_WAITERS:
        ctx.note(f"[{tag}] only {done}/{MICRO_WAITERS} waiters returned")
        ok = False
    if n200 != 1:
        ctx.note(f"[{tag}] expected exactly 1 winning claim, got {n200}")
        ok = False
    if n404 != MICRO_WAITERS - 1:
        ctx.note(f"[{tag}] expected {MICRO_WAITERS - 1} 404s, got {n404}")
        ok = False
    for i, st, r in nother:
        ctx.note(f"[{tag}] waiter {i} unexpected st={st} resp={r}")
        ok = False
    return ok


# ---------------------------------------------------------------------------
# Phase M2: pre-cutover suspended claims claim new-queue arrivals
# ---------------------------------------------------------------------------

def phase_crosscut(ctx):
    tag = "XCU"
    print(f"[{tag}] === cross-flip waiters: {XCROSS_WAIT_MS}ms waits on {BASE_A}, "
          f"cutover from {BASE_B} ===", flush=True)
    xresults = []
    xlock = threading.Lock()
    XN = 10

    def xwaiter(i):
        st, r, _ = call(BASE_A, "POST", "/claim",
                        {"lease_ms": 4000, "wait_ms": XCROSS_WAIT_MS},
                        timeout=XCROSS_WAIT_MS / 1000.0 + 10)
        with xlock:
            xresults.append((i, st, r, time.perf_counter()))

    threads = [threading.Thread(target=xwaiter, args=(i,), daemon=True)
               for i in range(XN)]
    t_park = time.perf_counter()
    for t in threads:
        t.start()
    time.sleep(0.7)  # all suspended on the old queue

    t0 = time.perf_counter()
    st_c, cov, dt_c = call(BASE_B, "POST", "/cutover", {"target": "new"}, timeout=15)
    print(f"[{tag}] cutover via other end: st={st_c} {dt_c*1000:.1f}ms "
          f"resp={json.dumps(cov.get('cutover', {}), ensure_ascii=False)}", flush=True)
    ok = True
    if st_c != 200 or cov.get("current_queue") != "new":
        ctx.note(f"[{tag}] cutover via {BASE_B} failed: st={st_c} resp={cov}")
        ok = False
    dur = (cov.get("cutover") or {}).get("duration_ms")
    if dur is None or dur >= CUTOVER_MAX_MS:
        ctx.note(f"[{tag}] cutover duration {dur} ms not < {CUTOVER_MAX_MS}")
        ok = False

    last = wait_status_new(timeout_s=10)
    if not all(st == 200 and (s.get("cutover") or {}).get("state") == "completed"
               for st, s in last.values()):
        ctx.note(f"[{tag}] both ends did not reach completed status: {last}")
        ok = False

    # New arrival after the flip -> routed to the new queue.
    station = "ST-XCU-001"
    seq = RUN_BASE + 11_000_000
    body = {"station_id": station, "rec_seq": seq,
            "channel": "CH-XCU", "peak_mv": 2468.0}
    st_r, rep, dt_r = call(BASE_A, "POST", "/report", body, timeout=10)
    print(f"[{tag}] report to new queue: st={st_r} {dt_r*1000:.1f}ms dno={rep.get('dispatch_no')}",
          flush=True)
    if st_r != 200 or not rep.get("dispatch_no"):
        ctx.note(f"[{tag}] post-cutover report failed: st={st_r} resp={rep}")
        return False
    dno2 = rep["dispatch_no"]
    ctx.register_report(station, seq, body["channel"], body["peak_mv"], dno2)

    winner = None
    deadline = time.time() + XCROSS_WAIT_MS / 1000.0 + 2
    while time.time() < deadline and winner is None:
        with xlock:
            for item in xresults:
                i, st, r, ts = item
                if st == 200 and r.get("dispatch_no") == dno2:
                    winner = item
                    break
        if winner is None:
            time.sleep(0.02)

    if winner is None:
        with xlock:
            summary = [(st, r.get("dispatch_no"), r.get("error"))
                       for _, st, r, _ in xresults]
        ctx.note(f"[{tag}] no pre-cutover waiter claimed new order {dno2}; "
                 f"results={summary}")
        ok = False
    else:
        _, wst, wr, wts = winner
        wait_used = wts - t_park
        rem = wr.get("lease_remaining_ms")
        print(f"[{tag}] suspended waiter claimed new-queue order {dno2} "
              f"after {wait_used:.2f}s of its wait; remaining lease={rem}ms", flush=True)
        if rem is None or rem < ACK_REMAIN_MIN_MS:
            ctx.note(f"[{tag}] cross-cut winner remaining lease {rem}ms")
            ok = False
        st_a, ar, _ = call(BASE_A, "POST", "/ack",
                           {"dispatch_no": dno2,
                            "lease_token": wr.get("lease_token"),
                            "trip_level": 5}, timeout=10)
        if st_a == 200 and ar.get("status") == "DONE":
            with ctx.lock:
                ctx.acks[dno2] = 5
            ctx.bump("ack")
            print(f"[{tag}] cross-cut order acked DONE: {ar}", flush=True)
        else:
            ctx.note(f"[{tag}] cross-cut legal ack rejected: st={st_a} resp={ar}")
            ok = False

    for t in threads:
        t.join(timeout=XCROSS_WAIT_MS / 1000.0 + 6)
    with xlock:
        nwin = sum(1 for _, st, r, _ in xresults if st == 200)
        n404 = sum(1 for _, st, r, _ in xresults if st == 404)
    print(f"[{tag}] cohort settled: won={nwin} 404={n404} (cohort={XN})", flush=True)
    if nwin != 1:
        ctx.note(f"[{tag}] expected exactly 1 cross-cut winner, got {nwin}")
        ok = False
    return ok


# ---------------------------------------------------------------------------
# Big scenario: 5000+ backlog, dual-end load, cutover race, stop, reconcile
# ---------------------------------------------------------------------------

def report_shard(ctx, shard_id, indices):
    rnd = random.Random(SEED + 1000 + shard_id)
    for i in indices:
        station = f"ST-{i % 16:02d}"
        seq = RUN_BASE + i
        channel = f"CH-{i % 8}"
        peak = round(rnd.uniform(50.0, 12000.0), 2)
        body = {"station_id": station, "rec_seq": seq,
                "channel": channel, "peak_mv": peak}
        base = ctx.next_base()
        st, r, _ = call(base, "POST", "/report", body, timeout=20)
        if st == 200 and not r.get("duplicated") and r.get("dispatch_no"):
            dno = r["dispatch_no"]
            if not DSP_RE.match(dno):
                ctx.note(f"dispatch_no bad format: {dno}")
            ctx.register_report(station, seq, channel, peak, dno)
        else:
            ctx.note(f"report failed: st={st} resp={r} body={body} base={base}")
            continue
        # exact re-send -> original number
        if rnd.random() < 0.25:
            st2, r2, _ = call(ctx.next_base(), "POST", "/report", body, timeout=20)
            if st2 == 200 and r2.get("duplicated") and r2.get("dispatch_no") == dno:
                ctx.bump("dup")
            else:
                ctx.note(f"duplicate resend mismatch: st={st2} resp={r2} want={dno}")
        # same key, different params -> 409
        if rnd.random() < 0.15:
            bad = dict(body)
            bad["peak_mv"] = round(peak + 333.0, 2)
            st3, r3, _ = call(ctx.next_base(), "POST", "/report", bad, timeout=20)
            if st3 == 409:
                ctx.bump("conflict")
            else:
                ctx.note(f"conflict not rejected: st={st3} resp={r3}")
        time.sleep(rnd.uniform(0.002, 0.02))


def worker_loop(ctx, wid):
    rnd = random.Random(SEED + 2000 + wid)
    while not ctx.workers_stop.is_set():
        with ctx.lock:
            done_n = len(ctx.acks)
            total_n = len(ctx.reported)
        if total_n and done_n >= total_n:
            return
        # Decide the behaviour before choosing the lease:
        #  - expire intent: a SHORT lease so the sweeper re-dispatches quickly
        #    (the timeout/re-dispatch path stays heavily exercised);
        #  - normal receipt: a GENEROUS lease and an immediate ack, so even
        #    under heavy scheduling contention a legal receipt cannot cross
        #    expiry (the strict >=0.3s remaining rule is asserted separately
        #    in the micro latency gate with a 2000ms lease).
        want_expire = rnd.random() < 0.20
        lease_ms = rnd.choice([400, 600]) if want_expire else \
            rnd.choice([3000, 5000, 8000])
        st, c, _ = call(ctx.next_base(), "POST", "/claim",
                        {"lease_ms": lease_ms, "wait_ms": 1500}, timeout=20)
        if st == 404:
            ctx.bump("claim_empty")
            time.sleep(0.05)
            continue
        if st != 200:
            ctx.note(f"claim failed: st={st} resp={c} worker={wid}")
            time.sleep(0.2)
            continue
        ctx.bump("claim")
        dno, token = c["dispatch_no"], c["lease_token"]
        with ctx.lock:
            ec = ctx.expire_counts.get(dno, 0)
        if want_expire and ec < 2:
            # Deliberately let the short lease expire; sweeper re-dispatches it.
            with ctx.lock:
                ctx.expire_counts[dno] = ec + 1
                ctx.stale_tokens.setdefault(dno, []).append(token)
            ctx.bump("lease_expired")
            time.sleep(lease_ms / 1000.0 + 0.5)
            continue
        # Normal receipt (or an expire-intent order that already used its two
        # expiry allowances): a short pacing delay models processing and keeps
        # the request rate smooth; the generous lease makes expiry impossible
        # in practice. The strict >=0.3s remaining rule is asserted separately
        # in the micro latency gate with a 2000ms lease.
        time.sleep(rnd.uniform(0.01, 0.05))
        level = rnd.randint(1, 5)
        st2, r2, _ = call(ctx.next_base(), "POST", "/ack",
                          {"dispatch_no": dno, "lease_token": token,
                           "trip_level": level}, timeout=20)
        if st2 == 200:
            with ctx.lock:
                ctx.acks[dno] = level
            ctx.bump("ack")
        else:
            ctx.note(f"legal ack rejected: dno={dno} st={st2} resp={r2}")


def poll_old_depth():
    best = None
    for b in BASES:
        st, s, _ = call(b, "GET", "/status", timeout=5)
        if st == 200:
            d = (s.get("queue_depths") or {}).get("old")
            if isinstance(d, int):
                best = max(best or 0, d)
    return best


def run_cutover_race(ctx):
    """Synchronized burst + aggressive cross-end pollers around the cutover."""
    print("[cutover-race] launching synchronized burst + pollers", flush=True)
    responses = []
    rlock = threading.Lock()
    start_evt = threading.Event()
    barrier = threading.Barrier(CUT_BURST)

    def one_cut(base, role):
        start_evt.wait(15)
        try:
            barrier.wait(timeout=5)
        except threading.BrokenBarrierError:
            pass
        t0 = time.perf_counter()
        st, r, dt = call(base, "POST", "/cutover", {"target": "new"}, timeout=15)
        with rlock:
            responses.append({"base": base, "st": st, "r": r, "dt": dt, "role": role})

    burst = [threading.Thread(target=one_cut,
                              args=(BASES[k % len(BASES)], "burst"), daemon=True)
             for k in range(CUT_BURST)]
    challenge_stop = threading.Event()

    def challenger(base):
        # Gentle, bounded cross-end challenger during the drain window. The
        # synchronized burst above already deterministically hits the 409
        # path; these just add concurrent pressure without a tight call loop
        # (which would only self-inflict contention on the fake sim).
        for _ in range(12):
            if challenge_stop.is_set():
                return
            st, r, dt = call(base, "POST", "/cutover", {"target": "new"}, timeout=10)
            with rlock:
                responses.append({"base": base, "st": st, "r": r, "dt": dt,
                                  "role": "challenge"})
            if challenge_stop.wait(0.02):
                return

    challengers = [threading.Thread(target=challenger, args=(b,), daemon=True)
                   for b in BASES[:2]]
    t0 = time.perf_counter()
    for t in burst + challengers:
        t.start()
    start_evt.set()
    for t in burst:
        t.join(timeout=25)
    last = wait_status_new(timeout_s=15)
    challenge_stop.set()
    for t in challengers:
        t.join(timeout=5)
    wall = time.perf_counter() - t0
    ctx.cutover_done.set()

    ok = True
    with rlock:
        resp = list(responses)
    codes = {}
    for x in resp:
        codes[x["st"]] = codes.get(x["st"], 0) + 1
    wins = [x for x in resp if x["st"] == 200
            and x["r"].get("current_queue") == "new"]
    c409 = [x for x in resp if x["st"] == 409
            and x["r"].get("error") == "cutover_in_progress"]
    bad = [x for x in resp if x["st"] not in (200, 409)]
    ctx.bump("cutover_200", len(wins))
    ctx.bump("cutover_409", len(c409))
    print(f"[cutover-race] responses={codes} 200={len(wins)} 409={len(c409)} "
          f"other={len(bad)} wall={wall*1000:.0f}ms", flush=True)
    for x in c409[:5]:
        print(f"[cutover-race] 409 from {x['base']} role={x['role']} "
              f"dt={x['dt']*1000:.1f}ms", flush=True)

    if not wins:
        ctx.note("cutover race: no 200 response")
        ok = False
    if not c409:
        ctx.note("cutover race: no concurrent cutover received 409 in progress")
        ok = False
    if bad:
        for x in bad[:10]:
            ctx.note(f"cutover race unexpected response: {x['st']} {x['r']} "
                     f"base={x['base']}")
        ok = False
    for x in wins:
        dur = (x["r"].get("cutover") or {}).get("duration_ms")
        if dur is None or dur >= CUTOVER_MAX_MS:
            ctx.note(f"cutover duration_ms={dur} >= {CUTOVER_MAX_MS} "
                     f"(base={x['base']} role={x['role']})")
            ok = False
        if x["dt"] >= CUTOVER_CLIENT_MAX_S and x["role"] == "burst":
            # The leader's own HTTP call carries the full drain.
            ctx.note(f"leader cutover client latency {x['dt']:.3f}s >= "
                     f"{CUTOVER_CLIENT_MAX_S}s")
            ok = False
    # After completion every end must accept the idempotent cutover with 200.
    for b in BASES:
        st, r, dt = call(b, "POST", "/cutover", {"target": "new"}, timeout=10)
        print(f"[cutover] post-completion call on {b}: st={st} "
              f"{dt*1000:.1f}ms current={r.get('current_queue')}", flush=True)
        if st != 200 or r.get("current_queue") != "new":
            ctx.note(f"post-completion cutover on {b} failed: st={st} resp={r}")
            ok = False
    return ok, last


def verify_status_consistency(ctx, last):
    ok = True
    snaps = {}
    for b in BASES:
        st, s, _ = call(b, "GET", "/status", timeout=10)
        snaps[b] = (st, s)
        if st != 200:
            ctx.note(f"status on {b} failed: st={st}")
            ok = False
            continue
        cov = s.get("cutover") or {}
        if s.get("current_queue") != "new":
            ctx.note(f"{b} current_queue={s.get('current_queue')} != new")
            ok = False
        if cov.get("state") != "completed":
            ctx.note(f"{b} cutover state={cov.get('state')} != completed")
            ok = False
        dur = cov.get("duration_ms")
        if dur is None or dur >= CUTOVER_MAX_MS:
            ctx.note(f"{b} cutover duration={dur} not < {CUTOVER_MAX_MS}")
            ok = False
    if len(snaps) == 2:
        (_, sa), (_, sb) = snaps[BASES[0]], snaps[BASES[1]]
        ca = (sa.get("cutover") or {})
        cb = (sb.get("cutover") or {})
        for k in ("state", "from", "to", "started_at", "completed_at",
                  "duration_ms", "drained", "cutover_seq"):
            if ca.get(k) != cb.get(k):
                ctx.note(f"status mismatch between ends on cutover.{k}: "
                         f"{ca.get(k)!r} vs {cb.get(k)!r}")
                ok = False
        if sa.get("current_queue") != sb.get("current_queue"):
            ctx.note("current_queue differs between ends")
            ok = False
        da = (sa.get("queue_depths") or {}).get("old")
        db = (sb.get("queue_depths") or {}).get("old")
        if da != db:
            ctx.note(f"old depth differs between ends: {da} vs {db}")
            ok = False
        print(f"[status] both ends consistent: current={sa.get('current_queue')} "
              f"duration_ms={ca.get('duration_ms'):.1f} drained={ca.get('drained')} "
              f"depths={sa.get('queue_depths')} counts={sa.get('order_counts')}",
              flush=True)
    # Old depth must be exactly 0 and stay 0 under continued traffic.
    for i in range(int(HOLD_WINDOW_S / 0.2) + 1):
        for b in BASES:
            st, s, _ = call(b, "GET", "/status", timeout=5)
            old = (s.get("queue_depths") or {}).get("old") if st == 200 else None
            if old != 0:
                ctx.note(f"old queue depth not 0 during hold window: {old} "
                         f"(end={b}, tick={i})")
                ok = False
        time.sleep(0.2)
    print(f"[status] old depth stayed 0 across {HOLD_WINDOW_S}s hold window", flush=True)
    return ok


def stop_old_mq(ctx):
    mode = STOP_OLD_MQ
    if mode in ("0", "false", "no"):
        print("[mq] STOP_OLD_MQ=0; skipping old queue shutdown", flush=True)
        return True
    if mode.startswith("file:"):
        path = mode[5:]
        Path(path).write_text("stop\n")
        print(f"[mq] wrote stop signal {path} (external watcher stops old queue)",
              flush=True)
    else:
        try:
            res = subprocess.run(["docker", "stop", "-t", "2", OLD_MQ_CONTAINER],
                                capture_output=True, text=True, timeout=60)
            if res.returncode == 0:
                print(f"[mq] {OLD_MQ_CONTAINER} stopped via docker", flush=True)
            else:
                ctx.note(f"docker stop {OLD_MQ_CONTAINER} failed rc={res.returncode}: "
                         f"{res.stderr.strip()}")
                return False
        except Exception as e:
            ctx.note(f"docker stop error: {e}")
            return False
    # Both ends must now observe the old queue as unreachable (depth null).
    deadline = time.time() + 25
    while time.time() < deadline:
        depths = []
        for b in BASES:
            st, s, _ = call(b, "GET", "/status", timeout=8)
            depths.append((s.get("queue_depths") or {}).get("old") if st == 200
                          else "st=%s" % st)
        if all(d is None for d in depths):
            print(f"[mq] both ends observe old queue unreachable: {depths}", flush=True)
            return True
        time.sleep(0.3)
    ctx.note(f"old queue depth did not become null after stop: {depths}")
    return False


def verify_reconcile(ctx):
    ok = True
    payloads = {}
    for b in BASES:
        st, rec, dt = call(b, "GET", "/reconcile", timeout=30)
        if st != 200:
            ctx.note(f"reconcile on {b} failed: st={st} resp={rec}")
            ok = False
            continue
        payloads[b] = rec

    for b, rec in payloads.items():
        tag = f"reconcile@{b}"
        if rec.get("current_queue") != "new":
            ctx.note(f"{tag}: current_queue={rec.get('current_queue')} != new")
            ok = False
        cov = rec.get("cutover") or {}
        if cov.get("state") != "completed":
            ctx.note(f"{tag}: cutover state={cov.get('state')}")
            ok = False
        dur = rec.get("cutover_duration_ms")
        if dur is None or dur >= CUTOVER_MAX_MS:
            ctx.note(f"{tag}: duration {dur}")
            ok = False
        orders = rec.get("orders") or []
        with ctx.lock:
            reported = dict(ctx.reported)
            ack_map = dict(ctx.acks)
        if len(orders) != len(reported):
            ctx.note(f"{tag}: order count {len(orders)} != reported {len(reported)}")
            ok = False
        seen = set()
        for o in orders:
            dno = o.get("dispatch_no")
            if not dno or not DSP_RE.match(dno):
                ctx.note(f"{tag}: bad dispatch_no {dno!r}")
                ok = False
            if dno in seen:
                ctx.note(f"{tag}: duplicate dispatch_no {dno}")
                ok = False
            seen.add(dno)
            key = (o.get("station_id"), o.get("rec_seq"))
            exp = reported.get(key)
            if not exp:
                ctx.note(f"{tag}: unknown order {key} {dno}")
                ok = False
                continue
            if exp["dispatch_no"] != dno:
                ctx.note(f"{tag}: dno mismatch for {key}: {dno} != {exp['dispatch_no']}")
                ok = False
            if o.get("status") != "DONE":
                ctx.note(f"{tag}: {dno} status={o.get('status')} != DONE")
                ok = False
            if o.get("channel") != exp["channel"] or \
                    abs(float(o.get("peak_mv", -1)) - exp["peak_mv"]) > 1e-9:
                ctx.note(f"{tag}: param drift for {dno}")
                ok = False
            if ack_map.get(dno) != o.get("trip_level"):
                ctx.note(f"{tag}: trip_level mismatch {dno}: "
                         f"reconcile={o.get('trip_level')} confirmed={ack_map.get(dno)}")
                ok = False
        for key, meta in reported.items():
            if meta["dispatch_no"] not in seen:
                ctx.note(f"{tag}: reported order missing: {key} {meta['dispatch_no']}")
                ok = False
            if meta["dispatch_no"] not in ack_map:
                ctx.note(f"{tag}: order never confirmed by client: {meta['dispatch_no']}")
                ok = False
        for c in getattr(ctx, "inflight", []):
            dno = c["dispatch_no"]
            if ack_map.get(dno) is None:
                ctx.note(f"{tag}: stop-spanning in-flight {dno} not completed")
                ok = False
        print(f"[{tag}] orders={len(orders)} duration_ms={dur:.1f} "
              f"all DONE and ack-matched={ok}", flush=True)

    if len(payloads) == 2:
        a = json.dumps(payloads[BASES[0]].get("orders"), sort_keys=True,
                       ensure_ascii=False)
        b = json.dumps(payloads[BASES[1]].get("orders"), sort_keys=True,
                       ensure_ascii=False)
        if a != b:
            ctx.note("reconcile order lists differ between the two dispatch ends")
            ok = False
        else:
            print("[reconcile] both ends return identical order ledgers", flush=True)
    return ok


def reject_stale_tokens(ctx):
    tested = 0
    rejected = 0
    with ctx.lock:
        items = [(d, list(toks)) for d, toks in ctx.stale_tokens.items()
                 if d in ctx.acks]
    for dno, toks in items:
        for tok in toks:
            tested += 1
            st, r, _ = call(ctx.next_base(), "POST", "/ack",
                            {"dispatch_no": dno, "lease_token": tok,
                             "trip_level": 9}, timeout=10)
            if st == 409 and r.get("error") == "stale_or_expired_token":
                rejected += 1
                ctx.bump("stale_rejected")
            else:
                ctx.note(f"stale token not rejected for {dno}: st={st} resp={r}")
    print(f"[stale] {rejected}/{tested} recorded stale tokens rejected with 409",
          flush=True)
    return tested > 0 or not ctx.stale_tokens  # nothing recorded is also fine


def docker_reset_stack():
    """Reset DB + both queues between micro and big in the compose 'all' run."""
    print("[reset] resetting database and queues via docker socket", flush=True)
    sql = ("TRUNCATE orders RESTART IDENTITY; "
           "ALTER SEQUENCE dispatch_seq RESTART WITH 1; "
           "UPDATE queue_meta SET current_queue='old', cutover_state='idle', "
           "from_queue=NULL, to_queue=NULL, started_at=NULL, completed_at=NULL, "
           "duration_ms=NULL, drained=0, cutover_seq=0, updated_at=now() WHERE id=1;")
    cmds = [
        ["docker", "exec", "-u", "postgres", DB_CONTAINER, "psql", "-U",
         "postgres", "-d", "dispatch", "-v", "ON_ERROR_STOP=1", "-c", sql],
        ["docker", "exec", MQ_OLD_CONTAINER, "redis-cli", "FLUSHALL"],
        ["docker", "exec", MQ_NEW_CONTAINER, "redis-cli", "FLUSHALL"],
    ]
    ok = True
    for cmd in cmds:
        try:
            res = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
            if res.returncode != 0:
                print(f"[reset] command failed rc={res.returncode}: "
                      f"{' '.join(cmd[:4])}... stderr={res.stderr.strip()}", flush=True)
                ok = False
        except Exception as e:
            print(f"[reset] command error: {e}", flush=True)
            ok = False
    time.sleep(0.5)  # let dispatch pointer refresher converge to old
    return ok


# ---------------------------------------------------------------------------
# scenarios
# ---------------------------------------------------------------------------

def scenario_micro():
    print(f"[micro] START bases={BASES} seed={SEED} run_base={RUN_BASE}", flush=True)
    ctx = Ctx("micro")
    if not wait_health(ctx):
        print("RESULT: FAIL", flush=True)
        return False
    ok1 = phase_latency_gate(ctx, tag="LAT")
    ok2 = phase_crosscut(ctx)
    ok3 = verify_reconcile(ctx)
    with ctx.lock:
        errs = list(ctx.errors)
        cnt = dict(ctx.counters)
    print(f"[micro] counters={json.dumps(cnt, sort_keys=True)}", flush=True)
    if errs:
        print(f"[micro] {len(errs)} error(s):", flush=True)
        for e in errs[:30]:
            print(f"  - {e}", flush=True)
    ok = ok1 and ok2 and ok3 and not errs
    print("RESULT: PASS" if ok else "RESULT: FAIL", flush=True)
    return ok


def scenario_big():
    print(f"[big] START bases={BASES} orders={NUM_ORDERS} min_old_depth={MIN_OLD_DEPTH} "
          f"workers={WORKERS} reporters={REPORT_WORKERS} seed={SEED} "
          f"run_base={RUN_BASE}", flush=True)
    ctx = Ctx("big")
    ctx.inflight = []
    if not wait_health(ctx):
        print("RESULT: FAIL", flush=True)
        return False

    ok = True
    ok = phase_latency_gate(ctx, tag="LAT") and ok

    # --- build the >=5000 old-queue backlog with dual-end reporters --------
    shard_size = max(1, NUM_ORDERS // REPORT_WORKERS)
    shards = [list(range(s, min(NUM_ORDERS, s + shard_size)))
              for s in range(0, NUM_ORDERS, shard_size)]
    reporters = [threading.Thread(target=report_shard, args=(ctx, sid, idx),
                                  daemon=True)
                 for sid, idx in enumerate(shards)]
    for t in reporters:
        t.start()

    depth_seen = 0
    depth_deadline = time.time() + 120
    depth_at_trigger = None
    while time.time() < depth_deadline:
        d = poll_old_depth()
        if d is not None:
            depth_seen = max(depth_seen, d)
        if d is not None and d >= MIN_OLD_DEPTH:
            depth_at_trigger = d
            break
        if all(not t.is_alive() for t in reporters):
            break
        time.sleep(0.05)
    print(f"[backlog] max old depth observed={depth_seen} "
          f"depth_at_trigger={depth_at_trigger} reported={len(ctx.reported)}",
          flush=True)
    if depth_at_trigger is None:
        ctx.note(f"old queue never reached depth {MIN_OLD_DEPTH} "
                 f"(max={depth_seen})")
        ok = False
    else:
        print(f"[backlog] old depth {depth_at_trigger} >= {MIN_OLD_DEPTH}; "
              f"starting mixed workload + cutover", flush=True)

    # --- continuous claim/ack/timeout pool ----------------------------------
    workers = [threading.Thread(target=worker_loop, args=(ctx, wid), daemon=True)
               for wid in range(WORKERS)]
    for w in workers:
        w.start()

    # --- cutover race (409 while draining, 200 after, <1s) -------------------
    race_ok, _ = run_cutover_race(ctx)
    ok = race_ok and ok

    # --- both-end consistency + old depth stays 0 ---------------------------
    ok = verify_status_consistency(ctx, None) and ok

    # --- hold four 3s leases across the old-queue shutdown ------------------
    for _ in range(4):
        st, c, _ = call(ctx.next_base(), "POST", "/claim",
                        {"lease_ms": 3000, "wait_ms": 1500}, timeout=10)
        if st == 200:
            ctx.inflight.append(c)
            with ctx.lock:
                ctx.stale_tokens.setdefault(c["dispatch_no"], []).append(
                    c["lease_token"])
            print(f"[inflight] holding {c['dispatch_no']} lease=3000ms across "
                  f"old MQ stop (remaining={c.get('lease_remaining_ms')}ms)",
                  flush=True)
        else:
            ctx.note(f"pre-stop inflight claim failed: st={st} resp={c}")
            ok = False

    # reporters should be done; give them time to finish their resends
    for t in reporters:
        t.join(timeout=120)
    if any(t.is_alive() for t in reporters):
        ctx.note("reporter threads did not finish in time")
        ok = False

    # --- stop the old queue --------------------------------------------------
    if not stop_old_mq(ctx):
        ok = False

    # --- everything must settle to DONE -------------------------------------
    expected = len(ctx.reported)
    deadline = time.time() + GLOBAL_DEADLINE_S
    n = 0
    while time.time() < deadline:
        with ctx.lock:
            n = len(ctx.acks)
        if n >= expected:
            break
        time.sleep(0.2)
    print(f"[drain] acks confirmed {n}/{expected}", flush=True)
    if n < expected:
        ctx.note(f"timeout waiting for completion: acked={n}/{expected}")
        ok = False
    ctx.workers_stop.set()
    for w in workers:
        w.join(timeout=10)

    # --- stale credentials must all be rejected -----------------------------
    reject_stale_tokens(ctx)

    # --- dual-end reconciliation against confirmed receipts -----------------
    ok = verify_reconcile(ctx) and ok

    for b in BASES:
        st, s, _ = call(b, "GET", "/status", timeout=10)
        if st == 200:
            print(f"[status-final] {b}: {json.dumps(s, ensure_ascii=False)}",
                  flush=True)

    with ctx.lock:
        errs = list(ctx.errors)
        cnt = dict(ctx.counters)
        collisions = [d for d, k in ctx.dispatch_nos.items()]
    print(f"[summary] counters={json.dumps(cnt, sort_keys=True)}", flush=True)
    print(f"[summary] unique dispatch numbers={len(ctx.dispatch_nos)} "
          f"orders_reported={len(ctx.reported)} acks={len(ctx.acks)}", flush=True)
    if errs:
        print(f"[summary] {len(errs)} error(s):", flush=True)
        for e in errs[:60]:
            print(f"  - {e}", flush=True)
    final_ok = ok and not errs and len(ctx.dispatch_nos) == len(ctx.reported)
    if final_ok:
        print("RESULT: PASS", flush=True)
        return True
    print("RESULT: FAIL", flush=True)
    return False


def main(argv):
    scenario = None
    for a in argv[1:]:
        if not a.startswith("-"):
            scenario = a.lower()
    scenario = scenario or SCENARIO
    print(f"[stress] scenario={scenario} pid={os.getpid()} "
          f"bases={BASES} target_primary={BASE_A}", flush=True)
    if not wait_health(Ctx("boot"), timeout_s=120):
        print("[FATAL] dispatch service not healthy on any end", flush=True)
        print("RESULT: FAIL", flush=True)
        return 1

    if scenario == "micro":
        return 0 if scenario_micro() else 1
    if scenario == "big":
        return 0 if scenario_big() else 1
    if scenario == "all":
        ok_micro = scenario_micro()
        if DOCKER_RESET:
            docker_reset_stack()
        ok_big = scenario_big()
        print(f"[all] micro={'PASS' if ok_micro else 'FAIL'} "
              f"big={'PASS' if ok_big else 'FAIL'}", flush=True)
        return 0 if (ok_micro and ok_big) else 1
    print(f"[FATAL] unknown scenario {scenario!r}", flush=True)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
