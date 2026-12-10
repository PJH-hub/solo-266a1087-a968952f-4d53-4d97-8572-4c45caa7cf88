"""Local end-to-end acceptance simulation without Docker.

Injects in-process stand-ins for flask / redis / psycopg2, imports the real
dispatch/app.py ONCE, and serves it over real HTTP on TWO ports
(127.0.0.1:18000 and :18001) — two threads of the same process sharing the
same fake Postgres/Redis state, exactly like two active-active containers
sharing one database and two queue containers.

It then runs the REAL stress/stress.py twice as subprocesses:
  1. SCENARIO=micro  — 40-waiter latency gate + pre-cutover cross-queue claim;
  2. state reset;
  3. SCENARIO=big    — 5000+ backlog, dual-end load, cutover race/409,
                       consistency, file-signalled stop of the fake old queue,
                       drain and dual-end reconcile.

The old queue is "stopped" (all its operations start failing) when the big
client writes the SIM_STOP_FILE path (the same hook the client uses for the
docker-based stop in Compose).

Usage:  python3 tests/sim/run_sim.py
Env:    SIM_ORDERS (default 5400), SIM_WORKERS (40), SIM_SEED (42),
        SIM_PORT (18000). Exit code 0 = both scenarios PASS.
"""

import json
import os
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
sys.path.insert(0, HERE)

import fake_flask  # noqa: E402
import fake_pg  # noqa: E402
import fake_redis  # noqa: E402

sys.modules["flask"] = fake_flask
sys.modules["redis"] = fake_redis
sys.modules["psycopg2"] = fake_pg
sys.modules["psycopg2.pool"] = fake_pg.pool
sys.modules["psycopg2.extras"] = fake_pg.extras

os.environ["DB_DSN"] = "fake"
os.environ["REDIS_OLD_URL"] = "redis://fake-old/0"
os.environ["REDIS_NEW_URL"] = "redis://fake-new/0"
os.environ.setdefault("SWEEP_INTERVAL_MS", "100")
os.environ.setdefault("POINTER_REFRESH_MS", "10")
os.environ.setdefault("CLAIM_POLL_MS", "100")

sys.path.insert(0, os.path.join(ROOT, "dispatch"))
import app as dispatch  # noqa: E402

PORT_A = int(os.environ.get("SIM_PORT", "18000"))
PORT_B = PORT_A + 1
OLD_URL = os.environ["REDIS_OLD_URL"]
STOP_FLAG = f"/tmp/gsb-sim-stop-{os.getpid()}.flag"


class Handler(BaseHTTPRequestHandler):
    def _handle(self, method):
        path = self.path.split("?", 1)[0]
        view = dispatch.app.routes.get((method, path))
        if view is None:
            self._send(404, {"error": "not_found"})
            return
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        fake_flask.set_body(json.loads(raw) if raw else None)
        try:
            result = view()
        except Exception as exc:  # surface server bugs as 500s to the client
            self._send(500, {"error": f"internal: {exc!r}"})
            return
        if isinstance(result, tuple):
            resp, code = result
        else:
            resp, code = result, 200
        self._send(code, resp.payload)

    def _send(self, code, obj):
        data = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self._handle("GET")

    def do_POST(self):
        self._handle("POST")

    def log_message(self, *args):
        pass


def serve(port):
    # Larger accept backlog so a synchronized burst of connections (the
    # 40-waiter gate / cutover race) is not reset under the stdlib server.
    class SimHTTPServer(ThreadingHTTPServer):
        request_queue_size = 256
        daemon_threads = True

    server = SimHTTPServer(("127.0.0.1", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def reset_sim_state():
    fake_pg.reset()
    fake_redis.reset_all()
    dispatch.set_local_pointer("old")
    time.sleep(0.05)  # let the pointer refresher observe the reset row


def watch_stop_flag():
    """When the big client writes STOP_FLAG, kill the fake old queue."""
    flag = Path(STOP_FLAG)
    deadline = time.time() + 600
    while time.time() < deadline:
        if flag.exists():
            time.sleep(0.1)
            fake_redis.kill(OLD_URL)
            print("[sim] old queue container stopped (simulated docker stop)",
                  flush=True)
            try:
                flag.unlink()
            except OSError:
                pass
            return
        time.sleep(0.05)


def run_stress_scenario(scenario, extra_env, timeout=600):
    env = dict(os.environ)
    env.update({
        "DISPATCH_URLS": f"http://127.0.0.1:{PORT_A},http://127.0.0.1:{PORT_B}",
        "SCENARIO": scenario,
        "STOP_OLD_MQ": "0",
        "DOCKER_RESET": "0",
        "SEED": os.environ.get("SIM_SEED", "42"),
        "GLOBAL_DEADLINE_S": "240",
        # The sandbox cgroup caps tasks (pids.max); the fake server spawns one
        # thread per request, so keep the sim's load-pool modest. The 40-way
        # latency gate is still exercised at full size by the micro scenario.
        "LATENCY_LIMIT_S": os.environ.get("SIM_LATENCY_LIMIT", "0.5"),
        "CUTOVER_CLIENT_MAX_S": os.environ.get("SIM_CUTOVER_CLIENT_MAX_S", "3.0"),
    })
    env.update(extra_env)
    stress = os.path.join(ROOT, "stress", "stress.py")
    try:
        proc = subprocess.run([sys.executable, "-I", stress], env=env,
                              timeout=timeout)
        return proc.returncode
    except subprocess.TimeoutExpired:
        print(f"[sim] {scenario} stress client timed out", flush=True)
        return 1


def main():
    Path(STOP_FLAG).unlink(missing_ok=True)
    server_a = serve(PORT_A)
    server_b = serve(PORT_B)
    print(f"[sim] two dispatch ends listening on 127.0.0.1:{PORT_A} and "
          f":{PORT_B}", flush=True)
    threading.Thread(target=watch_stop_flag, daemon=True).start()

    failures = []

    print("\n========== SIM SCENARIO 1/2: micro ==========", flush=True)
    rc_micro = run_stress_scenario("micro", {}, timeout=180)
    print(f"[sim] micro client rc={rc_micro}", flush=True)
    if rc_micro != 0:
        failures.append("micro")

    print("\n========== resetting sim state for big ==========", flush=True)
    reset_sim_state()

    print("\n========== SIM SCENARIO 2/2: big ==========", flush=True)
    rc_big = run_stress_scenario("big", {
        "NUM_ORDERS": os.environ.get("SIM_ORDERS", "5400"),
        "MIN_OLD_DEPTH": os.environ.get("SIM_MIN_DEPTH", "5000"),
        "WORKERS": os.environ.get("SIM_WORKERS", "24"),
        "REPORT_WORKERS": os.environ.get("SIM_REPORT_WORKERS", "8"),
        "STOP_OLD_MQ": f"file:{STOP_FLAG}",
    }, timeout=900)
    print(f"[sim] big client rc={rc_big}", flush=True)
    if rc_big != 0:
        failures.append("big")

    server_a.shutdown()
    server_b.shutdown()
    if failures:
        print(f"[sim] FAILED scenarios: {failures}", flush=True)
        return 1
    print("[sim] ALL SIM SCENARIOS PASS", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
