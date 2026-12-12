#!/usr/bin/env python3
"""Drive one measured handoff window against a live continuum instance.

Everything here is real telemetry: the loadgen window histogram counts only
ACKs observed between /window/start and /window/stop, and the server stats are
read from the promoted process after the handoff commits.
"""
import json
import os
import signal
import subprocess
import sys
import time
import urllib.request

WORK = "/work"
OUT = "/tmp/ct"
ADMIN = "http://127.0.0.1:9001"
LOADGEN_ADMIN = "http://127.0.0.1:9101"


def get(url, timeout=2):
    return json.load(urllib.request.urlopen(url, timeout=timeout))


def post(url, timeout=10):
    req = urllib.request.Request(url, method="POST")
    return urllib.request.urlopen(req, timeout=timeout).read()


def wait_http(url, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            return get(url)
        except Exception:
            time.sleep(0.1)
    raise SystemExit(f"timeout waiting for {url}")


def main():
    conns = int(sys.argv[1]) if len(sys.argv) > 1 else 100000
    rate = int(sys.argv[2]) if len(sys.argv) > 2 else 1
    tag = sys.argv[3] if len(sys.argv) > 3 else "win"
    mode = sys.argv[4] if len(sys.argv) > 4 else "upgrade"

    # Stop any previous owner gracefully so the listener is released.
    try:
        old = get(ADMIN + "/stats", timeout=1)
        os.kill(old["owner"]["pid"], signal.SIGTERM)
        time.sleep(0.7)
    except Exception:
        pass
    subprocess.run(["pkill", "-f", "bin/loadgen"], check=False)
    time.sleep(0.4)

    server_log = open(f"{OUT}/{tag}-server.log", "w")
    server = subprocess.Popen(
        [
            f"{WORK}/bin/continuum",
            "--listen", "127.0.0.1:9000",
            "--admin", "127.0.0.1:9001",
            "--reactors", "4",
            "--interval", "1s",
            "--next-binary", f"{WORK}/bin/continuum",
        ],
        stdout=server_log,
        stderr=subprocess.STDOUT,
    )
    wait_http(ADMIN + "/health", timeout=15)

    lg_err = open(f"{OUT}/{tag}-loadgen.err", "w")
    loadgen = subprocess.Popen(
        [
            f"{WORK}/bin/loadgen",
            "--conns", str(conns),
            "--rate", str(rate),
            "--connect-rate", os.environ.get("CONNECT_RATE", "2000"),
            "--source-ips", "127.0.0.2,127.0.0.3,127.0.0.4,127.0.0.5,127.0.0.6,127.0.0.7,127.0.0.8,127.0.0.9",
            "--admin", "127.0.0.1:9101",
            "--server-admin", ADMIN,
            "--json", f"{OUT}/{tag}.json",
        ],
        stdout=open(f"{OUT}/{tag}-loadgen.log", "w"),
        stderr=lg_err,
    )
    print(f"server pid={server.pid} loadgen pid={loadgen.pid}", flush=True)

    deadline = time.time() + 120
    while time.time() < deadline:
        try:
            st = get(LOADGEN_ADMIN + "/ping", timeout=1)
            est = st["established"]
        except Exception:
            est = 0
        if est == conns:
            break
        time.sleep(1)
    else:
        raise SystemExit("connections did not establish")

    s = get(ADMIN + "/stats")
    print(f"established={est} owner_pid={s['owner']['pid']} active={s['counters']['active']}", flush=True)

    # Let the steady state settle, then open the measurement window.
    time.sleep(2)
    post(LOADGEN_ADMIN + "/window/start")
    time.sleep(0.5)

    before = get(ADMIN + "/stats")
    t0 = time.time()
    promoted = None
    if mode == "upgrade":
        post(ADMIN + "/upgrade")
        target = before["owner"]["incarnation"] + 1
        while time.time() - t0 < 60:
            try:
                cur = get(ADMIN + "/stats", timeout=1)
            except Exception:
                time.sleep(0.05)
                continue
            if cur["owner"]["incarnation"] == target:
                promoted = cur
                break
            time.sleep(0.05)
        wall = time.time() - t0
        if promoted is None:
            raise SystemExit("handoff did not promote within 60s")
        # Keep the window open briefly after promotion, then close it.
        time.sleep(1.0)
    else:
        # Same 3.5s window as the upgrade run: 0.5s lead-in, 2s steady,
        # 1s tail, so the two histograms are directly comparable.
        time.sleep(3.0)
        wall = 3.5
    window = json.loads(post(LOADGEN_ADMIN + "/window/stop"))
    after = get(ADMIN + "/stats")

    report = {
        "conns": conns,
        "rate_per_conn_per_s": rate,
        "wall_seconds": round(wall, 4),
        "owner_before": before["owner"],
        "owner_after": after["owner"],
        "active_after": after["counters"]["active"],
        "handoff": after["handoff"],
        "batch": after["batch"],
        "migration": after["migration"],
        "migration_counters": {
            k: after["counters"][k]
            for k in (
                "migration_batches", "migration_conns", "migration_bytes",
                "migration_aborts", "migration_ambiguous", "listener_transfers",
                "adopted_in", "active",
            )
        },
        "window_ack": window["ack_latency"],
        "rss_bytes_after": after["runtime"]["rss_bytes"],
    }
    with open(f"{OUT}/{tag}-window.json", "w") as f:
        json.dump(report, f, indent=1)
    print(json.dumps(report, indent=1), flush=True)

    # Stop traffic and let the run finish cleanly.
    try:
        post(LOADGEN_ADMIN + "/stop-sending")
    except Exception as e:
        print("stop-sending:", e, file=sys.stderr)
    loadgen.wait(timeout=300)
    print(f"loadgen exit={loadgen.returncode}", flush=True)
    print(open(f"{OUT}/{tag}-loadgen.err").read(), flush=True)


if __name__ == "__main__":
    main()
