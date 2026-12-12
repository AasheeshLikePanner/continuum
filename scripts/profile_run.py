#!/usr/bin/env python3
"""Capture CPU/heap profiles and runtime telemetry during a 100K steady run.

The measurements are real: profiles come from each process's admin pprof
endpoint, runtime metrics from Go's runtime/metrics, and the ACK decomposition
from the wire timestamps.
"""
import json
import os
import signal
import subprocess
import sys
import threading
import time
import urllib.request

WORK = "/work"
OUT = "/tmp/ct"
ADMIN = "http://127.0.0.1:9001"
LG = "http://127.0.0.1:9101"
HZ = os.sysconf("SC_CLK_TCK")


def get(url, timeout=5):
    return json.load(urllib.request.urlopen(url, timeout=timeout))


def post(url, timeout=10):
    return urllib.request.urlopen(urllib.request.Request(url, method="POST"), timeout=timeout).read()


def raw(url, timeout=120):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return r.read()


def cpu_ticks(pid):
    try:
        with open(f"/proc/{pid}/stat") as f:
            p = f.read().split()
        return int(p[13]) + int(p[14])
    except Exception:
        return 0


def main():
    tag = sys.argv[1] if len(sys.argv) > 1 else "baseline"
    conns = int(sys.argv[2]) if len(sys.argv) > 2 else 100000
    rate = int(sys.argv[3]) if len(sys.argv) > 3 else 1
    profile_s = int(sys.argv[4]) if len(sys.argv) > 4 else 20

    try:
        old = get(ADMIN + "/stats", timeout=1)
        os.kill(old["owner"]["pid"], signal.SIGTERM)
        time.sleep(0.8)
    except Exception:
        pass
    subprocess.run(["pkill", "-f", "bin/loadgen"], check=False)
    time.sleep(0.3)

    slog = open(f"{OUT}/{tag}-server.log", "w")
    server = subprocess.Popen(
        [f"{WORK}/bin/continuum", "--listen", "127.0.0.1:9000", "--admin", "127.0.0.1:9001",
         "--reactors", "4", "--interval", "1s", "--next-binary", f"{WORK}/bin/continuum"],
        stdout=slog, stderr=subprocess.STDOUT)
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            get(ADMIN + "/health", timeout=1)
            break
        except Exception:
            time.sleep(0.1)

    loadgen = subprocess.Popen(
        [f"{WORK}/bin/loadgen", "--conns", str(conns), "--rate", str(rate),
         "--connect-rate", os.environ.get("CONNECT_RATE", "2000"),
         "--source-ips", "127.0.0.2,127.0.0.3,127.0.0.4,127.0.0.5,127.0.0.6,127.0.0.7,127.0.0.8,127.0.0.9",
         "--admin", "127.0.0.1:9101", "--server-admin", ADMIN, "--json", f"{OUT}/{tag}.json"],
        stdout=open(f"{OUT}/{tag}-loadgen.log", "w"), stderr=open(f"{OUT}/{tag}-loadgen.err", "w"))

    deadline = time.time() + 120
    while time.time() < deadline:
        try:
            if get(LG + "/ping", timeout=1)["established"] == conns:
                break
        except Exception:
            pass
        time.sleep(1)
    else:
        raise SystemExit("not established")
    time.sleep(2)

    # CPU counters and a measurement window around the profiling interval.
    srv_pid = get(ADMIN + "/stats")["owner"]["pid"]
    pids = [srv_pid, loadgen.pid]
    before = {p: cpu_ticks(p) for p in pids}
    t0 = time.time()
    post(LG + "/window/start")
    results = {}

    def fetch(name, url):
        try:
            results[name] = raw(url, timeout=profile_s + 60)
        except Exception as e:
            results[name] = None
            print(f"{name}: {e}", file=sys.stderr)

    threads = [
        threading.Thread(target=fetch, args=("server_cpu", ADMIN + f"/debug/pprof/profile?seconds={profile_s}")),
        threading.Thread(target=fetch, args=("loadgen_cpu", LG + f"/debug/pprof/profile?seconds={profile_s}")),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.time() - t0
    after = {p: cpu_ticks(p) for p in pids}
    post(LG + "/window/stop")

    for name in ("server_cpu", "loadgen_cpu"):
        if results.get(name):
            with open(f"{OUT}/{tag}-{name}.pprof", "wb") as f:
                f.write(results[name])
    with open(f"{OUT}/{tag}-server-heap.pprof", "wb") as f:
        f.write(raw(ADMIN + "/debug/pprof/heap?gc=1", timeout=60))
    with open(f"{OUT}/{tag}-loadgen-heap.pprof", "wb") as f:
        f.write(raw(LG + "/debug/pprof/heap?gc=1", timeout=60))

    srv = get(ADMIN + "/stats")
    lg = get(LG + "/stats")
    lg_rt = get(LG + "/runtime")
    report = {
        "tag": tag,
        "conns": conns,
        "rate": rate,
        "profile_seconds": profile_s,
        "elapsed_s": round(elapsed, 3),
        "cpu_cores": {str(p): round((after[p] - before[p]) / HZ / elapsed, 3) for p in pids},
        "server": {
            "rss": srv["runtime"]["rss_bytes"],
            "heap": srv["runtime"]["heap_alloc_bytes"],
            "stack": srv["runtime"]["stack_inuse_bytes"],
            "gc": srv["runtime"]["gc_count"],
            "gc_pause_ns": srv["runtime"]["gc_pause_total_ns"],
            "sched": srv["runtime"],
            "reactors": srv["reactors"],
            "counters": srv["counters"],
            "handoff": srv["handoff"],
            "batch": srv["batch"],
        },
        "loadgen": {
            "rss": lg["runtime"]["rss_bytes"],
            "heap": lg["runtime"]["heap_alloc_bytes"],
            "stack": lg["runtime"]["stack_inuse_bytes"],
            "gc": lg["runtime"]["gc_count"],
            "gc_pause_ns": lg["runtime"]["gc_pause_total_ns"],
            "sched": lg_rt,
            "counters": lg["counters"],
            "ack_latency": lg["ack_latency"],
            "schedule_lag": lg["schedule_lag"],
            "write_latency": lg["write_latency"],
            "upstream": lg["upstream"],
            "server_proc": lg["server_proc"],
            "downstream": lg["downstream"],
            "ack_process": lg["ack_process"],
            "ack_from_write": lg["ack_from_write"],
            "window_ack": lg["window_ack"],
        },
    }
    with open(f"{OUT}/{tag}-profile.json", "w") as f:
        json.dump(report, f, indent=1)
    print(json.dumps(report, indent=1), flush=True)

    post(LG + "/stop-sending")
    loadgen.wait(timeout=300)


if __name__ == "__main__":
    main()
