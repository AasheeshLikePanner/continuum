#!/usr/bin/env python3
"""Sample real CPU, RSS, and per-reactor load during a live 100K run."""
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
LG = "http://127.0.0.1:9101"
HZ = os.sysconf("SC_CLK_TCK")


def get(url, timeout=2):
    return json.load(urllib.request.urlopen(url, timeout=timeout))


def post(url, timeout=10):
    return urllib.request.urlopen(urllib.request.Request(url, method="POST"), timeout=timeout).read()


def cpu_ticks(pid):
    try:
        with open(f"/proc/{pid}/stat") as f:
            parts = f.read().split()
        return int(parts[13]) + int(parts[14])
    except Exception:
        return None


def rss_bytes(pid):
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
    except Exception:
        return None
    return None


def procs(pattern):
    out = subprocess.run(["pgrep", "-f", pattern], capture_output=True, text=True).stdout
    return [int(x) for x in out.split()]


def main():
    conns = int(sys.argv[1]) if len(sys.argv) > 1 else 100000
    rate = int(sys.argv[2]) if len(sys.argv) > 2 else 1
    reactors = int(sys.argv[3]) if len(sys.argv) > 3 else 4

    try:
        old = get(ADMIN + "/stats", timeout=1)
        os.kill(old["owner"]["pid"], signal.SIGTERM)
        time.sleep(0.7)
    except Exception:
        pass
    subprocess.run(["pkill", "-f", "bin/loadgen"], check=False)
    time.sleep(0.3)

    slog = open(f"{OUT}/monitor-server.log", "w")
    server = subprocess.Popen(
        [f"{WORK}/bin/continuum", "--listen", "127.0.0.1:9000", "--admin", "127.0.0.1:9001",
         "--reactors", str(reactors), "--interval", "1s", "--next-binary", f"{WORK}/bin/continuum"],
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
         "--admin", "127.0.0.1:9101", "--server-admin", ADMIN, "--json", f"{OUT}/monitor.json"],
        stdout=open(f"{OUT}/monitor-loadgen.log", "w"), stderr=open(f"{OUT}/monitor-loadgen.err", "w"))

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

    owners = procs("bin/continuum")
    pids = owners + [loadgen.pid]
    before = {p: cpu_ticks(p) for p in pids}
    t0 = time.time()
    time.sleep(6.0)
    elapsed = time.time() - t0
    after = {p: cpu_ticks(p) for p in pids}

    st = get(ADMIN + "/stats")
    lg = get(LG + "/stats")
    print(json.dumps({
        "conns": conns,
        "rate": rate,
        "reactors": reactors,
        "elapsed_s": round(elapsed, 3),
        "cpu_cores": {str(p): round((after[p] - before[p]) / HZ / elapsed, 3) for p in pids},
        "rss_bytes": {str(p): rss_bytes(p) for p in pids},
        "server_active": st["counters"]["active"],
        "reactor_active": [r["active"] for r in st["reactors"]],
        "reactor_timers": [r["timers"] for r in st["reactors"]],
        "missed_schedules": st["counters"]["missed_schedules"],
        "lg_sent": lg["counters"]["client_frames_sent"],
        "lg_acked": lg["counters"]["client_frames_acked"],
        "lg_missed": lg["counters"].get("missed_schedules"),
        "lg_rss": rss_bytes(loadgen.pid),
    }, indent=1), flush=True)

    post(LG + "/stop-sending")
    loadgen.wait(timeout=300)


if __name__ == "__main__":
    main()
