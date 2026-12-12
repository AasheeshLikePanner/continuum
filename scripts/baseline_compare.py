#!/usr/bin/env python3
"""Compare the conventional goroutine-per-connection server against Continuum.

Both servers speak the same wire protocol and face the same sharded load
generators with the same connection count and message rate. Rates come from
load generator counters over a measured interval, so the numbers are real
observations, not estimates. The baseline has no upgrade, so it is compared on
steady-state cost only.

Usage: baseline_compare.py [conns] [rate] [seconds] [shards]
Output: /tmp/ct/baseline-compare.json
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
LISTEN = "127.0.0.1:9000"
SRC_IPS = "127.0.0.2,127.0.0.3,127.0.0.4,127.0.0.5,127.0.0.6,127.0.0.7,127.0.0.8,127.0.0.9"


def get(url, timeout=3):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.load(r)


def post(url, timeout=10):
    req = urllib.request.Request(url, method="POST")
    return urllib.request.urlopen(req, timeout=timeout).read()


def wait_http(url, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            return get(url)
        except Exception:
            time.sleep(0.2)
    raise SystemExit(f"timeout waiting for {url}")


def wait_free(admin_port, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            get(f"http://127.0.0.1:{admin_port}/health", timeout=0.3)
            time.sleep(0.2)
        except Exception:
            return
    raise SystemExit(f"port {admin_port} still busy")


def cpu_seconds(pid, hz):
    try:
        with open(f"/proc/{pid}/stat") as f:
            p = f.read().split()
        return (int(p[13]) + int(p[14])) / hz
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


def run_one(tag, server_bin, conns, rate, seconds, shards):
    print(f"\n=== {tag} ===", flush=True)
    wait_free(9001)
    subprocess.run(["pkill", "-x", "loadgen"], check=False)
    subprocess.run(["pkill", "-x", os.path.basename(server_bin)], check=False)
    time.sleep(0.5)

    log = open(f"{OUT}/{tag}-server.log", "w")
    args = [server_bin, "--listen", LISTEN, "--admin", "127.0.0.1:9001"]
    if os.path.basename(server_bin) != "baseline":
        args += ["--reactors", "4"]
    server = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
    # At 100K connections a goroutine-per-connection server can delay its own
    # admin goroutine for tens of seconds; give it a long, explicit budget
    # instead of reporting a false startup failure.
    wait_http("http://127.0.0.1:9001/health", 240)
    stats0 = get("http://127.0.0.1:9001/stats")
    srv_pid = stats0.get("owner", {}).get("pid") or stats0.get("pid") or server.pid

    hz = os.sysconf("SC_CLK_TCK")
    per = [conns // shards + (1 if i < conns % shards else 0) for i in range(shards)]
    gens, admins = [], []
    for i, n in enumerate(per):
        admin = f"127.0.0.1:{9101 + i}"
        admins.append(admin)
        path = f"{OUT}/{tag}-loadgen-{i}.json" if shards > 1 else f"{OUT}/{tag}-loadgen.json"
        gens.append(subprocess.Popen(
            [f"{WORK}/bin/loadgen", "--conns", str(n), "--rate", str(rate),
             "--connect-rate", "2000", "--addr", LISTEN, "--admin", admin,
             # Each shard must not drain on its own: the first drain would end
             # every stream. A deliberately unreachable URL is ignored and the
             # harness drains once, after all shards report zero pending frames.
             "--server-admin", "http://127.0.0.1:1", "--source-ips", SRC_IPS,
             "--json", path],
            stdout=open(f"{OUT}/{tag}-loadgen-{i}.log", "w"), stderr=subprocess.STDOUT))
    deadline = time.time() + 180
    while time.time() < deadline:
        try:
            if sum(get(f"http://{a}/ping")["established"] for a in admins) == conns:
                break
        except Exception:
            pass
        time.sleep(1)
    else:
        raise SystemExit("connections did not establish")

    time.sleep(2)
    p0 = [get(f"http://{a}/ping") for a in admins]
    c0 = cpu_seconds(srv_pid, hz)
    t0 = time.time()
    time.sleep(seconds)
    t1 = time.time()
    p1 = [get(f"http://{a}/ping") for a in admins]
    c1 = cpu_seconds(srv_pid, hz)

    def total(ps, key):
        return sum(p[key] for p in ps)

    elapsed = t1 - t0
    try:
        st = get("http://127.0.0.1:9001/stats", timeout=120)
    except Exception:
        st = {}
    result = {
        "tag": tag,
        "conns": conns,
        "shards": shards,
        "measured_s": round(elapsed, 3),
        "client_msgs_per_s": (total(p1, "sent") - total(p0, "sent")) / elapsed,
        "client_acked_per_s": (total(p1, "acked") - total(p0, "acked")) / elapsed,
        "server_frames_per_s": (total(p1, "received") - total(p0, "received")) / elapsed,
        "server_cpu_cores": round((c1 - c0) / elapsed, 3) if c0 is not None else None,
        "server_rss_bytes": rss_bytes(srv_pid),
        "server_fds": st.get("runtime", {}).get("fds") or len(os.listdir(f"/proc/{srv_pid}/fd")),
        "server_goroutines": st.get("runtime", {}).get("goroutines"),
    }

    for a in admins:
        try:
            post(f"http://{a}/stop-sending", 10)
        except Exception:
            pass
    # Wait for every shard to have all frames acknowledged, then drain once.
    drain_deadline = time.time() + 120
    while time.time() < drain_deadline:
        try:
            pending = sum(get(f"http://{a}/ping")["sent"] - get(f"http://{a}/ping")["acked"]
                          for a in admins)
        except Exception:
            pending = -1
        if pending == 0:
            break
        time.sleep(0.5)
    try:
        post("http://127.0.0.1:9001/drain", 30)
    except Exception as e:
        print(f"drain request failed: {e}", flush=True)
    for g in gens:
        try:
            g.wait(timeout=180)
        except subprocess.TimeoutExpired:
            g.kill()
    files = [f"{OUT}/{tag}-loadgen-{i}.json" if shards > 1 else f"{OUT}/{tag}-loadgen.json"
             for i in range(shards)]
    violations = clean = established = 0
    for path in files:
        if not os.path.exists(path):
            continue
        d = json.load(open(path))
        violations += d["violations"]
        clean += d["clean_ends"]
        established += d["established"]
    result["violations"] = violations
    result["clean_ends"] = clean
    result["established"] = established

    try:
        st = get("http://127.0.0.1:9001/stats", timeout=120)
        result["final_fds"] = st.get("runtime", {}).get("fds")
    except Exception:
        result["final_fds"] = None
    for pid in {srv_pid, server.pid}:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
    try:
        server.wait(timeout=20)
    except subprocess.TimeoutExpired:
        server.kill()
    print(json.dumps(result, indent=1), flush=True)
    return result


def main():
    conns = int(sys.argv[1]) if len(sys.argv) > 1 else 100000
    rate = int(sys.argv[2]) if len(sys.argv) > 2 else 1
    seconds = int(sys.argv[3]) if len(sys.argv) > 3 else 60
    shards = int(sys.argv[4]) if len(sys.argv) > 4 else 4
    os.makedirs(OUT, exist_ok=True)
    out = {"conns": conns, "rate": rate, "seconds": seconds, "shards": shards, "runs": []}
    try:
        out["runs"].append(run_one("baseline", f"{WORK}/bin/baseline", conns, rate, seconds, shards))
        out["runs"].append(run_one("continuum-noupgrade", f"{WORK}/bin/continuum", conns, rate, seconds, shards))
    finally:
        with open(f"{OUT}/baseline-compare.json", "w") as f:
            json.dump(out, f, indent=1)
    for r in out["runs"]:
        print(f"{r['tag']}: acked/s={r['client_acked_per_s']:.0f} "
              f"server cpu={r['server_cpu_cores']} cores rss={r['server_rss_bytes']} "
              f"violations={r['violations']}", flush=True)


if __name__ == "__main__":
    main()
