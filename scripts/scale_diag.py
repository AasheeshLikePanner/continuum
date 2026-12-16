#!/usr/bin/env python3
"""Timestamp-aligned scale diagnostics for Continuum bench runs.

Samples, every DIAG_INTERVAL seconds, while a `bench` run is in flight:
  - /proc/stat per-CPU plus user/system/irq/softirq field deltas
  - /proc/softirqs per-CPU (NET_RX, NET_TX, TIMER, SCHED, RCU)
  - /proc/net/softnet_stat per-CPU (processed, dropped, squeezed, time_squeeze)
  - /proc/net/snmp + /proc/net/netstat (TCP retrans, drops, aborts, listen overflows)
  - /proc/net/stat/nf_conntrack per-CPU (search_restart, insert_failed, drop, early_drop, clashres)
  - /proc/sys/net/netfilter/nf_conntrack_count
  - /proc/net/sockstat + /proc/net/sockstat6 (TCP inuse, orphan, tw, alloc, mem)
  - per-process CPU (all comms, including ksoftirqd/kworker kernel threads) and RSS
  - per-thread CPU and /proc/<tid>/schedstat runqueue wait for continuum/loadgen
  - loadgen /debug/loop and server /stats snapshots (every LOOP_INTERVAL)

Usage:
  scripts/scale_diag.py --out DIR --tag TAG --conns 250000 --duration 40s \
      --upgrades 1 --server-cpus 0-7 --loadgen-cpus 8-15

The script refuses to start until the host is clean of leftover continuum,
loadgen and bench processes and conntrack/TIME_WAIT occupancy has drained.
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import threading
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.path.join(ROOT, "bin")
HZ = os.sysconf("SC_CLK_TCK")
PAGE = os.sysconf("SC_PAGE_SIZE")

WATCH_COMMS = ("continuum", "loadgen", "bench")
KERNEL_COMM_PREFIXES = ("ksoftirqd", "kworker", "kswapd", "kcompactd", "migration", "rcu", "rcuc", "kthreadd")

FEATURE_ENV = {
    "CONTINUUM_SNAPSHOT_ARENA": "1",
    "CONTINUUM_COMBINE_DUE_DATA": "1",
    "CONTINUUM_PIPELINE_PREPARE": "1",
    "CONTINUUM_INDEXED_SESSIONS": "1",
    "CONTINUUM_VERIFIER_BUCKETS": "1",
    "CONTINUUM_BUCKET_TIMERS": "1",
    "CONTINUUM_BATCH_COUNTERS": "1",
    "CONTINUUM_DYNAMIC_OUT": "1",
    "CONTINUUM_SHORT_READ": "1",
    "CONTINUUM_REACTOR_THREAD": "locked",
    "CONTINUUM_MIGRATION_WORKERS": "4",
    "CONTINUUM_MIGRATION_BATCH": "253",
}


def read_text(path):
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return ""


def read_proc_stat():
    out = {}
    for line in read_text("/proc/stat").splitlines():
        if not line.startswith("cpu"):
            continue
        parts = line.split()
        if parts[0] == "cpu":
            out["total"] = [int(x) for x in parts[1:11]]
        else:
            out[parts[0]] = [int(x) for x in parts[1:11]]
    return out


def read_pressure():
    out = {}
    for res in ("cpu", "memory", "io"):
        for line in read_text(f"/proc/pressure/{res}").splitlines():
            if line.startswith("some"):
                fields = dict(x.split("=") for x in line.split()[1:])
                out[res] = {k: float(v) / 100.0 for k, v in fields.items()}
    return out


def read_softirqs():
    out = {}
    lines = read_text("/proc/softirqs").splitlines()
    if not lines:
        return out
    cpus = lines[0].split()[1:]
    for line in lines[1:]:
        name, *vals = line.split()
        for i, v in enumerate(vals):
            cpu = cpus[i] if i < len(cpus) else f"cpu{i}"
            out.setdefault(cpu, {})[name.rstrip(":")] = int(v)
    return out


def read_softnet():
    out = {}
    for i, line in enumerate(read_text("/proc/net/softnet_stat").splitlines()):
        cols = [int(x, 16) for x in line.split()]
        if len(cols) < 10:
            continue
        out[f"cpu{i}"] = {
            "processed": cols[0],
            "dropped": cols[1],
            "time_squeeze": cols[2],
            "cpu_collision": cols[8],
            "received_rps": cols[9],
            "flow_limit_count": cols[10] if len(cols) > 10 else 0,
        }
    return out


def read_kv_protocol(path):
    """Parse /proc/net/snmp or /proc/net/netstat header/value line pairs."""
    out = {}
    lines = read_text(path).splitlines()
    for i in range(0, len(lines) - 1, 2):
        h = lines[i].split()
        v = lines[i + 1].split()
        if not h or not v or h[0] != v[0]:
            continue
        proto = h[0].rstrip(":")
        for name, val in zip(h[1:], v[1:]):
            try:
                out[f"{proto}.{name}"] = int(val)
            except ValueError:
                pass
    return out


def read_conntrack_stat():
    lines = read_text("/proc/net/stat/nf_conntrack").splitlines()
    if not lines:
        return {}
    header = lines[0].split()
    totals = {}
    for line in lines[1:]:
        cols = line.split()
        for name, val in zip(header, cols):
            try:
                totals[name] = totals.get(name, 0) + int(val, 16)
            except ValueError:
                pass
    return totals


def read_sockstat():
    out = {}
    for path in ("/proc/net/sockstat", "/proc/net/sockstat6"):
        for line in read_text(path).splitlines():
            parts = line.split()
            if not parts:
                continue
            proto = parts[0].rstrip(":")
            for i in range(1, len(parts) - 1, 2):
                try:
                    out[f"{proto}.{parts[i]}"] = int(parts[i + 1])
                except ValueError:
                    pass
    return out


def read_conntrack_count():
    try:
        return int(read_text("/proc/sys/net/netfilter/nf_conntrack_count").strip())
    except ValueError:
        return -1


def read_procs():
    """Per-comm CPU ticks, context switches and RSS for every user+kernel task."""
    by_comm = {}
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            with open(f"/proc/{pid}/stat") as f:
                raw = f.read()
            comm = raw[raw.index("(") + 1:raw.rindex(")")]
            rest = raw[raw.rindex(")") + 1:].split()
            ut, kt = int(rest[11]), int(rest[12])
            with open(f"/proc/{pid}/statm") as f:
                rss = int(f.read().split()[1]) * PAGE
            switches = 0
            for line in read_text(f"/proc/{pid}/status").splitlines():
                if line.startswith("voluntary_ctxt_switches:") or line.startswith("nonvoluntary_ctxt_switches:"):
                    switches += int(line.split()[1])
            entry = by_comm.setdefault(comm, {"ticks": 0, "rss": 0, "switches": 0, "pids": 0})
            entry["ticks"] += ut + kt
            entry["rss"] += rss
            entry["switches"] += switches
            entry["pids"] += 1
        except (FileNotFoundError, ProcessLookupError, IndexError, ValueError):
            continue
    return by_comm


def read_threads(pid):
    out = {}
    for tid in os.listdir(f"/proc/{pid}/task"):
        try:
            with open(f"/proc/{pid}/task/{tid}/stat") as f:
                raw = f.read()
            comm = raw[raw.index("(") + 1:raw.rindex(")")]
            rest = raw[raw.rindex(")") + 1:].split()
            ut, kt = int(rest[11]), int(rest[12])
            sched = read_text(f"/proc/{pid}/task/{tid}/schedstat").split()
            wait_ns = int(sched[1]) if len(sched) >= 2 else 0
            slices = int(sched[2]) if len(sched) >= 3 else 0
            entry = out.setdefault(comm, {"ticks": 0, "wait_ns": 0, "slices": 0})
            entry["ticks"] += ut + kt
            entry["wait_ns"] += wait_ns
            entry["slices"] += slices
        except (FileNotFoundError, ProcessLookupError, IndexError, ValueError):
            continue
    return out


def find_pids(comm):
    pids = []
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            with open(f"/proc/{pid}/comm") as f:
                if f.read().strip() == comm:
                    pids.append(int(pid))
        except OSError:
            continue
    return pids


def get_json(url, timeout=2):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.load(r)


def wait_clean(timeout_s):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        leftover = []
        for comm in WATCH_COMMS:
            leftover += find_pids(comm)
        ct = read_conntrack_count()
        sock = read_sockstat()
        tw = sock.get("TCP.tw", 0)
        if not leftover and 0 <= ct < 5000 and tw < 5000:
            return True
        time.sleep(1.0)
    return False


class Sampler(threading.Thread):
    def __init__(self, out_path, loop_path, stats_path, loadgen_port, shards, server_admin, interval):
        super().__init__(daemon=True)
        self.out_path = out_path
        self.loop_path = loop_path
        self.stats_path = stats_path
        self.loadgen_port = loadgen_port
        self.shards = shards
        self.server_admin = server_admin
        self.interval = interval
        self.stop = threading.Event()
        self.prev = None
        self.last_loop = 0.0
        self.last_stats = 0.0

    def snapshot(self, now):
        stat = read_proc_stat()
        procs = read_procs()
        softirqs = read_softirqs()
        softnet = read_softnet()
        snmp = read_kv_protocol("/proc/net/snmp")
        netstat = read_kv_protocol("/proc/net/netstat")
        ct_stat = read_conntrack_stat()
        ct_count = read_conntrack_count()
        sock = read_sockstat()
        threads = {}
        for pid in find_pids("continuum") + find_pids("loadgen"):
            threads[str(pid)] = read_threads(pid)
        snap = {
            "stat": stat, "procs": procs, "threads": threads,
            "softirqs": softirqs, "softnet": softnet,
            "snmp": snmp, "netstat": netstat,
            "ct_stat": ct_stat, "ct_count": ct_count,
            "sock": sock, "pressure": read_pressure(),
        }
        return snap

    def diff(self, prev, cur, dt):
        row = {"t": round(time.time(), 3), "dt": round(dt, 3)}
        if prev is None:
            return row
        # per-CPU busy and /proc/stat field deltas
        cpus = {}
        busy_total = 0.0
        fields = ["user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal", "guest", "guest_nice"]
        for k in cur["stat"]:
            if k not in prev["stat"]:
                continue
            d = [a - b for a, b in zip(cur["stat"][k], prev["stat"][k])]
            total = sum(d[:8]) or 1
            idle = d[3] + d[4]
            busy = total - idle
            cpus[k] = round(100.0 * busy / total, 1)
            if k == "total":
                busy_total = busy / (max(total, 1) / (os.cpu_count() * 100.0))
                row["host_busy_cores"] = round(busy / (total / (os.cpu_count() * 100.0)) / 100.0, 2)
                row["field_pct"] = {fields[i]: round(100.0 * d[i] / total, 1) for i in range(len(fields))}
        row["cpus"] = cpus
        # processes
        procs = {}
        for comm, v in cur["procs"].items():
            pv = prev["procs"].get(comm, {"ticks": 0, "switches": 0, "rss": 0, "pids": 0})
            cores = (v["ticks"] - pv["ticks"]) / HZ / dt
            sw = (v["switches"] - pv["switches"]) / dt
            keep = comm in WATCH_COMMS or comm.startswith(KERNEL_COMM_PREFIXES) or cores >= 0.02
            if keep:
                procs[comm] = {"cores": round(cores, 3), "rss_mib": round(v["rss"] / 1048576.0, 1),
                               "switches_s": round(sw), "pids": v["pids"]}
        row["procs"] = procs
        threads = {}
        for pid, tv in cur["threads"].items():
            pv = prev["threads"].get(pid, {})
            out = {}
            for comm, v in tv.items():
                old = pv.get(comm, {"ticks": 0, "wait_ns": 0, "slices": 0})
                out[comm] = {"cores": round((v["ticks"] - old["ticks"]) / HZ / dt, 3),
                             "wait_ms_s": round((v["wait_ns"] - old["wait_ns"]) / 1e6 / dt, 1),
                             "slices_s": round((v["slices"] - old["slices"]) / dt)}
            threads[pid] = out
        row["threads"] = threads
        # softirqs per-cpu deltas for interesting vectors
        si = {}
        for cpu, v in cur["softirqs"].items():
            pv = prev["softirqs"].get(cpu, {})
            for name, val in v.items():
                if name not in ("NET_RX", "NET_TX", "TIMER", "SCHED", "RCU", "TASKLET"):
                    continue
                d = val - pv.get(name, val)
                si.setdefault(name, {})[cpu] = round(d / dt)
        row["softirqs"] = si
        sn = {}
        for cpu, v in cur["softnet"].items():
            pv = prev["softnet"].get(cpu, {})
            for name in ("processed", "dropped", "time_squeeze", "cpu_collision", "flow_limit_count"):
                d = v[name] - pv.get(name, v[name])
                if d:
                    sn.setdefault(name, {})[cpu] = round(d / dt)
        row["softnet"] = sn
        # snmp/netstat deltas (only nonzero)
        for src in ("snmp", "netstat"):
            dct = {}
            for name, val in cur[src].items():
                d = val - prev[src].get(name, val)
                if d:
                    dct[name] = round(d / dt)
            row[src] = dct
        ct = {}
        for name, val in cur["ct_stat"].items():
            d = val - prev["ct_stat"].get(name, val)
            if d:
                ct[name] = round(d / dt)
        row["ct_stat"] = ct
        row["ct_count"] = cur["ct_count"]
        row["sock"] = cur["sock"]
        row["pressure"] = cur["pressure"]
        return row

    def run(self):
        with open(self.out_path, "w") as out:
            prev = None
            prev_t = time.time()
            while not self.stop.is_set():
                time.sleep(self.interval)
                now = time.time()
                try:
                    cur = self.snapshot(now)
                    row = self.diff(prev, cur, now - prev_t)
                    prev, prev_t = cur, now
                    out.write(json.dumps(row) + "\n")
                    out.flush()
                    if now - self.last_loop >= 1.0:
                        self.last_loop = now
                        snap = {"t": round(now, 3), "shards": {}}
                        for i in range(self.shards):
                            try:
                                snap["shards"][i] = get_json(f"http://127.0.0.1:{self.loadgen_port + i}/debug/loop")
                            except Exception:
                                pass
                        if snap["shards"]:
                            with open(self.loop_path, "a") as lf:
                                lf.write(json.dumps(snap) + "\n")
                    if now - self.last_stats >= 1.0:
                        self.last_stats = now
                        try:
                            st = get_json(f"http://127.0.0.1:{self.server_admin}/stats?detail=0")
                            lg_ports = range(self.loadgen_port, self.loadgen_port + self.shards)
                            lgs = {}
                            for i, port in enumerate(lg_ports):
                                try:
                                    lgs[i] = get_json(f"http://127.0.0.1:{port}/ping")
                                except Exception:
                                    pass
                            with open(self.stats_path, "a") as sf:
                                sf.write(json.dumps({"t": round(now, 3), "server": {
                                    "active": st.get("counters", {}).get("active"),
                                    "missed_schedules": st.get("counters", {}).get("missed_schedules"),
                                    "reactors": st.get("reactors"),
                                    "handoff": st.get("handoff"),
                                }, "loadgen_ping": lgs}) + "\n")
                        except Exception:
                            pass
                except Exception as e:
                    out.write(json.dumps({"t": round(time.time(), 3), "error": str(e)}) + "\n")
                    out.flush()


def split_cpus(spec):
    out = []
    for part in spec.split(","):
        if "-" in part:
            a, b = part.split("-")
            out += list(range(int(a), int(b) + 1))
        else:
            out.append(int(part))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--conns", type=int, default=250000)
    ap.add_argument("--rate", default="1")
    ap.add_argument("--payload", default="128")
    ap.add_argument("--duration", default="40s")
    ap.add_argument("--warmup", default="5s")
    ap.add_argument("--upgrades", type=int, default=1)
    ap.add_argument("--reactors", type=int, default=8)
    ap.add_argument("--shards", type=int, default=8)
    ap.add_argument("--connect-rate", default="20000")
    ap.add_argument("--server-cpus", default="0-7")
    ap.add_argument("--loadgen-cpus", default="8-15")
    ap.add_argument("--server-procs", type=int, default=8)
    ap.add_argument("--loadgen-procs", type=int, default=1)
    ap.add_argument("--interval", type=float, default=0.5)
    ap.add_argument("--trace", action="store_true")
    ap.add_argument("--clean-timeout", type=int, default=120)
    args = ap.parse_args()

    os.makedirs(args.out, exist_ok=True)
    if not wait_clean(args.clean_timeout):
        print("host not clean within timeout; refusing to start", file=sys.stderr)
        print(json.dumps({
            "leftover": {c: find_pids(c) for c in WATCH_COMMS},
            "conntrack": read_conntrack_count(),
            "sock": read_sockstat(),
        }), file=sys.stderr)
        return 2

    env = dict(os.environ)
    for k, v in FEATURE_ENV.items():
        env.setdefault(k, v)
    if args.trace:
        env["CONTINUUM_LOADGEN_TRACE"] = "1"

    loop_path = os.path.join(args.out, f"{args.tag}-loop.jsonl")
    stats_path = os.path.join(args.out, f"{args.tag}-stats.jsonl")
    for p in (loop_path, stats_path):
        if os.path.exists(p):
            os.remove(p)

    sampler = Sampler(
        os.path.join(args.out, f"{args.tag}-diag.jsonl"), loop_path, stats_path,
        9701, args.shards, 9601, args.interval)
    sampler.start()

    cmd = [
        os.path.join(BIN, "bench"), "-window-progress",
        "-conns", str(args.conns), "-rate", args.rate, "-payload", args.payload,
        "-duration", args.duration, "-warmup", args.warmup, "-defer-traffic",
        "-upgrades", str(args.upgrades), "-connect-rate", args.connect_rate,
        "-reactors", str(args.reactors), "-loadgen-shards", str(args.shards), "-loadgen-epoll",
        "-server-cpus", args.server_cpus, "-loadgen-cpus", args.loadgen_cpus,
        "-server-procs", str(args.server_procs), "-loadgen-procs", str(args.loadgen_procs),
        "-listen", "127.0.0.1:9600", "-admin", "127.0.0.1:9601", "-loadgen-admin", "127.0.0.1:9701",
        "-server-bin", os.path.join(BIN, "continuum"), "-loadgen-bin", os.path.join(BIN, "loadgen"),
        "-out", args.out, "-tag", args.tag,
    ]
    t0 = time.time()
    p = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=1800)
    sampler.stop.set()
    sampler.join(timeout=3)
    with open(os.path.join(args.out, "bench.out"), "w") as f:
        f.write(f"started_epoch={t0:.3f}\n")
        f.write(p.stdout)
        f.write("\n--- stderr ---\n")
        f.write(p.stderr)
    print("bench rc", p.returncode)
    for line in p.stdout.splitlines():
        if any(tok in line for tok in ("connections=", "steady ", "retention ", "  [FAIL]", "  [PASS] handoff p99",
                                       "  [PASS] ACK p99", "  [PASS] server RSS", "report:")):
            print(line)
    return 0


if __name__ == "__main__":
    sys.exit(main())
