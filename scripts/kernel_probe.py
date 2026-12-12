#!/usr/bin/env python3
"""Sample kernel TCP counters during a 100K steady run to test for drops and
retransmission, which would explain a downstream-only latency tail."""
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

WANTED_SNMP = ("InSegs", "OutSegs", "RetransSegs", "InErrs", "OutRsts", "InCsumErrors")
WANTED_EXT = (
    "TCPTimeouts", "TCPLostRetransmit", "TCPBacklogDrop", "TCPReqQFullDrop",
    "TCPDelayedACKs", "TCPDelayedACKLocked", "TCPDelayedACKLost",
    "ListenOverflows", "ListenDrops", "TCPAutoCorking", "TCPPureAcks",
    "TCPHPHits", "TCPHPAcks", "TCPRcvCoalesce", "TCPOFOQueue", "TCPOFODrop",
)


def get(url, timeout=5):
    return json.load(urllib.request.urlopen(url, timeout=timeout))


def post(url, timeout=10):
    return urllib.request.urlopen(urllib.request.Request(url, method="POST"), timeout=timeout).read()


def parse_snmp():
    out = {}
    for fn in ("/proc/net/snmp", "/proc/net/netstat"):
        try:
            lines = open(fn).read().splitlines()
        except Exception:
            continue
        for i in range(0, len(lines) - 1, 2):
            head = lines[i].split()
            vals = lines[i + 1].split()
            if len(head) != len(vals) or not head:
                continue
            key = head[0].rstrip(":")
            for k, v in zip(head[1:], vals[1:]):
                try:
                    out[key + "." + k] = int(v)
                except ValueError:
                    pass
    return out


def softnet():
    rows = []
    try:
        for line in open("/proc/net/softnet_stat"):
            f = line.split()
            if len(f) >= 11:
                rows.append({
                    "processed": int(f[0], 16),
                    "dropped": int(f[1], 16),
                    "time_squeeze": int(f[2], 16),
                    "cpu_collision": int(f[8], 16),
                    "received_rps": int(f[9], 16),
                    "flow_limit_count": int(f[10], 16),
                })
    except Exception:
        pass
    return rows


def lo_stats():
    out = {}
    for name in ("rx_packets", "tx_packets", "rx_dropped", "tx_dropped", "rx_errors", "tx_errors"):
        try:
            out[name] = int(open(f"/sys/class/net/lo/statistics/{name}").read())
        except Exception:
            pass
    return out


def main():
    tag = sys.argv[1] if len(sys.argv) > 1 else "kprobe"
    conns = int(sys.argv[2]) if len(sys.argv) > 2 else 100000
    duration = float(sys.argv[3]) if len(sys.argv) > 3 else 10.0

    try:
        old = get(ADMIN + "/stats", timeout=1)
        os.kill(old["owner"]["pid"], signal.SIGTERM)
        time.sleep(0.8)
    except Exception:
        pass
    subprocess.run(["pkill", "-f", "bin/loadgen"], check=False)
    time.sleep(0.3)

    server = subprocess.Popen(
        [f"{WORK}/bin/continuum", "--listen", "127.0.0.1:9000", "--admin", "127.0.0.1:9001",
         "--reactors", "4", "--interval", "1s", "--next-binary", f"{WORK}/bin/continuum"],
        stdout=open(f"{OUT}/{tag}-server.log", "w"), stderr=subprocess.STDOUT)
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            get(ADMIN + "/health", timeout=1)
            break
        except Exception:
            time.sleep(0.1)
    loadgen = subprocess.Popen(
        [f"{WORK}/bin/loadgen", "--conns", str(conns), "--rate", "1",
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
    post(LG + "/window/start")
    s0, e0, lo0, sn0 = parse_snmp(), parse_snmp(), lo_stats(), softnet()
    t0 = time.time()
    time.sleep(duration)
    elapsed = time.time() - t0
    s1, lo1, sn1 = parse_snmp(), lo_stats(), softnet()
    post(LG + "/window/stop")
    lg = get(LG + "/stats")
    srv = get(ADMIN + "/stats")

    delta = {}
    for k in s1:
        if k in s0:
            d = s1[k] - s0[k]
            if d:
                delta[k] = d
    lo_delta = {k: lo1.get(k, 0) - lo0.get(k, 0) for k in lo1}
    soft_delta = [
        {k: sn1[i].get(k, 0) - sn0[i].get(k, 0) for k in sn1[i]}
        for i in range(min(len(sn0), len(sn1)))
    ]
    report = {
        "conns": conns,
        "seconds": round(elapsed, 3),
        "tcp": {k: v for k, v in delta.items() if any(k.endswith("." + w) for w in WANTED_SNMP + WANTED_EXT)},
        "loopback": lo_delta,
        "softnet": soft_delta,
        "server": {k: srv["counters"][k] for k in ("active", "server_frames", "acks_sent", "missed_schedules", "requeues", "queued_bytes")},
        "loadgen": {
            "sent": lg["counters"]["client_frames_sent"],
            "acked": lg["counters"]["client_frames_acked"],
            "window_ack": lg["window_ack"],
            "downstream": lg["downstream"],
            "upstream": lg["upstream"],
            "server_proc": lg["server_proc"],
        },
    }
    with open(f"{OUT}/{tag}-kernel.json", "w") as f:
        json.dump(report, f, indent=1)
    print(json.dumps(report, indent=1), flush=True)
    post(LG + "/stop-sending")
    loadgen.wait(timeout=300)


if __name__ == "__main__":
    main()
