# Canonical million-connection acceptance

This is not a benchmark result. It is a protected execution path for the original target: exactly 1,000,000 established TCP connections to one server, 128-byte DATA at 1 Hz in each direction, 300 measured seconds and ten real process upgrades. The existing throughput/latency/identity/clean-shutdown gates still apply. The fixed per-verifier window counts offered, completed and missed client slots, minimum progress of every original stream and the worst receive gap. Missing metric-transfer history or missed server/client schedules fail the canonical run.

For the concrete 20-verifier / 40-shard provisioning checklist and copy-paste commands, see [million-runbook.md](million-runbook.md).

Use dedicated Linux machines with cgroup v2 and a working user systemd manager. The server and verifier hosts must have separately verified boot IDs and adequate stock TCP/conntrack/file-descriptor/memory limits. A 6 KiB per-socket TCP headroom planning floor is deliberately conservative and is not proof of sufficient hardware. No sysctl modifications are made.

Build the same revision on Linux, copy the **identical loadgen binary** to each verifier host, configure SSH known hosts and authentication, and assign direct routable source IPv4 addresses. The JSON inventory lists entries like:

```json
[{"host":"verifier-01","binary":"/home/bench/bin/loadgen","source_ips":["10.0.1.10"],"cpus":"0","procs":1,"admin_port":19001,"memory_max_bytes":1073741824,"reserve_bytes":2147483648}]
```

This is one illustrative shard, not a sufficient million-connection inventory. Provide enough distinct source IPs and independent CPU capacity for all connections. Multiple shards on a host require nonoverlapping CPU sets, different admin ports and adequate aggregate memory/port capacity. No data traffic goes through SSH.

Preflight without starting traffic:

```sh
python3 scripts/accept_million.py --inventory /absolute/path/hosts.json \
  --listen 10.0.0.10:9000 --binary-dir /absolute/path/bin \
  --out /absolute/path/results --server-cpus 0-23 --reactors 24
```

Only after preflight passes, rerun with `--run --dedicated`. The local and remote service memory limits and independent watchdogs fail closed; they do not relax the original acceptance criteria. Use a disposable dedicated host, not a desktop. Preflight passing does not establish that a million connections will pass.

This entrypoint has not been exercised on provisioned million-capacity infrastructure. The ordinary 2K/100K integration and diagnostic jobs are not canonical acceptance evidence.
