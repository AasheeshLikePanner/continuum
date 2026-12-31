# Million-connection dedicated-lab runbook

This runbook prepares the existing canonical acceptance path. It does not
relax any gate. The target is exactly 1,000,000 established original TCP
connections on one server, 128-byte DATA at 1 Hz in each direction, a 300 s
measured window, and 10 real process upgrades. The run passes only when
`million-report.json` has `config.million_acceptance == true` and
`summary.all_pass == true`.

This entrypoint has not been exercised on million-capacity infrastructure
before. The layout below is a provisioning recommendation that satisfies the
runner's guards. Passing preflight does not prove the hardware can pass the
workload; the measured gates still decide the result.

## 1. Reference hardware layout

Use disposable dedicated machines with Linux cgroup v2 and a working user
systemd manager. Do not use a desktop or a host with unrelated services.

| Role | Count | Per-host resources | Addresses |
|---|---:|---|---|
| Server | 1 | 32 vCPUs, 64 GiB RAM, 100 GiB free disk | `10.0.0.10` |
| Verifier | 20 | 4 vCPUs, 8 GiB RAM, 30 GiB free disk | `10.0.0.101`-`10.0.0.180` (4 per host) |

Why these resources:

- The default server guard requires `MemAvailable >= 24 GiB + 8 GiB = 32 GiB`
  before start, and the TCP planning floor reserves 6 KiB per socket (about
  5.7 GiB of pages for 1M sockets). A 64 GiB host gives stock limits room.
- The desktop 16-core / 32 GiB host only reached 500K diagnostics before.
  The server runs 28 reactors on CPUs `0-27`, leaving 4 vCPUs for the OS,
  SSH and kernel network work.
- Each verifier runs two independent shard processes. Each shard handles
  25,000 connections with `procs: 1` (one pinned CPU). The CI 50K diagnostic
  ran this 25,000-connections-per-shard shape. Two spare vCPUs per
  verifier host cover SSH, kernel network work and the OS.

Network layout in this example is one `/24`:

- Server data address: `10.0.0.10`, TCP port `9000`.
- Verifier host `h` (`1..20`) owns four consecutive addresses:
  `101 + 4*(h-1)` through `104 + 4*(h-1)`.
  Host `verifier-01` owns `10.0.0.101`-`104`; `verifier-20` owns
  `10.0.0.177`-`180`.
- `verifier-01` is reached by SSH at `10.0.0.101`; `verifier-20` at
  `10.0.0.177`. Each verifier binds all four addresses as its source IPs.
- All hosts must route directly to each other in the same L2/L3 lab network.
  Do not put NAT between verifier and server: the server must see the real
  distinct source IPv4 addresses.
- Allow TCP `9000` from the verifier addresses to the server. Allow TCP `22`
  from the server to the verifiers for control. Allow your administration SSH
  to all hosts.
- Assign every verifier address as a real address on that verifier's
  interface (for example, a cloud secondary private IP or an on-prem lab
  address). Verify with `ip -4 -o addr show`.
- Do not install Docker or a host firewall with connection tracking on these
  test hosts. If `nf_conntrack_max` exists, the server preflight needs it
  greater than `1,054,096 + current count`; the stock default is usually too
  low. Do not change sysctl values to make preflight pass. Use a host whose
  stock limits already pass.

Do not modify any kernel sysctl for acceptance. The runner makes no sysctl
changes and deliberately checks stock limits. The host preparation below
changes only user limits, user systemd limits and user linger, plus normal
network address assignment.

## 2. Prepare every host

Use a non-root user `bench` on every host. On the image, install `openssh-server`,
`python3`, `systemd`, `util-linux` and coreutils. `taskset`, `timeout`,
`systemd-run`, `sha256sum` and `awk` are used by the run. Record the chosen
Linux distribution and kernel.

On **each** host (server and all 20 verifiers), as root:

```sh
id -u bench >/dev/null 2>&1 || useradd -m -s /bin/bash bench
install -d -o bench -g bench /opt/continuum/bin
install -d -o bench -g bench /opt/continuum/results

# Interactive SSH sessions and the preflight probe need adequate soft nofile.
cat >/etc/security/limits.d/90-continuum.conf <<'EOF'
bench soft nofile 1048576
bench hard nofile 1048576
EOF

# Transient systemd user units need the same hard limit for server services.
install -d /etc/systemd/user.conf.d
cat >/etc/systemd/user.conf.d/90-continuum.conf <<'EOF'
[Manager]
DefaultLimitNOFILE=1048576
EOF

loginctl enable-linger bench
reboot
```

After the reboot, verify the stock limits and user systemd on every host.
Examples below use the server; replace `verifier-01` as needed.

```sh
# On the server as bench:
systemctl --user show-environment >/dev/null && echo user-systemd-ok
systemd-run --user --wait --pipe --property=MemoryMax=1073741824 \
  --property=MemorySwapMax=0 true && echo systemd-memory-ok
systemd-run --user --wait --pipe --property=LimitNOFILE=1004096 \
  /bin/sh -c 'ulimit -n'
```

The last command must print `1004096`. On each verifier, run the same three
checks with `LimitNOFILE=26024`; the last command must print `26024`.
If `systemd-run` with `MemoryMax` fails, fix user cgroup v2 memory delegation
before continuing. If `LimitNOFILE` cannot reach the value, the user manager
limit is too low; fix the host configuration. Do not continue with a weaker
guard.

Server stock limits to confirm as `bench`:

```sh
printf 'hard nofile: '; ulimit -Hn
printf 'nr_open: '; cat /proc/sys/fs/nr_open
printf 'file-max: '; cat /proc/sys/fs/file-max
printf 'file-nr: '; cat /proc/sys/fs/file-nr
grep -E '^(MemTotal|MemAvailable):' /proc/meminfo
cat /proc/sys/net/ipv4/tcp_mem
grep '^TCP:' /proc/net/sockstat
cat /proc/sys/net/ipv4/ip_local_port_range
cat /proc/sys/net/netfilter/nf_conntrack_max 2>/dev/null || echo conntrack-absent
cat /sys/fs/cgroup/cgroup.controllers
ip -4 -o addr show | grep -w 10.0.0.10
```

The server must have:

- `ulimit -Hn` at least `1004096`; `nr_open` at least `1004096`.
- `file-max` at least `file_allocated + 1,050,000` (the runner checks
  `file_allocated + 1,000,000 + 50,000`).
- `MemAvailable` at least `32 GiB` for the default `--memory-gib 24
  --reserve-gib 8` guard.
- Stock `tcp_mem` high value large enough that
  `tcp_pages + 1,500,000 < 0.9 * tcp_high`. Check this on the live host; the
  preflight computes it.
- `nf_conntrack_max` absent, or greater than `ct_count + 1,054,096` at run
  time. The preflight checks the exact inequality.
- Ports `9000`, `9601`, and `9701`-`9740` free on the server. The runner uses
  `127.0.0.1:9601` for server admin, `127.0.0.1:9701` through `9740` for
  SSH tunnels to the 40 shard admin ports, and `10.0.0.10:9000` for DATA.
- `10.0.0.10` assigned to the server interface; cgroup v2 controllers
  visible (normally `cpu memory pids` for a delegated user host).

Each verifier must have 4 vCPUs 0-3, 8 GiB RAM available, its four example
addresses assigned, and stock limits checked by the same commands (with its
own four addresses). Its SSH soft `nofile` must be at least `26,024`; the
host guard for two 25,000-connection shards needs at least 4 GiB available
for the two 1 GiB caps plus the 2 GiB reserve and `file-max` headroom of at
least `54,096 + current file_allocated`. A stock Linux ephemeral port
range `32768 60999` gives 28,232 ports per source IP. The runner keeps 25%
free, so each source IP supports 21,174 connections; each shard uses two
source IPs for 25,000 connections. If your host has a different stock
`ip_local_port_range`, add more source IPs to each shard; do not change the
range with sysctl for the test.

## 3. Build and distribute the binaries

Run this on the server as `bench`. Use Go 1.25.0 or newer as required by
`go.mod`. Build all three binaries from the same tested Linux revision. Copy
the **same** `loadgen` file to every verifier; do not rebuild it separately
on each host.

```sh
cd /opt/continuum
git clone https://github.com/AasheeshLikePanner/continuum.git src
cd src
# Checkout the tested commit/branch that contains this runbook.
# Example: the current tested branch with the canonical runner and verifier fixes:
git checkout perf/verifier-catchup-diagnostic
REV=$(git rev-parse HEAD)
echo "building revision $REV"
for app in bench continuum loadgen; do
  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath \
    -o "/opt/continuum/bin/$app" "./cmd/$app"
done
sha256sum /opt/continuum/bin/*
```

If you build on another Linux machine, copy all three files to
`/opt/continuum/bin/` on the server and keep the loadgen checksum recorded.
The build is complete after the three binaries exist on the server. Continue
to SSH setup, then copy the loadgen file to every verifier.

## 4. SSH and hostnames from the server

On the server as `bench`, add verifier names to `/etc/hosts` using the four-IP
example layout:

```sh
for h in $(seq 1 20); do
  printf '10.0.0.%d verifier-%02d\n' $((101 + 4*(h-1))) "$h"
done | sudo tee -a /etc/hosts
```

Create a dedicated SSH key on the server (no passphrase, because the bench
controller uses `BatchMode=yes`):

```sh
ssh-keygen -t ed25519 -N '' -f ~/.ssh/id_ed25519
```

Add the public key to each verifier's `bench` account. If your provisioning
already injects keys, skip the copy command. `ssh-copy-id` asks for the remote
password once:

```sh
for h in $(seq -w 1 20); do
  ssh-copy-id -i ~/.ssh/id_ed25519.pub "verifier-$h"
done
```

Add the verified SSH host keys to `~/.ssh/known_hosts`. Compare each
fingerprint with the host console or provisioning record before trusting it.
One way after verification is:

```sh
for h in $(seq -w 1 20); do
  ssh-keyscan -t ed25519 "verifier-$h" >> ~/.ssh/known_hosts
done
chmod 600 ~/.ssh/known_hosts
```

Add aliases so noninteractive SSH uses the `bench` user and key:

```sh
mkdir -p ~/.ssh
chmod 700 ~/.ssh
cat >> ~/.ssh/config <<'EOF'
Host verifier-*
  User bench
  IdentityFile ~/.ssh/id_ed25519
EOF
chmod 600 ~/.ssh/config
```

Test strict noninteractive SSH to every verifier. It must print the hostname
and exit 0:

```sh
for h in $(seq -w 1 20); do
  echo "== verifier-$h =="
  ssh -T -o BatchMode=yes -o StrictHostKeyChecking=yes "verifier-$h" \
    'hostname && ulimit -Sn && systemctl --user show-environment >/dev/null && echo user-systemd-ok'
done
```

Also verify remote SSH forwarding works because the server reaches each shard
admin port through an SSH tunnel. `sshd` keeps `AllowTcpForwarding` enabled by
default; do not disable it.

Now copy the **same** `loadgen` binary to every verifier and check its hash
again:

```sh
for h in $(seq -w 1 20); do
  scp /opt/continuum/bin/loadgen "verifier-$h:/opt/continuum/bin/loadgen"
  ssh -T -o BatchMode=yes -o StrictHostKeyChecking=yes "verifier-$h" \
    'chmod 755 /opt/continuum/bin/loadgen && sha256sum /opt/continuum/bin/loadgen'
done
```

The SHA-256 line must equal `sha256sum /opt/continuum/bin/loadgen` on the
server.

## 5. Create the inventory

Create `/opt/continuum/inventory.json` on the server with 40 shards (2 per
verifier). Each shard has 25,000 connections, two distinct source IPs, a
non-overlapping CPU, `procs: 1`, a unique admin port, and per-service cgroup
memory guard values.

```sh
cat >/opt/continuum/make_inventory.py <<'PY'
import json

shards = []
for h in range(1, 21):
    base = 101 + 4 * (h - 1)
    for k in range(2):
        idx = (h - 1) * 2 + k
        shards.append({
            "host": f"verifier-{h:02d}",
            "binary": "/opt/continuum/bin/loadgen",
            "source_ips": [
                f"10.0.0.{base + 2 * k}",
                f"10.0.0.{base + 2 * k + 1}",
            ],
            "cpus": str(k),
            "procs": 1,
            "admin_port": 19001 + idx,
            "memory_max_bytes": 1073741824,
            "reserve_bytes": 2147483648,
        })

with open("/opt/continuum/inventory.json", "w") as f:
    json.dump(shards, f, indent=2)
    f.write("\n")
PY
python3 /opt/continuum/make_inventory.py
python3 -m json.tool /opt/continuum/inventory.json >/dev/null && echo inventory-ok
```

For each host, `verifier-01` uses source IPs `10.0.0.101`-`104`, `cpus "0"`
and `"1"`, and admin ports `19001` and `19002`. `verifier-20` uses
`10.0.0.177`-`180` and admin ports `19039` and `19040`. If your addresses
differ, change the generated `source_ips` and add the same addresses to the
host interfaces; the preflight checks that each IP is assigned to the right
verifier and that every IP is used by only one shard.

Do not put more than one shard on the same CPU. Do not set `procs` to anything
other than 1: the canonical guard requires it, and `GOMAXPROCS=1` with a
pinned CPU is the verified per-shard shape.

## 6. Preflight (no traffic)

Run on the **server** as `bench`, from `/opt/continuum/src`. The first step
only reads local and remote state and writes `preflight.json`; it opens no
DATA sockets.

```sh
cd /opt/continuum/src
python3 scripts/accept_million.py \
  --inventory /opt/continuum/inventory.json \
  --listen 10.0.0.10:9000 \
  --binary-dir /opt/continuum/bin \
  --out /opt/continuum/results/preflight \
  --server-cpus 0-27 --reactors 28 \
  --memory-gib 24 --reserve-gib 8
```

Preflight must exit 0 and print JSON containing:

- `"server_connections": 1000000`
- `"verifier_hosts": 20`
- `"verifier_shards": 40`
- `"planned_connections_per_host"`: 20 entries, each `50000`
- `"estimated_tcp_headroom_per_socket": 6144`
- `"mode": "preflight only"`

Read `/opt/continuum/results/preflight/preflight.json` and keep it with the
run evidence. Do not edit the inventory or the source code just to make
preflight pass. Fix the actual host, address, SSH or stock-limit cause.

If preflight succeeds, the same command with `--run --dedicated` would start
the run. Do not start it until the next checks pass.

## 7. Final checks before starting

Run these on the server as `bench`:

```sh
# Systemd transient unit properties work on this server and cap memory/swap.
systemd-run --user --wait --pipe --property=MemoryMax=1073741824 \
  --property=MemorySwapMax=0 true && echo systemd-memory-ok
systemd-run --user --wait --pipe --property=LimitNOFILE=1004096 \
  /bin/sh -c 'ulimit -n'

# The exact local loadgen hash compared with every remote copy.
sha256sum /opt/continuum/bin/loadgen
for h in $(seq -w 1 20); do
  ssh -T -o BatchMode=yes -o StrictHostKeyChecking=yes "verifier-$h" \
    'sha256sum /opt/continuum/bin/loadgen'
done

# Required local data/admin ports are free.
ss -ltn
```

Confirm:

- No other process uses TCP `9000`, `9601`, or `9701`-`9740` on the server.
- All 20 verifier SSH checks work without prompts or warnings.
- The source IPs are present on each verifier and reach `10.0.0.10` directly:
  on each verifier run `ip -4 -o addr show` and check the four addresses for
  that host.
- The hosts are quiet: no other benchmark, browser, container or user workload
  consumes CPU or memory. Turn off automatic updates and unattended services
  during the run window. Keep clocks synchronized with NTP.
- SSH host keys are verified and `StrictHostKeyChecking=yes` works. Never
  disable host key checking.

## 8. Start the canonical run

Run this on the server as `bench`. It launches the local server through a
user systemd transient unit with `MemoryMax=24 GiB`, `MemorySwapMax=0`,
`LimitNOFILE=1004096`, `RuntimeMaxSec=1200`, and starts the 40 remote verifier
shards through their own user systemd transient units. Only admin HTTP goes
over SSH; DATA connections go directly from each verifier source IP to the
server's `10.0.0.10:9000`.

```sh
cd /opt/continuum/src
RUN_DIR="/opt/continuum/results/million-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$RUN_DIR"
git rev-parse HEAD >"$RUN_DIR/revision"
python3 scripts/accept_million.py \
  --inventory /opt/continuum/inventory.json \
  --listen 10.0.0.10:9000 \
  --binary-dir /opt/continuum/bin \
  --out "$RUN_DIR" \
  --server-cpus 0-27 --reactors 28 \
  --memory-gib 24 --reserve-gib 8 \
  --run --dedicated
```

The runner exits 0 only after it reads `$RUN_DIR/million-report.json` and
confirms both `config.million_acceptance == true` and
`summary.all_pass == true`. The systemd unit has a 20-minute hard deadline so
a stuck run cannot leave the server running forever. Plan to wait for the
command to finish; do not run other work on the test hosts during the run.

If you use Passphrase-protected keys instead of an unencrypted test key, run
`eval "$(ssh-agent -s)"` and `ssh-add ~/.ssh/id_ed25519` first and keep
`SSH_AUTH_SOCK` exported. The runner passes `SSH_AUTH_SOCK` into the server
unit so its SSH children can use the agent.

## 9. Verify and preserve the result

After the command exits, check the report explicitly even if the exit code is
0:

```sh
python3 - "$RUN_DIR/million-report.json" <<'PY'
import json
import sys

with open(sys.argv[1]) as f:
    r = json.load(f)
print("million_acceptance:", r["config"]["million_acceptance"])
print("all_pass:", r["summary"]["all_pass"])
assert r["config"]["million_acceptance"] is True
assert r["summary"]["all_pass"] is True
print("PASS: canonical million acceptance")
PY
```

Keep the whole `$RUN_DIR` on the server and archive it outside Git. It
contains at least:

- `million-report.json` - full gate report and per-upgrade results.
- `preflight.json` - host and plan checks.
- `console.log` - bench and gate summary.
- `watchdog.jsonl` - host memory, TCP and conntrack samples during the run.
- `million-server.log` - server process log.
- `million-loadgen-*.log` and `million-loadgen-*.json` - per-shard verifier
  logs and results.

For final evidence, record the tested revision from `$RUN_DIR/revision`, the
exact startup command, sanitized host inventory, `preflight.json`,
`million-report.json`, and resource peaks. Do not put private IP addresses,
SSH keys or raw host inventories in public commits unless they are sanitized.

If the exit code is nonzero, or either assertion fails, the run is
**NOT ACHIEVED**. Keep `million-report.json` and the logs, identify the failed
gate, and fix the real cause. Do not shorten the run, lower the rate, reduce
the upgrade count, remove verification, or change gates to get a pass.

## 10. Failure and cleanup guide

Preflight failure messages from `scripts/accept_million.py`:

| Message contains | Meaning and action |
|---|---|
| `server descriptor hard limit insufficient` | Server `bench` hard `nofile` or `fs.nr_open` is below `1,004,096`. Fix host limits; do not edit the guard. |
| `available memory below cap + reserve` | Host `MemAvailable` is below `--memory-gib + --reserve-gib`. Provide the 64 GiB host or justify different limits without weakening the guard. |
| `TCP memory headroom below planning floor` | Stock `tcp_mem` high is too low. Use a larger host or a host with suitable stock limits; do not tune sysctl for the test. |
| `insufficient conntrack headroom` | Connection tracking is active with too small a maximum. Use test hosts without host firewalls/conntrack or with stock capacity already above the requirement. |
| `file-handle headroom` | Server or verifier `fs.file-max` is too low for the planned sockets. Use a host with sufficient stock limit. |
| `dedicated Linux cgroup v2 user service required` | Verify cgroup v2, `loginctl enable-linger bench`, and noninteractive `ssh -T ... 'systemctl --user show-environment'`. |
| `verifier is on the server host` | A verifier has the same boot ID as the server. Use separate machines. |
| `verifier binary hash differs` | Copy the exact same `loadgen` binary to every verifier at its inventory path. |
| `source IPs must be assigned and disjoint` | An address is missing from that verifier, duplicated, or used by another shard. Correct address assignment and inventory. |
| `source port capacity insufficient` | The stock ephemeral port range gives too few ports for the shard. Add source IPs per shard; do not change `ip_local_port_range`. |
| `duplicate or invalid admin endpoint` | Give every shard a unique admin port; default is `19001 + shard index`. |
| `systemd` or `Loop` error before DATA starts | Check `systemd-run --user` memory/limit properties and free local ports `9000`, `9601`, `9701`-`9740`. |

Runtime failure:

- `resource watchdog aborted` means host `MemAvailable`, TCP memory or
  conntrack crossed the guard in `watchdog.jsonl` or a remote guard log.
  This is a host-capacity or isolation failure, not a reason to lower a gate.
  Stop, inspect the host, and fix capacity before another run.
- A bench gate failure is listed in `console.log` and
  `million-report.json` under `summary`. Preserve the failure and use it to
  diagnose. ACK p99, handoff p99, throughput retention, RSS and correctness
  gates remain unchanged.

If the run is interrupted, stop leftover transient units on the server and
verifiers. The runner has cleanup handlers, but verify:

```sh
# On the server as bench:
systemctl --user list-units --all 'continuum-*'
systemctl --user stop continuum-million-*.service
pgrep -af '/opt/continuum/bin/(bench|continuum|loadgen)' || true

# On each verifier as bench:
for h in $(seq -w 1 20); do
  ssh -T -o BatchMode=yes -o StrictHostKeyChecking=yes "verifier-$h" \
    'systemctl --user list-units --all "continuum-*"'
done
```

Confirm the server has no leftover `bench`, `continuum` or `loadgen`
processes and that ports `9000`, `9601`, `9701`-`9740` are free before
starting again. On each verifier, stop any listed remote `continuum-remote-*`
service if it is still present. Do not kill unrelated processes or wipe host
logs needed for the failure record.
