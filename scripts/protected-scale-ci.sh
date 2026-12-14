#!/usr/bin/env bash
# Run only on a disposable dedicated Linux test host. No sysctl modifications.
# All benchmark descendants (including successors in their own process
# groups) remain inside one resource-limited service. Watchdog is outside.
set -euo pipefail
: "${RUNNER_TEMP:?isolated runner required}"
: "${GITHUB_RUN_ID:?isolated runner required}"
test "${GITHUB_ACTIONS:-}" = true
bin="$RUNNER_TEMP/smoke-bin"
out="$RUNNER_TEMP/results/250k"
mkdir -p "$out"
unit="continuum-scale-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT:-1}"
conns=250000
mem_min_kb=$((4*1024*1024))
read -r tcp_low tcp_pressure tcp_high < /proc/sys/net/ipv4/tcp_mem
tcp_limit=$((tcp_high*90/100))
ct_max=0
ct_file=/proc/sys/net/netfilter/nf_conntrack_count
if [[ -r "$ct_file" && -r /proc/sys/net/netfilter/nf_conntrack_max ]]; then
  read -r ct_max < /proc/sys/net/netfilter/nf_conntrack_max
  read -r ct_count < "$ct_file"
  if (( ct_max>0 && ct_count+conns>=ct_max-4096 )); then
    echo "FAIL preflight: conntrack headroom insufficient: $ct_count + $conns / $ct_max" | tee "$out/preflight.txt"
    exit 1
  fi
fi
available=$(awk '$1=="MemAvailable:"{print $2}' /proc/meminfo)
if (( available<12*1024*1024 )); then
  echo "FAIL preflight: need 12 GiB available memory for protected 250K test" | tee "$out/preflight.txt"
  exit 1
fi
if [[ "$(stat -fc %T /sys/fs/cgroup)" == cgroup2fs ]]; then
  memory=(--property=MemoryMax=9G --property=MemorySwapMax=0)
else
  # Legacy memory controller uses MemoryLimit. Do not silently run without
  # a usable service memory limit.
  memory=(--property=MemoryLimit=9G)
fi
cleanup() {
  sudo systemctl stop "$unit.service" >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
echo "target=$conns rate=1/direction duration=300s upgrades=10 tcp_pages_guard=$tcp_limit mem_available_min_kb=$mem_min_kb" | tee "$out/preflight.txt"
for f in /proc/meminfo /proc/net/sockstat /proc/net/netstat /proc/stat; do
  cat "$f" > "$out/before-$(basename "$f")"
done
# Do not allow an unsupported cgroup limit to silently become unlimited.
# The helper running in the service verifies the actual limit before exec.
cat > "$out/entry.sh" <<'ENTRY'
#!/bin/bash
set -euo pipefail
if [[ -f /sys/fs/cgroup/cgroup.controllers ]]; then
  cg=$(awk -F: '$1=="0"{print $3}' /proc/self/cgroup)
  lim=$(cat "/sys/fs/cgroup$cg/memory.max")
else
  cg=$(awk -F: '$2 ~ /(^|,)memory(,|$)/{print $3}' /proc/self/cgroup)
  lim=$(cat "/sys/fs/cgroup/memory$cg/memory.limit_in_bytes")
fi
[[ "$lim" =~ ^[0-9]+$ ]] && (( lim<=9*1024*1024*1024 )) || { echo "FAIL: actual service memory limit=$lim"; exit 1; }
echo "service memory limit=$lim, nofile=$(ulimit -n)"
exec "$@"
ENTRY
chmod +x "$out/entry.sh"
sudo systemd-run --unit="$unit" --wait --pipe --uid="$(id -u)" --gid="$(id -g)" \
  "${memory[@]}" --property=MemoryAccounting=yes --property=LimitNOFILE=524288 \
  --property=TasksMax=4096 --property=RuntimeMaxSec=660 --property=KillMode=control-group \
  --property=TimeoutStopSec=5 \
  --setenv=CONTINUUM_SHORT_READ=1 --setenv=CONTINUUM_DYNAMIC_OUT=1 \
  --setenv=CONTINUUM_MIGRATION_WORKERS=4 --setenv=CONTINUUM_MIGRATION_BATCH=253 \
  "$out/entry.sh" "$bin/bench" -conns "$conns" -rate 1 -payload 128 -duration 5m \
  -warmup 20s -upgrades 10 -connect-rate 3000 -reactors 4 -loadgen-shards 4 \
  -loadgen-epoll -defer-traffic -server-procs 4 -loadgen-procs 1 \
  -listen 127.0.0.1:9600 -admin 127.0.0.1:9601 -loadgen-admin 127.0.0.1:9701 \
  -server-bin "$bin/continuum" -loadgen-bin "$bin/loadgen" -out "$out" -tag scale250k \
  > "$out/console.log" 2>&1 &
runner=$!
sample_tick=0
while kill -0 "$runner" 2>/dev/null; do
  sample_tick=$((sample_tick+1))
  if (( sample_tick%10==0 )); then
    (curl -fsS --max-time 1 http://127.0.0.1:9601/debug/socket-memory > "$out/socket-memory-$sample_tick.json" || true) &
  fi
  available=$(awk '$1=="MemAvailable:"{print $2}' /proc/meminfo)
  tcp_pages=$(awk '$1=="TCP:"{for(i=2;i<NF;i++)if($i=="mem"){print $(i+1);exit}}' /proc/net/sockstat)
  ct_count=0
  if (( ct_max>0 )); then read -r ct_count < "$ct_file"; fi
  printf '%s available_kb=%s tcp_pages=%s conntrack=%s\n' "$(date -Is)" "$available" "$tcp_pages" "$ct_count" >> "$out/watchdog.log"
  if (( available<mem_min_kb || tcp_pages>=tcp_limit || (ct_max>0 && ct_count>=ct_max-2048) )); then
    echo "FAIL resource watchdog: available_kb=$available tcp_pages=$tcp_pages conntrack=$ct_count" | tee "$out/watchdog-abort.txt"
    cleanup
    wait "$runner" || true
    cat "$out/console.log"
    exit 1
  fi
  sleep 1
done
set +e
wait "$runner"
rc=$?
set -e
cat "$out/console.log"
for f in /proc/meminfo /proc/net/sockstat /proc/net/netstat /proc/stat; do
  cat "$f" > "$out/after-$(basename "$f")"
done
echo "scale250k exit=$rc"
exit "$rc"
