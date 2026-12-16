# Continuum experiment ledger

Purpose: record every scale/migration experiment so failed approaches are not
repeated. Raw artifacts live under
`bench-results/native-linux-2026-12-12/scale-exploratory/` (not in Git history).
All runs below are diagnostics unless explicitly marked canonical; they do not
replace the 1M/300s/10-upgrade acceptance contract.

Host: 16 CPUs, 32 GiB RAM, Linux 7.3.7-200.fc44, `nofile=524288`,
`tcp_mem=379572/506098/759144` pages, `nf_conntrack_max=262144`.
Server and verifier share the same host, so CPU accounting is host-wide.

## Established baseline (do not re-run below 100K for progress)

| Connections | Duration | Upgrades | Combined DATA/s | ACK p99 | Handoff p99 | Result |
|---:|---:|---:|---:|---:|---:|---|
| 100,000 | 30s | 1 | 200,011 | 3 ms | 15 ms | PASS (`a100k-mig1`) |

100K at the canonical 1 Hz/direction rate is proven. Smaller runs (5K-50K) are
only for unit-level regression and are not progress toward 1M.

## Scale experiments

| Run | Conns | Upgrades | Combined DATA/s (of offered) | Server RSS | Outcome |
|---|---:|---:|---|---:|---|
| `a250k-coalesce1` | 250,000 | 0 | 501,593 / 500,000 | 187 MiB | Only failure: ACK p99 |
| `a250k-noMig` | 250,000 | 0 | 499,264 / 500,000 | 176 MiB | Server received 249,997/s (100%); client ACKed 240,279/s (96%); only failure ACK p99=3000 ms bucket |
| `exp250k-nomig` | 250,000 | 0 | 485,475 / 500,000 | 170 MiB | Only failure: ACK p99 |
| `exp250k-buf16k` | 250,000 | 1 | 447,654 / 500,000 | 179 MiB | Worse than default buffers; ACK p99 + handoff p99 |
| `exp250k-mig2` | 250,000 | 1 | 476,738 / 500,000 | 186 MiB | ACK p99 + handoff p99 |
| `cap500k` | 500,000 | 0 | 548,261 / 1,000,000 | 322 MiB | 55% of offered; violations, unacked, ACK p99 |
| `dir500k/dir-clientonly` | 500,000 | 0 | 439,266 / 500,000 | 335 MiB | Client-direction cap only 88%; ACK p99 |
| `dir500k/dir-serveronly` | 500,000 | 0 | 207,480 / 500,000 | 354 MiB | Server→client direction only 41%; ACK p99 |
| `notrack500k/dir-serveronly-notrack` | 500,000 | 0 | 313,191 / 500,000 | 339 MiB | No decisive gain from NOTRACK; ACK p99 |
| `genfix500k/dir-serveronly-v9` | 500,000 | 0 | 367,148 / 500,000 | 350 MiB | Verifier rewrite lifted server-only direction 207K→367K; still short |
| `scale250k-b253` | 250,000 | 1 | 407,567 / 500,000 | 182 MiB | Larger migration batch + violations; no win |
| `scale250k-par4` | 250,000 | 1 | 396,071 / 500,000 | 155 MiB | ACK p99 + handoff p99 |
| `scale500k-par16` | 500,000 | 1 | 559,424 / 1,000,000 | 337 MiB | Violations + incomplete upgrades |
| `scale-750000` | 750,000 | - | did not complete | - | Host resource ceiling on 16 cores/32 GiB |
| `scale-1000000` | 1,000,000 | - | did not complete | - | Host resource ceiling on 16 cores/32 GiB |

Cross-cutting evidence at 500K (`host-monitor.jsonl`): loadavg 36 on 16 CPUs,
CPU PSI `some` avg60 ~54%, `procs_running` 12, cgroup user/sys split roughly
54%/46% — the host is CPU saturated, and the syscall/kernel network path is
about half of that. Server RSS alone is only ~350 MiB, so userspace memory is
not the 500K wall; kernel socket memory is the 1M memory wall.

## Failed / rejected approaches (do not repeat)

- **io_uring cross-socket send batching** (docs/cross-socket-send-experiment.md):
  8 local trials, 4,000 conns, 156-byte frames, 40/80 round groups. Submission
  calls fell 160,000→2,520, but sender CPU did not consistently improve
  (3145–4741 ns/frame send vs 2979–4522 ns/frame ring). Rejected for the
  production path without a profile showing submit/syscall as the top cost.
- **Small SO_RCVBUF/SO_SNDBUF (16 KiB)** at 250K: 447K vs 485K combined DATA/s
  at default buffers. Worse throughput; keep default buffers.
- **Conntrack NOTRACK at 500K**: no decisive throughput improvement
  (313K vs 207–367K noisy range).
- **Larger migration batch (253) / 4 parallel workers at 250K**: did not fix
  ACK p99 and increased handoff/verification failures.
- **Increasing loadgen shards beyond 8 on this host**: no gain; host CPU is
  the shared limit.

## In-tree improvements already proven at 100K

Fused deterministic DATA generation + digest (~402→~255 ns/frame, 0 allocs),
bounded snapshot arena, pipelined SCM_RIGHTS prepare waves without redundant
CLOEXEC syscall, compact indexed sessions, 1 ms deadline buckets, combined
ACK+due-DATA writes, dynamic EPOLLOUT registration, short-read drain, batched
hot counters, per-upgrade handoff p99 gate.

Verifier fix (`internal/loadgen` epoll rewrite): removed the per-frame
allocation-heavy epoll verifier path and fixed client-side capacity; lifted the
500K server-only direction from 207K to 367K DATA/s. Committed after
`go vet ./...` and `go test ./...` passed.

## Open bottleneck and next architectural work

1. **CPU per DATA across server+verifier is the 500K→1M wall** on one 16-core
   host. Both processes share the same cores.
2. **ACK latency tail at 250K** (3 s bucket) appears even with zero upgrades and
   full DATA delivery; not a migration problem. Suspect verifier event-loop
   scheduling and/or per-socket write/ACK queueing under saturation.
3. **Kernel socket memory floor**: prior 6K-connection idle probe measured
   ~3.7 KB per endpoint; 1M server endpoints alone are ~3.5–3.7 GiB before
   buffers, packet queues, and process overlap. The ~4 GiB objective requires
   measuring slab/sock/cgroup at 250K+ rather than extrapolating, and keeping
   per-socket buffers minimal without hurting throughput.
4. **Canonical 1M acceptance needs verifier host(s) separate from the server**
   (`scripts/accept_million.py` SSH inventory) plus a server host with sufficient
   cores and conntrack/FD/memory headroom. Local 16-core/32 GiB runs can reach
   500K diagnostics but cannot host 2M DATA/s plus 1M endpoints legitimately.
5. Next candidate experiments (only against profile evidence): server-side
   io_uring multishot receive / batched submission with production-shaped A/B;
   ACK+due-DATA combined write coverage; per-reactor CPU affinity and core
   isolation; measured kernel memory at 250K/500K via `SO_MEMINFO`, slabinfo,
   and cgroup memory.
