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

## 2026-12-16 advancement to 250K

| Run | Conns | Upgrades | Combined DATA/s (of offered) | Retention | Worst handoff p99 | ACK p99 | Result |
|---|---:|---:|---|---:|---:|---:|---|
| `r250k-mig1` | 250,000 | 1 | 500,603 / 500,000 | 99.9% | 20.00 ms | 1000 ms bucket | All gates pass except ACK p99 (<100 ms) |

`r250k-mig1` (commit `d524cd0`, 8 reactors, 8 epoll loadgen shards, same
16-core host) delivered 100% of offered bidirectional DATA; every correctness,
drain, FD and migration gate passed (handoff max 22.48 ms, server RSS 153 MiB).
Only ACK p99 failed (last histogram bucket 750-1000 ms).

Bottleneck evidence from the verifier report (`r250k-loadgen-0.json`):
- Client DATA `schedule_lag`: p50 2 ms, p95 20 ms, p99 200 ms, p999 300 ms,
  max 277 ms.
- Go runtime scheduling latency inside the verifier: p99 134 ms, p999 268 ms.
- ACK latency is measured from the client's intended slot time, so the
  verifier's own write lateness alone exceeds the 100 ms ACK gate.
- Server delivered all DATA, handshake and ACK verification had zero errors,
  and handoff was 20 ms. The 250K tail is verifier scheduling contention on a
  16-core host shared by 8 locked server reactor threads and 8 verifier shard
  loops (plus Go GC/softirq), not server throughput, migration or memory.

Follow-up attempts: `r250k-aff` (disjoint CPU sets) and `r250k-r6s6`
(6 reactors + 6 shards) both failed *during establishment* with 948/1531
verification violations at ~193-239K connections. The CI workflow already
documents that repeated large runs on one host leave conntrack/TIME_WAIT
state that contaminates establishment. Both started within 1-3 minutes of a
250K run and are treated as environment-contaminated, not as evidence about
affinity or shard count. Repeat only on a fresh host or after full teardown.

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

## 2026-12-16 isolated-CPU 250K reproduction and verifier loop trace

Clean host, server pinned to CPUs 0-7 (GOMAXPROCS=8, 8 reactors), verifier
pinned to CPUs 8-15 (8 epoll shards, GOMAXPROCS=1), 1 live upgrade, 30 s.
All correctness, FD, drain, retention (100.3%) and handoff gates pass
(p99 15.00 ms, max 23.44 ms, server RSS 151.1 MiB, violations 0,
clean ends 250000/250000). Failing gates:

- ACK p99 1500 ms bucket (gate <100 ms)
- per-connection in-window delivery: min_received 28 vs 29, max receive gap 1.857 s
- absolute client ACK rate 244,370/s and server delivery rate 244,915/s (gate >=247,500/s)

Host during steady traffic: ~9.2 of 16 cores busy (server ~2.7 cores,
verifier ~3.3 cores), CPU PSI some avg60 <=0.11. The server is not
starved: its Go run-queue latency p99 is 2.6 ms. The verifier shards are:
Go run-queue latency p99 402 ms; client `schedule_lag` p50 1-2 ms,
p95 400-500 ms, ~18% of sends delayed >300 ms. Write syscall latency stays
p99 50 us and EAGAIN/queued bytes are 0, so this is not socket backpressure.

### Hypotheses ruled out (do not repeat)

- **GC concurrent marking on GOMAXPROCS=1**: `GOGC=off` run (`r250k-nogc`)
  still failed with ACK p99 2000 ms bucket, max receive gap 2.46 s and
  verifier sched p99 335 ms at `gc_count=0`. Disabling GC also grew server
  RSS to 856.8 MiB. Not GC.
- **Host CPU oversubscription alone**: isolating CPUs 0-7 / 8-15 did not
  remove the tail (ACK p99 1500 ms bucket vs 1000 ms bucket unpinned).

### Live verifier loop trace (`/debug/loop`, CONTINUUM_LOADGEN_TRACE=1)

Steady state per shard (31,250 connections):

- 4,150 iterations/s (~240 us/iteration); 31,250 timers/s; 62,500 epoll
  events/s; 62,570 read syscalls/s (read_short ~1 per read, ~108 B/read);
  62,645 write syscalls/s; 0 EAGAIN, 0 queued bytes, 0 ready-queue backlog.
- Wall split: timer phase 35.5%, event phase 34.2%, epoll wait 30.4%,
  ready queues 0.1%; iteration_ns ~100.2% of wall. The verifier loop has
  no idle headroom at 31,250 connections/shard.

During the upgrade (t=19.8-21.9 s): iterations drop to ~1,100/s, events rise
to 65-77K/s, event phase 51-55% of wall, timers remain on schedule at
31.1K/s, host busy peaks 14.7-15.1/16 cores.

Starting ~10 s after upgrade completion (t=31.9 s) and persisting to
stop-sending: host busy jumps from 9 to 13-15/16 cores; per-CPU averages on
both CPU halves hit 88-98%; server sys time 2.0 -> 3.0-3.6 cores; verifier
iterations collapse to 400-500/s; timers stay ~30.6K/s but events drop to
27-29K/s (ACK counter falls behind); timer/event phases are 51%/45% of wall
and epoll wait is 3%; per-event cost roughly triples (~5.5 -> ~16 us) with
zero queue backlog and unchanged workload. The late-run system-wide CPU
inflation is not yet explained: kernel/softirq or other host work rises on
both CPU sets (~6 unaccounted busy cores). Not caused by GC or by verifier
queueing. Next measurement: capture `/proc/net/snmp`, `/proc/net/netstat`,
`/proc/softirqs`, TCP retransmits and conntrack counters during the first
40 s; note `nf_conntrack_count` was 239,558 of 262,144 before this run.

Back-to-back 250K runs contaminate establishment: one traced run started
~3 minutes after a previous 250K run failed with 1057 violations at
239,450/250,000 connections; the same command succeeded after the
conntrack/TIME_WAIT state cleared. Wait for cleanup or use a fresh host.

## 2026-12-16 controlled no-migration experiment and root-cause instrumentation

Added `scripts/scale_diag.py`: timestamp-aligned sampler of `/proc/stat` fields and
per-CPU load, `/proc/softirqs`, `/proc/net/softnet_stat`, `/proc/net/snmp`,
`/proc/net/netstat`, `/proc/net/stat/nf_conntrack`, conntrack count, sockstat,
per-comm CPU/RSS/context switches for every process including kernel threads,
per-thread CPU/schedstat, loadgen `/debug/loop` and server `/stats`. The script
refuses to start until leftover bench processes, conntrack count (<5000) and
TCP TIME_WAIT (<5000) have drained.

Controlled comparison (250K, 40s, CPUs 0-7 server / 8-15 verifier):

| Run | Upgrades | Transition | Outcome |
|---|---:|---|---|
| `d250k-mig0` | 0 | t≈22 s (~10 s after traffic arm) | degraded; ACK p99 3000 ms bucket; 0 violations |
| `d250k-mig1` | 1 | t≈26 s (upgrade request) | degraded; ACK p99 2000 ms bucket; 0 violations |

The degradation is **not migration-induced**: the no-migration run degrades
identically once a transient tips the already-loaded host. In `d250k-mig0` the
transition coincides with a host desktop process spike (`node` 1.37 cores, RSS
2.2 GB at t=22.2 s); in `d250k-mig1` the migration CPU spike is the trigger.
Pinning CPUs 0-7 / 8-15 does not isolate them from other host tasks
(msedge/gnome/node/python use 0.5-1.5 cores on all CPUs).

Healthy vs degraded steady state (`d250k-mig0`, 1 s diag samples):

| Metric | Healthy (13-21 s) | Degraded (26-48 s) |
|---|---:|---:|
| host busy cores (of 16) | 10.16 | 14.17 |
| /proc/stat system % | 20.9 | 38.3 |
| /proc/stat softirq % | 35.4 | 41.7 |
| continuum cores | 2.79 | 3.60 |
| loadgen cores | 3.48 | 3.85 |
| socket `TCP.mem` (pages) | 20,435 (~80 MiB) | 205,865 (~820 MiB) |
| InSegs/s | 1,977,643 | 1,856,521 |
| RetransSegs/s | 20.8 | 240 avg, bursts 10k-37k |
| TCPRcvCoalesce/s | 402 | 322,497 |
| TCPHPHits/s | 1,871 | 402,500 |
| DelayedACKs/s | 479,138 | 145,273 |
| conntrack count | ~250,500 | ~250,700 |
| conntrack insert_failed/drop | 0 | 0 |

- Conntrack occupancy is identical across the transition (250.5K of 262,144 max)
  with zero insert_failed/drop: high occupancy alone is not the cause.
- RetransSegs == TCPLossProbes == TCPDSACKOldSent/Recv (spurious RTO/TLP on
  already-received data) plus `TCPRcvCoalesce` 800x and `TCPHPHits` 200x show
  the kernel TCP receive path switched regime once frames queue in sockets.
- Verifier loop (`/debug/loop`, shard 0): healthy ~3,900 iterations/s,
  ~62.5K events/s (1 frame/read, 62.8K read + 62.8K write syscalls/s), wait
  23-27%; degraded ~450 iterations/s, epoll_wait returns full 256-event batches,
  25-32K events/s with 2-2.5 frames/read, wait 2-3%, event 43-47%, timer 50-52%.
  Per-frame user cost is nearly unchanged; what amplifies is kernel cost per
  syscall/packet once all 16 CPUs run at 85-95%.
- Collapse mechanism: baseline healthy run already consumes ~10/16 cores (verifier
  shards at ~75-80% of a core with only ~20-25% slack). Any transient (desktop
  app, migration, GC, sampler) makes shards fall behind; queued frames grow
  socket memory 10x, enabling TCP coalescing/retransmit/queueing cost, which
  raises CPU further and locks in a saturated equilibrium at ~14-15/16 cores.

### Implemented fix (commit 769df14)

`internal/loadgen/epoll.go`: ACK frames produced while parsing one read chunk are
coalesced into one write instead of one write + TCP segment per frame.
`finishWrite` now holds back FIN while ACK batching is active and `consume`
finishes writes after flushing; the first version sent FIN ahead of the final
batched ACK causing `closed_protocol=1036` ("peer FIN without final cumulative
ACK") at drain. After the fix `d250k-mig0-ackbatch2` has 0 verification
violations and 0 protocol closes; degraded write syscalls dropped toward one
per read, but the saturated equilibrium still occurs (busy 14.17, same
TCP.mem/retransmit regime), so ACK batching alone does not create enough
headroom.

Next: cut per-message CPU further (fewer syscalls/packets per DATA on both
sides, avoid per-frame cost amplification), test verifier on a separate host
(`accept_million.py` SSH inventory) so server capacity is isolated from desktop
noise, and use perf/kernel attribution (perf_event_paranoid=2 blocks kernel
sampling without root).

## 2026-12-16 per-CPU attribution and rejected shard pinning

From the saved `d250k-mig0` diag samples (healthy 13-21 s vs degraded 26-48 s):

- Softirq is almost entirely NET_RX: 1,027,584 softirq runs/s vs NET_TX 1,
  TIMER 10,489, SCHED 7,172, RCU 2,745. `netstat`/`snmp` show InSegs 1,978,826
  and OutSegs 1,978,770 per second for ~1M app frames/s, i.e. ~2 TCP segments
  per app frame, with `RetransSegs` 55/s. The kernel receive path is the
  dominant cost (system 23.2% + softirq 35.8% of 16 cores healthy vs 45.8% +
  44.1% degraded; idle 32.9% -> 1.7%).
- Per-CPU busy was already uneven inside the "isolated" halves: server CPUs
  0-7 at 53-55%, verifier CPUs 8-11 at 64-71% and 12-15 at 81-88%. Those hot
  verifier CPUs are where the collapse starts.
- Degraded-state counters confirm TCP receive path regime change, not loss:
  TCPRcvCoalesce 402->325,664/s, TCPHPHits 1,871->404,792/s,
  DelayedACKs 479,138->142,877/s, DelayedACKLost 55->10,999/s,
  TCPDSACKOldSent/Recv and TCPLossProbes 55->10,999/s, memory PSI 0.0.

Rejected experiment: per-shard CPU pinning (`shardCPUs` in cmd/bench assigning
one CPU per loadgen shard when the CPU list has >= shards entries). Run
`d250k-mig0-pin` (250K, no upgrade, non-traced, 40 s) failed worse than the
shared-mask baseline: combined 472,714 msgs/s, client acked 227,885/s,
retention min 0.0%, ACK p99 5000 ms bucket, max_recv_gap 2.506 s. Pinning a
shard to one CPU removes scheduler slack and prevents rebalancing when that
CPU is interrupted by host activity. Reverted; do not retry without a
dedicated host.

## 2026-12-16 ACK+DATA coalescing on a shared slot grid — 250K passes all gates

### Design (commit 425642f)

Root cause of the late-run collapse was per-frame kernel cost: every app frame
paid one write + one segment, and when a verifier shard fell behind (desktop
process, migration spike), queued frames grew socket memory ~10x and the
system locked into a saturated equilibrium at 14-15/16 cores.

Fix: align the two directions on one absolute slot grid and merge each side's
app ACK with its own due DATA frame into a single TCP write.

- `internal/protocol/phase.go`: `TimerPhase(id, interval)` uses the same
  splitmix64 hash on session ID for both server and verifier, with a fixed
  2 ms lead split evenly between directions (even IDs +2 ms, odd IDs -2 ms).
  `AlignSlot(now, phase, interval)` snaps to the next timestamp congruent to
  phase mod interval over CLOCK_MONOTONIC, so both processes derive identical
  absolute slots regardless of when each armed.
- `internal/reactor`: `armTraffic` uses `alignSlot(timerPhase(...))`.
  `flushAck` defers a pending ACK (leaves `FlagPendingAck` set) when
  `canDeferAck` holds: next own DATA slot is 0..15 ms ahead, slot timer armed,
  not draining/blocked/migrated/queued, queued budget OK. `generateData`
  prepends the encoded ACK frame (AckMonoNs = now, RecvMonoNs = lastRecvAt) to
  the DATA frame and sends both in one `sendFrame`; clears the flag, counts
  acks_sent/server_frames/combined_writes, advances the slot. Frame buffer
  capacity raised by 60 bytes for ACK+DATA. Failure paths flush the pending
  ACK after advancing the slot.
- `internal/loadgen/epoll.go`: `deliver` marks DATA frames so `send` may defer
  the generated ACK into `epClient.pendingAck` when `canDeferAck` holds
  (armed, not stopping, no queued output, next own DATA due 0..15 ms ahead).
  `generate` prepends pending ACK bytes to the DATA frame in one write.
  `consume` flushes pending+batch without reordering; `finishWrite` flushes
  pending ACK before half-close; stop-send drains all pending ACKs;
  `epPhase` now returns `protocol.TimerPhase` and arming uses `AlignSlot`.

### Results

`c250k-mig0` (250K conns, 40 s, 0 upgrades, 8 reactor procs CPUs 0-7, 8 epoll
verifier shards CPUs 8-15): **all gates pass**. ACK p99 **5.00 ms** (was
1000 ms bucket), steady combined 499,947 msgs/s, client acked 250,024/s and
server received 250,023/s (100% offered), in-window delivery 39/39/39,
max_recv_gap 1.0097 s, server RSS 152.8 MiB, 0 violations, 0 protocol closes.

Host/network profile vs pre-change baseline:

| Metric | Baseline healthy | New healthy |
|---|---:|---:|
| host busy cores of 16 | 10.16 | 6.92 |
| /proc/stat system % | 23.2 | 16.2 |
| softirq % | 35.4 | 22.3 |
| InSegs / OutSegs per s | 1,978,826 | 1,408,390 |
| RetransSegs per s | 55 | 1.4 |
| TCP.mem pages | 20,435 | 9,653 |

Late-run window (25-50 s) stayed at busy 7.08 cores, sys 13.9%, soft 25.3%,
InSegs 1.59M/s, TCP.mem 10,640 pages: the collapse into saturated equilibrium
no longer occurs in this run.

`c250k-mig1` (250K, 40 s, 1 live upgrade): handoff p99 **15.00 ms** (max
within gate), retention 100.2%, RSS 151.8 MiB, 0 violations, 0 protocol
closes, all migration/correctness gates pass. The migration itself (25.8-27 s)
recovered within ~1.2 s at busy ~7 cores. But at t=48.3 s a desktop process
(msedge, 0.37→0.52 cores) spiked for ~1.3 s: host busy jumped 6.98→10.31→
15.13, sys 13.5→40.8%, soft 25.5→42.9%, TCP.mem 10,634→35,978→248,714 pages,
InSegs rose 1.59M→1.81M/s as deferral coalescing broke under backlog
(TimerPhase window missed once timers run late), and the system stayed in the
saturated equilibrium (cont 2.5→4.0, loadgen 2.7→4.3 cores). Result: ACK p99
1000 ms bucket, client ACK / server delivery 244,103/s (97.6%), failing.

Degraded-equilibrium counters (mig1 30-46 s → 49-56 s): DelayedACKs 251K →
173K, TCPRcvCoalesce 163K → 254K, TCPHPHits 514K → 326K, TCPHPAcks 951K →
982K; pure ACKs near zero in both (64 → 294/s). The residual degradation is
queue-regime cost plus lost coalescing when a shard falls behind.

### Next

- Make coalescing/backlog recovery robust to shard lateness so a transient
  desktop/migration spike cannot leave a permanent backlog: keep ACK+DATA
  combined when timers are late, bound per-connection queued frames, and give
  the falling-behind shard a catch-up path (e.g. larger event/read budget
  while backlog exists). Then re-run mig1 and advance to 500K/750K/1M.
- On a dedicated server/verifier pair (no desktop msedge), the no-collapse
  profile of c250k-mig0 should hold through upgrades.
- `c250k-mig1` was preceded immediately by no other 250K run; conntrack and
  TIME_WAIT were clean (script gate), so the spike is genuinely host load.

## 2026-12-31 verifier fast path, canonical runner flags, and 50K CI recheck

- `internal/clientproto`: added independent `AppendDataFrame` and
  `CheckPayloadAndDigest` (identical wire bytes and digest; 2,000 randomized
  equivalence and corruption cases) and used them in the epoll verifier send
  and received-DATA validation paths. Microbenchmarks (2-vCPU sandbox,
  128-byte DATA, 0 allocs/op, five repeats): DATA encode median
  503 -> 396 ns/op; payload check+digest median 454.5 -> 250.8 ns/op. Component
  cost only, not whole-system throughput. Evidence:
  `docs/evidence/2026-12-31-verifier-fastpath/`.
- `scripts/accept_million.py`: the canonical runner environment now enables
  the verified feature set (SNAPSHOT_ARENA, COMBINE_DUE_DATA,
  PIPELINE_PREPARE, INDEXED_SESSIONS, SHORT_READ, DYNAMIC_OUT, BUCKET_TIMERS,
  VERIFIER_BUCKETS, BATCH_COUNTERS, REACTOR_THREAD=locked) plus the existing
  migration settings. Before this change it omitted CONTINUUM_COMBINE_DUE_DATA
  and the index/arena/pipeline flags used by the 250K all-gate steady-state
  run. Python preflight tests assert the feature set.
- CI 50K diagnostic (`perf/verifier-catchup-diagnostic`, commit `8f3538c`) now
  sets COMBINE_DUE_DATA=1 and REACTOR_THREAD=locked and publishes a compact
  summary notice annotation. Results (run 53034028968, 90s measured, 10 live
  upgrades, 50,000 connections, shared 4-vCPU GitHub runner):

| catchup | repeat | Result | Combined DATA/s | Min retention | ACK p99 | Violations | Clean ends |
|---|---:|---|---:|---:|---:|---:|---:|
| 0 | 2 | all gates pass | 99,982 | 99.92% | 40 ms | 0 | 50,000/50,000 |
| 0 | 1 | ACK p99 only | 99,970 | 100.02% | 400 ms | 0 | 50,000/50,000 |
| 1 | 2 | ACK p99 only | 100,006 | 99.92% | 200 ms | 0 | 50,000/50,000 |
| 1 | 1 | ACK p99 only | 100,067 | 97.35% | 1500 ms | 0 | 50,000/50,000 |

  Every run completed all 10 upgrades with zero violations and clean ends.
  The only variable failure is the ACK p99 tail on the shared runner: the
  verifier measures ACK latency from the client's intended DATA slot, so a
  single scheduling stall inflates it. Verifier catch-up (late coalescing)
  still does not improve repeatability and stays opt-in off by default.
- This session's sandbox limits: gVisor returns ENOPROTOOPT for SO_COOKIE and
  SO_MEMINFO and rejects migration peer credentials (`peer credential
  mismatch`), with only 2 vCPUs and 4 GiB RAM. 50K, 250K, 500K and canonical
  1M runs are not possible here; no canonical result is claimed.

## 2027-01-01 encoder unroll and main fast-forward

- Remote `main` fast-forwarded (no force push) from `499e1e6` to `db71cee`
  after confirming it had not changed.
- 4-way unroll of the deterministic DATA byte generator in
  `internal/clientproto.AppendDataFrame` and `internal/protocol.AppendDataFrame`
  (four independent splitmix64 states per loop iteration; digest folded in wire
  order; byte-for-byte equivalent). 128-byte DATA component medians, 0 allocs/op:
  verifier encode 343.6 -> 289.0 ns/op (~16%), server encode 342.8 -> 306.6
  ns/op (~11%). Unrolling `CheckPayloadAndDigest` was slower (258.9 vs ~246
  ns/op median) and was reverted. Evidence:
  `docs/evidence/2027-01-01-encoder-unroll/bench.txt`.
- Local 1,000-connection, 15 s, 0-upgrade, non-epoll bench passed all gates on
  the gVisor sandbox (ACK p99 15 ms, 0 close errors, exact end-to-end DATA
  counts, 37.6 MiB server RSS). Not a 1M or migration result; the epoll
  verifier cannot adopt sockets on gVisor because SO_COOKIE is unsupported.
- CI run 53040262080 (`db71cee`): 1 of 4 50K jobs passed all gates (`catchup=1`
  repeat 1: 10 upgrades, 0 violations, ACK p99 90 ms, 99,986 combined DATA/s);
  the other three failed ACK p99 (3000 ms bucket) and the related in-window
  delivery/rate gates under shared-runner stalls, with 0 violations and
  50,000/50,000 clean ends in every job.
- CI run 53120001159 (`1e35cc0`, with the encoder unroll): both `catchup=0`
  50K jobs passed all gates (10 upgrades, 0 violations, 50,000/50,000 clean
  ends, ACK p99 3 ms, 100,007 and 99,967 combined DATA/s, server RSS 33.9 and
  33.3 MiB). Both `catchup=1` jobs failed only ACK p99 (1500 ms and 125 ms)
  with 0 violations and 50,000/50,000 clean ends. Compact result:
  `docs/evidence/2027-01-01-encoder-unroll/ci-50k-1e35cc0.json`.
- Local gVisor scaling curve (non-epoll goroutine loadgen, 15 s window,
  0 upgrades, 128 B DATA at 1 Hz): 1,000 and 2,000 connections pass all gates
  with GOMAXPROCS 2 (ACK p99 15 ms and 30 ms, total run ~20 s). 5,000 fails
  only ACK p99 (3000 ms), 0 violations, 5000/5000 clean ends. 10,000 fails
  delivery/rate gates, missed_schedules=7760, ACK p99 10 s. 50,000 establishes
  in ~35 s with 0 violations but its measure-window request times out because
  the goroutine loadgen is CPU-starved. Evidence:
  `docs/evidence/2027-01-01-local-scaling/scale.txt`. Not a 1M result.
- CI run 53120479826 (`39aac61`, docs push): 3 of 4 50K jobs passed all
  gates; the remaining `catchup=0` repeat 1 failed only ACK p99 (125 ms) with
  0 violations, 50,000/50,000 clean ends, 99,782 combined DATA/s, RSS 39.7
  MiB. Compact result:
  `docs/evidence/2027-01-01-local-scaling/ci-50k-39aac61.json`.

## Research notes (2026-12-16)

- LWN, "io_uring: multishot recv" — https://lwn.net/Articles/899498/ —
  multishot receive with provided buffers reported ~6-8% QPS improvement over
  a range of loads in a small network benchmark. Relevant but not a
  step-change for 156-byte frames, and it requires a provided-buffer pool plus
  descriptor re-registration after every process handoff.
- "High-Performance DBMSs with io_uring: When and How to use it" —
  https://arxiv.org/pdf/2512.04859 — multishot receive carries per-message
  overhead; zero-copy receive only pays off above roughly 1 KiB, and
  single-shot can beat multishot for larger messages. Our 128-byte payload is
  in the per-message-overhead-dominated range, so io_uring receive is not
  expected to deliver the 2-4x syscall-cost reduction needed for 1M.
- Local cross-socket io_uring send experiment
  (docs/cross-socket-send-experiment.md) cut submission calls ~63x but gave no
  consistent per-frame CPU win at 156 bytes, consistent with the above.
- Implication: keep the epoll reactor as baseline. The larger levers are
  removing server/verifier CPU oversubscription (dedicated verifier hosts or
  fewer busy loops per host, measured on a fresh host) and measuring actual
  kernel socket memory at 250K-500K (`SO_MEMINFO`, slabinfo, cgroup) before
  judging feasibility of the ~4 GiB objective.

## Skills and engineering references reviewed (2026-12-31)

- `samber/cc-skills-golang@golang-performance`
  (https://www.skills.sh/samber/cc-skills-golang/golang-performance): profile
  first, reduce passes over hot payloads, one measured change at a time, and
  record component benchmark numbers with zero-allocation checks. This guided
  the one-pass clientproto DATA encode/validation change; no framework or
  dependency was introduced into the epoll reactor.
- Existing in-repo research still applies: LWN io_uring multishot receive
  (https://lwn.net/Articles/899498/), the DBMS io_uring study
  (https://arxiv.org/pdf/2512.04859), and the local cross-socket send
  experiment. For 156-byte frames, per-message overhead dominates, so epoll
  remains the baseline until a fresh profile shows submit/syscall cost at the
  top.

## Open bottleneck and next architectural work

1. **CPU per DATA across server+verifier is the 500K→1M wall** on one 16-core
   host. Both processes share the same cores.
2. **ACK latency tail at 250K** is measured verifier write lateness: the
   2026-12-16 run shows client `schedule_lag` p99 200 ms against the 100 ms ACK
   gate while DATA delivery was 100% and handoff 20 ms. Fix by reducing host
   thread oversubscription (fresh-host runs, separate verifier hosts, GC and
   loop-thread placement), not by changing server ACK behavior.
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
6. Canonical runner and CI now use the verified feature combination; the next
   controlled run is 50K repeated on a dedicated Linux server plus a separate
   verifier host, then 250K/500K process-handoff trials on the same isolated
   setup. Keep the 500K/750K/1M gates unchanged.
