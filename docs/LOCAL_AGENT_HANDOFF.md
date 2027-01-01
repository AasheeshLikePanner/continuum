# Continuum — local agent handoff (updated 2027-01-01)

## Current checkpoint and evidence (read this first)

**1M canonical acceptance has not passed.** This release consolidates the verified local source atop the existing main history without relaxing any gate. It does not claim migration of TCP connections between physical machines; the tested mechanism is live process replacement on the same Linux server.

### 2027-01-01 update

- Remote `main` was fast-forwarded (no force push) from `499e1e6` to
  `db71cee`, the tested branch head, after confirming remote main had not
  changed.
- 4-way unrolled the deterministic DATA encoder in
  `internal/clientproto.AppendDataFrame` and
  `internal/protocol.AppendDataFrame` (four independent splitmix64 states per
  iteration; wire bytes and digest unchanged). Component medians, 128-byte
  DATA, 0 allocs/op: verifier encode 343.6 -> 289.0 ns/op; server encode
  342.8 -> 306.6 ns/op. Unrolling the payload checker was slower (258.9 vs
  ~246 ns/op) and was reverted. Evidence in
  `docs/evidence/2027-01-01-encoder-unroll/bench.txt`.
- Local 1,000-connection, 15 s, 0-upgrade non-epoll bench passed all gates in
  this gVisor sandbox (ACK p99 15 ms, 0 close errors, exact end-to-end DATA
  counts). The epoll verifier and migrations still cannot run on gVisor
  (SO_COOKIE unsupported; migration peer credentials rejected).
- CI run 53120001159 on `1e35cc0` (with the encoder unroll): both
  `catchup=0` 50K jobs passed all gates (10 upgrades, 0 violations, ACK p99
  3 ms, 100,007 and 99,967 combined DATA/s, server RSS 33.9 and 33.3 MiB,
  50,000/50,000 clean ends). Both `catchup=1` jobs failed only ACK p99
  (1500 ms and 125 ms), also with 0 violations and 50,000/50,000 clean ends.
  Evidence in `docs/evidence/2027-01-01-encoder-unroll/ci-50k-1e35cc0.json`.
- CI run 53040262080 on `db71cee`: 1 of 4 50K jobs passed all gates
  (`catchup=1` repeat 1: 10 upgrades, 0 violations, ACK p99 90 ms). The other
  three failed only ACK p99 plus in-window delivery/rate gates caused by
  shared-runner stalls (ACK p99 3000 ms bucket). No protocol errors and
  50,000/50,000 clean ends in every job.
- Local gVisor scaling curve with the non-epoll loadgen (128 B DATA, 1 Hz,
  15 s window, 0 upgrades): 1,000 and 2,000 connections pass all gates with
  server/loadgen GOMAXPROCS 2 (ACK p99 15 ms and 30 ms; total run 20 s).
  5,000 fails only ACK p99 (3000 ms) with 0 violations and 5000/5000 clean
  ends. 10,000 fails delivery/rate gates with missed_schedules=7760 and ACK
  p99 10 s. 50,000 establishes in about 35 s with 0 violations, but the
  goroutine loadgen cannot answer its own measure-window request, so no
  window runs. Evidence: `docs/evidence/2027-01-01-local-scaling/scale.txt`.
- CI run 53120479826 on `39aac61` (docs push): 3 of 4 50K jobs passed all
  gates; the remaining `catchup=0` repeat 1 failed only ACK p99 (125 ms) with
  0 violations, 50,000/50,000 clean ends, 99,782 combined DATA/s. Compact
  result: `docs/evidence/2027-01-01-local-scaling/ci-50k-39aac61.json`.

### 2026-12-31 update

- Added independent verifier fast paths in `internal/clientproto`
  (`AppendDataFrame`, `CheckPayloadAndDigest`, identical wire bytes/digest,
  2,000 randomized equivalence cases). Epoll verifier send and received-DATA
  validation now use one pass. Component microbenchmarks, 128-byte DATA,
  0 allocs/op: encode median 503 -> 396 ns/op; payload check+digest median
  454.5 -> 250.8 ns/op (2-vCPU sandbox; component cost only). Evidence in
  `docs/evidence/2026-12-31-verifier-fastpath/`.
- `scripts/accept_million.py` now enables the feature set from the 250K
  all-gate steady-state run, including CONTINUUM_COMBINE_DUE_DATA,
  INDEXED_SESSIONS, SNAPSHOT_ARENA, PIPELINE_PREPARE and REACTOR_THREAD=locked.
  The earlier canonical runner omitted COMBINE_DUE_DATA and the
  index/arena/pipeline flags; preflight tests assert the feature set.
- CI 50K diagnostic with COMBINE_DUE_DATA=1 and REACTOR_THREAD=locked
  (run 53034028968, commit `8f3538c`): all four matrix jobs completed 10 live
  upgrades, 50,000/50,000 clean ends, zero violations, ~100K combined DATA/s.
  `catchup=0` passed 1 of 2 repeats with ACK p99 40.00 ms (all gates pass);
  the other failed only ACK p99 at 400 ms. Both `catchup=1` trials failed only
  ACK p99 (200 ms and 1500 ms). Verifier catch-up stays opt-in off. The ACK
  tail tracks shared-runner scheduling stalls, not protocol errors.
- This sandbox is gVisor with 2 vCPUs and 4 GiB RAM; SO_COOKIE/SO_MEMINFO
  return ENOPROTOOPT and migration peer credentials are rejected. It cannot run
  50K, 250K, 500K or canonical 1M. Next controlled run still needs a dedicated
  Linux server and separate verifier host(s); gates are unchanged. See
  [million-runbook.md](million-runbook.md) for the exact provisioning and run
  checklist.

### Work consolidated

- `0066cd0`: coalesced verifier partial-write accounting, overdue slot regression tests.
- `1890936`, `f58c20c`: bounded 50K diagnostic workflow with ten scheduled upgrade windows (not canonical); fixes diagnostic schedule spacing and trailing window.
- `99c970d`, `5e083f3`: reuse loop-owned ACK and control frame scratch storage; numeric kernel socket identity checking; retain private unsent-tail storage on short writes. No weakening of cookie/endpoint or digest checks.
- Verifier ACK wire order: an actual loopback TCP regression reproduced sequence 1 arriving before sequence 0 at the 15 ms ACK deferral boundary. Once an immediate ACK is staged, later ACKs stay in the immediate batch; pending earlier ACKs still precede the batch. Regression and related TCP coalescing/partial-write checks passed ten repeats. No claim that this explains the prior 50K failures.
- Early hard descriptor preflight now fails before inventory/SSH/network probing when local hard nofile cannot support 1,004,096 descriptors. The full preflight still checks fs.nr_open, aggregate file handles, independent verifier hosts, memory and ports. New boundary tests do not change the workload or success thresholds.

### What actually passed

| Evidence | Result | Scope |
|---|---|---|
| Prior canonical3-report.json | 100,000 original connections, 300.22 s, 10 upgrades, ~199,886 combined DATA/s, 99.874% worst-hop throughput retention; 0 lost/duplicate/corrupt/reconnected connections | Established prior 100K result, not proof for this latest revision |
| c250k-mig0 | 250,000 TCP connections, 40 s, **zero upgrades**, 499,947 combined messages/s, ACK p99 5 ms, RSS 152.8 MiB | Steady-state diagnostic only |
| c250k-mig1 | One upgrade: handoff p99 15 ms, retention 100.2%, 0 protocol violations; late ACK p99 1000 ms bucket, 97.6% offered delivery | Failed full gates |
| [Later 50K CI diagnostic](https://github.com/AasheeshLikePanner/continuum/actions/runs/49814230371) | One of four runs passed; three failed ACK latency gate; both catch-up-enabled trials failed | Not repeatable; no release claim for 50K |
| Latest local TCP reactor transfer test | Three runs × 6,000 original TCP sockets × 10 same-process handoffs; 180,000 markers, 93,049/93,049 client DATA ACKs, 18,000 clean ENDs, no recorded violations or missed slots; ACK p99 buckets 50/90/15 ms | **Same process only**; does not exercise SCM_RIGHTS process replacement or fixed-duration canonical benchmark |

Raw, compact evidence is in [docs/evidence/2026-12-17-tcp](evidence/2026-12-17-tcp/); historical 250K measurements and failed larger scales are in [experiment-ledger.md](experiment-ledger.md). 500K diagnostics delivered about 559K of 1M offered combined messages/s, with failed correctness/upgrade gates; no 750K or 1M run completed.

### Measured hot paths (Linux amd64, Go 1.25.14, 5 threads)

Median microbenchmark times, not whole-program throughput: kernel identity check 2,026 → 1,407 ns/op (352 → 0 B/op); first coalesced ACK+DATA frame assembly 196.8 → 24.71 ns/op (288 → 0 B/op); server ACK 78.40 → 29.34 ns/op; MIGRATED 74.48 → 31.59 ns/op; WELCOME 224.1 → 36.54 ns/op; END 59.76 → 29.93 ns/op. All final named frame/identity operations allocate zero bytes/op. The profiling trials still show kernel syscalls as a primary CPU cost; different wall durations prohibit interpreting this as a whole-system speedup.

### Concrete blockers and next run

- Current sandbox hard nofile: 16,384, before server acceptance needs 1,004,096; conntrack max 262,144; ~9.7 GiB RAM; no separately provisioned verifier hosts.
- Linux Unix-domain SOCK_SEQPACKET/SCM_RIGHTS control listener and netlink probe blocked by sandbox. Local same-process TCP handoff is not a substitute.
- Safe next move is one dedicated, authorized Linux server with adequate CPU, stock kernel/socket limits and memory; independent verifier hosts with sufficient port capacity and matching verified binary. Use [million-acceptance.md](million-acceptance.md) preflight and the complete original gates below. No sysctl changes, hidden reconnects, gate relaxation, paid provisioning, or extrapolated success.
- Keep verifier catch-up optional; the CI sample does not justify enabling it by default. First repeat controlled 50K and 250K process handoff with isolated CPU/network conditions, confirm reproducible throughput and latency; profile verifier scheduling/write lateness, TCP/softirq and migration backlog separately. Increase scale only after repeated passes. Keep the 500K/750K/1M acceptance thresholds unchanged.

### Reproduction on Linux

```sh
go test ./... -count=1
go test -race ./... -count=1
go vet ./...
python3 -B -m unittest discover -s scripts -p test_accept_million.py
go test ./internal/loadgen -run '^$' -bench '^BenchmarkVerifier(MigrationIdentity|FirstCoalescedWrite)$' -benchmem -benchtime=500ms -count=5
go test ./internal/protocol -run '^$' -bench '^BenchmarkControlFrame$' -benchmem -benchtime=300ms -count=3
# Isolated, opt-in diagnostic only; requires local descriptor headroom:
export CONTINUUM_SHORT_READ=1 CONTINUUM_DYNAMIC_OUT=1 CONTINUUM_BUCKET_TIMERS=1
export CONTINUUM_VERIFIER_BUCKETS=1 CONTINUUM_BATCH_COUNTERS=1
CONTINUUM_LOOPBACK_TEST_CONNECTIONS=6000 go test ./internal/loadgen -run '^TestLoopbackReactorTransfers$' -timeout=80s -count=3 -v
```

Use the canonical protected command described below only on the dedicated lab, after preflight passes. This handoff does not assert a verified 1M host or purchase.

---

## Original architecture and acceptance plan (2026-12-16)


## Mission and stop condition

Continue engineering this repository, not a new project. **One million real, continuously active, original Linux TCP connections on one server, surviving actual process replacement.** Keep working through measured experiments and tested commits, not repeated status reports. You may use remote client generators, but not multiple server hosts. A single server may use multiple reactors/cores. Do not declare success until the canonical `million-report.json` records `config.million_acceptance == true` and `summary.all_pass == true`.

Non-negotiable workload:
- Exactly 1,000,000 established original connections; 128-byte DATA payload; independent fixed 1 Hz DATA per connection **in each direction** (2M DATA/s offered, ACK traffic additional).
- 300 seconds measured after establishment/warmup, 10 real upgrades during that window; per-connection markers/counts and independent verifier accounting.
- Every existing correctness gate, including zero reconnects, resets, cookie/endpoint changes, sequence/digest/payload/END errors, missed offered slots, loss/unacked DATA, and ambiguous migrations. Preserve checks for final drain, old process retirement and exact end-to-end counts.
- ACK p99 <100 ms; handoff p99 <50 ms **for every upgrade**; handoff maximum <500 ms; throughput retention >=90%; absolute offered/delivered rates and fixed windows as enforced by the existing canonical verifier. Preserve server RSS <1 GiB and all FD/resource gates.
- No idle socket demos, synthetic/in-memory payload bypass, loopback-only million acceptance, skipped validation, reduced duration/rate/count, weaker percentiles, fake successes, socket proxy that never migrates, or extrapolated claims. Small isolated diagnostics are valuable only when labelled diagnostics.

The user also wants an aggressively memory-efficient server (explore whether ~4 GiB total server kernel+userspace is feasible). Do not confuse server RSS with kernel TCP memory or claim a 4 GiB pass based on a small sample. The current runner deliberately requires conservative dedicated-host memory headroom; measure real memory before proposing any safe changes to planning estimates. Don't delete protection to make a desktop run.

## Verified starting point

Base code commit: `f60b0bf7ae3e21583c3a71d64c103636e8fc06c2` (main before this handoff). All known source changes from the previous session are already in that history.
- `1e1d7ae`: fused deterministic DATA generation + digest, fixes short diagnostic upgrade scheduling, no canonical gate relaxation. Standalone 128-byte protocol benchmark median ~402 ns -> ~255 ns (zero allocations); does not prove system throughput.
- `5b95c05`, `85c2695`: decode directly into owned adoption commands, bounded snapshot arenas.
- `3c146b5`: instrument quiesce/prepare/activation/retirement wave latency.
- `c1dda2f`: require each individual upgrade's p99 and observation count, not just cumulative p99.
- `c58a827`: combine ACK with already-due DATA, without delaying ACK or altering offered schedule.
- `bf526ef`: bounded pipelined SCM_RIGHTS transfer and avoid redundant per-FD CLOEXEC syscall.
- `4b4bd5e`: compact indexed sessions/dense active migration traversal (experimental), compare with map implementation.
- `4aa0ea6`, `9e9d20e`, `4ca3ddf`, `50fc3f7`: exact fixed-window accounting, guarded canonical runner, final cumulative ACK digest and end-to-end reconciliation.
- `f60b0bf`: reject insufficient system-wide file handle headroom; five Python preflight tests passed previously.

Latest diagnostic evidence (same 4-CPU restricted container, workload rate 1 Hz/direction):
| Connections | Duration | Upgrades | Combined DATA/s | Worst upgrade handoff p99 | ACK p99 | Result |
|---:|---:|---:|---:|---:|---:|---|
|6,000|10s|2|11,995|10 ms|50 ms|40/40 gates pass|
|12,000|15s|2|24,008|30 ms|40 ms|40/40 gates pass|
|15,000, batch 64|30s|5|29,953|60 ms|75 ms|FAIL handoff per-upgrade p99|
|15,000, batch 32|30s|5|29,982|20 ms|150 ms|FAIL ACK p99|

Both 15K trials delivered clean END for every socket, no verification errors, all five upgrades completed, zero missed client offered slots. Neither is a pass. Smaller batch appears to trade handoff tail for ACK tail; do paired repeats, don't assume causality from one run each.
- Latest historical 100K CI: [run 49587459859](https://github.com/AasheeshLikePanner/continuum/actions/runs/49587459859). Four full-rate jobs failed; indexed ~158K combined DATA/s with ACK p99 around 5s; map ~104–133K with ACK p99 around 10s. Build/race/SSH tests passed according to prior run inspection. Verify the actual job artifacts and current CI before using these figures.
- Old local hard nofile 16,384 (raise rejected); system fs.file-max 606,476; memory.max 4 GiB; CPU quota four cores. Local tests could not reach 1M even idle. This was an environment limitation, not a reason to stop optimization on your hardware.
- Three 6K local TCP-pair idle kernel memory probes (12K endpoints, both endpoints on same host): 3,765 / 3,705 / 3,673 bytes per endpoint. Median extrapolation ~3.45 GiB for 1M server endpoints **only as a rough estimate**, not a measured floor or proof. Active queues, packet memory, process overlap, verifier endpoints and other OS memory are additional. Measure slab, sock, cgroup and actual host pressure; do not use RSS alone.
- Earlier io_uring, cross-socket send batching/fixed-file microprobes were variable; no decisive full-workload win over epoll/normal writes. Keep stable epoll as baseline, retest alternatives only against a specific profile-derived bottleneck. Don't re-run random syscall microbenchmarks indefinitely.

## Start on the local machine immediately

1. `git status --short --branch; git pull --ff-only origin main; git log -12 --oneline` (preserve any user's uncommitted local edits; stop before destructive operations). Read repo instructions, README, scripts and CI. Build the exact Linux binaries; run `go test ./...`, `go test -race ./...` and `(cd scripts && python3 -m unittest test_accept_million)` as applicable. Inspect `python3 scripts/accept_million.py --help` and bench help. Confirm commands against the checked-out code.
2. Measure your actual Linux environment, not the old container: CPU model, cores/quota/affinity, RAM/cgroup limits, `ulimit -Sn; ulimit -Hn`, `/proc/sys/fs/nr_open`, `/proc/sys/fs/file-max`, `/proc/sys/fs/file-nr`, `/proc/net/sockstat`, `/proc/sys/net/ipv4/tcp_mem`, ephemeral port range, conntrack, NIC queues/link bandwidth, and available verifier hosts. Do not blindly change host-wide sysctls, disable safeguards, kill unrelated processes, or run an OOM-risk benchmark on the user's working desktop. Use a scoped memory cap, abort/watchdog, cleanup and appropriate permissions. For true million acceptance use dedicated Linux server + separate verifier host(s), disjoint source IPs/port capacity, matching binary hashes, cgroup v2 and verified SSH.
3. Reproduce 12K then 15K on the local machine with full independent verification, same rate and payload. Ramp 25K -> 50K -> 100K -> 250K -> 500K -> 750K -> 1M as headroom permits. Use shorter labelled diagnostic runs to find the first bottleneck; do not substitute them for 300s/10 upgrades. Keep separate CPU allocation for server and generators. Prefer remote generators when testing server capacity so loopback-client cost is not mistaken for server cost.
4. Canonical runner is `scripts/accept_million.py`. It defaults to preflight, and only `--run --dedicated` actually launches. Required args: `--inventory` (JSON shard inventory matching its schema), `--listen` (assigned non-loopback IPv4:port), `--binary-dir`, `--out`, `--server-cpus`, `--reactors`. Defaults: memory cap 24 GiB+8 GiB reserve; these are conservative planning settings, not measured requirements. Run preflight first. Do not remove fail-closed checks. Review its environment: currently uses migration batch=253 with up to 8 workers and enables short read/dynamic out/bucket timers/verifier buckets/batch counters; indexed sessions is not explicitly enabled by that runner. Investigate this mismatch through matched experiments, not an assumption.

## Engineering priorities, in order

A. **Separate the limiting resource.** At the same count/rate compare no-upgrade diagnostic vs real upgrades. Profile Go server and verifier separately, plus kernel work. Capture CPU/user/sys/softirq, runqueue wait, context switches, syscalls/packet, epoll ready batch sizes, timer lateness, backlog/out queues, TCP state, GC/allocations, RSS/slab/sock/cgroup memory, NIC RX/TX and retransmits, each migration phase. Use perf/pprof/trace where permitted. Diagnose whether throughput deficit starts in client scheduling, server receive/send, kernel traffic, migration stall or accounting. Establish a measured capacity budget; don't infer from connection count.

B. **Increase delivered steady throughput first.** Target 2M DATA/s plus ACKs: at four cores this leaves only ~2 microseconds of aggregate CPU time per DATA before additional costs. Study existing production code (e.g. Linux epoll/eventpoll and TCP implementation, Go netpoll, libuv, nginx/event modules, Seastar/Scylla reactor and per-core ownership). Read relevant engineering blogs/papers/source and document URLs, applicability and tradeoffs. Test CPU-local sharding, deadline wheel, compact dense state, allocations/copies, syscall/packet overhead and readiness scheduling using existing semantics. Prioritize the largest measured bottleneck. Never relax DATA verification or hide delays. Revisit io_uring only with production-shaped A/B, not just an isolated benchmark.

C. **Fix migration tail and preserve throughput.** Use existing phase timing to locate the slow phase; compare bounded migration batch 32/64/128/253 and worker counts independently, CPU placement, and pacing/backpressure based on reactor queue delay. Keep real SCM_RIGHTS transfer of original sockets and actual old process retirement, transaction ownership and rollback invariants. Add adversarial tests for partial I/O, timeouts and abort/retry at each phase. Consider preparing state outside the quiescent period only if snapshot consistency and bounded resource lifetime are proven.

D. **Optimize total memory with evidence.** Measure steady and migration-overlap peaks separately; derive bytes per connection from at least 3 real scales. Inspect slab/TCP/socket queues and userspace allocations, not just RSS. Tune small-frame buffering only when it preserves latency, correctness and backpressure. Test on appropriate hardware rather than bypassing kernel limits. Keep 4 GiB as an explicit optimization objective whose feasibility must be measured; distinguish it from the unchanged million acceptance contract.

E. **Repeat until evidence passes.** For each experiment record revision, command, env, hardware, raw report, strict gates and hypotheses. Run paired baseline/candidate with at least 3 repeats before accepting a performance change when feasible. Keep tests and small reproducible evidence in the repo; raw large artifacts outside Git if needed. Revert regressions, fix the actual failed gate, raise scale only when headroom is safe. Commit meaningful, tested changes; push main as the user requested (no force push; check remote changes first). Do not push secrets, private host inventory or massive raw binaries.

## Working style

Act, don't narrate indefinitely. Do not ask user permission for ordinary reversible source edits and authorized scoped tests. Give short updates only with new evidence: what changed, measured result, exact remaining gap, next experiment. If hardware is insufficient for the full acceptance, say which measured hard constraint blocks that run, continue useful safe code/profile work and prepare the exact next infrastructure requirement; do not claim the target is impossible or achieved. No indefinite promises or expensive provisioning without authorization. Keep the benchmark truthful.

Final success evidence: committed revision, exact canonical command/config, machine inventory (sanitized), full report with all gates passing, per-upgrade latency/retention, actual delivered rates and per-connection proof, resource ceilings/peaks, and no reconnect or violations. Until then, status is **NOT ACHIEVED**.
