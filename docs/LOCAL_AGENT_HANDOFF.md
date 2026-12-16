# Continuum — local agent handoff (2026-12-16)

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
