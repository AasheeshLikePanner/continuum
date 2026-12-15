# Cross-socket send experiment (Linux)

This experiment is a diagnostic, not a Continuum acceptance result. Eight
local Linux trials used 4,000 real TCP connections and deterministic
156-byte frames with byte-for-byte receive verification. The sender and
receiver used separate CPU-affined threads. The sender compared ordinary
nonblocking send with 64-entry io_uring batches (one outstanding send per
socket, completed before buffer reuse). No migration, application ACK
protocol, or open-loop per-connection schedule is represented.

| Round count | Mode | Sender ns/frame (two trials) | Submission calls/trial |
|---|---|---|---|
| 40 | send | 4741, 3616 | 160000 |
| 40 | ring | 3752, 3522 | 2520 |
| 80 | send | 3145, 3469 | 320000 |
| 80 | ring | 2979, 4522 | 5040 |

All 1,920,000 frames matched. There were no short-send fallback events.
Despite the reduction in submission calls, sender CPU improvement was not
consistent. This result does not justify introducing asynchronous ownership
or completion lifetime complexity into the production migration path.

The separate production DATA-generation optimization fuses deterministic
byte generation and FNV digest computation while preserving CRC32C, wire
format, sequence and digest. Local Go 1.23.2 microbenchmarks at 128 bytes
gave a median of 401.8 ns for the previous direct implementation and
254.7 ns for the fused implementation, both zero allocations per frame.
10,000 randomized comparisons passed. This is component cost only,
not a measured application throughput gain.
