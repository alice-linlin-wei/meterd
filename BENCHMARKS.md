# BENCHMARKS — meterd

**Every number here was measured on my own machine.** No placeholders, no guesses.

- **Host:** Intel Core i7-9750H @ 2.60GHz (6 cores / 12 threads), macOS (Darwin 23.6.0)
- **Python:** 3.14.2 (CPython), in a project `.venv`
- **Watcher:** polling unless noted; **single host only — these are not production-scale claims.**

Reproduce:
```bash
./.venv/bin/python loadgen.py --mode both --events 20000 --customers 1000 --workers 1,2,4,8,16
./.venv/bin/python -m pytest -q          # correctness, incl. the chaos test
```

---

## 1. Watcher pickup latency — polling vs watchdog (v0)

How long from "event file written" to "claimed", measured under a spread (non-backlogged)
submit stream so this reflects **detection latency**, not queue wait. 2,000 events.

| Watcher | pickup p50 | pickup p99 | max |
|---|---|---|---|
| `watchdog` (FSEvents) | 12.28 ms | 15.10 ms | 15.79 ms |
| polling @ 10 ms | 13.10 ms | 24.30 ms | 31.45 ms |
| polling @ 1 ms | **2.07 ms** | **3.83 ms** | 4.89 ms |

**Finding (a real talking point):** on macOS, `watchdog` rides FSEvents, which **coalesces
notifications with a ~10 ms floor**, so a tight 1 ms polling loop actually beats it on
latency (at the cost of CPU). watchdog still comfortably meets the < 30 ms target and is
event-driven (no constant scanning). The "right" choice is workload-dependent — which is
exactly why both are implemented and measured rather than assumed.

---

## 2. Throughput curve — flood, worker sweep (v2)

All events staged in the inbox first, then time the drain (isolates consume throughput).
20,000 events / 1,000 customers, partition on (`num_shards = num_workers`).

| workers | run A | run B | run C | notes |
|---|---|---|---|---|
| 1  | 1452 | 957  | 1405 | noisy (FS-bound, single thread) |
| 2  | 1097 | 1886 | 2207 | |
| 4  | 2419 | 2265 | 2456 | ~saturation |
| 8  | 1944 | 2026 | 2366 | |
| 16 | 2430 | 2223 | 2326 | no gain past 4 |

*(events/sec; three independent runs to show variance.)*

**Finding:** throughput **saturates around 4 workers at ~2.3–2.5k events/sec** and does not
improve with more threads. This is the expected ceiling: one-file-per-message means several
syscalls (create + rename + read + delete) plus a filesystem watch *per event*, and the
work is FS- and GIL-bound. Run-to-run variance is real (especially at 1 worker: 957–1452)
because macOS filesystem latency is noisy. **The bottleneck is the file-per-message design,
not the worker count** — batching or a real broker would buy ~an order of magnitude. That
the ceiling is *visible and measurable* is the point of the exercise.

---

## 3. Latency p50/p99 — pickup vs apply, kept SEPARATE (v2)

Paced at **800 events/sec** (below saturation, so queues stay shallow → these reflect
detection + service time, not backlog). 6,000 events / 1,000 customers. The two series are
**never merged** — that's the cardinal rule.

| workers | achieved/s | pickup p50 | pickup p99 | apply p50 | apply p99 |
|---|---|---|---|---|---|
| 1  | 793 | 2.21 ms | 7.68 ms | 0.452 ms | 1.755 ms |
| 2  | 794 | 1.94 ms | 3.88 ms | 0.536 ms | 1.101 ms |
| 4  | 794 | 1.98 ms | 4.38 ms | 0.562 ms | 1.754 ms |
| 8  | 794 | 1.94 ms | 4.12 ms | 0.550 ms | 1.730 ms |
| 16 | 794 | 1.96 ms | 5.44 ms | 0.529 ms | 2.269 ms |

**Finding:** under sustainable load, **watcher-pickup dominates** (single-digit ms,
polling-interval bound) while **apply is sub-millisecond** (a dict update + one line
appended & flushed). Reporting them merged would have hidden that the file-bus detection,
not the ledger write, is where the latency lives.

---

## 4. The lost-update arc (v2-before-fix → v2-after-fix) — the headline story

Same scenario both times: **5,000 events, 8 workers, one hot `customer_id`**, with the
read-modify-write race window deliberately widened so the race is deterministic.

### Before fix — idempotent dedup only, no same-customer protection

| oracle | in-memory total | lost | lost % | log rebuild |
|---|---|---|---|---|
| 5000 | 4736 | 264 | 5.28 % | 5000 |
| 5000 | 4723 | 277 | 5.54 % | 5000 |
| 5000 | 4725 | 275 | 5.50 % | 5000 |

**~5% of increments silently lost.** Idempotency (dedup by `event_id`) does *nothing* here —
these are distinct events. Crucially, the **append-only log rebuild is always exactly 5000**:
the durable ledger of record was never wrong; the bug was purely in the in-memory
aggregation cache.

### After fix — partition by `customer_id` (single shard-writer per key, lock-free)

| trial | 1 | 2 | 3 | 4 | 5 |
|---|---|---|---|---|---|
| in-memory total | 5000 | 5000 | 5000 | 5000 | 5000 |

**Reconciles exactly, every trial**, even with the race window still widened — proving the
fix is the partition (single writer per key), not luck. *Duplicate-prevention (A) and
lost-update-prevention (B) are separate problems; dedup can't fix a lost update.*

---

## 5. Chaos correctness test (v4) — the credibility artifact

Oracle-based. Start the orchestrator as a subprocess, flood it, then attack it.

```
events             : 10,000   (500 customers)
committed @ crash  : 436      (SIGKILL mid-flight; 9,564 recovered on restart)
duplicates injected: 1,000    (distinct files, same event_id)
corrupt injected   : 500      (5% malformed JSON)
recovery + drain   : ~4.4 s
---------------------------------------------------------------
applied_count      : 10,000   ✅ every event applied exactly once
totals reconcile   : True     ✅ 0 lost, 0 double-counted
dead-lettered      : 500      ✅ exactly the corrupted files, nothing else
```

A single assertion — `ledger.totals() == oracle` after a SIGKILL + restart + duplicate
flood + 5% corruption — covers all three correctness concerns at once: **no double-billing,
no lost revenue, bad input quarantined.** Stable across repeated runs; the kill is asserted
to land mid-flight (`committed @ crash < total`), so recovery is genuinely exercised.

---

## Durability note (why `flush` is enough, why no `fsync`)

After each ledger append we `flush()` — the bytes leave Python's user-space buffer into the
OS page cache, which **survives a process SIGKILL** (the kernel already holds the data; the
chaos test confirms it). We do **not** `fsync`: that only adds durability across a power
loss / kernel panic and would throttle append throughput by ~an order of magnitude. The
residual risk — a **torn final line** if a SIGKILL lands mid-write — is handled by replay
tolerating an unparseable last line. A billing system that needed power-loss durability
would add `fsync` (or a real WAL) and pay the throughput cost; for this single-host project,
flush + torn-line-tolerant replay is the right trade.
