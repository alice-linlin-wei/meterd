# meterd — a broker-less usage-metering orchestrator (Python)

A concurrent **usage-metering / billing pipeline** built from scratch to practice Python
concurrency. A coordinator accepts usage events as JSON files on a **file-system message
bus** (no RabbitMQ/Redis/Kafka), dispatches them to a pool of worker threads, and applies
each event **exactly-once** to a per-customer ledger.

The whole project exists to demonstrate one property — the one that actually matters for
billing:

> **No usage event is ever double-counted or lost — under duplicates, crashes, or
> concurrent writes to the same customer.**

A chaos test proves it: 10,000 events, the orchestrator SIGKILLed mid-flight and
restarted, 1,000 duplicate `event_id`s injected, 5% of input corrupted — and the totals
still reconcile to the penny, with exactly the corrupted files in the dead-letter queue.

> This is a clean-room, generic implementation. Usage/metering events are a generic
> domain; no employer code, data, or proprietary logic is used. See the IP note in the
> project plan.

---

## What an event is

```json
{"event_id": "uuid", "customer_id": "cust_42", "resource": "gpu_seconds", "quantity": 3.5, "ts": 1733500000}
```

Processing an event = add `quantity` to `ledger[customer_id]`. A "bill" = the per-customer
total. The orchestration core (file bus, claim, pool, partition, DLQ, recovery) is
domain-agnostic; metering is a thin semantic layer on top.

## Architecture

```
 submit ─▶ inbox/ ──(watcher)──▶ PriorityQueue ──▶ worker pool ──┐  claim (atomic rename)
                                                                 │  read + parse
                                                  route by       ▼
                                          crc32(customer_id) % N shard writers ──▶ ledger.jsonl
                                                                 (append-only, crash-safe)
 malformed ─▶ dlq/      stranded claim ─▶ processing/ ──(reclaim)─▶ inbox/
```

- **File bus** (`meterd/bus.py`): `inbox/ processing/ outbox/ dlq/` directories as queues,
  JSON files as messages. Claiming is an **atomic `os.rename(inbox → processing)`** — only
  one worker can win the rename, so consumption is race-free. All FS ops retry with backoff.
- **Watcher** (`meterd/watcher.py`): two interchangeable implementations — a polling thread
  and a `watchdog` observer — so the latency trade-off can be *measured*, not assumed.
- **Worker pool + priority** (`meterd/orchestrator.py`): N raw daemon threads pulling from
  one shared `queue.PriorityQueue` (real-time events jump batch backfill). A bounded queue
  gives explicit backpressure. *(Not `ThreadPoolExecutor`: its internal queue is FIFO and
  can't honor priority.)*
- **Ledger** (`meterd/ledger.py`): an **append-only event log** (`ledger.jsonl`) is the
  source of truth; in-memory totals are a cache rebuilt by replaying it.

## The correctness story (two bugs, not one)

This is the heart of the project. There are **three distinct** concerns, and conflating
them is the classic mistake:

**A — Duplicate apply (double-count).** A worker applies an event then crashes before
deleting the claimed file → it's re-delivered → counted twice. **Fix: idempotent apply.**
The `event_id` is the dedup key; re-applying a seen id is a no-op. *At-least-once delivery
+ idempotent apply = exactly-once effect.*

**B — Lost update (concurrent same-customer writes).** `ledger[cid] += qty` is a
read-modify-write and is **not atomic** across threads. Two workers applying *different*
events for the *same* customer interleave and silently drop one increment. **Idempotency
does nothing here** — these are distinct events. This project ships the bug first
(`v2-before-fix`, measured ~5% of updates lost) and then fixes it by
**partitioning by `customer_id`**: each customer routes to a single shard-writer thread, so
its aggregation is serialized **lock-free** — the way real billing systems shard. See the
`v2-before-fix` → `v2-after-fix` commits.

**Atomicity / crash safety of apply.** "Record `event_id` applied" and "add to the total"
must commit together. The append-only log does this: one line per event, and the totals are
*derived* from the log. After each append we `flush()` so the bytes reach the OS page cache
— that **survives a process kill** (the kernel has the data). We deliberately **do not
`fsync`**: fsync only buys durability across a *power loss / kernel panic*, and it would
throttle throughput by an order of magnitude. A SIGKILL can still leave a **torn final
line**, so log replay tolerates an unparseable last line instead of crashing — that is the
recovery path the chaos test exercises.

## Quick start

```bash
python3 -m venv .venv && ./.venv/bin/python -m pip install watchdog pytest psutil

# run the test suite (v0 -> v4, including the chaos test)
./.venv/bin/python -m pytest -q

# throughput + latency benchmark
./.venv/bin/python loadgen.py --mode both --events 20000 --customers 1000 --workers 1,2,4,8,16

# run the orchestrator as a standalone process
./.venv/bin/python -m meterd.runner --root /tmp/meterd --workers 8 --shards 8
```

Programmatic use:

```python
from meterd.orchestrator import Orchestrator
from meterd.event import Event

orch = Orchestrator("/tmp/meterd", num_workers=8, num_shards=8)
orch.start()
result = orch.submit_and_wait(Event(customer_id="cust_42", resource="gpu_seconds", quantity=3.5))
print(result["total"])          # blocks until applied; raises RequestTimeout on timeout
orch.stop(drain=True)           # graceful: finish everything on the bus, then exit
```

## Build phases (each is a git commit)

| Version | What it adds |
|---|---|
| **v0** | File bus, single worker, atomic-rename claim, crash-safe idempotent ledger, polling + watchdog watchers |
| **v1** | Request/response correlation: `submit_and_wait(timeout)` via a `request_id → Event` registry |
| **v2-before-fix** | Worker pool + `PriorityQueue` + backpressure + metrics — **lost updates observed (~5%)** |
| **v2-after-fix** | **Partition-by-customer** (single shard-writer per key) → totals reconcile; throughput/latency sweep |
| **v4** | Crash recovery (reclaim), DLQ + JSON quarantine, retry-with-backoff, graceful shutdown, **chaos test** |

(v3 separate child-process workers and v5 asyncio/GIL-crossover are intentionally out of
scope for this build.)

See [`BENCHMARKS.md`](BENCHMARKS.md) for all measured numbers (single host: Intel
i7-9750H, macOS).

## Why no message broker?

Zero dependencies, fully offline, and natively observable (a message is a JSON file you can
`cat`). The trade-off is throughput and single-host coupling: one-file-per-message means
several syscalls per event, so throughput is in the **low thousands/sec**, not millions —
batching or a real broker would buy an order of magnitude. That bottleneck is a feature for
a learning project: it's *visible and measurable*.
