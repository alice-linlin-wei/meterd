"""Synthetic load generator + oracle (Part C, Layer 2).

I generate the load, so I hold the oracle (expected per-customer totals) and can assert
correctness deterministically while measuring throughput and latency.

Two distinct measurements — conflating them is the classic mistake:

  * THROUGHPUT (flood): stage every event in the inbox, then start the orchestrator and
    time the drain. events/sec on the consume side. Latency under a flood is dominated by
    queue residency, so it is NOT reported here.

  * LATENCY (paced): submit at a fixed rate below saturation so queues stay shallow, and
    report the two series SEPARATELY — watcher-pickup (written -> claimed) and apply
    (claimed -> committed). These reflect detection + service time, not backlog.

Usage:
    python loadgen.py --events 20000 --customers 1000 --workers 1,2,4,8,16
    python loadgen.py --mode latency --rate 500 --workers 8
"""

from __future__ import annotations

import argparse
import shutil
import tempfile
import threading
import time
from pathlib import Path

from meterd.bus import Bus
from meterd.event import Event
from meterd.orchestrator import Orchestrator


def generate(n: int, customers: int) -> tuple[list[Event], dict[str, float]]:
    """Deterministic event stream + oracle. No RNG so runs are reproducible."""
    events, oracle = [], {}
    for i in range(n):
        cid = f"cust_{i % customers}"
        qty = float((i % 9) + 1)
        events.append(Event(customer_id=cid, resource="gpu_seconds", quantity=qty))
        oracle[cid] = oracle.get(cid, 0.0) + qty
    return events, oracle


# ---- throughput (flood) --------------------------------------------------------

def throughput_once(events, oracle, workers: int, watcher: str, root: Path) -> dict:
    bus = Bus(root)
    for ev in events:  # stage the whole inbox first
        bus.submit(ev)

    orch = Orchestrator(
        root, num_workers=workers, num_shards=workers, watcher_kind=watcher,
        watcher_opts={"interval_s": 0.002} if watcher == "polling" else None,
    )
    t0 = time.perf_counter()
    orch.start()
    drained = orch.wait_until_drained(timeout=300)
    elapsed = time.perf_counter() - t0
    orch.stop()

    if not drained:
        raise RuntimeError(f"did not drain with {workers} workers")
    if orch.ledger.totals() != oracle:
        raise RuntimeError(f"totals mismatch with {workers} workers (lost updates?)")
    return {"workers": workers, "throughput": len(events) / elapsed, "elapsed_s": elapsed}


def throughput_sweep(n: int, customers: int, worker_counts: list[int], watcher: str) -> list[dict]:
    rows = []
    for w in worker_counts:
        events, oracle = generate(n, customers)  # fresh events per run (clean t_submit)
        root = Path(tempfile.mkdtemp(prefix=f"meterd_tp_w{w}_"))
        try:
            rows.append(throughput_once(events, oracle, w, watcher, root))
        finally:
            shutil.rmtree(root, ignore_errors=True)
    return rows


# ---- latency (paced, sub-saturation) -------------------------------------------

def latency_once(events, oracle, workers: int, rate: float, watcher: str, root: Path) -> dict:
    orch = Orchestrator(
        root, num_workers=workers, num_shards=workers, watcher_kind=watcher,
        watcher_opts={"interval_s": 0.002} if watcher == "polling" else None,
    )
    orch.start()

    def produce():
        interval = 1.0 / rate
        next_t = time.perf_counter()
        for ev in events:
            orch.submit(ev)
            next_t += interval
            slack = next_t - time.perf_counter()
            if slack > 0:
                time.sleep(slack)

    producer = threading.Thread(target=produce, name="producer")
    t0 = time.perf_counter()
    producer.start()
    producer.join()
    drained = orch.wait_until_drained(timeout=120)
    elapsed = time.perf_counter() - t0
    orch.stop()

    if not drained:
        raise RuntimeError("did not drain")
    if orch.ledger.totals() != oracle:
        raise RuntimeError("totals mismatch (lost updates?)")

    s = orch.metrics.summary()
    achieved = s["processed"] / elapsed
    return {
        "workers": workers, "target_rate": rate, "achieved_rate": achieved,
        "pickup_p50": s["pickup_ms"]["p50"], "pickup_p99": s["pickup_ms"]["p99"],
        "apply_p50": s["apply_ms"]["p50"], "apply_p99": s["apply_ms"]["p99"],
    }


# ---- printing ------------------------------------------------------------------

def print_throughput(rows: list[dict]) -> None:
    print(f"{'workers':>7} {'events/s':>10} {'elapsed_s':>10}")
    print("-" * 29)
    for r in rows:
        print(f"{r['workers']:>7} {r['throughput']:>10.0f} {r['elapsed_s']:>10.2f}")


def print_latency(rows: list[dict]) -> None:
    print(f"{'workers':>7} {'rate/s':>7} {'got/s':>7} "
          f"{'pickup p50':>11} {'pickup p99':>11} {'apply p50':>10} {'apply p99':>10}")
    print("-" * 76)
    for r in rows:
        print(f"{r['workers']:>7} {r['target_rate']:>7.0f} {r['achieved_rate']:>7.0f} "
              f"{r['pickup_p50']:>9.2f}ms {r['pickup_p99']:>9.2f}ms "
              f"{r['apply_p50']:>8.3f}ms {r['apply_p99']:>8.3f}ms")


def main() -> None:
    ap = argparse.ArgumentParser(description="meterd load generator")
    ap.add_argument("--mode", default="throughput", choices=["throughput", "latency", "both"])
    ap.add_argument("--events", type=int, default=20000)
    ap.add_argument("--customers", type=int, default=1000)
    ap.add_argument("--workers", default="1,2,4,8,16", help="comma-separated worker counts")
    ap.add_argument("--rate", type=float, default=500.0, help="latency-mode target events/sec")
    ap.add_argument("--watcher", default="polling", choices=["polling", "watchdog"])
    args = ap.parse_args()

    worker_counts = [int(x) for x in args.workers.split(",")]
    print(f"{args.events} events / {args.customers} customers / watcher={args.watcher}\n")

    if args.mode in ("throughput", "both"):
        print("== THROUGHPUT (flood) ==")
        print_throughput(throughput_sweep(args.events, args.customers, worker_counts, args.watcher))
        print()

    if args.mode in ("latency", "both"):
        print(f"== LATENCY (paced @ {args.rate:.0f}/s, sub-saturation) ==")
        n_lat = min(args.events, 6000)
        rows = []
        for w in worker_counts:
            lat_events, lat_oracle = generate(n_lat, args.customers)  # fresh per run
            root = Path(tempfile.mkdtemp(prefix=f"meterd_lat_w{w}_"))
            try:
                rows.append(latency_once(lat_events, lat_oracle, w, args.rate, args.watcher, root))
            finally:
                shutil.rmtree(root, ignore_errors=True)
        print_latency(rows)


if __name__ == "__main__":
    main()
