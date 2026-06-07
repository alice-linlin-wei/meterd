"""v2 acceptance: priority ordering + bounded-queue backpressure."""

from __future__ import annotations

from pathlib import Path

from meterd.event import PRIORITY_BATCH, PRIORITY_REALTIME, Event
from meterd.orchestrator import Orchestrator


def test_priority_ordering_is_deterministic(tmp_path: Path):
    """High-priority (real-time) events jump ahead of batch backfill already queued."""
    orch = Orchestrator(tmp_path / "bus", num_workers=1)  # not started: drive manually

    # Dispatch in submission order so we can also assert FIFO *within* a priority. (A raw
    # directory scan would order by filename/uuid, which says nothing about arrival order.)
    low_ids, high_ids, paths = [], [], []
    for _ in range(50):  # batch backfill submitted first
        ev = Event(customer_id="c", resource="r", quantity=1.0, priority=PRIORITY_BATCH)
        paths.append(orch.submit(ev))
        low_ids.append(ev.event_id)
    for _ in range(10):  # real-time submitted after, but must be served first
        ev = Event(customer_id="c", resource="r", quantity=1.0, priority=PRIORITY_REALTIME)
        paths.append(orch.submit(ev))
        high_ids.append(ev.event_id)

    orch.processed_order = []
    for p in paths:
        orch._dispatch(p)
    while orch.process_one(block=False):
        pass

    order = orch.processed_order
    assert set(order[:10]) == set(high_ids), "real-time events did not jump the queue"
    assert set(order[10:]) == set(low_ids)
    assert order[:10] == high_ids  # FIFO preserved within a priority (by arrival order)


def test_bounded_queue_stays_bounded_and_loses_nothing(tmp_path: Path):
    """With a bounded queue + block policy, the in-memory queue never exceeds its cap and
    every event is still processed (the inbox on disk is the overflow buffer)."""
    orch = Orchestrator(
        tmp_path / "bus",
        num_workers=4,
        watcher_kind="polling",
        watcher_opts={"interval_s": 0.002},
        max_queue=32,
        backpressure="block",
    )
    orch.start()
    try:
        oracle: dict[str, float] = {}
        for i in range(3000):  # many distinct customers -> no lost-update concern here
            cid = f"cust_{i % 200}"
            orch.submit(Event(customer_id=cid, resource="r", quantity=1.0))
            oracle[cid] = oracle.get(cid, 0.0) + 1.0
        assert orch.wait_until_drained(timeout=60)
    finally:
        orch.stop()

    assert orch.peak_queue_depth <= 32, f"queue grew to {orch.peak_queue_depth}, cap was 32"
    assert orch.ledger.totals() == oracle  # block policy => no loss
