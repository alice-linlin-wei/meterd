"""v0 acceptance: core loop, race-free claim, idempotency, crash recovery."""

from __future__ import annotations

import json
import threading
from pathlib import Path

import pytest

from meterd.bus import Bus
from meterd.event import Event
from meterd.ledger import Ledger
from meterd.orchestrator import Orchestrator


def _make_events(n: int, customers: int = 50) -> tuple[list[Event], dict[str, float]]:
    """Generate events plus the oracle (expected per-customer totals)."""
    events, oracle = [], {}
    for i in range(n):
        cid = f"cust_{i % customers}"
        qty = float((i % 7) + 1)
        events.append(Event(customer_id=cid, resource="gpu_seconds", quantity=qty))
        oracle[cid] = oracle.get(cid, 0.0) + qty
    return events, oracle


@pytest.mark.parametrize("watcher_kind", ["polling", "watchdog"])
def test_end_to_end_totals_reconcile(tmp_path: Path, watcher_kind: str):
    orch = Orchestrator(tmp_path / "bus", watcher_kind=watcher_kind)
    orch.start()
    try:
        events, oracle = _make_events(1200)
        for ev in events:
            orch.submit(ev)
        assert orch.wait_until_drained(timeout=30), "did not drain in time"
    finally:
        orch.stop()

    assert orch.ledger.totals() == oracle
    assert orch.ledger.applied_count() == len(events)  # each event applied exactly once
    assert orch.metrics.processed == len(events)
    assert orch.metrics.duplicates == 0


def test_claim_is_race_free(tmp_path: Path):
    """Many threads racing to claim the same files: each file claimed exactly once."""
    bus = Bus(tmp_path / "bus")
    events = [Event(customer_id="c", resource="r", quantity=1.0) for _ in range(1000)]
    for ev in events:
        bus.submit(ev)

    claimed_by: dict[str, int] = {}
    lock = threading.Lock()
    paths = bus.list_inbox()

    def worker():
        for p in paths:
            dest = bus.claim(p)
            if dest is not None:
                with lock:
                    claimed_by[p.name] = claimed_by.get(p.name, 0) + 1

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(claimed_by) == len(events)
    assert all(count == 1 for count in claimed_by.values()), "a file was claimed twice"


def test_idempotent_apply_no_double_count(tmp_path: Path):
    ledger = Ledger(tmp_path / "ledger.jsonl")
    ev = Event(customer_id="cust_1", resource="r", quantity=10.0)

    r1 = ledger.apply(ev)
    r2 = ledger.apply(ev)  # same event_id replayed

    assert r1.applied and not r1.duplicate
    assert r2.duplicate and not r2.applied
    assert ledger.total("cust_1") == 10.0  # counted once, not twice
    assert ledger.applied_count() == 1


def test_recovery_rebuilds_totals_from_log(tmp_path: Path):
    log = tmp_path / "ledger.jsonl"
    ledger = Ledger(log)
    for i in range(100):
        ledger.apply(Event(customer_id=f"c{i % 5}", resource="r", quantity=2.0))
    before = ledger.totals()
    ledger.close()

    # Simulate a process restart: a fresh Ledger replays the same log.
    recovered = Ledger(log)
    assert recovered.totals() == before
    assert recovered.applied_count() == 100


def test_replay_tolerates_torn_final_line(tmp_path: Path):
    """A SIGKILL mid-append can leave a torn last line — replay must skip it, not crash."""
    log = tmp_path / "ledger.jsonl"
    ledger = Ledger(log)
    ledger.apply(Event(customer_id="c0", resource="r", quantity=5.0, event_id="e0"))
    ledger.apply(Event(customer_id="c1", resource="r", quantity=7.0, event_id="e1"))
    ledger.close()

    # Append a partial, un-terminated JSON line as a crash would.
    with open(log, "a", encoding="utf-8") as f:
        f.write('{"event_id":"e2","customer_id":"c0","quan')  # torn, no newline

    recovered = Ledger(log)  # must not raise
    assert recovered.total("c0") == 5.0
    assert recovered.total("c1") == 7.0
    assert recovered.applied_count() == 2  # torn record ignored


def test_crash_after_apply_before_delete_does_not_double_count(tmp_path: Path):
    """Failure mode A: event applied + logged, but the claim file survives a crash.
    On restart it is re-delivered, but idempotent apply makes the re-apply a no-op."""
    bus = Bus(tmp_path / "bus")
    log = bus.ledger_path
    ev = Event(customer_id="cust_9", resource="r", quantity=42.0, event_id="evt-A")

    # First "process": claim + apply, then crash before bus.complete() deletes the claim.
    bus.submit(ev)
    [path] = bus.list_inbox()
    dest = bus.claim(path)
    ledger = Ledger(log)
    ledger.apply(Event.from_bytes(dest.read_bytes()))
    ledger.close()
    # (no bus.complete -> claim file stranded in processing/, simulating a crash)

    # Restart: stale claim reclaimed to inbox, re-delivered, re-applied.
    bus.reclaim_stale(older_than_s=0.0)
    [redelivered] = bus.list_inbox()
    dest2 = bus.claim(redelivered)
    ledger2 = Ledger(log)
    result = ledger2.apply(Event.from_bytes(dest2.read_bytes()))
    bus.complete(dest2)

    assert result.duplicate  # idempotency caught the re-delivery
    assert ledger2.total("cust_9") == 42.0  # not 84.0
