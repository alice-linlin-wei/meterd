"""v2 acceptance: the lost-update story (failure mode B).

Many workers applying *distinct* events for the *same* customer_id concurrently. The
per-customer total is a read-modify-write; without same-customer serialization it
silently drops increments. Idempotency does nothing here — these are different events.

  v2-before-fix: no partition -> this reconcile test is expected to FAIL (xfail).
  v2-after-fix:  partition-by-customer -> remove the xfail; it must PASS.

The durable log, by contrast, is always complete (append is locked) — so the second
test passes in both phases and shows the bug is in the in-memory aggregation, not the
ledger of record.
"""

from __future__ import annotations

from pathlib import Path

from meterd.event import Event
from meterd.ledger import Ledger
from meterd.orchestrator import Orchestrator

N_EVENTS = 5000
N_SHARDS = 8
HOT_CUSTOMER = "cust_hot"


def _run_same_customer(tmp_path: Path, num_shards: int) -> tuple[Orchestrator, float]:
    orch = Orchestrator(
        tmp_path / "bus",
        num_workers=8,
        num_shards=num_shards,
        watcher_kind="polling",
        watcher_opts={"interval_s": 0.002},
        widen_race_window=True,  # widen the RMW window: proves the fix, not luck
    )
    orch.start()
    try:
        for _ in range(N_EVENTS):
            orch.submit(Event(customer_id=HOT_CUSTOMER, resource="r", quantity=1.0))
        assert orch.wait_until_drained(timeout=120)
    finally:
        orch.stop()
    return orch, float(N_EVENTS)  # oracle: each event adds 1.0


def test_same_customer_total_reconciles(tmp_path: Path):
    """v2-after-fix: partition-by-customer serializes same-key writes -> exact total,
    even with the race window widened. (At v2-before-fix this was xfail; see git log.)"""
    orch, oracle = _run_same_customer(tmp_path, num_shards=N_SHARDS)
    assert orch.ledger.total(HOT_CUSTOMER) == oracle


def test_durable_log_is_always_complete(tmp_path: Path):
    """The append-only log holds every event, so a rebuild reconciles exactly. This is
    the ledger of record; the in-memory total is just a (now-correct) cache."""
    orch, oracle = _run_same_customer(tmp_path, num_shards=N_SHARDS)
    log_path = orch.bus.ledger_path
    orch.ledger.close()

    rebuilt = Ledger(log_path)
    assert rebuilt.applied_count() == N_EVENTS
    assert rebuilt.total(HOT_CUSTOMER) == oracle
