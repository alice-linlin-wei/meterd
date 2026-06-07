"""v1 acceptance: request/response correlation with per-request timeout."""

from __future__ import annotations

from pathlib import Path

import pytest

from meterd.event import Event
from meterd.orchestrator import Orchestrator, RequestTimeout


def test_submit_and_wait_returns_result(tmp_path: Path):
    orch = Orchestrator(tmp_path / "bus", watcher_kind="watchdog")
    orch.start()
    try:
        r1 = orch.submit_and_wait(Event(customer_id="cust_1", resource="r", quantity=3.0), timeout=10)
        r2 = orch.submit_and_wait(Event(customer_id="cust_1", resource="r", quantity=4.0), timeout=10)
    finally:
        orch.stop()

    assert r1["customer_id"] == "cust_1" and r1["total"] == 3.0 and not r1["duplicate"]
    assert r2["total"] == 7.0  # blocked until applied, so totals are visible in order


def test_timeout_raises_and_cleans_up_when_worker_is_lost(tmp_path: Path):
    """Lost-worker injection: nothing is processing, so the caller must time out cleanly."""
    orch = Orchestrator(tmp_path / "bus", watcher_kind="watchdog")
    # Deliberately do NOT start() -> no watcher, no worker == a permanently lost worker.
    with pytest.raises(RequestTimeout):
        orch.submit_and_wait(Event(customer_id="c", resource="r", quantity=1.0), timeout=0.4)

    # The pending registry must not leak after a timeout.
    assert orch._pending == {}


def test_late_processing_after_timeout_does_not_crash(tmp_path: Path):
    """If the worker recovers after the caller already gave up, applying the now-orphaned
    event must still succeed (there's simply no one left to resolve)."""
    orch = Orchestrator(tmp_path / "bus", watcher_kind="watchdog")
    with pytest.raises(RequestTimeout):
        orch.submit_and_wait(Event(customer_id="cust_9", resource="r", quantity=5.0), timeout=0.3)

    orch.start()  # worker comes online and drains the stranded event
    try:
        assert orch.wait_until_drained(timeout=10)
    finally:
        orch.stop()
    assert orch.ledger.total("cust_9") == 5.0
