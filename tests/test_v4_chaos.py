"""v4 acceptance: reliability hardening + the chaos correctness test (the credibility
artifact).

The chaos test is oracle-based: we generate the load, so we know the exact expected
per-customer totals. Mid-run we (a) SIGKILL the orchestrator process and restart it,
(b) inject duplicate event_ids, and (c) write 5% malformed JSON. Then we assert the
three invariants still hold: every event applied exactly once, totals reconcile, and
exactly the corrupted files land in the DLQ.
"""

from __future__ import annotations

import json
import subprocess
import sys
import threading
import time
from pathlib import Path

from meterd.bus import Bus
from meterd.event import Event
from meterd.ledger import Ledger
from meterd.orchestrator import Orchestrator

REPO_ROOT = Path(__file__).resolve().parent.parent


# ---- small, in-process reliability tests ---------------------------------------

def test_malformed_json_is_quarantined_without_crashing(tmp_path: Path):
    orch = Orchestrator(
        tmp_path / "bus", num_workers=4, num_shards=4,
        watcher_kind="polling", watcher_opts={"interval_s": 0.003},
    )
    orch.start()
    try:
        oracle: dict[str, float] = {}
        for i in range(200):
            cid = f"cust_{i % 20}"
            orch.submit(Event(customer_id=cid, resource="r", quantity=1.0))
            oracle[cid] = oracle.get(cid, 0.0) + 1.0
        corrupt_names = []
        for i in range(20):
            name = f"p05_corrupt_{i}.json"
            orch.bus.submit_raw(name, b"{ this is not valid json :(")
            corrupt_names.append(name)
        assert orch.wait_until_drained(timeout=30)
    finally:
        orch.stop()

    assert orch.ledger.totals() == oracle           # valid events all applied
    assert orch.bus.dlq_count() == len(corrupt_names)  # corrupt ones quarantined
    assert orch.metrics.dead_lettered == len(corrupt_names)


def test_graceful_drain_processes_everything_on_the_bus(tmp_path: Path):
    orch = Orchestrator(
        tmp_path / "bus", num_workers=8, num_shards=8,
        watcher_kind="polling", watcher_opts={"interval_s": 0.005},
    )
    orch.start()
    oracle: dict[str, float] = {}
    for i in range(3000):
        cid = f"cust_{i % 100}"
        orch.submit(Event(customer_id=cid, resource="r", quantity=2.0))
        oracle[cid] = oracle.get(cid, 0.0) + 2.0
    orch.stop(drain=True)  # graceful: must finish everything currently on the bus

    assert orch.ledger.totals() == oracle


# ---- the chaos test ------------------------------------------------------------

def _launch(root: Path, workers: int = 8) -> subprocess.Popen:
    ready = root / "runner.ready"
    if ready.exists():
        ready.unlink()
    proc = subprocess.Popen(
        [sys.executable, "-m", "meterd.runner", "--root", str(root),
         "--workers", str(workers), "--shards", str(workers),
         "--watcher", "polling", "--poll-interval", "0.003"],
        cwd=str(REPO_ROOT),
    )
    deadline = time.perf_counter() + 15
    while time.perf_counter() < deadline:
        if ready.exists():
            return proc
        if proc.poll() is not None:
            raise RuntimeError(f"runner exited early with {proc.returncode}")
        time.sleep(0.02)
    proc.kill()
    raise RuntimeError("runner did not become ready")


def _wait_drained(bus: Bus, timeout: float = 90.0) -> bool:
    """Drained == inbox and processing both empty for two consecutive checks."""
    def empty() -> bool:
        inbox = [p for p in bus.inbox.iterdir() if not p.name.startswith(".")]
        proc = [p for p in bus.processing.iterdir() if not p.name.startswith(".")]
        return not inbox and not proc

    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if empty():
            time.sleep(0.15)
            if empty():
                return True
        time.sleep(0.05)
    return False


def _dlq_names(bus: Bus) -> set[str]:
    log = bus.dlq / "dead_letter.jsonl"
    if not log.exists():
        return set()
    names = set()
    with open(log, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                names.add(json.loads(line)["name"])
    return names


def test_chaos_kill_restart_duplicates_corruption_reconciles(tmp_path: Path):
    root = tmp_path / "bus"
    bus = Bus(root)

    n = 10_000
    customers = 500
    events: list[Event] = []
    oracle: dict[str, float] = {}
    for i in range(n):
        cid = f"cust_{i % customers}"
        qty = float((i % 9) + 1)
        ev = Event(customer_id=cid, resource="gpu_seconds", quantity=qty)
        events.append(ev)
        oracle[cid] = oracle.get(cid, 0.0) + qty

    # 1) Start the orchestrator and flood the inbox from a background thread (the runner
    #    is a separate process, so it drains fast -- we must be able to kill mid-flood).
    proc = _launch(root)
    producer = threading.Thread(target=lambda: [bus.submit(ev) for ev in events])
    producer.start()

    # 2) SIGKILL it while both producing and consuming are in progress (uncatchable -> a
    #    real crash, mid-write torn ledger line included).
    time.sleep(0.25)
    proc.kill()
    proc.wait()
    producer.join()  # finish writing the remaining events to the inbox (now pending)

    # Confirm the kill genuinely interrupted work (otherwise recovery isn't exercised).
    pre = Ledger(bus.ledger_path)
    applied_at_kill = pre.applied_count()
    pre.close()
    assert applied_at_kill < n, f"kill should land mid-flight; applied={applied_at_kill}"

    # 3) Inject adversarial input while it's down:
    #    (a) duplicate event_ids (distinct filenames, same id) -> must dedup to no-op,
    #    (b) 5% malformed JSON -> must be quarantined to the DLQ, never applied.
    for k in range(1000):
        ev = events[(k * 7) % n]
        bus.submit_raw(f"p05_dup{k}_{ev.event_id}.json", ev.to_bytes())
    corrupt_names = set()
    for i in range(n // 20):  # 5%
        name = f"p05_corrupt_{i}.json"
        bus.submit_raw(name, b'{"customer_id": "x", "quantity": ' + bytes([i % 64 + 33]))
        corrupt_names.add(name)

    # 4) Restart: crash recovery (reclaim stranded claims + replay log) + finish the job.
    proc2 = _launch(root)
    assert _wait_drained(bus, timeout=120), "did not drain after restart"
    proc2.terminate()  # graceful shutdown
    proc2.wait(timeout=30)

    # 5) Assert the three invariants from the durable ledger of record.
    ledger = Ledger(bus.ledger_path)
    assert ledger.applied_count() == n, "every event must be applied exactly once"
    assert ledger.totals() == oracle, "totals must reconcile (0 lost, 0 double-counted)"
    assert _dlq_names(bus) == corrupt_names, "DLQ must hold exactly the corrupted files"
