"""The billing core: a crash-safe, idempotent, append-only ledger.

Design (see project plan §3):

  * Durability + audit: every applied event is appended as one line to `ledger.jsonl`
    (`event_id, customer_id, quantity`). The log is the source of truth; the in-memory
    totals are a cache rebuilt by replaying it.

  * Exactly-once *effect*: the `event_id` is the idempotency key. Re-applying a seen
    `event_id` is a no-op. So at-least-once delivery + idempotent apply = exactly-once.

  * Crash safety: after each append we `flush()` so the bytes leave Python's user-space
    buffer into the OS page cache — that survives a *process* kill (the kernel already
    has the data). We deliberately do NOT `fsync`: fsync only buys durability across a
    power loss / kernel panic, and it would throttle throughput by an order of
    magnitude. A SIGKILL mid-write can still leave a torn final line, so replay tolerates
    an unparseable last line instead of crashing — that is the recovery path the chaos
    test exercises.

  * Lost-update note (failure mode B): the per-customer total is a read-modify-write.
    This class does NOT lock it. Serializing same-customer writes is the *caller's* job
    (the orchestrator partitions by customer_id). Keeping the lock out of here is what
    lets v2 demonstrate the lost-update bug and then fix it purely in dispatch.
"""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass
from pathlib import Path

from .event import Event


@dataclass(slots=True)
class ApplyResult:
    applied: bool        # True if this call committed the event
    duplicate: bool      # True if the event_id was already applied (no-op)
    total: float         # the customer's running total after this call
    customer_id: str


class Ledger:
    """Append-only event log + in-memory per-customer totals."""

    def __init__(self, log_path: str | Path, widen_race_window: bool = False):
        self.log_path = Path(log_path)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        # widen_race_window inserts a thread yield inside the totals read-modify-write so
        # the lost-update race is *deterministically* observable in the v2-before-fix demo.
        # It does NOT change correctness — when the caller serializes per customer, the
        # widened window is harmless.
        self._widen = widen_race_window

        self._applied: set[str] = set()
        self._totals: dict[str, float] = {}
        # Guards only the durable log + the applied set (so dedup decisions are atomic).
        # It intentionally does NOT cover the totals update.
        self._log_lock = threading.Lock()
        self._fh = None  # opened lazily / on load

        self.load()

    # ---- durability / recovery -------------------------------------------------

    def load(self) -> None:
        """Rebuild applied-set + totals by replaying the log. Torn last line tolerated."""
        self._applied.clear()
        self._totals.clear()
        if self.log_path.exists():
            for rec in self._replay(self.log_path):
                eid = rec["event_id"]
                if eid in self._applied:
                    continue  # dedup on replay — a crash may have logged a dup
                self._applied.add(eid)
                self._totals[rec["customer_id"]] = (
                    self._totals.get(rec["customer_id"], 0.0) + rec["quantity"]
                )
        # Open for append after replay so new writes land at EOF.
        self._fh = open(self.log_path, "a", encoding="utf-8")

    @staticmethod
    def _replay(path: Path):
        """Yield valid records; skip a torn/partial final line instead of crashing."""
        with open(path, "r", encoding="utf-8") as f:
            lines = f.readlines()
        for i, line in enumerate(lines):
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except (json.JSONDecodeError, UnicodeDecodeError):
                # Only the *last* line may legitimately be torn by a mid-write SIGKILL.
                # A broken line anywhere else means real corruption — still skip it (the
                # event will be redelivered from the bus), but it shouldn't normally happen.
                if i == len(lines) - 1:
                    break
                continue
            yield rec

    # ---- apply -----------------------------------------------------------------

    def apply(self, event: Event) -> ApplyResult:
        cid, qty = event.customer_id, event.quantity

        # Step 1: durable, idempotent log append. Dedup decision + append + applied.add
        # must be atomic, hence the lock — otherwise two threads both miss the set and
        # both append the same event_id.
        with self._log_lock:
            if event.event_id in self._applied:
                return ApplyResult(False, True, self._totals.get(cid, 0.0), cid)
            self._append_log(event)
            self._applied.add(event.event_id)

        # Step 2: aggregate into the in-memory total. This read-modify-write is NOT
        # guarded — correctness here depends on the caller serializing per customer_id.
        cur = self._totals.get(cid, 0.0)
        if self._widen:
            time.sleep(0)  # yield: let another thread interleave and expose the race
        self._totals[cid] = cur + qty
        return ApplyResult(True, False, self._totals[cid], cid)

    def _append_log(self, event: Event) -> None:
        rec = json.dumps(
            {"event_id": event.event_id, "customer_id": event.customer_id, "quantity": event.quantity},
            separators=(",", ":"),
        )
        self._fh.write(rec + "\n")
        # flush -> page cache; survives process kill. No fsync (see module docstring).
        self._fh.flush()

    # ---- reads -----------------------------------------------------------------

    def total(self, customer_id: str) -> float:
        return self._totals.get(customer_id, 0.0)

    def totals(self) -> dict[str, float]:
        # dict.copy() is a single C call under the GIL -> atomic snapshot even if other
        # threads are writing *other* keys concurrently.
        return self._totals.copy()

    def applied_count(self) -> int:
        return len(self._applied)

    def has_applied(self, event_id: str) -> bool:
        return event_id in self._applied

    def close(self) -> None:
        if self._fh is not None:
            self._fh.flush()
            self._fh.close()
            self._fh = None
