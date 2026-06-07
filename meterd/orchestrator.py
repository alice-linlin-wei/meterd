"""Orchestrator: watcher -> queue -> worker(s) -> ledger.

The end-to-end loop: drop an event file, a watcher notices it, a worker thread claims
it (atomic rename), applies it to the crash-safe ledger, and deletes the claim.

  v0  single worker, fire-and-forget.
  v1  request/response correlation: submit_and_wait() blocks until the event is
      applied (or times out), via a request_id -> Event registry.
"""

from __future__ import annotations

import queue
import threading
import time
from dataclasses import dataclass
from pathlib import Path

from .bus import Bus
from .event import Event, InvalidEvent
from .ledger import Ledger
from .metrics import Metrics
from .watcher import make_watcher


class RequestTimeout(TimeoutError):
    """Raised by submit_and_wait when no result arrives before the deadline."""


@dataclass(slots=True)
class _Pending:
    done: threading.Event
    result: dict | None = None


class Orchestrator:
    def __init__(
        self,
        root: str | Path,
        watcher_kind: str = "watchdog",
        widen_race_window: bool = False,
        watcher_opts: dict | None = None,
    ):
        self.bus = Bus(root)
        self.ledger = Ledger(self.bus.ledger_path, widen_race_window=widen_race_window)
        self.metrics = Metrics()
        self._queue: queue.Queue[Path] = queue.Queue()
        # Track names already queued so repeated polling-dispatch doesn't flood the queue.
        self._queued: set[str] = set()
        self._qlock = threading.Lock()
        self._running = threading.Event()
        self._worker: threading.Thread | None = None
        self._watcher = make_watcher(watcher_kind, self.bus, self._dispatch, **(watcher_opts or {}))

        # v1: request/response correlation. request_id -> _Pending(Event, result).
        self._pending: dict[str, _Pending] = {}
        self._pending_lock = threading.Lock()

    # ---- lifecycle -------------------------------------------------------------

    def start(self) -> None:
        self._running.set()
        self._worker = threading.Thread(target=self._worker_loop, name="worker", daemon=True)
        self._worker.start()
        self._watcher.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._watcher.stop()
        self._running.clear()
        self._queue.put(None)  # poison pill to unblock the worker
        if self._worker is not None:
            self._worker.join(timeout)
        self.ledger.close()

    # ---- produce ---------------------------------------------------------------

    def submit(self, event: Event) -> Path:
        return self.bus.submit(event)

    def submit_and_wait(self, event: Event, timeout: float = 10.0) -> dict:
        """Submit an event and block until it's applied. Raises RequestTimeout on timeout.

        Correlation is by request_id: we register a threading.Event *before* writing to
        the bus (so the worker can never resolve it before we're listening), then wait.
        A per-request timeout means a lost/stuck worker can't hang the caller forever.
        """
        if not event.request_id:
            import uuid

            event.request_id = uuid.uuid4().hex
        pending = _Pending(done=threading.Event())
        with self._pending_lock:
            self._pending[event.request_id] = pending

        self.bus.submit(event)
        if not pending.done.wait(timeout):
            with self._pending_lock:
                self._pending.pop(event.request_id, None)
            raise RequestTimeout(f"request {event.request_id} not applied within {timeout}s")
        return pending.result

    def _resolve(self, event: Event, result: dict) -> None:
        """Wake any caller blocked in submit_and_wait for this event's request_id."""
        if not event.request_id:
            return
        # Persist the result to outbox too (supports cross-process correlation).
        import json

        self.bus.write_result(event.request_id, json.dumps(result, separators=(",", ":")).encode())
        with self._pending_lock:
            pending = self._pending.pop(event.request_id, None)
        if pending is not None:
            pending.result = result
            pending.done.set()

    # ---- watcher callback ------------------------------------------------------

    def _dispatch(self, path: Path) -> None:
        with self._qlock:
            if path.name in self._queued:
                return
            self._queued.add(path.name)
        self._queue.put(path)

    # ---- worker ----------------------------------------------------------------

    def _worker_loop(self) -> None:
        while self._running.is_set():
            path = self._queue.get()
            try:
                if path is None:  # poison pill
                    return
                self._process(path)
            finally:
                self._queue.task_done()

    def _process(self, path: Path) -> None:
        claim_wall = time.time()
        claim_perf = time.perf_counter()
        dest = self.bus.claim(path)
        with self._qlock:
            self._queued.discard(path.name)
        if dest is None:
            return  # another worker won the claim (or it was already handled)

        raw = self._read(dest)
        if raw is None:
            return

        try:
            event = Event.from_bytes(raw)
        except InvalidEvent as exc:
            # Defensive I/O: a bad payload must never crash the worker.
            self.bus.dead_letter(dest.name, raw, f"invalid event: {exc}")
            self.metrics.record_dead_lettered()
            self.bus.complete(dest)
            return

        result = self.ledger.apply(event)
        apply_ms = (time.perf_counter() - claim_perf) * 1000.0
        pickup_ms = (claim_wall - event.t_submit) * 1000.0 if event.t_submit else 0.0
        self.bus.complete(dest)

        if result.duplicate:
            self.metrics.record_duplicate()
        else:
            self.metrics.record_processed(pickup_ms, apply_ms)

        # v1: wake any caller blocked on this request_id (resolve even on duplicate, so a
        # retried request still gets an answer).
        self._resolve(
            event,
            {
                "event_id": event.event_id,
                "customer_id": result.customer_id,
                "total": result.total,
                "duplicate": result.duplicate,
            },
        )

    @staticmethod
    def _read(path: Path) -> bytes | None:
        try:
            return path.read_bytes()
        except FileNotFoundError:
            return None

    # ---- helpers ---------------------------------------------------------------

    def wait_until_drained(self, timeout: float = 30.0, settle_s: float = 0.05) -> bool:
        """Block until inbox, queue and processing are all empty (and stay empty briefly)."""
        deadline = time.perf_counter() + timeout
        while time.perf_counter() < deadline:
            if self._is_idle():
                time.sleep(settle_s)
                if self._is_idle():
                    return True
            time.sleep(0.005)
        return False

    def _is_idle(self) -> bool:
        if self._queue.unfinished_tasks > 0:
            return False
        if any(self.bus.inbox.iterdir()):
            return False
        if any(p for p in self.bus.processing.iterdir() if not p.name.startswith(".")):
            return False
        return True
