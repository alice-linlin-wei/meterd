"""Orchestrator: watcher -> priority queue -> worker pool -> ledger.

The end-to-end loop: drop an event file, a watcher notices it, a worker thread claims
it (atomic rename), applies it to the crash-safe ledger, and deletes the claim.

  v0  single worker, fire-and-forget.
  v1  request/response correlation: submit_and_wait() blocks until applied (or times
      out), via a request_id -> Event registry.
  v2  N raw daemon worker threads pulling from one shared queue.PriorityQueue
      (real-time jumps batch backfill). Bounded queue -> explicit backpressure.
      Two separate latency series (pickup vs apply).

      NOTE on lost updates (failure mode B): in this v2-before-fix form, *any* worker
      can apply *any* event, so two workers can do the read-modify-write on the same
      customer_id total concurrently and silently drop an increment. Idempotency does
      NOT help — these are distinct events. v2-after-fix fixes this by partitioning by
      customer_id (single writer per shard). The fix lives entirely in dispatch.

Why a raw thread pool and not ThreadPoolExecutor: the executor's internal work queue
is plain FIFO and cannot honor priority. N bare threads on a shared PriorityQueue is
both correct and easier to reason about.
"""

from __future__ import annotations

import itertools
import queue
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

from .bus import Bus
from .event import Event, InvalidEvent
from .ledger import Ledger
from .metrics import Metrics
from .watcher import make_watcher

# Sentinel pushed at shutdown to unblock workers blocked on queue.get().
_POISON = (1_000_000_000, -1, None)


class RequestTimeout(TimeoutError):
    """Raised by submit_and_wait when no result arrives before the deadline."""


@dataclass(slots=True)
class _Pending:
    done: threading.Event
    result: dict | None = None


@dataclass(order=True, slots=True)
class _QItem:
    """Priority-queue entry. Ordered by (priority, seq): lower priority value first,
    then FIFO within a priority via the monotonic seq. path is compared-never."""

    priority: int
    seq: int
    path: Path = field(compare=False)


class Orchestrator:
    def __init__(
        self,
        root: str | Path,
        num_workers: int = 1,
        watcher_kind: str = "watchdog",
        widen_race_window: bool = False,
        watcher_opts: dict | None = None,
        max_queue: int = 0,            # 0 == unbounded
        backpressure: str = "block",   # "block" | "drop"
    ):
        self.bus = Bus(root)
        self.ledger = Ledger(self.bus.ledger_path, widen_race_window=widen_race_window)
        self.metrics = Metrics()
        self.num_workers = num_workers
        self.backpressure = backpressure

        self._queue: queue.PriorityQueue[_QItem] = queue.PriorityQueue(maxsize=max_queue)
        self._seq = itertools.count()
        # Track names already queued so repeated polling-dispatch doesn't flood the queue.
        self._queued: set[str] = set()
        self._qlock = threading.Lock()
        self._running = threading.Event()
        self._workers: list[threading.Thread] = []
        self._watcher = make_watcher(watcher_kind, self.bus, self._dispatch, **(watcher_opts or {}))

        # request/response correlation (v1).
        self._pending: dict[str, _Pending] = {}
        self._pending_lock = threading.Lock()

        # observability: peak queue depth + shed count (backpressure="drop").
        self.peak_queue_depth = 0
        self.shed = 0
        # optional in-order processing trace (tests set this to a list to record order).
        self.processed_order: list[str] | None = None

    # ---- lifecycle -------------------------------------------------------------

    def start(self) -> None:
        self._running.set()
        for i in range(self.num_workers):
            t = threading.Thread(target=self._worker_loop, name=f"worker-{i}", daemon=True)
            t.start()
            self._workers.append(t)
        self._watcher.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._watcher.stop()
        self._running.clear()
        for _ in self._workers:
            self._queue.put(_QItem(*_POISON))
        for t in self._workers:
            t.join(timeout)
        self._workers.clear()
        self.ledger.close()

    # ---- produce ---------------------------------------------------------------

    def submit(self, event: Event) -> Path:
        return self.bus.submit(event)

    def submit_and_wait(self, event: Event, timeout: float = 10.0) -> dict:
        """Submit an event and block until it's applied. Raises RequestTimeout on timeout.

        Correlation is by request_id: register a threading.Event *before* writing to the
        bus (so the worker can never resolve it before we're listening), then wait. The
        per-request timeout means a lost/stuck worker can't hang the caller forever.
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
        """Wake any caller blocked on this event's request_id."""
        if not event.request_id:
            return
        import json

        self.bus.write_result(event.request_id, json.dumps(result, separators=(",", ":")).encode())
        with self._pending_lock:
            pending = self._pending.pop(event.request_id, None)
        if pending is not None:
            pending.result = result
            pending.done.set()

    # ---- watcher callback ------------------------------------------------------

    def _dispatch(self, path: Path) -> None:
        priority = _priority_from_name(path.name)
        with self._qlock:
            if path.name in self._queued:
                return
            self._queued.add(path.name)
        item = _QItem(priority=priority, seq=next(self._seq), path=path)

        if self.backpressure == "drop":
            try:
                self._queue.put_nowait(item)
            except queue.Full:
                # Shed now; the file stays in inbox and is re-dispatched later. So this
                # is backpressure-by-deferral, not data loss.
                with self._qlock:
                    self._queued.discard(path.name)
                self.shed += 1
                return
        else:
            # block: a full in-memory queue stalls the watcher; the inbox (disk) is the
            # overflow buffer. This propagates backpressure to the producer.
            self._queue.put(item)

        depth = self._queue.qsize()
        if depth > self.peak_queue_depth:
            self.peak_queue_depth = depth

    # ---- worker ----------------------------------------------------------------

    def _worker_loop(self) -> None:
        while self._running.is_set():
            item = self._queue.get()
            try:
                if item.path is None:  # poison pill
                    return
                self._process(item.path)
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
        if self.processed_order is not None:
            self.processed_order.append(event.event_id)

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

    def drain_inbox_to_queue(self) -> int:
        """Synchronously enqueue everything currently in the inbox. Used by tests to load
        the priority queue deterministically before any worker pulls from it."""
        count = 0
        for path in self.bus.list_inbox():
            self._dispatch(path)
            count += 1
        return count

    def process_one(self, block: bool = False, timeout: float | None = None) -> bool:
        """Pop and process a single queued item on the caller's thread. Returns False if
        the queue was empty. Lets tests drive processing deterministically (no pool)."""
        try:
            item = self._queue.get(block=block, timeout=timeout)
        except queue.Empty:
            return False
        try:
            if item.path is None:
                return False
            self._process(item.path)
            return True
        finally:
            self._queue.task_done()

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


def _priority_from_name(name: str) -> int:
    """Event files are named 'p<NN>_<event_id>.json' so the dispatcher can prioritize
    without reading the file. Falls back to NORMAL if the prefix is missing."""
    if len(name) >= 4 and name[0] == "p" and name[1:3].isdigit() and name[3] == "_":
        return int(name[1:3])
    from .event import PRIORITY_NORMAL

    return PRIORITY_NORMAL
