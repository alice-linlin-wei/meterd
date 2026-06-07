"""The file-system message bus: directories as queues, files as messages.

Layout under a root dir:
    inbox/        events waiting to be claimed
    processing/   events a worker has claimed (atomic rename from inbox)
    outbox/       per-request results (v1)
    dlq/          dead-letter + quarantined malformed payloads (v4)
    ledger.jsonl  the append-only ledger

Claim semantics: `os.rename(inbox/x -> processing/x)` is atomic — exactly one worker
wins the rename, so it's a race-free claim across threads (and processes). If a worker
dies after claiming but before deleting, the file is stranded in processing/; the
reclaim sweep returns stale files to inbox/. Idempotent apply is the correctness
backstop that makes any resulting re-delivery a no-op.
"""

from __future__ import annotations

import os
import time
import uuid
from pathlib import Path

from .event import Event

# write/delete retry: handles transient FS errors (Windows EPERM/file-lock, races).
_RETRY_DELAYS = (0.001, 0.005, 0.02, 0.1, 0.25)


def _with_retry(fn):
    """Run a filesystem op, retrying transient OSErrors with backoff."""
    last = None
    for delay in (0.0, *_RETRY_DELAYS):
        if delay:
            time.sleep(delay)
        try:
            return fn()
        except FileNotFoundError:
            raise  # not transient — caller lost a race; let it decide
        except OSError as exc:
            last = exc
    raise last


class Bus:
    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.inbox = self.root / "inbox"
        self.processing = self.root / "processing"
        self.outbox = self.root / "outbox"
        self.dlq = self.root / "dlq"
        self.ledger_path = self.root / "ledger.jsonl"
        for d in (self.inbox, self.processing, self.outbox, self.dlq):
            d.mkdir(parents=True, exist_ok=True)

    # ---- produce ---------------------------------------------------------------

    def submit(self, event: Event) -> Path:
        """Write an event into inbox/ atomically (tmp write + rename).

        The filename carries the priority ('p<NN>_<event_id>.json') so the dispatcher
        can order the queue without opening the file. Priority is clamped to 00..99.
        """
        # Always stamp: t_submit is "when this event entered the bus", which is now.
        # (Reclaimed files keep their original stamp because reclaim renames, not submits.)
        event.t_submit = time.time()
        prio = max(0, min(99, int(event.priority)))
        dest = self.inbox / f"p{prio:02d}_{event.event_id}.json"
        self._atomic_write(dest, event.to_bytes())
        return dest

    def submit_raw(self, name: str, raw: bytes) -> Path:
        """Write an arbitrary payload (used to inject malformed JSON in chaos tests)."""
        dest = self.inbox / name
        self._atomic_write(dest, raw)
        return dest

    def _atomic_write(self, dest: Path, raw: bytes) -> None:
        tmp = dest.with_name(f".{dest.name}.{uuid.uuid4().hex}.tmp")
        with open(tmp, "wb") as f:
            f.write(raw)
            f.flush()
        _with_retry(lambda: os.replace(tmp, dest))

    # ---- claim / consume -------------------------------------------------------

    def list_inbox(self) -> list[Path]:
        # Ignore in-progress tmp files (leading dot).
        return sorted(p for p in self.inbox.iterdir() if p.is_file() and not p.name.startswith("."))

    def claim(self, path: Path) -> Path | None:
        """Atomically move inbox/x -> processing/x. Returns the new path, or None if
        another worker already claimed it (FileNotFoundError on rename)."""
        dest = self.processing / path.name
        try:
            _with_retry(lambda: os.rename(path, dest))
        except FileNotFoundError:
            return None
        return dest

    def complete(self, processing_path: Path) -> None:
        """Delete a fully-processed claim. Tolerates an already-deleted file."""
        try:
            _with_retry(processing_path.unlink)
        except FileNotFoundError:
            pass

    def reclaim_stale(self, older_than_s: float) -> list[Path]:
        """Return stranded claims (a worker died mid-flight) to the inbox."""
        now = time.time()
        reclaimed = []
        for p in list(self.processing.iterdir()):
            if not p.is_file() or p.name.startswith("."):
                continue
            try:
                age = now - p.stat().st_mtime
            except FileNotFoundError:
                continue
            if age < older_than_s:
                continue
            dest = self.inbox / p.name
            try:
                _with_retry(lambda: os.rename(p, dest))
                reclaimed.append(dest)
            except FileNotFoundError:
                continue  # someone else handled it
        return reclaimed

    # ---- results / dead-letter -------------------------------------------------

    def write_result(self, request_id: str, payload: bytes) -> Path:
        dest = self.outbox / f"{request_id}.json"
        self._atomic_write(dest, payload)
        return dest

    def read_result(self, request_id: str) -> bytes | None:
        path = self.outbox / f"{request_id}.json"
        try:
            return path.read_bytes()
        except FileNotFoundError:
            return None

    def dead_letter(self, name: str, raw: bytes, reason: str) -> Path:
        """Append a dead-letter record (auditable .jsonl) and stash the raw payload."""
        import json

        rec = json.dumps({"name": name, "reason": reason, "ts": time.time()}, separators=(",", ":"))
        dlq_log = self.dlq / "dead_letter.jsonl"
        with open(dlq_log, "a", encoding="utf-8") as f:
            f.write(rec + "\n")
            f.flush()
        stash = self.dlq / f"{name}.{uuid.uuid4().hex}.raw"
        self._atomic_write(stash, raw)
        return stash

    def dlq_count(self) -> int:
        dlq_log = self.dlq / "dead_letter.jsonl"
        if not dlq_log.exists():
            return 0
        with open(dlq_log, "r", encoding="utf-8") as f:
            return sum(1 for line in f if line.strip())
