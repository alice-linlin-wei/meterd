"""Run the orchestrator as a standalone, supervisable process.

The chaos test spawns this with subprocess, SIGKILLs it mid-run to simulate a crash,
and restarts it to prove recovery. SIGINT/SIGTERM trigger a *graceful* drain (finish
queued work, then exit 0); SIGKILL is the abrupt crash the crash-safe ledger survives.

    python -m meterd.runner --root /path/to/bus --workers 8 --shards 8

Writes '<root>/runner.ready' (containing the pid) once the pool is up, so a supervisor
can wait for readiness instead of racing the startup.
"""

from __future__ import annotations

import argparse
import os
import signal
import sys
import threading
from pathlib import Path

from .orchestrator import Orchestrator

READY_FILE = "runner.ready"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="meterd orchestrator process")
    ap.add_argument("--root", required=True)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--shards", type=int, default=8)
    ap.add_argument("--watcher", default="polling", choices=["polling", "watchdog"])
    ap.add_argument("--poll-interval", type=float, default=0.005)
    ap.add_argument("--max-seconds", type=float, default=600.0, help="safety auto-exit")
    args = ap.parse_args(argv)

    orch = Orchestrator(
        args.root,
        num_workers=args.workers,
        num_shards=args.shards,
        watcher_kind=args.watcher,
        watcher_opts={"interval_s": args.poll_interval} if args.watcher == "polling" else None,
    )

    shutdown = threading.Event()

    def _handle(signum, _frame):
        shutdown.set()

    # SIGINT/SIGTERM -> graceful drain. SIGKILL can't be caught (that's the point).
    signal.signal(signal.SIGINT, _handle)
    signal.signal(signal.SIGTERM, _handle)

    orch.start()
    ready = Path(args.root) / READY_FILE
    ready.write_text(str(os.getpid()), encoding="utf-8")

    shutdown.wait(timeout=args.max_seconds)

    orch.stop(drain=True)  # finish queued work before exiting
    try:
        ready.unlink()
    except FileNotFoundError:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
