"""Inbox watchers: detect new event files and hand their paths to a dispatcher.

Two interchangeable implementations so we can *measure* the latency difference:

  * PollingWatcher — a daemon thread that scans inbox/ on a fixed interval. Dead
    simple, no deps, but pickup latency is bounded below by the poll interval.
  * WatchdogWatcher — kernel file-system notifications via the `watchdog` library.
    Lower latency, event-driven, at the cost of a dependency and OS-specific quirks.

Both call `dispatch(path)` for each newly-visible event file. Dispatch must be
cheap and non-blocking (it enqueues); the actual claim+apply happens downstream.
Double-dispatch is harmless: the atomic-rename claim lets only one worker win.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from pathlib import Path

from .bus import Bus

Dispatch = Callable[[Path], None]


def _is_event_file(path: Path) -> bool:
    return path.suffix == ".json" and not path.name.startswith(".")


class PollingWatcher:
    def __init__(self, bus: Bus, dispatch: Dispatch, interval_s: float = 0.01):
        self.bus = bus
        self.dispatch = dispatch
        self.interval_s = interval_s
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="poll-watcher", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            for path in self.bus.list_inbox():
                self.dispatch(path)
            self._stop.wait(self.interval_s)

    def stop(self, timeout: float = 2.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout)


class WatchdogWatcher:
    def __init__(self, bus: Bus, dispatch: Dispatch):
        self.bus = bus
        self.dispatch = dispatch
        self._observer = None

    def start(self) -> None:
        # Imported lazily so the polling path has zero hard dependency on watchdog.
        from watchdog.events import FileSystemEventHandler
        from watchdog.observers import Observer

        outer = self

        class _Handler(FileSystemEventHandler):
            def _maybe(self, raw_path: str) -> None:
                path = Path(raw_path)
                if _is_event_file(path):
                    outer.dispatch(path)

            def on_created(self, event):
                if not event.is_directory:
                    self._maybe(event.src_path)

            def on_moved(self, event):
                # atomic-write does tmp -> rename, which surfaces as a move on some OSes.
                if not event.is_directory:
                    self._maybe(event.dest_path)

        self._observer = Observer()
        self._observer.schedule(_Handler(), str(self.bus.inbox), recursive=False)
        self._observer.start()
        # Drain anything already sitting in inbox before the observer started.
        for path in self.bus.list_inbox():
            self.dispatch(path)

    def stop(self, timeout: float = 2.0) -> None:
        if self._observer is not None:
            self._observer.stop()
            self._observer.join(timeout)
            self._observer = None


def make_watcher(kind: str, bus: Bus, dispatch: Dispatch, **opts):
    if kind == "polling":
        return PollingWatcher(bus, dispatch, **opts)
    if kind == "watchdog":
        return WatchdogWatcher(bus, dispatch)
    raise ValueError(f"unknown watcher kind: {kind!r}")
