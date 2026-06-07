"""Instrumentation: counters + the two latency series that produce every benchmark.

The cardinal rule (project plan v2): keep **watcher-pickup latency** (written ->
claimed) and **apply latency** (claimed -> committed to ledger) as *separate* series.
Merging them hides where time actually goes. We record raw samples and compute
percentiles on demand.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field


def percentile(samples: list[float], p: float) -> float:
    """Nearest-rank percentile (p in [0,100]). Returns 0.0 for an empty series."""
    if not samples:
        return 0.0
    ordered = sorted(samples)
    if p <= 0:
        return ordered[0]
    if p >= 100:
        return ordered[-1]
    # nearest-rank: ceil(p/100 * N) - 1
    rank = int((p / 100.0) * len(ordered) + 0.999999)
    rank = min(max(rank, 1), len(ordered))
    return ordered[rank - 1]


@dataclass
class Metrics:
    processed: int = 0
    duplicates: int = 0
    failed: int = 0
    dead_lettered: int = 0
    # Raw latency samples in milliseconds, kept separate on purpose.
    pickup_ms: list[float] = field(default_factory=list)
    apply_ms: list[float] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def record_processed(self, pickup_ms: float, apply_ms: float) -> None:
        with self._lock:
            self.processed += 1
            self.pickup_ms.append(pickup_ms)
            self.apply_ms.append(apply_ms)

    def record_duplicate(self) -> None:
        with self._lock:
            self.duplicates += 1

    def record_failed(self) -> None:
        with self._lock:
            self.failed += 1

    def record_dead_lettered(self) -> None:
        with self._lock:
            self.dead_lettered += 1

    def summary(self) -> dict:
        with self._lock:
            return {
                "processed": self.processed,
                "duplicates": self.duplicates,
                "failed": self.failed,
                "dead_lettered": self.dead_lettered,
                "pickup_ms": {
                    "p50": round(percentile(self.pickup_ms, 50), 3),
                    "p99": round(percentile(self.pickup_ms, 99), 3),
                    "max": round(max(self.pickup_ms), 3) if self.pickup_ms else 0.0,
                },
                "apply_ms": {
                    "p50": round(percentile(self.apply_ms, 50), 3),
                    "p99": round(percentile(self.apply_ms, 99), 3),
                    "max": round(max(self.apply_ms), 3) if self.apply_ms else 0.0,
                },
            }
