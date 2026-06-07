"""Usage event: the unit of work on the bus.

An event is a tiny JSON document. `event_id` is the idempotency key — the whole
exactly-once guarantee hangs off it, so it must be present and stable across retries.
"""

from __future__ import annotations

import json
import math
import time
import uuid
from dataclasses import asdict, dataclass, field


# Priority is a small int; lower number = higher priority (heap pops smallest first).
# Real-time metering should jump ahead of batch backfill.
PRIORITY_REALTIME = 0
PRIORITY_NORMAL = 5
PRIORITY_BATCH = 9


class InvalidEvent(ValueError):
    """Raised when a payload can't be parsed or fails validation."""


@dataclass(slots=True)
class Event:
    customer_id: str
    resource: str
    quantity: float
    event_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    ts: float = field(default_factory=time.time)
    priority: int = PRIORITY_NORMAL
    # Correlation id for request/response (v1); None for fire-and-forget.
    request_id: str | None = None
    # Wall-clock stamp set when the event is written to the bus; used to measure
    # watcher-pickup latency (written -> claimed). Left None until submitted.
    t_submit: float | None = None

    def to_bytes(self) -> bytes:
        return json.dumps(asdict(self), separators=(",", ":")).encode("utf-8")

    @classmethod
    def from_bytes(cls, raw: bytes | str) -> "Event":
        # Parse first, then validate — surface a single InvalidEvent either way so the
        # watcher can quarantine without special-casing the failure type.
        try:
            data = json.loads(raw)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise InvalidEvent(f"not valid JSON: {exc}") from exc
        if not isinstance(data, dict):
            raise InvalidEvent("event payload must be a JSON object")
        return cls.from_dict(data)

    @classmethod
    def from_dict(cls, data: dict) -> "Event":
        customer_id = data.get("customer_id")
        resource = data.get("resource")
        quantity = data.get("quantity")

        if not isinstance(customer_id, str) or not customer_id:
            raise InvalidEvent("customer_id must be a non-empty string")
        if not isinstance(resource, str) or not resource:
            raise InvalidEvent("resource must be a non-empty string")
        if isinstance(quantity, bool) or not isinstance(quantity, (int, float)):
            raise InvalidEvent("quantity must be a number")
        if not math.isfinite(quantity):
            raise InvalidEvent("quantity must be finite")

        return cls(
            customer_id=customer_id,
            resource=resource,
            quantity=float(quantity),
            event_id=data.get("event_id") or uuid.uuid4().hex,
            ts=float(data.get("ts", time.time())),
            priority=int(data.get("priority", PRIORITY_NORMAL)),
            request_id=data.get("request_id"),
            t_submit=data.get("t_submit"),
        )
