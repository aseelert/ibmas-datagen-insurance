"""In-memory history of the streaming rounds of this pod.

Nothing is written to the customer's database: the app keeps the last RING_SIZE rounds in a ring buffer in the pod's memory
(lost when the pod restarts; the browser keeps a copy of what it last fetched, see app.js). Each pod has its own buffer.
"""
from __future__ import annotations

import datetime as dt
import itertools
import socket
import threading
from collections import deque
from typing import Any

from .config import settings

RING_SIZE = 2000
SOURCE = "this pod's memory"

_lock = threading.Lock()
_buf: deque[dict[str, Any]] = deque(maxlen=RING_SIZE)
_ids = itertools.count(1)


def record(trigger: str, sinks: str, customers: int, policies: int, updates: int, ok: bool, duration_ms: int,
           error: str | None, ts: float | None = None) -> dict[str, Any]:
    """Append one round. `ts` is the start of the round in epoch seconds (default: now minus the duration)."""
    import time
    start = ts if ts is not None else time.time() - duration_ms / 1000
    row = {"run_id": 0, "ts": start, "started_at": dt.datetime.fromtimestamp(start, dt.timezone.utc).isoformat(),
           "pod": settings.POD_NAME or socket.gethostname(), "trigger": trigger, "sinks": sinks, "customers": customers,
           "policies": policies, "updates": updates, "ok": bool(ok), "duration_ms": int(duration_ms), "error": error}
    with _lock:
        row["run_id"] = next(_ids)
        _buf.append(row)
    return row


def recent(limit: int = 200) -> list[dict[str, Any]]:
    """Newest first."""
    with _lock:
        rows = list(_buf)
    return [dict(r) for r in reversed(rows)][:max(0, limit)]


def since(epoch: float) -> list[dict[str, Any]]:
    with _lock:
        return [dict(r) for r in _buf if r["ts"] >= epoch]


def last_hour_stats(now: float | None = None) -> tuple[int, int]:
    import time
    rows = since((now if now is not None else time.time()) - 3600)
    return len(rows), sum(1 for r in rows if not r["ok"])


def clear() -> None:
    with _lock:
        _buf.clear()
