"""One equipment-independent JSON line per event, suitable for Vector."""

from contextlib import suppress
from datetime import datetime, timezone
import json
from queue import Full, Queue
import sys
from threading import Event, Lock, Thread
from time import monotonic
from uuid import NAMESPACE_URL, uuid4, uuid5


_queue: Queue[dict | Event] = Queue(maxsize=1024)
_drop_lock = Lock()
_dropped = 0


def dropped_events() -> int:
    """Number of events dropped at enqueue time in this process."""
    with _drop_lock:
        return _dropped


def _write_events() -> None:
    while True:
        item = _queue.get()
        try:
            if isinstance(item, Event):
                item.set()
                continue
            print(json.dumps(item, default=float, allow_nan=False, separators=(",", ":")),
                  file=sys.stdout, flush=True)
        except (OSError, TypeError, ValueError, OverflowError):
            # A closed or full fallback sink must not kill the writer either.
            with suppress(OSError, ValueError):
                print("points telemetry unavailable", file=sys.stderr, flush=True)
        finally:
            _queue.task_done()


Thread(target=_write_events, name="points-telemetry", daemon=True).start()


def flush(timeout: float = 1.0) -> bool:
    """Wait for prior write attempts, including any in progress. For shutdown and tests only."""
    deadline = monotonic() + timeout
    barrier = Event()
    try:
        _queue.put(barrier, timeout=timeout)
    except Full:
        return False
    return barrier.wait(max(0, deadline - monotonic()))


def emit(event: str, *, ledger_id: str | None = None, occurred_at: datetime | None = None, **fields) -> None:
    global _dropped
    # Allowlist only the numeric and categorical fields used by the dashboard.
    # Never forward request bodies, member identities, tokens or model features.
    record = {"event": event}
    for key in ("pool_id", "balance", "rho", "thermostat_coeff", "exposure_3h",
                "latency_ms", "cache_layer", "granted", "decision_code",
                "awarded_score", "quoted_score", "reward_tier", "target_type",
                "strategy_id", "quote_count"):
        if key in fields:
            record[key] = fields[key]
    try:
        # Preserve the original observation time even if the writer is delayed.
        # Only committed awards and their retries share a stable ledger ID.
        record["ts"] = (occurred_at or datetime.now(timezone.utc)).isoformat()
        record["event_id"] = str(uuid5(NAMESPACE_URL, f"{event}/{ledger_id}") if ledger_id else uuid4())
        _queue.put_nowait(record)
    except (Full, OSError):
        # Never wait for space or log a drop back to the congested sink.
        with _drop_lock:
            _dropped += 1
