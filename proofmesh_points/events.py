"""One equipment-independent JSON line per event, suitable for Vector."""

from datetime import datetime, timezone
import json
import sys
from uuid import NAMESPACE_URL, uuid4, uuid5


def emit(event: str, *, ledger_id: str | None = None, occurred_at: datetime | None = None, **fields) -> None:
    # Allowlist only the numeric and categorical fields used by the dashboard.
    # Never forward request bodies, member identities, tokens or model features.
    # Stable across retries of a committed award. Independent observations
    # (including shortfall attempts) each get a fresh nonce, even in one tick.
    event_id = uuid5(NAMESPACE_URL, f"{event}/{ledger_id}") if ledger_id else uuid4()
    record = {"event": event, "event_id": str(event_id),
              "ts": (occurred_at or datetime.now(timezone.utc)).isoformat()}
    for key in ("pool_id", "balance", "rho", "thermostat_coeff", "exposure_3h",
                "latency_ms", "cache_layer", "granted", "decision_code",
                "awarded_score", "quoted_score", "reward_tier", "target_type",
                "strategy_id", "quote_count"):
        if key in fields:
            record[key] = fields[key]
    try:
        print(json.dumps(record, default=float, allow_nan=False,
                         separators=(",", ":")), flush=True)
    except (TypeError, ValueError, OSError):
        # Telemetry failures must never undo a committed award.
        print("points telemetry unavailable", file=sys.stderr)
