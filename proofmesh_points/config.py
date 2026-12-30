"""Environment-backed service settings."""

from dataclasses import dataclass
import math
import os


MAX_RETRYABLE_FUTURE_SKEW_SECS_ENV = "PM_POINTS_MAX_RETRYABLE_FUTURE_SKEW_SECS"
DEFAULT_MAX_RETRYABLE_FUTURE_SKEW_SECS = 300.0
# A larger value would weaken the protection against future-dated forgeries.
MAX_ALLOWED_RETRYABLE_FUTURE_SKEW_SECS = 86_400.0


def _validated_future_skew(value: float | str, *, source: str) -> float:
    try:
        parsed = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{source} must be a finite number of seconds") from exc
    if not math.isfinite(parsed) or parsed < 0.0:
        raise ValueError(f"{source} must be a finite number >= 0.0")
    if parsed > MAX_ALLOWED_RETRYABLE_FUTURE_SKEW_SECS:
        raise ValueError(
            f"{source} must be <= {MAX_ALLOWED_RETRYABLE_FUTURE_SKEW_SECS:g} seconds"
        )
    return parsed


@dataclass(frozen=True, slots=True)
class PointsSettings:
    max_retryable_future_skew_secs: float = DEFAULT_MAX_RETRYABLE_FUTURE_SKEW_SECS

    @classmethod
    def from_env(cls, override: float | None = None) -> "PointsSettings":
        if override is not None:
            value = _validated_future_skew(override, source="max_retryable_future_skew_secs")
        else:
            raw = os.getenv(MAX_RETRYABLE_FUTURE_SKEW_SECS_ENV)
            value = _validated_future_skew(
                raw if raw is not None else DEFAULT_MAX_RETRYABLE_FUTURE_SKEW_SECS,
                source=MAX_RETRYABLE_FUTURE_SKEW_SECS_ENV,
            )
        return cls(max_retryable_future_skew_secs=value)
