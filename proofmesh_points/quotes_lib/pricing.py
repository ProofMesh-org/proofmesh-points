"""Reward tiers and the pricing inputs retained for settlement."""

import json
from decimal import Decimal

from fastapi import HTTPException


def reward_tier(score: Decimal, baseline: Decimal) -> str:
    if score >= max(baseline * Decimal("1.5"), Decimal("10")):  # noqa: FURB157
        return "HIGH_BOUNTY"
    if score > baseline:
        return "BOOSTED"
    return "STANDARD"


_SIGNALS = frozenset({
    "stalled_hours", "failed_attempts", "blocked_descendants", "ast_complexity",
    "success_rate", "current_load", "parent_author", "self_decomposed", "ancestor_depth",
})


def pricing_inputs(targets: list[dict], profile: dict) -> list[str | None] | None:
    # Keep the narrow set of model inputs that the verification receipt may
    # omit. Never archive arbitrary request extras or proof text.
    defaults = {k: profile[k] for k in ("success_rate", "current_load") if k in profile}
    if not defaults and all(_SIGNALS.isdisjoint(target) for target in targets):
        return None
    result = []
    for target in targets:
        signals = {**defaults, **{k: target[k] for k in _SIGNALS.intersection(target)}}
        try:
            result.append(json.dumps(signals, allow_nan=False) if signals else None)
        except ValueError:
            raise HTTPException(422, "invalid_request") from None
    return result
