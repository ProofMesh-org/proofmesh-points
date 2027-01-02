"""Authenticated settlement of host and verifier receipts."""

import json
from datetime import datetime, timedelta, timezone
from decimal import ROUND_DOWN, Decimal
from time import perf_counter
from typing import Annotated, Any, Literal
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Request
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
    field_validator,
    model_validator,
)

from .claims_lib.adjudication import adjudicate
from .claims_lib.models import (
    CENT,
    ZERO,
    Claim,
    Identifier,
    PoolShortfall,
    RequestKey,
    Reversal,
    RetryableClockSkew,
    WindowReceipt,
    WorkerReceipt,
)
from .claims_lib.receipts import (
    compute_share,
    compute_shares,
    proof_target,
    read_compute,
)
from .claims_lib.settlement import reverse_credit, settle
from .claims_lib.storage import balance, lock_name
from .events import emit
from .experiments import (
    Pricing,
    load_config,
    price_batch,
    record_evaluations,
)
from .pools import (
    InsufficientFunds,
    debit_pool,
    read_pool,
    record_credit,
    refund_pool,
    reserve_compute,
)
from .quotes import (
    TargetKey,
    lock_quote_user,
    outstanding_experiment_delta,
    proof_key,
)
from .strategies import has_verified_leaf, repeated_template

# Keep wildcard imports compatible, including the original imported dependencies.
__all__ = [
    "CENT", "ROUND_DOWN", "ZERO", "APIRouter", "Annotated", "Any", "BaseModel", "Claim",
    "ConfigDict", "Decimal", "Field", "HTTPException", "Identifier", "InsufficientFunds",
    "Literal", "PoolShortfall", "Pricing", "Request", "RequestKey", "Reversal",
    "StringConstraints", "TargetKey", "ValidationError", "WindowReceipt", "WorkerReceipt",
    "adjudicate", "balance", "compute_share", "compute_shares", "datetime", "debit_pool",
    "emit", "field_validator", "has_verified_leaf", "json", "load_config", "lock_name",
    "lock_quote_user", "model_validator", "outstanding_experiment_delta", "perf_counter",
    "price_batch", "proof_key", "proof_target", "read_compute", "read_pool", "record_credit",
    "record_evaluations", "refund_pool", "repeated_template", "reserve_compute",
    "reverse_credit", "router", "settle", "submit_claim", "timedelta", "timezone", "uuid4",
]

router = APIRouter()


@router.post("/v1/claims")
async def submit_claim(request: Request, claim: Annotated[Claim | Reversal, Field(discriminator="claim_type")]):
    started = perf_counter()
    consumed_quotes: list[tuple[str, str]] = []
    try:
        async with request.app.state.pool.acquire() as conn, conn.transaction():
            response, pool_id, circuit_open, created_at = await settle(
                conn, claim,
                max_retryable_future_skew_secs=request.app.state.settings.max_retryable_future_skew_secs,
                consumed_quotes=consumed_quotes,
            )
    except RetryableClockSkew as exc:
        emit("points.claim.failed", pool_id=exc.pool_id, granted=False,
             decision_code="RETRYABLE_CLOCK_SKEW", latency_ms=(perf_counter() - started) * 1000)
        raise
    except PoolShortfall as exc:
        emit("points.claim.failed", pool_id=exc.pool_id, granted=False,
             decision_code="RETRYABLE_POOL_SHORTFALL", latency_ms=(perf_counter() - started) * 1000)
        raise
    quote_cache = getattr(request.app.state, "quote_cache", None)
    if quote_cache is not None:
        for user_id, target_key in consumed_quotes:
            quote_cache.evict(user_id, target_key)
    if pool_id:
        emit("points.claim.adjudicated", ledger_id=response["ledger_event_id"], occurred_at=created_at,
             pool_id=pool_id, granted=response["granted"], decision_code=response["decision_code"],
             awarded_score=response["awarded_score"], latency_ms=(perf_counter() - started) * 1000)
    if circuit_open:
        emit("points.experiment.circuit_breaker", pool_id="experiment_pool",
             decision_code="EXPERIMENT_POOL_BUDGET")
    return response
