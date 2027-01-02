"""Durable, per-member incentive quotes and their public HTTP contract."""

import asyncio
import json
from collections import Counter, OrderedDict
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from decimal import ROUND_DOWN, Decimal
from time import monotonic, perf_counter
from typing import Annotated, Any, Literal
from uuid import uuid4

import asyncpg
from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
    model_validator,
)

from .events import emit
from .experiments import (
    Pricing,
    load_config,
    price_batch,
    record_batch,
)
from .pools import read_pool
from .quotes_lib.cache import QuoteCache
from .quotes_lib.models import (
    INCENTIVE_BANNER,
    LOCK_HOURS,
    MAX_TARGETS,
    PREVIEW_REWARD_BADGES,
    PUBLIC_HIGHLIGHTS,
    REWARD_BADGES,
    TARGET_KEY_MAX_BYTES,
    EntityId,
    PublicQuote,
    QuoteRequest,
    QuoteResponse,
    QuoteTarget,
    TargetKey,
    Text,
    check_target_key,
    parse_proof_key,
    proof_key,
    public_quote,
)
from .quotes_lib.pricing import (
    _SIGNALS,  # noqa: F401 - private compatibility export
    pricing_inputs,
    reward_tier,
)
from .quotes_lib.service import load_quotes
from .quotes_lib.storage import (
    INSERT_COLUMNS,
    INSERT_NEW,
    INSERT_QUOTES,
    INSERT_SHARED,
    PROMOTE_QUOTES,
    READ_QUOTES,
    ROW_FIELDS,
    UPSERT,
    active_quote_exposure,
    lock_quote_user,
    outstanding_experiment_delta,
)

# Keep wildcard imports compatible, including the original imported dependencies.
__all__ = [
    "INCENTIVE_BANNER", "INSERT_COLUMNS", "INSERT_NEW", "INSERT_QUOTES", "INSERT_SHARED",
    "LOCK_HOURS", "MAX_TARGETS", "PREVIEW_REWARD_BADGES", "PROMOTE_QUOTES", "PUBLIC_HIGHLIGHTS", "READ_QUOTES",
    "REWARD_BADGES", "ROUND_DOWN", "ROW_FIELDS", "TARGET_KEY_MAX_BYTES", "UPSERT", "APIRouter",
    "AfterValidator", "Annotated", "Any", "BaseModel", "ConfigDict", "Counter", "Decimal",
    "EntityId", "Field", "HTTPException", "Literal", "OrderedDict", "Pricing", "PublicQuote",
    "Query", "QuoteCache", "QuoteRequest", "QuoteResponse", "QuoteTarget", "Request", "Response",
    "StringConstraints", "TargetKey", "Text", "ValidationError", "active_quote_exposure",
    "asyncio", "asyncpg", "check_target_key", "dataclass", "datetime", "emit", "get_quotes",
    "json", "load_config", "load_quotes", "lock_quote_user", "model_validator", "monotonic",
    "outstanding_experiment_delta", "parse_proof_key", "perf_counter", "post_quotes",
    "price_batch", "pricing_inputs", "proof_key", "public_incentives", "public_quote",
    "public_router", "read_pool", "record_batch", "replace", "reward_tier", "router", "timedelta",
    "uuid4",
]

public_router = APIRouter()
router = APIRouter()


@public_router.get("/v1/incentive-policy-public")
async def public_incentives():
    return {
        "headline": "🔥 动态悬赏与算力激励池已开启：浏览展示实时预估，确认认领锁定 3 小时到手奖励！",
        "lock_window_hours": LOCK_HOURS,
        "highlights": PUBLIC_HIGHLIGHTS,
    }


@router.post("/v1/quotes")
async def post_quotes(request: Request) -> Response:
    # Decode directly into validated models and serialize only their public
    # fields, avoiding a second Python object graph on large catalogue pages.
    try:
        query = QuoteRequest.model_validate_json(await request.body())
    except ValidationError:
        raise HTTPException(422, "invalid_request") from None
    result = await load_quotes(request.app.state.pool, request.app.state.quote_cache, query)
    return Response(result.model_dump_json(exclude_none=True), media_type="application/json")


@router.get("/v1/quotes", response_model=QuoteResponse, response_model_exclude_none=True)
async def get_quotes(
    request: Request,
    user_id: Annotated[Text, Query()],
    target_keys: Annotated[str, Query(min_length=1, max_length=MAX_TARGETS * (TARGET_KEY_MAX_BYTES + 1))],
):
    keys = [key.strip() for key in target_keys.split(",")]
    if len(keys) > MAX_TARGETS or any(
        not key or len(key.encode("utf-8")) > TARGET_KEY_MAX_BYTES or "\x00" in key for key in keys
    ):
        raise HTTPException(422, f"Provide up to {MAX_TARGETS} nonempty target_keys")
    try:
        targets = [
            QuoteTarget(target_key=key, target_type=(
                "verifier_uptime_30m" if key.startswith("uptime:") else "proof_node"
            ))
            for key in keys
        ]
    except ValidationError:
        raise HTTPException(422, "invalid_request") from None
    return await load_quotes(request.app.state.pool, request.app.state.quote_cache,
                             QuoteRequest(user_id=user_id, targets=targets))
