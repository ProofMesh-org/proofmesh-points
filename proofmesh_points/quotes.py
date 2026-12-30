"""Durable, per-member incentive quotes and their public HTTP contract."""

import asyncio
from collections import Counter, OrderedDict
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
import json
from decimal import Decimal, ROUND_DOWN
from time import monotonic, perf_counter
from typing import Annotated, Any, Literal
from uuid import uuid4

import asyncpg
from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import (
    AfterValidator, BaseModel, ConfigDict, Field, StringConstraints, ValidationError, model_validator,
)

from .events import emit
from .experiments import Pricing, load_config, price_batch, record_batch
from .pools import read_pool

router = APIRouter()
MAX_TARGETS = 200
LOCK_HOURS = 3
Text = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=256)]
TARGET_KEY_MAX_BYTES = 1100


def check_target_key(value: str) -> str:
    if len(value.encode("utf-8")) > TARGET_KEY_MAX_BYTES or "\x00" in value:
        raise ValueError("target_key is too long or contains a null character")
    return value


TargetKey = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=TARGET_KEY_MAX_BYTES),
    AfterValidator(check_target_key),
]
EntityId = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=512)]

INCENTIVE_BANNER = "🔥 3h 锁价悬赏已激活：优先攻克带 HIGH_BOUNTY 标记的瓶颈节点可获多倍积分！"
REWARD_BADGES = {
    "HIGH_BOUNTY": "🔥 高倍攻坚悬赏 (3h锁价)",
    "BOOSTED": "⚡ 动态悬赏 (3h锁价)",
    "STANDARD": "3h 锁价悬赏",
}
PUBLIC_HIGHLIGHTS = [
    {"badge": "STALLED_BOUNTY", "title": "硬骨头动态涨价悬赏",
     "summary": "优先攻坚长期卡壳、阻塞下游的高悬赏节点。"},
    {"badge": "PRICE_LOCK_3H", "title": "3 小时锁价",
     "summary": "查询或认领可锁定个人报价 3 小时，锁价期内验证通过且符合结算条件时按报价计分。"},
    {"badge": "DECOMP_SHARE", "title": "高质量拆题与关键路径奖励",
     "summary": "通过高质量拆题和排除反证推进下游工作，获取关键路径奖励。"},
    {"badge": "VERIFIER_UPTIME", "title": "健康验证机每 30 分钟双份奖励",
     "summary": "保持 PMEV 零环境故障和超时拒单，参与 30% 待机保底及 70% 实干核验奖励。"},
    {"badge": "QUOTA_UNLOCK", "title": "高积分解锁更高并发租约配额",
     "summary": "累计积分提升可解锁更高的活跃节点并发配额。"},
]


def proof_key(task: str, node: str, *, decomposition: bool = False, supplied: str | None = None) -> str:
    """Keep simple durable keys unchanged. Frame colon-bearing IDs by UTF-8 byte length."""
    if any(not isinstance(part, str) or not part or len(part) > 512 or part.strip() != part
           for part in (task, node)):
        raise ValueError("Invalid task or node ID")
    prefix = "decomp" if decomposition else "node"
    legacy = f"{prefix}:{task}:{node}"
    key = f"{prefix}2:{len(task.encode())}:{task}{node}" if ":" in task or ":" in node else legacy
    # Hosts may still supply a concatenated label alongside both authoritative
    # IDs. Only the canonical key may reach the cache, quote tables or ledger.
    if supplied is not None and supplied not in (key, legacy):
        raise ValueError("Target key does not match IDs")
    return check_target_key(key)


def parse_proof_key(key: str) -> tuple[str, str]:
    prefix, _, body = key.partition(":")
    first, _, rest = body.partition(":")
    if prefix in {"node2", "decomp2"}:
        size = int(first)
        data = rest.encode()
        task, node = data[:size].decode(), data[size:].decode()
    else:
        task, node = first, rest
    if key != proof_key(task, node, decomposition=prefix in {"decomp", "decomp2"}):
        raise ValueError("Invalid or ambiguous proof key")
    return task, node


class QuoteTarget(BaseModel):
    model_config = ConfigDict(extra="allow", allow_inf_nan=False)

    target_type: Text = "proof_node"
    target_key: TargetKey
    task_id: EntityId | None = None
    node_id: EntityId | None = None
    difficulty: Literal["chore", "normal", "hard"] = "normal"
    stalled_hours: float = Field(default=0, ge=0)
    failed_attempts: int = Field(default=0, ge=0)
    blocked_descendants: int = Field(default=0, ge=0)
    parent_author: str | None = None
    worker_cores: int | None = Field(default=None, ge=1)
    estimated_healthy_workers: int = Field(default=1, ge=1)
    lease_confirmed: bool = False

    @model_validator(mode="after")
    def validate_identity(self):
        if self.target_type == "verifier_uptime_30m":
            if not self.target_key.startswith("uptime:"):
                raise ValueError("Invalid uptime key")
            return self
        decomposition = self.target_key.startswith(("decomp:", "decomp2:"))
        if self.target_type == "decomposition" and not decomposition:
            raise ValueError("Invalid decomposition key")
        if decomposition:
            self.target_type = "decomposition"
        if self.task_id is not None and self.node_id is not None:
            self.target_key = proof_key(
                self.task_id, self.node_id, decomposition=decomposition, supplied=self.target_key,
            )
        else:
            task, node = parse_proof_key(self.target_key)
            if self.task_id not in (None, task) or self.node_id not in (None, node):
                raise ValueError("Target key does not match IDs")
            self.task_id, self.node_id = task, node
        return self


class QuoteRequest(BaseModel):
    user_id: Text
    member_login: str = Field(default="", max_length=256)
    user_features: dict[str, Any] = Field(default_factory=dict)
    targets: list[QuoteTarget] = Field(min_length=1, max_length=MAX_TARGETS)


@dataclass(slots=True)
class PublicQuote:
    target_key: str
    quoted_score: float
    reward_tier: Literal["HIGH_BOUNTY", "BOOSTED", "STANDARD"]
    reward_badge: str
    quote_id: str
    locked_at: datetime
    expires_at: datetime
    cache_hit: bool
    score_hint: str | None = None


class QuoteResponse(BaseModel):
    user_id: str
    policy_epoch: str
    lock_window_hours: int = LOCK_HOURS
    incentive_banner: str = INCENTIVE_BANNER
    quotes: list[PublicQuote]


class QuoteCache:
    """Bounded LRU whose deadlines are derived from the database clock."""

    def __init__(self, max_entries: int = 8192):
        if max_entries < 1:
            raise ValueError("max_entries must be positive")
        self.max_entries = max_entries
        self._entries: OrderedDict[tuple[str, str], tuple[float, dict]] = OrderedDict()

    def get(self, user_id: str, key: str) -> dict | None:
        cache_key = (user_id, key)
        entry = self._entries.get(cache_key)
        if entry is None:
            return None
        deadline, quote = entry
        if deadline <= monotonic():
            del self._entries[cache_key]
            return None
        self._entries.move_to_end(cache_key)
        public = quote.get("cached_public")
        if public is not None and not public.cache_hit:
            quote["cached_public"] = replace(public, cache_hit=True)
        return quote

    def put(self, user_id: str, row: dict, started_at: float) -> None:
        key = (user_id, row["target_key"])
        deadline = started_at + row["remaining_seconds"]
        if deadline <= monotonic():
            return
        existing = self._entries.get(key)
        if existing and existing[1]["locked_at"] > row["locked_at"]:
            return
        self._entries[key] = (deadline, row)
        self._entries.move_to_end(key)
        if len(self._entries) > self.max_entries:
            self._entries.popitem(last=False)


ROW_FIELDS = """
    target_key, quote_id, policy_epoch, policy_id, quoted_score, locked_at, expires_at,
    reward_tier, extract(epoch FROM (expires_at - clock_timestamp()))::float8 AS remaining_seconds
"""


def public_quote(row: dict, *, cache_hit: bool) -> PublicQuote:
    estimated_uptime = row["policy_id"] == "verifier_slice_v1"
    return PublicQuote(
        target_key=row["target_key"], quoted_score=float(row["quoted_score"]),
        reward_tier=row["reward_tier"],
        reward_badge=("健康验证机待机奖励预估" if estimated_uptime
                      else REWARD_BADGES[row["reward_tier"]]),
        quote_id=row["quote_id"], locked_at=row["locked_at"], expires_at=row["expires_at"],
        cache_hit=cache_hit,
        score_hint="estimated_per_30m_window" if estimated_uptime else None,
    )


# Bound each probe by the composite primary key. A cached ANY(array) plan can
# scan every existing quote for the member on each new page of work.
READ_QUOTES = f"""
    SELECT matched.* FROM unnest($2::text[]) AS requested(key)
    CROSS JOIN LATERAL (
        SELECT {ROW_FIELDS} FROM pm_points.score_quotes
        WHERE user_id = $1 AND target_key = requested.key LIMIT 1
    ) AS matched
"""
INSERT_COLUMNS = """
    INSERT INTO pm_points.score_quotes AS quotes (
        user_id, target_key, policy_epoch, policy_id, quote_id, quoted_score,
        legacy_baseline, experiment_delta, reward_tier, locked_at, expires_at, leased_at,
        pricing_inputs, pricing_theta
    )
"""
INSERT_QUOTES = f"""
    {INSERT_COLUMNS}
    SELECT $1, proposed.target_key, $3, proposed.policy_id, proposed.quote_id,
           proposed.quoted_score::numeric, proposed.legacy_baseline::numeric,
           proposed.experiment_delta::numeric,
           proposed.reward_tier, now,
           now + make_interval(hours => {LOCK_HOURS}),
           CASE WHEN proposed.lease_confirmed THEN now END, proposed.inputs::jsonb, $12
    FROM lock_time
    CROSS JOIN unnest($2::text[], $4::text[], $5::text[], $6::text[],
                      $7::text[], $8::text[], $9::text[], $10::boolean[], $11::text[])
        AS proposed(target_key, policy_id, quote_id, quoted_score,
                    legacy_baseline, experiment_delta, reward_tier, lease_confirmed, inputs)
"""
INSERT_NEW = f"""
    WITH lock_time AS (SELECT $13::timestamptz AS now)
    {INSERT_QUOTES}
"""
# Whole pages of equally priced work are common. Send the shared terms once,
# keeping a separate key, identifier, and feature snapshot per target.
INSERT_SHARED = f"""
    {INSERT_COLUMNS}
    SELECT $1, proposed.target_key, $3, $4, $5::text || (proposed.ord - 1)::text,
           $6, $7, $8, $9, $10::timestamptz,
           $10::timestamptz + make_interval(hours => {LOCK_HOURS}), NULL,
           proposed.inputs::jsonb, $12
    FROM unnest($2::text[], $11::text[]) WITH ORDINALITY AS proposed(target_key, inputs, ord)
"""
UPSERT = f"""
    WITH lock_time AS (SELECT clock_timestamp() AS now),
    archive AS (
        INSERT INTO pm_points.score_quote_history (
            user_id, target_key, policy_epoch, policy_id, quote_id, quoted_score,
            legacy_baseline, experiment_delta, reward_tier, locked_at, expires_at,
            leased_at, consumed_at, pricing_inputs, pricing_theta
        )
        SELECT user_id, target_key, policy_epoch, policy_id, quote_id, quoted_score,
               legacy_baseline, experiment_delta, reward_tier, locked_at, expires_at,
               leased_at, consumed_at, pricing_inputs, pricing_theta
        FROM pm_points.score_quotes, lock_time
        WHERE user_id = $1 AND target_key = ANY($2::text[]) AND expires_at <= now
        ON CONFLICT (quote_id) DO NOTHING
    )
    {INSERT_QUOTES}
    ON CONFLICT (user_id, target_key) DO UPDATE SET
        policy_epoch = EXCLUDED.policy_epoch, policy_id = EXCLUDED.policy_id,
        quote_id = EXCLUDED.quote_id, quoted_score = EXCLUDED.quoted_score,
        legacy_baseline = EXCLUDED.legacy_baseline, experiment_delta = EXCLUDED.experiment_delta,
        pricing_inputs = EXCLUDED.pricing_inputs, pricing_theta = EXCLUDED.pricing_theta,
        reward_tier = EXCLUDED.reward_tier, locked_at = EXCLUDED.locked_at,
        expires_at = EXCLUDED.expires_at, leased_at = EXCLUDED.leased_at, consumed_at = NULL
    WHERE quotes.expires_at <= EXCLUDED.locked_at
    RETURNING {ROW_FIELDS}
"""


async def active_quote_exposure(conn: asyncpg.Connection) -> Decimal:
    return await conn.fetchval("""
        SELECT COALESCE(sum(quoted_score), 0) FROM pm_points.score_quotes
        WHERE leased_at IS NOT NULL AND consumed_at IS NULL AND expires_at > statement_timestamp()
    """)


async def lock_quote_user(conn: asyncpg.Connection, user_id: str) -> None:
    await conn.execute("SELECT pg_advisory_xact_lock(782367, hashtext($1))", user_id)


async def outstanding_experiment_delta(conn: asyncpg.Connection) -> Decimal:
    return await conn.fetchval("""
        SELECT COALESCE(sum(experiment_delta), 0) FROM pm_points.score_quotes
        WHERE consumed_at IS NULL AND experiment_delta > 0 AND expires_at > statement_timestamp()
    """)


def reward_tier(score: Decimal, baseline: Decimal) -> str:
    if score >= max(baseline * Decimal("1.5"), Decimal("10")):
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


async def load_quotes(pool: asyncpg.Pool, cache: QuoteCache, query: QuoteRequest) -> QuoteResponse:
    started = perf_counter()
    targets = {target.target_key: target for target in query.targets}
    if len(targets) != len(query.targets):
        raise HTTPException(422, "Duplicate target_key")
    lease_keys = {key for key, target in targets.items()
                  if target.lease_confirmed and target.target_type == "proof_node"}
    rows, layers = {}, {}
    for key in targets:
        if key not in lease_keys and (row := cache.get(query.user_id, key)) is not None:
            rows[key], layers[key] = row, "L1"

    missing = sorted(targets.keys() - rows.keys())
    read_started = monotonic()
    experiment_fallbacks = 0
    if missing:
        async with pool.acquire() as conn, conn.transaction():
            # Requests for one member can overlap across workers. Lease marking and
            # renewal share this lock so mixed batches cannot deadlock each other.
            await lock_quote_user(conn, query.user_id)
            stored_rows = await conn.fetch(READ_QUOTES, query.user_id, missing)
            renew = False
            for row in stored_rows:
                if row["remaining_seconds"] <= 0:
                    renew = True
                    continue
                key = row["target_key"]
                rows[key], layers[key] = dict(row), "PG"
            pending = [key for key in missing if key not in rows]
            if pending:
                config = await load_config(conn)
                theta = (await read_pool(conn, "solve_pool")).thermostat_coeff
                target_data = []
                for key in pending:
                    target = targets[key]
                    data = target.model_dump(exclude_none=True, exclude_defaults=True)
                    if target.target_type == "decomposition":
                        # Descendant shares settle separately and never use this lock.
                        data.update(target_type="decomposition", claim_type="DECOMP_ACCEPTED", verified_leaf=False)
                    target_data.append(data)
                feature_args = {
                    "member_login": query.member_login,
                    "user_features": query.user_features,
                    "theta": float(theta),
                    "config": config,
                }
                prices = await price_batch(conn, target_data, query.user_id, **feature_args)
                if any(targets[key].target_type == "verifier_uptime_30m" for key in pending):
                    compute = await read_pool(conn, "compute_pool")
                    budget = compute.compute_slice
                    for index, key in enumerate(pending):
                        target = targets[key]
                        if target.target_type == "verifier_uptime_30m":
                            standby = (budget * Decimal("0.30") / target.estimated_healthy_workers)
                            prices[index] = Pricing(
                                score=standby.quantize(Decimal("0.01"), rounding=ROUND_DOWN),
                                baseline_score=Decimal(0), experiment_delta=Decimal(0),
                                policy="verifier_slice_v1", epoch=config.epoch,
                            )
                if any(price.experiment_delta > 0 for price in prices):
                    experiment = await read_pool(conn, "experiment_pool", for_update=True)
                    headroom = experiment.available_balance - await outstanding_experiment_delta(conn)
                    for index, price in enumerate(prices):
                        if price.experiment_delta <= 0:
                            continue
                        if price.experiment_delta <= headroom:
                            headroom -= price.experiment_delta
                        else:
                            experiment_fallbacks += 1
                            prices[index] = Pricing(
                                score=price.baseline_score, baseline_score=price.baseline_score,
                                experiment_delta=Decimal(0), policy="legacy_v1", epoch=price.epoch,
                            )
                prefix = f"qt_{uuid4().hex}_"
                quote_ids = [f"{prefix}{i}" for i in range(len(pending))]
                tiers = ["STANDARD" if targets[key].target_type == "verifier_uptime_30m"
                         else reward_tier(price.score, price.baseline_score)
                         for key, price in zip(pending, prices, strict=True)]
                signals = pricing_inputs(target_data, query.user_features)
                first = prices[0]
                shared = (not renew and not lease_keys and len(pending) > 1
                          and all(price == first for price in prices) and len(set(tiers)) == 1)
                if not shared:
                    args = (
                        query.user_id, pending,
                        config.epoch, [price.policy for price in prices],
                        quote_ids, [str(price.score) for price in prices],
                        [str(price.baseline_score) for price in prices],
                        [str(price.experiment_delta) for price in prices],
                        tiers, [key in lease_keys for key in pending], signals, float(theta),
                    )
                if renew:
                    new_rows = await conn.fetch(UPSERT, *args)
                    issued = {row["target_key"]: dict(row) for row in new_rows}
                else:
                    # Build the response while PostgreSQL writes the batch. The
                    # cache stays untouched until the transaction has committed.
                    locked = await conn.fetchval("SELECT clock_timestamp()")
                    expires = locked + timedelta(hours=LOCK_HOURS)
                    if shared:
                        insert = conn.execute(INSERT_SHARED, query.user_id, pending, config.epoch,
                                              first.policy, prefix, first.score, first.baseline_score,
                                              first.experiment_delta, tiers[0], locked, signals, float(theta))
                    else:
                        insert = conn.execute(INSERT_NEW, *args, locked)
                    write = asyncio.create_task(insert)
                    try:
                        await asyncio.sleep(0)
                        issued = {}
                        for i, (key, price) in enumerate(zip(pending, prices, strict=True)):
                            row = dict(target_key=key, quote_id=quote_ids[i], policy_epoch=price.epoch,
                                       policy_id=price.policy, quoted_score=price.score,
                                       reward_tier=tiers[i], locked_at=locked, expires_at=expires,
                                       remaining_seconds=LOCK_HOURS * 3600)
                            row["cached_public"] = public_quote(row, cache_hit=False)
                            issued[key] = row
                    finally:
                        await write
                for key, row in issued.items():
                    rows[key], layers[key] = row, "COMPUTE"
                if config.shadow_policies and issued:
                    evaluations = [
                        (issued[key]["quote_id"], data, price, None)
                        for key, data, price in zip(pending, target_data, prices, strict=True)
                        if key in issued
                    ]
                    await record_batch(conn, "quote", evaluations, query.user_id, **feature_args)
                unresolved = sorted(set(pending) - issued.keys())
                if unresolved:
                    for row in await conn.fetch(READ_QUOTES, query.user_id, unresolved):
                        if row["remaining_seconds"] <= 0:
                            continue
                        key = row["target_key"]
                        rows[key], layers[key] = dict(row), "PG"
                    if any(key not in rows for key in unresolved):
                        raise HTTPException(503, "Quote expired during renewal. Retry the request.")
            if lease_keys:
                await conn.execute("""
                    UPDATE pm_points.score_quotes SET leased_at = clock_timestamp()
                    WHERE user_id = $1 AND quote_id = ANY($2::text[])
                      AND leased_at IS NULL AND consumed_at IS NULL
                      AND expires_at > clock_timestamp()
                """, query.user_id, [rows[key]["quote_id"] for key in lease_keys])
        for key in missing:
            if "cached_public" not in rows[key]:
                rows[key]["cached_public"] = public_quote(rows[key], cache_hit=layers[key] != "COMPUTE")
            cache.put(query.user_id, rows[key], read_started)

    metrics = Counter()
    result = []
    for key in targets:
        row, layer = rows[key], layers[key]
        metrics[layer, row["policy_id"]] += 1
        result.append(row["cached_public"])
    latest = max(rows.values(), key=lambda row: row["locked_at"])
    elapsed_ms = (perf_counter() - started) * 1000
    if experiment_fallbacks:
        emit("points.experiment.circuit_breaker", pool_id="experiment_pool",
             decision_code="EXPERIMENT_POOL_BUDGET", quote_count=experiment_fallbacks)
    for (layer, strategy), count in metrics.items():
        emit("points.quote.issued", latency_ms=elapsed_ms, cache_layer=layer,
             strategy_id=strategy, quote_count=count)
    return QuoteResponse(user_id=query.user_id, policy_epoch=latest["policy_epoch"], quotes=result)


@router.get("/v1/incentive-policy-public")
async def public_incentives():
    return {
        "headline": "🔥 动态悬赏与算力激励池已开启：查分即锁定 3 小时到手奖励！",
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
