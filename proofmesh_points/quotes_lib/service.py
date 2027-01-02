"""Batch quote lookup, issuance and renewal."""

import asyncio
from collections import Counter
from datetime import timedelta
from decimal import ROUND_DOWN, Decimal
from time import perf_counter
from uuid import uuid4

import asyncpg
from fastapi import HTTPException

from ..experiments import Pricing
from .cache import QuoteCache
from .models import LOCK_HOURS, QuoteRequest, QuoteResponse, public_quote
from .pricing import pricing_inputs, reward_tier
from .storage import (
    INSERT_NEW,
    INSERT_SHARED,
    PROMOTE_QUOTES,
    READ_QUOTES,
    UPSERT,
    lock_quote_user,
    outstanding_experiment_delta,
)


async def load_quotes(pool: asyncpg.Pool, cache: QuoteCache, query: QuoteRequest) -> QuoteResponse:
    # Keep runtime overrides on the original quotes module effective.
    from ..quotes import (
        emit,
        load_config,
        monotonic,
        price_batch,
        read_pool,
        record_batch,
    )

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
            config = None
            theta = None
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
                    lock_experiment = any(
                        key in lease_keys and price.experiment_delta > 0
                        for key, price in zip(pending, prices, strict=True)
                    )
                    experiment = await read_pool(conn, "experiment_pool", for_update=lock_experiment)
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
                            row = dict(target_key=key, quote_id=quote_ids[i], policy_epoch=price.epoch,  # noqa: C408
                                       policy_id=price.policy, quoted_score=price.score,
                                       reward_tier=tiers[i], locked_at=locked, expires_at=expires,
                                       leased_at=locked if key in lease_keys else None,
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
            promote_keys = [
                key for key in targets
                if key in lease_keys and layers.get(key) == "PG"
                and rows[key]["leased_at"] is None and rows[key]["consumed_at"] is None
            ]
            if promote_keys:
                if config is None:
                    config = await load_config(conn)
                if theta is None:
                    theta = (await read_pool(conn, "solve_pool")).thermostat_coeff
                promote_data = [
                    targets[key].model_dump(exclude_none=True, exclude_defaults=True)
                    for key in promote_keys
                ]
                current_prices = await price_batch(
                    conn, promote_data, query.user_id,
                    member_login=query.member_login,
                    user_features=query.user_features,
                    theta=float(theta),
                    config=config,
                )
                promoted_terms = []
                for key, current in zip(promote_keys, current_prices, strict=True):
                    old = rows[key]
                    old_score = old["quoted_score"]
                    old_delta = old["experiment_delta"]
                    old_policy = old["policy_id"]
                    new_score = min(old_score, current.score)
                    new_baseline = current.baseline_score
                    new_delta = min(old_delta, max(Decimal(0), new_score - new_baseline))
                    new_policy = (
                        old_policy if new_delta > 0
                        else ("legacy_v1" if current.policy == "legacy_v1" else old_policy)
                    )
                    old_theta = old.get("pricing_theta")
                    new_theta = (
                        float(theta)
                        if old_theta is None or new_score < old_score
                        else min(float(old_theta), float(theta))
                    )
                    promoted_terms.append([
                        key, old["quote_id"], new_score, new_baseline, new_delta, new_policy, new_theta,
                    ])
                if any(term[4] > 0 for term in promoted_terms):
                    experiment = await read_pool(conn, "experiment_pool", for_update=True)
                    headroom = experiment.available_balance - await outstanding_experiment_delta(conn)
                    for term in promoted_terms:
                        if term[4] <= 0:
                            continue
                        if term[4] <= headroom:
                            headroom -= term[4]
                        else:
                            experiment_fallbacks += 1
                            term[2] = term[3]
                            term[4] = Decimal(0)
                            term[5] = "legacy_v1"
                updated_rows = await conn.fetch(
                    PROMOTE_QUOTES,
                    query.user_id,
                    [term[1] for term in promoted_terms],
                    [str(term[2]) for term in promoted_terms],
                    [str(term[3]) for term in promoted_terms],
                    [str(term[4]) for term in promoted_terms],
                    [term[5] for term in promoted_terms],
                    [reward_tier(term[2], term[3]) for term in promoted_terms],
                    [term[6] for term in promoted_terms],
                )
                for updated in updated_rows:
                    rows[updated["target_key"]] = dict(updated)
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
