"""Claim eligibility, quote matching and award disbursement."""

import json
from datetime import datetime, timezone
from decimal import Decimal
from uuid import uuid4

import asyncpg

from ..config import DEFAULT_MAX_RETRYABLE_FUTURE_SKEW_SECS
from ..events import emit
from ..experiments import Pricing, load_config, price_batch, record_evaluations
from ..pools import InsufficientFunds, debit_pool, read_pool, record_credit
from ..quotes import lock_quote_user, outstanding_experiment_delta
from ..strategies import has_verified_leaf
from .models import CENT, ZERO, Claim, PoolShortfall, RetryableClockSkew, retry_after_seconds
from .receipts import proof_target, quote_target_key, read_compute
from .storage import balance, database_now, lock_name


async def adjudicate(
    conn, claim: Claim,
    max_retryable_future_skew_secs: float = DEFAULT_MAX_RETRYABLE_FUTURE_SKEW_SECS,
    *,
    consumed_quotes: list[tuple[str, str]] | None = None,
):
    compute = claim.claim_type == "VERIFIER_UPTIME_30M"
    pool_id = "compute_pool" if compute else "solve_pool"
    response = {
        "idempotency_key": claim.idempotency_key, "user_id": claim.user_id,
        "granted": False, "decision_code": "REJECTED_INVALID_RECEIPT", "awarded_score": 0.0,
        "matched_quote_id": None, "ledger_event_id": None,
        "user_total_score_after": float(await balance(conn, claim.user_id)),
        "encouragement": "",
    }
    quote = None
    historical = False
    config = None
    target = None
    reserved_window = None
    if compute:
        result = await read_compute(conn, claim, max_retryable_future_skew_secs)
        if isinstance(result, str):
            response["decision_code"] = result
            return response, pool_id, False
        canonical, pricing, reserved_window = result
    else:
        target = proof_target(claim)
        if target is None:
            return response, pool_id, False
        canonical = target["target_key"]
        if claim.claim_type == "DECOMP_ACCEPTED" and target["same_template"]:
            response["decision_code"] = "REJECTED_INELIGIBLE_DECOMPOSITION"
            return response, pool_id, False
        if target["source_leaf"]:
            # One share per verified descendant. Do not consume the separate
            # fixed-price acceptance quote for the ancestor itself.
            canonical = "share:" + json.dumps(
                [target["task_id"], target["node_id"], target["source_leaf"]],
                separators=(",", ":"), ensure_ascii=False,
            )

    await lock_name(conn, "target", f"{claim.claim_type}:{canonical}")
    duplicate = await conn.fetchval(
        "SELECT EXISTS(SELECT 1 FROM pm_points.credit_ledger WHERE target_key=$1 AND claim_type=$2)",
        canonical, claim.claim_type,
    )
    if not duplicate and canonical.startswith("node2:"):
        # An old ledger label alone cannot identify the pair. Only the original
        # receipt can establish that this specific contribution was paid.
        task, node = target["task_id"], target["node_id"]
        duplicate = await conn.fetchval("""
            SELECT EXISTS(
                SELECT 1 FROM pm_points.credit_ledger c
                JOIN pm_points.claim_decisions d USING (idempotency_key)
                WHERE c.target_key=$1 AND c.claim_type=$2
                  AND d.request_payload #>> '{evidence,task_id}' = $3
                  AND d.request_payload #>> '{evidence,node_id}' = $4
            )
        """, f"node:{task}:{node}", claim.claim_type, task, node)
    if duplicate:
        response["decision_code"] = "REJECTED_TARGET_ALREADY_SETTLED"
        return response, pool_id, False

    theta = 1.0
    if not compute:
        try:
            quote_target = quote_target_key(claim.claim_type, target)
        except ValueError:
            # A node label at the byte limit may not fit the longer decomp prefix.
            return response, pool_id, False
        receipt_time = claim.evidence.get("settled_at")
        settled_at = None
        if receipt_time is not None:
            try:
                settled_at = datetime.fromtimestamp(receipt_time, timezone.utc)  # noqa: UP017
            except (TypeError, ValueError, OverflowError, OSError):
                return response, pool_id, False
            now = await database_now(conn)
            future_skew_secs = (settled_at - now).total_seconds()
            if future_skew_secs > 0:
                if future_skew_secs <= max_retryable_future_skew_secs:
                    raise RetryableClockSkew(pool_id)
                return response, pool_id, False
        # Renewal and archival share the member lock with settlement, keeping the
        # selected quote immutable until the award and consumption commit.
        await lock_quote_user(conn, claim.user_id)
        quote = await conn.fetchrow(
            """SELECT * FROM pm_points.score_quotes
               WHERE user_id=$1 AND target_key=$2 AND consumed_at IS NULL
                 AND locked_at <= coalesce($3::timestamptz,clock_timestamp())
                 AND expires_at > coalesce($3::timestamptz,clock_timestamp())""",
            claim.user_id, quote_target, settled_at,
        )
        if quote is None and settled_at is not None:
            quote = await conn.fetchrow(
                """SELECT * FROM pm_points.score_quote_history
                   WHERE user_id=$1 AND target_key=$2 AND consumed_at IS NULL
                     AND locked_at <= $3 AND expires_at > $3
                   ORDER BY locked_at DESC LIMIT 1""",
                claim.user_id, quote_target, settled_at,
            )
            historical = quote is not None
        config = await load_config(conn)
        if quote:
            if quote["pricing_inputs"]:
                target.update(json.loads(quote["pricing_inputs"]))
            if quote["leased_at"] is not None:
                if quote["pricing_theta"] is not None:
                    theta = quote["pricing_theta"]
                pricing = Pricing(score=quote["quoted_score"], baseline_score=quote["legacy_baseline"],
                                  experiment_delta=quote["experiment_delta"], policy=quote["policy_id"],
                                  epoch=quote["policy_epoch"])
            else:
                # Unleased browse quotes are indicative estimates: enforce the
                # same anti-call-option cap and live-policy funding attribution
                # as lease promotion so skipping lease_confirmed never pays more.
                live_pool = await read_pool(conn, pool_id)
                live_theta = float(live_pool.thermostat_coeff)
                current, = await price_batch(
                    conn, [target], claim.user_id,
                    member_login=claim.member_login,
                    theta=live_theta, config=config,
                )
                capped_score = min(quote["quoted_score"], current.score)
                capped_baseline = current.baseline_score
                capped_delta = min(
                    current.experiment_delta,
                    max(ZERO, capped_score - capped_baseline),
                )
                pricing = Pricing(
                    score=capped_score,
                    baseline_score=capped_baseline,
                    experiment_delta=capped_delta,
                    policy=current.policy,
                    epoch=config.epoch,
                )
                old_theta = quote["pricing_theta"]
                theta = (
                    live_theta
                    if old_theta is None or capped_score < quote["quoted_score"]
                    else min(float(old_theta), live_theta)
                )
        else:
            pool = await read_pool(conn, pool_id)
            theta = float(pool.thermostat_coeff)
            if settled_at is not None:
                pricing_now = await database_now(conn)
                if (pricing_now - settled_at).total_seconds() > 120:
                    theta = min(theta, 1.0)
            pricing, = await price_batch(conn, [target], claim.user_id,
                                         member_login=claim.member_login,
                                         theta=theta, config=config)

        # Older legacy locks priced acceptance as a descendant share. Only
        # a validated source leaf can earn that share, even after a mode switch.
        if (claim.claim_type == "DECOMP_ACCEPTED"
                and (pricing.policy == "legacy_v1" or (quote is not None and quote["policy_id"] == "legacy_v1"))
                and not has_verified_leaf(claim.evidence)):
            response["decision_code"] = "REJECTED_ZERO_AWARD"
            return response, pool_id, False

    ledger_id = f"led_{uuid4().hex}"
    awarded = pricing.score.quantize(CENT)
    delta = pricing.experiment_delta.quantize(CENT)
    circuit_open = False
    experiment_shortfall = False
    experiment_shortfall_deficit: Decimal | None = None
    leased_quote = quote is not None and quote["leased_at"] is not None
    try:
        async with conn.transaction():
            if delta > 0:
                try:
                    async with conn.transaction():
                        # Always acquire experiment_pool FOR UPDATE before checking
                        # expiry or active reservations (lock order: user ->
                        # experiment_pool -> solve_pool). Only an unexpired leased
                        # row in score_quotes is already reserved for this claim.
                        experiment = await read_pool(conn, "experiment_pool", for_update=True)
                        locked_now = await database_now(conn)
                        exclude_quote_id = (
                            quote["quote_id"]
                            if (leased_quote and not historical and quote["expires_at"] > locked_now)
                            else None
                        )
                        other_reservations = await outstanding_experiment_delta(
                            conn,
                            exclude_quote_id=exclude_quote_id,
                            observed_at=locked_now,
                        )
                        free_experiment = experiment.available_balance - other_reservations
                        if free_experiment < delta:
                            experiment_shortfall_deficit = delta - free_experiment
                            raise InsufficientFunds("Experiment budget reserved for existing quotes")
                        await debit_pool(conn, "experiment_pool", delta,
                                         ref_claim_id=ledger_id, policy_id=pricing.policy)
                except InsufficientFunds:
                    circuit_open = True
                    fallback_award = pricing.baseline_score.quantize(CENT)
                    if leased_quote or (
                        claim.claim_type == "DECOMP_ACCEPTED"
                        and quote is not None
                        and awarded > ZERO
                        and fallback_award <= ZERO
                    ):
                        experiment_shortfall = True
                        raise
                    awarded = fallback_award
                    delta = ZERO
            if awarded <= 0:
                response["decision_code"] = "REJECTED_ZERO_AWARD"
                return response, pool_id, circuit_open
            if awarded > delta:
                await debit_pool(conn, pool_id, awarded - delta, ref_claim_id=ledger_id,
                                 policy_id=pricing.policy, settle_locked=leased_quote,
                                 reserved_window=reserved_window)
            member = await record_credit(
                conn, ledger_id=ledger_id, idempotency_key=claim.idempotency_key, user_id=claim.user_id,
                member_login=claim.member_login, pool_id=pool_id, claim_type=claim.claim_type,
                target_key=canonical, awarded_score=awarded, legacy_equiv_score=pricing.baseline_score,
                policy_id=pricing.policy, matched_quote_id=quote["quote_id"] if quote else None,
            )
            if quote:
                if historical:
                    await conn.execute(
                        "UPDATE pm_points.score_quote_history SET consumed_at=clock_timestamp() WHERE quote_id=$1",
                        quote["quote_id"],
                    )
                    await conn.execute(
                        """UPDATE pm_points.score_quotes
                           SET consumed_at=clock_timestamp()
                           WHERE user_id=$1 AND target_key=$2 AND consumed_at IS NULL""",
                        claim.user_id, quote["target_key"],
                    )
                else:
                    await conn.execute(
                        "UPDATE pm_points.score_quotes SET consumed_at=clock_timestamp() WHERE quote_id=$1",
                        quote["quote_id"],
                    )
                if consumed_quotes is not None:
                    consumed_quotes.append((claim.user_id, quote["target_key"]))
            if target is None:
                target = {"target_key": canonical, "claim_type": claim.claim_type,
                          "env_fault_count": 0, "healthy_core_hours": 0.5}
            if target:
                await record_evaluations(
                    conn, "claim", claim.idempotency_key, target, pricing, claim.user_id,
                    member_login=claim.member_login, theta=theta, config=config, awarded_score=awarded,
                )
    except InsufficientFunds:
        if circuit_open:
            emit("points.experiment.circuit_breaker", pool_id="experiment_pool",
                 decision_code="EXPERIMENT_POOL_BUDGET")
        await _raise_pool_shortfall(
            conn,
            pool_id=pool_id,
            awarded=awarded,
            delta=delta,
            compute=compute,
            leased_quote=leased_quote,
            experiment_shortfall=experiment_shortfall,
            experiment_shortfall_deficit=experiment_shortfall_deficit,
        )

    response.update(
        granted=True,
        decision_code=("GRANTED_LEGACY_FALLBACK" if circuit_open else
                       "GRANTED_LOCKED_QUOTE" if quote else "GRANTED_REALTIME"),
        awarded_score=float(awarded), user_total_score_after=float(member["total_score"]),
        matched_quote_id=quote["quote_id"] if quote else None, ledger_event_id=ledger_id,
        encouragement=f"🎉 +{awarded:.2f} 积分！优先攻克 🔥 HIGH_BOUNTY 瓶颈节点，或保持验证机健康在线。",
    )
    return response, pool_id, circuit_open


async def _raise_pool_shortfall(
    conn: asyncpg.Connection,
    *,
    pool_id: str,
    awarded: Decimal,
    delta: Decimal,
    compute: bool,
    leased_quote: bool,
    experiment_shortfall: bool,
    experiment_shortfall_deficit: Decimal | None = None,
) -> None:
    if compute:
        pool = await read_pool(conn, "compute_pool")
        deficit = max(ZERO, awarded - pool.spendable_balance)
        raise PoolShortfall(
            "compute_pool", "Compute share awaits pool replenishment",
            scope="pool_exhausted",
            retry_after_secs=retry_after_seconds(deficit, pool.refill_per_hour),
        )
    if experiment_shortfall:
        assert experiment_shortfall_deficit is not None
        pool = await read_pool(conn, "experiment_pool")
        deficit = max(ZERO, experiment_shortfall_deficit)
        raise PoolShortfall(
            "experiment_pool",
            "Locked award awaits pool replenishment" if leased_quote else "Quoted award awaits pool replenishment",
            scope="pool_exhausted",
            retry_after_secs=retry_after_seconds(deficit, pool.refill_per_hour),
        )
    pool = await read_pool(conn, pool_id)
    needed = awarded - delta
    if leased_quote:
        deficit = max(ZERO, needed - (pool.available_balance + pool.overdraft_limit))
        raise PoolShortfall(
            pool_id, "Locked award awaits pool replenishment",
            scope="pool_exhausted",
            retry_after_secs=retry_after_seconds(deficit, pool.refill_per_hour),
        )
    deficit = max(ZERO, needed - pool.available_balance)
    scope = (
        "unquoted_only"
        if pool.overdraft_limit > ZERO and pool.available_balance > -pool.overdraft_limit
        else "pool_exhausted"
    )
    raise PoolShortfall(
        pool_id, "Unquoted award awaits pool replenishment",
        scope=scope,
        retry_after_secs=retry_after_seconds(deficit, pool.refill_per_hour),
    )
