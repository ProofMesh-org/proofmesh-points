"""Idempotent claim decisions and credit reversals."""

import json
from uuid import uuid4

from fastapi import HTTPException

from ..config import DEFAULT_MAX_RETRYABLE_FUTURE_SKEW_SECS
from ..pools import refund_pool
from ..quotes import proof_key
from .adjudication import adjudicate
from .models import ZERO, Claim, Reversal
from .receipts import proof_target
from .storage import lock_name


def _replay_quote_key(claim: Claim) -> str | None:
    if claim.claim_type == "VERIFIER_UPTIME_30M":
        return None
    target = proof_target(claim)
    if target is None or target["source_leaf"]:
        return None
    if claim.claim_type == "DECOMP_ACCEPTED":
        try:
            return proof_key(target["task_id"], target["node_id"], decomposition=True)
        except ValueError:
            return None
    return target["target_key"]


async def reverse_credit(conn, claim: Reversal):
    # Both reference forms serialize on the same original, even with different
    # request keys. Check for a winner in a new statement after acquiring the lock.
    column = "ledger_id" if claim.original_ledger_id else "idempotency_key"
    original = await conn.fetchrow(
        f"SELECT * FROM pm_points.credit_ledger WHERE {column}=$1 FOR UPDATE",
        claim.original_ledger_id or claim.original_idempotency_key,
    )
    if original is None:
        raise HTTPException(404, "Original credit not found")
    original_id = original["ledger_id"]
    score = original["awarded_score"]
    if original["claim_type"] == "REVERSAL" or score <= ZERO:
        raise HTTPException(409, "Expected a positive original credit")
    if await conn.fetchval(
        "SELECT 1 FROM pm_points.credit_ledger WHERE reverses_ledger_id=$1", original_id,
    ):
        raise HTTPException(409, "Credit already reversed")

    # A cohort award may span two pools. Follow the actual debits in the
    # settlement lock order (experiment before solve), never today's pricing.
    charges = await conn.fetch("""
        SELECT pool_id, -delta AS amount FROM pm_points.pool_ledger
        WHERE ref_claim_id=$1 AND reason_kind='CLAIM_DISBURSE'
        ORDER BY pool_id
    """, original_id)
    if (any(row["amount"] <= ZERO for row in charges)
            or sum(row["amount"] for row in charges) != score):
        raise HTTPException(409, "Original disbursements do not reconcile")
    ledger_id = f"led_{uuid4().hex}"
    for row in charges:
        await refund_pool(conn, row["pool_id"], row["amount"], ref_claim_id=ledger_id,
                          policy_id=original["policy_id"])

    # Keep the current login if the member has since renamed. Fail closed
    # instead of flooring an inconsistent materialized balance.
    compute = original["pool_id"] == "compute_pool"
    total = await conn.fetchval("""
        UPDATE pm_points.member_balances
        SET total_score=total_score-$2, solve_score=solve_score-$3,
            compute_score=compute_score-$4, legacy_shadow_score=legacy_shadow_score-$5,
            updated_at=clock_timestamp()
        WHERE user_id=$1 AND total_score >= $2 AND solve_score >= $3
          AND compute_score >= $4 AND legacy_shadow_score >= $5
        RETURNING total_score
    """, original["user_id"], score, ZERO if compute else score, score if compute else ZERO,
        original["legacy_equiv_score"])
    if total is None:
        raise HTTPException(409, "Member balance does not cover the credit")
    await conn.execute("""
        INSERT INTO pm_points.credit_ledger
            (ledger_id, idempotency_key, user_id, member_login, pool_id, claim_type, target_key,
             awarded_score, legacy_equiv_score, policy_id, matched_quote_id, reverses_ledger_id)
        SELECT $1, $2, user_id, member_login, pool_id, 'REVERSAL', target_key,
               -awarded_score, -legacy_equiv_score, policy_id, matched_quote_id, ledger_id
        FROM pm_points.credit_ledger WHERE ledger_id=$3
    """, ledger_id, claim.idempotency_key, original_id)
    return {
        "idempotency_key": claim.idempotency_key, "user_id": original["user_id"],
        "granted": True, "decision_code": "REVERSED", "awarded_score": float(-score),
        "matched_quote_id": original["matched_quote_id"], "ledger_event_id": ledger_id,
        "user_total_score_after": float(total), "encouragement": "",
    }, original["pool_id"], False


async def settle(
    conn, claim: Claim | Reversal, *,
    max_retryable_future_skew_secs: float = DEFAULT_MAX_RETRYABLE_FUTURE_SKEW_SECS,
    consumed_quotes: list[tuple[str, str]] | None = None,
):
    payload = claim.model_dump_json()
    await lock_name(conn, "request", claim.idempotency_key)
    replay = await conn.fetchrow("""
        SELECT d.request_payload=$2::jsonb AS matches, d.response::text, d.created_at, c.pool_id
        FROM pm_points.claim_decisions d
        LEFT JOIN pm_points.credit_ledger c USING (idempotency_key)
        WHERE d.idempotency_key=$1
    """, claim.idempotency_key, payload)
    if replay:
        if not replay["matches"]:
            raise HTTPException(409, "Idempotency key already used")
        response = json.loads(replay["response"])
        if consumed_quotes is not None and isinstance(claim, Claim) and response.get("matched_quote_id"):
            consumed_key = _replay_quote_key(claim)
            if consumed_key is not None:
                consumed_quotes.append((claim.user_id, consumed_key))
        # Rejections and older, minimal responses have no stable award to re-emit.
        pool_id = replay["pool_id"] if response.get("ledger_event_id") else None
        return response, pool_id, False, replay["created_at"]

    if isinstance(claim, Reversal):
        # Historical credits may lack an associated decision. Their keys are
        # still occupied, including when the caller reuses the original key.
        if await conn.fetchval(
            "SELECT 1 FROM pm_points.credit_ledger WHERE idempotency_key=$1", claim.idempotency_key,
        ):
            raise HTTPException(409, "Idempotency key already used")
        response, pool_id, circuit_open = await reverse_credit(conn, claim)
    else:
        response, pool_id, circuit_open = await adjudicate(
            conn, claim, max_retryable_future_skew_secs,
            consumed_quotes=consumed_quotes,
        )
    created_at = await conn.fetchval("""
        INSERT INTO pm_points.claim_decisions(idempotency_key,request_payload,response)
        VALUES($1,$2::jsonb,$3::jsonb) RETURNING created_at
    """, claim.idempotency_key, payload, json.dumps(response))
    return response, pool_id, circuit_open, created_at
