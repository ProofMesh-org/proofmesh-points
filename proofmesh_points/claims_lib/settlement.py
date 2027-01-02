"""Idempotent claim decisions and credit reversals."""

import json
from uuid import uuid4

from fastapi import HTTPException

from ..db import subtree_enabled
from ..config import DEFAULT_MAX_RETRYABLE_FUTURE_SKEW_SECS
from ..pools import refund_pool
from ..quotes import lock_quote_user
from .adjudication import adjudicate
from .budgets import confirmed_penalty, validate_subtree_id
from .models import ZERO, Claim, Reversal, SplitInvalidated
from .storage import balance, lock_name


def _validate_index_keys(claim: Claim | Reversal | SplitInvalidated) -> None:
    # Model lengths count characters. The request key and the composite
    # (task_id, node_id, node_version) index are constrained by encoded size.
    if len(claim.idempotency_key.encode("utf-8")) > 1800:
        raise HTTPException(422, "idempotency_key exceeds 1800 UTF-8 bytes")
    if isinstance(claim, SplitInvalidated):
        validate_subtree_id("task_id", claim.task_id)
        validate_subtree_id("node_id", claim.node_id)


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
    verified_leaf = 1 if original["claim_type"] == "PROOF_SOLVED" else 0
    accepted_decomp = 1 if original["claim_type"] == "DECOMP_ACCEPTED" else 0
    total = await conn.fetchval("""
        UPDATE pm_points.member_balances
        SET total_score=total_score-$2, solve_score=solve_score-$3,
            compute_score=compute_score-$4, legacy_shadow_score=legacy_shadow_score-$5,
            verified_leaves=GREATEST(0, verified_leaves-$6),
            accepted_decompositions=GREATEST(0, accepted_decompositions-$7),
            updated_at=clock_timestamp()
        WHERE user_id=$1 AND total_score >= $2 AND solve_score >= $3
          AND compute_score >= $4 AND legacy_shadow_score >= $5
        RETURNING total_score
    """, original["user_id"], score, ZERO if compute else score, score if compute else ZERO,
        original["legacy_equiv_score"], verified_leaf, accepted_decomp)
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


async def invalidate_split(conn, claim: SplitInvalidated):
    """Cancel one split version, including late and historical per-leaf awards."""
    await lock_name(conn, "subtree", claim.task_id)
    await lock_quote_user(conn, claim.user_id)
    identity = claim.task_id, claim.node_id, claim.node_version
    owner = await conn.fetchval("""
        SELECT user_id FROM pm_points.split_invalidations
        WHERE task_id=$1 AND node_id=$2 AND node_version=$3
    """, *identity)
    if owner is not None and owner != claim.user_id:
        raise HTTPException(409, "Split owner mismatch")

    reversed_ids = []
    amount = ZERO
    changed = owner is None
    if owner is None:
        # A concatenated label alone may be ambiguous. Match only the authenticated
        # receipt for this exact version. Lock ALL originals before touching pools.
        credits = await conn.fetch("""
            SELECT c.ledger_id, c.user_id, c.awarded_score
            FROM pm_points.claim_decisions d JOIN pm_points.credit_ledger c USING (idempotency_key)
            WHERE d.request_payload->>'claim_type'='DECOMP_ACCEPTED'
              AND c.claim_type='DECOMP_ACCEPTED'
              AND d.request_payload #>> '{evidence,task_id}'=$1
              AND d.request_payload #>> '{evidence,node_id}'=$2
              AND d.request_payload #>> '{evidence,node_version}'=$3::integer::text
            ORDER BY c.ledger_id FOR UPDATE OF c
        """, *identity)
        if any(c["user_id"] != claim.user_id for c in credits):
            raise HTTPException(409, "Split owner mismatch")
        await conn.execute("""
            INSERT INTO pm_points.split_invalidations
                (task_id,node_id,node_version,user_id,member_login,reason,idempotency_key,root_budget_difficulty)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
        """, *identity, claim.user_id, claim.member_login, claim.reason, claim.idempotency_key,
            claim.root_budget_difficulty)
        if credits:
            # Use a fresh snapshot after waiting for any manual reversal.
            already = await conn.fetch("""
                SELECT reverses_ledger_id FROM pm_points.credit_ledger
                WHERE reverses_ledger_id=ANY($1::text[])
            """, [c["ledger_id"] for c in credits])
            skip = {row["reverses_ledger_id"] for row in already}
            pending = [c for c in credits if c["ledger_id"] not in skip]
            if len(pending) > 1:
                # Multiple shares can have different funding mixes. Take both
                # locks in settlement order before refunding even the first.
                await conn.fetch("""
                    SELECT pool_id FROM pm_points.pools
                    WHERE pool_id IN ('experiment_pool','solve_pool') ORDER BY pool_id FOR UPDATE
                """)
            for credit in pending:
                key = claim.idempotency_key if not reversed_ids else f"split-refund:{uuid4().hex}"
                refund, _, _ = await reverse_credit(conn, Reversal(
                    claim_type="REVERSAL", idempotency_key=key, original_ledger_id=credit["ledger_id"],
                ))
                reversed_ids.append(refund["ledger_event_id"])
                amount -= credit["awarded_score"]

    elif claim.reason == "TAUTOLOGICAL_SPLIT":
        # A separate adjudication can confirm an earlier replan. Preserve
        # its original receipt and spending, and never refund it again.
        changed = await conn.fetchval("""
            UPDATE pm_points.split_invalidations
            SET reason='TAUTOLOGICAL_SPLIT', member_login=$5
            WHERE task_id=$1 AND node_id=$2 AND node_version=$3
              AND user_id=$4 AND reason='REPLAN'
            RETURNING true
        """, *identity, claim.user_id, claim.member_login) is True

    penalty = await confirmed_penalty(conn, claim.user_id)
    response = {
        "idempotency_key": claim.idempotency_key, "user_id": claim.user_id,
        "granted": changed, "awarded_score": float(amount),
        "decision_code": ("REVERSED" if reversed_ids else
                          "SPLIT_INVALIDATED" if changed else "SPLIT_ALREADY_INVALIDATED"),
        "matched_quote_id": None, "ledger_event_id": reversed_ids[0] if reversed_ids else None,
        "reversal_ledger_ids": reversed_ids, "low_quality_split_penalty": penalty,
        "user_total_score_after": float(await balance(conn, claim.user_id)), "encouragement": "",
    }
    return response, "solve_pool" if reversed_ids else None, False


async def settle(
    conn, claim: Claim | Reversal | SplitInvalidated, *,
    max_retryable_future_skew_secs: float = DEFAULT_MAX_RETRYABLE_FUTURE_SKEW_SECS,
):
    payload = claim.model_dump_json(exclude_none=isinstance(claim, SplitInvalidated))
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
        # Keep the original reply immutable. Only complete awards carry enough
        # information to re-emit telemetry without guessing historical fields.
        complete = response.get("ledger_event_id") and {
            "granted", "decision_code", "awarded_score",
        }.issubset(response)
        pool_id = replay["pool_id"] if complete else None
        return response, pool_id, False, replay["created_at"]

    # Keep exact replays and conflict detection for historical multibyte
    # keys, but reject oversized new requests before any business writes.
    _validate_index_keys(claim)

    if isinstance(claim, (Reversal, SplitInvalidated)):
        # Historical credits may lack an associated decision. Their keys are
        # still occupied, including when the caller reuses the original key.
        if await conn.fetchval(
            "SELECT 1 FROM pm_points.credit_ledger WHERE idempotency_key=$1", claim.idempotency_key,
        ):
            raise HTTPException(409, "Idempotency key already used")
        if isinstance(claim, SplitInvalidated):
            if not await subtree_enabled(conn):
                raise HTTPException(503, "Subtree settlement disabled")
            response, pool_id, circuit_open = await invalidate_split(conn, claim)
        else:
            response, pool_id, circuit_open = await reverse_credit(conn, claim)
    else:
        response, pool_id, circuit_open = await adjudicate(
            conn, claim, max_retryable_future_skew_secs,
        )
    created_at = await conn.fetchval("""
        INSERT INTO pm_points.claim_decisions(idempotency_key,request_payload,response)
        VALUES($1,$2::jsonb,$3::jsonb) RETURNING created_at
    """, claim.idempotency_key, payload, json.dumps(response))
    return response, pool_id, circuit_open, created_at
