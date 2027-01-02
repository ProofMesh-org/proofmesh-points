"""Verifier window shares and proof receipt eligibility."""

import json
from datetime import datetime, timedelta, timezone
from decimal import ROUND_DOWN, Decimal

from pydantic import ValidationError

from ..config import DEFAULT_MAX_RETRYABLE_FUTURE_SKEW_SECS
from ..experiments import Pricing
from ..pools import read_pool, reserve_compute
from ..quotes import proof_key
from ..strategies import repeated_template
from .models import (
    CENT,
    ZERO,
    Claim,
    PoolShortfall,
    RetryableClockSkew,
    WindowReceipt,
    WorkerReceipt,
    retry_after_seconds,
)
from .storage import database_now, lock_name


def compute_shares(budget: Decimal, roster: list[WorkerReceipt]) -> dict[str, Decimal]:
    eligible = [receipt for receipt in roster if receipt.rejection() is None]
    weight = sum((receipt.verified_jobs_weighted for receipt in eligible), ZERO)
    if not eligible:
        return {}
    standby = budget * Decimal("0.30") / len(eligible)
    shares = {}
    for worker in eligible:
        work = budget * Decimal("0.70") * worker.verified_jobs_weighted / weight if weight else ZERO
        shares[worker.worker_id] = (standby + work).quantize(CENT, rounding=ROUND_DOWN)
    return shares


def compute_share(budget: Decimal, worker: WorkerReceipt, roster: list[WorkerReceipt]) -> Decimal:
    return compute_shares(budget, roster).get(worker.worker_id, ZERO)


async def read_compute(
    conn, claim: Claim,
    max_retryable_future_skew_secs: float = DEFAULT_MAX_RETRYABLE_FUTURE_SKEW_SECS,
) -> str | tuple[str, Pricing, datetime | None]:
    try:
        window = WindowReceipt.model_validate(claim.evidence)
    except ValidationError:
        return "REJECTED_INVALID_WINDOW_RECEIPT"
    start = window.window_start
    if start.tzinfo is None:
        return "REJECTED_INVALID_WINDOW_RECEIPT"
    start = start.astimezone(timezone.utc)  # noqa: UP017
    now = await database_now(conn)
    window_end = start + timedelta(minutes=30)
    if start.minute not in (0, 30) or start.second or start.microsecond:
        return "REJECTED_INVALID_WINDOW_RECEIPT"
    if window_end > now:
        if (window_end - now).total_seconds() <= max_retryable_future_skew_secs:
            raise RetryableClockSkew("compute_pool")
        return "REJECTED_INVALID_WINDOW_RECEIPT"
    workers = {worker.worker_id: worker for worker in window.workers}
    worker = workers.get(window.worker_id)
    if (len(workers) != len(window.workers) or worker is None or worker.user_id != claim.user_id
            or worker.member_login not in (None, claim.member_login)):
        return "REJECTED_INVALID_WINDOW_RECEIPT"
    canonical = f"uptime:{worker.worker_id}:{start.isoformat()}"
    await lock_name(conn, "window", start.isoformat())
    roster = [workers[name].model_dump(mode="json") for name in sorted(workers)]
    window_row = await conn.fetchrow(
        "SELECT roster::text, budget, reserved FROM pm_points.compute_windows WHERE window_start=$1", start
    )
    if window_row and json.loads(window_row["roster"]) != roster:
        return "REJECTED_WINDOW_ROSTER_MISMATCH"
    rejection = worker.rejection()
    if rejection:
        return rejection
    if window_row:
        share = compute_share(window_row["budget"], worker, window.workers)
        # Pre-migration windows have no hold. Pay those from free funds only.
        reserved_window = start if window_row["reserved"] else None
    else:
        pool = await read_pool(conn, "compute_pool", for_update=True)
        budget = pool.compute_slice
        shares = compute_shares(budget, window.workers)
        reserved = sum(shares.values(), ZERO)
        # Funding determines when the window can open, never the size of its shares.
        if not budget or reserved > pool.spendable_balance:
            retry_after = (
                300 if not budget
                else retry_after_seconds(reserved - pool.spendable_balance, pool.refill_per_hour)
            )
            raise PoolShortfall(
                "compute_pool", "Compute window awaits pool replenishment",
                scope="pool_exhausted", retry_after_secs=retry_after,
            )
        await reserve_compute(conn, reserved)
        await conn.execute(
            """INSERT INTO pm_points.compute_windows(window_start, roster, budget, reserved)
               VALUES ($1,$2::jsonb,$3,$4)""",
            start, json.dumps(roster), budget, reserved,
        )
        share = shares[worker.worker_id]
        reserved_window = start
    pricing = Pricing(score=share, baseline_score=ZERO, experiment_delta=ZERO,
                      policy="verifier_slice_v1", epoch="verifier_slice_v1")
    return canonical, pricing, reserved_window


def proof_target(claim: Claim) -> dict | None:
    evidence = claim.evidence
    task, node = evidence.get("task_id"), evidence.get("node_id")
    try:
        if claim.claim_type == "DECOMP_ACCEPTED" and claim.target_key.startswith(("decomp:", "decomp2:")):
            proof_key(task, node, decomposition=True, supplied=claim.target_key)
            canonical = proof_key(task, node)
        else:
            canonical = proof_key(task, node, supplied=claim.target_key)
    except ValueError:
        return None
    expected = "VERIFIED" if claim.claim_type == "PROOF_SOLVED" else "ACCEPTED"
    if evidence.get("verifier_verdict") != expected:
        return None
    source = evidence.get("source_leaf")
    if source is not None and (
        claim.claim_type != "DECOMP_ACCEPTED" or evidence.get("verified_leaf") is not True
        or not isinstance(source, str) or not source or len(source.encode()) > 512
    ):
        return None
    siblings = evidence.get("sibling_statements")
    if siblings is not None and (
        not isinstance(siblings, list) or not all(isinstance(item, str) for item in siblings)
    ):
        return None
    return {
        **{key: evidence[key] for key in (
            "stalled_hours", "failed_attempts", "blocked_descendants", "parent_author",
            "self_decomposed", "ancestor_depth", "solver_login", "verified_leaf",
        ) if key in evidence},
        "same_template": evidence.get("same_template") is True or repeated_template(siblings or []),
        "source_leaf": source,
        "target_type": "proof_node", "target_key": canonical, "claim_type": claim.claim_type,
        "task_id": task, "node_id": node, "difficulty": claim.difficulty,
    }


def quote_target_key(claim_type: str, target: dict) -> str | None:
    """Derive the score_quotes target_key for a validated proof/decomp target."""
    if target["source_leaf"]:
        return None
    if claim_type == "DECOMP_ACCEPTED":
        return proof_key(target["task_id"], target["node_id"], decomposition=True)
    return target["target_key"]
