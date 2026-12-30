"""Authenticated settlement of host and verifier receipts."""

import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_DOWN
from time import perf_counter
from typing import Annotated, Any, Literal
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError, field_validator, model_validator

from .events import emit
from .experiments import Pricing, load_config, price_batch, record_evaluations
from .pools import InsufficientFunds, debit_pool, read_pool, record_credit, refund_pool, reserve_compute
from .quotes import TargetKey, lock_quote_user, outstanding_experiment_delta, proof_key
from .strategies import has_verified_leaf, repeated_template

router = APIRouter()
Identifier = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=512)]
RequestKey = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=1800, pattern=r"^[^\x00]+$"),
]
CENT = Decimal("0.01")
ZERO = Decimal(0)


class Reversal(BaseModel):
    model_config = ConfigDict(extra="forbid")

    claim_type: Literal["REVERSAL"]
    idempotency_key: RequestKey
    original_idempotency_key: RequestKey | None = None
    original_ledger_id: Identifier | None = Field(default=None, pattern=r"^[^\x00]+$")

    @model_validator(mode="after")
    def validate_reference(self):
        if (self.original_idempotency_key is None) == (self.original_ledger_id is None):
            raise ValueError("Supply exactly one original reference")
        return self


class PoolShortfall(HTTPException):
    def __init__(self, pool_id: str, detail: str):
        super().__init__(503, detail)
        self.pool_id = pool_id


class Claim(BaseModel):
    idempotency_key: RequestKey
    user_id: Identifier
    member_login: Identifier
    claim_type: Literal["PROOF_SOLVED", "DECOMP_ACCEPTED", "VERIFIER_UPTIME_30M"]
    target_key: TargetKey
    difficulty: Literal["chore", "normal", "hard"] = "normal"
    evidence: dict[str, Any]

    @field_validator("evidence")
    @classmethod
    def validate_ids(cls, evidence):
        # The replay check casts the request to jsonb before adjudication.
        for name in ("task_id", "node_id", "source_leaf"):
            value = evidence.get(name)
            if isinstance(value, str) and "\x00" in value:
                raise ValueError("Invalid identifier")
        return evidence


class WorkerReceipt(BaseModel):
    worker_id: Identifier
    user_id: Identifier
    member_login: Identifier | None = None
    uptime_ratio: Decimal = Field(ge=0, le=1)
    env_fault_count: int = Field(ge=0)
    timeout_reject_count: int = Field(ge=0)
    verified_jobs_weighted: Decimal = Field(ge=0, max_digits=12, decimal_places=4)
    sandbox_ok: bool
    lcas_warm: bool

    def rejection(self) -> str | None:
        if self.env_fault_count:
            return "REJECTED_ENV_FAULT_IN_WINDOW"
        if self.timeout_reject_count:
            return "REJECTED_TIMEOUT_IN_WINDOW"
        if self.uptime_ratio < Decimal("0.9") or not (self.sandbox_ok and self.lcas_warm):
            return "REJECTED_VERIFIER_HEALTH"
        return None


class WindowReceipt(BaseModel):
    window_start: datetime
    worker_id: Identifier
    workers: list[WorkerReceipt] = Field(min_length=1, max_length=2000)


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


async def lock_name(conn, namespace: str, value: str) -> None:
    await conn.execute("SELECT pg_advisory_xact_lock(hashtextextended($1, $2))", value, {
        "request": 4031, "target": 4032, "window": 4033,
    }[namespace])


async def read_compute(conn, claim: Claim) -> str | tuple[str, Pricing, datetime | None]:
    try:
        window = WindowReceipt.model_validate(claim.evidence)
    except ValidationError:
        return "REJECTED_INVALID_WINDOW_RECEIPT"
    start = window.window_start
    if start.tzinfo is None:
        return "REJECTED_INVALID_WINDOW_RECEIPT"
    start = start.astimezone(timezone.utc)
    now = await conn.fetchval("SELECT clock_timestamp()")
    if start.minute not in (0, 30) or start.second or start.microsecond or start + timedelta(minutes=30) > now:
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
            raise PoolShortfall("compute_pool", "Compute window awaits pool replenishment")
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


async def balance(conn, user_id: str) -> Decimal:
    return await conn.fetchval(
        "SELECT total_score FROM pm_points.member_balances WHERE user_id=$1", user_id
    ) or ZERO


async def adjudicate(conn, claim: Claim):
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
        result = await read_compute(conn, claim)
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
        quote_target = canonical
        if target["source_leaf"]:
            quote_target = None
        elif claim.claim_type == "DECOMP_ACCEPTED":
            try:
                quote_target = proof_key(target["task_id"], target["node_id"], decomposition=True)
            except ValueError:
                # A node label at the byte limit may not fit the longer decomp prefix.
                return response, pool_id, False
        receipt_time = claim.evidence.get("settled_at")
        settled_at = None
        if receipt_time is not None:
            try:
                settled_at = datetime.fromtimestamp(receipt_time, timezone.utc)
            except (TypeError, ValueError, OverflowError, OSError):
                return response, pool_id, False
            if settled_at > await conn.fetchval("SELECT clock_timestamp()"):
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
            if quote["pricing_theta"] is not None:
                theta = quote["pricing_theta"]
            pricing = Pricing(score=quote["quoted_score"], baseline_score=quote["legacy_baseline"],
                              experiment_delta=quote["experiment_delta"], policy=quote["policy_id"],
                              epoch=quote["policy_epoch"])
        else:
            pool = await read_pool(conn, pool_id)
            theta = float(pool.thermostat_coeff)
            pricing, = await price_batch(conn, [target], claim.user_id,
                                         member_login=claim.member_login,
                                         theta=theta, config=config)

        # Older legacy locks priced acceptance as a descendant share. Only
        # a validated source leaf can earn that share, even after a mode switch.
        if (claim.claim_type == "DECOMP_ACCEPTED" and pricing.policy == "legacy_v1"
                and not has_verified_leaf(claim.evidence)):
            response["decision_code"] = "REJECTED_ZERO_AWARD"
            return response, pool_id, False

    ledger_id = f"led_{uuid4().hex}"
    awarded = pricing.score.quantize(CENT)
    delta = pricing.experiment_delta.quantize(CENT)
    circuit_open = False
    try:
        async with conn.transaction():
            if delta > 0:
                try:
                    async with conn.transaction():
                        if quote is None:
                            experiment = await read_pool(conn, "experiment_pool", for_update=True)
                            outstanding = await outstanding_experiment_delta(conn)
                            if experiment.available_balance - outstanding < delta:
                                raise InsufficientFunds("Experiment budget reserved for existing quotes")
                        await debit_pool(conn, "experiment_pool", delta,
                                         ref_claim_id=ledger_id, policy_id=pricing.policy)
                except InsufficientFunds:
                    circuit_open = True
                    if quote is not None:
                        raise
                    awarded = pricing.baseline_score.quantize(CENT)
                    delta = ZERO
            if awarded <= 0:
                response["decision_code"] = "REJECTED_ZERO_AWARD"
                return response, pool_id, circuit_open
            if awarded > delta:
                await debit_pool(conn, pool_id, awarded - delta, ref_claim_id=ledger_id,
                                 policy_id=pricing.policy, settle_locked=quote is not None,
                                 reserved_window=reserved_window)
            member = await record_credit(
                conn, ledger_id=ledger_id, idempotency_key=claim.idempotency_key, user_id=claim.user_id,
                member_login=claim.member_login, pool_id=pool_id, claim_type=claim.claim_type,
                target_key=canonical, awarded_score=awarded, legacy_equiv_score=pricing.baseline_score,
                policy_id=pricing.policy, matched_quote_id=quote["quote_id"] if quote else None,
            )
            if quote:
                table = "score_quote_history" if historical else "score_quotes"
                await conn.execute(
                    f"UPDATE pm_points.{table} SET consumed_at=clock_timestamp() WHERE quote_id=$1",
                    quote["quote_id"],
                )
            if target is None:
                target = {"target_key": canonical, "claim_type": claim.claim_type,
                          "env_fault_count": 0, "healthy_core_hours": 0.5}
            if target:
                await record_evaluations(
                    conn, "claim", claim.idempotency_key, target, pricing, claim.user_id,
                    member_login=claim.member_login, theta=theta, config=config, awarded_score=awarded,
                )
    except InsufficientFunds:
        if compute:
            raise PoolShortfall("compute_pool", "Compute share awaits pool replenishment")
        if quote:
            if circuit_open:
                emit("points.experiment.circuit_breaker", pool_id="experiment_pool",
                     decision_code="EXPERIMENT_POOL_BUDGET")
            raise PoolShortfall("experiment_pool" if circuit_open else pool_id,
                                "Locked award awaits pool replenishment")
        response["decision_code"] = "REJECTED_POOL_BUDGET"
        return response, pool_id, circuit_open

    response.update(
        granted=True,
        decision_code=("GRANTED_LEGACY_FALLBACK" if circuit_open and quote is None else
                       "GRANTED_LOCKED_QUOTE" if quote else "GRANTED_REALTIME"),
        awarded_score=float(awarded), user_total_score_after=float(member["total_score"]),
        matched_quote_id=quote["quote_id"] if quote else None, ledger_event_id=ledger_id,
        encouragement=f"🎉 +{awarded:.2f} 积分！优先攻克 🔥 HIGH_BOUNTY 瓶颈节点，或保持验证机健康在线。",
    )
    return response, pool_id, circuit_open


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


async def settle(conn, claim: Claim | Reversal):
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
        response, pool_id, circuit_open = await adjudicate(conn, claim)
    created_at = await conn.fetchval("""
        INSERT INTO pm_points.claim_decisions(idempotency_key,request_payload,response)
        VALUES($1,$2::jsonb,$3::jsonb) RETURNING created_at
    """, claim.idempotency_key, payload, json.dumps(response))
    return response, pool_id, circuit_open, created_at


@router.post("/v1/claims")
async def submit_claim(request: Request, claim: Annotated[Claim | Reversal, Field(discriminator="claim_type")]):
    started = perf_counter()
    try:
        async with request.app.state.pool.acquire() as conn, conn.transaction():
            response, pool_id, circuit_open, created_at = await settle(conn, claim)
    except PoolShortfall as exc:
        emit("points.claim.failed", pool_id=exc.pool_id, granted=False,
             decision_code="RETRYABLE_POOL_SHORTFALL", latency_ms=(perf_counter() - started) * 1000)
        raise
    if pool_id:
        emit("points.claim.adjudicated", ledger_id=response["ledger_event_id"], occurred_at=created_at,
             pool_id=pool_id, granted=response["granted"], decision_code=response["decision_code"],
             awarded_score=response["awarded_score"], latency_ms=(perf_counter() - started) * 1000)
    if circuit_open:
        emit("points.experiment.circuit_breaker", pool_id="experiment_pool",
             decision_code="EXPERIMENT_POOL_BUDGET")
    return response
