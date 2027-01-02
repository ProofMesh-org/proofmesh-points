"""Continuous pool refills and transactional credit accounting."""

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_DOWN
import json

import asyncpg


POOL_UNIT = Decimal("0.0001")
CREDIT_UNIT = Decimal("0.01")
ZERO = Decimal(0)


class InsufficientFunds(ValueError):
    """The pool cannot fund this debit within its permitted limit."""


@dataclass(frozen=True, slots=True)
class PoolSnapshot:
    pool_id: str
    display_name: str
    available_balance: Decimal
    max_capacity: Decimal
    target_balance: Decimal
    overdraft_limit: Decimal
    refill_per_hour: Decimal
    last_refilled_at: datetime
    updated_at: datetime
    reserved: Decimal = ZERO

    @property
    def spendable_balance(self) -> Decimal:
        return self.available_balance - self.reserved

    @property
    def compute_slice(self) -> Decimal:
        """Configured half-hour budget, independent of current funding."""
        return (self.refill_per_hour / 2).quantize(CREDIT_UNIT, rounding=ROUND_DOWN)

    @property
    def thermostat_coeff(self) -> Decimal:
        return thermostat(self.available_balance, self.target_balance)

    @property
    def reserve_balance(self) -> Decimal:
        return self.overdraft_limit + min(ZERO, self.available_balance)


def thermostat(available_balance: Decimal, target_balance: Decimal) -> Decimal:
    ratio = available_balance / target_balance
    return min(Decimal("1.5"), max(Decimal("0.4"), Decimal("0.4") + Decimal("0.75") * ratio))


def refill(snapshot: PoolSnapshot, observed_at: datetime) -> PoolSnapshot:
    """Project the refill while retaining fractional accrual on busy pools."""
    if observed_at <= snapshot.last_refilled_at:
        return snapshot
    if not snapshot.refill_per_hour or snapshot.available_balance == snapshot.max_capacity:
        return replace(snapshot, last_refilled_at=observed_at)
    elapsed = observed_at - snapshot.last_refilled_at
    seconds = Decimal(elapsed.days * 86400 + elapsed.seconds) + Decimal(elapsed.microseconds) / 1_000_000
    accrued = (seconds * snapshot.refill_per_hour / 3600).quantize(POOL_UNIT, rounding=ROUND_DOWN)
    balance = min(snapshot.max_capacity, snapshot.available_balance + accrued)
    if balance == snapshot.max_capacity:
        refill_at = observed_at
    else:
        # Advance only by the credited amount. Keep sub-unit accrual through writes.
        credited_microseconds = int(accrued * 3_600_000_000 / snapshot.refill_per_hour)
        refill_at = snapshot.last_refilled_at + timedelta(microseconds=credited_microseconds)
    return replace(snapshot, available_balance=balance, last_refilled_at=refill_at)


def _require_transaction(conn: asyncpg.Connection) -> None:
    if not conn.is_in_transaction():
        raise RuntimeError("Pool and ledger mutations require a transaction")


async def _get_pool(conn: asyncpg.Connection, pool_id: str, *, for_update: bool) -> tuple[PoolSnapshot, datetime]:
    query = "SELECT p.*, clock_timestamp() AS observed_at FROM pm_points.pools p WHERE pool_id=$1"
    if for_update:
        _require_transaction(conn)
        query += " FOR UPDATE"
    row = await conn.fetchrow(query, pool_id)
    if row is None:
        raise KeyError(pool_id)
    snapshot = PoolSnapshot(**{key: row[key] for key in PoolSnapshot.__dataclass_fields__})
    if for_update:
        # A row lock can wait. Compute tokens using the time after it was acquired.
        now = await conn.fetchval("SELECT clock_timestamp()")
    else:
        now = row["observed_at"]
    return snapshot, now


async def read_pool(conn: asyncpg.Connection, pool_id: str, *, for_update: bool = False) -> PoolSnapshot:
    snapshot, now = await _get_pool(conn, pool_id, for_update=for_update)
    return refill(snapshot, now)


def _points(value, unit: Decimal = POOL_UNIT) -> Decimal:
    try:
        decimal = Decimal(str(value))
        if not decimal.is_finite() or abs(decimal) >= Decimal("10000000000"):
            raise ValueError("Points must be finite and smaller than 10 billion in magnitude")
        rounded = decimal.quantize(unit)
    except InvalidOperation as error:
        raise ValueError("Invalid points amount") from error
    if decimal != rounded:
        raise ValueError(f"Points must be a multiple of {unit}")
    return rounded


async def _log_pool_change(conn, snapshot, delta, reason_kind, now, ref_claim_id=None, policy_id=None):
    return await conn.fetchval("""
        INSERT INTO pm_points.pool_ledger
        (pool_id, delta, balance_after, thermostat_coeff, reason_kind, ref_claim_id, policy_id, created_at)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING entry_id
    """, snapshot.pool_id, delta, snapshot.available_balance, snapshot.thermostat_coeff,
        reason_kind, ref_claim_id, policy_id, now)


async def _save_pool(conn, before, refilled, after, reason_kind, now, ref_claim_id=None, policy_id=None):
    # A late refund may arrive after refill has filled the bucket. Audit the
    # gross return and the discarded excess separately, persisting only the cap.
    capped = replace(after, available_balance=min(after.available_balance, after.max_capacity))
    await conn.execute("""
        UPDATE pm_points.pools
        SET available_balance=$2, refill_per_hour=$3, last_refilled_at=$4, updated_at=$5, reserved=$6
        WHERE pool_id=$1
    """, after.pool_id, capped.available_balance, after.refill_per_hour, after.last_refilled_at, now, after.reserved)
    refill_delta = refilled.available_balance - before.available_balance
    if refill_delta:
        await _log_pool_change(conn, refilled, refill_delta, "STREAM_REFILL", now)
    entry_id = await _log_pool_change(
        conn, after, after.available_balance - refilled.available_balance, reason_kind, now,
        ref_claim_id, policy_id,
    )
    if capped.available_balance < after.available_balance:
        await _log_pool_change(conn, capped, capped.available_balance - after.available_balance,
                               "CAPACITY_OVERFLOW", now, ref_claim_id, policy_id)
    return replace(capped, updated_at=now), entry_id


async def refund_pool(conn: asyncpg.Connection, pool_id: str, amount: Decimal, *,
                      ref_claim_id: str, policy_id: str) -> None:
    """Return a disbursement to free funds without reopening a paid window."""
    if amount <= ZERO:
        raise ValueError("Refund must be positive")
    before, now = await _get_pool(conn, pool_id, for_update=True)
    refilled = refill(before, now)
    after = replace(refilled, available_balance=refilled.available_balance + amount)
    await _save_pool(conn, before, refilled, after, "REVERSAL", now, ref_claim_id, policy_id)


async def reserve_compute(conn: asyncpg.Connection, amount: Decimal) -> None:
    """Hold rounded window shares without recording a disbursement."""
    points = _points(amount, CREDIT_UNIT)
    if points < ZERO:
        raise ValueError("Reservation must be nonnegative")
    before, now = await _get_pool(conn, "compute_pool", for_update=True)
    refilled = refill(before, now)
    if points > refilled.spendable_balance:
        raise InsufficientFunds("compute_pool")
    after = replace(refilled, reserved=refilled.reserved + points)
    await _save_pool(conn, before, refilled, after, "WINDOW_RESERVE", now)


async def debit_pool(
    conn: asyncpg.Connection,
    pool_id: str,
    amount,
    *,
    ref_claim_id: str | None = None,
    policy_id: str | None = None,
    settle_locked: bool = False,
    reserved_window: datetime | None = None,
) -> PoolSnapshot:
    """Debit an isolated pool. The solve reserve is reserved for valid locked quotes."""
    points = _points(amount)
    if points < ZERO:
        raise ValueError("Debit must be nonnegative")
    before, now = await _get_pool(conn, pool_id, for_update=True)
    refilled = refill(before, now)
    balance = refilled.available_balance - points
    reserved = refilled.reserved
    if reserved_window is not None:
        if pool_id != "compute_pool":
            raise ValueError("Only compute claims can consume window reservations")
        _points(points, CREDIT_UNIT)
        if points > reserved or not await conn.fetchval("""
            UPDATE pm_points.compute_windows SET reserved=reserved-$2
            WHERE window_start=$1 AND reserved >= $2 RETURNING true
        """, reserved_window, points):
            raise InsufficientFunds(pool_id)
        reserved -= points
    floor = -refilled.overdraft_limit if settle_locked and pool_id == "solve_pool" else reserved
    if points and balance < floor:
        raise InsufficientFunds(pool_id)
    saved, _ = await _save_pool(
        conn, before, refilled, replace(refilled, available_balance=balance, reserved=reserved),
        "CLAIM_DISBURSE", now, ref_claim_id, policy_id,
    )
    return saved


async def adjust_pool(
    conn: asyncpg.Connection,
    pool_id: str,
    *,
    delta=ZERO,
    refill_per_hour=None,
) -> PoolSnapshot:
    """Manually adjust water level or drip rate and audit the effective change."""
    saved, _ = await _adjust_pool(conn, pool_id, delta, refill_per_hour, None)
    return saved


async def _adjust_pool(conn, pool_id, delta, refill_per_hour, idempotency_key):
    points = _points(delta)
    rate = _points(refill_per_hour) if refill_per_hour is not None else None
    if rate is not None and rate < ZERO:
        raise ValueError("Refill rate must be nonnegative")
    before, now = await _get_pool(conn, pool_id, for_update=True)
    refilled = refill(before, now)
    balance = min(refilled.max_capacity, refilled.available_balance + points)
    if points < ZERO and balance < refilled.reserved:
        raise InsufficientFunds(pool_id)
    after = replace(
        refilled,
        available_balance=balance,
        refill_per_hour=rate if rate is not None else refilled.refill_per_hour,
        last_refilled_at=max(now, refilled.last_refilled_at) if rate is not None else refilled.last_refilled_at,
    )
    saved, entry_id = await _save_pool(conn, before, refilled, after, "ADMIN_ADJUST", now)
    if idempotency_key is not None:
        await conn.execute("""
            INSERT INTO pm_points.admin_adjustments
                (idempotency_key, entry_id, requested_delta, requested_refill_per_hour, refill_per_hour_after)
            VALUES ($1,$2,$3,$4,$5)
        """, idempotency_key, entry_id, points, rate, saved.refill_per_hour)
    return saved, {
        "idempotency_key": idempotency_key, "entry_id": entry_id, "pool_id": pool_id,
        "requested_delta": points, "requested_refill_per_hour": rate,
        "delta": balance - refilled.available_balance, "balance_after": saved.available_balance,
        "refill_per_hour_after": saved.refill_per_hour, "created_at": saved.updated_at,
    }


class AdjustmentConflict(Exception):
    """The key already identifies a different pool change."""


async def admin_adjustment(conn, pool_id, *, delta, refill_per_hour, idempotency_key):
    """Return a stable receipt. The caller holds the singleton policy lock across the batch."""
    _require_transaction(conn)
    if idempotency_key is not None:
        previous = await conn.fetchrow("""
            SELECT a.idempotency_key, a.entry_id, l.pool_id, a.requested_delta,
                   a.requested_refill_per_hour, l.delta, l.balance_after, a.refill_per_hour_after, l.created_at
            FROM pm_points.admin_adjustments a JOIN pm_points.pool_ledger l USING (entry_id)
            WHERE a.idempotency_key=$1
        """, idempotency_key)
        if previous:
            if (previous["pool_id"], previous["requested_delta"], previous["requested_refill_per_hour"]) != (
                pool_id, delta, refill_per_hour
            ):
                raise AdjustmentConflict("Idempotency key already used for a different adjustment")
            return dict(previous)

    _, receipt = await _adjust_pool(conn, pool_id, delta, refill_per_hour, idempotency_key)
    return receipt


async def record_credit(
    conn: asyncpg.Connection,
    *,
    ledger_id: str,
    idempotency_key: str,
    user_id: str,
    member_login: str,
    pool_id: str,
    claim_type: str,
    target_key: str,
    awarded_score,
    legacy_equiv_score,
    policy_id: str,
    matched_quote_id: str | None = None,
    internal_debug_meta: dict | None = None,
) -> asyncpg.Record:
    """Record credit and return the updated member snapshot in the caller's transaction."""
    _require_transaction(conn)
    score = _points(awarded_score, CREDIT_UNIT)
    baseline = _points(legacy_equiv_score, CREDIT_UNIT)
    await conn.execute("""
        INSERT INTO pm_points.credit_ledger
        (ledger_id, idempotency_key, user_id, member_login, pool_id, claim_type, target_key,
         awarded_score, legacy_equiv_score, policy_id, matched_quote_id, internal_debug_meta)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::jsonb)
    """, ledger_id, idempotency_key, user_id, member_login, pool_id, claim_type, target_key,
        score, baseline, policy_id, matched_quote_id, json.dumps(internal_debug_meta or {}, allow_nan=False))
    solve = ZERO if pool_id == "compute_pool" else score
    compute = score if pool_id == "compute_pool" else ZERO
    verified_leaf = 1 if claim_type == "PROOF_SOLVED" else 0
    accepted_decomp = 1 if claim_type == "DECOMP_ACCEPTED" else 0
    return await conn.fetchrow("""
        INSERT INTO pm_points.member_balances AS balance
        (user_id, member_login, total_score, solve_score, compute_score, legacy_shadow_score,
         verified_leaves, accepted_decompositions)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
        ON CONFLICT (user_id) DO UPDATE SET
            member_login=EXCLUDED.member_login,
            total_score=balance.total_score+EXCLUDED.total_score,
            solve_score=balance.solve_score+EXCLUDED.solve_score,
            compute_score=balance.compute_score+EXCLUDED.compute_score,
            legacy_shadow_score=balance.legacy_shadow_score+EXCLUDED.legacy_shadow_score,
            verified_leaves=balance.verified_leaves+EXCLUDED.verified_leaves,
            accepted_decompositions=balance.accepted_decompositions+EXCLUDED.accepted_decompositions,
            updated_at=clock_timestamp()
        RETURNING *
    """, user_id, member_login, score, solve, compute, baseline, verified_leaf, accepted_decomp)
