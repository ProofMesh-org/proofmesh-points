"""Management projections and transactional policy updates."""

import json
from dataclasses import asdict
from decimal import Decimal
from typing import Literal
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from .db import acquire_conn
from .experiments import DEFAULT_SERIES_LIMIT, MAX_SERIES_LIMIT, experiment_summary, validate_experiments
from .pools import AdjustmentConflict, admin_adjustment, read_pool
from .quotes import active_quote_exposure
from .strategies import POLICIES

router = APIRouter(prefix="/admin/v1")
PoolId = Literal["solve_pool", "compute_pool", "experiment_pool"]
PolicyMode = Literal["legacy_v1", "boost_dynamic_v1", "hybrid_blend"]
POOL_IDS = ("experiment_pool", "solve_pool", "compute_pool")
DASHBOARD_RESPONSE_LIMIT = 4 * 1024 * 1024


class PoolAdjustment(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pool_id: PoolId
    idempotency_key: str | None = Field(default=None, max_length=256, pattern=r"^[^\x00\s][^\x00]*$")
    delta: Decimal = Field(default=Decimal(0), max_digits=18, decimal_places=4)
    refill_per_hour: Decimal | None = Field(default=None, ge=0, max_digits=18, decimal_places=4)


class PolicyPatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_policy_epoch: str | None = None
    active_mode: PolicyMode | None = None
    shadow_policies: list[PolicyMode] | None = None
    cohorts: list[dict] | None = None
    task_slices: list[dict] | None = None
    pool_adjustments: list[PoolAdjustment] = Field(default_factory=list, max_length=3)


async def ledger(conn, pool_id: str | None, limit: int, hours: int | None) -> list[dict]:
    rows = await conn.fetch(
        """SELECT p.*, c.member_login, c.target_key FROM pm_points.pool_ledger p
           LEFT JOIN pm_points.credit_ledger c ON p.ref_claim_id=c.ledger_id
           WHERE ($1::text IS NULL OR p.pool_id=$1)
             AND ($3::integer IS NULL OR p.created_at >= clock_timestamp() - make_interval(hours => $3))
           ORDER BY p.created_at DESC,p.entry_id DESC LIMIT $2""",
        pool_id, limit, hours,
    )
    return [dict(row) for row in rows]


@router.get("/pools")
async def get_pools(request: Request):
    async with acquire_conn(request.app.state.pool, timeout=5) as conn:
        exposure = await active_quote_exposure(conn)
        pools = []
        for pool_id in ("solve_pool", "compute_pool", "experiment_pool"):
            pool = await read_pool(conn, pool_id)
            pools.append({
                **asdict(pool), "thermostat_coeff": pool.thermostat_coeff,
                "reserve_balance": pool.reserve_balance,
                "active_quote_exposure": exposure if pool_id == "solve_pool" else Decimal(0),
            })
        return {"pools": pools, "active_quote_exposure": exposure,
                "recent_ledger": await ledger(conn, None, 30, None)}


@router.get("/pools/{pool_id}/ledger")
async def pool_ledger(request: Request, pool_id: PoolId, limit: int = Query(100, ge=1, le=250),
                      hours: int | None = Query(None, ge=1, le=720)):
    async with acquire_conn(request.app.state.pool, timeout=5) as conn:
        entries = await ledger(conn, pool_id, limit, hours)
        history = []
        if hours:
            bucket_minutes = 15 if hours <= 24 else 120 if hours <= 168 else 360
            rows = await conn.fetch(
                """WITH timeline AS (
                       SELECT *, date_bin(make_interval(mins => $2), created_at, TIMESTAMPTZ '2000-01-01') AS bucket
                       FROM pm_points.pool_ledger
                       WHERE pool_id=$1 AND created_at >= clock_timestamp() - make_interval(hours => $3)
                   )
                   SELECT DISTINCT ON (bucket) created_at, balance_after
                   FROM timeline ORDER BY bucket, created_at DESC, entry_id DESC""",
                pool_id, bucket_minutes, hours,
            )
            history = [dict(row) for row in rows]
        return {"pool_id": pool_id, "entries": entries, "history": history}


async def policy_settings(conn, *, for_update=False):
    query = """SELECT active_mode, policy_epoch, shadow_policies::text, cohorts::text, task_slices::text
               FROM pm_points.policy_settings WHERE singleton"""
    row = await conn.fetchrow(query + (" FOR UPDATE" if for_update else ""))
    return {
        "active_mode": row["active_mode"], "policy_epoch": row["policy_epoch"],
        **{key: json.loads(row[key]) for key in ("shadow_policies", "cohorts", "task_slices")},
    }


def _bounded_response(payload):
    # Policy JSON can contain arbitrary strings. Serialize inside the write
    # transaction so even an oversized configuration cannot commit and then fail.
    response = JSONResponse(payload)
    if len(response.body) >= DASHBOARD_RESPONSE_LIMIT:
        raise HTTPException(status_code=413, detail="Policy response exceeds Dashboard limit")
    return response


@router.get("/experiments")
async def get_experiments(request: Request, limit: int = Query(DEFAULT_SERIES_LIMIT, ge=1, le=MAX_SERIES_LIMIT)):
    async with acquire_conn(request.app.state.pool, timeout=5) as conn:
        return _bounded_response({**await policy_settings(conn), **await experiment_summary(conn, limit=limit)})


@router.post("/policy")
async def update_policy(request: Request, patch: PolicyPatch):
    adjustments = {change.pool_id: change for change in patch.pool_adjustments}
    if len(adjustments) != len(patch.pool_adjustments):
        raise HTTPException(status_code=422, detail="Duplicate pool adjustment")
    try:
        async with acquire_conn(request.app.state.pool, timeout=5) as conn, conn.transaction():
            row = await policy_settings(conn, for_update=True)
            epoch = row["policy_epoch"]
            if patch.expected_policy_epoch is not None and patch.expected_policy_epoch != epoch:
                raise HTTPException(status_code=409, detail={"policy_epoch": epoch, "error": "stale_policy_epoch"})
            active_mode = patch.active_mode or row["active_mode"]
            fields = {}
            changed = active_mode != row["active_mode"]
            for key in ("shadow_policies", "cohorts", "task_slices"):
                current = row[key]
                proposed = getattr(patch, key)
                fields[key] = current if proposed is None else proposed
                changed |= fields[key] != current
            validate_experiments(**fields)
            if changed:
                epoch = f"epoch_{uuid4().hex}"
                await conn.execute(
                    """UPDATE pm_points.policy_settings
                       SET active_mode=$1,policy_epoch=$2,shadow_policies=$3::jsonb,
                           cohorts=$4::jsonb,task_slices=$5::jsonb,updated_at=clock_timestamp()
                       WHERE singleton""",
                    active_mode, epoch, json.dumps(fields["shadow_policies"]),
                    json.dumps(fields["cohorts"]), json.dumps(fields["task_slices"]),
                )
            receipts = []
            for pool_id in POOL_IDS:
                if change := adjustments.get(pool_id):
                    receipts.append(await admin_adjustment(conn, **change.model_dump()))
            return _bounded_response({
                "active_mode": active_mode, "policy_epoch": epoch, **fields,
                "pool_adjustments": jsonable_encoder(receipts), "available_policies": sorted(POLICIES),
                "series": [], "metrics": {},
            })
    except AdjustmentConflict as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error
