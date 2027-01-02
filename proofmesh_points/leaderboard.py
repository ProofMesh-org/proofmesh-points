"""Public leaderboard projection and internal quota snapshots."""

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import StringConstraints

from .db import acquire_conn
from .quotes import PUBLIC_HIGHLIGHTS

router = APIRouter()
internal_router = APIRouter()
Login = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=512,
                                         pattern=r"^[^\x00]+$")]
FORMULA_LABEL = "Dynamic Pool & Incentive Engine (3h Price-Locked, Multi-Pool Managed)"


def format_markdown(members: list[dict]) -> str:
    lines = ["### ProofMesh leaderboard", ""]
    for row in members:
        name = " ".join(row["member"].split())
        lines.append(
            f"    {name} | {row['total_score']:.2f} pts ({row['share_pct']:.1f}%) | "
            f"{row['verified_leaves']} leaves, {row['accepted_decompositions']} decompositions, "
            f"{row['assisted_handoffs']} handoffs, {row['useful_replan_triggers']} replan triggers | "
            f"{row['research_events']} exploration events ({row['research_self_reported_tokens']} exploration tokens) | "
            f"{row['active_minutes']:.2f} active min [SERVER-MEASURED] | {row['self_reported_tokens']} tokens [SELF-REPORTED]"
        )
    if not members:
        lines.append("No contributions yet.")
    return "\n".join(lines)


@router.get("/v1/leaderboard")
async def leaderboard(request: Request):
    async with acquire_conn(request.app.state.pool, timeout=2) as conn:
        rows = await conn.fetch(
            """SELECT user_id, member_login, total_score, solve_score, compute_score,
                      verified_leaves, accepted_decompositions
               FROM pm_points.member_balances
               ORDER BY total_score DESC, member_login, user_id"""
        )
    total = sum(row["total_score"] for row in rows)
    members = [
        {
            "member": row["member_login"], "total_score": float(row["total_score"]),
            "impact_score": float(row["solve_score"]), "effort_score": float(row["compute_score"]),
            "solve_score": float(row["solve_score"]), "compute_score": float(row["compute_score"]),
            "verified_leaves": row["verified_leaves"], "accepted_decompositions": row["accepted_decompositions"],
            "share_pct": round(float(row["total_score"] / total * 100), 1) if total else 0.0,
            "online": False, "models": [], "harnesses": [], "verified_lines": 0, "verify_calls": 0,
            "compile_seconds": 0.0, "self_reported_input_tokens": 0, "self_reported_output_tokens": 0,
            "assisted_handoffs": 0, "useful_replan_triggers": 0, "sessions": 0, "active_minutes": 0.0, "active_seconds": 0.0,
            "research_events": 0, "research_self_reported_tokens": 0, "self_reported_tokens": 0,
        }
        for row in rows
    ]
    return {
        "tasks_total": 0, "tasks_merged": 0, "members": members, "models": [], "harnesses": [],
        "scoring_formula": FORMULA_LABEL, "leaderboard_markdown": format_markdown(members),
        "scoring_source": "proofmesh-points", "reward_highlights": PUBLIC_HIGHLIGHTS,
    }


def extra_leases(score) -> int:
    return min(4, max(0, int(score // 100)))


@router.get("/v1/members/{user_id}/quota-snapshot")
async def quota_snapshot(request: Request, user_id: str):
    async with acquire_conn(request.app.state.pool, timeout=2) as conn:
        row = await conn.fetchrow(
            """SELECT user_id,total_score,solve_score,compute_score,updated_at
               FROM pm_points.member_balances WHERE user_id=$1""",
            user_id,
        )
        if row:
            return {**dict(row), "extra_leases": extra_leases(row["total_score"])}
        return {"user_id": user_id, "total_score": 0.0, "solve_score": 0.0, "compute_score": 0.0,
                "extra_leases": 0, "updated_at": await conn.fetchval("SELECT clock_timestamp()")}


# Look up candidate IDs by either login index before counting strikes. A
# balance's current login wins; without a balance the latest confirmed notice
# wins. Count all confirmed notices for that ID, including older logins.
_BATCH_QUOTA = """
    WITH candidates AS (
        SELECT user_id FROM pm_points.member_balances WHERE member_login=ANY($1::text[])
        UNION
        SELECT user_id FROM pm_points.split_invalidations
        WHERE member_login=ANY($1::text[]) AND reason='TAUTOLOGICAL_SPLIT'
    ), identities AS (
        SELECT coalesce(b.member_login,p.member_login) AS member_login,
               coalesce(b.total_score,0) AS total_score, coalesce(p.strikes,0) AS strikes
        FROM candidates c
        LEFT JOIN pm_points.member_balances b USING(user_id)
        LEFT JOIN LATERAL (
            SELECT member_login, count(*) OVER () AS strikes
            FROM pm_points.split_invalidations
            WHERE user_id=c.user_id AND reason='TAUTOLOGICAL_SPLIT'
            ORDER BY created_at DESC, idempotency_key LIMIT 1
        ) p ON true
    )
    SELECT statement_timestamp() AS snapshot_ts, policy_epoch, batch.*
    FROM pm_points.policy_settings LEFT JOIN (
        SELECT member_login, sum(total_score) AS score, sum(strikes) AS penalty
        FROM identities WHERE member_login=ANY($1::text[])
        GROUP BY member_login
    ) batch ON true
    WHERE singleton ORDER BY member_login
"""


@internal_router.get("/v1/quota-snapshot")
async def host_quota_snapshot(
    request: Request,
    member_login: Annotated[list[Login] | None, Query(max_length=200)] = None,
    after: Login | None = None,
    limit: int = Query(100, ge=1, le=200),
):
    """Include penalties only in the authenticated Host snapshot."""
    if member_login and after:
        raise HTTPException(422, "Choose either a login batch or a page cursor")
    async with acquire_conn(request.app.state.pool, timeout=2) as conn:
        if member_login:
            rows = await conn.fetch(_BATCH_QUOTA, member_login)
        else:
            rows = await conn.fetch("""
                WITH penalties AS (
                    SELECT DISTINCT ON (user_id) user_id, member_login,
                           count(*) OVER (PARTITION BY user_id) AS strikes
                    FROM pm_points.split_invalidations
                    WHERE reason='TAUTOLOGICAL_SPLIT'
                    ORDER BY user_id, created_at DESC, idempotency_key
                ), identities AS (
                    SELECT coalesce(b.member_login,p.member_login) AS member_login,
                           coalesce(b.total_score,0) AS total_score, coalesce(p.strikes,0) AS strikes
                    FROM pm_points.member_balances b FULL JOIN penalties p USING(user_id)
                )
                SELECT statement_timestamp() AS snapshot_ts, policy_epoch, page.*
                FROM pm_points.policy_settings LEFT JOIN (
                    SELECT member_login, sum(total_score) AS score, sum(strikes) AS penalty
                    FROM identities
                    WHERE member_login > $1
                    GROUP BY member_login ORDER BY member_login LIMIT $2
                ) page ON true
                WHERE singleton ORDER BY member_login
            """, after or "", limit + 1)
    hints = {
        row["member_login"]: (extra_leases(row["score"]), int(row["penalty"]))
        for row in rows if row["member_login"]
    }
    names = list(dict.fromkeys(member_login)) if member_login else list(hints)[:limit]
    return {
        "snapshot_ts": rows[0]["snapshot_ts"], "policy_epoch": rows[0]["policy_epoch"],
        "members": [{"member_login": name, "extra_leases": hints.get(name, (0, 0))[0],
                     "low_quality_split_penalty": hints.get(name, (0, 0))[1]} for name in names],
        "next_after": names[-1] if not member_login and len(hints) > limit else None,
    }
