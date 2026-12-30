"""Public leaderboard projection and internal quota snapshots."""

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import StringConstraints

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
    async with request.app.state.pool.acquire() as conn:
        rows = await conn.fetch(
            """WITH outcomes AS (
                   SELECT user_id,
                          count(*) FILTER (WHERE claim_type='PROOF_SOLVED') AS verified_leaves,
                          count(*) FILTER (WHERE claim_type='DECOMP_ACCEPTED') AS accepted_decompositions
                   FROM pm_points.credit_ledger c
                   WHERE NOT EXISTS (
                       SELECT 1 FROM pm_points.credit_ledger r WHERE r.reverses_ledger_id=c.ledger_id
                   )
                   GROUP BY user_id
               )
               SELECT b.*, coalesce(o.verified_leaves,0) AS verified_leaves,
                      coalesce(o.accepted_decompositions,0) AS accepted_decompositions
               FROM pm_points.member_balances b LEFT JOIN outcomes o USING(user_id)
               ORDER BY b.total_score DESC,b.member_login,b.user_id"""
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
    async with request.app.state.pool.acquire() as conn:
        row = await conn.fetchrow(
            """SELECT user_id,total_score,solve_score,compute_score,updated_at
               FROM pm_points.member_balances WHERE user_id=$1""",
            user_id,
        )
        if row:
            return {**dict(row), "extra_leases": extra_leases(row["total_score"])}
        return {"user_id": user_id, "total_score": 0.0, "solve_score": 0.0, "compute_score": 0.0,
                "extra_leases": 0, "updated_at": await conn.fetchval("SELECT clock_timestamp()")}


@internal_router.get("/v1/quota-snapshot")
async def host_quota_snapshot(
    request: Request,
    member_login: Annotated[list[Login] | None, Query(max_length=200)] = None,
    after: Login | None = None,
    limit: int = Query(100, ge=1, le=200),
):
    """One statement snapshot per page. Host only needs the lease increment."""
    if member_login and after:
        raise HTTPException(422, "Choose either a login batch or a page cursor")
    async with request.app.state.pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT statement_timestamp() AS snapshot_ts, policy_epoch, page.*
            FROM pm_points.policy_settings LEFT JOIN (
                SELECT member_login, sum(total_score) AS score
                FROM pm_points.member_balances
                WHERE member_login > $1 AND ($2::text[] IS NULL OR member_login=ANY($2))
                GROUP BY member_login ORDER BY member_login LIMIT $3
            ) page ON true
            WHERE singleton ORDER BY member_login
        """, after or "", member_login, None if member_login else limit + 1)
    hints = {row["member_login"]: extra_leases(row["score"]) for row in rows if row["member_login"]}
    names = list(dict.fromkeys(member_login)) if member_login else list(hints)[:limit]
    return {
        "snapshot_ts": rows[0]["snapshot_ts"], "policy_epoch": rows[0]["policy_epoch"],
        "members": [{"member_login": name, "extra_leases": hints.get(name, 0)} for name in names],
        "next_after": names[-1] if not member_login and len(hints) > limit else None,
    }
