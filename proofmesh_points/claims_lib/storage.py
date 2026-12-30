"""Advisory locks and member balance reads."""

from datetime import datetime
from decimal import Decimal

from .models import ZERO


async def lock_name(conn, namespace: str, value: str) -> None:
    await conn.execute("SELECT pg_advisory_xact_lock(hashtextextended($1, $2))", value, {
        "request": 4031, "target": 4032, "window": 4033,
    }[namespace])


async def balance(conn, user_id: str) -> Decimal:
    return await conn.fetchval(
        "SELECT total_score FROM pm_points.member_balances WHERE user_id=$1", user_id
    ) or ZERO


async def database_now(conn) -> datetime:
    return await conn.fetchval("SELECT clock_timestamp()")
