"""PostgreSQL connection and serialized schema installation."""

from pathlib import Path
import sysconfig

import asyncpg


async def connect(database_url: str, **kwargs) -> asyncpg.Pool:
    """Create a PostgreSQL pool. All queries qualify their schema explicitly."""
    kwargs.setdefault("min_size", 1)
    kwargs.setdefault("max_size", 10)
    kwargs.setdefault("command_timeout", 5)
    return await asyncpg.create_pool(dsn=database_url, **kwargs)


def acquire_conn(pool, *, timeout: float):
    """Acquire a pooled connection with a bounded timeout, tolerating 0-arg test doubles."""
    try:
        return pool.acquire(timeout=timeout)
    except TypeError:
        return pool.acquire()


def _schema_path() -> Path:
    source = Path(__file__).resolve().parent.parent / "sql"
    installed = Path(sysconfig.get_path("data")) / "share" / "proofmesh-points" / "sql"
    return source if (source / "001_pm_points.sql").is_file() else installed


async def migrate(pool: asyncpg.Pool) -> None:
    """Install the schema once, including across concurrent process startup."""
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(796216118, 1)")
        await conn.execute("CREATE SCHEMA IF NOT EXISTS pm_points")
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS pm_points.schema_migrations (
                version INTEGER PRIMARY KEY,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        """)
        applied = {r["version"] for r in await conn.fetch(
            "SELECT version FROM pm_points.schema_migrations"
        )}
        scripts = sorted(_schema_path().glob("[0-9][0-9][0-9]_*.sql"))
        if not scripts:
            raise RuntimeError("Missing points schema files")
        for number, path in enumerate(scripts, start=1):
            if int(path.name[:3]) != number:
                raise RuntimeError("Points migration numbers must be consecutive")
            if number not in applied:
                await conn.execute(path.read_text(encoding="utf-8"))
                await conn.execute(
                    "INSERT INTO pm_points.schema_migrations(version) VALUES ($1)", number
                )


async def subtree_enabled(conn) -> bool:
    """No hot switch. All workers read the same flag after a coordinated restart."""
    return await conn.fetchval(
        "SELECT subtree_enabled FROM pm_points.policy_settings WHERE singleton"
    ) is True
