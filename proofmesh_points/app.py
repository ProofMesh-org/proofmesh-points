"""Private, loopback-only points API. Run with uvicorn proofmesh_points.app:app."""

import asyncio
from contextlib import asynccontextmanager, suppress
import hmac
import os

import asyncpg
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from . import __version__, admin, claims, db, leaderboard, quotes
from .config import PointsSettings
from .events import emit, flush
from .experiments import load_config
from .pools import read_pool


async def pool_heartbeats(pool: asyncpg.Pool) -> None:
    while True:
        try:
            async with pool.acquire(timeout=5) as conn:
                exposure = await quotes.active_quote_exposure(conn)
                for name in ("solve_pool", "compute_pool", "experiment_pool"):
                    state = await read_pool(conn, name)
                    emit("points.pool.heartbeat", pool_id=name,
                         balance=state.available_balance,
                         rho=state.available_balance / state.target_balance,
                         thermostat_coeff=state.thermostat_coeff,
                         exposure_3h=exposure if name == "solve_pool" else 0)
        except (asyncpg.PostgresError, OSError, TimeoutError):
            emit("points.pool.unavailable")
        await asyncio.sleep(60)


async def authorize(request: Request) -> None:
    secret = request.app.state.service_token
    header = request.headers.get("authorization", "")
    scheme, _, bearer = header.partition(" ")
    token = bearer if scheme.lower() == "bearer" else request.headers.get("x-points-token", "")
    if not secret or not hmac.compare_digest(token.encode(), secret.encode()):
        raise HTTPException(401, "invalid_service_token", headers={"WWW-Authenticate": "Bearer"})


def create_app(
    *, database_url: str | None = None, service_token: str | None = None,
    max_retryable_future_skew_secs: float | None = None,
) -> FastAPI:
    settings = PointsSettings.from_env(max_retryable_future_skew_secs)

    @asynccontextmanager
    async def lifespan(api: FastAPI):
        url = database_url or os.getenv("POINTS_DATABASE_URL") or os.getenv("DATABASE_URL")
        secret = service_token if service_token is not None else os.getenv("POINTS_SERVICE_TOKEN", "")
        if not url or not secret.strip():
            raise RuntimeError("POINTS_DATABASE_URL and POINTS_SERVICE_TOKEN are required")
        api.state.service_token = secret.strip()
        api.state.quote_cache = quotes.QuoteCache()
        pool = api.state.pool = await db.connect(url)
        try:
            await db.migrate(pool)
            heartbeat = asyncio.create_task(pool_heartbeats(pool))
            try:
                yield
            finally:
                heartbeat.cancel()
                with suppress(asyncio.CancelledError):
                    await heartbeat
        finally:
            await pool.close()
            await asyncio.to_thread(flush)

    api = FastAPI(title="ProofMesh Points", version=__version__, lifespan=lifespan,
                  openapi_url=None, docs_url=None, redoc_url=None, redirect_slashes=False)
    api.state.settings = settings

    @api.exception_handler(RequestValidationError)
    async def invalid_request(request: Request, exc: RequestValidationError):
        return JSONResponse({"detail": "invalid_request"}, status_code=422)

    @api.exception_handler(TimeoutError)
    async def pool_timeout(request: Request, exc: TimeoutError):
        return JSONResponse({"detail": "database_pool_timeout"}, status_code=503)

    @api.get("/v1/health")
    async def health(request: Request):
        async with request.app.state.pool.acquire(timeout=2) as conn:
            config = await load_config(conn)
        return {"ok": True, "service": "proofmesh-points", "version": __version__,
                "active_mode": config.active_mode, "policy_epoch": config.epoch}

    api.include_router(quotes.router)
    api.include_router(leaderboard.router)
    api.include_router(leaderboard.internal_router, dependencies=[Depends(authorize)])
    api.include_router(admin.router, dependencies=[Depends(authorize)])
    api.include_router(claims.router, dependencies=[Depends(authorize)])
    return api


app = create_app()
