#!/usr/bin/env python3
"""Replay synthetic Host and verifier receipts in a disposable PostgreSQL database."""

import asyncio
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import asyncpg
import httpx

from proofmesh_points.app import create_app
from proofmesh_points.quotes import QuoteCache


@asynccontextmanager
async def scratch_database(dsn):
    """Use the test DSN only for database creation. Never reset an existing schema."""
    url = urlsplit(dsn)
    if url.scheme not in ("postgres", "postgresql") or {"database", "dbname"} & parse_qs(url.query, keep_blank_values=True).keys():
        raise ValueError("Use a PostgreSQL URL with the database name in the path")
    name = f"points_replay_{uuid4().hex}"
    admin = await asyncpg.connect(dsn)
    try:
        await admin.execute(f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8'")
        try:
            yield url._replace(path="/" + name).geturl()
        finally:
            await admin.execute(f"DROP DATABASE {name}")
    finally:
        await admin.close()


@asynccontextmanager
async def service(dsn):
    token = uuid4().hex
    app = create_app(database_url=dsn, service_token=token)
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://points",
        headers={"X-Points-Token": token},
    ) as client:
        yield app, client


def check(condition, description):
    if not condition:
        raise AssertionError(description)


async def post(client, path, body):
    return (await client.post(path, json=body)).raise_for_status().json()


def proof(node, **evidence):
    return {
        "claim_type": "PROOF_SOLVED", "idempotency_key": f"host:{node}",
        "member_login": "alice", "user_id": "github:1", "target_key": f"node:task:{node}",
        "evidence": {"task_id": "task", "node_id": node, "verifier_verdict": "VERIFIED", **evidence},
    }


async def quote(client, node, **signals):
    result = await post(client, "/v1/quotes", {
        "user_id": "github:1", "member_login": "alice",
        "targets": [{"target_key": f"node:task:{node}", **signals}],
    })
    return result["quotes"][0]


async def verify_lock(dsn):
    async with service(dsn) as (app, client):
        app.state.quote_cache = QuoteCache(max_entries=1)
        browsed = await quote(client, "root", difficulty="hard", stalled_hours=48)
        duration = datetime.fromisoformat(browsed["expires_at"]) - datetime.fromisoformat(browsed["locked_at"])
        check(duration == timedelta(hours=3), "Incorrect quote duration")
        await quote(client, "evict")
        check(app.state.quote_cache.get("github:1", "node:task:root") is None, "L1 eviction failed")
        expected_browse = {**browsed, "cache_hit": True}
        check(await quote(client, "root") == expected_browse, "Browse quote changed on L1 eviction")
        locked = await quote(client, "root", difficulty="hard", stalled_hours=48, lease_confirmed=True)
        check(locked["quote_id"] == browsed["quote_id"]
              and locked["quoted_score"] == browsed["quoted_score"], "Promotion changed stable quote")
        await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"})
        expected = {**locked, "cache_hit": True}
        check(await quote(client, "root") == expected, "Lock changed after policy switch")
    async with service(dsn) as (_, client):
        check(await quote(client, "root") == expected, "Lock changed on restart")
        award = await post(client, "/v1/claims", proof("root"))
        check(award["matched_quote_id"] == locked["quote_id"]
              and award["awarded_score"] == locked["quoted_score"], "Settlement changed the lock")
        return award


async def verify_reversal(client, award):
    body = {"claim_type": "REVERSAL", "idempotency_key": "undo",
            "original_ledger_id": award["ledger_event_id"]}
    result = await post(client, "/v1/claims", body)
    check(result["awarded_score"] == -award["awarded_score"] and result["user_total_score_after"] == 0,
          "Reversal did not cancel the credit")
    check(await post(client, "/v1/claims", body) == result, "Reversal replay changed")
    duplicate = await client.post("/v1/claims", json={**body, "idempotency_key": "undo-again"})
    check(duplicate.status_code == 409, "Second reversal allowed")
    ledger = (await client.get("/admin/v1/pools/solve_pool/ledger")).raise_for_status().json()
    refunds = [r["delta"] for r in ledger["entries"] if r["reason_kind"] == "REVERSAL"
               and r["ref_claim_id"] == result["ledger_event_id"]]
    check(refunds == [award["awarded_score"]], "Refund missing or duplicated")


async def verify_discounts(client):
    await post(client, "/admin/v1/policy", {"active_mode": "boost_dynamic_v1"})
    own = await quote(client, "own", parent_author="Alice:worker")
    other = await quote(client, "other", parent_author="bob:worker")
    check(0 < own["quoted_score"] < other["quoted_score"], "Missing self-solve discount")
    repeated = proof("split", verifier_verdict="ACCEPTED", sibling_statements=["x = 1", "x = 2"])
    repeated["claim_type"] = "DECOMP_ACCEPTED"
    denied = await post(client, "/v1/claims", repeated)
    check(not denied["granted"] and denied["decision_code"] == "REJECTED_INELIGIBLE_DECOMPOSITION",
          "Repeated template rewarded")


async def verify_cap(client):
    pools = (await client.get("/admin/v1/pools")).raise_for_status().json()["pools"]
    experiment = next(p for p in pools if p["pool_id"] == "experiment_pool")
    check(10 * experiment["max_capacity"] == sum(p["max_capacity"] for p in pools)
          and experiment["overdraft_limit"] == 0, "Experiment cap is not 10%")
    await post(client, "/admin/v1/policy", {
        "active_mode": "legacy_v1", "cohorts": [{"members": ["alice"], "policy": "boost_dynamic_v1"}],
        "pool_adjustments": [{"pool_id": "experiment_pool", "refill_per_hour": 0}],
    })
    boosted = await post(client, "/v1/claims", proof("boost", stalled_hours=72))
    check(boosted["awarded_score"] > 6, "Cohort premium missing")
    pools = (await client.get("/admin/v1/pools")).raise_for_status().json()["pools"]
    remaining = next(p["available_balance"] for p in pools if p["pool_id"] == "experiment_pool")
    check(0 < remaining < experiment["max_capacity"], "Premium was not charged to the experiment pool")
    await post(client, "/admin/v1/policy", {"pool_adjustments": [
        {"pool_id": "experiment_pool", "delta": -remaining},
    ]})
    fallback = await post(client, "/v1/claims", proof("cap", stalled_hours=72))
    check(fallback["decision_code"] == "GRANTED_LEGACY_FALLBACK" and fallback["awarded_score"] == 6,
          "Unfunded experiment did not fall back")
    check((await quote(client, "cap-quote", stalled_hours=72))["quoted_score"] == 6,
          "Unfunded premium was quoted")
    pools = (await client.get("/admin/v1/pools")).raise_for_status().json()["pools"]
    check(next(p for p in pools if p["pool_id"] == "experiment_pool")["available_balance"] == 0,
          "Experiment pool overdrew")


async def verify_uptime(client):
    roster = [
        {"worker_id": name, "user_id": name, "uptime_ratio": 1, "env_fault_count": faults,
         "timeout_reject_count": 0, "verified_jobs_weighted": jobs, "sandbox_ok": True, "lcas_warm": True}
        for name, jobs, faults in [("idle", 0, 0), ("busy", 1, 0), ("faulty", 50, 1)]
    ]
    start = "2025-01-01T00:30:00Z"
    # 12.50 per window, 30% split equally and 70% for the sole healthy worker
    # with jobs. Each payout rounds down independently.
    for name, amount in [("idle", 1.87), ("busy", 10.62), ("faulty", 0)]:
        reply = await post(client, "/v1/claims", {
            "claim_type": "VERIFIER_UPTIME_30M", "idempotency_key": name,
            "member_login": name, "user_id": name, "target_key": f"uptime:{name}:{start}",
            "evidence": {"worker_id": name, "window_start": start, "workers": roster},
        })
        check(reply["awarded_score"] == amount and reply["granted"] == bool(amount), "Wrong uptime share")
        if not amount:
            check(reply["decision_code"] == "REJECTED_ENV_FAULT_IN_WINDOW", "Fault was not rejected")


async def verify_snapshot(client):
    response = await client.get("/v1/quota-snapshot", params={"member_login": ["busy", "idle"]})
    snapshot = response.raise_for_status().json()
    epoch = (await client.get("/v1/health")).raise_for_status().json()["policy_epoch"]
    check(snapshot["policy_epoch"] == epoch and datetime.fromisoformat(snapshot["snapshot_ts"]).tzinfo,
          "Snapshot metadata invalid")
    check(snapshot["members"] == [{"member_login": name, "extra_leases": 0} for name in ("busy", "idle")],
          "Unexpected Host projection")


async def verify(dsn):
    async with scratch_database(dsn) as scratch:
        award = await verify_lock(scratch)
        async with service(scratch) as (_, client):
            await verify_reversal(client, award)
            await verify_discounts(client)
            await verify_cap(client)
            await verify_uptime(client)
            await verify_snapshot(client)


if __name__ == "__main__":
    if not (dsn := os.getenv("POINTS_TEST_DATABASE_URL")):
        raise SystemExit("Set POINTS_TEST_DATABASE_URL to a PostgreSQL test server with CREATEDB")
    asyncio.run(verify(dsn))
    print("PASS  Quote eviction and restart, reversal, anti-gaming, experiment cap, uptime, quota snapshot")
