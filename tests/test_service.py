import asyncio
from io import StringIO
import json
import os
import sys
from threading import Event
from uuid import uuid4

import httpx
import pytest

from proofmesh_points import events
from proofmesh_points.app import create_app
from proofmesh_points.events import emit, flush


def test_telemetry_drops_request_details(capsys):
    emit("points.quote.issued", strategy_id="legacy_v1", quote_count=5, token="secret",
         member_login="member", evidence={"raw": "source"})
    assert flush()
    event = json.loads(capsys.readouterr().out)
    assert set(event) == {"ts", "event", "event_id", "strategy_id", "quote_count"}


async def test_blocked_sink_keeps_loop_responsive_and_drops_newest(monkeypatch):
    entered, release, timed_out = Event(), Event(), Event()

    class SlowSink(StringIO):
        def write(self, data):
            entered.set()
            # A synchronous regression must fail this test without hanging pytest.
            if not release.wait(timeout=3):
                timed_out.set()
                release.set()
            return super().write(data)

    assert flush()
    sink = SlowSink()
    before = events.dropped_events()
    capacity = events._queue.maxsize
    with monkeypatch.context() as patch:
        patch.setattr(sys, "stdout", sink)
        try:
            emit("points.quote.issued", quote_count=0)
            assert await asyncio.to_thread(entered.wait, 1)
            for index in range(1, capacity + 4):
                emit("points.quote.issued", quote_count=index)
            await asyncio.sleep(0)
            assert not timed_out.is_set()
            assert events.dropped_events() == before + 3
            assert not await asyncio.to_thread(flush, 0.01)
        finally:
            release.set()
            assert flush()
    counts = [json.loads(line)["quote_count"] for line in sink.getvalue().splitlines()]
    assert counts == list(range(capacity + 1))


@pytest.mark.asyncio
async def test_required_config():
    app = create_app(database_url="postgresql:///unused", service_token="  ")
    with pytest.raises(RuntimeError, match="POINTS_SERVICE_TOKEN"):
        async with app.router.lifespan_context(app):
            pytest.fail("startup should fail closed")


@pytest.mark.asyncio
async def test_policy_and_lineage_survive_restart():
    dsn = os.getenv("POINTS_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("requires a dedicated PostgreSQL integration database")
    member = uuid4().hex
    task = "task-" + member
    token = uuid4().hex
    auth = {"X-Points-Token": token}
    target = f"node:{task}:root"
    query = {"user_id": member, "targets": [
        {"target_key": target, "difficulty": "hard", "stalled_hours": 12},
        {"target_key": f"node:{task}:b", "difficulty": "normal"},
    ]}
    app = create_app(database_url=dsn, service_token=token)
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://points",
    ) as client:
        for url in ("pools", "experiments", "pools/solve_pool/ledger"):
            assert (await client.get("/admin/v1/" + url)).status_code == 401
        assert (await client.post("/v1/claims", json={})).status_code == 401
        assert (await client.post("/admin/v1/policy", headers={"Authorization": "Bearer nope"},
                                  json={"active_mode": "legacy_v1"})).status_code == 401
        before = (await client.get("/admin/v1/experiments", headers=auth)).raise_for_status().json()
        try:
            patch = {"active_mode": "legacy_v1", "shadow_policies": ["boost_dynamic_v1"]}
            (await client.post("/admin/v1/policy", headers=auth, json=patch)).raise_for_status()
            original = (await client.post("/v1/quotes", json=query)).raise_for_status().json()
            assert [q["quoted_score"] for q in original["quotes"]] == [14, 6]
            async with app.state.pool.acquire() as conn:
                rows = await conn.fetch("""
                    SELECT policy, simulated_score FROM pm_points.experiment_evaluations
                    WHERE event_key=$1
                """, original["quotes"][0]["quote_id"])
            scores = {r["policy"]: r["simulated_score"] for r in rows}
            assert scores["actual"] == scores["legacy_v1"] == 14
            assert scores["boost_dynamic_v1"] > 14

            async def split(source, *, depth=0, solver="other", repeated=False):
                body = {
                    "claim_type": "DECOMP_ACCEPTED", "idempotency_key": uuid4().hex,
                    "user_id": member, "member_login": member, "target_key": target,
                    "evidence": {
                        "task_id": task, "node_id": "root", "verifier_verdict": "ACCEPTED",
                        "verified_leaf": bool(source), "source_leaf": source,
                        "solver_login": solver, "ancestor_depth": depth,
                        "sibling_statements": ["a 1", "a 2"] if repeated else ["a", "b"],
                    },
                }
                return (await client.post("/v1/claims", json=body, headers=auth)).raise_for_status().json()

            assert not (await split(None))["granted"]
            assert (await split("a"))["awarded_score"] == 1.2
            assert not (await split("a"))["granted"]
            assert (await split("b", depth=1, solver=member))["awarded_score"] == .15
            assert not (await split("c", repeated=True))["granted"]
        finally:
            restore = {key: before[key] for key in ("active_mode", "shadow_policies")}
            (await client.post("/admin/v1/policy", headers=auth, json=restore)).raise_for_status()

    restarted = create_app(database_url=dsn, service_token=token)
    async with restarted.router.lifespan_context(restarted), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=restarted), base_url="http://points",
    ) as client:
        reply = (await client.post("/v1/quotes", json=query)).raise_for_status().json()
        assert reply["quotes"][0] == {**original["quotes"][0], "cache_hit": True}
        quota = (await client.get(f"/v1/members/{member}/quota-snapshot")).raise_for_status().json()
        assert quota["total_score"] == 1.35 and quota["extra_leases"] == 0


async def test_materialized_leaderboard_counts_and_perf_indexes(api):
    client, pool = api
    # Verify migration 010 indexes exist and member_balances outcome counters stay exact.
    indexes = {
        row["indexname"]
        for row in await pool.fetch(
            "SELECT indexname FROM pg_indexes WHERE schemaname = 'pm_points'"
        )
    }
    assert {
        "idx_member_balances_board",
        "idx_pool_ledger_time",
        "idx_experiment_evaluations_claim_policy_time",
    }.issubset(indexes)

    task_id = f"mat-{uuid4().hex}"
    proof_claim = {
        "claim_type": "PROOF_SOLVED",
        "idempotency_key": f"mat-proof-{uuid4().hex}",
        "user_id": "mat-alice",
        "member_login": "mat-alice",
        "target_key": f"node:{task_id}:leaf1",
        "evidence": {
            "task_id": task_id,
            "node_id": "leaf1",
            "verifier_verdict": "VERIFIED",
            "difficulty": "normal",
        },
    }
    award = (await client.post("/v1/claims", json=proof_claim)).raise_for_status().json()
    assert award["granted"] is True

    decomp_claim = {
        "claim_type": "DECOMP_ACCEPTED",
        "idempotency_key": f"mat-decomp-{uuid4().hex}",
        "user_id": "mat-alice",
        "member_login": "mat-alice",
        "target_key": f"node:{task_id}:root",
        "evidence": {
            "task_id": task_id,
            "node_id": "root",
            "verifier_verdict": "ACCEPTED",
            "verified_leaf": True,
            "source_leaf": "leaf1",
            "solver_login": "mat-bob",
            "ancestor_depth": 0,
            "sibling_statements": ["a", "b"],
        },
    }
    decomp = (await client.post("/v1/claims", json=decomp_claim)).raise_for_status().json()
    assert decomp["granted"] is True

    board = (await client.get("/v1/leaderboard")).raise_for_status().json()["members"]
    alice = next(m for m in board if m["member"] == "mat-alice")
    assert alice["verified_leaves"] == 1
    assert alice["accepted_decompositions"] == 1

    # Reversing the proof decrements verified_leaves without touching accepted_decompositions.
    undo = {
        "claim_type": "REVERSAL",
        "idempotency_key": f"mat-undo-{uuid4().hex}",
        "original_ledger_id": award["ledger_event_id"],
    }
    (await client.post("/v1/claims", json=undo)).raise_for_status()
    board_after = (await client.get("/v1/leaderboard")).raise_for_status().json()["members"]
    alice_after = next(m for m in board_after if m["member"] == "mat-alice")
    assert alice_after["verified_leaves"] == 0
    assert alice_after["accepted_decompositions"] == 1


async def test_pool_acquire_timeout_returns_503():
    class TimeoutAcquire:
        async def __aenter__(self):
            raise TimeoutError("pool exhausted")

        async def __aexit__(self, exc_type, exc, tb):
            return False

    class TimeoutPool:
        def acquire(self, *, timeout=None):
            assert timeout is not None and timeout > 0
            return TimeoutAcquire()

    app = create_app(database_url="postgresql:///unused", service_token="tok")
    app.state.pool = TimeoutPool()
    app.state.service_token = "tok"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://points",
    ) as client:
        resp = await client.get("/v1/leaderboard")
        assert resp.status_code == 503
        assert resp.json() == {"detail": "database_pool_timeout"}
