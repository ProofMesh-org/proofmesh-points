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
        assert (await client.post("/v1/quotes", json=query)).status_code == 401
        assert (await client.get(
            "/v1/quotes", params={"user_id": member, "target_keys": target},
        )).status_code == 401
        assert (await client.post("/v1/quotes", headers={"Authorization": "Bearer nope"},
                                  json=query)).status_code == 401
        assert (await client.get("/v1/incentive-policy-public")).status_code == 200
        assert (await client.post("/admin/v1/policy", headers={"Authorization": "Bearer nope"},
                                  json={"active_mode": "legacy_v1"})).status_code == 401
        before = (await client.get("/admin/v1/experiments", headers=auth)).raise_for_status().json()
        try:
            patch = {"active_mode": "legacy_v1", "shadow_policies": ["boost_dynamic_v1"]}
            (await client.post("/admin/v1/policy", headers=auth, json=patch)).raise_for_status()
            original = (await client.post("/v1/quotes", headers=auth, json=query)).raise_for_status().json()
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
        reply = (await client.post("/v1/quotes", headers=auth, json=query)).raise_for_status().json()
        assert reply["quotes"][0] == {**original["quotes"][0], "cache_hit": True}
        quota = (await client.get(f"/v1/members/{member}/quota-snapshot")).raise_for_status().json()
        assert quota["total_score"] == 1.35 and quota["extra_leases"] == 0
