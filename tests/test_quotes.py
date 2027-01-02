import asyncio
import os
from datetime import UTC, datetime
from decimal import Decimal
from dataclasses import replace
from uuid import uuid4

import httpx
import pytest

from proofmesh_points import db, quotes
from proofmesh_points.app import create_app


def test_l1_cache_uses_database_remaining_time_and_lru(monkeypatch):
    now = 200.0
    monkeypatch.setattr(quotes, "monotonic", lambda: now)
    cache = quotes.QuoteCache(max_entries=2)
    for key in ("a", "b"):
        cache.put("member", {"target_key": key, "remaining_seconds": 10}, 199.0)
    assert cache.get("member", "a")
    cache.put("member", {"target_key": "c", "remaining_seconds": 20}, 199.0)
    assert cache.get("member", "b") is None
    now = 209.0
    assert cache.get("member", "a") is None
    assert cache.get("member", "c")


def test_l1_ignores_late_reply_with_older_lock(monkeypatch):
    monkeypatch.setattr(quotes, "monotonic", lambda: 200.0)
    cache = quotes.QuoteCache()
    newer = {"target_key": "a", "remaining_seconds": 10,
             "locked_at": datetime(2026, 12, 30, 1, tzinfo=UTC)}
    cache.put("member", newer, 199.0)
    cache.put("member", {**newer, "locked_at": datetime(2026, 12, 30, tzinfo=UTC)}, 199.0)
    assert cache.get("member", "a") == newer


def test_public_policy_hides_pricing_parameters():
    policy = asyncio.run(quotes.public_incentives())
    assert set(policy) == {"headline", "lock_window_hours", "highlights"}
    assert policy["lock_window_hours"] == 3
    assert "查分即锁定" not in policy["headline"]
    assert {item["badge"] for item in policy["highlights"]} == {
        "STALLED_BOUNTY", "PRICE_LOCK_3H", "DECOMP_SHARE", "VERIFIER_UPTIME", "QUOTA_UNLOCK",
    }
    assert all(set(item) == {"badge", "title", "summary"} for item in policy["highlights"])
    price_lock = next(item for item in policy["highlights"] if item["badge"] == "PRICE_LOCK_3H")
    assert "查询或认领可锁定" not in price_lock["summary"]
    assert "确认认领" in price_lock["summary"]


def test_quote_badges_and_banner_distinguish_unleased_preview_from_confirmed_3h_lock():
    assert "3h 锁价悬赏已激活" not in quotes.INCENTIVE_BANNER
    assert "HIGH_BOUNTY" in quotes.INCENTIVE_BANNER
    now = datetime(2026, 12, 30, tzinfo=UTC)
    for tier in ("HIGH_BOUNTY", "BOOSTED", "STANDARD"):
        base_row = {
            "target_key": f"node:t:{tier}",
            "quoted_score": Decimal("10.00"),
            "reward_tier": tier,
            "policy_id": "boost_dynamic_v1",
            "quote_id": f"qt_{tier}",
            "locked_at": now,
            "expires_at": now,
        }
        preview = quotes.public_quote({**base_row, "leased_at": None}, cache_hit=False)
        assert "(3h锁价)" not in preview.reward_badge
        assert "3h 锁价悬赏" not in preview.reward_badge
        assert "预估" in preview.reward_badge

        confirmed = quotes.public_quote({**base_row, "leased_at": now}, cache_hit=False)
        assert confirmed.reward_badge == quotes.REWARD_BADGES[tier]
        assert confirmed.reward_badge != preview.reward_badge

    uptime = quotes.public_quote({
        "target_key": "uptime:w1",
        "quoted_score": Decimal("3.50"),
        "reward_tier": "STANDARD",
        "policy_id": "verifier_slice_v1",
        "quote_id": "qt_up",
        "locked_at": now,
        "expires_at": now,
        "leased_at": None,
    }, cache_hit=False)
    assert uptime.reward_badge == "健康验证机待机奖励预估"


def make_client(pool, *, authenticated: bool = True):
    token = "test-quotes-token"
    app = create_app(service_token=token)
    app.state.pool = pool
    app.state.quote_cache = quotes.QuoteCache()
    app.state.service_token = token
    headers = {"Authorization": f"Bearer {token}"} if authenticated else {}
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://points", headers=headers,
    )


@pytest.mark.asyncio
async def test_quotes_require_service_token_while_public_policy_stays_open():
    async with make_client(None, authenticated=False) as client:
        public = await client.get("/v1/incentive-policy-public")
        assert public.status_code == 200
        assert public.json()["lock_window_hours"] == 3

        body = {"user_id": "alice", "targets": [{"target_key": "node:t:n"}]}
        params = {"user_id": "alice", "target_keys": "node:t:n"}
        assert (await client.post("/v1/quotes", json=body)).status_code == 401
        assert (await client.post(
            "/v1/quotes", json=body, headers={"Authorization": "Bearer wrong"},
        )).status_code == 401
        assert (await client.get("/v1/quotes", params=params)).status_code == 401
        assert (await client.get(
            "/v1/quotes", params=params, headers={"X-Points-Token": "wrong"},
        )).status_code == 401


@pytest.mark.asyncio
async def test_max_batch_keeps_input_order_and_uses_one_log_per_cache_layer(monkeypatch):
    url = os.getenv("POINTS_TEST_DATABASE_URL")
    if not url:
        pytest.skip("POINTS_TEST_DATABASE_URL is required for PostgreSQL integration tests")
    pool = await db.connect(url, min_size=1, max_size=2)
    events = []
    monkeypatch.setattr(quotes, "emit", lambda event, **fields: events.append((event, fields)))
    try:
        await db.migrate(pool)
        keys = [f"node:batch:{index}" for index in reversed(range(quotes.MAX_TARGETS))]
        body = {
            "user_id": f"test:{uuid4().hex}",
            "targets": [{"target_key": key} for key in keys],
        }
        async with make_client(pool) as client:
            cold = (await client.post("/v1/quotes", json=body)).raise_for_status().json()["quotes"]
            warm = (await client.post("/v1/quotes", json=body)).raise_for_status().json()["quotes"]
            assert [row["target_key"] for row in cold] == keys
            assert [row["quote_id"] for row in cold] == [row["quote_id"] for row in warm]
            assert not any(row["cache_hit"] for row in cold)
            assert all(row["cache_hit"] for row in warm)
            assert [fields["quote_count"] for _, fields in events] == [quotes.MAX_TARGETS] * 2
            assert [fields["cache_layer"] for _, fields in events] == ["COMPUTE", "L1"]
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_compute_quote_reports_standby_estimate():
    url = os.getenv("POINTS_TEST_DATABASE_URL")
    if not url:
        pytest.skip("POINTS_TEST_DATABASE_URL is required for PostgreSQL integration tests")
    pool = await db.connect(url, min_size=1, max_size=2)
    try:
        await db.migrate(pool)
        async with pool.acquire() as conn:
            compute = await quotes.read_pool(conn, "compute_pool")
        async with make_client(pool) as client:
            result = (await client.post("/v1/quotes", json={
                "user_id": f"test:{uuid4().hex}",
                "targets": [{"target_key": "uptime:worker-1",
                             "target_type": "verifier_uptime_30m", "estimated_healthy_workers": 3}],
            })).raise_for_status().json()["quotes"][0]
            expected = compute.compute_slice / 10
            assert abs(Decimal(str(result["quoted_score"])) - expected) < Decimal("0.01")
            assert result["score_hint"] == "estimated_per_30m_window"
            assert result["reward_tier"] == "STANDARD"
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_experiment_quote_falls_back_before_promising_unfunded_delta(monkeypatch):
    url = os.getenv("POINTS_TEST_DATABASE_URL")
    if not url:
        pytest.skip("POINTS_TEST_DATABASE_URL is required for PostgreSQL integration tests")
    pool = await db.connect(url, min_size=1, max_size=2)
    real_read_pool = quotes.read_pool

    async def read_pool(conn, pool_id, **opts):
        state = await real_read_pool(conn, pool_id, **opts)
        return replace(state, available_balance=Decimal(1)) if pool_id == "experiment_pool" else state

    async def price_batch(conn, targets, user_id, **kwargs):
        return [quotes.Pricing(Decimal(8), Decimal(6), Decimal(2), "boost_dynamic_v1", "test")]

    monkeypatch.setattr(quotes, "read_pool", read_pool)
    monkeypatch.setattr(quotes, "price_batch", price_batch)
    try:
        await db.migrate(pool)
        async with make_client(pool) as client:
            response = await client.post("/v1/quotes", json={
                "user_id": f"test:{uuid4().hex}",
                "targets": [{"target_key": "node:experiments:1"}],
            })
            result = response.raise_for_status().json()["quotes"][0]
            assert result["quoted_score"] == 6
            assert result["reward_tier"] == "STANDARD"
            row = await pool.fetchrow("""
                SELECT experiment_delta, policy_id FROM pm_points.score_quotes WHERE quote_id=$1
            """, result["quote_id"])
            assert dict(row) == {"experiment_delta": Decimal(0), "policy_id": "legacy_v1"}
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_durable_quotes_across_workers_and_expiry():
    url = os.getenv("POINTS_TEST_DATABASE_URL")
    if not url:
        pytest.skip("POINTS_TEST_DATABASE_URL is required for PostgreSQL integration tests")
    pool = await db.connect(url, min_size=1, max_size=4)
    try:
        await db.migrate(pool)
        user = f"test:{uuid4().hex}"
        target = "node:task-88:n-042"
        request = {"user_id": user, "targets": [
            {"target_key": target, "difficulty": "hard", "stalled_hours": 39}
        ]}

        async with make_client(pool) as client_a, make_client(pool) as client_b:
            replies = await asyncio.gather(
                client_a.post("/v1/quotes", json=request),
                client_b.post("/v1/quotes", json=request),
            )
            for reply in replies:
                reply.raise_for_status()
            pair = [reply.json()["quotes"][0] for reply in replies]
            assert pair[0]["quote_id"] == pair[1]["quote_id"]
            assert pair[0]["quoted_score"] == pair[1]["quoted_score"]
            assert sorted(quote["cache_hit"] for quote in pair) == [False, True]
            assert set(pair[0]) == {
                "target_key", "quote_id", "quoted_score", "reward_tier", "reward_badge",
                "locked_at", "expires_at", "cache_hit",
            }
            window = datetime.fromisoformat(pair[0]["expires_at"]) - datetime.fromisoformat(
                pair[0]["locked_at"]
            )
            assert window.total_seconds() == 10800
            async with pool.acquire() as conn:
                exposure_before = await quotes.active_quote_exposure(conn)
            request["targets"][0]["lease_confirmed"] = True
            leased = await client_b.post("/v1/quotes", json=request)
            assert leased.raise_for_status().json()["quotes"][0]["quote_id"] == pair[0]["quote_id"]
            async with pool.acquire() as conn:
                assert float(await quotes.active_quote_exposure(conn) - exposure_before) == (
                    pair[0]["quoted_score"]
                )

        async with make_client(pool) as client_restarted:
            params = {"user_id": user, "target_keys": target}
            recovered = await client_restarted.get("/v1/quotes", params=params)
            assert recovered.raise_for_status().json()["quotes"][0]["quote_id"] == pair[0]["quote_id"]
        await pool.execute("""
            UPDATE pm_points.score_quotes SET expires_at = clock_timestamp() - interval '1 sec',
                locked_at = clock_timestamp() - interval '3 hours 1 second'
            WHERE user_id = $1 AND target_key = $2
        """, user, target)
        async with make_client(pool) as client_restarted:
            renewed = await client_restarted.get("/v1/quotes", params=params)
            assert renewed.raise_for_status().json()["quotes"][0]["quote_id"] != pair[0]["quote_id"]
        archive = await pool.fetchrow("""
            SELECT quote_id, quoted_score, pricing_inputs->>'stalled_hours' AS hours,
                   pricing_theta FROM pm_points.score_quote_history
            WHERE user_id = $1 AND target_key = $2
        """, user, target)
        assert archive["quote_id"] == pair[0]["quote_id"]
        assert float(archive["quoted_score"]) == pair[0]["quoted_score"]
        assert float(archive["hours"]) == 39 and 0.4 <= archive["pricing_theta"] <= 1.5
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_invalid_batch_is_rejected_without_echoing_input():
    async with make_client(None) as client:
        for content in (b'{"secret":"private"', b'{"user_id":"private","targets":[]}'):
            res = await client.post("/v1/quotes", content=content,
                                    headers={"content-type": "application/json"})
            assert res.status_code == 422
            assert res.json() == {"detail": "invalid_request"}


def test_proof_keys_preserve_simple_ids_and_frame_utf8_without_aliases():
    assert quotes.proof_key("a", "b%3Ac") == "node:a:b%3Ac"
    for task, node in [("a:b", "c"), ("a", "b:c"), ("Ω:", "尾"), (":", ":")]:
        key = quotes.proof_key(task, node)
        assert quotes.parse_proof_key(key) == (task, node)
    assert quotes.proof_key("Ω:", "尾") == "node2:3:Ω:尾"


async def test_quote_intake_rejects_ambiguous_malformed_and_mismatched_keys():
    async with make_client(None) as client:
        for key in ("node:a:b:c", "decomp:a:b:c", "node2:1:Ω:c", "node2:01:ab:c", "node::x"):
            reply = await client.get("/v1/quotes", params={"user_id": "alice", "target_keys": key})
            assert reply.status_code == 422
            reply = await client.post("/v1/quotes", json={"user_id": "alice", "targets": [{"target_key": key}]})
            assert reply.status_code == 422
        for key in ("node:a:c", "node2:1:ab:c", "node2:3:a:bz"):
            reply = await client.post("/v1/quotes", json={
                "user_id": "alice", "targets": [{"target_key": key, "task_id": "a:b", "node_id": "c"}],
            })
            assert reply.status_code == 422
