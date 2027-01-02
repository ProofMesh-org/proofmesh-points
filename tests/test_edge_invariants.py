"""Settlement boundaries using real transactions in a fresh PostgreSQL database."""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from proofmesh_points.pools import PoolSnapshot, refill
from scripts.verify_staging_invariants import post, proof, quote

CLAIMS = "/v1/claims"
POLICY = "/admin/v1/policy"


async def race(api, lock_sql, path, bodies):
    """Hold the contested row until every request is blocked in PostgreSQL."""
    client, pool = api
    async with asyncio.TaskGroup() as group, pool.acquire() as blocker, blocker.transaction():
        await blocker.execute(lock_sql)
        tasks = [group.create_task(client.post(path, json=body)) for body in bodies]
        async with asyncio.timeout(3):
            while await pool.fetchval("""
                SELECT count(*) FROM pg_stat_activity
                WHERE datname=current_database() AND wait_event_type='Lock'
            """) < len(tasks):
                await asyncio.sleep(0.01)
    return [task.result() for task in tasks]


async def test_concurrent_replays_and_competing_keys_share_one_split_payout(api):
    client, pool = api
    await post(client, POLICY, {"cohorts": [{"policy": "boost_dynamic_v1", "members": ["alice"]}]})
    await pool.execute("""
        UPDATE pm_points.pools SET refill_per_hour=0;
        UPDATE pm_points.pools SET available_balance=2.24 WHERE pool_id='experiment_pool'
    """)
    locked = await quote(client, "race")
    claims = [{**proof("race"), "idempotency_key": key} for key in ("a", "b", "c")]
    replies = await race(api, "SELECT FROM pm_points.pools WHERE pool_id='solve_pool' FOR UPDATE",
                         CLAIMS, claims * 2)
    results = [r.raise_for_status().json() for r in replies]
    assert results[:3] == results[3:]
    winner, = [r for r in results[:3] if r["granted"]]
    assert winner["matched_quote_id"] == locked["quote_id"]
    assert winner["awarded_score"] == locked["quoted_score"] == 8.24
    assert [r["decision_code"] for r in results[:3] if not r["granted"]] == [
        "REJECTED_TARGET_ALREADY_SETTLED", "REJECTED_TARGET_ALREADY_SETTLED",
    ]
    assert await pool.fetchval("SELECT count(*) FROM pm_points.claim_decisions") == 3
    credit, = await pool.fetch("SELECT * FROM pm_points.credit_ledger")
    assert credit["ledger_id"] == winner["ledger_event_id"]
    debits = await pool.fetch("""
        SELECT pool_id, delta, balance_after, ref_claim_id FROM pm_points.pool_ledger ORDER BY pool_id
    """)
    assert [(r["pool_id"], r["delta"], r["balance_after"]) for r in debits] == [
        ("experiment_pool", Decimal("-2.24"), 0), ("solve_pool", -6, 6494),
    ]
    assert all(r["ref_claim_id"] == credit["ledger_id"] for r in debits)
    assert await pool.fetchval("SELECT available_balance FROM pm_points.pools WHERE pool_id='experiment_pool'") == 0
    total = await pool.fetchval("SELECT total_score FROM pm_points.member_balances")
    assert total == credit["awarded_score"] == -sum(r["delta"] for r in debits) == Decimal("8.24")


async def test_boost_half_cent_and_one_micro_point_either_side(api):
    client, pool = api
    # 2 * (0.82 + 0.19 * success_rate) * 1.5 = 2.745 +/- 0.000001.
    await post(client, POLICY, {"cohorts": [{"policy": "boost_dynamic_v1", "members": ["alice"]}]})
    await pool.execute("UPDATE pm_points.pools SET refill_per_hour=0")
    for offset, expected in [(-1, "2.74"), (0, "2.75"), (1, "2.75")]:
        node = f"tie-{offset}"
        locked = await quote(client, node, difficulty="chore", success_rate=0.5 + offset / 570_000)
        assert Decimal(str(locked["quoted_score"])) == Decimal(expected)
        award = await post(client, CLAIMS, {**proof(node), "difficulty": "chore"})
        assert award["awarded_score"] == locked["quoted_score"]
    assert await pool.fetchval("SELECT sum(awarded_score) FROM pm_points.credit_ledger") == Decimal("8.24")
    charges = await pool.fetch("SELECT pool_id, -sum(delta) FROM pm_points.pool_ledger GROUP BY pool_id")
    assert dict(charges) == {"solve_pool": 6, "experiment_pool": Decimal("2.24")}


def test_refill_tracks_microseconds_until_the_last_pool_unit():
    # At one point per second, a microsecond accrues exactly one millionth.
    now = datetime(2026, 1, 1, tzinfo=UTC)
    pool = PoolSnapshot("experiment_pool", "Test", Decimal("0.9999"), Decimal(1),
                        Decimal(1), Decimal(0), Decimal(3600), now, now)
    almost = refill(pool, now + timedelta(microseconds=99))
    assert almost.available_balance == Decimal("0.9999")
    for elapsed in (100, 101, 200):
        observed = now + timedelta(microseconds=elapsed)
        full = refill(almost, observed)
        assert full.available_balance == 1
        assert full.last_refilled_at == observed


async def test_partial_drain_last_pool_unit_and_capped_top_up(api):
    client, pool = api
    await post(client, POLICY, {"active_mode": "legacy_v1"})
    await pool.execute("""
        UPDATE pm_points.pools SET available_balance=11.9999, max_capacity=12, target_balance=6,
            refill_per_hour=0, overdraft_limit=0 WHERE pool_id='solve_pool'
    """)
    first = await post(client, CLAIMS, proof("first"))
    assert first["awarded_score"] == 6
    denied = await client.post(CLAIMS, json=proof("short"))
    assert denied.status_code == 429
    assert denied.headers["retry-after"] == "300"
    assert denied.json()["detail"] == {
        "code": "RETRYABLE_POOL_SHORTFALL",
        "retryable": True,
        "pool_id": "solve_pool",
        "scope": "pool_exhausted",
        "retry_after_secs": 300,
        "message": "Unquoted award awaits pool replenishment",
    }
    assert not await pool.fetchval(
        "SELECT EXISTS(SELECT 1 FROM pm_points.claim_decisions WHERE idempotency_key=$1)",
        proof("short")["idempotency_key"],
    )

    async def top_up(delta):
        return await client.post(POLICY, json={"pool_adjustments": [{"pool_id": "solve_pool", "delta": delta}]})

    # Pools store 100 micro-points per unit. Never silently round a smaller adjustment.
    assert (await top_up("0.000001")).status_code == 422
    (await top_up("0.0001")).raise_for_status()
    assert (await post(client, CLAIMS, proof("exact")))["awarded_score"] == 6
    empty = await client.post(CLAIMS, json=proof("empty"))
    assert empty.status_code == 429
    assert empty.headers["retry-after"] == "300"
    assert empty.json()["detail"]["code"] == "RETRYABLE_POOL_SHORTFALL"
    assert empty.json()["detail"]["scope"] == "pool_exhausted"
    assert not await pool.fetchval(
        "SELECT EXISTS(SELECT 1 FROM pm_points.claim_decisions WHERE idempotency_key=$1)",
        proof("empty")["idempotency_key"],
    )
    receipt, = (await top_up("12.0001")).raise_for_status().json()["pool_adjustments"]
    assert receipt["delta"] == receipt["balance_after"] == 12
    # Same idempotency_key settles cleanly after refill without permanent burial.
    assert (await post(client, CLAIMS, proof("empty")))["awarded_score"] == 6
    rows = await pool.fetch("SELECT delta, balance_after FROM pm_points.pool_ledger ORDER BY entry_id")
    assert list(map(tuple, rows)) == [
        (-6, Decimal("5.9999")), (Decimal("0.0001"), 6), (-6, 0), (12, 12), (-6, 6),
    ]
    balance = await pool.fetchval("SELECT available_balance FROM pm_points.pools WHERE pool_id='solve_pool'")
    assert balance == Decimal("11.9999") + sum(r["delta"] for r in rows) == 6


async def test_disabled_compute_slice_retries_and_leaves_rounding_remainder(api):
    client, pool = api
    await pool.execute("""
        UPDATE pm_points.pools SET available_balance=1, refill_per_hour=0,
            last_refilled_at=now()+interval '1 hour' WHERE pool_id='compute_pool'
    """)
    workers = [
        {"worker_id": name, "user_id": name, "uptime_ratio": 1, "verified_jobs_weighted": 1,
         "env_fault_count": 0, "timeout_reject_count": 0, "sandbox_ok": True, "lcas_warm": True}
        for name in "abc"
    ]
    start = "2026-01-01T00:00:00+00:00"
    claims = [
        {"claim_type": "VERIFIER_UPTIME_30M", "idempotency_key": name,
         "user_id": name, "member_login": name, "target_key": f"uptime:{name}:{start}",
         "evidence": {"worker_id": name, "window_start": start, "workers": workers}}
        for name in "abc"
    ]
    disabled = await client.post(CLAIMS, json=claims[0])
    assert disabled.status_code == 429
    assert disabled.headers["retry-after"] == "300"
    assert disabled.json()["detail"]["code"] == "RETRYABLE_POOL_SHORTFALL"
    assert disabled.json()["detail"]["pool_id"] == "compute_pool"
    assert disabled.json()["detail"]["scope"] == "pool_exhausted"
    assert not await pool.fetchval("SELECT 1 FROM pm_points.compute_windows")
    assert not await pool.fetchval("SELECT 1 FROM pm_points.claim_decisions")
    await post(client, POLICY, {"pool_adjustments": [{"pool_id": "compute_pool", "refill_per_hour": 2}]})
    for body in claims:
        assert (await post(client, CLAIMS, body))["awarded_score"] == 0.33
    assert tuple(await pool.fetchrow("""
        SELECT p.available_balance, p.reserved, w.reserved, w.budget
        FROM pm_points.pools p, pm_points.compute_windows w WHERE p.pool_id='compute_pool'
    """)) == (Decimal("0.01"), 0, 0, 1)
    assert await pool.fetchval("SELECT sum(awarded_score) FROM pm_points.credit_ledger") == Decimal("0.99")


async def test_historical_legacy_acceptance_cannot_spend_proof_or_descendant_award(api):
    client, pool = api
    # A delayed acceptance must use the archived lock, leaving today's proof lock intact.
    locked = await quote(client, "root")
    settled = await pool.fetchval("""
        INSERT INTO pm_points.score_quote_history
            (user_id,target_key,policy_id,policy_epoch,quote_id,quoted_score,legacy_baseline,locked_at,expires_at)
        VALUES ('github:1','decomp:task:root','legacy_v1','old','old-split',1.20,1.20,
                now()-interval '4 hours',now()-interval '1 hour')
        RETURNING locked_at + interval '1 hour'
    """)
    body = proof("root", verified_leaf=False, verifier_verdict="ACCEPTED", settled_at=settled.timestamp())
    body.update(claim_type="DECOMP_ACCEPTED", idempotency_key="accept")
    denied = await post(client, CLAIMS, body)
    assert denied["decision_code"] == "REJECTED_ZERO_AWARD"
    solved = proof("root")
    assert (await client.post(CLAIMS, json={**solved, "claim_type": "PROOF_ACCEPTED"})).status_code == 422
    assert (await client.post(CLAIMS, json={**solved, "idempotency_key": "accept"})).status_code == 409
    assert not await pool.fetchval("SELECT 1 FROM pm_points.pool_ledger")
    paid = await post(client, CLAIMS, solved)
    assert paid["matched_quote_id"] == locked["quote_id"]
    assert paid["awarded_score"] == locked["quoted_score"] > 0
    await post(client, POLICY, {"active_mode": "legacy_v1"})
    leaf = {**body, "idempotency_key": "leaf", "evidence": {**body["evidence"], "source_leaf": "child"}}
    assert (await post(client, CLAIMS, leaf))["decision_code"] == "REJECTED_INVALID_RECEIPT"
    leaf["evidence"]["verified_leaf"] = True
    assert (await client.post(CLAIMS, json=leaf)).status_code == 409
    share = await post(client, CLAIMS, {**leaf, "idempotency_key": "verified"})
    assert share["awarded_score"] == 1.20 and share["matched_quote_id"] is None
    assert await post(client, CLAIMS, body) == denied
    assert await post(client, CLAIMS, solved) == paid
    assert await pool.fetchval("SELECT consumed_at IS NULL FROM pm_points.score_quote_history")
    assert await pool.fetchval("SELECT count(*) FROM pm_points.credit_ledger") == 2


async def test_policy_epoch_race_commits_only_winning_adjustment(api):
    client, pool = api
    epoch = (await client.get("/admin/v1/experiments")).json()["policy_epoch"]
    edits = [
        {"expected_policy_epoch": epoch, "active_mode": mode,
         "pool_adjustments": [{"pool_id": "solve_pool", "delta": -1, "idempotency_key": mode}]}
        for mode in ("legacy_v1", "hybrid_blend")
    ]
    replies = await race(api, "SELECT FROM pm_points.policy_settings FOR UPDATE", POLICY, edits)
    winner, stale = sorted(replies, key=lambda r: r.status_code)
    assert (winner.status_code, stale.status_code) == (200, 409)
    saved = winner.json()
    assert saved["policy_epoch"] != epoch
    assert stale.json()["detail"] == {"policy_epoch": saved["policy_epoch"], "error": "stale_policy_epoch"}
    assert tuple(await pool.fetchrow("SELECT active_mode, policy_epoch FROM pm_points.policy_settings")) == (
        saved["active_mode"], saved["policy_epoch"],
    )
    adjustment, = await pool.fetch("SELECT idempotency_key FROM pm_points.admin_adjustments")
    assert adjustment["idempotency_key"] == saved["active_mode"]
    entry, = await pool.fetch("SELECT delta, balance_after FROM pm_points.pool_ledger")
    assert tuple(entry) == (-1, 6499)


@pytest.mark.parametrize("field,invalid", [
    ("cohorts", [{"members": ["a", "b", "c", "d", "e", "f"], "policy": "legacy_v1"}]),
    ("cohorts", [{"members": [" "], "policy": "legacy_v1"}]),
    ("task_slices", [{"task_id": "task", "node_id": 0, "policy": "legacy_v1"}]),
    ("task_slices", [{"task_id": "task", "policy": "unknown"}]),
    ("shadow_policies", ["hybrid_blend"] * 6),
])
async def test_invalid_override_cannot_commit_a_partial_patch(api, field, invalid):
    client, pool = api
    before = await pool.fetchrow("SELECT * FROM pm_points.policy_settings")
    patch = {
        field: invalid, "active_mode": "legacy_v1",
        "pool_adjustments": [{"pool_id": "solve_pool", "delta": -1}],
    }
    assert (await client.post(POLICY, json=patch)).status_code == 422
    assert await pool.fetchrow("SELECT * FROM pm_points.policy_settings") == before
    assert not await pool.fetchval("SELECT 1 FROM pm_points.pool_ledger")


async def test_node_override_precedes_full_cohort_only_on_matching_node(api):
    client, _ = api
    await post(client, POLICY, {
        "active_mode": "hybrid_blend",
        "cohorts": [{"members": ["a", "b", "c", "d", " ALICE "], "policy": "boost_dynamic_v1"}],
        "task_slices": [{"task_id": "task", "node_id": "root", "policy": "legacy_v1"}],
    })
    assert (await quote(client, "root"))["quoted_score"] == 6
    assert (await quote(client, "other"))["quoted_score"] == 8.24
