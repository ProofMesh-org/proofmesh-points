import asyncio

import pytest

from proofmesh_points import admin, db
from proofmesh_points.experiments import DEFAULT_SERIES_LIMIT, MAX_SERIES_LIMIT
from scripts.verify_staging_invariants import post, scratch_database, service


POLICY = "/admin/v1/policy"
EXPERIMENTS = "/admin/v1/experiments"


async def test_concurrent_adjustment_replay_and_payload_conflicts(api):
    client, pool = api
    assert await pool.fetchval("SELECT count(*) FROM pm_points.schema_migrations WHERE version=6") == 1
    await pool.execute("UPDATE pm_points.pools SET available_balance=100, refill_per_hour=0")
    change = {"pool_id": "solve_pool", "idempotency_key": "add-50", "delta": 50}
    body = {"pool_adjustments": [change]}
    first, retry = await asyncio.gather(post(client, POLICY, body), post(client, POLICY, body))
    assert first == retry
    receipt, = first["pool_adjustments"]
    assert receipt["balance_after"] == 150 and receipt["delta"] == 50
    assert receipt["idempotency_key"] == "add-50"
    assert await pool.fetchval("SELECT available_balance FROM pm_points.pools WHERE pool_id='solve_pool'") == 150
    assert await pool.fetchval("SELECT entry_id FROM pm_points.pool_ledger") == receipt["entry_id"]
    assert await pool.fetchval("SELECT count(*) FROM pm_points.pool_ledger") == 1

    # Unkeyed adjustments remain additive. Replay must still use the original snapshot.
    unkeyed = {"pool_adjustments": [{"pool_id": "solve_pool", "delta": -1}]}
    for balance in (149, 148):
        result = await post(client, POLICY, unkeyed)
        assert result["pool_adjustments"][0]["balance_after"] == balance
    assert await post(client, POLICY, {"pool_adjustments": [{**change, "delta": "50.0000"}]}) == first
    for mismatch in ({"delta": 51}, {"refill_per_hour": 0}, {"pool_id": "compute_pool"}):
        response = await client.post(POLICY, json={"pool_adjustments": [{**change, **mismatch}]})
        assert response.status_code == 409
    assert await pool.fetchval("SELECT available_balance FROM pm_points.pools WHERE pool_id='solve_pool'") == 148
    assert await pool.fetchval("SELECT count(*) FROM pm_points.pool_ledger") == 3


async def test_adjustment_conflict_rolls_back_whole_batch(api):
    client, pool = api
    # Both requested deltas would cap at the same balance.
    change = {"pool_id": "solve_pool", "idempotency_key": "capped", "delta": 50, "refill_per_hour": 1}
    first = await post(client, POLICY, {"pool_adjustments": [change]})
    assert first["pool_adjustments"][0]["delta"] == 0
    assert first["pool_adjustments"][0]["requested_delta"] == 50
    previous = await pool.fetchrow("SELECT * FROM pm_points.policy_settings")
    other = {"pool_id": "experiment_pool", "idempotency_key": "other", "delta": -25}
    response = await client.post(POLICY, json={
        "active_mode": "legacy_v1", "pool_adjustments": [other, {**change, "delta": 100}],
    })
    assert response.status_code == 409
    assert await pool.fetchrow("SELECT * FROM pm_points.policy_settings") == previous
    assert await pool.fetchval("SELECT available_balance FROM pm_points.pools WHERE pool_id='experiment_pool'") == 1000
    assert await pool.fetchval("SELECT count(*) FROM pm_points.pool_ledger") == 1
    assert await pool.fetchval("SELECT count(*) FROM pm_points.admin_adjustments") == 1


@pytest.mark.parametrize("key", ["", " ", "key\0", "x" * 257])
async def test_invalid_adjustment_keys_rejected(api, key):
    client, _ = api
    change = {"pool_id": "solve_pool", "idempotency_key": key}
    assert (await client.post(POLICY, json={"pool_adjustments": [change]})).status_code == 422


async def test_policy_cas_partial_patches_and_stale_batch(api):
    client, pool = api
    original = (await client.get(EXPERIMENTS)).raise_for_status().json()
    epoch = original["policy_epoch"]
    updated = await post(client, POLICY, {"expected_policy_epoch": epoch, "active_mode": "legacy_v1"})
    assert updated["policy_epoch"] != epoch and updated["active_mode"] == "legacy_v1"
    before = await pool.fetchrow("SELECT * FROM pm_points.policy_settings")
    stale = await client.post(POLICY, json={
        "expected_policy_epoch": epoch, "active_mode": original["active_mode"],
        "pool_adjustments": [{"pool_id": "solve_pool", "delta": -25, "idempotency_key": "stale"}],
    })
    assert stale.status_code == 409
    assert stale.json()["detail"]["policy_epoch"] == updated["policy_epoch"]
    assert await pool.fetchrow("SELECT * FROM pm_points.policy_settings") == before
    assert await pool.fetchval("SELECT count(*) FROM pm_points.pool_ledger") == 0
    assert await pool.fetchval("SELECT count(*) FROM pm_points.admin_adjustments") == 0

    legacy = await post(client, POLICY, {"shadow_policies": ["hybrid_blend"]})
    assert legacy["active_mode"] == "legacy_v1" and legacy["policy_epoch"] != updated["policy_epoch"]
    assert await post(client, POLICY, {"expected_policy_epoch": legacy["policy_epoch"]}) == legacy
    assert (await client.get(EXPERIMENTS)).json()["shadow_policies"] == ["hybrid_blend"]


async def test_only_one_concurrent_policy_editor_wins(api):
    client, _ = api
    epoch = (await client.get(EXPERIMENTS)).json()["policy_epoch"]
    replies = await asyncio.gather(*(
        client.post(POLICY, json={"expected_policy_epoch": epoch, "active_mode": mode})
        for mode in ("legacy_v1", "hybrid_blend")
    ))
    winner, loser = sorted(replies, key=lambda result: result.status_code)
    assert (winner.status_code, loser.status_code) == (200, 409)
    assert loser.json()["detail"]["policy_epoch"] == winner.json()["policy_epoch"]
    assert (await client.get(EXPERIMENTS)).json()["active_mode"] == winner.json()["active_mode"]


async def test_oversized_policy_response_cannot_commit(api, monkeypatch):
    client, pool = api
    monkeypatch.setattr(admin, "DASHBOARD_RESPONSE_LIMIT", 1024)
    patch = {
        "task_slices": [{"policy": "legacy_v1", "task_id": "x" * 1024}],
        "pool_adjustments": [{"pool_id": "solve_pool", "delta": -1, "idempotency_key": "large"}],
    }
    assert (await client.post(POLICY, json=patch)).status_code == 413
    assert (await client.get(EXPERIMENTS)).json()["task_slices"] == []
    assert await pool.fetchval("SELECT count(*) FROM pm_points.pool_ledger") == 0
    assert await pool.fetchval("SELECT count(*) FROM pm_points.admin_adjustments") == 0


async def test_large_experiment_history_bounded_without_losing_totals(api):
    client, pool = api
    await pool.execute("""
        INSERT INTO pm_points.experiment_evaluations
            (event_kind,event_key,policy,occurred_at,features,baseline_score,simulated_score,
             awarded_score,virtual_balance)
        SELECT 'claim', i::text, policy, now() - (20000-i)*interval '20 seconds',
               '{"blocked_descendants": 1, "stalled_hours": 36}', 1, 1, 1, 20000-i
        FROM generate_series(1,20000) i CROSS JOIN unnest(ARRAY['actual','legacy_v1']) policy
    """)
    for patch in ({"active_mode": "legacy_v1"}, {"pool_adjustments": [
        {"pool_id": "solve_pool", "delta": -50, "idempotency_key": "small"},
    ]}):
        write = (await client.post(POLICY, json=patch)).raise_for_status()
        assert len(write.content) < 4096
        assert write.json()["series"] == [] and write.json()["metrics"] == {}
        assert write.json()["active_mode"] == "legacy_v1"

    for params, limit in (({}, DEFAULT_SERIES_LIMIT), ({"limit": 1}, 1),
                          ({"limit": MAX_SERIES_LIMIT}, MAX_SERIES_LIMIT)):
        read = (await client.get(EXPERIMENTS, params=params)).raise_for_status()
        assert len(read.content) < 4 * 1024 * 1024
        report = read.json()
        assert {s["policy"] for s in report["series"]} == {"actual", "legacy_v1"}
        for series in report["series"]:
            points = series["points"]
            assert len(points) == limit
            assert sum(point["score"] for point in points) == points[-1]["cumulative_score"] == 20000
            assert points[-1]["virtual_balance"] == 0
            metrics = report["metrics"][series["policy"]]
            assert metrics["total_score"] == 20000 and metrics["stalled_clearance_hours"] == 36
    for invalid in (0, MAX_SERIES_LIMIT + 1):
        assert (await client.get(EXPERIMENTS, params={"limit": invalid})).status_code == 422


async def test_upgrade_from_005_preserves_prior_ledger_and_replays_after_restart(dsn, tmp_path, monkeypatch):
    async with scratch_database(dsn) as scratch, await db.connect(scratch) as pool:
        for script in sorted(db._schema_path().glob("*.sql"))[:5]:
            (tmp_path / script.name).write_bytes(script.read_bytes())
        with monkeypatch.context() as patch:
            patch.setattr(db, "_schema_path", lambda: tmp_path)
            await db.migrate(pool)
        assert await pool.fetchval("SELECT max(version) FROM pm_points.schema_migrations") == 5
        await pool.execute("""
            UPDATE pm_points.pools SET available_balance=6400, refill_per_hour=0 WHERE pool_id='solve_pool';
            INSERT INTO pm_points.pool_ledger(pool_id,delta,balance_after,thermostat_coeff,reason_kind)
            VALUES ('solve_pool',-100,6400,1.5,'ADMIN_ADJUST')
        """)
        old = await pool.fetchrow("SELECT * FROM pm_points.pool_ledger")
        body = {"pool_adjustments": [{"pool_id": "solve_pool", "delta": 50, "refill_per_hour": 5,
                                      "idempotency_key": "after-upgrade"}]}
        async with service(scratch) as (_, client):
            assert await pool.fetchval("SELECT count(*) FROM pm_points.schema_migrations WHERE version=6") == 1
            first = await post(client, POLICY, body)
            assert first["pool_adjustments"][0]["balance_after"] == 6450
        async with service(scratch) as (_, client):
            assert await post(client, POLICY, body) == first
        rows = await pool.fetch("SELECT * FROM pm_points.pool_ledger ORDER BY entry_id")
        assert len(rows) == 2 and rows[0] == old and rows[1]["delta"] == 50
