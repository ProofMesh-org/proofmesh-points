import asyncio
import errno
import json
import sys
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import Mock
from uuid import UUID

import asyncpg
import pytest
from pydantic import ValidationError

from proofmesh_points import db
from proofmesh_points.claims import Reversal
from proofmesh_points.events import emit, flush
from proofmesh_points.leaderboard import extra_leases
from scripts.verify_staging_invariants import post, proof, quote, scratch_database, service, verify


def reversal(key="undo", **reference):
    return {"claim_type": "REVERSAL", "idempotency_key": key, **reference}


@pytest.mark.parametrize("reference", [
    {}, {"original_ledger_id": " "}, {"original_idempotency_key": "key\0"},
    {"original_ledger_id": "id", "original_idempotency_key": "key"},
    {"original_ledger_id": "id", "awarded_score": 5},
    {"original_idempotency_key": "key", "user_id": "someone"},
])
def test_reversal_accepts_only_one_reference_and_no_award_overrides(reference):
    with pytest.raises(ValidationError):
        Reversal.model_validate(reversal(**reference))


@pytest.mark.parametrize("score,expected", [(-100, 0), (Decimal("99.99"), 0), (100, 1), (399, 3), (900, 4)])
def test_quota_boundaries(score, expected):
    assert extra_leases(score) == expected


def test_event_ids_are_opaque_and_independent_of_time_and_request_details(capsys):
    instant = datetime(2026, 1, 1, tzinfo=UTC)
    for ledger in ["led_one", "led_one", "led_two", None, None]:
        emit("points.claim.adjudicated", ledger_id=ledger, occurred_at=instant, event_id="spoof",
             idempotency_key="sensitive", user_id="private", token="secret", evidence={"raw": "data"})
    assert flush()
    records = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert all(set(row) == {"event", "event_id", "ts"} for row in records)
    assert len({row["ts"] for row in records}) == 1
    ids = [UUID(row["event_id"]) for row in records]
    assert ids[0] == ids[1] and len(set(ids)) == 4


async def test_staging_replay(dsn, capsys):
    await verify(dsn)
    assert flush()
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert all(UUID(event["event_id"]) for event in events)
    assert any(event["event"] == "points.experiment.circuit_breaker" for event in events)
    assert any(event.get("cache_layer") == "PG" for event in events)
    reversals = [r for r in events if r.get("decision_code") == "REVERSED"]
    assert len(reversals) == 2 and reversals[0]["event_id"] == reversals[1]["event_id"]


async def test_migrate_004_with_live_credit_then_reverse(dsn, tmp_path, monkeypatch):
    async with scratch_database(dsn) as scratch, await db.connect(scratch) as pool:
        scripts = sorted(db._schema_path().glob("*.sql"))
        for script in scripts[:4]:
            (tmp_path / script.name).write_bytes(script.read_bytes())
        with monkeypatch.context() as patch:
            patch.setattr(db, "_schema_path", lambda: tmp_path)
            await db.migrate(pool)
        assert await pool.fetchval("SELECT max(version) FROM pm_points.schema_migrations") == 4
        await pool.execute("""
            UPDATE pm_points.pools SET available_balance=6494, refill_per_hour=0 WHERE pool_id='solve_pool';
            INSERT INTO pm_points.member_balances(user_id,member_login,total_score,solve_score,legacy_shadow_score)
            VALUES ('u','current',6,6,6);
            INSERT INTO pm_points.credit_ledger
                (ledger_id,idempotency_key,user_id,member_login,pool_id,claim_type,target_key,
                 awarded_score,legacy_equiv_score,policy_id)
            VALUES ('old','original','u','old-login','solve_pool','PROOF_SOLVED','node:a:b',6,6,'legacy_v1');
            INSERT INTO pm_points.pool_ledger(pool_id,delta,balance_after,thermostat_coeff,reason_kind,ref_claim_id)
            VALUES ('solve_pool',-6,6494,1.5,'CLAIM_DISBURSE','old')
        """)
        await db.migrate(pool)
        async with service(scratch) as (_, client):
            assert await pool.fetchval("SELECT count(*) FROM pm_points.schema_migrations WHERE version=5") == 1
            conflict = reversal("original", original_ledger_id="old")
            assert (await client.post("/v1/claims", json=conflict)).status_code == 409
            result = await post(client, "/v1/claims", reversal(original_idempotency_key="original"))
            assert result["awarded_score"] == -6
            assert await pool.fetchval("SELECT available_balance FROM pm_points.pools WHERE pool_id='solve_pool'") == 6500
            assert tuple(await pool.fetchrow("""
                SELECT member_login,total_score,solve_score,legacy_shadow_score FROM pm_points.member_balances
            """)) == ("current", 0, 0, 0)
            with pytest.raises(asyncpg.UniqueViolationError):
                await pool.execute("""
                    INSERT INTO pm_points.credit_ledger
                        (ledger_id,idempotency_key,user_id,member_login,pool_id,claim_type,target_key,
                         awarded_score,legacy_equiv_score,policy_id,reverses_ledger_id)
                    VALUES ('again','another','u','current','solve_pool','REVERSAL','node:a:b',-6,-6,'legacy_v1','old')
                """)


def decomposition(key, **evidence):
    return {
        "idempotency_key": key, "user_id": "alice", "member_login": "alice",
        "target_key": "node:t:n", "claim_type": "DECOMP_ACCEPTED",
        "evidence": {
            "task_id": "t", "node_id": "n", "verifier_verdict": "ACCEPTED",
            "sibling_statements": ["left", "right"], "verified_leaf": False, **evidence,
        },
    }


@pytest.mark.parametrize("quote_kind", ["unquoted", "fresh", "post", "preexisting"])
async def test_legacy_decomposition_pays_only_for_verified_child(api, quote_kind):
    client, pool = api
    await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"})
    if quote_kind == "fresh":
        response = await client.get("/v1/quotes", params={"user_id": "alice", "target_keys": "decomp:t:n"})
        assert response.raise_for_status().json()["quotes"][0]["quoted_score"] == 0
    elif quote_kind == "post":
        # Extra target fields cannot turn an acceptance lock into a share.
        result = await post(client, "/v1/quotes", {
            "user_id": "alice",
            "targets": [{"target_key": "decomp:t:n", "verified_leaf": True, "source_leaf": "child"}],
        })
        assert result["quotes"][0]["quoted_score"] == 0
    elif quote_kind == "preexisting":
        await pool.execute("""
            INSERT INTO pm_points.score_quotes
                (user_id, target_key, policy_id, policy_epoch, quote_id, quoted_score,
                 legacy_baseline, locked_at, expires_at)
            VALUES ('alice', 'decomp:t:n', 'legacy_v1', 'old', 'old-quote', 1.20,
                    1.20, now() - interval '1 hour', now() + interval '2 hours')
        """)
        # The legacy lock still governs acceptance after a policy switch.
        await post(client, "/admin/v1/policy", {"active_mode": "boost_dynamic_v1"})

    now = await pool.fetchval("SELECT clock_timestamp()")
    acceptance = decomposition("accept", settled_at=now.timestamp())
    denied = await post(client, "/v1/claims", acceptance)
    assert denied["decision_code"] == "REJECTED_ZERO_AWARD"
    assert not denied["granted"] and denied["awarded_score"] == 0
    assert not await pool.fetchval("SELECT 1 FROM pm_points.pool_ledger WHERE delta < 0")
    assert not await pool.fetchval("SELECT 1 FROM pm_points.credit_ledger")
    assert not await pool.fetchval("SELECT 1 FROM pm_points.score_quotes WHERE consumed_at IS NOT NULL")

    if quote_kind == "preexisting":
        await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"})
    child = decomposition("share", verified_leaf=True, source_leaf="child", solver_login="bob", ancestor_depth=0)
    award = await post(client, "/v1/claims", child)
    assert award["decision_code"] == "GRANTED_REALTIME"
    assert award["awarded_score"] == award["user_total_score_after"] == 1.20
    assert await pool.fetchval("""
        SELECT sum(delta) FROM pm_points.pool_ledger WHERE pool_id='solve_pool' AND delta < 0
    """) == Decimal("-1.20")


@pytest.mark.parametrize("locked", [False, True])
async def test_boost_decomposition_pays_on_acceptance(api, locked):
    client, pool = api
    await post(client, "/admin/v1/policy", {"active_mode": "boost_dynamic_v1"})
    if locked:
        result = await post(client, "/v1/quotes", {
            "user_id": "alice", "targets": [{"target_key": "decomp:t:n"}],
        })
        quoted = result["quotes"][0]
        await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"})
    award = await post(client, "/v1/claims", decomposition("accept"))
    assert award["granted"] and award["awarded_score"] > 0
    if locked:
        assert award["matched_quote_id"] == quoted["quote_id"]
        assert award["awarded_score"] == quoted["quoted_score"]
    assert await pool.fetchval("SELECT legacy_equiv_score FROM pm_points.credit_ledger") == 0


async def test_concurrent_split_refund_replay_and_conflicts(api, capsys):
    client, pool = api
    versions = await pool.fetchval("SELECT array_agg(version ORDER BY version) FROM pm_points.schema_migrations")
    assert versions[:5] == [1, 2, 3, 4, 5]
    await post(client, "/admin/v1/policy", {
        "cohorts": [{"members": ["alice"], "policy": "boost_dynamic_v1"}],
        "pool_adjustments": [{"pool_id": name, "refill_per_hour": 0} for name in ("solve_pool", "experiment_pool")],
    })
    locked = await quote(client, "split", stalled_hours=72)
    body = proof("split")
    award = await post(client, "/v1/claims", body)
    assert award["awarded_score"] == locked["quoted_score"] > 6
    assert await post(client, "/v1/claims", body) == award
    assert flush()
    lines = capsys.readouterr().out
    assert all(private not in lines for private in ("alice", "github:1", "host:split", award["ledger_event_id"]))
    grants = [json.loads(line) for line in lines.splitlines() if "points.claim.adjudicated" in line]
    assert len(grants) == 2
    assert grants[0]["event_id"] == grants[1]["event_id"] and grants[0]["ts"] == grants[1]["ts"]

    by_key = reversal("key", original_idempotency_key=body["idempotency_key"])
    by_id = reversal("id", original_ledger_id=award["ledger_event_id"])
    calls = [by_key, by_id, by_key, by_id]
    responses = await asyncio.gather(*(client.post("/v1/claims", json=item) for item in calls))
    assert sorted(r.status_code for r in responses) == [200, 200, 409, 409]
    successes = [r.json() for r in responses if r.status_code == 200]
    undo = successes[0]
    assert undo == successes[1]
    assert undo["awarded_score"] == -award["awarded_score"] and undo["user_total_score_after"] == 0
    for conflict in [
        reversal(undo["idempotency_key"], original_ledger_id="different"),
        reversal(body["idempotency_key"], original_ledger_id=award["ledger_event_id"]),
        reversal("nested", original_ledger_id=undo["ledger_event_id"]),
    ]:
        assert (await client.post("/v1/claims", json=conflict)).status_code == 409
    missing = reversal("missing", original_ledger_id="absent")
    assert (await client.post("/v1/claims", json=missing)).status_code == 404
    assert (await client.post("/v1/claims", json=missing, headers={"X-Points-Token": "wrong"})).status_code == 401
    assert await post(client, "/v1/claims", body) == award
    again = await post(client, "/v1/claims", {**body, "idempotency_key": "new"})
    assert again["decision_code"] == "REJECTED_TARGET_ALREADY_SETTLED"
    assert await pool.fetchval("SELECT consumed_at IS NOT NULL FROM pm_points.score_quotes")
    assert await pool.fetchval("SELECT bool_and(available_balance=max_capacity) FROM pm_points.pools")
    assert tuple(await pool.fetchrow("""
        SELECT count(*),sum(awarded_score),sum(legacy_equiv_score) FROM pm_points.credit_ledger
    """)) == (2, 0, 0)
    refunds = await pool.fetch("""
        SELECT pool_id, delta FROM pm_points.pool_ledger WHERE reason_kind='REVERSAL' AND ref_claim_id=$1
    """, undo["ledger_event_id"])
    assert {r["pool_id"]: r["delta"] for r in refunds} == {
        "solve_pool": 6, "experiment_pool": Decimal(str(award["awarded_score"])) - 6,
    }
    board = (await client.get("/v1/leaderboard")).raise_for_status().json()["members"]
    assert board[0]["verified_leaves"] == board[0]["total_score"] == 0


async def test_refund_guard_rolls_back_and_late_refund_respects_capacity(api):
    client, pool = api
    award = await post(client, "/v1/claims", proof("guard"))
    amount = Decimal(str(award["awarded_score"]))
    body = reversal(original_ledger_id=award["ledger_event_id"])
    await pool.execute("UPDATE pm_points.member_balances SET solve_score=0")
    before = await pool.fetchrow("SELECT * FROM pm_points.pools WHERE pool_id='solve_pool'")
    assert (await client.post("/v1/claims", json=body)).status_code == 409
    assert await pool.fetchrow("SELECT * FROM pm_points.pools WHERE pool_id='solve_pool'") == before
    assert not await pool.fetchval("SELECT 1 FROM pm_points.claim_decisions WHERE idempotency_key='undo'")
    assert not await pool.fetchval("SELECT 1 FROM pm_points.pool_ledger WHERE reason_kind='REVERSAL'")
    await pool.execute("""
        UPDATE pm_points.member_balances SET solve_score=total_score;
        UPDATE pm_points.pool_ledger SET delta=-1 WHERE reason_kind='CLAIM_DISBURSE'
    """)
    assert (await client.post("/v1/claims", json=body)).status_code == 409
    await pool.execute("UPDATE pm_points.pool_ledger SET delta=$1 WHERE reason_kind='CLAIM_DISBURSE'", -amount)
    await pool.execute("UPDATE pm_points.pools SET available_balance=max_capacity")
    refund = await post(client, "/v1/claims", body)
    assert refund["user_total_score_after"] == 0
    assert await pool.fetchval("SELECT bool_and(available_balance=max_capacity) FROM pm_points.pools")
    changes = await pool.fetch("""
        SELECT reason_kind, delta FROM pm_points.pool_ledger WHERE ref_claim_id=$1 ORDER BY entry_id
    """, refund["ledger_event_id"])
    assert list(map(tuple, changes)) == [("REVERSAL", amount), ("CAPACITY_OVERFLOW", -amount)]


async def test_quota_auth_batch_pages_and_projection(api):
    client, pool = api
    path = "/v1/quota-snapshot"
    assert (await client.get(path, headers={"X-Points-Token": "no"})).status_code == 401
    assert (await client.get(path)).json()["members"] == []
    for params in [{"member_login": " "}, {"member_login": ["a"] * 201}, {"limit": 0},
                   {"limit": 201}, {"member_login": "a", "after": "z"}, {"after": "\0"}]:
        assert (await client.get(path, params=params)).status_code == 422
    await pool.execute("""
        INSERT INTO pm_points.member_balances (user_id,member_login,total_score,solve_score) VALUES
        ('id1','alice',70,70), ('id2','alice',30,30), ('id3','bob',99.99,99.99), ('id4','carol',500,500)
    """)
    epoch = (await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"}))["policy_epoch"]
    batch = (await client.get(path, params={"member_login": ["carol", "alice", "carol", "unknown"]})).json()
    assert set(batch) == {"snapshot_ts", "policy_epoch", "members", "next_after"}
    assert batch["policy_epoch"] == epoch and datetime.fromisoformat(batch["snapshot_ts"]).tzinfo == UTC
    assert batch["members"] == [
        {"member_login": "carol", "extra_leases": 4}, {"member_login": "alice", "extra_leases": 1},
        {"member_login": "unknown", "extra_leases": 0},
    ]
    assert batch["next_after"] is None
    page = (await client.get(path, params={"limit": 2})).json()
    assert page["members"] == [batch["members"][1], {"member_login": "bob", "extra_leases": 0}]
    assert page["next_after"] == "bob"
    tail = (await client.get(path, params={"limit": 2, "after": page["next_after"]})).json()
    assert tail["members"] == batch["members"][:1] and tail["next_after"] is None


@pytest.mark.parametrize("pool_id", ["solve_pool", "experiment_pool"])
async def test_locked_shortfalls_emit_safe_retryable_events(api, capsys, pool_id):
    client, pool = api
    await post(client, "/admin/v1/policy", {
        "cohorts": [{"members": ["alice"], "policy": "boost_dynamic_v1"}],
    })
    locked = await quote(client, "shortfall", stalled_hours=72)
    await pool.execute("""
        UPDATE pm_points.pools SET refill_per_hour=0, available_balance=-overdraft_limit WHERE pool_id=$1
    """, pool_id)
    body = proof("shortfall")
    assert flush()
    capsys.readouterr()
    for _ in range(2):
        assert (await client.post("/v1/claims", json=body)).status_code == 503
    assert flush()
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert not any(event["event"] == "points.claim.adjudicated" for event in events)
    failures = [event for event in events if event["event"] == "points.claim.failed"]
    assert len(failures) == 2 and failures[0]["event_id"] != failures[1]["event_id"]
    for event in failures:
        assert set(event) == {"event", "event_id", "ts", "granted", "decision_code", "pool_id", "latency_ms"}
        assert event["decision_code"] == "RETRYABLE_POOL_SHORTFALL" and event["granted"] is False
        assert event["pool_id"] == pool_id
    assert not await pool.fetchval("SELECT 1 FROM pm_points.claim_decisions")
    assert not await pool.fetchval("SELECT 1 FROM pm_points.pool_ledger WHERE reason_kind='CLAIM_DISBURSE'")
    await pool.execute("UPDATE pm_points.pools SET available_balance=max_capacity")
    result = await post(client, "/v1/claims", body)
    assert result["granted"] and result["awarded_score"] == locked["quoted_score"]


async def test_broken_telemetry_sinks_preserve_shortfall_and_committed_award(api, monkeypatch, capsys):
    client, pool = api
    locked = await quote(client, "sink-failure")
    body = proof("sink-failure")
    await pool.execute("""
        UPDATE pm_points.pools SET refill_per_hour=0, available_balance=-overdraft_limit
        WHERE pool_id='solve_pool'
    """)
    assert flush()
    capsys.readouterr()
    stdout, stderr = Mock(), Mock()
    for sink in (stdout, stderr):
        sink.write.side_effect = OSError(errno.ENOSPC, "No space left on device")
    with monkeypatch.context() as patch:
        patch.setattr(sys, "stdout", stdout)
        patch.setattr(sys, "stderr", stderr)
        failed = await client.post("/v1/claims", json=body)
        assert failed.status_code == 503
        assert not await pool.fetchval("SELECT 1 FROM pm_points.claim_decisions")
        await pool.execute("UPDATE pm_points.pools SET available_balance=max_capacity")
        paid = await client.post("/v1/claims", json=body)
        assert paid.status_code == 200
        assert paid.json()["awarded_score"] == locked["quoted_score"]
        assert flush()

    assert stdout.write.call_count >= 2 and stderr.write.call_count >= 2
    assert await post(client, "/v1/claims", body) == paid.json()
    assert await pool.fetchval("SELECT count(*) FROM pm_points.credit_ledger") == 1
    assert flush()
    # The same writer recovers when the sinks do.
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert any(row["event"] == "points.claim.adjudicated" and row["granted"] for row in events)
