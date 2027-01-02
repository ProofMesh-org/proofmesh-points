import asyncio
import errno
import json
import sys
from datetime import UTC, datetime, timedelta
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
            "user_id": "alice", "targets": [{"target_key": "decomp:t:n", "lease_confirmed": True}],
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
    locked = await quote(client, "shortfall", stalled_hours=72, lease_confirmed=True)
    await pool.execute("""
        UPDATE pm_points.pools SET refill_per_hour=0, available_balance=-overdraft_limit WHERE pool_id=$1
    """, pool_id)
    body = proof("shortfall")
    assert flush()
    capsys.readouterr()
    for _ in range(2):
        reply = await client.post("/v1/claims", json=body)
        assert reply.status_code == 429
        assert reply.headers["retry-after"] == "300"
        detail = reply.json()["detail"]
        assert detail["code"] == "RETRYABLE_POOL_SHORTFALL"
        assert detail["retryable"] is True
        assert detail["pool_id"] == pool_id
        assert detail["scope"] == "pool_exhausted"
        assert detail["retry_after_secs"] == 300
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
    locked = await quote(client, "sink-failure", lease_confirmed=True)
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
        assert failed.status_code == 429
        assert failed.headers["retry-after"] == "300"
        assert failed.json()["detail"]["code"] == "RETRYABLE_POOL_SHORTFALL"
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


async def test_unquoted_self_split_in_overdraft_returns_429_and_settles_after_refill(api, capsys):
    client, pool = api
    await pool.execute("""
        UPDATE pm_points.pools
        SET available_balance=-100, refill_per_hour=65,
            last_refilled_at=clock_timestamp()+interval '1 hour'
        WHERE pool_id='solve_pool'
    """)
    claim = {
        **proof("self-split", parent_author="alice:prover"),
        "idempotency_key": "host:self-split-overdraft",
    }
    assert flush()
    capsys.readouterr()

    shortfall = await client.post("/v1/claims", json=claim)
    assert shortfall.status_code == 429
    assert shortfall.headers["retry-after"] == "300"
    assert shortfall.json()["detail"] == {
        "code": "RETRYABLE_POOL_SHORTFALL",
        "retryable": True,
        "pool_id": "solve_pool",
        "scope": "unquoted_only",
        "retry_after_secs": 300,
        "message": "Unquoted award awaits pool replenishment",
    }
    assert not await pool.fetchval("SELECT 1 FROM pm_points.claim_decisions")
    assert await pool.fetchval(
        "SELECT available_balance FROM pm_points.pools WHERE pool_id='solve_pool'",
    ) == Decimal("-100")
    assert flush()
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    failures = [e for e in events if e["event"] == "points.claim.failed"]
    assert len(failures) == 1
    assert set(failures[0]) == {
        "event", "event_id", "ts", "granted", "decision_code", "pool_id", "latency_ms",
    }
    assert failures[0]["decision_code"] == "RETRYABLE_POOL_SHORTFALL"
    assert failures[0]["pool_id"] == "solve_pool"

    # Also verify exact unclamped Retry-After calculation (deficit=4.00 at 65/hr -> ceil(221.538)=222s).
    await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"})
    await pool.execute("""
        UPDATE pm_points.pools
        SET available_balance=2, refill_per_hour=65,
            last_refilled_at=clock_timestamp()+interval '1 hour'
        WHERE pool_id='solve_pool'
    """)
    partial = await client.post("/v1/claims", json=claim)
    assert partial.status_code == 429
    assert partial.headers["retry-after"] == "222"
    assert partial.json()["detail"]["retry_after_secs"] == 222
    assert partial.json()["detail"]["scope"] == "unquoted_only"

    # After pool refill, the exact same idempotency_key settles cleanly.
    await post(client, "/admin/v1/policy", {"active_mode": "boost_dynamic_v1"})
    await pool.execute("""
        UPDATE pm_points.pools
        SET available_balance=3120, last_refilled_at=clock_timestamp()+interval '1 hour'
        WHERE pool_id='solve_pool'
    """)
    paid = await post(client, "/v1/claims", claim)
    assert paid["granted"] is True
    assert paid["decision_code"] == "GRANTED_REALTIME"
    assert paid["matched_quote_id"] is None
    # At solve_pool=3120 (target=3900, theta=1.0), self-split normal = 6 * 0.565 * 1.0 = 3.39.
    assert paid["awarded_score"] == 3.39


async def test_delayed_unquoted_retry_caps_theta_at_neutral_one(api):
    client, pool = api
    await pool.execute("""
        UPDATE pm_points.pools
        SET available_balance=6500, refill_per_hour=0
        WHERE pool_id='solve_pool'
    """)
    now = await pool.fetchval("SELECT clock_timestamp()")

    delayed = {
        **proof("delayed-self-split", parent_author="alice:prover",
                settled_at=(now - timedelta(minutes=30)).timestamp()),
        "idempotency_key": "host:delayed-self-split",
    }
    delayed_award = await post(client, "/v1/claims", delayed)
    assert delayed_award["granted"] is True
    assert delayed_award["decision_code"] == "GRANTED_REALTIME"
    # Pool is at 6500 (theta=1.5), but >120s delayed unquoted retry caps theta=1.0 -> 3.39 (never 5.09).
    assert delayed_award["awarded_score"] == 3.39

    fresh = {
        **proof("fresh-self-split", parent_author="alice:prover",
                settled_at=(now - timedelta(seconds=30)).timestamp()),
        "idempotency_key": "host:fresh-self-split",
    }
    fresh_award = await post(client, "/v1/claims", fresh)
    assert fresh_award["granted"] is True
    assert fresh_award["decision_code"] == "GRANTED_REALTIME"
    # Fresh realtime claim (<=120s) keeps full theta=1.5 -> 5.09.
    assert fresh_award["awarded_score"] == 5.09


async def test_legacy_decomp_source_leaf_in_overdraft_returns_429_then_settles(api):
    client, pool = api
    await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"})
    await pool.execute("""
        UPDATE pm_points.pools
        SET available_balance=-100, refill_per_hour=65,
            last_refilled_at=clock_timestamp()+interval '1 hour'
        WHERE pool_id='solve_pool'
    """)
    share = decomposition(
        "share-in-overdraft", verified_leaf=True, source_leaf="child-1",
        solver_login="bob", ancestor_depth=0,
    )
    shortfall = await client.post("/v1/claims", json=share)
    assert shortfall.status_code == 429
    assert shortfall.headers["retry-after"] == "300"
    assert shortfall.json()["detail"]["code"] == "RETRYABLE_POOL_SHORTFALL"
    assert shortfall.json()["detail"]["scope"] == "unquoted_only"
    assert not await pool.fetchval("SELECT 1 FROM pm_points.claim_decisions")

    await pool.execute("""
        UPDATE pm_points.pools
        SET available_balance=100, last_refilled_at=clock_timestamp()+interval '1 hour'
        WHERE pool_id='solve_pool'
    """)
    paid = await post(client, "/v1/claims", share)
    assert paid["granted"] is True
    assert paid["decision_code"] == "GRANTED_REALTIME"
    assert paid["awarded_score"] == 1.20


async def test_locked_quote_uses_overdraft_while_unquoted_cannot(api):
    client, pool = api
    # Quote while pool is at target (theta=1.0 -> normal score = 6 * 0.915 * 1.0 = 5.49).
    await pool.execute("""
        UPDATE pm_points.pools
        SET available_balance=3120, refill_per_hour=0
        WHERE pool_id='solve_pool'
    """)
    locked = await quote(client, "locked-overdraft", lease_confirmed=True)
    assert locked["quoted_score"] == 5.49

    # Drain solve_pool into overdraft (-100, well above -975 limit).
    await pool.execute("""
        UPDATE pm_points.pools
        SET available_balance=-100, refill_per_hour=65,
            last_refilled_at=clock_timestamp()+interval '1 hour'
        WHERE pool_id='solve_pool'
    """)
    unquoted = await client.post("/v1/claims", json=proof("unquoted-blocked"))
    assert unquoted.status_code == 429
    assert unquoted.json()["detail"]["scope"] == "unquoted_only"
    assert await pool.fetchval(
        "SELECT available_balance FROM pm_points.pools WHERE pool_id='solve_pool'",
    ) == Decimal("-100")

    # Locked quote settles cleanly using the [-975, 0) overdraft reserve.
    paid = await post(client, "/v1/claims", proof("locked-overdraft"))
    assert paid["granted"] is True
    assert paid["decision_code"] == "GRANTED_LOCKED_QUOTE"
    assert paid["matched_quote_id"] == locked["quote_id"]
    assert paid["awarded_score"] == 5.49
    assert await pool.fetchval(
        "SELECT available_balance FROM pm_points.pools WHERE pool_id='solve_pool'",
    ) == Decimal("-105.49")


async def test_pure_browse_does_not_freeze_experiment_pool_for_leased_quotes(api):
    client, pool = api
    await post(client, "/admin/v1/policy", {
        "active_mode": "legacy_v1",
        "cohorts": [{"members": ["browser", "victim"], "policy": "boost_dynamic_v1"}],
        "pool_adjustments": [{"pool_id": "experiment_pool", "refill_per_hour": 0}],
    })
    for page in range(3):
        targets = [
            {
                "target_key": f"node:browse:{page}-{idx}",
                "difficulty": "hard",
                "stalled_hours": 72,
                "blocked_descendants": 5,
                "lease_confirmed": False,
            }
            for idx in range(20)
        ]
        browsed = await post(client, "/v1/quotes", {
            "user_id": "github:browser", "member_login": "browser", "targets": targets,
        })
        assert len(browsed["quotes"]) == 20
        assert all(q["quoted_score"] == 59.32 for q in browsed["quotes"])

    from proofmesh_points.quotes import outstanding_experiment_delta

    async with pool.acquire() as conn:
        assert await outstanding_experiment_delta(conn) == Decimal(0)

    # Victim can still obtain a leased cohort quote without being blocked by unleased browses.
    victim = await post(client, "/v1/quotes", {
        "user_id": "github:victim",
        "member_login": "victim",
        "targets": [{
            "target_key": "node:victim:n1",
            "difficulty": "hard",
            "stalled_hours": 72,
            "blocked_descendants": 5,
            "lease_confirmed": True,
        }],
    })
    victim_quote = victim["quotes"][0]
    assert victim_quote["quoted_score"] == 59.32
    assert victim_quote["reward_tier"] == "HIGH_BOUNTY"
    async with pool.acquire() as conn:
        assert await outstanding_experiment_delta(conn) == Decimal("45.32")


async def test_promoting_many_browsed_quotes_caps_experiment_pool_and_downgrades_excess(api, capsys):
    client, pool = api
    await post(client, "/admin/v1/policy", {
        "active_mode": "legacy_v1",
        "cohorts": [{"members": ["alice"], "policy": "boost_dynamic_v1"}],
        "pool_adjustments": [{"pool_id": "experiment_pool", "refill_per_hour": 0}],
    })
    all_targets = []
    for page in range(3):
        page_targets = [
            {
                "target_key": f"node:promo:{page:02d}-{idx:02d}",
                "difficulty": "hard",
                "stalled_hours": 72,
                "blocked_descendants": 5,
                "lease_confirmed": False,
            }
            for idx in range(20)
        ]
        all_targets.extend(page_targets)
        browsed = await post(client, "/v1/quotes", {
            "user_id": "github:1", "member_login": "alice", "targets": page_targets,
        })
        assert all(q["quoted_score"] == 59.32 for q in browsed["quotes"])

    assert flush()
    capsys.readouterr()

    # Promote all 60 browsed rows (60 * 45.32 = 2719.20 > 1000 experiment_pool).
    promoted = await post(client, "/v1/quotes", {
        "user_id": "github:1",
        "member_login": "alice",
        "targets": [{**t, "lease_confirmed": True} for t in all_targets],
    })
    quotes_out = promoted["quotes"]
    assert len(quotes_out) == 60
    boosted = [q for q in quotes_out if q["quoted_score"] == 59.32]
    downgraded = [q for q in quotes_out if q["quoted_score"] == 14.0]
    # 22 * 45.32 = 997.04 <= 1000; 23rd would be 1042.36 > 1000 -> 22 boosted, 38 downgraded.
    assert len(boosted) == 22
    assert len(downgraded) == 38
    assert all(q["reward_tier"] == "HIGH_BOUNTY" for q in boosted)
    assert all(q["reward_tier"] == "STANDARD" for q in downgraded)

    from proofmesh_points.quotes import outstanding_experiment_delta

    async with pool.acquire() as conn:
        assert await outstanding_experiment_delta(conn) == Decimal("997.04")
    assert flush()
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    breakers = [e for e in events if e["event"] == "points.experiment.circuit_breaker"]
    assert len(breakers) == 1
    assert breakers[0]["quote_count"] == 38

    # L1 cache must reflect the downgraded price immediately.
    downgraded_key = downgraded[0]["target_key"]
    cached = (await client.get("/v1/quotes", params={
        "user_id": "github:1", "target_keys": downgraded_key,
    })).raise_for_status().json()["quotes"][0]
    assert cached["cache_hit"] is True
    assert cached["quoted_score"] == 14.0
    assert cached["reward_tier"] == "STANDARD"


async def test_browse_to_claim_promotion_applies_min_price_guard_and_updates_l1_cache(api):
    client, pool = api
    await pool.execute("""
        UPDATE pm_points.pools SET available_balance=6500, refill_per_hour=0
        WHERE pool_id='solve_pool'
    """)
    # Browse at T=0 when theta=1.5 -> normal score = 8.24.
    browsed = await quote(client, "drop-node", lease_confirmed=False)
    assert browsed["quoted_score"] == 8.24
    assert browsed["reward_tier"] == "BOOSTED"

    # Simulate T=2h50m (only 10m left before original browse expires) and pool drained to theta=0.4.
    await pool.execute("""
        UPDATE pm_points.score_quotes
        SET locked_at = clock_timestamp() - interval '2 hours 50 minutes',
            expires_at = clock_timestamp() + interval '10 minutes'
        WHERE quote_id = $1
    """, browsed["quote_id"])
    await pool.execute("""
        UPDATE pm_points.pools SET available_balance=0, refill_per_hour=0
        WHERE pool_id='solve_pool'
    """)

    before_promote = await pool.fetchval("SELECT clock_timestamp()")
    promoted = await quote(client, "drop-node", lease_confirmed=True)
    assert promoted["quote_id"] == browsed["quote_id"]
    # Anti-call-option guard: drops to min(8.24, 2.20) = 2.20.
    assert promoted["quoted_score"] == 2.20
    assert promoted["reward_tier"] == "STANDARD"
    # Fresh 3h expiry from leased_at (well beyond old +10m expiry).
    new_expires = datetime.fromisoformat(promoted["expires_at"])
    assert timedelta(hours=2, minutes=59) <= (new_expires - before_promote) <= timedelta(hours=3, minutes=1)

    # L1 cache must return the updated quoted_score and expires_at.
    cached = (await client.get("/v1/quotes", params={
        "user_id": "github:1", "target_keys": "node:task:drop-node",
    })).raise_for_status().json()["quotes"][0]
    assert cached["cache_hit"] is True
    assert cached["quoted_score"] == 2.20
    assert cached["expires_at"] == promoted["expires_at"]

    # Reverse direction: browse at theta=0.4 (2.20), claim at theta=1.5 (8.24) -> keeps min=2.20!
    browsed_low = await quote(client, "rise-node", lease_confirmed=False)
    assert browsed_low["quoted_score"] == 2.20
    await pool.execute("""
        UPDATE pm_points.score_quotes
        SET locked_at = clock_timestamp() - interval '2 hours 50 minutes',
            expires_at = clock_timestamp() + interval '10 minutes'
        WHERE quote_id = $1
    """, browsed_low["quote_id"])
    await pool.execute("""
        UPDATE pm_points.pools SET available_balance=6500, refill_per_hour=0
        WHERE pool_id='solve_pool'
    """)
    before_promote_low = await pool.fetchval("SELECT clock_timestamp()")
    promoted_low = await quote(client, "rise-node", lease_confirmed=True)
    assert promoted_low["quote_id"] == browsed_low["quote_id"]
    assert promoted_low["quoted_score"] == 2.20
    new_low_expires = datetime.fromisoformat(promoted_low["expires_at"])
    assert timedelta(hours=2, minutes=59) <= (new_low_expires - before_promote_low) <= timedelta(hours=3, minutes=1)


async def test_browse_to_claim_promotion_refreshes_3h_window_for_settlement_past_browse_expiry(api):
    client, pool = api
    await pool.execute("""
        UPDATE pm_points.pools SET available_balance=3120, refill_per_hour=0
        WHERE pool_id='solve_pool'
    """)
    browsed = await quote(client, "steady-node", lease_confirmed=False)
    assert browsed["quoted_score"] == 5.49

    # Advance to T=2h50m (10m before original browse expiry).
    await pool.execute("""
        UPDATE pm_points.score_quotes
        SET locked_at = clock_timestamp() - interval '2 hours 50 minutes',
            expires_at = clock_timestamp() + interval '10 minutes'
        WHERE quote_id = $1
    """, browsed["quote_id"])
    promoted = await quote(client, "steady-node", lease_confirmed=True)
    assert promoted["quote_id"] == browsed["quote_id"]
    assert promoted["quoted_score"] == 5.49

    # Advance 15m further (now T=3h05m: 5m past original browse expiry, 2h45m left on leased lock).
    await pool.execute("""
        UPDATE pm_points.score_quotes
        SET locked_at = locked_at - interval '15 minutes',
            leased_at = leased_at - interval '15 minutes',
            expires_at = expires_at - interval '15 minutes'
        WHERE quote_id = $1
    """, browsed["quote_id"])
    award = await post(client, "/v1/claims", proof("steady-node"))
    assert award["granted"] is True
    assert award["decision_code"] == "GRANTED_LOCKED_QUOTE"
    assert award["matched_quote_id"] == browsed["quote_id"]
    assert award["awarded_score"] == 5.49


async def test_unleased_browse_quote_falls_back_gracefully_on_experiment_shortfall(api):
    client, pool = api
    await post(client, "/admin/v1/policy", {
        "active_mode": "legacy_v1",
        "cohorts": [{"members": ["alice", "bob"], "policy": "boost_dynamic_v1"}],
        "pool_adjustments": [{"pool_id": "experiment_pool", "refill_per_hour": 0}],
    })
    # Alice browses without leasing.
    browsed = await quote(
        client, "unleased-exp", difficulty="hard",
        stalled_hours=72, blocked_descendants=5, lease_confirmed=False,
    )
    assert browsed["quoted_score"] == 59.32

    # Bob leases 22 nodes, reserving 997.04 of the 1000 experiment_pool (only 2.96 free < 45.32).
    bob_targets = [
        {
            "target_key": f"node:bob:{idx}",
            "difficulty": "hard",
            "stalled_hours": 72,
            "blocked_descendants": 5,
            "lease_confirmed": True,
        }
        for idx in range(22)
    ]
    await post(client, "/v1/quotes", {
        "user_id": "github:bob", "member_login": "bob", "targets": bob_targets,
    })

    # Alice settles without leasing -> falls back to legacy baseline (14.0), NEVER 429!
    claim = {**proof("unleased-exp"), "difficulty": "hard"}
    reply = await client.post("/v1/claims", json=claim)
    assert reply.status_code == 200
    award = reply.json()
    assert award["granted"] is True
    assert award["decision_code"] == "GRANTED_LEGACY_FALLBACK"
    assert award["awarded_score"] == 14.0
    assert award["matched_quote_id"] == browsed["quote_id"]
    assert await pool.fetchval(
        "SELECT available_balance FROM pm_points.pools WHERE pool_id='experiment_pool'",
    ) == Decimal("1000")


async def test_single_large_browse_batch_and_mixed_batch_do_not_consume_experiment_headroom(api, capsys):
    client, pool = api
    await post(client, "/admin/v1/policy", {
        "active_mode": "legacy_v1",
        "cohorts": [{"members": ["alice", "bob"], "policy": "boost_dynamic_v1"}],
        "pool_adjustments": [{"pool_id": "experiment_pool", "refill_per_hour": 0}],
    })
    assert flush()
    capsys.readouterr()

    # Single 60-target browse batch (60 * 45.32 = 2719.20 > 1000 pool) must NOT
    # decrement in-memory headroom or emit spurious circuit_breaker events.
    browse_targets = [
        {
            "target_key": f"node:browse:{idx:03d}",
            "difficulty": "hard",
            "stalled_hours": 72,
            "blocked_descendants": 5,
            "lease_confirmed": False,
        }
        for idx in range(60)
    ]
    browse_resp = await post(client, "/v1/quotes", {
        "user_id": "github:alice", "member_login": "alice", "targets": browse_targets,
    })
    assert len(browse_resp["quotes"]) == 60
    assert all(q["quoted_score"] == 59.32 for q in browse_resp["quotes"])
    assert flush()
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert not [e for e in events if e.get("event") == "points.experiment.circuit_breaker"]

    # Mixed batch where 30 unleased browse targets sort lexicographically BEFORE
    # 1 leased target must NOT starve the leased target of experiment_pool headroom.
    mixed_targets = [
        {
            "target_key": f"node:mix:aaa_{idx:02d}",
            "difficulty": "hard",
            "stalled_hours": 72,
            "blocked_descendants": 5,
            "lease_confirmed": False,
        }
        for idx in range(30)
    ] + [
        {
            "target_key": "node:mix:zzz_leased",
            "difficulty": "hard",
            "stalled_hours": 72,
            "blocked_descendants": 5,
            "lease_confirmed": True,
        },
    ]
    mixed_resp = await post(client, "/v1/quotes", {
        "user_id": "github:bob", "member_login": "bob", "targets": mixed_targets,
    })
    by_key = {q["target_key"]: q for q in mixed_resp["quotes"]}
    assert by_key["node:mix:zzz_leased"]["quoted_score"] == 59.32
    assert await pool.fetchval(
        "SELECT leased_at IS NOT NULL FROM pm_points.score_quotes WHERE user_id='github:bob' AND target_key='node:mix:zzz_leased'"
    ) is True


async def test_promotion_expiry_race_returns_503_and_updates_pricing_inputs(api, monkeypatch):
    client, pool = api
    # Sparse browse via GET /v1/quotes (default difficulty=normal, stalled_hours=0).
    sparse = (await client.get("/v1/quotes", params={
        "user_id": "github:1", "target_keys": "node:task:promo-inputs",
    })).raise_for_status().json()["quotes"][0]
    assert sparse["quoted_score"] > 0

    # Promote via authoritative POST /v1/quotes with rich signals after a policy change -> updates pricing_inputs & policy_epoch.
    old_epoch = (await client.get("/v1/health")).raise_for_status().json()["policy_epoch"]
    await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"})
    new_epoch = (await client.get("/v1/health")).raise_for_status().json()["policy_epoch"]
    assert new_epoch != old_epoch
    promoted = await quote(
        client, "promo-inputs", difficulty="hard", stalled_hours=48,
        blocked_descendants=3, lease_confirmed=True,
    )
    assert promoted["quote_id"] == sparse["quote_id"]
    row = await pool.fetchrow(
        "SELECT leased_at, policy_epoch, pricing_inputs FROM pm_points.score_quotes WHERE quote_id=$1",
        promoted["quote_id"],
    )
    assert row["leased_at"] is not None
    assert row["policy_epoch"] == new_epoch
    stored_inputs = json.loads(row["pricing_inputs"])
    assert stored_inputs["stalled_hours"] == 48
    assert stored_inputs["blocked_descendants"] == 3

    # Expiry race: browse quote expires right before PROMOTE_QUOTES executes -> MUST return 503, not stale 200!
    raced = await quote(client, "promo-race", lease_confirmed=False)
    from proofmesh_points import quotes as quotes_mod
    real_price_batch = quotes_mod.price_batch

    async def expire_during_promotion(conn, target_data, user_id, **kwargs):
        result = await real_price_batch(conn, target_data, user_id, **kwargs)
        await conn.execute(
            "UPDATE pm_points.score_quotes SET locked_at = clock_timestamp() - interval '3 hours 1 second', expires_at = clock_timestamp() - interval '1 second' WHERE quote_id = $1",
            raced["quote_id"],
        )
        return result

    monkeypatch.setattr(quotes_mod, "price_batch", expire_during_promotion)
    reply = await client.post("/v1/quotes", json={
        "user_id": "github:1", "member_login": "alice",
        "targets": [{"target_key": "node:task:promo-race", "lease_confirmed": True}],
    })
    assert reply.status_code == 503
    detail = reply.json()["detail"]
    assert detail["code"] == "QUOTE_EXPIRED_DURING_PROMOTION"
    assert detail["retryable"] is True
    assert "expired during promotion" in detail["message"].lower()


async def test_unleased_browse_quote_cannot_spend_solve_pool_overdraft_reserve(api):
    client, pool = api
    browsed = await quote(client, "unleased-overdraft", lease_confirmed=False)
    assert browsed["quoted_score"] > 0

    # Drain solve_pool into overdraft (-100, strictly above -975 overdraft_limit).
    await pool.execute(
        "UPDATE pm_points.pools SET available_balance = -100, refill_per_hour = 0 WHERE pool_id = 'solve_pool'"
    )

    # Unleased browse quote MUST NOT consume the -975 overdraft reserve!
    reply = await client.post("/v1/claims", json=proof("unleased-overdraft"))
    assert reply.status_code == 429
    assert reply.headers["retry-after"] == "300"
    assert reply.json()["detail"]["code"] == "RETRYABLE_POOL_SHORTFALL"
    assert reply.json()["detail"]["scope"] == "unquoted_only"
    assert await pool.fetchval(
        "SELECT available_balance FROM pm_points.pools WHERE pool_id = 'solve_pool'"
    ) == Decimal("-100")
    assert await pool.fetchval("SELECT count(*) FROM pm_points.claim_decisions") == 0


async def test_promotion_cross_policy_switch_enforces_current_experiment_funding(api):
    client, pool = api
    await pool.execute(
        "UPDATE pm_points.pools SET available_balance = 6500, refill_per_hour = 0 WHERE pool_id = 'solve_pool'"
    )
    # 1. Global Boost (experiment_delta=0) -> switch to Global Legacy + Alice in Boost cohort with empty experiment_pool.
    browsed_global = await quote(client, "cross-g2c", lease_confirmed=False)
    assert browsed_global["quoted_score"] == 8.24

    await post(client, "/admin/v1/policy", {
        "active_mode": "legacy_v1",
        "cohorts": [{"members": ["alice"], "policy": "boost_dynamic_v1"}],
        "pool_adjustments": [{"pool_id": "experiment_pool", "delta": -1000, "refill_per_hour": 0}],
    })
    promoted_g2c = await quote(client, "cross-g2c", lease_confirmed=True)
    # Must NOT shift 2.24 experiment premium onto solve_pool; empty experiment_pool downgrades to legacy 6.00!
    assert promoted_g2c["quoted_score"] == 6.00
    row = await pool.fetchrow(
        "SELECT policy_id, experiment_delta FROM pm_points.score_quotes WHERE quote_id = $1",
        promoted_g2c["quote_id"],
    )
    assert row["policy_id"] == "legacy_v1" and row["experiment_delta"] == Decimal("0")

    # 2. Reverse direction: Cohort Boost (experiment_delta=2.24) -> switch to Global Boost with empty experiment_pool.
    await post(client, "/admin/v1/policy", {
        "pool_adjustments": [{"pool_id": "experiment_pool", "delta": 1000, "refill_per_hour": 0}],
    })
    browsed_cohort = await quote(client, "cross-c2g", lease_confirmed=False)
    assert browsed_cohort["quoted_score"] == 8.24

    await post(client, "/admin/v1/policy", {
        "active_mode": "boost_dynamic_v1",
        "cohorts": [],
        "pool_adjustments": [{"pool_id": "experiment_pool", "delta": -1000, "refill_per_hour": 0}],
    })
    promoted_c2g = await quote(client, "cross-c2g", lease_confirmed=True)
    # Global Boost has experiment_delta=0; must NOT falsely downgrade to 6.00!
    assert promoted_c2g["quoted_score"] == 8.24
    row2 = await pool.fetchrow(
        "SELECT policy_id, experiment_delta FROM pm_points.score_quotes WHERE quote_id = $1",
        promoted_c2g["quote_id"],
    )
    assert row2["policy_id"] == "boost_dynamic_v1" and row2["experiment_delta"] == Decimal("0")


async def test_l1_caches_only_unleased_browse_for_15s_and_never_caches_confirmed_leases(dsn, monkeypatch):
    from proofmesh_points import quotes as quotes_mod
    from proofmesh_points.quotes_lib.cache import QuoteCache

    now_mono = [1000.0]
    monkeypatch.setattr(quotes_mod, "monotonic", lambda: now_mono[0])

    async with scratch_database(dsn) as scratch, service(scratch) as (app, client):
        # Unleased browse enters L1 with short TTL (<= 15s) to bound multi-worker staleness.
        q_browse = await quote(client, "ttl-browse", lease_confirmed=False)
        assert q_browse["cache_hit"] is False
        assert app.state.quote_cache.get("github:1", "node:task:ttl-browse") is not None
        now_mono[0] += 5.0
        hit_5s = await quote(client, "ttl-browse", lease_confirmed=False)
        assert hit_5s["cache_hit"] is True
        now_mono[0] += 15.0  # total +20s > 15s unleased TTL -> must miss L1 and refresh from PG
        assert app.state.quote_cache.get("github:1", "node:task:ttl-browse") is None
        miss_20s = await quote(client, "ttl-browse", lease_confirmed=False)
        assert miss_20s["quote_id"] == q_browse["quote_id"]

        # Confirmed leased quotes NEVER enter process-local L1; PG is the single source of truth.
        q_leased = await quote(client, "ttl-leased", lease_confirmed=True)
        assert app.state.quote_cache.get("github:1", "node:task:ttl-leased") is None
        now_mono[0] += 120.0
        read_120s = await quote(client, "ttl-leased", lease_confirmed=False)
        assert read_120s["quote_id"] == q_leased["quote_id"]
        assert read_120s["cache_hit"] is True  # PG hit
        assert app.state.quote_cache.get("github:1", "node:task:ttl-leased") is None

        # Promoting an already-cached unleased browse quote evicts the stale browse entry from L1.
        q_promo = await quote(client, "ttl-promote", lease_confirmed=False)
        assert app.state.quote_cache.get("github:1", "node:task:ttl-promote") is not None
        promoted = await quote(client, "ttl-promote", lease_confirmed=True)
        assert promoted["quote_id"] == q_promo["quote_id"]
        assert app.state.quote_cache.get("github:1", "node:task:ttl-promote") is None

        # Direct QuoteCache contract: leased/consumed rows are rejected and evict existing entries.
        c = QuoteCache()
        t0 = 2000.0
        monkeypatch.setattr(quotes_mod, "monotonic", lambda: t0)
        unleased_row = {
            "target_key": "node:t:a", "quote_id": "q1",
            "locked_at": datetime.now(UTC), "leased_at": None, "remaining_seconds": 10800.0,
        }
        c.put("u1", unleased_row, t0)
        assert c.get("u1", "node:t:a") is not None
        c.put("u1", {**unleased_row, "leased_at": datetime.now(UTC)}, t0)
        assert c.get("u1", "node:t:a") is None
        c.put("u1", unleased_row, t0)
        monkeypatch.setattr(quotes_mod, "monotonic", lambda: t0 + 16.0)
        assert c.get("u1", "node:t:a") is None


async def test_delayed_unquoted_theta_uses_post_lock_db_clock(api, monkeypatch):
    client, pool = api
    await pool.execute(
        "UPDATE pm_points.pools SET available_balance = 6500, refill_per_hour = 0 WHERE pool_id = 'solve_pool'"
    )
    from proofmesh_points.claims_lib import adjudication as adj_mod
    db_now = await pool.fetchval("SELECT clock_timestamp()")
    settled_ts = (db_now - timedelta(seconds=119)).timestamp()

    # First call (pre-lock future-skew check) returns db_now (119s elapsed);
    # second call (post-lock pricing check) returns db_now + 3s (122s elapsed -> MUST cap theta <= 1.0!).
    calls = {"n": 0}
    async def advancing_db_now(conn):
        calls["n"] += 1
        return db_now if calls["n"] == 1 else db_now + timedelta(seconds=3)

    monkeypatch.setattr(adj_mod, "database_now", advancing_db_now)
    claim = proof("post-lock-120s", parent_author="alice", settled_at=settled_ts)
    award = await post(client, "/v1/claims", claim)
    assert award["granted"] is True
    # At theta<=1.0, self-split normal proof = 3.39 (NOT 5.09 at theta=1.5!).
    assert award["awarded_score"] == 3.39


async def test_expired_historical_leased_quote_does_not_steal_active_experiment_reservation(api):
    client, pool = api
    await post(client, "/admin/v1/policy", {
        "active_mode": "legacy_v1",
        "cohorts": [{"members": ["alice", "bob"], "policy": "boost_dynamic_v1"}],
        "pool_adjustments": [{"pool_id": "experiment_pool", "delta": -995, "refill_per_hour": 0}],
    })
    # experiment_pool now has 5.00 available. Alice locks a normal quote (score 8.24, baseline 6.00, delta 2.24).
    alice_q = await quote(client, "hist-exp-alice", lease_confirmed=True)
    assert alice_q["quoted_score"] == 8.24
    # Proof settled within Alice's 3h window, but outbox delivery is delayed past expiry.
    settled_ts = (await pool.fetchval("SELECT clock_timestamp()")).timestamp()
    await pool.execute("""
        UPDATE pm_points.score_quotes
        SET locked_at = clock_timestamp() - interval '4 hours',
            leased_at = clock_timestamp() - interval '4 hours',
            expires_at = clock_timestamp() - interval '1 hour'
        WHERE quote_id = $1
    """, alice_q["quote_id"])
    # Move settled_at into Alice's historical valid window (3h ago).
    settled_ts = (await pool.fetchval("SELECT clock_timestamp() - interval '3 hours'")).timestamp()

    # Now Alice's expired quote no longer counts in outstanding_experiment_delta; Bob locks 2 quotes (4.48 of 5.00).
    await post(client, "/v1/quotes", {
        "user_id": "github:bob", "member_login": "bob",
        "targets": [
            {"target_key": "node:task:bob-res-1", "lease_confirmed": True},
            {"target_key": "node:task:bob-res-2", "lease_confirmed": True},
        ],
    })
    # Only 5.00 - 4.48 = 0.52 unreserved in experiment_pool < 2.24 needed by Alice's expired quote!
    # Alice's delayed claim MUST return 429 (preserving her lock AND Bob's active reservation!).
    reply = await client.post("/v1/claims", json=proof("hist-exp-alice", settled_at=settled_ts))
    assert reply.status_code == 429
    assert reply.json()["detail"]["pool_id"] == "experiment_pool"
    assert await pool.fetchval(
        "SELECT available_balance FROM pm_points.pools WHERE pool_id = 'experiment_pool'"
    ) == Decimal("5")


async def test_consumed_quote_rejects_reconfirm_with_409_and_dual_shortfall_emits_cb_and_public_3h_window(api, capsys):
    client, pool = api
    # 1. m-01: Promoted quote exposes 3h window (expires_at - locked_at == 3h) even when browsed 2h earlier!
    browsed = await quote(client, "win-3h", lease_confirmed=False)
    await pool.execute("""
        UPDATE pm_points.score_quotes
        SET locked_at = clock_timestamp() - interval '2 hours',
            expires_at = clock_timestamp() + interval '1 hour'
        WHERE quote_id = $1
    """, browsed["quote_id"])
    promoted = await quote(client, "win-3h", lease_confirmed=True)
    dur = datetime.fromisoformat(promoted["expires_at"]) - datetime.fromisoformat(promoted["locked_at"])
    assert dur == timedelta(hours=3)

    # 2. M-04: After quote is consumed by settlement, lease_confirmed=True MUST return 409 QUOTE_ALREADY_CONSUMED!
    award = await post(client, "/v1/claims", proof("win-3h"))
    assert award["granted"] is True
    reconfirm = await client.post("/v1/quotes", json={
        "user_id": "github:1", "member_login": "alice",
        "targets": [{"target_key": "node:task:win-3h", "lease_confirmed": True}],
    })
    assert reconfirm.status_code == 409
    assert reconfirm.json()["detail"]["code"] == "QUOTE_ALREADY_CONSUMED"

    # 3. m-03: Dual shortfall (unquoted experiment fallback -> solve_pool insufficient) still emits experiment circuit_breaker!
    await post(client, "/admin/v1/policy", {
        "active_mode": "legacy_v1",
        "cohorts": [{"members": ["alice"], "policy": "boost_dynamic_v1"}],
        "pool_adjustments": [
            {"pool_id": "experiment_pool", "delta": -1000, "refill_per_hour": 0},
        ],
    })
    await pool.execute(
        "UPDATE pm_points.pools SET available_balance = -100, refill_per_hour = 0 WHERE pool_id = 'solve_pool'"
    )
    assert flush()
    capsys.readouterr()
    dual = await client.post("/v1/claims", json={**proof("dual-shortfall-node", stalled_hours=72, blocked_descendants=5), "difficulty": "hard"})
    assert dual.status_code == 429
    assert dual.json()["detail"]["pool_id"] == "solve_pool"
    assert flush()
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert any(e.get("event") == "points.experiment.circuit_breaker" for e in events)


async def test_experiment_pool_lock_wait_expiry_race_preserves_bob_reservation_and_retry_after(api):
    client, pool = api
    await post(client, "/admin/v1/policy", {
        "active_mode": "legacy_v1",
        "cohorts": [{"members": ["alice", "bob"], "policy": "boost_dynamic_v1"}],
    })
    await pool.execute("""
        UPDATE pm_points.pools
        SET available_balance = 6500, refill_per_hour = 0
        WHERE pool_id = 'solve_pool'
    """)
    await pool.execute("""
        UPDATE pm_points.pools
        SET available_balance = 2.24, refill_per_hour = 360,
            last_refilled_at = clock_timestamp() + interval '1 hour'
        WHERE pool_id = 'experiment_pool'
    """)

    # Alice locks the entire 2.24 experiment_pool headroom.
    alice_q = await quote(client, "lock-wait-alice", lease_confirmed=True)
    assert alice_q["quoted_score"] == 8.24

    # Give Alice's quote a 2000ms remaining window so she reliably enters settlement
    # while unexpired on busy CI runners, blocks on experiment_pool FOR UPDATE, and expires mid-wait.
    alice_expires_at = await pool.fetchval("""
        UPDATE pm_points.score_quotes
        SET locked_at = clock_timestamp() - interval '3 hours' + interval '2000 milliseconds',
            leased_at = clock_timestamp() - interval '3 hours' + interval '2000 milliseconds',
            expires_at = clock_timestamp() + interval '2000 milliseconds'
        WHERE quote_id = $1
        RETURNING expires_at
    """, alice_q["quote_id"])

    from proofmesh_points.quotes import outstanding_experiment_delta

    async with pool.acquire() as conn_bob:
        async with conn_bob.transaction():
            await conn_bob.execute(
                "SELECT 1 FROM pm_points.pools WHERE pool_id = 'experiment_pool' FOR UPDATE"
            )
            alice_task = asyncio.create_task(
                client.post("/v1/claims", json=proof("lock-wait-alice"))
            )
            async with asyncio.timeout(4.5):
                while await pool.fetchval("""
                    SELECT count(*) FROM pg_stat_activity
                    WHERE datname = current_database() AND wait_event_type = 'Lock'
                """) < 1:
                    await asyncio.sleep(0.01)

            # Confirm Alice reached the PG lock wait BEFORE her quote expired.
            assert await pool.fetchval("SELECT clock_timestamp()") < alice_expires_at

            # Hold the lock across Alice's expiry boundary.
            async with asyncio.timeout(4.5):
                while await pool.fetchval("SELECT clock_timestamp()") <= alice_expires_at:
                    await asyncio.sleep(0.02)

            # With Alice expired, Bob observes zero active reservations and reserves 2.24.
            assert await outstanding_experiment_delta(conn_bob) == Decimal(0)
            await conn_bob.execute("""
                INSERT INTO pm_points.score_quotes
                    (user_id, target_key, policy_epoch, policy_id, quote_id, quoted_score,
                     legacy_baseline, experiment_delta, reward_tier, locked_at, expires_at, leased_at)
                VALUES (
                    'github:bob', 'node:task:bob-lock-race', 'initial', 'boost_dynamic_v1',
                    'qt_bob_lock_race', 8.24, 6.00, 2.24, 'BOOSTED',
                    clock_timestamp(), clock_timestamp() + interval '3 hours', clock_timestamp()
                )
            """)

    # After Bob commits and releases experiment_pool FOR UPDATE, Alice resumes.
    # Alice MUST NOT steal Bob's active 2.24 reservation and must get accurate Retry-After (23s, not 5s).
    alice_reply = await alice_task
    assert alice_reply.status_code == 429
    detail = alice_reply.json()["detail"]
    assert detail["code"] == "RETRYABLE_POOL_SHORTFALL"
    assert detail["pool_id"] == "experiment_pool"
    assert alice_reply.headers["retry-after"] == "23"
    assert await pool.fetchval(
        "SELECT available_balance FROM pm_points.pools WHERE pool_id = 'experiment_pool'"
    ) == Decimal("2.24")
    assert await pool.fetchval(
        "SELECT consumed_at IS NULL FROM pm_points.score_quotes WHERE quote_id = $1",
        alice_q["quote_id"],
    ) is True
    assert await pool.fetchval("SELECT count(*) FROM pm_points.claim_decisions") == 0

    # Bob's preserved reservation settles cleanly for the full 8.24.
    bob_claim = {
        **proof("bob-lock-race"),
        "idempotency_key": "host:bob-lock-race",
        "user_id": "github:bob",
        "member_login": "bob",
    }
    bob_award = await post(client, "/v1/claims", bob_claim)
    assert bob_award["granted"] is True
    assert bob_award["decision_code"] == "GRANTED_LOCKED_QUOTE"
    assert bob_award["matched_quote_id"] == "qt_bob_lock_race"
    assert bob_award["awarded_score"] == 8.24
    assert await pool.fetchval(
        "SELECT available_balance FROM pm_points.pools WHERE pool_id = 'experiment_pool'"
    ) == Decimal("0")


async def test_archived_score_quote_history_leased_quote_preserves_active_reservation_and_retry_after(dsn):
    async with scratch_database(dsn) as scratch:
        async with service(scratch) as (app, client):
            pool = app.state.pool
            await post(client, "/admin/v1/policy", {
                "active_mode": "legacy_v1",
                "cohorts": [{"members": ["alice", "bob"], "policy": "boost_dynamic_v1"}],
            })
            await pool.execute("""
                UPDATE pm_points.pools
                SET available_balance = 6500, refill_per_hour = 0
                WHERE pool_id = 'solve_pool'
            """)
            await pool.execute("""
                UPDATE pm_points.pools
                SET available_balance = 5.00, refill_per_hour = 360,
                    last_refilled_at = clock_timestamp() + interval '1 hour'
                WHERE pool_id = 'experiment_pool'
            """)

            # Alice locks a leased quote (delta = 2.24), then it ages past 3h.
            alice_old = await quote(client, "hist-archived-alice", lease_confirmed=True)
            assert alice_old["quoted_score"] == 8.24
            await pool.execute("""
                UPDATE pm_points.score_quotes
                SET locked_at = clock_timestamp() - interval '4 hours',
                    leased_at = clock_timestamp() - interval '4 hours',
                    expires_at = clock_timestamp() - interval '1 hour'
                WHERE quote_id = $1
            """, alice_old["quote_id"])

        # Restarted/cold worker renews the expired quote, archiving alice_old into score_quote_history.
        async with service(scratch) as (app, client):
            pool = app.state.pool
            renewed = await quote(client, "hist-archived-alice", lease_confirmed=False)
            assert renewed["quote_id"] != alice_old["quote_id"]
            assert await pool.fetchval("""
                SELECT leased_at IS NOT NULL AND consumed_at IS NULL
                FROM pm_points.score_quote_history
                WHERE quote_id = $1
            """, alice_old["quote_id"]) is True

            # Bob reserves 4.48 of 5.00 (leaving 0.52 free < 2.24 needed by Alice's archived quote).
            await post(client, "/v1/quotes", {
                "user_id": "github:bob", "member_login": "bob",
                "targets": [
                    {"target_key": "node:task:bob-arch-1", "lease_confirmed": True},
                    {"target_key": "node:task:bob-arch-2", "lease_confirmed": True},
                ],
            })

            # Alice settles with settled_at inside the archived score_quote_history window.
            settled_ts = (await pool.fetchval("SELECT clock_timestamp() - interval '3 hours'")).timestamp()
            delayed_claim = proof("hist-archived-alice", settled_at=settled_ts)
            reply = await client.post("/v1/claims", json=delayed_claim)
            assert reply.status_code == 429
            assert reply.json()["detail"]["pool_id"] == "experiment_pool"
            # Deficit is 2.24 - (5.00 - 4.48) = 1.72 -> ceil(1.72 / 360 * 3600) = 18s (not 5s!).
            assert reply.headers["retry-after"] == "18"
            assert await pool.fetchval(
                "SELECT available_balance FROM pm_points.pools WHERE pool_id = 'experiment_pool'"
            ) == Decimal("5")
            assert await pool.fetchval(
                "SELECT consumed_at IS NULL FROM pm_points.score_quote_history WHERE quote_id = $1",
                alice_old["quote_id"],
            ) is True

            # Top up exact deficit (1.72 -> balance 6.72, free 2.24) and retry the same claim.
            await pool.execute("""
                UPDATE pm_points.pools
                SET available_balance = 6.72
                WHERE pool_id = 'experiment_pool'
            """)
            award = await post(client, "/v1/claims", delayed_claim)
            assert award["granted"] is True
            assert award["decision_code"] == "GRANTED_LOCKED_QUOTE"
            assert award["matched_quote_id"] == alice_old["quote_id"]
            assert award["awarded_score"] == 8.24
            assert await pool.fetchval(
                "SELECT consumed_at IS NOT NULL FROM pm_points.score_quote_history WHERE quote_id = $1",
                alice_old["quote_id"],
            ) is True
            assert await pool.fetchval(
                "SELECT available_balance FROM pm_points.pools WHERE pool_id = 'experiment_pool'"
            ) == Decimal("4.48")


async def test_consumed_quote_evicts_l1_cache_excludes_from_browse_and_never_renews_expired(dsn):
    async with scratch_database(dsn) as scratch:
        async with service(scratch) as (app1, worker1), service(scratch) as (app2, worker2):
            pool = app1.state.pool
            live_epoch = (await worker1.get("/v1/health")).raise_for_status().json()["policy_epoch"]

            # 1. Same-worker browse after consume: leased quote cached in worker1 L1 -> settled -> evicted & omitted.
            q1 = await quote(worker1, "consumed-same", lease_confirmed=True)
            warm1 = await quote(worker1, "consumed-same", lease_confirmed=False)
            assert warm1["cache_hit"] is True and warm1["quote_id"] == q1["quote_id"]

            award1 = await post(worker1, "/v1/claims", proof("consumed-same"))
            assert award1["granted"] is True and award1["matched_quote_id"] == q1["quote_id"]

            same_post = await post(worker1, "/v1/quotes", {
                "user_id": "github:1", "member_login": "alice",
                "targets": [{"target_key": "node:task:consumed-same", "lease_confirmed": False}],
            })
            assert same_post["quotes"] == []
            assert same_post["policy_epoch"] == live_epoch
            same_get = (await worker1.get("/v1/quotes", params={
                "user_id": "github:1", "target_keys": "node:task:consumed-same",
            })).raise_for_status().json()
            assert same_get["quotes"] == []
            assert same_get["policy_epoch"] == live_epoch
            assert app1.state.quote_cache.get("github:1", "node:task:consumed-same") is None

            # Mixed browse omits consumed target and still quotes fresh sibling.
            mixed = await post(worker1, "/v1/quotes", {
                "user_id": "github:1", "member_login": "alice",
                "targets": [
                    {"target_key": "node:task:consumed-same", "lease_confirmed": False},
                    {"target_key": "node:task:fresh-sibling", "lease_confirmed": False},
                ],
            })
            assert [q["target_key"] for q in mixed["quotes"]] == ["node:task:fresh-sibling"]

            # 2. Cold-worker browse after consume: worker2 never cached q1 -> queries PG -> omits consumed quote.
            cold_post = await post(worker2, "/v1/quotes", {
                "user_id": "github:1", "member_login": "alice",
                "targets": [{"target_key": "node:task:consumed-same", "lease_confirmed": False}],
            })
            assert cold_post["quotes"] == []
            assert cold_post["policy_epoch"] == live_epoch
            assert app2.state.quote_cache.get("github:1", "node:task:consumed-same") is None

            # 3. Multi-worker confirmed lease: worker2 leases q2 (never cached in L1),
            #    worker1 settles it -> worker2 IMMEDIATELY omits q2 on browse WITHOUT needing a 409 first!
            q2 = await quote(worker2, "consumed-multi-leased", lease_confirmed=True)
            assert app2.state.quote_cache.get("github:1", "node:task:consumed-multi-leased") is None
            read2 = await quote(worker2, "consumed-multi-leased", lease_confirmed=False)
            assert read2["cache_hit"] is True and read2["quote_id"] == q2["quote_id"]
            assert app2.state.quote_cache.get("github:1", "node:task:consumed-multi-leased") is None

            award2 = await post(worker1, "/v1/claims", proof("consumed-multi-leased"))
            assert award2["granted"] is True and award2["matched_quote_id"] == q2["quote_id"]

            immediate_browse = await post(worker2, "/v1/quotes", {
                "user_id": "github:1", "member_login": "alice",
                "targets": [{"target_key": "node:task:consumed-multi-leased", "lease_confirmed": False}],
            })
            assert immediate_browse["quotes"] == []
            assert immediate_browse["policy_epoch"] == live_epoch

            reconfirm = await worker2.post("/v1/quotes", json={
                "user_id": "github:1", "member_login": "alice",
                "targets": [{"target_key": "node:task:consumed-multi-leased", "lease_confirmed": True}],
            })
            assert reconfirm.status_code == 409
            assert reconfirm.json()["detail"]["code"] == "QUOTE_ALREADY_CONSUMED"
            assert app2.state.quote_cache.get("github:1", "node:task:consumed-multi-leased") is None

            # 3b. Warm second-worker unleased browse 409 cache eviction: worker2 caches unleased q3
            #     within 15s L1 TTL, worker1 settles it, worker2 lease_confirmed=True hits 409 and evicts L1.
            q3 = await quote(worker2, "consumed-409-browse", lease_confirmed=False)
            assert app2.state.quote_cache.get("github:1", "node:task:consumed-409-browse") is not None
            award3 = await post(worker1, "/v1/claims", proof("consumed-409-browse"))
            assert award3["granted"] is True and award3["matched_quote_id"] == q3["quote_id"]
            reconfirm3 = await worker2.post("/v1/quotes", json={
                "user_id": "github:1", "member_login": "alice",
                "targets": [{"target_key": "node:task:consumed-409-browse", "lease_confirmed": True}],
            })
            assert reconfirm3.status_code == 409
            assert reconfirm3.json()["detail"]["code"] == "QUOTE_ALREADY_CONSUMED"
            assert app2.state.quote_cache.get("github:1", "node:task:consumed-409-browse") is None
            after_409_browse = await post(worker2, "/v1/quotes", {
                "user_id": "github:1", "member_login": "alice",
                "targets": [{"target_key": "node:task:consumed-409-browse", "lease_confirmed": False}],
            })
            assert after_409_browse["quotes"] == []

            # 4. Expired + consumed row MUST NOT silently renew into a fresh unconsumed quote!
            await pool.execute("""
                UPDATE pm_points.score_quotes
                SET locked_at = clock_timestamp() - interval '4 hours',
                    leased_at = clock_timestamp() - interval '4 hours',
                    expires_at = clock_timestamp() - interval '1 hour'
                WHERE quote_id = $1
            """, q1["quote_id"])

            expired_browse = await post(worker2, "/v1/quotes", {
                "user_id": "github:1", "member_login": "alice",
                "targets": [{"target_key": "node:task:consumed-same", "lease_confirmed": False}],
            })
            assert expired_browse["quotes"] == []

            expired_confirm = await worker2.post("/v1/quotes", json={
                "user_id": "github:1", "member_login": "alice",
                "targets": [{"target_key": "node:task:consumed-same", "lease_confirmed": True}],
            })
            assert expired_confirm.status_code == 409
            assert expired_confirm.json()["detail"]["code"] == "QUOTE_ALREADY_CONSUMED"

            stored = await pool.fetchrow("""
                SELECT quote_id, consumed_at FROM pm_points.score_quotes
                WHERE user_id = 'github:1' AND target_key = 'node:task:consumed-same'
            """)
            assert stored["quote_id"] == q1["quote_id"]
            assert stored["consumed_at"] is not None
            assert await pool.fetchval("""
                SELECT count(*) FROM pm_points.score_quote_history
                WHERE user_id = 'github:1' AND target_key = 'node:task:consumed-same'
            """) == 0

            # 5. Decomposition consumed quote (decomp:...) is also evicted on settlement.
            decomp_q = (await post(worker1, "/v1/quotes", {
                "user_id": "github:1", "member_login": "alice",
                "targets": [{"target_key": "decomp:task:consumed-decomp"}],
            }))["quotes"][0]
            decomp_claim = {
                "idempotency_key": "host:decomp:consumed-decomp",
                "user_id": "github:1", "member_login": "alice",
                "target_key": "node:task:consumed-decomp", "claim_type": "DECOMP_ACCEPTED",
                "evidence": {
                    "task_id": "task", "node_id": "consumed-decomp",
                    "verifier_verdict": "ACCEPTED",
                    "sibling_statements": ["left", "right"], "verified_leaf": False,
                },
            }
            decomp_award = await post(worker1, "/v1/claims", decomp_claim)
            assert decomp_award["granted"] is True
            assert decomp_award["matched_quote_id"] == decomp_q["quote_id"]
            assert app1.state.quote_cache.get("github:1", "decomp:task:consumed-decomp") is None
            decomp_after = await post(worker1, "/v1/quotes", {
                "user_id": "github:1", "member_login": "alice",
                "targets": [{"target_key": "decomp:task:consumed-decomp"}],
            })
            assert decomp_after["quotes"] == []


async def test_mixed_batch_policy_epoch_reports_latest_effective_quote_epoch(api):
    client, pool = api
    epoch1 = (await client.get("/v1/health")).raise_for_status().json()["policy_epoch"]
    first = await quote(client, "mix-epoch-old", lease_confirmed=True)

    await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"})
    epoch2 = (await client.get("/v1/health")).raise_for_status().json()["policy_epoch"]
    assert epoch2 != epoch1

    mixed = await post(client, "/v1/quotes", {
        "user_id": "github:1", "member_login": "alice",
        "targets": [
            {"target_key": "node:task:mix-epoch-old", "lease_confirmed": False},
            {"target_key": "node:task:mix-epoch-new", "lease_confirmed": False},
        ],
    })
    assert mixed["policy_epoch"] == epoch2
    assert [q["target_key"] for q in mixed["quotes"]] == [
        "node:task:mix-epoch-old", "node:task:mix-epoch-new",
    ]
    assert all(
        set(q) == {
            "target_key", "quote_id", "quoted_score", "reward_tier", "reward_badge",
            "locked_at", "expires_at", "cache_hit",
        }
        for q in mixed["quotes"]
    )
    stored_epochs = dict(await pool.fetch("""
        SELECT target_key, policy_epoch FROM pm_points.score_quotes
        WHERE user_id = 'github:1' AND target_key = ANY($1::text[])
    """, ["node:task:mix-epoch-old", "node:task:mix-epoch-new"]))
    assert stored_epochs == {
        "node:task:mix-epoch-old": epoch1,
        "node:task:mix-epoch-new": epoch2,
    }
    assert first["quote_id"] == mixed["quotes"][0]["quote_id"]


async def test_single_worker_post_commit_cache_put_cannot_resurrect_consumed_quote(dsn):
    async with scratch_database(dsn) as scratch, service(scratch) as (app, client):
        real_pool = app.state.pool
        interleave_armed = False
        claim_settled = False

        class PostCommitHookAcquire:
            def __init__(self, inner):
                self._inner = inner

            async def __aenter__(self):
                return await self._inner.__aenter__()

            async def __aexit__(self, exc_type, exc, tb):
                nonlocal interleave_armed, claim_settled
                result = await self._inner.__aexit__(exc_type, exc, tb)
                if interleave_armed and exc_type is None:
                    # PG transaction just committed and connection is released;
                    # run settlement on the SAME worker BEFORE load_quotes calls cache.put().
                    interleave_armed = False
                    award = await post(client, "/v1/claims", proof("resurrect-race"))
                    assert award["granted"] is True
                    claim_settled = True
                return result

        class HookedPool:
            def acquire(self, *args, **kwargs):
                return PostCommitHookAcquire(real_pool.acquire(*args, **kwargs))

            def __getattr__(self, name):
                return getattr(real_pool, name)

        app.state.pool = HookedPool()
        try:
            interleave_armed = True
            browsed = await quote(client, "resurrect-race", lease_confirmed=False)
            assert browsed["quoted_score"] > 0
            assert claim_settled is True
        finally:
            app.state.pool = real_pool

        # The stale pre-consumption row MUST NOT have been inserted into L1!
        assert app.state.quote_cache.get("github:1", "node:task:resurrect-race") is None
        after = await post(client, "/v1/quotes", {
            "user_id": "github:1", "member_login": "alice",
            "targets": [{"target_key": "node:task:resurrect-race", "lease_confirmed": False}],
        })
        assert after["quotes"] == []


async def test_decomp_accepted_cohort_quote_shortfall_returns_429_never_buries_zero_award(api):
    client, pool = api
    await post(client, "/admin/v1/policy", {
        "active_mode": "legacy_v1",
        "cohorts": [{"members": ["alice"], "policy": "boost_dynamic_v1"}],
        "pool_adjustments": [{"pool_id": "experiment_pool", "refill_per_hour": 0}],
    })
    await pool.execute(
        "UPDATE pm_points.pools SET available_balance = 6500, refill_per_hour = 0 WHERE pool_id = 'solve_pool'"
    )

    from proofmesh_points.quotes import outstanding_experiment_delta

    # Case A: Leased decomposition quote (lease_confirmed=True) sets leased_at, reserves delta, and retries via 429.
    leased_q = (await post(client, "/v1/quotes", {
        "user_id": "alice", "member_login": "alice",
        "targets": [{"target_key": "decomp:t:leased-decomp", "lease_confirmed": True}],
    }))["quotes"][0]
    assert leased_q["quoted_score"] == 1.65
    assert await pool.fetchval(
        "SELECT leased_at IS NOT NULL FROM pm_points.score_quotes WHERE quote_id = $1",
        leased_q["quote_id"],
    ) is True
    async with pool.acquire() as conn:
        assert await outstanding_experiment_delta(conn) == Decimal("1.65")

    await pool.execute(
        "UPDATE pm_points.pools SET available_balance = 0 WHERE pool_id = 'experiment_pool'"
    )
    leased_claim = {
        **decomposition("decomp-leased-shortfall"),
        "target_key": "node:t:leased-decomp",
        "evidence": {
            "task_id": "t", "node_id": "leased-decomp", "verifier_verdict": "ACCEPTED",
            "sibling_statements": ["left", "right"], "verified_leaf": False,
        },
    }
    shortfall_a = await client.post("/v1/claims", json=leased_claim)
    assert shortfall_a.status_code == 429
    assert shortfall_a.json()["detail"]["code"] == "RETRYABLE_POOL_SHORTFALL"
    assert shortfall_a.json()["detail"]["pool_id"] == "experiment_pool"
    assert await pool.fetchval("SELECT count(*) FROM pm_points.claim_decisions") == 0

    await pool.execute(
        "UPDATE pm_points.pools SET available_balance = 100 WHERE pool_id = 'experiment_pool'"
    )
    paid_a = await post(client, "/v1/claims", leased_claim)
    assert paid_a["granted"] is True
    assert paid_a["awarded_score"] == 1.65
    assert paid_a["matched_quote_id"] == leased_q["quote_id"]

    # Case B: Unleased decomposition quote matching a positive cohort quote MUST ALSO 429 on experiment shortfall,
    # never burying the claim permanently as HTTP 200 REJECTED_ZERO_AWARD!
    unleased_q = (await post(client, "/v1/quotes", {
        "user_id": "alice", "member_login": "alice",
        "targets": [{"target_key": "decomp:t:unleased-decomp", "lease_confirmed": False}],
    }))["quotes"][0]
    assert unleased_q["quoted_score"] == 1.65

    await pool.execute(
        "UPDATE pm_points.pools SET available_balance = 0 WHERE pool_id = 'experiment_pool'"
    )
    unleased_claim = {
        **decomposition("decomp-unleased-shortfall"),
        "target_key": "node:t:unleased-decomp",
        "evidence": {
            "task_id": "t", "node_id": "unleased-decomp", "verifier_verdict": "ACCEPTED",
            "sibling_statements": ["left", "right"], "verified_leaf": False,
        },
    }
    shortfall_b = await client.post("/v1/claims", json=unleased_claim)
    assert shortfall_b.status_code == 429
    assert shortfall_b.json()["detail"]["code"] == "RETRYABLE_POOL_SHORTFALL"
    assert shortfall_b.json()["detail"]["pool_id"] == "experiment_pool"
    assert await pool.fetchval("SELECT count(*) FROM pm_points.claim_decisions") == 1

    await pool.execute(
        "UPDATE pm_points.pools SET available_balance = 100 WHERE pool_id = 'experiment_pool'"
    )
    paid_b = await post(client, "/v1/claims", unleased_claim)
    assert paid_b["granted"] is True
    assert paid_b["awarded_score"] == 1.65
    assert paid_b["matched_quote_id"] == unleased_q["quote_id"]

    # Case C: Promoting a legacy decomp browse quote cannot inject verified_leaf=True to turn it into a share.
    await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1", "cohorts": []})
    browsed_legacy = (await post(client, "/v1/quotes", {
        "user_id": "alice", "member_login": "alice",
        "targets": [{"target_key": "decomp:t:promo-legacy", "lease_confirmed": False}],
    }))["quotes"][0]
    assert browsed_legacy["quoted_score"] == 0
    promoted_legacy = (await post(client, "/v1/quotes", {
        "user_id": "alice", "member_login": "alice",
        "targets": [{
            "target_key": "decomp:t:promo-legacy",
            "lease_confirmed": True,
            "verified_leaf": True,
            "source_leaf": "child",
        }],
    }))["quotes"][0]
    assert promoted_legacy["quoted_score"] == 0


async def test_historical_quote_settlement_consumes_replacement_quote_and_blocks_reconfirm(dsn):
    async with scratch_database(dsn) as scratch, service(scratch) as (app, client):
        pool = app.state.pool
        old_q = await quote(client, "hist-consume", lease_confirmed=True)
        await pool.execute("""
            UPDATE pm_points.score_quotes
            SET locked_at = clock_timestamp() - interval '4 hours',
                leased_at = clock_timestamp() - interval '4 hours',
                expires_at = clock_timestamp() - interval '1 hour'
            WHERE quote_id = $1
        """, old_q["quote_id"])

        # Renewing archives old_q into score_quote_history and inserts a fresh unconsumed replacement in score_quotes.
        replacement_q = await quote(client, "hist-consume", lease_confirmed=False)
        assert replacement_q["quote_id"] != old_q["quote_id"]
        assert app.state.quote_cache.get("github:1", "node:task:hist-consume") is not None

        # Delayed settlement matches old_q in score_quote_history.
        settled_ts = (await pool.fetchval("SELECT clock_timestamp() - interval '3 hours'")).timestamp()
        award = await post(client, "/v1/claims", proof("hist-consume", settled_at=settled_ts))
        assert award["granted"] is True
        assert award["matched_quote_id"] == old_q["quote_id"]

        # Replacement row in score_quotes MUST ALSO be marked consumed and evicted from L1!
        assert app.state.quote_cache.get("github:1", "node:task:hist-consume") is None
        assert await pool.fetchval(
            "SELECT consumed_at IS NOT NULL FROM pm_points.score_quote_history WHERE quote_id = $1",
            old_q["quote_id"],
        ) is True
        assert await pool.fetchval(
            "SELECT consumed_at IS NOT NULL FROM pm_points.score_quotes WHERE quote_id = $1",
            replacement_q["quote_id"],
        ) is True

        browse_post = await post(client, "/v1/quotes", {
            "user_id": "github:1", "member_login": "alice",
            "targets": [{"target_key": "node:task:hist-consume", "lease_confirmed": False}],
        })
        assert browse_post["quotes"] == []

        browse_get = (await client.get("/v1/quotes", params={
            "user_id": "github:1", "target_keys": "node:task:hist-consume",
        })).raise_for_status().json()
        assert browse_get["quotes"] == []

        reconfirm = await client.post("/v1/quotes", json={
            "user_id": "github:1", "member_login": "alice",
            "targets": [{"target_key": "node:task:hist-consume", "lease_confirmed": True}],
        })
        assert reconfirm.status_code == 409
        assert reconfirm.json()["detail"]["code"] == "QUOTE_ALREADY_CONSUMED"


async def test_experiment_shortfall_retry_after_accounts_for_negative_free_headroom_and_emits_single_breaker(api, capsys):
    client, pool = api
    await post(client, "/admin/v1/policy", {
        "active_mode": "legacy_v1",
        "cohorts": [{"members": ["alice", "bob"], "policy": "boost_dynamic_v1"}],
    })
    await pool.execute("""
        UPDATE pm_points.pools SET available_balance = 6500, refill_per_hour = 0
        WHERE pool_id = 'solve_pool'
    """)
    await pool.execute("""
        UPDATE pm_points.pools
        SET available_balance = 100, refill_per_hour = 360,
            last_refilled_at = clock_timestamp() + interval '1 hour'
        WHERE pool_id = 'experiment_pool'
    """)

    # Alice leases a normal quote (score 8.24, baseline 6.00, experiment_delta 2.24).
    alice_q = await quote(client, "neg-free-alice", lease_confirmed=True)
    assert alice_q["quoted_score"] == 8.24

    # Another active leased reservation holds 10.00 of experiment_pool while balance drops to 0.
    await pool.execute("""
        INSERT INTO pm_points.score_quotes
            (user_id, target_key, policy_epoch, policy_id, quote_id, quoted_score,
             legacy_baseline, experiment_delta, reward_tier, locked_at, expires_at, leased_at)
        VALUES (
            'github:bob', 'node:task:bob-res-10', 'initial', 'boost_dynamic_v1',
            'qt_bob_res_10', 16.00, 6.00, 10.00, 'HIGH_BOUNTY',
            clock_timestamp(), clock_timestamp() + interval '3 hours', clock_timestamp()
        )
    """)
    await pool.execute("""
        UPDATE pm_points.pools
        SET available_balance = 0, refill_per_hour = 360,
            last_refilled_at = clock_timestamp() + interval '1 hour'
        WHERE pool_id = 'experiment_pool'
    """)

    assert flush()
    capsys.readouterr()

    reply = await client.post("/v1/claims", json=proof("neg-free-alice"))
    assert reply.status_code == 429
    # free_experiment = 0 - 10.00 = -10.00 -> deficit = 2.24 - (-10.00) = 12.24.
    # At 360/hr (0.10/s), ceil(12.24 / 360 * 3600) = ceil(122.4) = 123s (NOT 23s!).
    assert reply.headers["retry-after"] == "123"
    detail = reply.json()["detail"]
    assert detail["pool_id"] == "experiment_pool"
    assert detail["retry_after_secs"] == 123

    assert flush()
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    breakers = [e for e in events if e.get("event") == "points.experiment.circuit_breaker"]
    assert len(breakers) == 1


async def test_unleased_browse_settlement_enforces_anti_call_option_and_live_funding_attribution(api):
    client, pool = api
    await pool.execute("""
        UPDATE pm_points.pools SET available_balance = 6500, refill_per_hour = 0
        WHERE pool_id = 'solve_pool'
    """)

    # 1. Pool drop: browse at theta=1.5 (8.24), pool drops to balance=50 (theta=0.4096 -> 2.25).
    #    Direct unleased settlement MUST cap at min(8.24, 2.25) = 2.25 (matching promoted lease!).
    browsed_drop = await quote(client, "unleased-drop", lease_confirmed=False)
    assert browsed_drop["quoted_score"] == 8.24
    await pool.execute("""
        UPDATE pm_points.pools SET available_balance = 50, refill_per_hour = 0
        WHERE pool_id = 'solve_pool'
    """)
    promoted_peer = await quote(client, "leased-drop-peer", lease_confirmed=True)
    assert promoted_peer["quoted_score"] == 2.25
    award_drop = await post(client, "/v1/claims", proof("unleased-drop"))
    assert award_drop["granted"] is True
    assert award_drop["matched_quote_id"] == browsed_drop["quote_id"]
    assert award_drop["awarded_score"] == promoted_peer["quoted_score"] == 2.25

    # 2. Pool rise: browse at balance=50 (2.25), pool refills to theta=1.5 (8.24).
    #    Direct unleased settlement stays capped at min(2.25, 8.24) = 2.25.
    browsed_rise = await quote(client, "unleased-rise", lease_confirmed=False)
    assert browsed_rise["quoted_score"] == 2.25
    await pool.execute("""
        UPDATE pm_points.pools SET available_balance = 6500, refill_per_hour = 0
        WHERE pool_id = 'solve_pool'
    """)
    award_rise = await post(client, "/v1/claims", proof("unleased-rise"))
    assert award_rise["granted"] is True
    assert award_rise["matched_quote_id"] == browsed_rise["quote_id"]
    assert award_rise["awarded_score"] == 2.25

    # 3. Cross-policy switch (Global Boost -> Legacy + Boost cohort with empty experiment_pool):
    #    Unleased browse quote follows live funding attribution (B-01), falling back to legacy 6.00
    #    instead of charging the 2.24 experiment premium to solve_pool!
    browsed_cross = await quote(client, "unleased-cross", lease_confirmed=False)
    assert browsed_cross["quoted_score"] == 8.24
    await post(client, "/admin/v1/policy", {
        "active_mode": "legacy_v1",
        "cohorts": [{"members": ["alice"], "policy": "boost_dynamic_v1"}],
        "pool_adjustments": [{"pool_id": "experiment_pool", "delta": -1000, "refill_per_hour": 0}],
    })
    solve_before = await pool.fetchval(
        "SELECT available_balance FROM pm_points.pools WHERE pool_id = 'solve_pool'"
    )
    award_cross = await post(client, "/v1/claims", proof("unleased-cross"))
    assert award_cross["granted"] is True
    assert award_cross["decision_code"] == "GRANTED_LEGACY_FALLBACK"
    assert award_cross["matched_quote_id"] == browsed_cross["quote_id"]
    assert award_cross["awarded_score"] == 6.00
    assert await pool.fetchval(
        "SELECT available_balance FROM pm_points.pools WHERE pool_id = 'solve_pool'"
    ) == solve_before - Decimal("6.00")
    assert await pool.fetchval(
        "SELECT available_balance FROM pm_points.pools WHERE pool_id = 'experiment_pool'"
    ) == Decimal("0")


async def test_claim_replay_on_warm_worker_evicts_l1_quote_cache(dsn):
    async with scratch_database(dsn) as scratch:
        async with service(scratch) as (app1, worker1), service(scratch) as (app2, worker2):
            # 1. PROOF_SOLVED replay on warm worker2 evicts worker2's stale unleased L1 entry.
            proof_q = await quote(worker2, "replay-evict-proof", lease_confirmed=False)
            assert app2.state.quote_cache.get("github:1", "node:task:replay-evict-proof") is not None

            proof_body = proof("replay-evict-proof")
            award1 = await post(worker1, "/v1/claims", proof_body)
            assert award1["granted"] is True and award1["matched_quote_id"] == proof_q["quote_id"]
            assert app2.state.quote_cache.get("github:1", "node:task:replay-evict-proof") is not None

            replayed1 = await post(worker2, "/v1/claims", proof_body)
            assert replayed1 == award1
            assert app2.state.quote_cache.get("github:1", "node:task:replay-evict-proof") is None
            browse1 = await post(worker2, "/v1/quotes", {
                "user_id": "github:1", "member_login": "alice",
                "targets": [{"target_key": "node:task:replay-evict-proof", "lease_confirmed": False}],
            })
            assert browse1["quotes"] == []

            # 2. DECOMP_ACCEPTED replay on warm worker2 also evicts decomp:... from L1.
            decomp_q = (await post(worker2, "/v1/quotes", {
                "user_id": "github:1", "member_login": "alice",
                "targets": [{"target_key": "decomp:task:replay-evict-decomp", "lease_confirmed": False}],
            }))["quotes"][0]
            assert app2.state.quote_cache.get("github:1", "decomp:task:replay-evict-decomp") is not None

            decomp_body = {
                "idempotency_key": "host:replay-evict-decomp",
                "user_id": "github:1", "member_login": "alice",
                "target_key": "node:task:replay-evict-decomp", "claim_type": "DECOMP_ACCEPTED",
                "evidence": {
                    "task_id": "task", "node_id": "replay-evict-decomp",
                    "verifier_verdict": "ACCEPTED",
                    "sibling_statements": ["left", "right"], "verified_leaf": False,
                },
            }
            award2 = await post(worker1, "/v1/claims", decomp_body)
            assert award2["granted"] is True and award2["matched_quote_id"] == decomp_q["quote_id"]
            assert app2.state.quote_cache.get("github:1", "decomp:task:replay-evict-decomp") is not None

            replayed2 = await post(worker2, "/v1/claims", decomp_body)
            assert replayed2 == award2
            assert app2.state.quote_cache.get("github:1", "decomp:task:replay-evict-decomp") is None
            browse2 = await post(worker2, "/v1/quotes", {
                "user_id": "github:1", "member_login": "alice",
                "targets": [{"target_key": "decomp:task:replay-evict-decomp", "lease_confirmed": False}],
            })
            assert browse2["quotes"] == []
