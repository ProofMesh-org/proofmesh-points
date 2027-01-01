from datetime import datetime, timezone
from decimal import Decimal
import os
from uuid import uuid4

import pytest

from proofmesh_points.cli import replay
from proofmesh_points.db import connect, migrate
from proofmesh_points.experiments import (
    PolicyConfig, experiment_summary, load_config, metrics, price_features, record_evaluations,
    validate_experiments,
)
from proofmesh_points.strategies import evaluate_batch, legacy_contributions, repeated_template


def test_legacy_contribution_ancestor_shares_skip_templates_and_pruned():
    nodes = [
        dict(node_id="a", status="DECOMPOSED", contributor="other"),
        dict(node_id="b", status="DECOMPOSED", contributor="solver:agent", parent_node_id="a",
             statement="Left"),
        dict(node_id="c", status="DECOMPOSED", contributor="template", parent_node_id="a",
             statement="Right"),
        dict(node_id="d", status="VERIFIED", contributor="solver:model", difficulty="hard",
             parent_node_id="b", statement="A 1"),
        dict(node_id="e", status="VERIFIED", contributor="solver", difficulty="normal",
             parent_node_id="c", statement="A 2"),
        dict(node_id="f", status="OPEN", parent_node_id="c", statement="A 3"),
        dict(node_id="g", status="PRUNED", parent_node_id="c", statement="other"),
    ]
    assert legacy_contributions(nodes) == pytest.approx({"solver": 20.7, "other": 2.0})
    assert repeated_template(["/- abc -/ thm ١", "thm ٢ -- abc"])
    assert evaluate_batch("legacy_v1", [{"difficulty": x} for x in ("chore", "normal", "hard")], 0.4) == [2, 6, 14]


def test_legacy_requires_verified_descendant_while_boost_rewards_acceptance():
    acceptance = {"claim_type": "DECOMP_ACCEPTED"}
    features = [
        acceptance,
        {**acceptance, "verified_leaf": False},
        {**acceptance, "verified_leaf": True},
        {**acceptance, "verified_leaf": True, "source_leaf": "child"},
    ]
    assert evaluate_batch("legacy_v1", features, 1) == [0, 0, 0, Decimal("1.20")]
    boost = evaluate_batch("boost_dynamic_v1", features, 1)
    assert boost[0] > 0 and boost == [boost[0]] * len(features)


def test_boost_and_experiment_routing():
    config = PolicyConfig(
        active_mode="legacy_v1", epoch="test",
        cohorts=({"policy": "boost_dynamic_v1", "members": ["Alice"]},),
        task_slices=({"policy": "boost_dynamic_v1", "task_id": "beta", "node_id": "root"},),
    )
    stalled = {"difficulty": "hard", "stalled_hours": 48, "blocked_descendants": 12}
    normal, outsider, fresh, slice_quote = price_features(config, [
        {**stalled, "member_login": "alice"},
        {**stalled, "member_login": "bob"},
        {"difficulty": "normal", "user_id": "Alice"},
        {**stalled, "task_id": "beta", "node_id": "root"},
    ], 0.6)
    assert normal.experiment_delta == normal.score - 14 > 0
    assert outsider.score == 14 and outsider.experiment_delta == 0
    assert fresh.score == 6 and fresh.experiment_delta == 0
    assert slice_quote.score > 14 and slice_quote.policy == "boost_dynamic_v1"
    assert slice_quote.epoch == "test"
    with pytest.raises(ValueError):
        validate_experiments([], [{"policy": []}], [])


def test_replay_reports_policy_budget_and_metrics():
    now = datetime.now(timezone.utc)
    report = replay([
        {"occurred_at": now, "features": {"difficulty": "hard", "stalled_hours": 36,
                                           "blocked_descendants": 3}},
        {"occurred_at": now, "features": {"difficulty": "chore", "time_to_solve_seconds": 20}},
        {"occurred_at": now, "features": {"claim_type": "VERIFIER_UPTIME_30M",
                                           "healthy_core_hours": 2}, "awarded_score": 2},
    ], "boost_dynamic_v1", capacity=10000, refill_per_hour=100)
    baseline, experimental = (report["policies"][policy] for policy in ("legacy_v1", "boost_dynamic_v1"))
    assert report["events"] == 3
    assert baseline["total_score"] == 18
    assert experimental["total_score"] > 18
    assert experimental["stalled_clearance_hours"] == 36
    assert experimental["healthy_compute_core_hours"] == 2
    assert experimental["healthy_compute_retention_pct"] == 0
    assert 0 < experimental["low_value_drain_pct"] < baseline["low_value_drain_pct"]


@pytest.mark.parametrize("identity,expected", [
    ({"parent_author": "alice:split", "member_login": "ALICE:solve"}, 25),
    ({"parent_author": "bob", "user_id": "bob:solve"}, 25),
    ({"parent_author": "carol", "user_id": "carol:solve", "member_login": "dave"}, 0),
    ({"parent_author": "github:split", "user_id": "github:123"}, 0),
    ({"parent_author": ":worker", "member_login": ":worker"}, 0),
    ({"self_decomposed": True}, 25),
    ({"same_template": True}, 25),
])
def test_replay_low_value_drain_uses_host_members(identity, expected):
    now = datetime.now(timezone.utc)
    report = replay([
        {"occurred_at": now, "features": {"difficulty": "chore", **identity}},
        {"occurred_at": now, "features": {"difficulty": "normal"}},
    ], "legacy_v1", capacity=10000, refill_per_hour=100)
    baseline = report["policies"]["legacy_v1"]
    assert baseline["total_score"] == 8
    assert baseline["low_value_drain_pct"] == expected


@pytest.mark.parametrize("duration,expected", [
    (0, 25), ("180", 25), (180.01, 0), (None, 0), (-1, 0),
    ("unknown", 0), ("NaN", 0), ("Infinity", 0), (False, 0),
])
def test_low_value_drain_requires_a_valid_quick_chore_duration(duration, expected):
    summary = metrics([
        ({"difficulty": "chore", "time_to_solve_seconds": duration}, 2),
        ({"difficulty": "normal", "time_to_solve_seconds": 30}, 6),
    ])
    assert summary["low_value_drain_pct"] == expected


@pytest.mark.asyncio
async def test_shadow_is_durable_isolated_and_idempotent():
    dsn = os.environ.get("POINTS_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("Set POINTS_TEST_DATABASE_URL for PostgreSQL integration tests")
    pool = await connect(dsn, min_size=1, max_size=1)
    try:
        await migrate(pool)
        async with pool.acquire() as conn:
            transaction = conn.transaction()
            await transaction.start()
            try:
                assert (await load_config(conn)).active_mode in {"legacy_v1", "boost_dynamic_v1", "hybrid_blend"}
                config = PolicyConfig(shadow_policies=("hybrid_blend",))
                user = uuid4().hex
                features = {"difficulty": "hard", "target_key": "node:task:test",
                            "blocked_descendants": 5, "stalled_hours": 36}
                pricing, = price_features(config, [features], 1.0)
                args = (conn, "claim", user, features, pricing, user)
                pool_before = await conn.fetchval("SELECT available_balance FROM pm_points.pools WHERE pool_id = 'solve_pool'")
                await record_evaluations(*args, config=config, awarded_score=Decimal("14"))
                shadow = await conn.fetchval("SELECT balance FROM pm_points.experiment_shadow_pools WHERE policy = 'hybrid_blend'")
                await record_evaluations(*args, config=config, awarded_score=Decimal("14"))
                assert shadow == await conn.fetchval("SELECT balance FROM pm_points.experiment_shadow_pools WHERE policy = 'hybrid_blend'")
                assert pool_before == await conn.fetchval("SELECT available_balance FROM pm_points.pools WHERE pool_id = 'solve_pool'")
                rows = await conn.fetch("SELECT policy, awarded_score FROM pm_points.experiment_evaluations WHERE event_key = $1", user)
                assert {row["policy"] for row in rows} == {"actual", "legacy_v1", "hybrid_blend"}
                assert next(row["awarded_score"] for row in rows if row["policy"] == "actual") == 14
                assert (await experiment_summary(conn))["metrics"]["hybrid_blend"]["total_score"] > 14
            finally:
                await transaction.rollback()
    finally:
        await pool.close()


def test_self_solve_uses_case_insensitive_host_members_on_both_sides():
    scores = evaluate_batch("boost_dynamic_v1", [
        {"parent_author": "alice", "member_login": "alice"},
        {"parent_author": "alice:prover-1", "member_login": "alice"},
        {"parent_author": "ALIce:prover-1", "member_login": "Alice:prover-2"},
        {"parent_author": "alice", "user_id": "ALICE:prover-2"},
        {"parent_author": "alice:prover-1", "member_login": "bob:prover-1"},
        {"parent_author": ":prover-1", "member_login": ":prover-2"},
        {"parent_author": "bob:prover-1", "member_login": "alice", "user_id": "bob"},
        {"parent_author": "GitHub:prover-1", "user_id": "github:123456"},
        {"parent_author": "oauth:prover-1", "member_login": " ", "user_id": "OAuth:alice"},
    ], 1.5)
    # 6 * (0.82 + 0.19 * 0.5 - 0.35) * 1.5 = 5.085, rounded half up.
    assert scores == [Decimal("5.09")] * 4 + [Decimal("8.24")] * 5
