"""Offline and PostgreSQL replay of authenticated Host tree receipts."""

import asyncio
import json
from datetime import datetime, timedelta
from decimal import Decimal

import pytest

from proofmesh_points.claims_lib.budgets import Budget
from proofmesh_points.cli import replay
from proofmesh_points.strategies import subtree_contributions
from scripts.verify_staging_invariants import post


def test_low_quotes_are_still_penalized_and_rounded_down():
    budget = Budget("task", [], Decimal("1.20"), penalty=1, reduction_bps=5000)
    assert budget.adjusted(Decimal("0.21")) == Decimal("0.05")
    assert budget.adjusted(Decimal("8.00")) == Decimal("0.30")


def test_offline_null_root_is_rejected():
    with pytest.raises(ValueError):
        subtree_contributions([{"node_id": None}])


def test_replay_uses_remaining_limit_before_reduction_and_penalty():
    # A branch cap alone on historical rows does not tell us the remaining limit.
    old = {"difficulty": "normal", "subtree_cap": 6}
    current = {**old, "claim_type": "DECOMP_ACCEPTED", "subtree_enabled": True, "merged": True,
               "subtree_limit_cents": 87, "reduction_bps": 5000, "low_quality_split_penalty": 1}
    events = [{"occurred_at": "2026-12-01T00:00:00Z", "features": feature} for feature in (old, current)]
    report = replay(events, "legacy_v1", capacity=100, refill_per_hour=0)
    assert report["policies"]["legacy_v1"]["total_score"] == pytest.approx(6 + .21)


def branch(node, count, difficulty="normal"):
    return {"node_id": node, "difficulty": difficulty, "child_count": count}


def receipt(task, *path, author=None, **evidence):
    item = path[-1]
    split = item["child_count"] > 0
    member = author or ("planner" if split else "prover")
    node = item["node_id"]
    return {
        "idempotency_key": f"{task}-{node}",
        "user_id": member, "member_login": member,
        "target_key": f"node:{task}:{node}",
        "claim_type": "DECOMP_ACCEPTED" if split else "PROOF_SOLVED",
        "difficulty": item["difficulty"],
        "evidence": {
            "task_id": task, "node_id": node, "node_version": 1,
            "verifier_verdict": "ACCEPTED" if split else "VERIFIED",
            "subtree_path": path, "merged": split, **evidence,
        },
    }


@pytest.mark.parametrize("fanout", [2, 3, 7, 10, 99])
def test_offline_tree(fanout):
    root = {"node_id": "root", "contributor": "planner", "status": "DECOMPOSED", "merged": True}
    leaves = [{"node_id": str(i), "statement": f"lemma_{i}", "parent_node_id": "root",
               "difficulty": "hard", "status": "VERIFIED", "contributor": "worker"}
              for i in range(fanout)]
    totals = subtree_contributions([root, *leaves])
    assert totals == {"planner": 1.2, "worker": (480 // fanout) * fanout / 100}
    assert sum(totals.values()) <= 6
    assert "planner" not in subtree_contributions([{**root, "merged": False}, *leaves])
    leaves[-1]["status"] = "OPEN"
    assert "planner" not in subtree_contributions([root, *leaves])


@pytest.mark.parametrize("fanout", [2, 10])
@pytest.mark.parametrize("policy", ["legacy_v1", "boost_dynamic_v1", "hybrid_blend"])
async def test_concurrent_tree_caps_and_duplicate_merge(subtree_api, fanout, policy):
    client, pool = subtree_api
    await post(client, "/admin/v1/policy", {"active_mode": policy})
    root = branch("root", fanout)
    leaves = [receipt("t", root, branch(f"leaf{i}", 0, "hard"), author=f"solver{i}")
              for i in range(fanout)]
    merged = receipt("t", root)
    part = await post(client, "/v1/claims", {**receipt("t", root, merged=False), "idempotency_key": "partial"})
    assert not part["granted"] and part["decision_code"] == "PENDING_SUBTREE_MERGE"
    assert not await pool.fetchval("SELECT 1 FROM pm_points.member_balances")
    # FULL can beat a previously enqueued proof to the Points service.
    results = await asyncio.gather(*(post(client, "/v1/claims", body)
                                     for body in [*leaves[:1], merged, *leaves[1:], merged]))
    assert results[1] == results[-1]
    assert all(r["granted"] for r in results)
    assert results[1]["awarded_score"] == 1.2
    assert tuple(await pool.fetchrow("""
        SELECT subtree_cap, spent, descendant_spent FROM pm_points.subtree_budgets WHERE node_id='root'
    """)) == (6, 6, Decimal("4.80"))
    assert await pool.fetchval("SELECT sum(total_score) FROM pm_points.member_balances") == 6
    assert await pool.fetchval("SELECT sum(awarded_score) FROM pm_points.credit_ledger") == 6
    assert await pool.fetchval("SELECT sum(delta) FROM pm_points.pool_ledger WHERE delta < 0") == -6
    duplicate = await post(client, "/v1/claims", {**merged, "idempotency_key": "alias"})
    assert duplicate["decision_code"] == "REJECTED_TARGET_ALREADY_SETTLED"
    extra = await post(client, "/v1/claims", receipt("t", root, branch("extra", 0)))
    assert extra["decision_code"] == "REJECTED_SUBTREE_CAP"
    for path in [[branch("other", 0)], [branch("other", 2), branch("another", 0)]]:
        invalid = await post(client, "/v1/claims", receipt("t", *path))
        assert invalid["decision_code"] == "REJECTED_SUBTREE_MISMATCH"


async def test_budgeted_shadows_and_replay_share_claim_limits_not_quote_prices(subtree_api):
    client, pool = subtree_api
    await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1", "shadow_policies": ["boost_dynamic_v1"]})
    root = branch("root", 2)
    leaf = receipt("t", root, branch("leaf", 0))
    quote = (await post(client, "/v1/quotes", {
        "user_id": leaf["user_id"], "targets": [{"target_key": leaf["target_key"]}],
    }))["quotes"][0]
    assert quote["quoted_score"] == 6
    award = await post(client, "/v1/claims", leaf)
    assert award["matched_quote_id"] == quote["quote_id"] and award["awarded_score"] == 2.4
    assert await post(client, "/v1/claims", leaf) == award
    rows = await pool.fetch("""
        SELECT policy, simulated_score, awarded_score, features, occurred_at
        FROM pm_points.experiment_evaluations WHERE event_kind='claim' AND event_key=$1
    """, leaf["idempotency_key"])
    assert {row["policy"] for row in rows} == {"actual", "legacy_v1", "boost_dynamic_v1"}
    assert all(row["awarded_score"] == row["simulated_score"] == Decimal("2.40") for row in rows)
    assert await pool.fetchval("SELECT sum(awarded_score) FROM pm_points.credit_ledger") == Decimal("2.40")
    actual = next(row for row in rows if row["policy"] == "actual")
    report = replay([{**dict(actual), "features": json.loads(actual["features"])}],
                    "boost_dynamic_v1", capacity=100, refill_per_hour=0)
    assert all(item["total_score"] == 2.40 for item in report["policies"].values())


async def test_nested_split_cannot_spend_sibling_share_or_reset_after_refund(subtree_api):
    client, pool = subtree_api
    root = branch("root", 2)
    inner = branch("inner", 2)
    for suffix in ["a", "b"]:
        paid = await post(client, "/v1/claims", receipt("t", root, inner, branch(suffix, 0, "hard")))
        assert paid["awarded_score"] == .96
    closed = await post(client, "/v1/claims", receipt("t", root, inner))
    assert closed["awarded_score"] == .48
    await post(client, "/v1/claims", {"claim_type": "REVERSAL", "idempotency_key": "manual",
                                       "original_ledger_id": closed["ledger_event_id"]})
    extra = await post(client, "/v1/claims", receipt("t", root, branch("inner", 1), branch("c", 0)))
    assert extra["decision_code"] == "REJECTED_SUBTREE_CAP"
    sibling = await post(client, "/v1/claims", receipt("t", root, branch("sibling", 0)))
    assert sibling["awarded_score"] == 2.40
    assert await pool.fetchval("SELECT spent FROM pm_points.subtree_budgets WHERE node_id='inner'") == Decimal("2.4")


async def test_single_successor_no_split_reward_and_reduction_bps(subtree_api):
    client, _ = subtree_api
    await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"})
    root = branch("root", 1)
    assert not (await post(client, "/v1/claims", receipt("single", root)))["granted"]
    assert (await post(client, "/v1/claims", receipt("single", root, branch("leaf", 0, "hard"))))["awarded_score"] == 6
    half = receipt("half", branch("root", 2), reduction_bps=5000)
    assert (await post(client, "/v1/claims", half))["awarded_score"] == .6
    own = receipt("own", branch("root", 2), reduction_bps=5000, self_decomposed=True)
    assert (await post(client, "/v1/claims", own))["awarded_score"] == .15


async def test_subtree_claim_utf8_limits_include_ancestors(subtree_api):
    client, pool = subtree_api
    ident = "题" * 170 + "ab"  # 512 UTF-8 bytes
    oversized = ident + "x"
    for field, body in (
        ("task_id", receipt("t" * 513, branch("split", 2))),
        ("node_id", receipt("t", branch("n" * 513, 0))),
        ("task_id", receipt(oversized, branch("split", 2))),
        ("node_id", receipt("t", branch(oversized, 2))),
        ("node_id", receipt("t", branch(oversized, 2), branch("leaf", 0))),
        ("node_id", receipt("t", branch("root", 2), branch("根" * 400, 2), branch("leaf", 0))),
    ):
        response = await client.post("/v1/claims", json=body)
        assert response.status_code == 422 and field in response.text
    assert not await pool.fetchval("SELECT 1 FROM pm_points.claim_decisions")
    assert not await pool.fetchval("SELECT 1 FROM pm_points.subtree_budgets")
    assert not await pool.fetchval("SELECT 1 FROM pm_points.credit_ledger")
    valid = receipt(ident, branch("根" * 170 + "ab", 2), branch(ident, 0))
    result = await post(client, "/v1/claims", valid)
    assert result["granted"]
    assert await post(client, "/v1/claims", valid) == result
    assert await pool.fetchval("SELECT count(*) FROM pm_points.subtree_budgets") == 2
    assert await pool.fetchval("SELECT count(*) FROM pm_points.credit_ledger") == 1


@pytest.mark.parametrize("old", [
    receipt("t", branch("根" * 171, 2), branch("leaf", 0)),
    receipt("t" * 513, branch("split", 2)),
])
async def test_historical_oversized_subtree_claim_replays_before_validation(subtree_api, old):
    client, pool = subtree_api
    original = {"idempotency_key": old["idempotency_key"], "granted": False,
                "decision_code": "REJECTED_SUBTREE_CAP", "awarded_score": 0}
    await pool.execute("""
        INSERT INTO pm_points.claim_decisions (idempotency_key,request_payload,response)
        VALUES ($1,$2::jsonb,$3::jsonb)
    """, old["idempotency_key"], json.dumps(old), json.dumps(original))
    assert await post(client, "/v1/claims", old) == original
    assert (await client.post("/v1/claims", json={**old, "user_id": "other"})).status_code == 409
    assert not await pool.fetchval("SELECT 1 FROM pm_points.subtree_budgets")
    assert not await pool.fetchval("SELECT 1 FROM pm_points.credit_ledger")


async def test_bad_path_is_never_a_direct_proof(subtree_api):
    client, pool = subtree_api
    body = receipt("t", branch("leaf", 0))
    malformed = receipt("t", branch("bad\0root", 2), branch("leaf", 0))
    assert (await client.post("/v1/claims", json=malformed)).status_code == 422
    for i, path in enumerate([None, [], [branch("other", 0)], [branch("leaf", 2)],
                              [branch("root", 0), branch("leaf", 0)],
                              [branch("leaf", 2), branch("leaf", 0)],
                              [branch("leaf", False)], [branch("leaf", 0, "hard")]]):
        invalid = {**body, "idempotency_key": f"bad{i}",
                   "evidence": {**body["evidence"], "subtree_path": path}}
        assert (await post(client, "/v1/claims", invalid))["decision_code"] == "REJECTED_INVALID_RECEIPT"
    assert not await pool.fetchval("SELECT 1 FROM pm_points.subtree_budgets")
    assert not await pool.fetchval("SELECT 1 FROM pm_points.credit_ledger")


async def test_replanned_root_proof_keeps_prior_spending_and_requires_explicit_path(subtree_api):
    client, pool = subtree_api
    await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"})
    leaf = receipt("t", branch("root", 2), branch("leaf", 0))
    assert (await post(client, "/v1/claims", leaf))["awarded_score"] == 2.4
    reset = {
        "claim_type": "SPLIT_INVALIDATED", "idempotency_key": "reset-root",
        "task_id": "t", "node_id": "root", "node_version": 1, "reason": "REPLAN",
        "user_id": "planner", "member_login": "planner",
    }
    assert (await post(client, "/v1/claims", reset))["decision_code"] == "SPLIT_INVALIDATED"
    for missing in ("subtree_path", "node_version"):
        invalid = receipt("t", branch("root", 0), node_version=2)
        invalid["idempotency_key"] = f"missing-{missing}"
        invalid["evidence"].pop(missing)
        assert (await post(client, "/v1/claims", invalid))["decision_code"] == "REJECTED_SUBTREE_MISMATCH"
    direct = receipt("t", branch("root", 0, "hard"), node_version=2)
    paid = await post(client, "/v1/claims", direct)
    assert paid["awarded_score"] == paid["award_limit"] == 3.6
    assert await post(client, "/v1/claims", direct) == paid
    assert tuple(await pool.fetchrow("""
        SELECT subtree_cap, spent, descendant_spent FROM pm_points.subtree_budgets WHERE node_id='root'
    """)) == (6, 6, Decimal("2.4"))
    assert await pool.fetchval("SELECT sum(awarded_score) FROM pm_points.credit_ledger") == 6


async def test_reprice_and_depth_cannot_raise_earlier_cap(subtree_api):
    client, pool = subtree_api
    root = branch("root", 7)
    inner = branch("inner", 5)
    # 600 -> 68 -> 10, rounding down before every division.
    first = await post(client, "/v1/claims", receipt("tree", root, inner, branch("a", 0)))
    assert first["awarded_score"] == 0.10
    await post(client, "/admin/v1/policy", {
        "cohorts": [{"policy": "boost_dynamic_v1", "members": ["prover"]}],
    })
    locked = await post(client, "/v1/quotes", {
        "user_id": "prover", "member_login": "prover",
        "targets": [{"target_key": "node:tree:b", "difficulty": "hard", "stalled_hours": 72}],
    })
    assert locked["quotes"][0]["quoted_score"] > 14
    assert locked["quotes"][0]["score_hint"] == "base_quote_subject_to_subtree_cap"
    assert "子树预算" in locked["incentive_banner"]
    next_body = receipt("tree", branch("root", 2, "hard"), branch("inner", 5, "hard"),
                        branch("b", 0, "hard"))
    second = await post(client, "/v1/claims", next_body)
    assert second["awarded_score"] == 0.10
    assert second["decision_code"] == "GRANTED_LOCKED_QUOTE"
    assert second["matched_quote_id"] == locked["quotes"][0]["quote_id"]
    assert not await pool.fetchval("""
        SELECT 1 FROM pm_points.pool_ledger WHERE pool_id='experiment_pool' AND delta < 0
    """)
    assert await pool.fetchval("""
        SELECT subtree_cap FROM pm_points.subtree_budgets WHERE node_id='inner'
    """) == Decimal("0.68")
    no_path = receipt("tree", branch("direct", 0))
    no_path["evidence"].pop("subtree_path")
    assert (await post(client, "/v1/claims", no_path))["decision_code"] == "REJECTED_SUBTREE_MISMATCH"


async def test_default_preserves_legacy_leaves_and_shares(api):
    client, pool = api
    await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"})
    for node in ["a", "b"]:
        proof = receipt("ordinary", branch(node, 0))
        del proof["evidence"]["subtree_path"], proof["evidence"]["merged"]
        assert (await post(client, "/v1/claims", proof))["awarded_score"] == 6
        share = receipt("ordinary", branch("root", 2), source_leaf=node, verified_leaf=True)
        del share["evidence"]["subtree_path"], share["evidence"]["merged"]
        share["idempotency_key"] = f"split-{node}"
        paid = await post(client, "/v1/claims", share)
        assert paid["awarded_score"] == 1.2
        assert await post(client, "/v1/claims", share) == paid
    assert not await pool.fetchval("SELECT 1 FROM pm_points.subtree_budgets")
    assert await pool.fetchval("SELECT sum(awarded_score) FROM pm_points.credit_ledger") == Decimal("14.4")
    new = receipt("mixed", branch("r", 2), branch("c", 0))
    assert (await client.post("/v1/claims", json=new)).status_code == 503
    long_id = receipt("题" * 171, branch("r", 2))
    assert (await client.post("/v1/claims", json=long_id)).status_code == 503
    invalidation = {
        "claim_type": "SPLIT_INVALIDATED", "idempotency_key": "undo",
        "task_id": "ordinary", "node_id": "root", "node_version": 1, "reason": "REPLAN",
        "user_id": "planner", "member_login": "planner",
    }
    assert (await client.post("/v1/claims", json=invalidation)).status_code == 503
    assert not await pool.fetchval("SELECT 1 FROM pm_points.split_invalidations")
    assert await pool.fetchval("SELECT count(*) FROM pm_points.claim_decisions") == 4


@pytest.mark.parametrize("activated", [False, True], ids=["staged-rollback", "activated-split"])
async def test_root_quote_depends_on_activation_not_version(subtree_api, activated):
    # Both roots were reopened at v2. Only an activated split freezes a cap,
    # even when its first receipt has not yet reached the points service.
    client, pool = subtree_api
    await post(client, "/admin/v1/policy", {"active_mode": "boost_dynamic_v1"})
    quote = (await post(client, "/v1/quotes", {
        "user_id": "Bob", "member_login": "Bob",
        "targets": [{"target_key": "node:t:p", "difficulty": "normal", "stalled_hours": 72}],
    }))["quotes"][0]
    assert datetime.fromisoformat(quote["expires_at"]) - datetime.fromisoformat(
        quote["locked_at"]
    ) == timedelta(hours=3)
    assert quote["quoted_score"] > 6
    proof = receipt("t", branch("p", 0), author="Bob", node_version=2)
    if activated:
        proof["evidence"]["root_budget_difficulty"] = "normal"
    award = await post(client, "/v1/claims", proof)
    expected = 6 if activated else quote["quoted_score"]
    assert award["decision_code"] == "GRANTED_LOCKED_QUOTE"
    assert award["matched_quote_id"] == quote["quote_id"]
    assert award["awarded_score"] == expected
    assert await post(client, "/v1/claims", proof) == award
    assert await pool.fetchval("SELECT count(*) FROM pm_points.credit_ledger") == 1
    assert tuple(await pool.fetchrow("""
        SELECT subtree_cap, spent FROM pm_points.subtree_budgets WHERE task_id='t' AND node_id='p'
    """)) == (Decimal(str(expected)),) * 2


async def test_replan_order_cannot_raise_frozen_cap(subtree_api):
    from itertools import permutations

    client, pool = subtree_api
    await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"})
    for i, order in enumerate(permutations(("leaf", "reset", "direct"))):
        task = f"order-{i}"
        root = branch("root", 2)
        requests = {
            "leaf": receipt(task, root, branch("leaf", 0), root_budget_difficulty="normal"),
            "reset": {
                "claim_type": "SPLIT_INVALIDATED", "idempotency_key": f"reset-{task}",
                "task_id": task, "node_id": "root", "node_version": 1, "reason": "REPLAN",
                "user_id": "planner", "member_login": "planner", "root_budget_difficulty": "normal",
            },
            "direct": receipt(task, branch("root", 0, "hard"), node_version=2, root_budget_difficulty="normal"),
        }
        for kind in order:
            result = await post(client, "/v1/claims", requests[kind])
            assert await post(client, "/v1/claims", requests[kind]) == result
        assert tuple(await pool.fetchrow("""
            SELECT subtree_cap, spent FROM pm_points.subtree_budgets WHERE task_id=$1 AND node_id='root'
        """, task)) == (6, 6)
    assert await pool.fetchval("SELECT sum(awarded_score) FROM pm_points.credit_ledger") == 36
    # Historical invalidation without a frozen cap must never unlock a fresh 14-point budget.
    notice = {**requests["reset"], "task_id": "missing", "idempotency_key": "missing-undo"}
    del notice["root_budget_difficulty"]
    await post(client, "/v1/claims", notice)
    direct = receipt("missing", branch("root", 0, "hard"), node_version=2)
    assert (await post(client, "/v1/claims", direct))["decision_code"] == "REJECTED_SUBTREE_MISMATCH"


def next_merge(task, version, author, key):
    claim = receipt(task, branch("r", 2), author=author, node_version=version)
    return {**claim, "idempotency_key": key}


def replan(task, version, author):
    return {
        "claim_type": "SPLIT_INVALIDATED", "idempotency_key": f"replan:{task}:{version}",
        "task_id": task, "node_id": "r", "node_version": version, "reason": "REPLAN",
        "user_id": author, "member_login": author, "root_budget_difficulty": "normal",
    }


@pytest.mark.parametrize("initial,confirmed,direct_hint,cap", [
    (None, "normal", None, 6),
    (None, "normal", "hard", 6),
    ("chore", "hard", None, 2),
    ("normal", None, None, 6),
])
async def test_confirmed_replan_fills_only_a_missing_root_cap(subtree_api, initial, confirmed, direct_hint, cap):
    client, pool = subtree_api
    await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"})
    first = replan("t", 1, "planner")
    del first["root_budget_difficulty"]
    upgrade = {**first, "reason": "TAUTOLOGICAL_SPLIT", "idempotency_key": "confirmed"}
    for event, difficulty in ((first, initial), (upgrade, confirmed)):
        if difficulty is not None:
            event["root_budget_difficulty"] = difficulty
    old = await post(client, "/v1/claims", first)
    new = await post(client, "/v1/claims", upgrade)
    assert old["low_quality_split_penalty"] == 0 and new["low_quality_split_penalty"] == 1
    assert await post(client, "/v1/claims", first) == old
    assert await post(client, "/v1/claims", upgrade) == new
    assert not await pool.fetchval("SELECT 1 FROM pm_points.credit_ledger")

    # A direct proof cannot raise the original cap, even before a budget row exists.
    direct = receipt("t", branch("r", 0, "hard"), node_version=2)
    if direct_hint is not None:
        direct["evidence"]["root_budget_difficulty"] = direct_hint
    award = await post(client, "/v1/claims", direct)
    assert award["awarded_score"] == cap
    assert tuple(await pool.fetchrow("""
        SELECT reason, root_budget_difficulty, idempotency_key FROM pm_points.split_invalidations
    """)) == ("TAUTOLOGICAL_SPLIT", initial or confirmed, first["idempotency_key"])


async def test_reversed_dividend_allows_only_newer_closed_generation(subtree_api):
    client, pool = subtree_api
    await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"})
    task = "task:with:colon"
    first = next_merge(task, 1, "alpha", "first")
    second = next_merge(task, 2, "beta", "second")
    third = next_merge(task, 3, "gamma", "third")
    paid = await post(client, "/v1/claims", first)
    assert paid["awarded_score"] == 1.2
    pre = await post(client, "/v1/claims", {**second, "idempotency_key": "too-early"})
    assert pre["decision_code"] == "REJECTED_TARGET_ALREADY_SETTLED"
    refund = await post(client, "/v1/claims", replan(task, 1, "alpha"))
    assert refund["awarded_score"] == -1.2 and refund["low_quality_split_penalty"] == 0
    assert await post(client, "/v1/claims", first) == paid
    for version in (0, 1):
        old = next_merge(task, version, "other", f"old:{version}")
        assert (await post(client, "/v1/claims", old))["decision_code"] == "REJECTED_TARGET_ALREADY_SETTLED"
    attempts = [{**second, "idempotency_key": f"retry-{i}"} for i in range(4)]
    replies = await asyncio.gather(*(post(client, "/v1/claims", item) for item in attempts))
    assert sorted(r["awarded_score"] for r in replies) == [0, 0, 0, 1.2]
    for request, result in zip(attempts, replies, strict=True):
        assert await post(client, "/v1/claims", request) == result
    late = await post(client, "/v1/claims", {**third, "idempotency_key": "still-active"})
    assert late["decision_code"] == "REJECTED_TARGET_ALREADY_SETTLED"
    assert (await post(client, "/v1/claims", replan(task, 2, "beta")))["awarded_score"] == -1.2
    assert (await post(client, "/v1/claims", third))["awarded_score"] == 1.2
    assert await pool.fetchval("SELECT spent FROM pm_points.subtree_budgets") == Decimal("3.6")
    assert await pool.fetchval("SELECT sum(awarded_score) FROM pm_points.credit_ledger") == Decimal("1.2")
    assert await pool.fetchval("SELECT count(*) FROM pm_points.credit_ledger") == 5
    assert await pool.fetchval("SELECT sum(total_score) FROM pm_points.member_balances") == Decimal("1.2")


async def test_reversed_dividend_cannot_refill_exhausted_budget(subtree_api):
    client, pool = subtree_api
    await post(client, "/admin/v1/policy", {"active_mode": "legacy_v1"})
    for leaf in ("a", "b"):
        claim = receipt("full", branch("r", 2), branch(leaf, 0))
        assert (await post(client, "/v1/claims", claim))["awarded_score"] == 2.4
    paid = await post(client, "/v1/claims", next_merge("full", 1, "a", "paid"))
    assert paid["awarded_score"] == 1.2
    manual = {"claim_type": "REVERSAL", "idempotency_key": "manual", "original_ledger_id": paid["ledger_event_id"]}
    assert (await post(client, "/v1/claims", manual))["awarded_score"] == -1.2
    result = await post(client, "/v1/claims", next_merge("full", 2, "b", "new"))
    assert result["decision_code"] == "REJECTED_SUBTREE_CAP"
    assert await pool.fetchval("SELECT spent FROM pm_points.subtree_budgets WHERE node_id='r'") == 6


async def test_legacy_dividend_requires_reconciled_gross_spending(api):
    client, pool = api
    await post(client, "/admin/v1/policy", {"active_mode": "boost_dynamic_v1"})
    old = next_merge("pre:001", 1, "a", "original")
    del old["evidence"]["subtree_path"], old["evidence"]["merged"]
    paid = await post(client, "/v1/claims", old)
    assert paid["awarded_score"] > 0
    # Older producers persisted the ambiguous concatenated label. The stored
    # receipt still identifies the exact task and node for reconciliation.
    await pool.execute("UPDATE pm_points.credit_ledger SET target_key='node:pre:001:r'")
    await pool.execute("UPDATE pm_points.policy_settings SET subtree_enabled=true")
    refund = await post(client, "/v1/claims", replan("pre:001", 1, "a"))
    assert refund["awarded_score"] == -paid["awarded_score"]
    denied = await post(client, "/v1/claims", next_merge("pre:001", 2, "b", "hold"))
    assert denied["decision_code"] == "REJECTED_UNMIGRATED_SUBTREE"
    gross = Decimal(str(paid["awarded_score"]))
    await pool.execute("""
        INSERT INTO pm_points.subtree_budgets(task_id,node_id,subtree_cap,spent,descendant_spent)
        VALUES ('pre:001','r',6,$1,0)
    """, gross)
    award = await post(client, "/v1/claims", next_merge("pre:001", 2, "b", "reconciled"))
    assert award["granted"] and 0 < award["awarded_score"] <= 1.2
    assert await pool.fetchval("SELECT spent FROM pm_points.subtree_budgets") == (
        gross + Decimal(str(award["awarded_score"]))
    )
