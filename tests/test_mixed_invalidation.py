"""Concurrent cancellation of legacy per-leaf dividends with different funding mixes."""

import asyncio
import json
from decimal import Decimal

from proofmesh_points.pools import debit_pool, record_credit
from scripts.verify_staging_invariants import post


async def _pay_share(conn, member, leaf, premium):
    key = f"share-{member}-{leaf}"
    payload = {
        "claim_type": "DECOMP_ACCEPTED", "idempotency_key": key, "user_id": member,
        "member_login": member, "target_key": key,
        "evidence": {"task_id": member, "node_id": "r", "node_version": 1, "source_leaf": str(leaf)},
    }
    policy = "boost_dynamic_v1" if premium else "legacy_v1"
    if premium:
        await debit_pool(conn, "experiment_pool", premium, ref_claim_id=key, policy_id=policy)
    await debit_pool(conn, "solve_pool", 1, ref_claim_id=key, policy_id=policy)
    await record_credit(
        conn, ledger_id=key, idempotency_key=key, user_id=member, member_login=member,
        pool_id="solve_pool", claim_type="DECOMP_ACCEPTED", target_key=key,
        awarded_score=1 + premium, legacy_equiv_score=1, policy_id=policy,
    )
    await conn.execute("""
        INSERT INTO pm_points.claim_decisions (idempotency_key,request_payload,response)
        VALUES ($1,$2::jsonb,'{}')
    """, key, json.dumps(payload))


async def test_mixed_split_refunds_lock_experiment_first_and_restore_each_debit(subtree_api):
    client, pool = subtree_api
    # Original ledger IDs sort the solve-only share first for Alice, mixed first for Bob.
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute("UPDATE pm_points.pools SET refill_per_hour=0")
        await _pay_share(conn, "alice", 1, 0)
        await _pay_share(conn, "alice", 2, Decimal("0.25"))
        await _pay_share(conn, "bob", 1, Decimal("0.50"))
        await _pay_share(conn, "bob", 2, 0)

    notices = [{
        "claim_type": "SPLIT_INVALIDATED", "idempotency_key": f"undo-{member}",
        "user_id": member, "member_login": member, "reason": "REPLAN",
        "task_id": member, "node_id": "r", "node_version": 1,
    } for member in ("alice", "bob")]
    async with asyncio.TaskGroup() as group, pool.acquire() as blocker, blocker.transaction():
        await blocker.execute("SELECT FROM pm_points.pools WHERE pool_id='experiment_pool' FOR UPDATE")
        tasks = [group.create_task(post(client, "/v1/claims", notice)) for notice in notices]
        async with asyncio.timeout(3):
            while await pool.fetchval("""
                SELECT count(*) FROM pg_stat_activity
                WHERE datname=current_database() AND wait_event_type='Lock'
            """) < len(tasks):
                await asyncio.sleep(0.01)
        # Neither request may hold solve while waiting for experiment.
        await blocker.execute("SELECT FROM pm_points.pools WHERE pool_id='solve_pool' FOR UPDATE NOWAIT")

    replies = [task.result() for task in tasks]
    assert [r["awarded_score"] for r in replies] == [-2.25, -2.5]
    for notice, result in zip(notices, replies, strict=True):
        assert len(result["reversal_ledger_ids"]) == 2 and result["user_total_score_after"] == 0
        assert await post(client, "/v1/claims", notice) == result
    assert await pool.fetchval("SELECT count(*) FROM pm_points.credit_ledger WHERE claim_type='REVERSAL'") == 4
    assert await pool.fetchval("SELECT bool_and(available_balance=max_capacity) FROM pm_points.pools")
    assert await pool.fetchval("""
        SELECT bool_and(total_score=0 AND solve_score=0 AND legacy_shadow_score=0)
        FROM pm_points.member_balances
    """)
    # A correct grand total cannot mask a premium returned to the wrong pool or leaf.
    assert not await pool.fetch("""
        SELECT coalesce(c.reverses_ledger_id,c.ledger_id), p.pool_id
        FROM pm_points.pool_ledger p JOIN pm_points.credit_ledger c ON c.ledger_id=p.ref_claim_id
        WHERE p.reason_kind IN ('CLAIM_DISBURSE','REVERSAL')
        GROUP BY 1,2 HAVING sum(p.delta) <> 0 OR count(*) <> 2
    """)
