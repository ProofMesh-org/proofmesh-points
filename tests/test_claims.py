import asyncio
import json
import os
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest

from proofmesh_points import db
from proofmesh_points.app import create_app
from proofmesh_points.claims import WorkerReceipt, compute_share
from proofmesh_points.events import flush
from proofmesh_points.pools import InsufficientFunds, adjust_pool, debit_pool
from proofmesh_points.quotes import QuoteCache, proof_key


def machine(name, weight=0, faults=0):
    return WorkerReceipt(
        worker_id=name, user_id=name, uptime_ratio=Decimal("0.95"), env_fault_count=faults,
        timeout_reject_count=0, verified_jobs_weighted=weight, sandbox_ok=True, lcas_warm=True,
    )


def test_compute_slice_excludes_faults_and_keeps_unused_work_budget():
    active, idle, broken = machine("active", 6), machine("idle"), machine("fault", 50, 1)
    roster = [active, idle, broken]
    assert compute_share(Decimal(30), active, roster) == Decimal("25.50")
    assert compute_share(Decimal(30), idle, roster) == Decimal("4.50")
    assert compute_share(Decimal(30), idle, [idle, broken]) == Decimal("9.00")


@pytest.mark.asyncio
async def test_locked_claim_is_atomic_and_idempotent():
    url = os.getenv("POINTS_TEST_DATABASE_URL")
    if not url:
        pytest.skip("POINTS_TEST_DATABASE_URL is required for PostgreSQL integration tests")
    pool = await db.connect(url, min_size=1, max_size=4)
    app = create_app()
    app.state.pool = pool
    app.state.quote_cache = QuoteCache()
    app.state.token = "test-points-token"
    app.state.service_token = "test-points-token"
    try:
        await db.migrate(pool)
        identity = uuid4().hex
        user, task, node = f"github:{identity}", f"task-{identity}", "proof-A"
        target = f"node:{task}:{node}"
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://points",
            headers={"Authorization": "Bearer test-points-token"},
        ) as client:
            quote_response = await client.post("/v1/quotes", json={
                "user_id": user, "member_login": identity,
                "targets": [{"target_key": target, "task_id": task, "node_id": node, "difficulty": "hard",
                             "blocked_descendants": 3, "stalled_hours": 72, "ignored": "omit me"}],
            })
            quote_response.raise_for_status()
            quote = quote_response.json()["quotes"][0]
            receipt = {
                "idempotency_key": f"host:{identity}", "user_id": user, "member_login": identity,
                "target_key": target, "claim_type": "PROOF_SOLVED", "difficulty": "hard",
                "evidence": {"task_id": task, "node_id": node, "node_version": 1, "verifier_verdict": "VERIFIED"},
            }
            first, replay = await asyncio.gather(*(client.post("/v1/claims", json=receipt) for _ in range(2)))
            first.raise_for_status()
            assert first.json() == replay.json()
            award = first.json()
            assert award["decision_code"] == "GRANTED_LOCKED_QUOTE"
            assert award["matched_quote_id"] == quote["quote_id"]
            assert award["awarded_score"] == quote["quoted_score"]
            context = await pool.fetchrow("""
                SELECT features->>'stalled_hours' AS hours, features->>'blocked_descendants' AS blocked,
                       features ? 'ignored' AS leaked
                FROM pm_points.experiment_evaluations
                WHERE event_kind='claim' AND policy='actual' AND event_key=$1
            """, receipt["idempotency_key"])
            assert float(context["hours"]) == 72 and context["blocked"] == "3" and not context["leaked"]
            conflict = await client.post("/v1/claims", json={**receipt, "user_id": "different"})
            assert conflict.status_code == 409
            duplicate = await client.post("/v1/claims", json={**receipt, "idempotency_key": f"duplicate:{identity}"})
            assert duplicate.json()["decision_code"] == "REJECTED_TARGET_ALREADY_SETTLED"
            ledger = await client.get("/admin/v1/pools/solve_pool/ledger?limit=250&hours=24")
            charges = [row for row in ledger.json()["entries"] if row["ref_claim_id"] == award["ledger_event_id"]]
            assert len(charges) == 1
            assert -charges[0]["delta"] == award["awarded_score"]
            assert ledger.json()["history"]
            await check_compute_window(client, identity)
            await check_rolled_quote(client, pool, user, identity)
            await check_experiment_insolvency(client, pool, user, identity)
            experiments = (await client.get("/admin/v1/experiments")).json()
            unchanged = await client.post("/admin/v1/policy", json={})
            assert unchanged.json()["policy_epoch"] == experiments["policy_epoch"]
    finally:
        await pool.close()


async def check_compute_window(client, identity):
    active, idle, broken = machine(f"active-{identity}", 6), machine(f"idle-{identity}"), machine(f"fault-{identity}", 50, 1)
    now = datetime.now(UTC)
    start = now.replace(minute=now.minute // 30 * 30, second=0, microsecond=0) - timedelta(
        minutes=30 * (1 + int(identity, 16) % 100_000))
    start_text = start.isoformat()

    async def settle(worker, roster, suffix=""):
        response = await client.post("/v1/claims", json={
            "idempotency_key": f"pmev:{worker.worker_id}:{start_text}:{suffix}",
            "user_id": worker.user_id, "member_login": worker.worker_id,
            "claim_type": "VERIFIER_UPTIME_30M", "target_key": f"uptime:{worker.worker_id}:{start_text}",
            "evidence": {"window_start": start_text, "worker_id": worker.worker_id,
                         "workers": [item.model_dump(mode="json") for item in roster]},
        })
        response.raise_for_status()
        return response.json()

    roster = [active, idle, broken]
    denied = await settle(broken, roster)
    assert denied["decision_code"] == "REJECTED_ENV_FAULT_IN_WINDOW"
    standby = await settle(idle, roster)
    assert standby["granted"]
    modified = await settle(active, [active], "changed")
    assert modified["decision_code"] == "REJECTED_WINDOW_ROSTER_MISMATCH"
    work = await settle(active, list(reversed(roster)))
    assert work["granted"]
    assert work["awarded_score"] > standby["awarded_score"]



async def check_rolled_quote(client, pool, user, identity):
    task, node = f"task-{identity}", "proof-historical"
    canonical = f"node:{task}:{node}"
    historical_id = f"qt_historical_{identity}"
    settled = datetime.now(UTC) - timedelta(hours=2)
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO pm_points.score_quotes
               (user_id,target_key,policy_epoch,quote_id,quoted_score,legacy_baseline,locked_at,expires_at,leased_at)
               VALUES ($1,$2,'older',$3,21,6,$4,$5,$4)""",
            user, canonical, historical_id, settled - timedelta(hours=2), settled + timedelta(hours=1),
        )
    replacement = await client.post("/v1/quotes", json={
        "user_id": user,
        "targets": [{"target_key": canonical, "task_id": task, "node_id": node, "difficulty": "chore"}],
    })
    replacement.raise_for_status()
    assert replacement.json()["quotes"][0]["quote_id"] != historical_id
    claim = await client.post("/v1/claims", json={
        "idempotency_key": f"host:historical:{identity}", "user_id": user, "member_login": identity,
        "target_key": canonical, "claim_type": "PROOF_SOLVED",
        "evidence": {"task_id": task, "node_id": node, "node_version": 1,
                     "verifier_verdict": "VERIFIED", "settled_at": int(settled.timestamp())},
    })
    claim.raise_for_status()
    assert claim.json()["matched_quote_id"] == historical_id
    assert claim.json()["awarded_score"] == 21



async def check_experiment_insolvency(client, pool, user, identity):
    task, node = f"task-{identity}", "proof-experimental"
    canonical = f"node:{task}:{node}"
    quote_id = f"qt_experimental_{identity}"
    receipt_id = f"host:experimental:{identity}"
    async with pool.acquire() as conn:
        # Bypass quote issuance to exercise an existing leased lock made insolvent by later spending.
        await conn.execute(
            """INSERT INTO pm_points.score_quotes
               (user_id,target_key,policy_epoch,quote_id,quoted_score,legacy_baseline,
                experiment_delta,expires_at,leased_at)
               SELECT $1,$2,'experiment-test',$3,max_capacity+11,10,max_capacity+1,
                      clock_timestamp()+interval '3 hours',clock_timestamp()
               FROM pm_points.pools WHERE pool_id='experiment_pool'""",
            user, canonical, quote_id,
        )
    response = await client.post("/v1/claims", json={
        "idempotency_key": receipt_id, "user_id": user, "member_login": identity,
        "target_key": canonical, "claim_type": "PROOF_SOLVED",
        "evidence": {"task_id": task, "node_id": node, "node_version": 1,
                     "verifier_verdict": "VERIFIED"},
    })
    assert response.status_code == 429
    assert response.headers["retry-after"] == "300"
    assert response.json()["detail"] == {
        "code": "RETRYABLE_POOL_SHORTFALL",
        "retryable": True,
        "pool_id": "experiment_pool",
        "scope": "pool_exhausted",
        "retry_after_secs": 300,
        "message": "Locked award awaits pool replenishment",
    }
    async with pool.acquire() as conn:
        assert await conn.fetchval(
            "SELECT consumed_at IS NULL FROM pm_points.score_quotes WHERE quote_id=$1", quote_id)
        assert not await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pm_points.claim_decisions WHERE idempotency_key=$1)", receipt_id)
        await conn.execute("DELETE FROM pm_points.score_quotes WHERE quote_id=$1", quote_id)


@pytest.fixture
async def settlement():
    """Run HTTP requests on a real connection, rolling back pool and ledger changes together."""
    url = os.getenv("POINTS_TEST_DATABASE_URL")
    if not url:
        pytest.skip("POINTS_TEST_DATABASE_URL is required for PostgreSQL integration tests")
    async with await db.connect(url) as pool:
        await db.migrate(pool)
        async with pool.acquire() as conn:
            transaction = conn.transaction()
            await transaction.start()
            try:
                app = create_app()
                app.state.pool = SimpleNamespace(acquire=lambda: nullcontext(conn))
                app.state.quote_cache = QuoteCache()
                app.state.service_token = uuid4().hex
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://points",
                    headers={"X-Points-Token": app.state.service_token},
                ) as client:
                    yield client, conn
            finally:
                await transaction.rollback()


def window_claim(start, worker, roster):
    return {
        "idempotency_key": uuid4().hex, "user_id": worker.user_id, "member_login": worker.worker_id,
        "claim_type": "VERIFIER_UPTIME_30M", "target_key": f"uptime:{worker.worker_id}:{start.isoformat()}",
        "evidence": {"window_start": start.isoformat(), "worker_id": worker.worker_id,
                     "workers": [item.model_dump(mode="json") for item in roster]},
    }


async def test_interrupted_window_holds_unpaid_shares_and_retries_after_refill(settlement):
    client, conn = settlement
    start = datetime(2020, 1, 1, tzinfo=UTC)
    a, b, c = [machine(name, 1) for name in ("a", "b", "c")]
    first = window_claim(start, a, [a, b])
    second = window_claim(start, b, [b, a])
    competing = window_claim(start + timedelta(minutes=30), c, [c])
    # Freeze lazy accrual to test the exact last cent of available funds.
    await conn.execute("""
        UPDATE pm_points.pools SET available_balance=12.50, refill_per_hour=25,
            last_refilled_at=clock_timestamp()+interval '1 hour' WHERE pool_id='compute_pool'
    """)

    async def balances():
        return tuple(await conn.fetchrow("""
            SELECT p.available_balance, p.reserved, w.reserved AS unpaid
            FROM pm_points.pools p, pm_points.compute_windows w
            WHERE p.pool_id='compute_pool' AND w.window_start=$1
        """, start))

    result = (await client.post("/v1/claims", json=first)).raise_for_status().json()
    assert result["awarded_score"] == 6.25
    assert (await client.post("/v1/claims", json=first)).json() == result
    duplicate = await client.post("/v1/claims", json={**first, "idempotency_key": uuid4().hex})
    assert duplicate.json()["decision_code"] == "REJECTED_TARGET_ALREADY_SETTLED"
    assert await balances() == (6.25, 6.25, 6.25)
    with pytest.raises(InsufficientFunds):
        await adjust_pool(conn, "compute_pool", delta="-0.01")
    with pytest.raises(InsufficientFunds):
        await debit_pool(conn, "compute_pool", "0.01")
    competing_reply = await client.post("/v1/claims", json=competing)
    assert competing_reply.status_code == 429
    assert competing_reply.headers["retry-after"] == "300"
    assert competing_reply.json()["detail"]["code"] == "RETRYABLE_POOL_SHORTFALL"
    assert competing_reply.json()["detail"]["pool_id"] == "compute_pool"
    assert competing_reply.json()["detail"]["scope"] == "pool_exhausted"
    assert await balances() == (6.25, 6.25, 6.25)
    assert (await client.post("/v1/claims", json=second)).json()["awarded_score"] == 6.25
    assert await balances() == (0, 0, 0)
    await adjust_pool(conn, "compute_pool", delta="12.50")
    assert (await client.post("/v1/claims", json=competing)).json()["awarded_score"] == 12.50
    assert await balances() == (0, 0, 0)


async def test_partial_funding_retries_full_slice_without_recording_a_decision(settlement):
    client, conn = settlement
    start = datetime(2020, 1, 1, tzinfo=UTC)
    a, b = machine("a", 1), machine("b", 1)
    await conn.execute("""
        UPDATE pm_points.pools SET available_balance=12.52, refill_per_hour=25,
            last_refilled_at=clock_timestamp()+interval '1 hour' WHERE pool_id='compute_pool'
    """)
    first = await client.post("/v1/claims", json=window_claim(start, a, [a, b]))
    assert first.raise_for_status().json()["awarded_score"] == 6.25

    next_start = start + timedelta(minutes=30)
    idle, active = machine("idle"), machine("active", 1)
    claim = window_claim(next_start, idle, [idle, active])
    shortfall = await client.post("/v1/claims", json=claim)
    assert shortfall.status_code == 429
    assert shortfall.headers["retry-after"] == "300"
    assert shortfall.json()["detail"]["code"] == "RETRYABLE_POOL_SHORTFALL"
    assert shortfall.json()["detail"]["pool_id"] == "compute_pool"
    assert shortfall.json()["detail"]["scope"] == "pool_exhausted"
    assert not await conn.fetchval("SELECT 1 FROM pm_points.compute_windows WHERE window_start=$1", next_start)
    assert not await conn.fetchval("SELECT 1 FROM pm_points.claim_decisions WHERE idempotency_key=$1",
                                   claim["idempotency_key"])
    pool = await conn.fetchrow("SELECT available_balance, reserved FROM pm_points.pools WHERE pool_id='compute_pool'")
    assert tuple(pool) == (Decimal("6.27"), Decimal("6.25"))

    estimate = await client.post("/v1/quotes", json={
        "user_id": idle.user_id,
        "targets": [{"target_type": "verifier_uptime_30m", "target_key": "uptime:idle",
                     "estimated_healthy_workers": 2}],
    })
    assert estimate.raise_for_status().json()["quotes"][0]["quoted_score"] == 1.87

    # Exactly 12.49 free covers the rounded shares, one cent below the slice.
    await adjust_pool(conn, "compute_pool", delta="12.47")
    paid = (await client.post("/v1/claims", json=claim)).raise_for_status().json()
    assert paid["awarded_score"] == 1.87
    assert (await client.post("/v1/claims", json=claim)).json() == paid
    window = await conn.fetchrow("SELECT budget, reserved FROM pm_points.compute_windows WHERE window_start=$1",
                                 next_start)
    assert tuple(window) == (Decimal("12.50"), Decimal("10.62"))
    work = await client.post("/v1/claims", json=window_claim(next_start, active, [idle, active]))
    assert work.raise_for_status().json()["awarded_score"] == 10.62
    remaining = await client.post("/v1/claims", json=window_claim(start, b, [a, b]))
    assert remaining.raise_for_status().json()["awarded_score"] == 6.25
    assert await conn.fetchval("""
        SELECT available_balance=0 AND reserved=0 FROM pm_points.pools WHERE pool_id='compute_pool'
    """)


async def test_legacy_unfunded_share_is_retryable(settlement):
    client, conn = settlement
    start = datetime(2020, 1, 1, tzinfo=UTC)
    a, b = machine("a", 1), machine("b", 1)
    claim = window_claim(start, b, [a, b])
    await conn.execute("""
        INSERT INTO pm_points.compute_windows(window_start, roster, budget) VALUES ($1,$2,12.5)
    """, start, json.dumps(claim["evidence"]["workers"]))
    await conn.execute("""
        UPDATE pm_points.pools SET available_balance=0, refill_per_hour=0 WHERE pool_id='compute_pool'
    """)
    shortfall = await client.post("/v1/claims", json=claim)
    assert shortfall.status_code == 429
    assert shortfall.headers["retry-after"] == "300"
    assert shortfall.json()["detail"]["code"] == "RETRYABLE_POOL_SHORTFALL"
    assert shortfall.json()["detail"]["pool_id"] == "compute_pool"
    assert shortfall.json()["detail"]["scope"] == "pool_exhausted"
    assert not await conn.fetchval("""
        SELECT EXISTS(SELECT 1 FROM pm_points.claim_decisions WHERE idempotency_key=$1)
    """, claim["idempotency_key"])
    await adjust_pool(conn, "compute_pool", delta="6.25")
    result = (await client.post("/v1/claims", json=claim)).raise_for_status().json()
    assert result["awarded_score"] == 6.25
    assert (await client.post("/v1/claims", json=claim)).json() == result


async def test_reserve_only_rounded_payable_standby(settlement):
    client, conn = settlement
    start = datetime(2020, 1, 1, tzinfo=UTC)
    roster = [machine("a"), machine("b"), machine("bad", 100, faults=1)]
    # 12.50 * 30% / 2 = 1.875 each, rounded down independently.
    for worker, unpaid in zip(roster[:2], [Decimal("1.87"), 0], strict=True):
        result = await client.post("/v1/claims", json=window_claim(start, worker, roster))
        assert result.json()["awarded_score"] == 1.87
        assert await conn.fetchval("SELECT reserved FROM pm_points.compute_windows WHERE window_start=$1",
                                   start) == unpaid
        assert await conn.fetchval("SELECT reserved FROM pm_points.pools WHERE pool_id='compute_pool'") == unpaid


@pytest.mark.parametrize("decomposition", [False, True])
async def test_colon_pairs_have_independent_quotes_and_credits(settlement, decomposition):
    client, conn = settlement
    prefix = "decomp" if decomposition else "node"
    user = uuid4().hex
    pairs = [("a:b", "c"), ("a", "b:c")]
    difficulties = ["chore", "hard"]
    targets = [
        {"target_key": f"{prefix}:a:b:c", "task_id": task, "node_id": node, "difficulty": difficulty}
        for (task, node), difficulty in zip(pairs, difficulties, strict=True)
    ]
    response = await client.post("/v1/quotes", json={"user_id": user, "targets": targets})
    quotes = response.raise_for_status().json()["quotes"]
    keys = [f"{prefix}2:3:a:bc", f"{prefix}2:1:ab:c"]
    assert [q["target_key"] for q in quotes] == keys
    assert quotes[0]["quote_id"] != quotes[1]["quote_id"]
    assert quotes[0]["quoted_score"] < quotes[1]["quoted_score"]
    warm = await client.get("/v1/quotes", params={"user_id": user, "target_keys": ",".join(keys)})
    assert warm.raise_for_status().json()["quotes"] == [{**q, "cache_hit": True} for q in quotes]
    for i, (task, node) in enumerate(pairs):
        receipt = {
            "idempotency_key": uuid4().hex, "user_id": user, "member_login": "alice",
            "claim_type": "DECOMP_ACCEPTED" if decomposition else "PROOF_SOLVED",
            "target_key": keys[1 - i], "difficulty": difficulties[i],
            "evidence": {"task_id": task, "node_id": node,
                         "verifier_verdict": "ACCEPTED" if decomposition else "VERIFIED"},
        }
        wrong = await client.post("/v1/claims", json=receipt)
        assert wrong.json()["decision_code"] == "REJECTED_INVALID_RECEIPT"
        receipt.update(idempotency_key=uuid4().hex, target_key=keys[i])
        award = (await client.post("/v1/claims", json=receipt)).raise_for_status().json()
        assert award["matched_quote_id"] == quotes[i]["quote_id"]
        assert award["awarded_score"] == quotes[i]["quoted_score"]
        assert await conn.fetchval("SELECT target_key FROM pm_points.credit_ledger WHERE ledger_id=$1",
                                   award["ledger_event_id"]) == proof_key(task, node)
        receipt.update(idempotency_key=uuid4().hex, target_key="node:a:b:c")
        duplicate = await client.post("/v1/claims", json=receipt)
        assert duplicate.json()["decision_code"] == "REJECTED_TARGET_ALREADY_SETTLED"


@pytest.mark.parametrize("user_id,login,author,score", [
    ("github:123456", "Alice", "alice:prover-1", 5.09),
    ("github:123456", "Alice", "GitHub:prover-1", 8.24),
    ("bob:prover-2", "Alice", "BoB:prover-1", 8.24),
    ("github:123456", None, "GitHub:prover-1", 8.24),
    ("OAuth:subject", None, "oauth:prover-1", 8.24),
    ("ALICE:prover-2", None, "alice:prover-1", 5.09),
])
async def test_self_solve_discount_for_locked_and_realtime_claims(settlement, user_id, login, author, score):
    client, conn = settlement
    await conn.execute("UPDATE pm_points.pools SET available_balance=max_capacity WHERE pool_id='solve_pool'")
    member = {"user_id": user_id}
    if login:
        member["member_login"] = login
    for locked in (True, False):
        task = uuid4().hex
        key = f"node:{task}:root"
        quote = None
        if locked:
            response = await client.post("/v1/quotes", json={
                **member, "targets": [{"target_key": key, "parent_author": author}],
            })
            quote = response.raise_for_status().json()["quotes"][0]
            assert quote["quoted_score"] == score
        # Claims always carry the verified login, even for a login-less quote.
        response = await client.post("/v1/claims", json={
            "user_id": user_id, "member_login": login or "Alice", "claim_type": "PROOF_SOLVED",
            "target_key": key, "idempotency_key": uuid4().hex,
            "evidence": {"task_id": task, "node_id": "root", "verifier_verdict": "VERIFIED",
                         "parent_author": author},
        })
        award = response.raise_for_status().json()
        assert award["matched_quote_id"] == (quote["quote_id"] if locked else None)
        assert award["awarded_score"] == score


async def test_legacy_ambiguous_credit_is_matched_only_by_its_receipt(settlement):
    client, conn = settlement
    receipt = {
        "idempotency_key": uuid4().hex, "user_id": uuid4().hex, "member_login": "alice",
        "claim_type": "PROOF_SOLVED", "target_key": "node:a:b:c",
        "evidence": {"task_id": "a:b", "node_id": "c", "verifier_verdict": "VERIFIED"},
    }
    # Simulate a pre-upgrade grant and the original evidence retained for replay.
    await conn.execute("""
        INSERT INTO pm_points.credit_ledger
            (ledger_id, idempotency_key, user_id, member_login, pool_id, claim_type, target_key,
             awarded_score, legacy_equiv_score, policy_id)
        VALUES ($1,$2,$3,'alice','solve_pool','PROOF_SOLVED','node:a:b:c',6,6,'legacy_v1')
    """, uuid4().hex, receipt["idempotency_key"], receipt["user_id"])
    await conn.execute("""
        INSERT INTO pm_points.claim_decisions(idempotency_key,request_payload,response)
        VALUES ($1,$2,'{"granted":true}')
    """, receipt["idempotency_key"], json.dumps({**receipt, "difficulty": "normal"}))
    assert (await client.post("/v1/claims", json=receipt)).json() == {"granted": True}
    receipt.update(idempotency_key=uuid4().hex, target_key=proof_key("a:b", "c"))
    duplicate = await client.post("/v1/claims", json=receipt)
    assert duplicate.json()["decision_code"] == "REJECTED_TARGET_ALREADY_SETTLED"
    receipt.update(idempotency_key=uuid4().hex, target_key="node:a:b:c")
    receipt["evidence"].update(task_id="a", node_id="b:c")
    assert (await client.post("/v1/claims", json=receipt)).json()["granted"]


async def test_compute_shortfall_then_refund_preserves_other_reservations(settlement, capsys):
    client, conn = settlement
    start = datetime(2021, 1, 1, tzinfo=UTC)
    first, other = machine("first", 1), machine("other", 1)
    body = window_claim(start, first, [first, other])
    await conn.execute("""
        UPDATE pm_points.pools SET available_balance=0,refill_per_hour=25,
            last_refilled_at=clock_timestamp()+interval '1 hour' WHERE pool_id='compute_pool'
    """)
    shortfall = await client.post("/v1/claims", json=body)
    assert shortfall.status_code == 429
    assert shortfall.headers["retry-after"] == "300"
    assert shortfall.json()["detail"]["code"] == "RETRYABLE_POOL_SHORTFALL"
    assert shortfall.json()["detail"]["pool_id"] == "compute_pool"
    assert shortfall.json()["detail"]["scope"] == "pool_exhausted"
    assert flush()
    failure = json.loads(capsys.readouterr().out)
    assert failure["event"] == "points.claim.failed" and failure["pool_id"] == "compute_pool"
    assert failure["decision_code"] == "RETRYABLE_POOL_SHORTFALL"
    await adjust_pool(conn, "compute_pool", delta="12.50")
    award = (await client.post("/v1/claims", json=body)).raise_for_status().json()
    reversal = {"claim_type": "REVERSAL", "idempotency_key": uuid4().hex,
                "original_ledger_id": award["ledger_event_id"]}
    result = (await client.post("/v1/claims", json=reversal)).raise_for_status().json()
    assert result["awarded_score"] == -6.25 and result["user_total_score_after"] == 0
    assert tuple(await conn.fetchrow("""
        SELECT p.available_balance, p.reserved, w.reserved, b.compute_score
        FROM pm_points.pools p, pm_points.compute_windows w, pm_points.member_balances b
        WHERE p.pool_id='compute_pool' AND w.window_start=$1 AND b.user_id=$2
    """, start, first.user_id)) == (12.50, 6.25, 6.25, 0)
    second = window_claim(start, other, [first, other])
    assert (await client.post("/v1/claims", json=second)).json()["awarded_score"] == 6.25
