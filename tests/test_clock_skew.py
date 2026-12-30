import json
from datetime import UTC, timedelta

import pytest

from proofmesh_points import db
from proofmesh_points.claims_lib import adjudication
from proofmesh_points.config import PointsSettings
from proofmesh_points.events import flush
from scripts.verify_staging_invariants import post, proof, quote, scratch_database, service


def test_future_skew_setting_is_defaulted_and_bounded(monkeypatch):
    monkeypatch.delenv("PM_POINTS_MAX_RETRYABLE_FUTURE_SKEW_SECS", raising=False)
    assert PointsSettings.from_env().max_retryable_future_skew_secs == 300.0

    monkeypatch.setenv("PM_POINTS_MAX_RETRYABLE_FUTURE_SKEW_SECS", "42.5")
    assert PointsSettings.from_env().max_retryable_future_skew_secs == 42.5

    for invalid in ("-1", "nan", "inf", "86401"):
        monkeypatch.setenv("PM_POINTS_MAX_RETRYABLE_FUTURE_SKEW_SECS", invalid)
        with pytest.raises(ValueError):
            PointsSettings.from_env()


async def test_slightly_future_settled_at_is_retryable_and_replays_after_restart(dsn, monkeypatch, capsys):
    async with scratch_database(dsn) as scratch, await db.connect(scratch) as inspection:
        async with service(scratch) as (_, client):
            locked = await quote(client, "clock-skew")
            db_now = await inspection.fetchval("SELECT clock_timestamp()")
            settled_at = db_now + timedelta(seconds=120)
            body = proof("clock-skew", settled_at=settled_at.timestamp())

            rejected = await client.post("/v1/claims", json=body)
            assert rejected.status_code == 503
            assert rejected.json()["detail"]["code"] == "RETRYABLE_CLOCK_SKEW"
            assert rejected.json()["detail"]["retryable"] is True
            assert await inspection.fetchval(
                "SELECT count(*) FROM pm_points.claim_decisions WHERE idempotency_key=$1",
                body["idempotency_key"],
            ) == 0
            assert await inspection.fetchval(
                "SELECT count(*) FROM pm_points.credit_ledger WHERE idempotency_key=$1",
                body["idempotency_key"],
            ) == 0
            assert await inspection.fetchval(
                "SELECT consumed_at IS NULL FROM pm_points.score_quotes WHERE quote_id=$1",
                locked["quote_id"],
            )
            assert flush()
            failures = [
                json.loads(line) for line in capsys.readouterr().out.splitlines()
                if line and json.loads(line).get("event") == "points.claim.failed"
            ]
            assert failures[-1]["decision_code"] == "RETRYABLE_CLOCK_SKEW"

        # A fresh service instance represents a process restart. Advance only the
        # database-clock observation used by adjudication so the test need not wait 120 seconds.
        async def caught_up_database_now(conn):
            return await conn.fetchval("SELECT clock_timestamp()") + timedelta(seconds=121)

        with monkeypatch.context() as patch:
            patch.setattr(adjudication, "database_now", caught_up_database_now)
            async with service(scratch) as (_, restarted_client):
                paid = await post(restarted_client, "/v1/claims", body)
                assert paid["granted"] is True
                assert paid["decision_code"] == "GRANTED_LOCKED_QUOTE"
                assert paid["matched_quote_id"] == locked["quote_id"]
                assert paid["awarded_score"] == locked["quoted_score"]
                assert await post(restarted_client, "/v1/claims", body) == paid

        assert await inspection.fetchval(
            "SELECT count(*) FROM pm_points.credit_ledger WHERE idempotency_key=$1",
            body["idempotency_key"],
        ) == 1
        assert await inspection.fetchval(
            "SELECT count(*) FROM pm_points.claim_decisions WHERE idempotency_key=$1",
            body["idempotency_key"],
        ) == 1
        assert await inspection.fetchval(
            "SELECT count(*) FROM pm_points.credit_ledger WHERE user_id=$1",
            body["user_id"],
        ) == 1
        assert await inspection.fetchval(
            "SELECT consumed_at IS NOT NULL FROM pm_points.score_quotes WHERE quote_id=$1",
            locked["quote_id"],
        )


async def test_far_future_settled_at_is_a_persistent_permanent_rejection(dsn):
    async with scratch_database(dsn) as scratch, await db.connect(scratch) as inspection:
        async with service(scratch) as (_, client):
            locked = await quote(client, "far-future")
            db_now = await inspection.fetchval("SELECT clock_timestamp()")
            body = proof("far-future", settled_at=(db_now + timedelta(seconds=600)).timestamp())

            first = await client.post("/v1/claims", json=body)
            assert first.status_code == 200
            rejection = first.json()
            assert rejection["granted"] is False
            assert rejection["decision_code"] == "REJECTED_INVALID_RECEIPT"
            assert await inspection.fetchval(
                "SELECT count(*) FROM pm_points.claim_decisions WHERE idempotency_key=$1",
                body["idempotency_key"],
            ) == 1
            assert await inspection.fetchval(
                "SELECT count(*) FROM pm_points.credit_ledger WHERE idempotency_key=$1",
                body["idempotency_key"],
            ) == 0
            assert await inspection.fetchval(
                "SELECT consumed_at IS NULL FROM pm_points.score_quotes WHERE quote_id=$1",
                locked["quote_id"],
            )
            assert (await client.post("/v1/claims", json=body)).json() == rejection
