"""Quote SQL, member locks and outstanding exposure."""

from decimal import Decimal

import asyncpg

from .models import LOCK_HOURS

ROW_FIELDS = """
    target_key, quote_id, policy_epoch, policy_id, quoted_score, locked_at, expires_at,
    reward_tier, extract(epoch FROM (expires_at - clock_timestamp()))::float8 AS remaining_seconds
"""

# Bound each probe by the composite primary key. A cached ANY(array) plan can
# scan every existing quote for the member on each new page of work.
READ_QUOTES = f"""
    SELECT matched.* FROM unnest($2::text[]) AS requested(key)
    CROSS JOIN LATERAL (
        SELECT {ROW_FIELDS} FROM pm_points.score_quotes
        WHERE user_id = $1 AND target_key = requested.key LIMIT 1
    ) AS matched
"""
INSERT_COLUMNS = """
    INSERT INTO pm_points.score_quotes AS quotes (
        user_id, target_key, policy_epoch, policy_id, quote_id, quoted_score,
        legacy_baseline, experiment_delta, reward_tier, locked_at, expires_at, leased_at,
        pricing_inputs, pricing_theta
    )
"""
INSERT_QUOTES = f"""
    {INSERT_COLUMNS}
    SELECT $1, proposed.target_key, $3, proposed.policy_id, proposed.quote_id,
           proposed.quoted_score::numeric, proposed.legacy_baseline::numeric,
           proposed.experiment_delta::numeric,
           proposed.reward_tier, now,
           now + make_interval(hours => {LOCK_HOURS}),
           CASE WHEN proposed.lease_confirmed THEN now END, proposed.inputs::jsonb, $12
    FROM lock_time
    CROSS JOIN unnest($2::text[], $4::text[], $5::text[], $6::text[],
                      $7::text[], $8::text[], $9::text[], $10::boolean[], $11::text[])
        AS proposed(target_key, policy_id, quote_id, quoted_score,
                    legacy_baseline, experiment_delta, reward_tier, lease_confirmed, inputs)
"""
INSERT_NEW = f"""
    WITH lock_time AS (SELECT $13::timestamptz AS now)
    {INSERT_QUOTES}
"""
# Whole pages of equally priced work are common. Send the shared terms once,
# keeping a separate key, identifier, and feature snapshot per target.
INSERT_SHARED = f"""
    {INSERT_COLUMNS}
    SELECT $1, proposed.target_key, $3, $4, $5::text || (proposed.ord - 1)::text,
           $6, $7, $8, $9, $10::timestamptz,
           $10::timestamptz + make_interval(hours => {LOCK_HOURS}), NULL,
           proposed.inputs::jsonb, $12
    FROM unnest($2::text[], $11::text[]) WITH ORDINALITY AS proposed(target_key, inputs, ord)
"""
UPSERT = f"""
    WITH lock_time AS (SELECT clock_timestamp() AS now),
    archive AS (
        INSERT INTO pm_points.score_quote_history (
            user_id, target_key, policy_epoch, policy_id, quote_id, quoted_score,
            legacy_baseline, experiment_delta, reward_tier, locked_at, expires_at,
            leased_at, consumed_at, pricing_inputs, pricing_theta
        )
        SELECT user_id, target_key, policy_epoch, policy_id, quote_id, quoted_score,
               legacy_baseline, experiment_delta, reward_tier, locked_at, expires_at,
               leased_at, consumed_at, pricing_inputs, pricing_theta
        FROM pm_points.score_quotes, lock_time
        WHERE user_id = $1 AND target_key = ANY($2::text[]) AND expires_at <= now
        ON CONFLICT (quote_id) DO NOTHING
    )
    {INSERT_QUOTES}
    ON CONFLICT (user_id, target_key) DO UPDATE SET
        policy_epoch = EXCLUDED.policy_epoch, policy_id = EXCLUDED.policy_id,
        quote_id = EXCLUDED.quote_id, quoted_score = EXCLUDED.quoted_score,
        legacy_baseline = EXCLUDED.legacy_baseline, experiment_delta = EXCLUDED.experiment_delta,
        pricing_inputs = EXCLUDED.pricing_inputs, pricing_theta = EXCLUDED.pricing_theta,
        reward_tier = EXCLUDED.reward_tier, locked_at = EXCLUDED.locked_at,
        expires_at = EXCLUDED.expires_at, leased_at = EXCLUDED.leased_at, consumed_at = NULL
    WHERE quotes.expires_at <= EXCLUDED.locked_at
    RETURNING {ROW_FIELDS}
"""


async def active_quote_exposure(conn: asyncpg.Connection) -> Decimal:
    return await conn.fetchval("""
        SELECT COALESCE(sum(quoted_score), 0) FROM pm_points.score_quotes
        WHERE leased_at IS NOT NULL AND consumed_at IS NULL AND expires_at > statement_timestamp()
    """)


async def lock_quote_user(conn: asyncpg.Connection, user_id: str) -> None:
    await conn.execute("SELECT pg_advisory_xact_lock(782367, hashtext($1))", user_id)


async def outstanding_experiment_delta(conn: asyncpg.Connection) -> Decimal:
    return await conn.fetchval("""
        SELECT COALESCE(sum(experiment_delta), 0) FROM pm_points.score_quotes
        WHERE consumed_at IS NULL AND experiment_delta > 0 AND expires_at > statement_timestamp()
    """)
