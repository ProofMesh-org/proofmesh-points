-- Materialize outcome counts on member_balances so GET /v1/leaderboard reads
-- member_balances directly instead of scanning pm_points.credit_ledger, and add
-- covering indexes for hot pool-ledger and claim-experiment projections.

ALTER TABLE pm_points.member_balances
    ADD COLUMN IF NOT EXISTS verified_leaves BIGINT NOT NULL DEFAULT 0 CHECK (verified_leaves >= 0),
    ADD COLUMN IF NOT EXISTS accepted_decompositions BIGINT NOT NULL DEFAULT 0 CHECK (accepted_decompositions >= 0);

WITH outcomes AS (
    SELECT c.user_id,
           count(*) FILTER (WHERE c.claim_type = 'PROOF_SOLVED') AS verified_leaves,
           count(*) FILTER (WHERE c.claim_type = 'DECOMP_ACCEPTED') AS accepted_decompositions
    FROM pm_points.credit_ledger c
    WHERE c.claim_type IN ('PROOF_SOLVED', 'DECOMP_ACCEPTED')
      AND NOT EXISTS (
          SELECT 1 FROM pm_points.credit_ledger r WHERE r.reverses_ledger_id = c.ledger_id
      )
    GROUP BY c.user_id
)
UPDATE pm_points.member_balances b
SET verified_leaves = coalesce(o.verified_leaves, 0),
    accepted_decompositions = coalesce(o.accepted_decompositions, 0)
FROM (
    SELECT mb.user_id, o.verified_leaves, o.accepted_decompositions
    FROM pm_points.member_balances mb
    LEFT JOIN outcomes o USING (user_id)
) o
WHERE b.user_id = o.user_id;

CREATE INDEX IF NOT EXISTS idx_member_balances_board
    ON pm_points.member_balances (total_score DESC, member_login, user_id);

CREATE INDEX IF NOT EXISTS idx_pool_ledger_time
    ON pm_points.pool_ledger (created_at DESC, entry_id DESC);

CREATE INDEX IF NOT EXISTS idx_experiment_evaluations_claim_policy_time
    ON pm_points.experiment_evaluations (policy, occurred_at, event_key)
    WHERE event_kind = 'claim';
