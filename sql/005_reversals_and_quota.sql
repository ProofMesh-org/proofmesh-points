-- Originals retain their contribution uniqueness and quote consumption.
ALTER TABLE pm_points.credit_ledger
    ADD COLUMN reverses_ledger_id TEXT REFERENCES pm_points.credit_ledger(ledger_id),
    ADD CONSTRAINT valid_reversal CHECK (
        (claim_type = 'REVERSAL') = (reverses_ledger_id IS NOT NULL)
        AND (reverses_ledger_id IS NULL OR
             (reverses_ledger_id <> ledger_id AND awarded_score < 0))
    );

CREATE UNIQUE INDEX uq_credit_reversal ON pm_points.credit_ledger (reverses_ledger_id)
    WHERE reverses_ledger_id IS NOT NULL;
CREATE INDEX idx_pool_disbursements ON pm_points.pool_ledger (ref_claim_id)
    WHERE reason_kind = 'CLAIM_DISBURSE';
CREATE INDEX idx_member_balances_login ON pm_points.member_balances (member_login);
