-- Only keyed adjustments need replay state. Keep existing ledger rows intact.
CREATE TABLE pm_points.admin_adjustments (
    idempotency_key TEXT PRIMARY KEY,
    entry_id BIGINT NOT NULL UNIQUE REFERENCES pm_points.pool_ledger(entry_id),
    requested_delta NUMERIC(18, 4) NOT NULL,
    requested_refill_per_hour NUMERIC(18, 4),
    refill_per_hour_after NUMERIC(18, 4) NOT NULL
);
