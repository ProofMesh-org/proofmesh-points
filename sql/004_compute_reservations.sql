-- Reserved points remain part of the pool until disbursed. Existing windows
-- have reserved = 0 and can still draw on uncommitted funds when retried.
ALTER TABLE pm_points.pools
    ADD COLUMN reserved NUMERIC(18, 2) NOT NULL DEFAULT 0,
    ADD CONSTRAINT compute_reservation_funded CHECK (
        CASE WHEN pool_id = 'compute_pool' THEN reserved BETWEEN 0 AND available_balance
             ELSE reserved = 0 END
    );
