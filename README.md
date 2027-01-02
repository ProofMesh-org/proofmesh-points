# proofmesh-points

Private scoring and settlement service for ProofMesh. Run on a trusted loopback interface with a dedicated UTF-8 PostgreSQL 16 database. The Host and operations backend are its clients. Keep this repository, the SQL tables, model files and raw evidence private.

## Start a service

Use Python 3.11 or newer. Provide `POINTS_DATABASE_URL` and a random `POINTS_SERVICE_TOKEN` through the service manager. `PM_POINTS_MAX_RETRYABLE_FUTURE_SKEW_SECS` optionally sets the bounded future-receipt retry window. It defaults to 300 seconds and accepts values from 0 through 86,400 seconds. Startup takes a PostgreSQL advisory lock and applies the numbered migrations to `pm_points`. The database role needs access to create this schema and its objects on first use.

```sh
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install '.[test]'
OPENBLAS_NUM_THREADS=1 pm-points serve --port 8765
```

Check `GET /v1/health` for the current policy and epoch. Route stdout to a rotated JSONL file under `/var/lib/proofmesh/archive/points/` for Vector. Keep process logs on stderr. Only allow trusted clients to contact the service. Even read routes can establish an individual quote using caller-supplied features. The browser and MCP client should contact the Host.

Set `PROOFMESH_POINTS_SERVICE_URL` and `PROOFMESH_POINTS_SERVICE_TOKEN` in the Host. Its default `PROOFMESH_SCORING_MODE=legacy` is the native Host calculation. Read the effective mode and version with authenticated `GET /api/admin/settings`. For an online switch send `{"key":"scoring_mode","expected":N,"value":"microservice"}` with the observed integer version to the same admin route. Return to `legacy` with the new version. Changing the service policy alone does not enable it on the Host.

## Quoting and settlement

- `POST /v1/quotes` takes a user ID and 1–200 targets with unique keys and authoritative metadata. Use `node:<task>:<node>` for proofs and `decomp:<task>:<node>` for decompositions. If either ID contains a colon, use `node2:<task UTF-8 byte count>:<task><node>` or the equivalent `decomp2:` form. For example, `("a:b", "c")` becomes `node2:3:a:bc` and `("a", "b:c")` becomes `node2:1:ab:c`. POST also accepts the old concatenated label with both matching ID fields and returns the canonical key. Use distinct idempotency keys for distinct contributions, even when their old labels coincide.
- The short `GET /v1/quotes?user_id=…&target_keys=…` form requires unambiguous keys and uses defaults for missing features. Use POST for IDs containing commas. The durable key is the user plus target. A worker caches the public result until the database expiry. A quote is valid for three hours across restarts and policy changes.
- Supply `member_login` on quotes to identify self-solves. Without a login, scoring accepts a bare user name or a `<member>:<worker>` label. It treats `github:`, `gitlab:`, `google:`, `oauth:` and `oidc:` user IDs as opaque provider IDs. Claims require a login.
- A read does not debit the pool. The Host marks confirmed leases to track exposure. Expired quotes are archived on renewal so delayed settlement can use the original trusted verification timestamp. Retain history for at least the maximum outbox delay.
- `POST /v1/claims` and all `/admin/v1/*` calls require the service secret as a Bearer token or `X-Points-Token`. Only the verification authority may assert evidence. For `PROOF_SOLVED` and `DECOMP_ACCEPTED`, include the task, node, verdict and Unix `settled_at` in evidence. Reuse the original body and idempotency key after transport failures. A changed payload under the same key returns 409. A locked claim waiting for replenishment returns 503 for retry. All successful debits, credits, quote consumption and decisions commit together.
- For PMEV, configure a separate `PROOFMESH_PMEV_SETTLEMENT_TOKEN` in the Host and trusted local coordinator. Send a Bearer-authenticated `POST /internal/verifiers/settle-window` with UTC `window_start` at minute 00 or 30 and a complete `workers` array after the window closes. Each entry carries `worker_id`, `user_id`, `member_login`, `uptime_ratio`, `env_fault_count`, `timeout_reject_count`, `verified_jobs_weighted`, `sandbox_ok` and `lcas_warm`. Retry the same window with the same roster. Uptime estimates and settlement use the configured half-hour slice. The first eligible claim reserves the sum of independently rounded shares. If free funds cannot cover that sum, Points returns 503 before recording the window or decision. The admin pool balance includes unpaid shares, so only `available_balance - reserved` is free for other windows. Each credit reduces both balances. Retry HTTP 503 with the same payload and key after replenishment, including for windows opened before reservations were introduced.
- The solve, compute and experiment buckets start at 65%, 25% and 10% of capacity. Only locked solve claims may use the 15% reserve. Compute allocates 30% of its half-hour budget to eligible standby and 70% by work. The experiment pool cannot overdraw. Reads expose `/v1/leaderboard`, `/v1/members/{user_id}/quota-snapshot` and `/v1/incentive-policy-public`.

### Split settlements and rollout

Migration 009 leaves `pm_points.policy_settings.subtree_enabled` false.
The default keeps legacy per-leaf settlement and quote matching. The service
returns HTTP 503 for eligible new-format tree receipts or invalidations while disabled.
A replay of a settled decision still returns the stored response. Only use
the following opt-in on a fresh isolated ledger and matching Host test schema,
with both producers and consumers stopped. Never toggle a live deployment.

```sql
UPDATE pm_points.policy_settings SET subtree_enabled=true WHERE singleton;
```

Enable the Host's corresponding `points_subtree_policy.enabled` setting,
verify one affected row on each side, then start the matching versions with
empty in-process caches. For an upgrade, drain the old outbox before changing
either component. Stop issuing old decomposition quotes and check outstanding
locks before accepting new FULL receipts. Pre-upgrade legacy decomposition
quotes can lock a zero price for three hours. A merge finalized during that
window still matches the old quote, even if delivered after it expires.
Reconcile such receipts before switching. Require a fresh successful FULL
receipt for the current tree.
An HTTP success, an accepted proposal, a verified descendant, or a preflight
status alone does not constitute that evidence. A trusted Lean FULL receipt
can be written during preflight. It does not certify external publication.
A proof receipt contains a
`subtree_path` from the owning root through the credited node, inclusive.
Each item supplies the node ID, difficulty and count of live direct children
at settlement. Include open siblings. Exclude pruned branches and DAG references.
For a pure shared-child split the owning child count is zero. Do not send
a dividend for it. A shared reference cannot mint another proof receipt.
Only the trusted Host may construct the path or attest to a merge.
At the first split, the Host freezes the root difficulty. Include this value
as `evidence.root_budget_difficulty` on each subsequent proof or merge and
as top-level `root_budget_difficulty` on invalidations. This preserves the
ceiling when a replanned direct proof arrives before the older leaf event.
Delivery order still matters for the distribution among contributors.
Require serialized per-task delivery, including retries. An older proof
must settle before a replanned direct proof can use the remainder.

```json
{"claim_type":"DECOMP_ACCEPTED","idempotency_key":"merge-42","user_id":"alice","member_login":"alice","target_key":"decomp:t:r","difficulty":"normal","evidence":{"task_id":"t","node_id":"r","node_version":3,"verifier_verdict":"ACCEPTED","merged":true,"root_budget_difficulty":"normal","subtree_path":[{"node_id":"r","difficulty":"normal","child_count":2}],"self_decomposed":false,"reduction_bps":10000}}
```

A decomposition quote is an estimate conditional on a merge. Early and old
per-leaf claims return `PENDING_SUBTREE_MERGE` without consuming quotes or
crediting balances. Send a separate request key for the completed merge.
Use a new v3 merge key distinct from any v2 acceptance, even if the old
decision was pending. Keep the public target and the quote key unchanged.
Only one generation of a split can have an outstanding award. A later
FULL merge may pay a strictly higher version once every older dividend
for that node has been reversed. The original credit and quote stay spent.
Later credits use an internal `split-v<version>:` prefix on the ledger
target. The service checks the original task and node in each receipt under
the task and target locks. This exception never applies to proof credits.
The subtree budget comes from the original
difficulty (2, 6 or 14 points). Each fork reserves at most one fifth for the
splitter per eligible merge, subject to gross spending across all versions.
Divide the remaining four fifths among the direct children, bounded
by each child's difficulty. Floor each operation to cents. A single successor
inherits up to the full budget and generates no dividend. Repeated templates
earn no dividend. Use the effective reduction in basis points (0 to 10000,
default 10000), divide by four for a wholly self-solved subtree, and divide by
one plus the number of confirmed tautological splits. A deeply nested branch may have
less than one cent left, in which case settlement grants zero. These ceilings apply to every
live policy, locked quote and fallback. An unsplit proof keeps the original quote.

New requests to `/v1/claims` accept up to 1800 UTF-8 bytes in `idempotency_key`.
For `SPLIT_INVALIDATED`, `task_id` and `node_id` each accept up to 512 UTF-8
bytes. When subtree settlement is enabled, the same bound applies to the
task ID and every node ID in the proof or merge path, including ancestors.
Oversized new budget keys return HTTP 422 before any ledger changes.
Stored decisions still replay by their original key, and changing the payload
for a stored key still returns HTTP 409.

The authenticated Host posts a confirmed invalidation to `/v1/claims`.

```json
{"claim_type":"SPLIT_INVALIDATED","idempotency_key":"prune-42","user_id":"alice","member_login":"alice","task_id":"t","node_id":"r","node_version":3,"reason":"REPLAN","root_budget_difficulty":"normal"}
```

An ordinary `REPLAN` cancels a generation without adding a strike.
Use `TAUTOLOGICAL_SPLIT` only after confirmation. Keep the original split
version and author. The service records one invalidation per task, node and
version. It reverses the matching split credits atomically, preserves proof
credits, and prevents a delayed merge from paying that version. It reports
`low_quality_split_penalty` in the response and the private Host quota
snapshot. Reversals refund the funding pools without resetting branch spending.
For a later confirmation send a separate reason-specific idempotency key
with the same owner and version. This upgrades one replan, adds one strike
and never repeats the refund. If the replan omitted the frozen root difficulty,
the confirmation can supply it for future settlements. An existing freeze is
never overwritten. Later replans cannot downgrade a confirmation.
Old retries return the original decision, including the original strike count.
Before rollout reconcile any previously exported Host strike counters against
confirmed incidents only. Historical replays do not correct external counters.

Migration 007 preserves earlier balances and exact retries. A pre-upgrade
payment history without branch budgets blocks fresh claims for that task
(`REJECTED_UNMIGRATED_SUBTREE`). Reconcile those histories before enabling
settlement on existing tasks. Old credits missing task, node or version need
manual reconciliation. Rebuild verified gross spending for the entire
lineage, including reversed early boost awards and per-leaf shares. A
missing branch budget or insufficient recorded gross spending still blocks
a replacement dividend. Never initialize a paid task with a fresh budget.
When the policy is enabled, proof receipts must
include a path, even for a direct root. Do not mix old and new producers.
On rollback, stop producers first. Drain and reconcile pending events while
the matching consumer stays enabled, then stop the consumer and preserve both
databases. Restoring only one side can leave pending invalidations unprocessed.

When a split root is replanned as a direct proof, the Host supplies the
same root ID, a node version and an explicit one-element path. The new
award uses the remaining budget after gross payments to the old tree.
Changing difficulty cannot replenish that budget.

The three-hour lock applies to the base quote. For proof nodes, the
`base_quote_subject_to_subtree_cap` hint explains that available subtree
budgets can reduce the payout. A `GRANTED_LOCKED_QUOTE` decision identifies
the pricing source. Display `awarded_score` for the actual payout.

Migration 008 upgrades the two-column B-tree index from early 007 installations
to the task hash index. It skips databases already using the hash index. The
migration runner tracks versions only, so leave the recorded 007 row in place.
Pause writers, back up the ledger and rehearse on a copy before upgrading.
The index replacement takes a table lock and can exceed the default five-second
command timeout on a large ledger. A timeout rolls back the migration. Verify
versions 008 and 009, the hash index and the policy flag before resuming consumption.

Run `python -m pytest -q tests/test_subtree_budgets.py tests/test_split_invalidations.py`
with `POINTS_TEST_DATABASE_URL` pointing to a disposable PostgreSQL 16 instance
with database creation privileges. The offline replay also works without a DSN.

### Reversing an award

Send an authenticated `POST /v1/claims` with a new request key and exactly one original reference. Use the original response's `ledger_event_id` as `original_ledger_id`, or replace that field with `original_idempotency_key`.

```json
{"claim_type":"REVERSAL","idempotency_key":"undo-42","original_ledger_id":"led_example"}
```

A successful reversal returns `decision_code="REVERSED"` and a negative `awarded_score`. The original remains settled and its quote stays consumed. Each funding pool gets its recorded debit back, with any excess above capacity recorded separately as `CAPACITY_OVERFLOW`. Paid compute shares return to free funds and unpaid reservations stay intact. Retry the identical request for the original reversal response. An unknown credit returns 404. A changed request under an existing key, a second reversal, a reversal of a reversal or inconsistent accounting returns 409.

### Host quota cache

Use the same service authentication for `GET /v1/quota-snapshot?member_login=alice&member_login=bob`. Supply up to 200 exact logins. The response groups balances by login, preserves first-request order and gives unknown logins zero extra leases. Omit the batch to page through all logins in ascending order. Set `limit` from 1 to 200 (default 100) and pass each non-null `next_after` as `after` for the next page.

```json
{"snapshot_ts":"2026-12-30T00:00:00Z","policy_epoch":"initial","members":[{"member_login":"alice","extra_leases":1,"low_quality_split_penalty":0}],"next_after":null}
```

Each page reads balances and policy epoch together. Cache briefly, refresh on epoch change and fall back to the Host default quota on failure.

### Settlement telemetry

Deploy the matching Host and Vector decision-code allowlist together.
The collector needs `REVERSED`, `PENDING_SUBTREE_MERGE`, `SPLIT_INVALIDATED`
and `SPLIT_ALREADY_INVALIDATED`. The last two report non-monetary decisions
with zero score, even when a first notice has `granted=true`.
Deduplicate JSON lines by `event_id`. Award, reversal and split notice retries preserve the opaque ID and decision timestamp. Incomplete historical awards still replay their original HTTP response without synthesizing missing telemetry. Other observations have independent IDs. A retryable pool shortfall emits `points.claim.failed` with `granted=false`, `decision_code="RETRYABLE_POOL_SHORTFALL"` and the funding pool. The HTTP 503 leaves the request key available for retry.

Telemetry is best effort. Each process sends events to a daemon writer through a 1,024-entry FIFO queue. If a sink stalls and the queue fills, new events are discarded and counted by `events.dropped_events()`. Shutdown waits up to one second for pending write attempts. Use the ledgers for authoritative settlement history.

## Experiments and replay

`GET /admin/v1/pools`, `GET /admin/v1/pools/{pool_id}/ledger` and `GET /admin/v1/experiments` expose the operational view. Patch settings through `POST /admin/v1/policy`. The following example uses a legacy baseline, an isolated shadow run, a cohort with a baseline floor, and a task-specific override. Existing quotes survive policy updates.

```json
{
  "active_mode": "legacy_v1",
  "shadow_policies": ["boost_dynamic_v1"],
  "cohorts": [{"members": ["sample-user"], "policy": "hybrid_blend"}],
  "task_slices": [{"task_id": "sample-task", "policy": "boost_dynamic_v1"}]
}
```

For concurrent edits, send only changed fields and include the `policy_epoch` read from `GET /admin/v1/experiments` as `expected_policy_epoch`. A stale epoch returns 409 with the current `detail.policy_epoch` and rolls back the entire request. Refresh and review the changes before resubmitting. Omitting the epoch keeps unconditional patch behavior. Only a changed policy advances the epoch.

Use the same endpoint to adjust pools. Generate a distinct `idempotency_key` per adjustment and reuse it on retries, including after a timeout.

```json
{"pool_adjustments":[{"pool_id":"solve_pool","delta":50,"idempotency_key":"top-up-20261230-01"}]}
```

Each key identifies one pool, requested delta and optional refill rate. Reuse with different values returns 409. The original `pool_adjustments` receipt includes the ledger entry ID, requested and effective deltas, balance and refill rate after the adjustment. Unkeyed adjustments apply on every request. Keys cover individual adjustments only. The epoch check runs first, and the response reports the current policy.

The write response keeps policy fields and returns empty `series` and `metrics`. Read comparisons with `GET /admin/v1/experiments?limit=500` (1–2,000 points per policy, default 500). Larger seven-day series are split into chronological groups of roughly equal sample counts. Each point sums the group's awards and shows its closing timestamp, cumulative score and virtual balance. Metrics cover all seven days regardless of the limit. Responses must fit below the Dashboard's 4 MiB cap. An oversized policy response returns 413 before commit.

The default dynamic policy uses vectorized NumPy scoring. To supply trained multipliers, install the `lightgbm` extra and set `POINTS_LIGHTGBM_MODEL` to a trusted local model compatible with the feature order in `strategies.py`. No trained weights are bundled.

```sh
pm-points replay --days 7 --policy hybrid_blend
pm-points replay --input history.jsonl --days 14 --policy boost_dynamic_v1
```

Replay reads recorded claims or JSONL rows with `occurred_at`, `features` and optional `awarded_score`. It creates no live awards.

## Verification

Use disposable databases. Tests and load generation write real records. Set `POINTS_TEST_DATABASE_URL` to a PostgreSQL 16 test database URL with the database name in the path. The migration, concurrency and staging checks require a test role with `CREATEDB`. They create and drop uniquely named scratch databases on that server. Install the test extra for HTTPX. The staging verifier replays simulated receipts through the in-process API, restarting the app and its connection pool to test durable quotes. It needs no running Host or live service token. For benchmarking, start a separate service on port 18767 against a fresh database. The benchmark checks that each measured award matches its quote.

```sh
python -m pytest -q
scripts/verify_staging_invariants.py
python scripts/benchmark_points.py --isolated-test-db --samples 200 --batch 50
python scripts/benchmark_points.py --isolated-test-db --samples 200 --batch 200
```

`scripts/verify_dual_mode_e2e.py` targets an isolated Host and Points pair with a seeded member and claimable work. It switches mode and creates awards. Provide `E2E_ADMIN_TOKEN`, `E2E_MEMBER_TOKEN`, `POINTS_SERVICE_TOKEN` and `PROOFMESH_PMEV_SETTLEMENT_TOKEN`. The optional `--host-outbox` case also requires `PROOFMESH_DATABASE_URL`, `PROOFMESH_RUST_PG_SCHEMA` and `POINTS_DATABASE_URL` and inserts synthetic proof evidence. It exercises actual settlement and does not run Lean.
