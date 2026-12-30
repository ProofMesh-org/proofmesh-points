# proofmesh-points

Private scoring and settlement service for ProofMesh. Run on a trusted loopback interface with a dedicated UTF-8 PostgreSQL 16 database. The Host and operations backend are its clients. Keep this repository, the SQL tables, model files and raw evidence private.

## Start a service

Use Python 3.11 or newer. Provide `POINTS_DATABASE_URL` and a random `POINTS_SERVICE_TOKEN` through the service manager. Startup takes a PostgreSQL advisory lock and applies the numbered migrations to `pm_points`. The database role needs access to create this schema and its objects on first use.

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

The default dynamic policy uses vectorized NumPy scoring. To supply trained multipliers, install the `lightgbm` extra and set `POINTS_LIGHTGBM_MODEL` to a trusted local model compatible with the feature order in `strategies.py`. No trained weights are bundled.

```sh
pm-points replay --days 7 --policy hybrid_blend
pm-points replay --input history.jsonl --days 14 --policy boost_dynamic_v1
```

Replay reads recorded claims or JSONL rows with `occurred_at`, `features` and optional `awarded_score`. It creates no live awards.

## Verification

Use disposable databases. Tests and load generation write real records. Set `POINTS_TEST_DATABASE_URL` for pytest. For benchmarking, start a separate service on port 18767 against a fresh database. The benchmark checks that each measured award matches its quote.

```sh
python -m pytest -q
python scripts/benchmark_points.py --isolated-test-db --samples 200 --batch 50
python scripts/benchmark_points.py --isolated-test-db --samples 200 --batch 200
```

`scripts/verify_dual_mode_e2e.py` targets an isolated Host and Points pair with a seeded member and claimable work. It switches mode and creates awards. Provide `E2E_ADMIN_TOKEN`, `E2E_MEMBER_TOKEN`, `POINTS_SERVICE_TOKEN` and `PROOFMESH_PMEV_SETTLEMENT_TOKEN`. The optional `--host-outbox` case also requires `PROOFMESH_DATABASE_URL`, `PROOFMESH_RUST_PG_SCHEMA` and `POINTS_DATABASE_URL` and inserts synthetic proof evidence. It exercises actual settlement and does not run Lean.
