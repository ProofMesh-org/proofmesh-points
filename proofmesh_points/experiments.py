"""Route live pricing and record isolated, replayable policy evaluations."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import json

from .strategies import POLICIES, canonical, evaluate_batch, numeric


@dataclass(frozen=True, slots=True)
class Pricing:
    score: Decimal
    baseline_score: Decimal
    experiment_delta: Decimal
    policy: str
    epoch: str


@dataclass(frozen=True)
class PolicyConfig:
    active_mode: str = "boost_dynamic_v1"
    epoch: str = "initial"
    shadow_policies: tuple[str, ...] = ()
    cohorts: tuple[dict, ...] = ()
    task_slices: tuple[dict, ...] = ()


def validate_experiments(shadow_policies, cohorts, task_slices) -> None:
    def valid_policy(policy):
        return isinstance(policy, str) and policy in POLICIES

    groups = ((shadow_policies, 5), (cohorts, 20), (task_slices, 100))
    if any(not isinstance(value, (list, tuple)) or len(value) > limit for value, limit in groups):
        raise ValueError("Invalid experiment configuration")
    if any(not valid_policy(policy) for policy in shadow_policies):
        raise ValueError("Unknown shadow policy")
    for cohort in cohorts:
        if not isinstance(cohort, dict) or not valid_policy(cohort.get("policy")):
            raise ValueError("Unknown cohort policy")
        members = cohort.get("members")
        if (not isinstance(members, list) or not 1 <= len(members) <= 5
                or any(not isinstance(member, str) or not member.strip() for member in members)):
            raise ValueError("A cohort must specify one to five member identifiers")
    for task_slice in task_slices:
        if (not isinstance(task_slice, dict) or not valid_policy(task_slice.get("policy"))
                or not isinstance(task_slice.get("task_id"), str) or not task_slice["task_id"]
                or ("node_id" in task_slice and not isinstance(task_slice["node_id"], str))):
            raise ValueError("Invalid task slice")


def _json_field(value):
    return json.loads(value) if isinstance(value, str) else value


async def load_config(conn) -> PolicyConfig:
    row = await conn.fetchrow("""
        SELECT active_mode, policy_epoch, shadow_policies, cohorts, task_slices
        FROM pm_points.policy_settings WHERE singleton
    """)
    if row is None:
        return PolicyConfig()
    return PolicyConfig(
        row["active_mode"], row["policy_epoch"], tuple(_json_field(row["shadow_policies"])),
        tuple(_json_field(row["cohorts"])), tuple(_json_field(row["task_slices"])),
    )


def features_for(target, user_id, member_login="", user_features=None):
    profile = {key: numeric(value) for key, value in (user_features or {}).items()
               if key in {"success_rate", "current_load"}}
    return {**profile, **target, "user_id": user_id, "member_login": member_login}


def _route(config, feature, identities):
    for task_slice in config.task_slices:
        if feature.get("task_id") == task_slice["task_id"] and (
            not task_slice.get("node_id") or feature.get("node_id") == task_slice["node_id"]
        ):
            return task_slice["policy"], "slice"
    for cohort in config.cohorts:
        if identities.intersection(canonical(member) for member in cohort["members"]):
            return cohort["policy"], "cohort"
    return config.active_mode, None


def price_features(config: PolicyConfig, features, theta: float) -> list[Pricing]:
    baseline = evaluate_batch("legacy_v1", features, theta)
    if not config.cohorts and not config.task_slices:
        policy = config.active_mode
        scores = baseline if policy == "legacy_v1" else evaluate_batch(policy, features, theta)
        zero = Decimal(0)
        return [Pricing(price, base, zero, policy, config.epoch)
                for price, base in zip(scores, baseline, strict=True)]
    results: list[Pricing | None] = [None] * len(features)
    routed: dict[str, list[tuple[int, str | None]]] = {}
    for index, feature in enumerate(features):
        identities = {canonical(feature.get("user_id")), canonical(feature.get("member_login"))} - {""}
        policy, assignment = _route(config, feature, identities)
        routed.setdefault(policy, []).append((index, assignment))
    for policy, members in routed.items():
        scores = evaluate_batch(policy, [features[index] for index, _ in members], theta)
        for (index, assignment), score in zip(members, scores, strict=True):
            if assignment == "cohort":
                score = max(score, baseline[index])
            premium = max(Decimal("0"), score - baseline[index]) if assignment else Decimal("0")
            results[index] = Pricing(score, baseline[index], premium, policy, config.epoch)
    return results


async def price_batch(conn, targets, user_id, *, member_login="", user_features=None,
                      theta=1.0, config=None) -> list[Pricing]:
    config = config if config is not None else await load_config(conn)
    features = [features_for(target, user_id, member_login, user_features) for target in targets]
    return price_features(config, features, theta)


async def _record(conn, event_kind, event_key, policy, feature, baseline, simulated, awarded,
                  *, shadow=False):
    inserted = await conn.fetchval("""
        INSERT INTO pm_points.experiment_evaluations
            (event_kind, event_key, policy, user_id, task_id, features,
             baseline_score, simulated_score, awarded_score)
        VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9)
        ON CONFLICT DO NOTHING RETURNING occurred_at
    """, event_kind, event_key, policy, feature["user_id"], feature.get("task_id"),
        json.dumps(feature, default=str), baseline, simulated, awarded)
    if inserted is None or not shadow or event_kind != "claim":
        return
    pool = await conn.fetchrow("""
        SELECT max_capacity, refill_per_hour
        FROM pm_points.pools WHERE pool_id = $1
    """, "compute_pool" if feature.get("claim_type") == "VERIFIER_UPTIME_30M" else "solve_pool")
    pool_key = policy
    if feature.get("claim_type") == "VERIFIER_UPTIME_30M":
        pool_key = f"{policy}:compute"
    await conn.execute("""
        INSERT INTO pm_points.experiment_shadow_pools (policy, balance, updated_at)
        VALUES ($1, $2, $3) ON CONFLICT DO NOTHING
    """, pool_key, pool["max_capacity"], inserted)
    row = await conn.fetchrow("""
        SELECT balance, updated_at FROM pm_points.experiment_shadow_pools
        WHERE policy = $1 FOR UPDATE
    """, pool_key)
    elapsed = max(0, (inserted - row["updated_at"]).total_seconds())
    balance = min(pool["max_capacity"],
                  row["balance"] + Decimal(str(elapsed)) * pool["refill_per_hour"] / 3600)
    paid = simulated if 0 <= simulated <= balance else Decimal("0")
    remainder = balance - paid
    await conn.execute("""
        UPDATE pm_points.experiment_shadow_pools
        SET balance = $2, updated_at = GREATEST(updated_at, $3) WHERE policy = $1
    """, pool_key, remainder, inserted)
    await conn.execute("""
        UPDATE pm_points.experiment_evaluations SET virtual_balance = $4, awarded_score = $5
        WHERE event_kind = $1 AND event_key = $2 AND policy = $3
    """, event_kind, event_key, policy, remainder, paid)


async def record_evaluations(conn, event_kind, event_key, target, pricing, user_id, *,
                             member_login="", user_features=None, theta=1.0, config=None,
                             awarded_score=None):
    await record_batch(conn, event_kind, [(event_key, target, pricing, awarded_score)], user_id,
                       member_login=member_login, user_features=user_features,
                       theta=theta, config=config)


async def record_batch(conn, event_kind, entries, user_id, *, member_login="",
                       user_features=None, theta=1.0, config=None):
    if not entries:
        return
    config = config if config is not None else await load_config(conn)
    features = [
        {**features_for(target, user_id, member_login, user_features), "theta": theta}
        for _, target, _, _ in entries
    ]
    policies = sorted({"legacy_v1", *config.shadow_policies})
    simulated = {name: evaluate_batch(name, features, theta) for name in policies}
    if event_kind == "quote":
        # Store comparison rows in one SQL statement. Send features once per
        # target, even when multiple shadow policies share the same input.
        scores = {"actual": [entry[2].score for entry in entries], **simulated}
        await conn.execute("""
            INSERT INTO pm_points.experiment_evaluations
                (event_kind, event_key, policy, user_id, task_id, features,
                 baseline_score, simulated_score)
            SELECT 'quote', t.key, p.name, $1, t.feature->>'task_id', t.feature,
                   t.baseline, ($6::numeric[])[((p.ord-1)*$7+t.ord)::int]
            FROM unnest($2::text[], $3::jsonb[], $4::numeric[])
                WITH ORDINALITY AS t(key, feature, baseline, ord)
            CROSS JOIN unnest($5::text[]) WITH ORDINALITY AS p(name, ord)
            ON CONFLICT DO NOTHING
        """, user_id, [entry[0] for entry in entries],
             [json.dumps(feature, default=str) for feature in features],
             [entry[2].baseline_score for entry in entries], list(scores),
             [score for series in scores.values() for score in series], len(entries))
        return
    async with conn.transaction():
        for index, (event_key, _, pricing, awarded) in enumerate(entries):
            feature = features[index]
            await _record(conn, event_kind, event_key, "actual", feature,
                          pricing.baseline_score, pricing.score, awarded)
            for policy in policies:
                score = simulated[policy][index]
                if feature.get("claim_type") == "VERIFIER_UPTIME_30M":
                    score = Decimal(str(awarded or 0))
                await _record(conn, event_kind, event_key, policy, feature, pricing.baseline_score,
                              score, None, shadow=True)


@dataclass
class _Metrics:
    total: float = 0.0
    clearance: float = 0.0
    bottlenecks: int = 0
    key_progress: int = 0
    drain: float = 0.0
    healthy_hours: float = 0.0

    def add(self, features, score):
        self.total += score
        kind = features.get("claim_type", "PROOF_SOLVED")
        if kind == "VERIFIER_UPTIME_30M":
            if score > 0 and numeric(features.get("env_fault_count")) == 0:
                self.healthy_hours += numeric(features.get("healthy_core_hours"), numeric(features.get("cores"), 1) / 2)
            return
        if not score:
            return
        critical = numeric(features.get("blocked_descendants")) > 0
        if kind == "PROOF_SOLVED" and critical:
            self.key_progress += 1
            if numeric(features.get("stalled_hours")) >= 24:
                self.bottlenecks += 1
                self.clearance += numeric(features.get("clearance_hours"), numeric(features.get("stalled_hours")))
        is_quick = features.get("time_to_solve_seconds") is not None and numeric(features["time_to_solve_seconds"]) <= 180
        if _low_value(features, is_quick):
            self.drain += score

    def report(self):
        return {
            "total_score": self.total,
            "stalled_clearance_hours": self.clearance / self.bottlenecks if self.bottlenecks else None,
            "key_progress_per_100_points": 100 * self.key_progress / self.total if self.total else 0,
            "low_value_drain_pct": 100 * self.drain / self.total if self.total else 0,
            "healthy_compute_core_hours": self.healthy_hours,
        }


def metrics(samples):
    """Measure observed progress and healthy capacity, grouped by evaluation policy."""
    summary = _Metrics()
    for features, score in samples:
        summary.add(features, score)
    return summary.report()


def _low_value(features, is_quick):
    parent = canonical(features.get("parent_author"))
    return (
        features.get("same_template") is True or features.get("self_decomposed") is True
        or bool(parent and parent == canonical(features.get("member_login")))
        or (is_quick and features.get("difficulty") == "chore")
    )


def add_retention(by_policy):
    baseline = by_policy.get("legacy_v1", {}).get("healthy_compute_core_hours")
    for sample in by_policy.values():
        sample["healthy_compute_retention_pct"] = (
            100 * (sample["healthy_compute_core_hours"] / baseline - 1) if baseline else None
        )


DEFAULT_SERIES_LIMIT = 500
MAX_SERIES_LIMIT = 2000


async def experiment_summary(conn, *, limit=DEFAULT_SERIES_LIMIT):
    """Stream all seven days for metrics, keeping only bounded per-policy buckets."""
    if not 1 <= limit <= MAX_SERIES_LIMIT:
        raise ValueError("Invalid experiment series limit")
    query = """
        SELECT occurred_at, policy, awarded_score, virtual_balance, features,
               ntile($1) OVER (PARTITION BY policy ORDER BY occurred_at, event_key) AS bucket
        FROM pm_points.experiment_evaluations WHERE event_kind = 'claim'
          AND occurred_at >= now() - INTERVAL '7 days' AND policy = ANY($2::text[])
        ORDER BY policy, occurred_at, event_key
    """
    series = {}
    summaries = {}
    async with conn.transaction():
        async for row in conn.cursor(query, limit, ["actual", *POLICIES], prefetch=512):
            policy = row["policy"]
            if policy not in summaries:
                summaries[policy] = _Metrics()
                series[policy] = []
            score = float(row["awarded_score"] or 0)
            summary = summaries[policy]
            summary.add(_json_field(row["features"]), score)
            # Each bucket shows its total award and closing timestamp and balance.
            points = series[policy]
            if row["bucket"] > len(points):
                points.append({"score": 0.0})
            point = points[-1]
            point["score"] += score
            point["timestamp"] = row["occurred_at"].isoformat()
            point["cumulative_score"] = summary.total
            point["virtual_balance"] = float(row["virtual_balance"]) if row["virtual_balance"] is not None else None
    report = {policy: summary.report() for policy, summary in summaries.items()}
    add_retention(report)
    return {"series": [{"policy": policy, "points": values} for policy, values in series.items()],
            "metrics": report, "available_policies": sorted(POLICIES)}
