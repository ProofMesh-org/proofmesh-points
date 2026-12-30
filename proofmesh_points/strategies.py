"""Private scoring plugins. Only quote amounts and public labels cross the API."""

from __future__ import annotations

import math
import os
import re
from collections.abc import Callable, Mapping, Sequence
from decimal import ROUND_HALF_UP, Decimal
from functools import lru_cache

import numpy as np

DIFFICULTIES = {"chore": 2, "normal": 6, "hard": 14}
SCORE_LIMIT = 84.0
Feature = Mapping[str, object]
VectorScorer = Callable[[Sequence[Feature], float], np.ndarray]


def numeric(value: object, default: float = 0.0) -> float:
    if value is None:
        return default
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return result if math.isfinite(result) else default


@lru_cache(maxsize=1024)
def points(value: float) -> Decimal:
    # Drop binary64 arithmetic noise at half cents (e.g. 2.7449999999999997).
    return Decimal(format(value, ".15g")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def canonical(value: object) -> str:
    return str(value or "").strip().lower()


def _host_member(value: object) -> str:
    return str(value or "").split(":", 1)[0].strip()


def _visible_source(statement: str) -> str:
    """Match comment handling used by the host's contribution calculator."""
    out = []
    depth = 0
    index = 0
    while index < len(statement):
        if statement.startswith("/-", index):
            if depth == 0:
                out.append(" ")
                index += 1
            depth += 1
            index += 2
        elif statement.startswith("-/", index):
            if depth == 0:
                return statement
            depth -= 1
            index += 2
        elif depth == 0 and statement.startswith("--", index):
            out.append(" ")
            end = statement.find("\n", index)
            index = len(statement) if end == -1 else end
        else:
            if depth == 0:
                out.append(statement[index])
            index += 1
    return statement if depth else "".join(out)


def repeated_template(siblings: Sequence[str]) -> bool:
    if len(siblings) < 2:
        return False

    def template(statement: str) -> tuple:
        return tuple(
            None if token.isdecimal() else token
            for token in re.findall(r"\w+|[^\s\w]", _visible_source(statement))
        )

    first = template(siblings[0])
    return all(template(statement) == first for statement in siblings[1:])


def ancestor_score(leaf_score: float, depth: int, same_author: bool) -> float:
    return math.ldexp(leaf_score * 0.2, -depth) * (0.25 if same_author else 1.0)


def legacy_contributions(nodes: Sequence[Feature]) -> dict[str, float]:
    """Return host-equivalent member totals for a task's node history."""
    by_id = {node["node_id"]: node for node in nodes}
    children: dict[object, list[str]] = {}
    for node in nodes:
        if node.get("status") != "PRUNED":
            children.setdefault(node.get("parent_node_id"), []).append(str(node.get("statement", "")))
    repeated = {key for key, statements in children.items() if repeated_template(statements)}
    totals: dict[str, float] = {}
    for leaf in nodes:
        solver = _host_member(leaf.get("contributor"))
        if leaf.get("status") != "VERIFIED" or not solver:
            continue
        base = DIFFICULTIES[leaf["difficulty"]]
        totals[solver] = totals.get(solver, 0.0) + base
        parent_id = leaf.get("parent_node_id")
        visited = set()
        depth = 0
        while parent_id in by_id and parent_id not in visited:
            parent = by_id[parent_id]
            if parent.get("status") == "PRUNED":
                break
            visited.add(parent_id)
            author = _host_member(parent.get("contributor"))
            if parent.get("status") == "DECOMPOSED" and author and parent_id not in repeated:
                totals[author] = totals.get(author, 0.0) + ancestor_score(base, depth, author == solver)
            parent_id = parent.get("parent_node_id")
            depth += 1
    return totals


def _same_author(feature: Feature) -> bool:
    if feature.get("self_decomposed") is True:
        return True
    author = canonical(_host_member(feature.get("parent_author")))
    login = canonical(feature.get("member_login"))
    if not login:
        # A provider namespace is not a member name. Only use the user ID
        # fallback for bare logins and Host worker labels.
        login = canonical(feature.get("user_id"))
        if login.startswith(("github:", "gitlab:", "google:", "oauth:", "oidc:")):
            return False
    return bool(author and author == _host_member(login))


def _decomposition(feature: Feature, base: float) -> float:
    siblings = feature.get("sibling_statements")
    if feature.get("same_template") is True or (
        isinstance(siblings, (list, tuple)) and all(isinstance(text, str) for text in siblings)
        and repeated_template(siblings)
    ):
        return 0.0
    depth = int(min(max(numeric(feature.get("ancestor_depth")), 0), 1024))
    solver = _host_member(feature.get("solver_login") or feature.get("solver"))
    author = _host_member(feature.get("member_login") or feature.get("user_id"))
    return ancestor_score(base, depth, feature.get("self_decomposed") is True or bool(solver and solver == author))


def has_verified_leaf(feature: Feature) -> bool:
    return feature.get("verified_leaf") is True and bool(feature.get("source_leaf"))


def _base_scores(features: Sequence[Feature], *, allow_early_acceptance: bool) -> np.ndarray:
    base = np.array([DIFFICULTIES.get(f.get("difficulty", "normal"), 6) for f in features], dtype=float)
    for index, feature in enumerate(features):
        if feature.get("claim_type") == "DECOMP_ACCEPTED" or feature.get("target_type") == "decomposition":
            if allow_early_acceptance or has_verified_leaf(feature):
                base[index] = _decomposition(feature, base[index])
            else:
                base[index] = 0.0
    return base


def legacy_v1(features: Sequence[Feature], _theta: float) -> np.ndarray:
    return _base_scores(features, allow_early_acceptance=False)


@lru_cache(maxsize=4)
def _load_lightgbm(path: str, _modified: int):
    import lightgbm

    return lightgbm.Booster(model_file=path)


def _boost_multiplier(matrix: np.ndarray) -> np.ndarray:
    path = os.environ.get("POINTS_LIGHTGBM_MODEL")
    if path:
        model = _load_lightgbm(path, os.stat(path).st_mtime_ns)
        predicted = np.asarray(model.predict(matrix, num_threads=1), dtype=float)
        if predicted.shape != (len(matrix),) or not np.isfinite(predicted).all():
            raise RuntimeError("Boost model returned invalid predictions")
        return np.clip(predicted, 0.4, 4.0)
    hours, misses, blocked, complexity, success, load, self_solve = matrix.T
    return np.clip(
        0.82 + 0.46 * np.log1p(hours / 4) + 0.19 * np.log1p(misses)
        + 0.31 * np.log1p(blocked) + 0.08 * np.log1p(complexity)
        + 0.19 * success - 0.09 * np.log1p(load) - 0.35 * self_solve,
        0.4, 4.0,
    )


def boost_dynamic_v1(features: Sequence[Feature], theta: float) -> np.ndarray:
    if not features:
        return np.empty(0)
    matrix = np.array([
        [
            max(0, numeric(f.get("stalled_hours"))),
            max(0, numeric(f.get("failed_attempts"))),
            max(0, numeric(f.get("blocked_descendants"))),
            max(0, numeric(f.get("ast_complexity"))),
            min(max(numeric(f.get("success_rate"), 0.5), 0), 1),
            max(0, numeric(f.get("current_load"))),
            _same_author(f),
        ]
        for f in features
    ])
    # Unlike the historical policy, the live boost can also reward the
    # acceptance of a valid split before a descendant is proven.
    bases = _base_scores(features, allow_early_acceptance=True)
    return np.clip(bases * _boost_multiplier(matrix)
                   * min(max(numeric(theta, 1), 0.4), 1.5), 0, SCORE_LIMIT)


def hybrid_blend(features: Sequence[Feature], theta: float) -> np.ndarray:
    return (legacy_v1(features, theta) + boost_dynamic_v1(features, theta)) / 2


POLICIES: dict[str, VectorScorer] = {
    "legacy_v1": legacy_v1,
    "boost_dynamic_v1": boost_dynamic_v1,
    "hybrid_blend": hybrid_blend,
}


def evaluate_batch(policy: str, features: Sequence[Feature], theta: float) -> list[Decimal]:
    scores = np.asarray(POLICIES[policy](features, theta), dtype=float)
    if scores.shape != (len(features),) or not np.isfinite(scores).all():
        raise ValueError("Policy returned invalid scores")
    return [points(value) for value in np.clip(scores, 0, SCORE_LIMIT).tolist()]
