import ast
import asyncio
import importlib
import inspect
from io import StringIO
import json
import os
from pathlib import Path
import pkgutil
import sys
from threading import Event
from uuid import uuid4

import httpx
import pytest

import proofmesh_points
from proofmesh_points import events
from proofmesh_points.app import create_app
from proofmesh_points.events import emit, flush


def test_telemetry_drops_request_details(capsys):
    emit("points.quote.issued", strategy_id="legacy_v1", quote_count=5, token="secret",
         member_login="member", evidence={"raw": "source"})
    assert flush()
    event = json.loads(capsys.readouterr().out)
    assert set(event) == {"ts", "event", "event_id", "strategy_id", "quote_count"}


async def test_blocked_sink_keeps_loop_responsive_and_drops_newest(monkeypatch):
    entered, release, timed_out = Event(), Event(), Event()

    class SlowSink(StringIO):
        def write(self, data):
            entered.set()
            # A synchronous regression must fail this test without hanging pytest.
            if not release.wait(timeout=3):
                timed_out.set()
                release.set()
            return super().write(data)

    assert flush()
    sink = SlowSink()
    before = events.dropped_events()
    capacity = events._queue.maxsize
    with monkeypatch.context() as patch:
        patch.setattr(sys, "stdout", sink)
        try:
            emit("points.quote.issued", quote_count=0)
            assert await asyncio.to_thread(entered.wait, 1)
            for index in range(1, capacity + 4):
                emit("points.quote.issued", quote_count=index)
            await asyncio.sleep(0)
            assert not timed_out.is_set()
            assert events.dropped_events() == before + 3
            assert not await asyncio.to_thread(flush, 0.01)
        finally:
            release.set()
            assert flush()
    counts = [json.loads(line)["quote_count"] for line in sink.getvalue().splitlines()]
    assert counts == list(range(capacity + 1))


@pytest.mark.asyncio
async def test_required_config():
    app = create_app(database_url="postgresql:///unused", service_token="  ")
    with pytest.raises(RuntimeError, match="POINTS_SERVICE_TOKEN"):
        async with app.router.lifespan_context(app):
            pytest.fail("startup should fail closed")


@pytest.mark.asyncio
async def test_policy_and_lineage_survive_restart():
    dsn = os.getenv("POINTS_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("requires a dedicated PostgreSQL integration database")
    member = uuid4().hex
    task = "task-" + member
    token = uuid4().hex
    auth = {"X-Points-Token": token}
    target = f"node:{task}:root"
    query = {"user_id": member, "targets": [
        {"target_key": target, "difficulty": "hard", "stalled_hours": 12},
        {"target_key": f"node:{task}:b", "difficulty": "normal"},
    ]}
    app = create_app(database_url=dsn, service_token=token)
    async with app.router.lifespan_context(app), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://points",
    ) as client:
        for url in ("pools", "experiments", "pools/solve_pool/ledger"):
            assert (await client.get("/admin/v1/" + url)).status_code == 401
        assert (await client.post("/v1/claims", json={})).status_code == 401
        assert (await client.post("/v1/quotes", json=query)).status_code == 401
        assert (await client.get(
            "/v1/quotes", params={"user_id": member, "target_keys": target},
        )).status_code == 401
        assert (await client.post("/v1/quotes", headers={"Authorization": "Bearer nope"},
                                  json=query)).status_code == 401
        assert (await client.get("/v1/incentive-policy-public")).status_code == 200
        assert (await client.post("/admin/v1/policy", headers={"Authorization": "Bearer nope"},
                                  json={"active_mode": "legacy_v1"})).status_code == 401
        before = (await client.get("/admin/v1/experiments", headers=auth)).raise_for_status().json()
        try:
            patch = {"active_mode": "legacy_v1", "shadow_policies": ["boost_dynamic_v1"]}
            (await client.post("/admin/v1/policy", headers=auth, json=patch)).raise_for_status()
            original = (await client.post("/v1/quotes", headers=auth, json=query)).raise_for_status().json()
            assert [q["quoted_score"] for q in original["quotes"]] == [14, 6]
            async with app.state.pool.acquire() as conn:
                rows = await conn.fetch("""
                    SELECT policy, simulated_score FROM pm_points.experiment_evaluations
                    WHERE event_key=$1
                """, original["quotes"][0]["quote_id"])
            scores = {r["policy"]: r["simulated_score"] for r in rows}
            assert scores["actual"] == scores["legacy_v1"] == 14
            assert scores["boost_dynamic_v1"] > 14

            async def split(source, *, depth=0, solver="other", repeated=False):
                body = {
                    "claim_type": "DECOMP_ACCEPTED", "idempotency_key": uuid4().hex,
                    "user_id": member, "member_login": member, "target_key": target,
                    "evidence": {
                        "task_id": task, "node_id": "root", "verifier_verdict": "ACCEPTED",
                        "verified_leaf": bool(source), "source_leaf": source,
                        "solver_login": solver, "ancestor_depth": depth,
                        "sibling_statements": ["a 1", "a 2"] if repeated else ["a", "b"],
                    },
                }
                return (await client.post("/v1/claims", json=body, headers=auth)).raise_for_status().json()

            assert not (await split(None))["granted"]
            assert (await split("a"))["awarded_score"] == 1.2
            assert not (await split("a"))["granted"]
            assert (await split("b", depth=1, solver=member))["awarded_score"] == .15
            assert not (await split("c", repeated=True))["granted"]
        finally:
            restore = {key: before[key] for key in ("active_mode", "shadow_policies")}
            (await client.post("/admin/v1/policy", headers=auth, json=restore)).raise_for_status()

    restarted = create_app(database_url=dsn, service_token=token)
    async with restarted.router.lifespan_context(restarted), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=restarted), base_url="http://points",
    ) as client:
        reply = (await client.post("/v1/quotes", headers=auth, json=query)).raise_for_status().json()
        assert reply["quotes"][0] == {**original["quotes"][0], "cache_hit": True}
        quota = (await client.get(f"/v1/members/{member}/quota-snapshot")).raise_for_status().json()
        assert quota["total_score"] == 1.35 and quota["extra_leases"] == 0


def _check_eager_annotations_source(
    source: str,
    filename: str,
    module_namespace: dict,
) -> None:
    """Evaluate annotations with Python 3.11-3.13 eager-evaluation semantics.

    - Skips modules with ``from __future__ import annotations`` (PEP 563).
    - Skips ``ast.AnnAssign`` inside function bodies (PEP 526: local variable
      annotations are never evaluated at runtime).
    - Excludes the currently defining class name from globals while evaluating
      class-body field and method-signature annotations so unquoted class
      self-references raise ``NameError`` just as they do on Python 3.11-3.13.
    """
    tree = ast.parse(source, filename=filename)
    has_future_annotations = any(
        isinstance(node, ast.ImportFrom)
        and node.module == "__future__"
        and any(alias.name == "annotations" for alias in node.names)
        for node in tree.body
    )
    if has_future_annotations:
        return

    def eval_expr(expr: ast.expr, eval_globals: dict, eval_locals: dict) -> None:
        eval(compile(ast.Expression(expr), filename, "eval"), eval_globals, eval_locals)

    def eval_fn_signature(
        fn_node: ast.FunctionDef | ast.AsyncFunctionDef,
        eval_globals: dict,
        eval_locals: dict,
    ) -> None:
        all_args = (
            list(fn_node.args.posonlyargs)
            + list(fn_node.args.args)
            + list(fn_node.args.kwonlyargs)
        )
        for arg in all_args:
            if arg.annotation is not None:
                eval_expr(arg.annotation, eval_globals, eval_locals)
        if fn_node.args.vararg and fn_node.args.vararg.annotation is not None:
            eval_expr(fn_node.args.vararg.annotation, eval_globals, eval_locals)
        if fn_node.args.kwarg and fn_node.args.kwarg.annotation is not None:
            eval_expr(fn_node.args.kwarg.annotation, eval_globals, eval_locals)
        if fn_node.returns is not None:
            eval_expr(fn_node.returns, eval_globals, eval_locals)

    def walk_block(
        stmts: list[ast.stmt],
        *,
        scope: str,
        eval_globals: dict,
        eval_locals: dict,
        cls_obj: type | None = None,
    ) -> None:
        for stmt in stmts:
            if isinstance(stmt, ast.AnnAssign):
                if scope in ("module", "class") and stmt.annotation is not None:
                    eval_expr(stmt.annotation, eval_globals, eval_locals)
                if (
                    scope == "class"
                    and cls_obj is not None
                    and isinstance(stmt.target, ast.Name)
                    and stmt.value is not None
                    and stmt.target.id in cls_obj.__dict__
                ):
                    eval_locals[stmt.target.id] = cls_obj.__dict__[stmt.target.id]
            elif isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
                eval_fn_signature(stmt, eval_globals, eval_locals)
                # Function bodies run after enclosing class definition completes,
                # so nested function signatures see module globals while local
                # AnnAssign statements inside the body are skipped per PEP 526.
                walk_block(
                    stmt.body,
                    scope="function",
                    eval_globals=module_namespace,
                    eval_locals={},
                    cls_obj=None,
                )
            elif isinstance(stmt, ast.ClassDef):
                candidate = (
                    cls_obj.__dict__.get(stmt.name)
                    if cls_obj is not None
                    else module_namespace.get(stmt.name)
                )
                nested_cls = candidate if isinstance(candidate, type) else None
                class_globals = {k: v for k, v in eval_globals.items() if k != stmt.name}
                class_locals: dict = {}
                walk_block(
                    stmt.body,
                    scope="class",
                    eval_globals=class_globals,
                    eval_locals=class_locals,
                    cls_obj=nested_cls,
                )
                if scope == "class" and nested_cls is not None:
                    eval_locals[stmt.name] = nested_cls
            else:
                if scope == "class" and cls_obj is not None and isinstance(stmt, ast.Assign):
                    for target in stmt.targets:
                        if isinstance(target, ast.Name) and target.id in cls_obj.__dict__:
                            eval_locals[target.id] = cls_obj.__dict__[target.id]
                for attr in ("body", "orelse", "finalbody"):
                    sub = getattr(stmt, attr, None)
                    if isinstance(sub, list):
                        walk_block(
                            sub,
                            scope=scope,
                            eval_globals=eval_globals,
                            eval_locals=eval_locals,
                            cls_obj=cls_obj,
                        )
                if isinstance(stmt, (ast.Try, ast.TryStar)):
                    for handler in stmt.handlers:
                        walk_block(
                            handler.body,
                            scope=scope,
                            eval_globals=eval_globals,
                            eval_locals=eval_locals,
                            cls_obj=cls_obj,
                        )
                elif isinstance(stmt, ast.Match):
                    for case in stmt.cases:
                        walk_block(
                            case.body,
                            scope=scope,
                            eval_globals=eval_globals,
                            eval_locals=eval_locals,
                            cls_obj=cls_obj,
                        )

    walk_block(
        tree.body,
        scope="module",
        eval_globals=module_namespace,
        eval_locals=module_namespace,
        cls_obj=None,
    )


def test_eager_annotation_checker_enforces_py311_class_self_ref_and_pep526():
    # 1. Unquoted class-body field self-reference MUST fail NameError even when
    #    Node is already bound in the post-import module namespace (Python 3.11-3.13).
    bad_field = "class Node:\n    nxt: Node | None = None\n"
    ns_field = {"Node": type("Node", (), {})}
    with pytest.raises(NameError, match="Node"):
        _check_eager_annotations_source(bad_field, "<test>", ns_field)

    # 2. Unquoted method-signature self-reference MUST fail NameError (Python 3.11-3.13).
    bad_method = "class Node:\n    def clone(self) -> Node:\n        return self\n"
    ns_method = {"Node": type("Node", (), {})}
    with pytest.raises(NameError, match="Node"):
        _check_eager_annotations_source(bad_method, "<test>", ns_method)

    # 3. Quoted self-reference and function-body local AnnAssign (PEP 526) MUST pass.
    valid_source = (
        "class Node:\n"
        "    nxt: 'Node | None' = None\n"
        "    def clone(self) -> 'Node':\n"
        "        local_only: TypeCheckingOnlyName = self\n"
        "        return local_only\n"
    )
    ns_valid: dict = {}
    exec(valid_source, ns_valid)
    _check_eager_annotations_source(valid_source, "<test>", ns_valid)

    # 4. Future annotations module with unquoted self-reference passes.
    future_source = "from __future__ import annotations\nclass Node:\n    nxt: Node | None = None\n"
    ns_future: dict = {}
    exec(future_source, ns_future)
    _check_eager_annotations_source(future_source, "<test>", ns_future)


def test_all_modules_resolve_annotations_eagerly():
    """Simulate Python 3.11-3.13 eager annotation evaluation across every package module."""
    module_names = [proofmesh_points.__name__] + sorted(
        info.name
        for info in pkgutil.walk_packages(
            proofmesh_points.__path__, proofmesh_points.__name__ + ".",
        )
    )
    assert len(module_names) >= 20
    for mod_name in module_names:
        mod = importlib.import_module(mod_name)
        inspect.get_annotations(mod, eval_str=True)
        for _, obj in inspect.getmembers(mod):
            if getattr(obj, "__module__", None) != mod_name:
                continue
            if inspect.isfunction(obj) or inspect.iscoroutinefunction(obj):
                inspect.get_annotations(obj, eval_str=True)
            elif inspect.isclass(obj):
                inspect.get_annotations(obj, eval_str=True)
                for attr in obj.__dict__.values():
                    targets = []
                    if isinstance(attr, (classmethod, staticmethod)):
                        targets.append(attr.__func__)
                    elif isinstance(attr, property):
                        targets.extend(fn for fn in (attr.fget, attr.fset, attr.fdel) if fn is not None)
                    elif inspect.isfunction(attr) or inspect.iscoroutinefunction(attr):
                        targets.append(attr)
                    for fn in targets:
                        if getattr(fn, "__module__", None) == mod_name:
                            inspect.get_annotations(fn, eval_str=True)

        source_path = Path(mod.__file__)
        _check_eager_annotations_source(
            source_path.read_text(encoding="utf-8"),
            str(source_path),
            vars(mod),
        )
