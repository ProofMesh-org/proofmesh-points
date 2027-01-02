"""Exercise the isolated Host and Points deployment using synthetic fixtures."""

import argparse
import asyncio
import json
import os
import re
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen


def require(condition, message):
    if not condition:
        raise AssertionError(message)


class API:
    def __init__(self, base, token):
        parsed = urlsplit(base)
        if parsed.scheme != "http" or parsed.hostname not in {"127.0.0.1", "::1", "localhost"}:
            raise ValueError("Use isolated staging services over loopback")
        self.base = base.rstrip("/")
        self.token = token

    def request(self, path, body=None):
        headers = {
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/json",
        }
        if body is not None:
            headers["Content-Type"] = "application/json"
        request = Request(
            self.base + path,
            headers=headers,
            data=json.dumps(body).encode() if body is not None else None,
        )
        try:
            with urlopen(request, timeout=12) as response:
                return json.load(response)
        except HTTPError as exc:
            detail = exc.read(2048).decode(errors="replace")
            raise RuntimeError(f"{request.get_method()} {path} returned {exc.code}: {detail}") from exc

    def mcp(self, method, params):
        reply = self.request(
            "/mcp", {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        )
        require("error" not in reply, f"MCP {method} failed: {reply.get('error')}")
        result = reply["result"]
        require(not result.get("isError"), f"MCP {params.get('name', method)} failed: {result}")
        return result

    def tool(self, name, **arguments):
        result = self.mcp("tools/call", {"name": name, "arguments": arguments})
        if "structuredContent" in result:
            return result["structuredContent"]
        items = [item["text"] for item in result.get("content", []) if item.get("type") == "text"]
        for item in items:
            try:
                return json.loads(item)
            except json.JSONDecodeError:
                continue
        raise AssertionError(f"MCP {name} returned no JSON result")


def mappings(value):
    if isinstance(value, dict):
        yield value
        for item in value.values():
            yield from mappings(item)
    elif isinstance(value, list):
        for item in value:
            yield from mappings(item)


def locked_quote(value, target_key):
    quotes = [
        item for item in mappings(value)
        if item.get("target_key") == target_key and item.get("quote_id")
    ]
    require(bool(quotes), f"No locked quote for {target_key}")
    quote = quotes[0]
    duration = datetime.fromisoformat(quote["expires_at"]) - datetime.fromisoformat(
        quote["locked_at"]
    )
    require(duration == timedelta(hours=3), f"Quote lock window was {duration}")
    return quote


def amount(value):
    return Decimal(str(value))


def set_mode(admin, mode):
    settings = admin.request("/api/admin/settings")
    admin.request(
        "/api/admin/settings",
        {"key": "scoring_mode", "value": mode, "expected": settings["scoring_mode_version"]},
    )
    require(admin.request("/api/admin/settings")["scoring_mode"] == mode, "Admin state differs")


def assert_mode(host, mode):
    for path in ("/api/runtime", "/api/web/bootstrap"):
        require(
            host.request(path)["scoring_mode"] == mode,
            f"{path} does not report {mode}",
        )
    leaderboard = host.request("/api/leaderboard")
    source = leaderboard.get("scoring_source")
    expected = source == "proofmesh-points" if mode == "microservice" else source != "proofmesh-points"
    require(expected, f"Leaderboard source in {mode} mode was {source!r}")
    return leaderboard


def claim(points, payload):
    response = points.request("/v1/claims", payload)
    require(response["granted"] and amount(response["awarded_score"]) > 0, f"Claim denied: {response}")
    duplicate = points.request("/v1/claims", payload)
    for key in ("ledger_event_id", "awarded_score", "user_total_score_after"):
        require(response[key] == duplicate[key], f"Repeated claim changed {key}")
    return response


def assert_pool_debit(points, pool_id, ledger_id, score):
    ledger = points.request(f"/admin/v1/pools/{pool_id}/ledger?limit=100")
    entries = [
        item for item in mappings(ledger)
        if item.get("ref_claim_id") == ledger_id and "delta" in item
    ]
    require(len(entries) == 1, f"Expected one {pool_id} ledger debit for {ledger_id}")
    require(amount(entries[0]["delta"]) == -score, f"{pool_id} ledger debit differs from award")


async def settle_proof_through_outbox(host_database, points_database, schema, task, node, member):
    import asyncpg

    if not re.fullmatch(r"points_e2e_[0-9]+", schema):
        raise ValueError("The Host schema must be an isolated points_e2e fixture")
    for dsn in (host_database, points_database):
        parsed = urlsplit(dsn)
        if parsed.hostname != "127.0.0.1" or parsed.port != 55439:
            raise ValueError("Use the isolated staging PostgreSQL cluster")
    if not re.fullmatch(r"/pm_points_staging_[0-9]+", urlsplit(points_database).path):
        raise ValueError("Use an isolated Points fixture database")

    host_db = await asyncpg.connect(host_database, server_settings={"search_path": schema})
    try:
        event = await host_db.fetchval(
            """INSERT INTO points_claim_outbox
               (claim_type, task_id, node_id, node_version, member_id, difficulty, settled_at)
               VALUES ('PROOF_SOLVED', $1, $2, 1, $3, 'normal', extract(epoch FROM clock_timestamp()))
               RETURNING event_id""",
            task, node, member,
        )
        for _ in range(20):
            if await host_db.fetchval(
                "SELECT delivered_at IS NOT NULL FROM points_claim_outbox WHERE event_id=$1",
                event,
            ):
                break
            await asyncio.sleep(1)
        else:
            raise AssertionError(f"Host did not deliver Points outbox event {event}")
    finally:
        await host_db.close()
    points_db = await asyncpg.connect(points_database)
    try:
        ledger = await points_db.fetchrow(
            """SELECT ledger_id AS ledger_event_id, awarded_score, matched_quote_id
               FROM pm_points.credit_ledger WHERE user_id=$1 AND target_key=$2
               AND claim_type='PROOF_SOLVED'""",
            member, f"node:{task}:{node}",
        )
        require(ledger is not None, "Outbox delivery did not record proof credit")
        return ledger
    finally:
        await points_db.close()


def verify(admin, host, points, pmev, member_id, outbox_dbs=None):
    suffix = uuid.uuid4().hex[:12]
    task_id, node_id = f"points-e2e-{suffix}", f"points-root-{suffix}"
    target = f"node:{task_id}:{node_id}"
    settings = admin.request("/api/admin/settings")
    require(settings["scoring_mode"] == "legacy", "Start with a fresh isolated Host in legacy mode")
    require(settings["points_service_configured"], "Points service URL and token must be configured")
    require(points.request("/v1/health")["ok"], "Points service is not healthy")
    legacy_leaderboard = assert_mode(host, "legacy")
    host.request("/api/tasks", {
        "task_id": task_id, "root_node_id": node_id,
        "module_name": f"Conjectures.Points.E2E{suffix}",
        "frozen_statement": "theorem points_e2e : True",
    })
    work = {"view": "open_nodes", "task_id": task_id}
    inspection = {"view": "summary", "task_id": task_id, "node_id": node_id}
    require(
        not any("reward_quote" in item for item in mappings(host.tool("list_work", **work))),
        "Legacy MCP unexpectedly includes Points quotes",
    )

    try:
        set_mode(admin, "microservice")
        assert_mode(host, "microservice")
        policy = host.request("/api/rewards/incentive-policy")
        require(policy["lock_window_hours"] == 3 and policy["highlights"], "Public rewards are missing")
        init = host.mcp("initialize", {
            "protocolVersion": "2025-03-26", "capabilities": {},
            "clientInfo": {"name": "points-staging-acceptance", "version": "1"},
        })
        require("reward" in json.dumps(init).lower(), "MCP initialize lacks reward instructions")
        work_result = host.tool("list_work", **work)
        inspection_result = host.tool("inspect_task", **inspection)
        for tool_result in (work_result, inspection_result):
            highlights = json.dumps(tool_result.get("reward_highlights", []))
            require("HIGH_BOUNTY" in highlights, "MCP lacks high-bounty guidance")
        first = locked_quote(work_result, target)
        inspected = locked_quote(inspection_result, target)
        repeated = locked_quote(host.tool("list_work", **work), target)
        leased = locked_quote(host.tool(
            "claim_node", node_id=node_id, agent_id=f"{member_id}:1", model_id="gpt-6.2-astra",
        ), target)
        for key in ("quote_id", "quoted_score", "locked_at", "expires_at"):
            require(
                first[key] == inspected[key] == repeated[key],
                f"Browse quote changed {key}",
            )
        require(leased["quote_id"] == first["quote_id"], "Lease promotion changed quote_id")
        require(
            amount(leased["quoted_score"]) <= amount(first["quoted_score"]),
            "Lease promotion exceeded browse quote score",
        )
        first_locked = datetime.fromisoformat(first["locked_at"])
        first_expires = datetime.fromisoformat(first["expires_at"])
        leased_locked = datetime.fromisoformat(leased["locked_at"])
        leased_expires = datetime.fromisoformat(leased["expires_at"])
        require(leased_locked >= first_locked, "Lease promotion moved locked_at backward")
        require(leased_expires >= first_expires, "Lease promotion shortened expires_at")
        require(
            leased_expires - leased_locked == timedelta(hours=3),
            f"Promoted quote lock window was {leased_expires - leased_locked}",
        )
        require(first.get("reward_badge") and leased.get("reward_badge"), "MCP quote lacks a reward badge")

        proof_key = f"host:receipt:staging-{suffix}"
        proof_payload = {
            "idempotency_key": proof_key, "user_id": member_id, "member_login": member_id,
            "claim_type": "PROOF_SOLVED", "target_key": target, "difficulty": "normal",
            "evidence": {
                "task_id": task_id, "node_id": node_id, "node_version": 1,
                "verifier_verdict": "VERIFIED", "solve_duration_sec": 10,
            },
        }
        if outbox_dbs:
            proof = asyncio.run(
                settle_proof_through_outbox(*outbox_dbs, task_id, node_id, member_id)
            )
            print("Host delivered synthetic verification evidence through its durable outbox.")
        else:
            proof = claim(points, proof_payload)
        proof_score = amount(proof["awarded_score"])
        require(proof["matched_quote_id"] == leased["quote_id"], "Settlement used a different lock")
        require(proof_score == amount(leased["quoted_score"]), "Settlement differs from locked score")
        assert_pool_debit(points, "solve_pool", proof["ledger_event_id"], proof_score)

        now = datetime.now(timezone.utc)
        slot = now.replace(minute=now.minute // 30 * 30, second=0, microsecond=0)
        window = (slot - timedelta(minutes=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
        worker = f"points-worker-{suffix}"
        healthy = {
            "worker_id": worker, "user_id": member_id, "member_login": member_id,
            "uptime_ratio": 0.98, "env_fault_count": 0, "timeout_reject_count": 0,
            "verified_jobs_weighted": 6.0, "sandbox_ok": True, "lcas_warm": True,
        }
        faulty = {**healthy, "worker_id": f"{worker}-faulty", "env_fault_count": 1}
        compute_payload = {"window_start": window, "workers": [healthy, faulty]}
        path = "/internal/verifiers/settle-window"
        results = pmev.request(path, compute_payload)["results"]
        repeated_results = pmev.request(path, compute_payload)["results"]
        require(len(results) == len(repeated_results) == 2, "Expected two verifier decisions")
        awarded = [result for result in results if result["granted"]]
        require(len(awarded) == 1, f"Expected one healthy verifier award: {results}")
        compute = awarded[0]
        require(
            any(result["decision_code"] == "REJECTED_ENV_FAULT_IN_WINDOW" for result in results),
            f"Faulty verifier must be denied: {results}",
        )
        require(
            any(result["ledger_event_id"] == compute["ledger_event_id"] for result in repeated_results),
            "Repeated PMEV window changed the ledger event",
        )
        compute_score = amount(compute["awarded_score"])
        require(compute_score > 0, "Healthy PMEV window awarded zero points")
        assert_pool_debit(points, "compute_pool", compute["ledger_event_id"], compute_score)
        snapshot = points.request(f"/v1/members/{member_id}/quota-snapshot")
        require(amount(snapshot["solve_score"]) >= proof_score, "Proof missing from quota snapshot")
        require(amount(snapshot["compute_score"]) >= compute_score, "Compute missing from quota snapshot")
        pools = points.request("/admin/v1/pools")["pools"]
        require(
            {pool["pool_id"] for pool in pools} == {"solve_pool", "compute_pool", "experiment_pool"},
            "Admin pool inventory is incomplete",
        )
        print(f"MCP three-hour lock preserved across both tools. Awards {proof_score} solve / {compute_score} compute.")
    finally:
        set_mode(admin, "legacy")
    restored = assert_mode(host, "legacy")
    require(
        restored["scoring_formula"] == legacy_leaderboard["scoring_formula"],
        "Original scoring formula was not restored",
    )
    require(
        not any("reward_quote" in item for item in mappings(host.tool("inspect_task", **inspection))),
        "Restored legacy MCP unexpectedly includes Points quotes",
    )
    print("PASS legacy → microservice → legacy over one live Host process")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="http://127.0.0.1:18765")
    parser.add_argument("--points", default="http://127.0.0.1:18766")
    parser.add_argument("--member-id", default="PointsE2E")
    parser.add_argument(
        "--host-outbox", action="store_true",
        help="Insert synthetic verification evidence into the isolated Host outbox",
    )
    args = parser.parse_args()
    verify(
        API(args.host, os.environ["E2E_ADMIN_TOKEN"]),
        API(args.host, os.environ["E2E_MEMBER_TOKEN"]),
        API(args.points, os.environ["POINTS_SERVICE_TOKEN"]),
        API(args.host, os.environ["PROOFMESH_PMEV_SETTLEMENT_TOKEN"]),
        args.member_id,
        (
            os.environ["PROOFMESH_DATABASE_URL"],
            os.environ["POINTS_DATABASE_URL"],
            os.environ["PROOFMESH_RUST_PG_SCHEMA"],
        ) if args.host_outbox else None,
    )


if __name__ == "__main__":
    main()
