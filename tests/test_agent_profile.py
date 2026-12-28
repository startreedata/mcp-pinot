"""The opt-in agent profile: who sees which tools and datasets, and what is logged."""

from contextlib import contextmanager
import hashlib
import io
import json
import logging
import re
import sys
from typing import Any

from fastmcp import Client
from fastmcp.server.auth.auth import AccessToken
import httpx
import pytest
from semantic_pinot import events_model, events_pinot, serve
from test_agent_answers import Client as SqlClient
from test_agent_answers import execution

from mcp_pinot import agent_profile, server
from mcp_pinot.agent_audit import AuditSlots
from mcp_pinot.agent_profile import (
    OUTPUT_SCHEMA,
    AgentProfile,
    Grant,
    Policy,
    PolicyError,
    build_agent_server,
    load_policy,
)
from mcp_pinot.agent_sql import MAX_CHARS
from mcp_pinot.config import AUDIT_LOGGER, setup_logging
from mcp_pinot.semantic.deadlines import STATEMENT_MS, TOTAL_MS
from mcp_pinot.semantic.request import DescribeRequest, FindRequest

SEMANTIC = {
    "find_metrics",
    "describe_dataset",
    "lookup_values",
    "query_metrics",
    "run_verified_query",
}
WEEK = {"start": "2026-10-28", "end": "2026-11-04"}
COUNT = {"dataset": "events", "metrics": ["event_count"], "time": WEEK}


@pytest.fixture(scope="module")
def pinot() -> Any:
    return events_pinot()


@pytest.fixture
def service(pinot: Any) -> Any:
    """Serve two approved datasets on the same table."""
    return serve(pinot, events_model(), events_model(id="sales"))


def agent(service: Any, policy: Policy | None = None, local: bool = True) -> Any:
    """Build the agent server as main does, with the limits of the usual one."""
    profile = AgentProfile(
        service, service.source.pinot, policy or Policy(), allow_local=local
    )
    return build_agent_server(profile, middleware=server._agent_middleware())


def token(*scopes: str, client: str = "mcp-static-client", **claims: Any) -> Any:
    return AccessToken(
        token="t", client_id=client, scopes=list(scopes), claims=claims or {}
    )


@pytest.fixture
def signed_in(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Let the next calls come with a verified token, as over HTTP."""

    def use(access: AccessToken | None) -> None:
        monkeypatch.setattr(agent_profile, "get_access_token", lambda: access)

    return use


@pytest.fixture
def budgets(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Count the calls that enter the budget of an agent call."""
    entered: list[str] = []

    @contextmanager
    def counted() -> Any:
        entered.append("call")
        yield

    monkeypatch.setattr(agent_profile, "agent_budget", counted)
    return entered


@pytest.fixture
def audit_log(caplog: pytest.LogCaptureFixture) -> Any:
    """Capture the log of the server, which doesn't reach the root logger."""
    logger = logging.getLogger("mcp-pinot")
    logger.addHandler(caplog.handler)
    caplog.set_level(logging.INFO, logger="mcp-pinot")
    yield caplog
    logger.removeHandler(caplog.handler)


async def tools_of(mcp: Any) -> set[str]:
    async with Client(mcp) as client:
        return {tool.name for tool in await client.list_tools()}


async def call(mcp: Any, tool: str, arguments: dict[str, Any] | None = None) -> Any:
    async with Client(mcp) as client:
        return await client.call_tool(tool, arguments or {}, raise_on_error=False)


# The usual server stays as it is.


@pytest.mark.asyncio
async def test_the_usual_server_keeps_its_tools(service: Any) -> None:
    try:
        assert len(await tools_of(server.mcp)) == 18
        server._serve_semantic_models(service)
        names = await tools_of(server.mcp)
        assert len(names) == 23 and "whoami" not in names
    finally:
        server._serve_semantic_models(None)


# The local process on stdio.


@pytest.mark.asyncio
async def test_stdio_gets_whoami_and_the_semantic_tools_only(service: Any) -> None:
    mcp = agent(service)
    assert await tools_of(mcp) == {"whoami", *SEMANTIC}
    async with Client(mcp) as client:
        assert await client.list_resources() == []
        assert await client.list_prompts() == []
        assert await client.list_resource_templates() == []
    # A tool that isn't shown can't be called either.
    for hidden in ("read_query", "list_tables", "create_schema"):
        assert (await call(mcp, hidden, {"query": "SELECT 1"})).is_error


@pytest.mark.asyncio
async def test_whoami_says_what_the_caller_may_do(service: Any, budgets: list) -> None:
    result = await call(agent(service), "whoami")
    assert not result.is_error and budgets == ["call"]
    answer = result.structured_content
    assert {key: answer[key] for key in ("contract", "tier", "status", "verdict")} == {
        "contract": "psm.result/v1",
        "tier": "context",
        "status": "complete",
        "verdict": "complete",
    }
    assert answer["executed"] is False and answer["access"] == "internal"
    assert answer["budget"] == {"call_ms": TOTAL_MS, "statement_ms": STATEMENT_MS}
    assert answer["identity"] == {
        "principal": "local",
        "authenticated_by": "local process",
    }
    assert answer["permissions"] == ["pinot:semantic"]
    assert sorted(item["id"] for item in answer["datasets"]) == ["events", "sales"]
    assert set(answer["tools"]) == {"whoami", *SEMANTIC}


@pytest.mark.asyncio
async def test_a_semantic_tool_runs_within_the_budget(
    service: Any, budgets: list
) -> None:
    result = await call(agent(service), "query_metrics", COUNT)
    assert not result.is_error and budgets == ["call"]
    assert isinstance(result.structured_content, dict)


@pytest.mark.asyncio
async def test_a_controller_timeout_withholds_the_answer(service, monkeypatch):
    def timeout(name):
        raise TimeoutError()

    monkeypatch.setattr(service.source.pinot, "get_table_definition", timeout)
    result = await call(agent(service), "query_metrics", COUNT)
    answer = result.structured_content
    assert answer["status"] == "incomplete"
    assert answer["reasons"][0]["code"] == "TIMEOUT"
    assert not answer["executed"] and "rows" not in answer


@pytest.mark.asyncio
async def test_a_request_with_mistakes_is_an_answer(service: Any) -> None:
    result = await call(agent(service), "query_metrics", {"dataset": "events"})
    assert not result.is_error
    assert isinstance(result.structured_content, dict)


@pytest.mark.asyncio
async def test_local_access_can_be_taken_away(service: Any) -> None:
    mcp = agent(service, Policy(local=None))
    assert await tools_of(mcp) == {"whoami"}
    assert refused(await call(mcp, "whoami")) == "PRINCIPAL_NOT_BOUND"
    assert (await call(mcp, "find_metrics")).is_error


def refused(result: Any) -> str:
    """Return the code of a whoami that refuses, and check that it shows nothing."""
    answer = result.structured_content
    assert not result.is_error and answer["verdict"] == answer["status"] == "refused"
    assert answer["executed"] is False and answer["answered"] is False
    assert not {"datasets", "tools", "permissions", "budget"} & answer.keys()
    [reason] = answer["reasons"]
    return reason["code"]


@pytest.mark.asyncio
async def test_every_tool_has_the_agent_output_schema(service: Any) -> None:
    profile = AgentProfile(service, service.source.pinot, Policy(), allow_local=False)
    # Without the gate, which shows a caller only what it may use.
    tools = await build_agent_server(profile).list_tools(run_middleware=False)
    assert len(tools) == 7
    assert all(tool.output_schema == OUTPUT_SCHEMA for tool in tools)
    [sql] = [tool for tool in tools if tool.name == "read_query"]
    assert set(sql.parameters["properties"]) == {"query"}
    assert sql.parameters["properties"]["query"]["maxLength"] == MAX_CHARS


# Callers with a verified token.


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("scopes", "visible"),
    [
        ((), {"whoami"}),
        (("pinot:read", "pinot:write", "pinot:admin"), {"whoami"}),
        (("pinot:semantic",), {"whoami", *SEMANTIC}),
        # SQL needs the policy, too.
        (("pinot:semantic", "pinot:sql"), {"whoami", *SEMANTIC}),
        (("pinot:sql",), {"whoami"}),
    ],
)
async def test_tools_follow_the_scopes(
    service: Any, signed_in: Any, scopes: tuple, visible: set
) -> None:
    signed_in(token(*scopes))
    mcp = agent(service, local=False)
    assert await tools_of(mcp) == visible
    result = await call(mcp, "describe_dataset", {"dataset": "events"})
    assert result.is_error == ("describe_dataset" not in visible)
    if visible == {"whoami"}:
        assert refused(await call(mcp, "whoami")) == "MISSING_SCOPE"


@pytest.mark.asyncio
async def test_no_token_is_nobody_over_http(service: Any, signed_in: Any) -> None:
    signed_in(None)
    mcp = agent(service, local=False)
    assert await tools_of(mcp) == set()
    assert (await call(mcp, "whoami")).is_error


@pytest.mark.asyncio
async def test_sql_needs_the_scope_and_the_policy(
    service: Any, signed_in: Any, monkeypatch: pytest.MonkeyPatch, budgets: list
) -> None:
    asked: list[tuple[str, Any]] = []

    def answer(query: str, pinot: Any, scoped: Any) -> dict[str, Any]:
        asked.append((query, scoped))
        return {
            "contract": "psm.result/v1",
            "tier": "governed_sql",
            "status": "complete",
            "executed": True,
            "summary": "1 row.",
        }

    monkeypatch.setattr(agent_profile, "sql_answer", answer)
    grants = {"client:analytics": Grant(None, sql=True)}
    policy = Policy(principals=grants, default=None)
    signed_in(token("pinot:semantic", "pinot:sql", client="analytics"))
    mcp = agent(service, policy, local=False)
    assert "read_query" in await tools_of(mcp)
    result = await call(mcp, "read_query", {"query": "SELECT COUNT(*) FROM events"})
    assert not result.is_error and budgets == ["call"]
    assert [query for query, _ in asked] == ["SELECT COUNT(*) FROM events"]
    # Its datasets aren't limited, since SQL can't be.
    assert set(asked[0][1].entries) == {"events", "sales"}
    # Another principal with the same scopes gets nothing but whoami.
    signed_in(token("pinot:semantic", "pinot:sql", client="other"))
    assert await tools_of(mcp) == {"whoami"}
    assert refused(await call(mcp, "whoami")) == "PRINCIPAL_NOT_BOUND"
    assert (await call(mcp, "read_query", {"query": "SELECT 1"})).is_error


@pytest.mark.asyncio
async def test_a_user_cant_take_the_name_of_a_service(
    service: Any, signed_in: Any
) -> None:
    policy = Policy(
        principals={"client:svc": Grant(frozenset({"sales"}))}, default=None
    )
    mcp = agent(service, policy, local=False)
    # The subject of a user's token is never the client id of a service.
    signed_in(token("pinot:semantic", client="svc", sub="svc"))
    assert await tools_of(mcp) == {"whoami"}
    signed_in(token("pinot:semantic", client="svc"))
    result = await call(mcp, "whoami")
    assert [item["id"] for item in result.structured_content["datasets"]] == ["sales"]


def test_an_odd_principal_is_nobody(service: Any) -> None:
    profile = AgentProfile(service, service.source.pinot, Policy(), allow_local=False)
    assert profile.caller(token("pinot:semantic", client="a b")) is None
    assert profile.caller(token("pinot:semantic", sub="x" * 200)) is None
    found = profile.caller(token("pinot:semantic", sub="alice@example.com"))
    assert found is not None and found.principal == "sub:alice@example.com"


def test_a_subject_counts_only_from_the_issuer_of_the_deployment(
    service: Any,
) -> None:
    issuer = "https://id.example.com"
    profile = AgentProfile(
        service, service.source.pinot, Policy(), allow_local=False, issuer=issuer
    )
    assert profile.caller(token("pinot:semantic", sub="alice", iss=issuer))
    assert profile.caller(token("pinot:semantic", sub="alice", iss="https://x")) is None
    assert profile.caller(token("pinot:semantic", sub="alice")) is None
    # The static token has no subject, so no issuer either.
    assert profile.caller(token("pinot:semantic"))


# Datasets of a principal.


def test_a_grant_shows_only_its_datasets(service: Any) -> None:
    profile = AgentProfile(service, service.source.pinot, Policy(), allow_local=True)
    grant = Grant(frozenset({"sales"}))
    scoped = profile.scoped(grant, "sub:alice")
    assert profile.scoped(grant, "sub:alice") is scoped
    assert profile.scoped(grant, "sub:bob").source is not scoped.source
    listed = scoped.find_metrics(FindRequest()).content
    ids = [item["id"] for item in listed["datasets"]]
    assert ids == ["sales"] and "other_datasets" not in listed
    refused = scoped.describe_dataset(DescribeRequest(dataset="events")).content
    [reason] = refused["refusal"]["reasons"]
    assert reason["code"] == "NOT_FOUND_OR_NOT_PERMITTED"
    # The whole service is left as it is.
    assert set(service.entries) == {"events", "sales"}


@pytest.mark.parametrize(
    ("upstream", "granted", "kept"),
    [("A", "ABC", "A"), ("ABC", "B", "B"), ("AB", "BC", "B"), ("A", "C", "")],
)
def test_a_scoped_service_keeps_both_cost_ceilings(
    service: Any, upstream: str, granted: str, kept: str
) -> None:
    service.cost_classes = frozenset(upstream)
    profile = AgentProfile(service, service.source.pinot, Policy(), allow_local=True)
    grant = Grant(allowed_cost_classes=frozenset(granted))
    assert profile.scoped(grant, "local").cost_classes == frozenset(kept)


# The policy file.


def write(tmp_path: Any, content: Any) -> str:
    path = tmp_path / "policy.json"
    path.write_text(json.dumps(content), encoding="utf-8")
    return str(path)


def test_a_policy_file_names_principals(tmp_path: Any) -> None:
    content = {
        "principals": {
            "client:reports": {"datasets": ["events"]},
            "sub:alice": {"datasets": ["*"], "sql": True},
            "sub:mallory": None,
        }
    }
    policy = load_policy(write(tmp_path, content), {"events", "sales"})
    assert policy.principals == {
        "client:reports": Grant(frozenset({"events"})),
        "sub:alice": Grant(None, sql=True),
        "sub:mallory": None,
    }
    # Others get nothing, and the local process keeps semantic access only.
    assert policy.default is None and policy.local == Grant()
    assert load_policy("default", {"events"}) == Policy()
    without_local = load_policy(write(tmp_path, {"local": None}), ())
    assert without_local.local is None


@pytest.mark.parametrize(
    ("content", "says"),
    [
        ({"principals": {"sub:a": {"tenant": "acme"}}}, "tenants aren't supported"),
        ({"tenants": {"acme": {}}}, "tenants aren't supported"),
        ({"default": {"datasets": ["*"], "tenant_id": "a"}}, "tenants aren't"),
        ({"principals": {"sub:a": {"datasets": ["draft"]}}}, "no approved dataset"),
        ({"principals": {"sub:a": {"datasets": ["events"], "sql": True}}}, "SQL"),
        ({"principals": {"alice": {}}}, "is no principal"),
        ({"principals": {"sub:a": {"role": "admin"}}}, "not a key"),
        ({"admins": []}, "not a key"),
        ({"local": {"sql": "yes"}}, "true or false"),
        ([], "write an object"),
    ],
)
def test_a_policy_that_cant_be_kept_stops_the_server(
    tmp_path: Any, content: Any, says: str
) -> None:
    with pytest.raises(PolicyError, match=says):
        load_policy(write(tmp_path, content), {"events"})


def test_a_tenant_in_a_principals_name_is_only_a_name(tmp_path: Any) -> None:
    content = {"principals": {"sub:tenant-reports": {"datasets": ["events"]}}}
    policy = load_policy(write(tmp_path, content), {"events"})
    assert policy.principals == {"sub:tenant-reports": Grant(frozenset({"events"}))}


# Cost classes of a principal.

# Exact distinct counts are class C. The verified query of the model counts one.
EXACT = {
    "dataset": "events",
    "metrics": ["active_users"],
    "exactness": "exact",
    "time": WEEK,
}
VERIFIED = {"dataset": "events", "id": "users", "time": {"last": 7, "unit": "day"}}
SQL = {
    "query": (
        "SELECT DISTINCTCOUNT(user_id) AS n FROM events "
        "WHERE ts >= 1793491200000 AND ts < 1793577600000 AND is_bot = false "
        "AND is_bot IS NOT NULL "
        "AND user_id <> -9223372036854775808 LIMIT 5"
    )
}


def costly(*dataset: str) -> tuple[Any, Any]:
    """Serve one model with a verified query, on a Pinot of its own."""
    query = {
        "id": "users",
        "question": "How many users were there?",
        "verified": {"by": "growth-data", "at": "2026-10-01"},
        "sql": (
            'SELECT DISTINCTCOUNT("user_id") AS "n" FROM "events" '
            "WHERE {{time_range}} AND {{default_filters}} "
            'AND "user_id" <> -9223372036854775808 LIMIT {{limit}}'
        ),
    }
    policy = {"allowed_cost_classes": list(dataset or "ABC")}
    pinot = events_pinot()
    model = events_model(verified_queries=[query], policy=policy)
    return pinot, serve(pinot, model)


def main_queries(pinot: Any) -> list[str]:
    """List the statements that would have computed an exact distinct answer."""
    return [
        item.sql
        for item in pinot.queries
        if item.sql.startswith("SELECT") and "DISTINCTCOUNT(" in item.sql
    ]


def granting(**classes: str) -> Policy:
    grants = {
        f"client:{name}": Grant(None, sql=True, allowed_cost_classes=frozenset(it))
        for name, it in classes.items()
    }
    return Policy(principals=grants, default=None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("tool", "arguments"),
    [
        ("query_metrics", EXACT),
        ("query_metrics", {**EXACT, "dry_run": True}),
        ("run_verified_query", VERIFIED),
        ("run_verified_query", {**VERIFIED, "dry_run": True}),
        ("read_query", SQL),
    ],
)
async def test_a_principal_narrows_the_cost_classes_of_every_query_path(
    signed_in: Any, audit_log: Any, tool: str, arguments: dict
) -> None:
    pinot, service = costly()
    # Governed SQL goes out through another method of the client.
    governed = SqlClient(pinot, execution([[1]], ("n",)))
    profile = AgentProfile(
        service, governed, granting(low="AB", high="ABC"), allow_local=False
    )
    mcp = build_agent_server(profile, middleware=server._agent_middleware())

    def dispatched() -> int:
        return len(main_queries(pinot)) + len(governed.calls)

    signed_in(token("pinot:semantic", "pinot:sql", client="low"))
    answer = (await call(mcp, tool, arguments)).structured_content
    [reason] = answer["reasons"]
    assert answer["status"] == "refused" and reason["code"] == "COST_CLASS_NOT_ALLOWED"
    assert "This caller may run A, B here." in reason["message"]
    assert not dispatched()
    assert "model=events@1.0.0" in audit_log.text and "cost_class=C" in audit_log.text
    # The restriction is of that call and principal only, on the same server.
    signed_in(token("pinot:semantic", "pinot:sql", client="high"))
    answer = (await call(mcp, tool, arguments)).structured_content
    assert answer["status"] == "complete" or answer.get("planned")
    assert bool(dispatched()) is not arguments.get("dry_run", False)


@pytest.mark.asyncio
async def test_a_principal_cant_widen_what_the_dataset_allows(signed_in: Any) -> None:
    pinot, service = costly("A", "B")
    mcp = agent(service, granting(high="ABC"), local=False)
    signed_in(token("pinot:semantic", client="high"))
    answer = (await call(mcp, "query_metrics", EXACT)).structured_content
    [reason] = answer["reasons"]
    assert reason["code"] == "COST_CLASS_NOT_ALLOWED"
    assert "The dataset allows A, B." in reason["message"]
    assert not main_queries(pinot)


@pytest.mark.asyncio
async def test_whoami_tells_a_narrowed_caller_its_classes(service: Any) -> None:
    grant = Grant(allowed_cost_classes=frozenset("BA"))
    answer = await call(agent(service, Policy(local=grant)), "whoami")
    assert answer.structured_content["allowed_cost_classes"] == ["A", "B"]
    answer = await call(agent(service), "whoami")
    assert "allowed_cost_classes" not in answer.structured_content


def test_a_policy_file_can_narrow_cost_classes(tmp_path: Any) -> None:
    content = {
        "local": {"datasets": ["*"], "allowed_cost_classes": ["A"]},
        "principals": {
            "sub:a": {"datasets": ["events"], "allowed_cost_classes": ["B", "A"]}
        },
        "default": {"datasets": ["*"]},
    }
    policy = load_policy(write(tmp_path, content), {"events"})
    assert policy.local == Grant(allowed_cost_classes=frozenset("A"))
    assert policy.principals["sub:a"] == Grant(
        frozenset({"events"}), allowed_cost_classes=frozenset("AB")
    )
    assert policy.default == Grant()


@pytest.mark.parametrize("classes", [[], ["D"], ["a"], "A", None, [["A"]]])
def test_cost_classes_that_cant_be_kept_stop_the_server(
    tmp_path: Any, classes: Any
) -> None:
    content = {"default": {"datasets": ["*"], "allowed_cost_classes": classes}}
    with pytest.raises(PolicyError, match="allowed_cost_classes"):
        load_policy(write(tmp_path, content), {"events"})


# The log.


def audit_lines(log: Any) -> list[str]:
    found = (record.getMessage() for record in log.records)
    return list(dict.fromkeys(x for x in found if x.startswith("agent_audit ")))


@pytest.mark.asyncio
async def test_the_log_says_what_was_asked_in_the_ids_of_the_model(
    audit_log: Any,
) -> None:
    _, service = costly()
    mcp = agent(service)
    asked = {**COUNT, "metrics": ["event_count"]}
    first = (await call(mcp, "query_metrics", asked)).structured_content
    await call(mcp, "query_metrics", {**asked, "as_of": first["as_of"]})
    await call(mcp, "run_verified_query", VERIFIED)
    await call(mcp, "query_metrics", {**asked, "metrics": ["SECRET-metric"]})
    await call(mcp, "describe_dataset", {"dataset": "SECRET-dataset"})
    await call(mcp, "run_verified_query", {**VERIFIED, "id": "SECRET-id"})
    lines = audit_lines(audit_log)
    plain, replayed, verified, metric, dataset, query = lines
    anchor = re.search(r" as_of=(\S+) ", plain)[1]
    assert re.fullmatch(r"\d{4}-\d\d-\d\d[T0-9:.+Z-]*", anchor)
    # The record has the time that the handle stands for, not the handle.
    assert f" as_of={anchor} " in replayed and first["as_of"] not in audit_log.text
    assert " model=events@1.0.0 metrics=event_count verified_query=- " in plain
    assert re.search(r" cost_class=[ABC] as_of=", plain)
    assert re.search(r" latency_ms=\d+ result_bytes=[1-9]\d*$", plain)
    assert " metrics=- verified_query=users cost_class=C " in verified
    assert " model=events@1.0.0 metrics=- " in metric
    assert " model=- metrics=- " in dataset
    assert " verified_query=- " in query
    assert "SECRET" not in "\n".join(lines)


@pytest.mark.asyncio
async def test_a_budget_refusal_is_logged_as_class_d(audit_log: Any) -> None:
    pinot = events_pinot()
    service = serve(pinot, events_model(policy={"max_time_range": "P1D"}))
    await call(agent(service), "query_metrics", COUNT)
    [line] = audit_lines(audit_log)
    assert " outcome=refused " in line and " cost_class=D " in line


@pytest.mark.asyncio
async def test_the_log_has_decisions_but_no_values(
    service: Any, signed_in: Any, audit_log: Any
) -> None:
    mcp = agent(service)
    secret = {**COUNT, "filters": [{"dimension": "country", "values": ["SECRET-X"]}]}
    await call(mcp, "query_metrics", secret)
    await call(mcp, "read_query", {"query": "SELECT 'SECRET-Y' FROM events"})
    messages = [record.getMessage() for record in audit_log.records]
    lines = [line for line in messages if line.startswith("agent_audit")]
    assert any("tool=query_metrics decision=allow" in line for line in lines)
    assert any("tool=read_query decision=deny:not_permitted" in line for line in lines)
    assert "SECRET" not in audit_log.text
    # Principals are named under a key, not by a hash that anyone can compute.
    guessable = hashlib.sha256(b"local").hexdigest()
    for line in lines:
        assert re.search(r"principal_id=[0-9a-f]{32} via=local ", line)
        assert " hmac_key_id=ephemeral-" in line
        assert f"principal_id={guessable[:32]}" not in line


@pytest.mark.asyncio
@pytest.mark.parametrize("level", ["INFO", "WARNING", "ERROR", "CRITICAL"])
async def test_the_server_writes_audit_records_at_every_log_level(
    service: Any, monkeypatch: pytest.MonkeyPatch, level: str
) -> None:
    app, audit = (logging.getLogger(n) for n in ("mcp-pinot", AUDIT_LOGGER))
    written = io.StringIO()
    monkeypatch.setattr(app, "handlers", [])
    monkeypatch.setattr(app, "propagate", app.propagate)
    monkeypatch.setattr(sys, "stderr", written)
    monkeypatch.setenv("MCP_LOG_LEVEL", level)
    before = app.level, audit.level
    try:
        setup_logging()
        mcp = agent(service)
        await call(mcp, "whoami")
        await call(mcp, "read_query", {"query": "SELECT 1 FROM events"})
        # Only tenant mode has slots, and one that is taken refuses the next call.
        profile = AgentProfile(
            service, service.source.pinot, Policy(), allow_local=True
        )
        profile.audit_slots = AuditSlots(1)
        with profile.audit_slots.admitted():
            refused = await call(build_agent_server(profile), "whoami")
    finally:
        app.setLevel(before[0])
        audit.setLevel(before[1])
    assert refused.is_error
    lines = written.getvalue().splitlines()
    allowed, denied, full = (x for x in lines if " mcp-pinot.audit " in x)
    assert " INFO agent_audit " in allowed and " tool=whoami decision=allow " in allowed
    assert " tool=read_query decision=deny:not_permitted " in denied
    assert full.endswith(" WARNING agent_audit_full slots=1")
    # The usual lines still follow the level.
    assert any(" mcp_audit " in x for x in lines) == (level == "INFO")


# How the server starts.


def test_the_profile_needs_models_and_verified_callers_over_http(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(server.server_config, "transport", "stdio")
    with pytest.raises(SystemExit, match="needs --semantic-models"):
        server._start_agent_profile("default", None)
    monkeypatch.setattr(server.server_config, "transport", "http")
    monkeypatch.setattr(server, "_auth", None)
    with pytest.raises(SystemExit, match="needs verified callers"):
        server._start_agent_profile("default", "models")


@pytest.mark.asyncio
async def test_the_profile_keeps_the_health_checks(
    service: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(server.server_config, "transport", "stdio")
    monkeypatch.setattr(server.server_config, "auth_provider", None)
    monkeypatch.setattr(server, "_load_semantic_models", lambda path, lock: service)
    app = server._start_agent_profile("default", "models").http_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://x") as client:
        for path, said in (("/livez", "ok"), ("/readyz", "ready")):
            response = await client.get(path)
            assert (response.status_code, response.text) == (200, said)


def test_the_profile_has_no_incident_tools() -> None:
    with pytest.raises(SystemExit, match="no incident tools"):
        server.main(["--agent-profile", "--incident-profiles", "x.json"])
