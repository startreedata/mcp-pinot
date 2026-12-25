"""The opt-in agent profile: who sees which tools and datasets, and what is logged."""

from contextlib import contextmanager
import json
import logging
import re
from typing import Any

from fastmcp import Client
from fastmcp.server.auth.auth import AccessToken
import httpx
import pytest
from semantic_pinot import events_model, events_pinot, serve

from mcp_pinot import agent_profile, server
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


# The log.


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
    # Principals are named by a hash of their name.
    for line in lines:
        assert re.search(r"principal_id=[0-9a-f]{16} via=local ", line)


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
