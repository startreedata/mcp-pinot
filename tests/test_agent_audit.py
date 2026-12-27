"""The agent audit record: keyed names, what was sent, and limits per principal."""

from contextlib import nullcontext
from dataclasses import replace
import logging
import re
from typing import Any

from fastmcp import Client
from fastmcp.server.auth.auth import AccessToken
import pytest
from semantic_pinot import events_model, events_pinot, serve

from mcp_pinot import agent_profile, observability, server
from mcp_pinot.agent_audit import (
    KEY_ENV,
    KEY_ID_ENV,
    AuditKey,
    AuditSlots,
    literal_free,
    load_audit_key,
)
from mcp_pinot.agent_profile import AgentProfile, Grant, Policy, build_agent_server
from mcp_pinot.config import PinotConfig
from mcp_pinot.pinot_client import PinotClient

KEY = AuditKey(b"k" * 32, "audit-k1")
COUNT = {
    "dataset": "events",
    "metrics": ["event_count"],
    "time": {"start": "2026-10-28", "end": "2026-11-04"},
    "filters": [{"dimension": "country", "values": ["SECRET-country"]}],
}
POLICY = Policy(default=Grant())


class Wired(PinotClient):
    """The real client's send path, answered by tables in memory."""

    def __init__(self, fake: Any) -> None:
        super().__init__(
            PinotConfig(
                controller_url="http://controller.invalid",
                broker_host="broker.invalid",
                broker_port=8000,
                broker_scheme="http",
                username=None,
                password=None,
                token=None,
                database="",
                use_msqe=False,
                request_timeout=60,
                connection_timeout=60,
                query_timeout=60,
                included_tables=None,
            )
        )
        self.fake = fake
        self.sent: list[str] = []

    def is_table_visible(self, table_name: str) -> bool:
        return self.fake.is_table_visible(table_name)

    def get_table_definition(self, table_name: str) -> Any:
        return self.fake.get_table_definition(table_name)

    def _connect_for_one_query(self) -> Any:
        return nullcontext()

    def _post_sql(self, cursor: Any, sql: str, options: Any, **_: Any) -> Any:
        self.sent.append(sql)
        self.options = list(options)

        class Response:
            status_code = 200
            raise_for_status = staticmethod(lambda: None)

        return Response()

    def _decode_answer(self, response: Any, sql: str) -> Any:
        native = self.fake.run_generated_query(
            sql, table="events", options=self.options, timeout_ms=1000, request_id="r"
        )
        metadata = replace(native.metadata, native_query_id=f"90{len(self.sent)}")
        return replace(native, metadata=metadata)


def token(subject: str, client: str = "shared-app") -> AccessToken:
    return AccessToken(
        token="SECRET-token",
        client_id=client,
        scopes=["pinot:semantic"],
        claims={"sub": subject},
    )


@pytest.fixture
def signed_in(monkeypatch: pytest.MonkeyPatch) -> Any:
    def use(access: AccessToken) -> None:
        monkeypatch.setattr(agent_profile, "get_access_token", lambda: access)
        monkeypatch.setattr(server, "get_access_token", lambda: access)

    return use


@pytest.fixture
def audit_log(caplog: pytest.LogCaptureFixture) -> Any:
    logger = logging.getLogger("mcp-pinot")
    logger.addHandler(caplog.handler)
    caplog.set_level(logging.INFO, logger="mcp-pinot")
    yield caplog
    logger.removeHandler(caplog.handler)


def records(log: Any) -> list[dict[str, str]]:
    lines = dict.fromkeys(record.getMessage() for record in log.records)
    return [
        dict(part.split("=", 1) for part in line.split()[1:])
        for line in lines
        if line.startswith("agent_audit ")
    ]


def profile(key: AuditKey | None = KEY) -> tuple[AgentProfile, Wired]:
    fake = events_pinot()
    service = serve(fake, events_model())
    pinot = Wired(fake)
    service.source.pinot = pinot
    return AgentProfile(service, pinot, POLICY, allow_local=False, audit_key=key), pinot


async def call(mcp: Any, tool: str, arguments: dict[str, Any]) -> Any:
    async with Client(mcp) as client:
        return await client.call_tool(tool, arguments, raise_on_error=False)


@pytest.mark.asyncio
async def test_the_record_attributes_what_was_sent_without_names_or_literals(
    signed_in: Any, audit_log: Any
) -> None:
    served, pinot = profile()
    signed_in(token("SECRET-person", client="SECRET-app"))
    mcp = build_agent_server(served)
    for country in ("SECRET-one", "SECRET-two"):
        filters = [{"dimension": "country", "values": [country]}]
        await call(mcp, "query_metrics", {**COUNT, "filters": filters})
    first, second = records(audit_log)
    assert first["principal_id"] == KEY.pseudonym("principal:sub:SECRET-person")
    assert first["client_hmac"] == KEY.pseudonym("client:SECRET-app")
    assert first["hmac_key_id"] == "audit-k1"
    assert first["tables"] == "events" and first["engine"] == "single_stage"
    assert int(first["broker_statements"]) >= 1 and pinot.sent
    for field in ("client_query_ids", "broker_request_ids", "sql_digests"):
        assert first[field] != "-"
    assert re.fullmatch(r"[0-9a-f]{32}(,[0-9a-f]{32})*", first["sql_digests"])
    assert re.fullmatch(r"\d+", first["docs_scanned"])
    # The main statements differ only in a literal, so they have the same digest.
    assert set(first["sql_digests"].split(",")) & set(second["sql_digests"].split(","))
    written = "\n".join(
        record.getMessage()
        for record in audit_log.records
        if record.name == "mcp-pinot.audit"
    )
    assert "SECRET" not in written and "SELECT" not in written


def test_a_statement_shape_has_no_literals() -> None:
    sql = (
        "SELECT \"name\", SUM(x) FROM t WHERE a = 'it''s SECRET' -- SECRET\n"
        "AND b IN (12, 34.5e2, -6) AND c = TRUE /* SECRET */ LIMIT 77"
    )
    shape = literal_free(sql)
    assert not re.search(r"SECRET|12|34|77|TRUE", shape)
    assert literal_free("select x from t where b in (1)") == literal_free(
        "SELECT X FROM T WHERE B IN ('a', 'b', 'c')"
    )
    assert literal_free("SELECT 'unclosed") == ""


def test_the_key_is_configured_whole_or_made_for_this_process() -> None:
    configured = load_audit_key({KEY_ENV: "s" * 32, KEY_ID_ENV: "audit-k1"})
    assert configured == AuditKey(b"s" * 32, "audit-k1")
    assert "sss" not in repr(configured)
    one, other = load_audit_key({}), load_audit_key({})
    assert one.key != other.key and one.key_id != other.key_id
    for environ in (
        {KEY_ENV: "s" * 32},
        {KEY_ID_ENV: "audit-k1"},
        {KEY_ENV: "short", KEY_ID_ENV: "audit-k1"},
        {KEY_ENV: "s" * 32, KEY_ID_ENV: "has space"},
        {KEY_ENV: "s" * 32, KEY_ID_ENV: "ephemeral-1"},
    ):
        with pytest.raises(ValueError, match="MCP_AGENT_AUDIT_KEY"):
            load_audit_key(environ)


@pytest.mark.asyncio
async def test_subjects_of_one_application_have_their_own_rate_and_a_record(
    signed_in: Any, audit_log: Any
) -> None:
    served, _ = profile()
    limit = server._ToolRateLimitMiddleware(0.001, 1, agent_profile=served)
    mcp = build_agent_server(served, middleware=[limit])
    signed_in(token("first"))
    assert not (await call(mcp, "whoami", {})).is_error
    signed_in(token("second"))
    assert not (await call(mcp, "whoami", {})).is_error
    with pytest.raises(Exception, match="rate limit"):
        await call(mcp, "whoami", {})
    last = records(audit_log)[-1]
    assert last["decision"] == "deny:rate_limited"
    assert last["principal_id"] == KEY.pseudonym("principal:sub:second")


@pytest.mark.asyncio
async def test_the_transport_line_of_the_profile_names_no_principal(
    signed_in: Any, audit_log: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    served, _ = profile()
    signed_in(token("SECRET-person"))
    monkeypatch.setattr(
        observability, "get_access_token", lambda: token("SECRET-person")
    )
    monkeypatch.setattr(server, "_RATE_LIMIT_RPS", 0.001)
    monkeypatch.setattr(server, "_RATE_LIMIT_BURST", 2)
    mcp = build_agent_server(served, middleware=server._agent_middleware(served))
    assert not (await call(mcp, "whoami", {})).is_error
    assert (await call(mcp, "no_such_tool", {})).is_error
    with pytest.raises(Exception, match="rate limit"):
        await call(mcp, "whoami", {})
    lines = dict.fromkeys(record.getMessage() for record in audit_log.records)
    transport = [
        dict(part.split("=", 1) for part in line.split()[1:])
        for line in lines
        if line.startswith("mcp_audit ")
    ]
    assert [line["status"] for line in transport] == ["success", "error", "error"]
    assert {line["principal_id"] for line in transport} == {"unknown"}
    # The keyed record of the refused call is still found by its request_id.
    [refused] = [
        it for it in records(audit_log) if it["decision"] == "deny:rate_limited"
    ]
    assert refused["request_id"] == transport[-1]["request_id"]
    assert refused["principal_id"] == KEY.pseudonym("principal:sub:SECRET-person")


def test_a_rate_refusal_takes_an_audit_slot(audit_log: Any) -> None:
    served, _ = profile()
    served.audit_slots = AuditSlots(1)
    signed_token = token("first")
    caller = served.caller(signed_token)
    assert caller is not None
    with served.audit_slots.admitted():
        served.audit_rate_limited(caller, "whoami")
    assert not records(audit_log) and "agent_audit_full slots=1" in audit_log.text


@pytest.mark.asyncio
async def test_governed_sql_is_attributed_too(audit_log: Any) -> None:
    served, pinot = profile()
    served.allow_local, served.policy = True, Policy(local=Grant(sql=True))
    query = (
        "SELECT COUNT(*) AS secret_alias FROM events WHERE ts >= 1793145600000 "
        "AND ts < 1793750400000 AND country = 'SECRET-literal' "
        'AND "is_bot" = false AND "is_bot" IS NOT NULL LIMIT 1'
    )
    await call(build_agent_server(served), "read_query", {"query": query})
    [line] = records(audit_log)
    assert pinot.sent, line
    assert line["tables"] == "events" and line["engine"] == "single_stage"
    assert line["sql_digests"] != "-" and line["broker_request_ids"] != "-"
    assert "secret" not in str(line).lower()


@pytest.mark.asyncio
async def test_unknown_caller_rate_refusal_is_recorded(
    signed_in: Any, audit_log: Any
) -> None:
    served, _ = profile()
    served.issuer = "expected"
    signed_in(token("unknown"))
    assert served.caller() is None
    limit = server._ToolRateLimitMiddleware(0.001, 1, agent_profile=served)
    mcp = build_agent_server(
        served, middleware=[observability.AuditMiddleware(name_principal=False), limit]
    )
    assert (await call(mcp, "whoami", {})).is_error
    with pytest.raises(Exception, match="rate limit"):
        await call(mcp, "whoami", {})
    entries = records(audit_log)
    assert [it["decision"] for it in entries] == [
        "deny:unknown_principal",
        "deny:rate_limited",
    ]
    assert {it["principal_id"] for it in entries} == {"unknown"}
