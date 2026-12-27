"""Tenant mode of the agent profile, against a synthetic broker with two canaries.

The broker here is a stand-in. A "correct" broker holds only the rows of its tenant,
as a row filter would leave them, and says rlsFiltersApplied. Others ignore the
filter, or say that they applied it when they didn't. None of this certifies a real
broker; docs/tenant-mode.md says how to stage that.
"""

from collections.abc import Mapping, Sequence
import copy
import json
import logging
import re
import time
from typing import Any

from fastmcp import Client
from fastmcp.server.auth.auth import AccessToken
from pinotdb import NativeQueryResult
from pinotdb.native import decode_query_response
import pytest
from semantic_pinot import (
    END,
    START,
    FakePinot,
    events,
    events_model,
    events_table,
    ms,
    serve,
)

from mcp_pinot import agent_profile, server
from mcp_pinot.agent_profile import AgentProfile, Grant, Policy, build_agent_server
from mcp_pinot.agent_replay import Replay
from mcp_pinot.config import PinotConfig
from mcp_pinot.pinot_client import PinotClient
from mcp_pinot.tenant import (
    PredicateError,
    TenantColumn,
    TenantError,
    bind_predicate,
    load_tenancy,
    verify_predicate,
)

ISSUER = "https://id.partner.example"
KEY = "k" * 40
WEEK = {"start": "2026-10-28", "end": "2026-11-04"}
COUNT = {"dataset": "events", "metrics": ["event_count"], "time": WEEK}
BY_PLATFORM = {**COUNT, "dimensions": ["platform"], "limit": 10}
VALUES = {"acme": 4242, "globex": 5151, "initech": 6161}
SEMANTIC = {
    "find_metrics",
    "describe_dataset",
    "lookup_values",
    "query_metrics",
    "run_verified_query",
}
COLUMN = TenantColumn("events", "events", "account_id", "LONG", "tenant_id")


def definition() -> dict[str, Any]:
    found = events_table()
    found["schema"]["dimensionFieldSpecs"].append(
        {"name": "account_id", "dataType": "LONG"}
    )
    return found


def rows(*tenants: str) -> list[dict[str, Any]]:
    """The events, each of one tenant in turn, and only those of some tenants."""
    names = list(VALUES)
    found = [
        {**row, "account_id": VALUES[names[index % 3]]}
        for index, row in enumerate(events())
    ]
    # The first canary needs more than max_rows rows for the capacity proof. The
    # copies are older than the week that the tests ask about.
    found += [
        row
        for row in found
        if row["account_id"] == VALUES["acme"] and row["ts"] < ms(WEEK["start"])
    ] * 3
    wanted = {VALUES[name] for name in tenants or names}
    return [row for row in found if row["account_id"] in wanted]


def fake(*tenants: str, extra: Sequence[dict[str, Any]] = ()) -> FakePinot:
    pinot = FakePinot()
    pinot.add(copy.deepcopy(definition()), [*rows(*tenants), *extra])
    return pinot


def refusal(sql: str, code: int, message: str = "refused") -> NativeQueryResult:
    payload = {
        "exceptions": [{"errorCode": code, "message": message}],
        "numServersQueried": 1,
        "numServersResponded": 1,
        "numGroupsLimitReached": False,
    }
    return decode_query_response(payload, sql=sql)


class _Missing:
    """What the StarTree template renderer answers without the URL parameter."""

    status_code = 400

    def json(self) -> dict[str, str]:
        return {"code": "RLS_PARAM_MISSING"}


class MissingParameterError(Exception):
    response = _Missing()


class Broker:
    """A broker as one tenant's credential sees it."""

    def __init__(
        self,
        pinot: FakePinot,
        parameters: Mapping[str, str] | None = None,
        *,
        says_rls: bool = True,
        needs_parameter: bool = True,
        refuses_set: bool = True,
    ) -> None:
        self.pinot = pinot
        self.parameters = dict(parameters or {})
        self.says_rls = says_rls
        self.needs_parameter = needs_parameter
        self.refuses_set = refuses_set
        self.sent: list[str] = []

    def run_generated_query(
        self,
        sql: str,
        *,
        table: str,
        options: Sequence[str],
        timeout_ms: int,
        request_id: str,
    ) -> NativeQueryResult:
        self.sent.append(sql)
        if self.refuses_set and sql.lstrip().upper().startswith("SET"):
            return refusal(sql, 700, "Query options are not allowed in the SQL")
        if self.needs_parameter and "tenant_id" not in self.parameters:
            raise MissingParameterError()
        native = self.pinot.run_generated_query(
            sql,
            table=table,
            options=options,
            timeout_ms=timeout_ms,
            request_id=request_id,
        )
        if "numGroupsLimit=1" in options:
            # As Pinot: it keeps one group and says that it reached the limit.
            raw = native.raw_response
            raw["numGroupsLimitReached"] = True
            raw["resultTable"]["rows"] = raw["resultTable"]["rows"][:1]
            native = decode_query_response(raw, sql=sql)
        if self.says_rls:
            native.raw_response["rlsFiltersApplied"] = True
        return native


def config(**changes: Any) -> dict[str, Any]:
    content: dict[str, Any] = {
        "format": "mcp-pinot.tenants/v1",
        "broker": {
            "min_version": "0.20.0",
            "distribution": "startree",
            # Read only by the real proof. These tests give the versions directly.
            "version_file": "versions.json",
        },
        "proof": {
            "canaries": ["acme", "globex"],
            # The synthetic events are of two past weeks, not of yesterday.
            "windows": {"events": {"start_ms": START, "end_ms": END}},
        },
        "audit": {"key_env": "AUDIT_KEY", "key_id": "psm-audit-k1"},
        "datasets": {
            "events": {
                "column": "account_id",
                "type": "LONG",
                "url_parameter": "tenant_id",
            }
        },
        "tenants": {
            name: {
                "value": value,
                "datasets": ["events"],
                "credential": {"token_env": f"PINOT_TENANT_{name.upper()}"},
            }
            for name, value in VALUES.items()
        },
        "bindings": [
            {
                "issuer": ISSUER,
                "claim": "org_account_id",
                "equals": str(value),
                "tenant": name,
            }
            for name, value in VALUES.items()
        ],
    }
    return content | changes


class World:
    """An internal Pinot with every row, and one correct broker per tenant."""

    def __init__(self, tmp_path: Any, **brokers: Any) -> None:
        self.internal = fake()
        self.own = {name: fake(name) for name in VALUES}
        self.brokers = brokers
        self.versions = {"controller": "0.20.0", "broker": "0.20.0"}
        self.service = serve(self.internal)
        self.path = tmp_path / "tenants.json"
        self.path.write_text(json.dumps(config()), encoding="utf-8")

    def connect(self, tenant: Any, parameters: Mapping[str, str]) -> Broker:
        made = self.brokers.get(tenant.name)
        if made is not None:
            return made(self, tenant, parameters)
        return Broker(self.own[tenant.name], parameters)

    def tenancy(self, path: Any = None) -> Any:
        models = {name: e.model for name, e in self.service.entries.items()}
        return load_tenancy(
            str(path or self.path),
            models,
            {ISSUER},
            self.internal,
            connect=self.connect,
            versions=lambda: self.versions,
            environ={"AUDIT_KEY": KEY},
        )


TOKEN = "eyJ-secret-bearer-value"


def tenant_token(value: Any = "4242", *scopes: str, **claims: Any) -> AccessToken:
    claims = {
        "iss": ISSUER,
        "sub": "agent-17",
        "exp": int(time.time()) + 600,
        "org_account_id": value,
    } | claims
    claims = {key: item for key, item in claims.items() if item is not ...}
    return AccessToken(
        token=TOKEN,
        client_id="agent-app",
        scopes=list(scopes or ["pinot:semantic"]),
        claims=claims,
    )


def static_token(*scopes: str) -> AccessToken:
    return AccessToken(
        token="t", client_id="mcp-static-client", scopes=list(scopes), claims={}
    )


@pytest.fixture
def signed_in(monkeypatch: pytest.MonkeyPatch) -> Any:
    def use(access: AccessToken | None) -> None:
        monkeypatch.setattr(agent_profile, "get_access_token", lambda: access)

    return use


@pytest.fixture
def audit_log(caplog: pytest.LogCaptureFixture) -> Any:
    logger = logging.getLogger("mcp-pinot")
    logger.addHandler(caplog.handler)
    caplog.set_level(logging.INFO, logger="mcp-pinot")
    yield caplog
    logger.removeHandler(caplog.handler)


def profile_of(
    world: World, tenancy: Any, policy: Policy | None = None, slots: int = 64
) -> AgentProfile:
    return AgentProfile(
        world.service,
        world.internal,
        policy or Policy(),
        allow_local=False,
        issuer=ISSUER,
        tenancy=tenancy,
        audit_slots=slots,
    )


def agent(world: World, tenancy: Any, policy: Policy | None = None) -> Any:
    return serve_profile(profile_of(world, tenancy, policy))


def serve_profile(profile: AgentProfile) -> Any:
    return build_agent_server(profile, middleware=server._agent_middleware())


async def tools_of(mcp: Any) -> set[str]:
    async with Client(mcp) as client:
        return {tool.name for tool in await client.list_tools()}


async def call(mcp: Any, tool: str, arguments: dict[str, Any] | None = None) -> Any:
    async with Client(mcp) as client:
        result = await client.call_tool(tool, arguments or {}, raise_on_error=False)
    return result


async def answer_of(mcp: Any, tool: str, arguments: dict[str, Any]) -> dict:
    result = await call(mcp, tool, arguments)
    assert not result.is_error, result
    return result.structured_content


async def internal_rows(tenant: str, arguments: dict[str, Any]) -> Any:
    """What the server's own credential answers on only the rows of one tenant."""
    service = serve(fake(tenant))
    profile = AgentProfile(service, service.source.pinot, Policy(), allow_local=True)
    mcp = build_agent_server(profile)
    return (await answer_of(mcp, "query_metrics", arguments))["rows"]


# The predicate.


def test_the_predicate_goes_first_in_the_outer_where() -> None:
    predicate = COLUMN.predicate(4242)
    plain = 'SELECT COUNT(*) AS "rows"\nFROM "events"\nLIMIT 1'
    assert bind_predicate(plain, "events", predicate) == (
        'SELECT COUNT(*) AS "rows"\nFROM "events"\nWHERE "account_id" = 4242\nLIMIT 1'
    )
    written = (
        'SELECT "platform", COUNT(*) FILTER (WHERE "level" > 0) AS "n"\n'
        'FROM "events"\nWHERE "is_bot" = false OR "level" = 1\n'
        'GROUP BY "platform"\nORDER BY "platform"\nLIMIT 11'
    )
    bound = bind_predicate(written, "events", predicate)
    assert (
        'WHERE "account_id" = 4242 AND ("is_bot" = false OR "level" = 1)\n'
        'GROUP BY "platform"'
    ) in bound
    # The FILTER keeps its own WHERE, untouched.
    assert 'FILTER (WHERE "level" > 0)' in bound
    verify_predicate(bound, COLUMN, 4242)
    plan = 'EXPLAIN PLAN FOR SELECT "ts", COUNT(*)\nFROM "events"\nGROUP BY "ts"'
    bound_plan = bind_predicate(plan, "events", predicate)
    assert bound_plan.startswith("EXPLAIN PLAN FOR SELECT")
    verify_predicate(bound_plan, COLUMN, 4242)


def test_a_signed_tenant_key_keeps_its_sign() -> None:
    bound = bind_predicate(
        "SELECT COUNT(*) FROM events", "events", COLUMN.predicate(-42)
    )
    verify_predicate(bound, COLUMN, -42)
    with pytest.raises(PredicateError):
        verify_predicate(bound, COLUMN, 42)


@pytest.mark.parametrize(
    "sql",
    [
        'SELECT a FROM "events" JOIN "other" ON 1 = 1 LIMIT 1',
        'SELECT a FROM (SELECT a FROM "events") LIMIT 1',
        'SELECT a FROM "events" WHERE a IN (SELECT a FROM "events") LIMIT 1',
        'SELECT a FROM "events" UNION ALL SELECT a FROM "events"',
        'SELECT a FROM "events" e LIMIT 1',
        'SELECT a FROM "other" LIMIT 1',
        'SELECT a FROM "events" -- WHERE 1 = 1\nLIMIT 1',
        'SELECT a FROM "events"; SELECT 1',
        'SET useMultistageEngine=true; SELECT a FROM "events"',
        'WITH x AS (SELECT 1) SELECT a FROM "events"',
        'SELECT a FROM "events" WHERE  LIMIT 1',
    ],
)
def test_a_statement_that_cant_be_bound_is_refused(sql: str) -> None:
    with pytest.raises(PredicateError):
        bind_predicate(sql, "events", COLUMN.predicate(4242))


@pytest.mark.parametrize(
    "sql",
    [
        'SELECT a FROM "events" WHERE "account_id" = 4242 OR 1 = 1 LIMIT 1',
        'SELECT a FROM "events" WHERE "account_id" = 5151 LIMIT 1',
        'SELECT a FROM "events" WHERE 1 = 1 AND "account_id" = 4242 LIMIT 1',
        'SELECT a FROM "events" WHERE "account_id" = \'4242\' LIMIT 1',
        'SELECT a FROM "events" LIMIT 1',
    ],
)
def test_the_check_reads_the_statement_back(sql: str) -> None:
    with pytest.raises(PredicateError):
        verify_predicate(sql, COLUMN, 4242)


# The proof.


def test_the_proof_passes_with_two_canaries(tmp_path: Any) -> None:
    world = World(tmp_path)
    tenancy = world.tenancy()
    assert tenancy.guard.state == "pending" and not tenancy.guard.serving("acme")
    report = tenancy.guard.prove()
    assert report.state == "passed", report.failures
    assert report.tenants == {"acme", "globex", "initech"}
    assert all(tenancy.guard.serving(name) for name in VALUES)


def liar(world: World, tenant: Any, parameters: Mapping[str, str]) -> Broker:
    """A broker that says it applied the row filter, and returns every row."""
    return Broker(world.internal, parameters)


def ignoring(world: World, tenant: Any, parameters: Mapping[str, str]) -> Broker:
    """An open-source broker that ignores ?tenant_id, as the live check showed."""
    return Broker(world.internal, parameters, says_rls=False, needs_parameter=False)


def unparameterised(world: World, tenant: Any, parameters: Mapping[str, str]) -> Any:
    return Broker(world.own[tenant.name], parameters, needs_parameter=False)


def accepts_set(world: World, tenant: Any, parameters: Mapping[str, str]) -> Any:
    return Broker(world.own[tenant.name], parameters, refuses_set=False)


@pytest.mark.parametrize(
    ("brokers", "says"),
    [
        ({"acme": ignoring}, "doesn't report rlsFiltersApplied"),
        ({"globex": liar}, "row filter doesn't hold"),
        ({"globex": liar}, "rows of acme can be seen"),
        ({"acme": unparameterised}, "missing parameter rejection was not confirmed"),
        ({"acme": accepts_set}, "SET statement isn't refused"),
    ],
)
def test_the_proof_fails_closed(tmp_path: Any, brokers: dict, says: str) -> None:
    world = World(tmp_path, **brokers)
    tenancy = world.tenancy()
    report = tenancy.guard.prove()
    assert report.state == "failed"
    assert any(says in failure for failure in report.failures), report.failures
    assert not any(tenancy.guard.serving(name) for name in VALUES)


def test_a_version_below_the_floor_unloads_tenants(tmp_path: Any) -> None:
    world = World(tmp_path)
    tenancy = world.tenancy()
    assert tenancy.guard.prove().state == "passed"
    # A downgrade between two runs of the proof.
    world.versions = {"controller": "0.20.0", "broker": "0.19.3"}
    report = tenancy.guard.prove()
    assert report.state == "failed" and "below 0.20.0" in report.failures[0]
    assert not tenancy.guard.serving("acme")
    world.versions = {"controller": "0.20.0"}
    assert tenancy.guard.prove().state == "failed"
    # A build that isn't a stable release can't meet the floor.
    world.versions = {"controller": "0.20.0", "broker": "0.20.0-SNAPSHOT"}
    assert tenancy.guard.prove().state == "failed"


def test_a_tenant_whose_own_check_fails_stays_off(tmp_path: Any) -> None:
    world = World(tmp_path, initech=liar)
    tenancy = world.tenancy()
    report = tenancy.guard.prove()
    assert report.state == "passed" and report.tenants == {"acme", "globex"}
    assert not tenancy.guard.serving("initech")
    assert tenancy.guard.state_for("initech") == "failed"


def test_an_old_proof_counts_as_none(tmp_path: Any) -> None:
    world = World(tmp_path)
    now = [0.0]
    models = {name: e.model for name, e in world.service.entries.items()}
    tenancy = load_tenancy(
        str(world.path),
        models,
        {ISSUER},
        world.internal,
        connect=world.connect,
        versions=lambda: world.versions,
        environ={"AUDIT_KEY": KEY},
        interval=600,
        clock=lambda: now[0],
    )
    tenancy.guard.prove()
    now[0] = 130
    assert tenancy.guard.refresh_delay() == 350
    now[0] = 599
    assert tenancy.guard.refresh_delay() == 0
    assert tenancy.guard.serving("acme")
    now[0] = 601
    assert not tenancy.guard.serving("acme") and tenancy.guard.state == "stale"


# Calls of a tenant.


@pytest.mark.asyncio
async def test_a_tenant_gets_its_own_rows_and_no_sql(
    tmp_path: Any, signed_in: Any
) -> None:
    world = World(tmp_path)
    tenancy = world.tenancy()
    tenancy.guard.prove()
    # The proof used the server's credential. A tenant's calls never do.
    proven = len(world.internal.queries)
    # The policy would give SQL to every principal, but never to a tenant.
    mcp = agent(world, tenancy, Policy(default=Grant(None, sql=True)))
    signed_in(tenant_token("4242", "pinot:semantic", "pinot:sql"))
    assert await tools_of(mcp) == {"whoami", *SEMANTIC}
    assert (await call(mcp, "read_query", {"query": "SELECT 1 FROM events"})).is_error
    answer = await answer_of(mcp, "query_metrics", BY_PLATFORM)
    assert answer["status"] == "complete"
    assert answer["rows"] == await internal_rows("acme", BY_PLATFORM)
    # Each statement carried the predicate and ran on acme's own credential.
    broker = tenancy.client("acme").broker
    assert broker.sent and all('"account_id" = 4242' in sql for sql in broker.sent)
    assert broker.parameters == {"tenant_id": "4242"}
    assert len(world.internal.queries) == proven


@pytest.mark.asyncio
async def test_the_layers_lock_holds_when_the_broker_lies(
    tmp_path: Any, signed_in: Any
) -> None:
    world = World(tmp_path)
    tenancy = world.tenancy()
    assert tenancy.guard.prove().state == "passed"
    # After the proof, the broker starts to return every row and still says RLS.
    tenancy.client("acme").broker = Broker(world.internal, {"tenant_id": "4242"})
    signed_in(tenant_token("4242"))
    answer = await answer_of(agent(world, tenancy), "query_metrics", BY_PLATFORM)
    assert answer["rows"] == await internal_rows("acme", BY_PLATFORM)


@pytest.mark.asyncio
async def test_rows_without_the_brokers_confirmation_are_withheld(
    tmp_path: Any, signed_in: Any, audit_log: Any
) -> None:
    world = World(tmp_path)
    tenancy = world.tenancy()
    tenancy.guard.prove()
    tenancy.client("acme").broker = Broker(
        world.own["acme"], {"tenant_id": "4242"}, says_rls=False
    )
    mcp = agent(world, tenancy)
    signed_in(tenant_token("4242"))
    answer = await answer_of(mcp, "query_metrics", COUNT)
    assert answer["status"] == "incomplete" and "rows" not in answer
    assert answer["reasons"][0]["code"] == "RLS_NOT_CONFIRMED"
    assert "tenant_alert" in audit_log.text
    # Every tenant is off until the proof passes again.
    signed_in(tenant_token("5151"))
    again = await answer_of(mcp, "query_metrics", COUNT)
    assert again["reasons"][0]["code"] == "MODEL_UNAVAILABLE"
    assert tenancy.guard.state == "failed"
    assert tenancy.guard.prove().state == "passed"


@pytest.mark.asyncio
async def test_without_a_proof_tenants_get_nothing_from_pinot(
    tmp_path: Any, signed_in: Any
) -> None:
    world = World(tmp_path, acme=ignoring)
    tenancy = world.tenancy()
    assert tenancy.guard.prove().state == "failed"
    broker = tenancy.client("acme").broker
    sent = len(broker.sent)
    mcp = agent(world, tenancy)
    signed_in(tenant_token("4242"))
    whoami = await answer_of(mcp, "whoami", {})
    assert whoami["access"] == "tenant"
    assert whoami["tenant_binding"] == {
        "value": "redacted",
        "enforced_by": ["compiler", "broker_row_filter"],
        "startup_proof": "failed",
    }
    for tool, arguments in (
        ("query_metrics", COUNT),
        ("describe_dataset", {"dataset": "events"}),
        ("lookup_values", {"dataset": "events", "dimension": "country"}),
    ):
        answer = await answer_of(mcp, tool, arguments)
        assert answer["reasons"][0]["code"] == "MODEL_UNAVAILABLE"
    assert len(broker.sent) == sent


# Who is a tenant.


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "token",
    [
        tenant_token("9999"),
        tenant_token(["4242"]),
        tenant_token(True),
        tenant_token(None),
    ],
)
async def test_a_token_of_a_tenant_issuer_is_never_internal(
    tmp_path: Any, signed_in: Any, token: AccessToken
) -> None:
    world = World(tmp_path)
    tenancy = world.tenancy()
    tenancy.guard.prove()
    # Every internal principal would get every dataset and SQL.
    mcp = agent(world, tenancy, Policy(default=Grant(None, sql=True)))
    signed_in(token)
    assert await tools_of(mcp) == {"whoami"}
    answer = await answer_of(mcp, "whoami", {})
    assert answer["reasons"][0]["code"] == "PRINCIPAL_NOT_BOUND"


@pytest.mark.asyncio
async def test_the_tenant_comes_only_from_the_token(
    tmp_path: Any, signed_in: Any
) -> None:
    world = World(tmp_path)
    tenancy = world.tenancy()
    tenancy.guard.prove()
    mcp = agent(world, tenancy)
    signed_in(tenant_token("4242"))
    # A tenant in the arguments isn't part of any tool.
    result = await call(mcp, "query_metrics", {**BY_PLATFORM, "tenant": "globex"})
    content = result.structured_content
    assert content["status"] == "refused" and "rows" not in content
    answer = await answer_of(mcp, "query_metrics", BY_PLATFORM)
    assert answer["rows"] == await internal_rows("acme", BY_PLATFORM)
    # A token of another issuer is no tenant, and its subject is nobody here.
    signed_in(tenant_token("4242", iss="https://other.example"))
    assert await tools_of(mcp) == set()


@pytest.mark.asyncio
async def test_the_static_token_stays_internal(tmp_path: Any, signed_in: Any) -> None:
    world = World(tmp_path)
    tenancy = world.tenancy()
    tenancy.guard.prove()
    mcp = agent(world, tenancy)
    signed_in(static_token("pinot:semantic"))
    answer = await answer_of(mcp, "whoami", {})
    assert answer["access"] == "internal" and "tenant_binding" not in answer
    counted = await answer_of(mcp, "query_metrics", COUNT)
    # Internal callers read every tenant's rows, with the server's own credential.
    assert counted["provenance"]["sql"]
    assert not any(tenancy.client(name).broker.sent for name in ("initech",))


def test_an_as_of_doesnt_cross_tenants(tmp_path: Any) -> None:
    world = World(tmp_path)
    tenancy = world.tenancy()
    model = world.service.entries["events"].model
    acme = Replay("sub:agent-17", "token", model, tenancy.binding_hash("acme"))
    globex = Replay("sub:agent-17", "token", model, tenancy.binding_hash("globex"))
    internal = Replay("sub:agent-17", "token", model)
    token = acme.issue("2026-11-04T00:00:00Z")
    assert acme.resolve(token) == "2026-11-04T00:00:00Z"
    assert globex.resolve(token) is None and internal.resolve(token) is None


# What a tenant sees, and what is logged.


@pytest.mark.asyncio
async def test_a_tenant_sees_no_sql_tables_or_cluster_statistics(
    tmp_path: Any, signed_in: Any
) -> None:
    world = World(tmp_path)
    tenancy = world.tenancy()
    tenancy.guard.prove()
    mcp = agent(world, tenancy)
    signed_in(tenant_token("4242"))
    answer = await answer_of(mcp, "query_metrics", COUNT)
    provenance, cost = answer["provenance"], answer["cost"]
    assert "sql" not in provenance and "table" not in provenance
    assert re.fullmatch(r"sha256:[0-9a-f]{64}", provenance["sql_sha256"])
    assert set(cost) <= {"queries", "docs_scanned", "time_ms", "answer_query_sent"}
    planned = await answer_of(mcp, "query_metrics", {**COUNT, "dry_run": True})
    assert set(planned.get("plan", {})) <= {"sql_sha256"}
    described = await answer_of(mcp, "describe_dataset", {"dataset": "events"})
    assert "table" not in described.get("dataset", {})
    assert "events_OFFLINE" not in json.dumps([answer, planned, described])


@pytest.mark.asyncio
async def test_the_envelope_of_a_canary_ignores_another_tenants_rows(
    tmp_path: Any, signed_in: Any
) -> None:
    """The CI check of the design: rows added for B change nothing of A's answer."""
    world = World(tmp_path)
    tenancy = world.tenancy()
    tenancy.guard.prove()
    mcp = agent(world, tenancy)
    signed_in(tenant_token("4242"))
    # A broker with every row, so that only the layer's predicate keeps B's out.
    client = tenancy.client("acme")
    client.broker = Broker(world.internal, {"tenant_id": "4242"})
    # One as_of token for both answers, as the design's check has it.
    first = await answer_of(mcp, "query_metrics", BY_PLATFORM)
    anchored = {**BY_PLATFORM, "as_of": first["as_of"]}
    before = await answer_of(mcp, "query_metrics", anchored)
    more = [dict(row, account_id=5151) for row in rows("globex")]
    client.broker = Broker(fake(extra=more), {"tenant_id": "4242"})
    after = await answer_of(mcp, "query_metrics", anchored)
    assert after["rows"] == await internal_rows("acme", BY_PLATFORM)

    def stable(answer: dict) -> dict:
        kept = {key: value for key, value in answer.items() if key != "as_of"}
        kept["cost"] = {
            key: value for key, value in answer["cost"].items() if key != "time_ms"
        }
        kept["provenance"] = {
            key: value
            for key, value in answer["provenance"].items()
            if key != "request_id"
        }
        return kept

    assert stable(after) == stable(before)


@pytest.mark.asyncio
async def test_the_audit_names_tenants_by_a_keyed_hash(
    tmp_path: Any, signed_in: Any, audit_log: Any
) -> None:
    world = World(tmp_path)
    tenancy = world.tenancy()
    tenancy.guard.prove()
    mcp = agent(world, tenancy)
    signed_in(tenant_token("4242"))
    await answer_of(mcp, "query_metrics", COUNT)
    await call(mcp, "read_query", {"query": "SELECT 1 FROM events"})
    # The capture can see a record twice, through the logger and through the root.
    lines = list(
        dict.fromkeys(
            record.getMessage()
            for record in audit_log.records
            if record.getMessage().startswith("agent_audit")
        )
    )
    [allowed] = [line for line in lines if "decision=allow" in line]
    assert "audience=tenant" in allowed and "hmac_key_id=psm-audit-k1" in allowed
    assert re.search(r"tenant_id=[0-9a-f]{32} ", allowed)
    assert re.search(r"principal_id=[0-9a-f]{32} ", allowed)
    statements = int(re.search(r"statements=(\d+)", allowed)[1])
    assert statements > 0
    assert f"predicate_bound={statements} rls_confirmed={statements}" in allowed
    assert any("tool=read_query decision=deny:not_permitted" in x for x in lines)
    # The ids join the broker log; the numbers are the tenant's own statements.
    sent = tenancy.client("acme").broker
    ids = re.search(r"client_query_ids=(\S+)", allowed)[1].split(",")
    assert len(ids) == statements and all(re.fullmatch(r"[\w.:-]+", i) for i in ids)
    assert int(re.search(r"docs_scanned=(\d+)", allowed)[1]) > 0
    assert re.search(r"broker_ms=\d+ latency_ms=\d+ result_bytes=[1-9]\d*$", allowed)
    text = "\n".join(lines)
    assert "acme" not in text and "agent-17" not in text
    # No SQL, literal, tenant value or token reaches the record.
    # (Random hex ids could hold the digits 4242, so the value is checked in SQL.)
    for secret in ("SELECT", "account_id", "= 4242", "is_bot", TOKEN, *sent.sent[:1]):
        assert secret not in text


@pytest.mark.asyncio
@pytest.mark.parametrize("dry_run", [False, True])
async def test_a_tenant_entry_narrows_its_cost_classes(
    tmp_path: Any, signed_in: Any, dry_run: bool
) -> None:
    world = World(tmp_path)
    content = config()
    content["tenants"]["acme"]["allowed_cost_classes"] = ["A", "B"]
    content["tenants"]["globex"]["allowed_cost_classes"] = ["C"]
    write(tmp_path, content)
    tenancy = world.tenancy()
    tenancy.guard.prove()
    # A grant for internal callers changes nothing for a tenant.
    narrow = Grant(allowed_cost_classes=frozenset("A"))
    mcp = agent(world, tenancy, Policy(default=narrow, local=narrow))
    exact = {
        "dataset": "events",
        "metrics": ["active_users"],
        "exactness": "exact",
        "time": WEEK,
        "dry_run": dry_run,
    }

    def main(name: str) -> list[str]:
        return [
            item.sql
            for item in world.own[name].queries
            if item.sql.startswith("SELECT") and "DISTINCTCOUNT(" in item.sql
        ]

    signed_in(tenant_token("4242"))
    refused = await answer_of(mcp, "query_metrics", exact)
    [reason] = refused["reasons"]
    assert reason["code"] == "COST_CLASS_NOT_ALLOWED"
    assert "This caller may run A, B here." in reason["message"]
    assert not main("acme")
    # The feedback has no SQL, table or cost estimate.
    assert set(refused.get("cost", {})) <= {"queries", "time_ms", "answer_query_sent"}
    assert "sql" not in refused.get("provenance", {})
    assert "SELECT" not in json.dumps(refused)
    signed_in(tenant_token("5151"))
    approved = await answer_of(mcp, "query_metrics", exact)
    assert approved["status"] == "complete" or approved.get("planned")
    assert bool(main("globex")) is not dry_run


@pytest.mark.parametrize("classes", [None, [], ["D"], "A", [["A"]]])
def test_tenant_cost_classes_that_cant_be_kept_stop_the_server(
    tmp_path: Any, classes: Any
) -> None:
    content = config()
    content["tenants"]["acme"]["allowed_cost_classes"] = classes
    world = World(tmp_path)
    write(tmp_path, content)
    with pytest.raises(TenantError, match="allowed_cost_classes"):
        world.tenancy()


# The audit admission.


def audit_lines(log: Any) -> list[str]:
    return list(
        dict.fromkeys(
            record.getMessage()
            for record in log.records
            if record.getMessage().startswith("agent_audit ")
        )
    )


@pytest.mark.asyncio
async def test_a_full_audit_refuses_every_call_with_retry_later(
    tmp_path: Any, signed_in: Any, audit_log: Any
) -> None:
    world = World(tmp_path)
    tenancy = world.tenancy()
    tenancy.guard.prove()
    profile = profile_of(world, tenancy, slots=1)
    mcp = serve_profile(profile)
    sent = len(tenancy.client("acme").broker.sent)
    assert profile.audit_slots is not None
    with profile.audit_slots.admitted():
        # A tenant, a denied tool, and an internal caller all wait for room.
        for token, tool, arguments in (
            (tenant_token("4242"), "query_metrics", COUNT),
            (tenant_token("4242"), "read_query", {"query": "SELECT 1 FROM events"}),
            (static_token("pinot:semantic"), "whoami", {}),
        ):
            signed_in(token)
            result = await call(mcp, tool, arguments)
            assert result.is_error and "RETRY_LATER" in str(result.content)
    assert len(tenancy.client("acme").broker.sent) == sent
    assert not audit_lines(audit_log)
    assert "agent_audit_full slots=1" in audit_log.text
    # Once the record of the other call is written, there is room again.
    signed_in(tenant_token("4242"))
    assert (await answer_of(mcp, "query_metrics", COUNT))["status"] == "complete"


@pytest.mark.asyncio
async def test_a_slot_comes_back_after_a_failed_call_or_log(
    tmp_path: Any, signed_in: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = World(tmp_path)
    tenancy = world.tenancy()
    tenancy.guard.prove()
    profile = profile_of(world, tenancy, slots=1)
    mcp = serve_profile(profile)
    signed_in(tenant_token("4242"))

    def broken(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("boom")

    monkeypatch.setattr(profile, "ask", broken)
    for _ in range(2):
        result = await call(mcp, "describe_dataset", {"dataset": "events"})
        assert result.is_error and "RETRY_LATER" not in str(result.content)
    monkeypatch.undo()
    signed_in(tenant_token("4242"))
    real = agent_profile.audit

    def failing(*args: Any, **kwargs: Any) -> None:
        raise OSError("the log is gone")

    monkeypatch.setattr(agent_profile, "audit", failing)
    # A failing log fails the request itself, but it still gives the slot back.
    for _ in range(2):
        with pytest.raises(Exception) as failed:
            await call(mcp, "whoami")
        assert "RETRY_LATER" not in str(failed.value)
    monkeypatch.setattr(agent_profile, "audit", real)
    assert (await answer_of(mcp, "whoami", {}))["status"] == "complete"


@pytest.mark.asyncio
async def test_without_tenants_there_is_no_admission(tmp_path: Any) -> None:
    world = World(tmp_path)
    profile = AgentProfile(world.service, world.internal, Policy(), allow_local=True)
    assert profile.audit_slots is None


# Tenant tokens beyond the provider's signature check.


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "token",
    [
        tenant_token("4242", exp=int(time.time()) - 1),
        tenant_token("4242", exp=...),
        tenant_token("4242", exp="soon"),
        tenant_token("4242", sub=...),
        tenant_token("4242", sub=..., iss=...),
        tenant_token("4242", sub=""),
        tenant_token("4242", nbf=int(time.time()) + 600),
    ],
)
async def test_a_tenant_token_needs_issuer_subject_and_expiry(
    tmp_path: Any, signed_in: Any, token: AccessToken
) -> None:
    world = World(tmp_path)
    tenancy = world.tenancy()
    tenancy.guard.prove()
    mcp = agent(world, tenancy, Policy(default=Grant(None, sql=True)))
    signed_in(token)
    # Nobody: not the tenant, and not internal either.
    assert await tools_of(mcp) == set()
    assert (await call(mcp, "whoami")).is_error


def test_an_expiry_from_the_provider_counts(tmp_path: Any) -> None:
    world = World(tmp_path)
    profile = profile_of(world, world.tenancy())
    token = tenant_token("4242", exp=...)
    assert profile.caller(token) is None
    token.expires_at = int(time.time()) + 60
    found = profile.caller(token)
    assert found is not None and found.tenant == "acme"


# The configuration.


def write(tmp_path: Any, content: Any) -> str:
    path = tmp_path / "tenants.json"
    path.write_text(json.dumps(content), encoding="utf-8")
    return str(path)


def _with(change: Any) -> dict[str, Any]:
    content = config()
    change(content)
    return content


@pytest.mark.parametrize(
    ("content", "says"),
    [
        (config(format="v0"), "format"),
        (config(broker={}), "min_version"),
        (config(proof={"canaries": ["acme"]}), "two different tenants"),
        (config(proof={"canaries": ["acme", "acme"]}), "two different tenants"),
        (config(audit={"key_env": "SHORT", "key_id": "k"}), "32 bytes"),
        (config(datasets={"draft": {"column": "a", "type": "LONG"}}), "no approved"),
        (
            _with(lambda c: c["datasets"]["events"].update(type="LONG[]")),
            "Lists aren't keys",
        ),
        (
            _with(lambda c: c["tenants"]["acme"].update(value=5151)),
            "same value",
        ),
        (
            _with(
                lambda c: c["tenants"]["acme"].update(credential={"token": "secret"})
            ),
            "don't write a secret",
        ),
        (
            _with(lambda c: c["tenants"]["acme"].update(datasets=["sales"])),
            "isn't tenant-bound",
        ),
        (
            _with(lambda c: c["bindings"][0].update(issuer="https://evil.example")),
            "verifies no tokens",
        ),
        (
            _with(lambda c: c["bindings"][0].update(claim="sub")),
            "not one about the token",
        ),
        (
            _with(lambda c: c["bindings"].append(dict(c["bindings"][0]))),
            "same key",
        ),
        (
            _with(
                lambda c: c["bindings"].append(
                    {
                        "issuer": "https://second.example",
                        "subject": "x",
                        "tenant": "acme",
                    }
                )
            ),
            "two issuers",
        ),
        (config(tenants={}), "two canary tenants"),
    ],
)
def test_a_configuration_that_cant_be_kept_stops_the_server(
    tmp_path: Any, content: Any, says: str
) -> None:
    world = World(tmp_path)
    models = {name: e.model for name, e in world.service.entries.items()}
    with pytest.raises(TenantError, match=says):
        load_tenancy(
            write(tmp_path, content),
            models,
            {ISSUER, "https://second.example"},
            world.internal,
            connect=world.connect,
            versions=lambda: world.versions,
            environ={"AUDIT_KEY": KEY, "SHORT": "x"},
        )


def test_a_model_that_lists_tenant_values_cant_be_tenant_bound(tmp_path: Any) -> None:
    world = World(tmp_path)
    listed = events_model()
    listed["dimensions"].append(
        {"id": "account", "column": "account_id", "values": [4242, 5151]}
    )
    service = serve(world.internal, listed)
    models = {name: e.model for name, e in service.entries.items()}
    with pytest.raises(TenantError, match="every tenant would see"):
        load_tenancy(
            str(world.path),
            models,
            {ISSUER},
            world.internal,
            connect=world.connect,
            versions=lambda: world.versions,
            environ={"AUDIT_KEY": KEY},
        )


def pinot_client(token: str | None = "Bearer server") -> PinotClient:  # noqa: S107
    return PinotClient(
        PinotConfig(
            "http://controller:9000",
            "broker",
            8099,
            "http",
            None,
            None,
            token,
            "",
            False,
        )
    )


@pytest.mark.parametrize(
    ("environ", "says"),
    [
        (
            {"PINOT_TENANT_ACME": "Bearer a", "PINOT_TENANT_GLOBEX": "Bearer b"},
            "no credential",
        ),
        (
            {
                "PINOT_TENANT_ACME": "Bearer a",
                "PINOT_TENANT_GLOBEX": "Bearer a",
                "PINOT_TENANT_INITECH": "Bearer c",
            },
            "same as that of tenant acme",
        ),
        (
            {
                "PINOT_TENANT_ACME": "Bearer server",
                "PINOT_TENANT_GLOBEX": "Bearer b",
                "PINOT_TENANT_INITECH": "Bearer c",
            },
            "same as that of the server",
        ),
    ],
)
def test_each_tenant_needs_its_own_credential(
    tmp_path: Any, environ: dict, says: str
) -> None:
    world = World(tmp_path)
    models = {name: e.model for name, e in world.service.entries.items()}
    with pytest.raises(TenantError, match=says):
        load_tenancy(
            str(world.path),
            models,
            {ISSUER},
            pinot_client(),
            environ={"AUDIT_KEY": KEY, **environ},
        )


def test_tenant_clients_have_least_privilege(tmp_path: Any) -> None:
    world = World(tmp_path)
    models = {name: e.model for name, e in world.service.entries.items()}
    environ = {
        "AUDIT_KEY": KEY,
        "PINOT_TENANT_ACME": "Bearer a",
        "PINOT_TENANT_GLOBEX": "Bearer b",
        "PINOT_TENANT_INITECH": "Bearer c",
    }
    tenancy = load_tenancy(
        str(world.path), models, {ISSUER}, pinot_client(), environ=environ
    )
    broker = tenancy.client("acme").broker
    assert isinstance(broker, PinotClient)
    assert broker.broker_parameters == {"tenant_id": "4242"}
    assert broker.config.token == "Bearer a"
    assert broker.config.controller_token is None
    assert broker.config.included_tables == ["events"]
    assert broker._create_auth_headers()["Authorization"] == "Bearer a"


# How the server starts.


def test_tenant_mode_needs_oauth_over_http(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = World(tmp_path)
    monkeypatch.setattr(server.server_config, "transport", "stdio")
    with pytest.raises(SystemExit, match="needs HTTP with AUTH_PROVIDER=oauth"):
        server._load_tenancy(str(world.path), world.service, ISSUER)
    monkeypatch.setattr(server.server_config, "transport", "http")
    monkeypatch.setattr(server.server_config, "auth_provider", "static")
    with pytest.raises(SystemExit, match="needs HTTP with AUTH_PROVIDER=oauth"):
        server._load_tenancy(str(world.path), world.service, None)


def test_startup_requires_fresh_inventory_before_attempting_broker_queries(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    world = World(tmp_path)
    settings = config()
    settings["broker"]["version_file"] = str(tmp_path / "missing.json")
    world.path.write_text(json.dumps(settings), encoding="utf-8")
    monkeypatch.setattr(server.server_config, "transport", "http")
    monkeypatch.setattr(server.server_config, "auth_provider", "oauth")
    monkeypatch.setattr(server, "pinot_client", pinot_client())
    monkeypatch.setenv("AUDIT_KEY", KEY)
    for name in VALUES:
        monkeypatch.setenv(f"PINOT_TENANT_{name.upper()}", f"Bearer {name}")
    tenancy = server._load_tenancy(str(world.path), world.service, ISSUER)
    try:
        assert tenancy.guard.state == "failed"
        assert not tenancy.guard.serving("acme")
        assert "FileNotFoundError" in tenancy.guard.report.failures[0]
    finally:
        tenancy.guard.stop()


def test_tenants_need_the_agent_profile() -> None:
    with pytest.raises(SystemExit, match="needs --agent-profile"):
        server.main(["--agent-tenants", "tenants.json"])


# What the record says was asked.


@pytest.mark.asyncio
async def test_the_tenant_audit_keys_every_principal_and_says_what_was_asked(
    tmp_path: Any, signed_in: Any, audit_log: Any
) -> None:
    world = World(tmp_path)
    tenancy = world.tenancy()
    tenancy.guard.prove()
    mcp = agent(world, tenancy)
    signed_in(tenant_token("4242"))
    await answer_of(mcp, "query_metrics", COUNT)
    signed_in(static_token("pinot:semantic"))
    await answer_of(mcp, "query_metrics", COUNT)
    tenant, internal = audit_lines(audit_log)
    for line in (tenant, internal):
        assert " model=events@1.0.0 metrics=event_count " in line
        assert re.search(r" cost_class=[ABC] as_of=\d{4}-", line)
    assert "audience=tenant" in tenant and "audience=tenant" not in internal
    # An internal name is as protected as a tenant's, under the same key.
    keyed = tenancy.pseudonym("principal:client:mcp-static-client")
    assert f"principal_id={keyed} " in internal
    assert "hmac_key_id=psm-audit-k1" in internal
    assert "mcp-static-client" not in internal
