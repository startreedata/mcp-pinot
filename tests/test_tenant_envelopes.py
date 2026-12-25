"""Adding another tenant's rows cannot change any of the six tenant responses."""

from pathlib import Path

from mcp import MCPError
import pytest
from semantic_pinot import FakePinot, events_model, serve
import test_agent_tenants as tenants
from test_semantic_verified import counting

from mcp_pinot import agent_profile, server


@pytest.mark.asyncio
async def test_all_tenant_envelopes_are_stable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    world = tenants.World(tmp_path)
    world.service = serve(world.internal, events_model(verified_queries=[counting()]))
    tenancy = world.tenancy()
    assert tenancy.guard.prove().state == "passed"
    mcp = tenants.agent(world, tenancy)
    monkeypatch.setattr(agent_profile, "get_access_token", tenants.tenant_token)
    first = await tenants.answer_of(mcp, "query_metrics", tenants.COUNT)
    pinned = {"dataset": "events", "time": tenants.WEEK, "as_of": first["as_of"]}
    calls = {
        "whoami": {},
        "find_metrics": {"query": "events"},
        "describe_dataset": {"dataset": "events"},
        "lookup_values": {
            "dataset": "events",
            "dimension": "country",
            "time": tenants.WEEK,
        },
        "query_metrics": tenants.BY_PLATFORM | pinned,
        "run_verified_query": {"id": "asked", **pinned},
    }
    assert set(calls) == await tenants.tools_of(mcp)

    async def snapshot(shared):
        # The physical scan grows with the shared table while A's results stay fixed.
        pinot = FakePinot()
        pinot.add(tenants.definition(), shared)
        pinot.tamper = lambda sql, payload: payload.update(
            numDocsScanned=len(shared), totalDocs=len(shared)
        )
        tenancy.client("acme").broker = tenants.Broker(pinot, {"tenant_id": "4242"})
        answers = {}
        for tool, arguments in calls.items():
            result = await tenants.call(mcp, tool, arguments)
            assert not result.is_error, result
            answer = result.structured_content
            assert answer["status"] == "complete", (tool, answer)
            answer.get("cost", {}).pop("time_ms", None)
            answer.get("provenance", {}).pop("request_id", None)
            answers[tool] = (answer, result.content)
        assert answers["run_verified_query"][0]["rows"] == first["rows"]
        return answers

    original = tenants.rows()
    added = [dict(row, country="ZZ", is_bot=False) for row in tenants.rows("globex")]
    before = await snapshot(original)
    after = await snapshot(original + added)
    assert after == before


@pytest.mark.asyncio
async def test_tenant_rate_buckets_follow_verified_bindings(tmp_path, monkeypatch):
    world = tenants.World(tmp_path)
    profile = agent_profile.AgentProfile(
        world.service,
        world.internal,
        agent_profile.Policy(),
        allow_local=False,
        issuer=tenants.ISSUER,
        tenancy=world.tenancy(),
    )
    monkeypatch.setattr(server, "_RATE_LIMIT_BURST", 1)
    monkeypatch.setattr(server, "_RATE_LIMIT_RPS", 0.001)
    mcp = agent_profile.build_agent_server(
        profile, middleware=server._agent_middleware(profile)
    )
    for value, limited in [("4242", False), ("5151", False), ("4242", True)]:
        token = tenants.tenant_token(value)
        monkeypatch.setattr(
            agent_profile, "get_access_token", lambda token=token: token
        )
        if limited:
            with pytest.raises(MCPError, match="rate limit exceeded"):
                await tenants.call(mcp, "whoami")
        else:
            assert not (await tenants.call(mcp, "whoami")).is_error
