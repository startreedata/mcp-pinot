"""The staging check of scripts/semantic_tenant_check.py, against stand-ins."""

import importlib.util
import json
import logging
from pathlib import Path
import re

from fastmcp import Client
import pytest
from semantic_pinot import END, FakePinot, events_model, serve
import test_agent_tenants as tenants
from test_semantic_verified import counting

from mcp_pinot import agent_profile

SCRIPT = Path(__file__).parents[1] / "scripts" / "semantic_tenant_check.py"
spec = importlib.util.spec_from_file_location("semantic_tenant_check", SCRIPT)
assert spec and spec.loader
check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check)

CASE = {
    "find_metrics": {"query": "events"},
    "describe_dataset": {"dataset": "events"},
    "lookup_values": {
        "dataset": "events",
        "dimension": "country",
        "time": tenants.WEEK,
    },
    "query_metrics": tenants.BY_PLATFORM,
    "run_verified_query": {"id": "asked", "dataset": "events", "time": tenants.WEEK},
}


class Canary(Client):
    """An in-process client that signs in as one canary while it is used."""

    def __init__(self, mcp, value, monkeypatch):
        super().__init__(mcp)
        self.value, self.monkeypatch = value, monkeypatch

    async def __aenter__(self):
        token = tenants.tenant_token(self.value)
        self.monkeypatch.setattr(agent_profile, "get_access_token", lambda: token)
        return await super().__aenter__()


async def staged(tmp_path, monkeypatch, rows, *, now):
    """One capture from a newly started server on a table with these rows."""
    world = tenants.World(tmp_path)
    for name in tenants.VALUES:
        own = [r for r in rows if r["account_id"] == tenants.VALUES[name]]
        world.own[name] = FakePinot()
        world.own[name].add(tenants.definition(), own)
    world.internal = FakePinot()
    world.internal.add(tenants.definition(), rows)
    world.service = serve(
        world.internal, events_model(verified_queries=[counting()]), now=now
    )
    tenancy = world.tenancy()
    assert tenancy.guard.prove().state == "passed"
    mcp = tenants.agent(world, tenancy)
    a = Canary(mcp, "4242", monkeypatch)
    b = Canary(mcp, "5151", monkeypatch)
    return await check.capture(a, b, {"whoami": {}, **CASE})


@pytest.fixture
def server_log(caplog):
    logger = logging.getLogger("mcp-pinot")
    logger.addHandler(caplog.handler)
    caplog.set_level(logging.INFO, logger="mcp-pinot")
    yield caplog
    logger.removeHandler(caplog.handler)


@pytest.mark.asyncio
async def test_new_rows_of_b_leave_a_unchanged(tmp_path, monkeypatch, server_log):
    original = tenants.rows()
    added = [dict(row) for row in tenants.rows("globex")]
    before = await staged(tmp_path, monkeypatch, original, now=END)
    after = await staged(tmp_path, monkeypatch, original + added, now=END + 60_000)
    log = server_log.text
    assert check.compare(before, after, log) == []

    # Every way of showing nothing, or too little, fails.
    assert any("B's rows" in item for item in check.compare(before, before, log))
    leaked = json.loads(json.dumps(after))
    leaked["a"]["query_metrics"]["answer"]["rows"][0][-1] += 1
    assert any("A's answer.rows" in item for item in check.compare(before, leaked, log))
    silent = check.compare(before, after, "")
    assert any("0 audit lines" in item for item in silent)
    unfiltered = log.replace("rls_missing=0", "rls_missing=1")
    assert any(
        "rls_missing" in item for item in check.compare(before, after, unfiltered)
    )
    broker = check.compare(before, after, log, broker_log="nothing")
    assert any("broker log lacks" in item for item in broker)
    ids = [
        item
        for line in log.splitlines()
        if "client_query_ids=" in line
        for item in line.split("client_query_ids=")[1].split()[0].split(",")
    ]
    broker_log = "\n".join(f"clientRequestId={item}" for item in ids)
    assert check.compare(before, after, log, broker_log=broker_log) == []

    def failed(said: str, later: dict = after, lines: str = log) -> bool:
        return any(said in item for item in check.compare(before, later, lines))

    # A key that is missing isn't the same as one that says nothing.
    shorter = json.loads(json.dumps(after))
    shorter["a"]["query_metrics"]["answer"]["extra"] = None
    assert failed("A's answer.extra", shorter)
    untimed = json.loads(json.dumps(after))
    del untimed["a"]["query_metrics"]["answer"]["cost"]["time_ms"]
    assert failed("A's answer.cost.time_ms", untimed)
    del untimed["a"]["describe_dataset"]["answer"]["dataset"]["time"]["now"]
    assert failed("A's answer.dataset.time.now", untimed)
    changed = json.loads(json.dumps(after))
    changed["a"]["query_metrics"]["answer"]["time"]["data_through"] = "later"
    assert failed("A's answer.time.data_through", changed)
    nameless = re.sub(r"tenant_id=\S+", "tenant_id=unbound", log)
    assert failed("tenant_id", lines=nameless)
    unnamed = re.sub(r"client_query_ids=\S+", "client_query_ids=-", log)
    assert failed("name every statement", lines=unnamed)
    repeated = re.sub(r"client_query_ids=[^\s,]+", "client_query_ids=same", log)
    assert failed("client query id same is used more than once", lines=repeated)
    reused = json.loads(json.dumps(after))
    reused["a"]["whoami"] = before["a"]["whoami"]
    assert failed("request id", reused)


@pytest.mark.parametrize("answer", [{"time": None}, {"dataset": {"time": None}}])
def test_a_null_time_is_preserved_for_comparison(answer):
    assert check._stable(answer, "No time") == (answer, "No time")


def test_the_clock_can_also_be_a_value_in_the_answer():
    instant = "2026-11-07T19:00:00-05:00"
    answer = {"time": {"now": instant, "end": instant}, "rows": [[instant]]}
    text = f"Time: end {instant}; now {instant}\n| {instant} |"
    stable, shown = check._stable(answer, text)
    assert stable["time"]["end"] == instant and stable["rows"] == [[instant]]
    assert shown == f"Time: end {instant}; now <variable>\n| {instant} |"


@pytest.mark.parametrize(
    "change",
    [
        {"query_metrics": {**tenants.BY_PLATFORM, "as_of": "x"}},
        {"query_metrics": {**tenants.BY_PLATFORM, "time": {"last": 7}}},
        {"whoami": {}},
    ],
)
def test_a_case_must_pin_its_time(tmp_path, change):
    path = tmp_path / "case.json"
    path.write_text(json.dumps(CASE | change))
    with pytest.raises(check.CheckError):
        check.read_case(path)


def test_a_token_is_not_sent_in_the_clear(tmp_path, monkeypatch, capsys):
    path = tmp_path / "case.json"
    path.write_text(json.dumps(CASE))
    monkeypatch.setenv("TENANT_A_TOKEN", "secret-token")
    out = tmp_path / "out.json"
    arguments = ["capture", "--url", "http://staging.example/mcp"]
    assert check.main([*arguments, "--case", str(path), "--out", str(out)]) == 2
    assert "secret-token" not in capsys.readouterr().err and not out.exists()
