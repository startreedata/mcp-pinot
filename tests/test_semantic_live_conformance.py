"""Canaries for Pinot behavior that a single server or a small table can't show.

The data is synthetic and kept apart from the frozen benchmark corpus. The offline
tests check the trap itself and what a host is told. The live tests run only against a
disposable cluster with two servers, and are told which version it has:

    MCP_PINOT_CONFORMANCE=1.6.1 pytest tests/test_semantic_live_conformance.py

See docs/semantic-conformance.md.
"""

from collections import Counter
import json
import os
import time

from fastmcp import Client
import pytest
import requests
from semantic_pinot import END, FakePinot, serve, table

from mcp_pinot import server
from mcp_pinot.config import PinotConfig
from mcp_pinot.pinot_client import PinotClient
from mcp_pinot.semantic import engine
from mcp_pinot.semantic.request import QueryRequest

VERSION = os.environ.get("MCP_PINOT_CONFORMANCE", "")
CONTROLLER = os.environ.get("PINOT_CONTROLLER_URL", "http://localhost:9000")
BROKER = os.environ.get("PINOT_BROKER_URL", "http://localhost:8099")
live = pytest.mark.skipif(not VERSION, reason="needs a two-server Pinot cluster")

# Change the suffix with the rows: a table that is there is never loaded again.
TABLE = "psm_conformance_trim_v1"
# A server sends the broker its first 5,000 groups of an ordered GROUP BY by default.
DECOYS, DECOY_VALUE, TARGET_VALUE = 6000, 10, 6
# One segment for each server. The target is last on both, and first in the sum.
SEGMENTS = [
    [{"key": f"s{part}_{index:05d}", "v": DECOY_VALUE} for index in range(DECOYS)]
    + [{"key": "target", "v": TARGET_VALUE}]
    for part in range(2)
]
ROWS = [row for segment in SEGMENTS for row in segment]
GROUPS = 2 * DECOYS + 1
TOP = ["target", 2 * TARGET_VALUE]


def definition() -> dict:
    return table(TABLE, {"key": "STRING"}, {"v": "LONG"})


def model() -> dict:
    return {
        "format": "pinot.semantic/v0",
        "id": "trim",
        "version": "1.0.0",
        "status": "approved",
        "owner": "conformance",
        "description": "Synthetic keys and values.",
        "dataset": {"table": TABLE},
        "dimensions": [{"id": "key", "column": "key"}],
        "measures": [{"id": "total", "aggregation": "sum", "column": "v"}],
        "metrics": [{"id": "total", "measure": "total", "description": "Sum of v."}],
        "policy": {"max_groups": 20_000},
    }


ASK = {
    "dataset": "trim",
    "metrics": ["total"],
    "dimensions": ["key"],
    "order_by": [{"metric": "total"}],
    "limit": 1,
}


@pytest.fixture(scope="module")
def stand_in() -> FakePinot:
    pinot = FakePinot()
    pinot.add(definition(), ROWS)
    return pinot


def test_the_trap_drops_the_winner_if_each_server_trims():
    sent = Counter()
    for segment in SEGMENTS:
        first = sorted(segment, key=lambda row: -row["v"])[:5000]
        sent.update({row["key"]: row["v"] for row in first})
    assert "target" not in sent
    totals = Counter()
    for row in ROWS:
        totals[row["key"]] += row["v"]
    assert totals.most_common(1) == [tuple(TOP)]
    assert len(totals) == GROUPS


def test_the_layer_keeps_every_group_of_a_top_one(stand_in):
    service = serve(stand_in, model(), now=END)
    answer = service.query_metrics(QueryRequest.model_validate(ASK)).content
    assert answer["rows"] == [TOP]
    # It asks for all groups by key and sorts them itself, so no sum is trimmed away.
    assert stand_in.queries[-1].sql.endswith('ORDER BY "key"\nLIMIT 20001')


@pytest.mark.asyncio
async def test_a_host_gets_no_rows_after_the_group_limit(stand_in, monkeypatch):
    """A host reads the text or the structured content, and may never see the other."""

    def hit_the_limit(sql: str, payload: dict) -> None:
        if "GROUP BY" in sql:
            payload["numGroupsLimitReached"] = True

    monkeypatch.setattr(stand_in, "tamper", hit_the_limit)
    server._serve_semantic_models(serve(stand_in, model(), now=END))
    try:
        async with Client(server.mcp) as client:
            result = await client.call_tool("query_metrics", ASK)
    finally:
        server._serve_semantic_models(None)
    content, text = result.structured_content, result.content[0].text
    assert content["status"] == "incomplete"
    assert not content.get("rows")
    assert text.startswith(content["verdict"])
    assert content["incomplete"]["code"] == "NUM_GROUPS_LIMIT_REACHED"
    assert "NUM_GROUPS_LIMIT_REACHED" in text


def post(path: str, **request) -> None:
    answer = requests.post(f"{CONTROLLER}/{path}", timeout=120, **request)
    assert answer.ok, answer.text


def ask_broker(sql: str) -> dict:
    answer = requests.post(
        f"{BROKER}/query/sql",
        json={"sql": sql, "queryOptions": "useMultistageEngine=false"},
        timeout=60,
    )
    answer.raise_for_status()
    return answer.json()


@pytest.fixture(scope="module")
def cluster() -> PinotClient:
    """Check the version, and load the canary table once."""
    versions = requests.get(f"{CONTROLLER}/version", timeout=60).json()
    assert {found.split("-")[0] for found in versions.values()} == {VERSION}, versions
    tables = requests.get(f"{CONTROLLER}/tables", timeout=60).json()["tables"]
    if TABLE not in tables:
        described = definition()
        config = {"tableType": "OFFLINE", "tenants": {}, "metadata": {}}
        config |= described["offline"]
        config["segmentsConfig"]["replication"] = "1"
        post("schemas", json=described["schema"])
        post("tables", json=config)
        for part, segment in enumerate(SEGMENTS):
            lines = "\n".join(map(json.dumps, segment)).encode()
            post(
                "ingestFromFile",
                params={
                    "tableNameWithType": f"{TABLE}_OFFLINE",
                    "batchConfigMapStr": '{"inputFormat": "json"}',
                },
                files={"file": (f"{TABLE}_{part}.json", lines)},
            )
    deadline = time.monotonic() + 90
    while True:
        content = ask_broker(f'SELECT COUNT(*) FROM "{TABLE}"')  # noqa: S608
        rows = content.get("resultTable", {}).get("rows")
        if not content["exceptions"] and rows == [[len(ROWS)]]:
            break
        assert time.monotonic() < deadline, content
        time.sleep(1)
    # With both segments on one server, nothing below would be tested.
    assert content["numServersQueried"] == content["numServersResponded"] == 2, content
    scheme, address = BROKER.split("://")
    host, port = address.split(":")
    return PinotClient(
        PinotConfig(
            controller_url=CONTROLLER,
            broker_host=host,
            broker_port=int(port),
            broker_scheme=scheme,
            username=None,
            password=None,
            token=None,
            database="",
            use_msqe=False,
        )
    )


@live
def test_live_default_trimming_still_loses_the_winner(cluster):
    """If this fails, the canary no longer tests what the next one relies on."""
    content = ask_broker(
        f'SELECT "key", SUM("v") FROM "{TABLE}" '  # noqa: S608
        'GROUP BY "key" ORDER BY SUM("v") DESC LIMIT 1'
    )
    assert not content["exceptions"], content
    [[key, _]] = content["resultTable"]["rows"]
    assert key != "target"


@live
def test_live_top_one_over_two_servers_is_exact(cluster):
    service = serve(cluster, model(), now=int(time.time() * 1000))
    answer = service.query_metrics(QueryRequest.model_validate(ASK)).content
    assert answer["status"] in {"complete", "truncated"}, answer
    assert answer["rows"] == [TOP]


@live
def test_live_every_group_options_keep_the_winner_in_pinot_order(cluster):
    """Verified queries leave the order to Pinot, and depend on these options."""
    answer = engine.run(
        cluster,
        f'SELECT "key", SUM("v") FROM "{TABLE}" '  # noqa: S608
        'GROUP BY "key" ORDER BY SUM("v") DESC LIMIT 1',
        table=TABLE,
        options=[*engine.EVERY_GROUP, "numGroupsLimit=40001"],
        timeout_ms=30_000,
        request_id="psm.conformance.every-group",
    )
    assert answer.reason is None, answer.reason
    assert answer.rows == [TOP]


@pytest.mark.skipif(
    VERSION not in {"1.6.0", "1.6.1"}, reason="needs Pinot 1.6.0 or 1.6.1"
)
@pytest.mark.parametrize(
    "cap", ["maxServerResponseSizeBytes", "maxQueryResponseSizeBytes"]
)
def test_live_response_cap_is_a_resource_limit(cluster, cap):
    answer = engine.run(
        cluster,
        f'SELECT "key", "v" FROM "{TABLE}" LIMIT 20000',  # noqa: S608
        table=TABLE,
        options=[f"{cap}=10000"],
        timeout_ms=30_000,
        request_id="psm.conformance.response-cap",
    )
    assert answer.reason is not None
    assert answer.reason.code == "RESOURCE_LIMIT_REACHED", answer.reason
    assert not answer.rows


@live
def test_live_group_limit_keeps_no_rows(cluster):
    answer = engine.run(
        cluster,
        f'SELECT "key", COUNT(*) FROM "{TABLE}" GROUP BY "key" LIMIT 10',  # noqa: S608
        table=TABLE,
        options=["numGroupsLimit=1"],
        timeout_ms=10_000,
        request_id="psm.conformance.group-limit",
    )
    assert answer.reason is not None
    assert answer.reason.code == "NUM_GROUPS_LIMIT_REACHED", answer.reason
    assert not answer.rows
