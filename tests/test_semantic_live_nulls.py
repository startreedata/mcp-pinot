"""Null vectors with enableNullHandling=false, which every semantic query sends.

The compiled SQL has to leave out the rows that a null vector marks, and keep the real
values that equal the stored default. The expected numbers come from the source rows.
The offline tests run on the SQLite stand-in, so they only check the compiler. The live
tests check that Pinot reads null vectors the same way, on a disposable cluster:

    MCP_PINOT_CONFORMANCE=1.6.1 pytest tests/test_semantic_live_nulls.py

See docs/semantic-conformance.md.
"""

import json
import time

import pytest
import requests
from semantic_pinot import END, FakePinot, serve, table
from test_semantic_live_conformance import (
    BROKER,
    CONTROLLER,
    VERSION,
    ask_broker,
    live,
    post,
)

from mcp_pinot.config import PinotConfig
from mcp_pinot.pinot_client import PinotClient
from mcp_pinot.semantic.request import QueryRequest, VerifiedRequest

# Change the suffix with the rows: a table that is there is never loaded again.
TABLE = "psm_conformance_nulls_v1"
# 0 and false are the stored defaults, and real values too. Group b has no x at all.
ROWS = [
    {"grp": grp, "x": x, "flag": flag}
    for grp, x, flag in [
        ("a", 0, False),
        ("a", 10, True),
        ("a", None, None),
        ("a", 20, False),
        ("b", None, True),
        ("b", None, None),
        ("c", 0, None),
        ("c", None, False),
    ]
]
METRICS = ["rows_", "total", "mean", "low", "different"]


def definition(*, nulls: bool = True) -> dict:
    flag = {"dataType": "BOOLEAN"}
    return table(TABLE, {"grp": "STRING", "flag": flag}, {"x": "LONG"}, nulls=nulls)


def model() -> dict:
    measures = [
        {"id": "rows_", "aggregation": "count"},
        {"id": "total", "aggregation": "sum", "column": "x"},
        {"id": "mean", "aggregation": "avg", "column": "x"},
        {"id": "low", "aggregation": "min", "column": "x"},
        {"id": "different", "aggregation": "distinct_count", "column": "x"},
    ]
    return {
        "format": "pinot.semantic/v0",
        "id": "nulls",
        "version": "1.0.0",
        "status": "approved",
        "owner": "conformance",
        "description": "Synthetic rows with and without values.",
        "dataset": {"table": TABLE},
        "dimensions": [
            {"id": "grp", "column": "grp"},
            {"id": "flag", "column": "flag"},
        ],
        "measures": measures,
        "metrics": [
            {"id": item["id"], "measure": item["id"], "description": item["id"]}
            for item in measures
        ],
        "policy": {"max_groups": 100},
    }


def numbers(rows: list[dict]) -> list:
    """Compute the metrics as SQL does with null handling, from the source rows."""
    known = [row["x"] for row in rows if row["x"] is not None]
    return [
        len(rows),
        sum(known) if known else None,
        sum(known) / len(known) if known else None,
        min(known) if known else None,
        len(set(known)),
    ]


# A filter on flag, and the rows that it keeps. ne keeps rows without a value.
FILTERS = [
    ("in", ["false"], lambda flag: flag is False),
    ("ne", "true", lambda flag: flag is not True),
    ("ne", "false", lambda flag: flag is not False),
    ("in", ["null"], lambda flag: flag is None),
    ("not_in", ["null"], lambda flag: flag is not None),
    ("in", ["false", "null"], lambda flag: flag is not True),
]


def check_groups(service) -> None:
    request = {"dataset": "nulls", "metrics": METRICS, "dimensions": ["grp"]}
    answer = service.query_metrics(QueryRequest.model_validate(request)).content
    assert answer["status"] == "complete", answer
    expected = {
        grp: numbers([row for row in ROWS if row["grp"] == grp]) for grp in "abc"
    }
    assert {row[0]: row[1:] for row in answer["rows"]} == {
        grp: pytest.approx(values) for grp, values in expected.items()
    }


def check_filter(service, op: str, value, keeps) -> None:
    given = {"values": value} if isinstance(value, list) else {"value": value}
    request = {
        "dataset": "nulls",
        "metrics": METRICS,
        "filters": [{"dimension": "flag", "op": op} | given],
    }
    answer = service.query_metrics(QueryRequest.model_validate(request)).content
    assert answer["status"] == "complete", answer
    [found] = answer["rows"]
    expected = numbers([row for row in ROWS if keeps(row["flag"])])
    # The layer divides for the mean, and rounds what it shows.
    assert found == pytest.approx(expected)


@pytest.fixture(scope="module")
def stand_in():
    pinot = FakePinot()
    pinot.add(definition(), ROWS)
    return serve(pinot, model(), now=END)


def test_compiled_groups_equal_null_aware_numbers(stand_in):
    check_groups(stand_in)


@pytest.mark.parametrize(("op", "value", "keeps"), FILTERS)
def test_compiled_filters_tell_false_from_missing(stand_in, op, value, keeps):
    check_filter(stand_in, op, value, keeps)


def check_default_group(service) -> None:
    # Pinot would group the three rows without a flag with the three false ones.
    request = {"dataset": "nulls", "metrics": ["rows_"], "dimensions": ["flag"]}
    answer = service.query_metrics(QueryRequest.model_validate(request)).content
    assert answer["status"] == "refused", answer
    request["filters"] = [{"dimension": "flag", "op": "ne", "value": "null"}]
    answer = service.query_metrics(QueryRequest.model_validate(request)).content
    assert sorted(answer["rows"]) == [[False, 3], [True, 2]]


def test_a_group_of_the_default_does_not_take_in_missing_rows(stand_in):
    check_default_group(stand_in)


def test_without_null_vectors_the_model_has_to_decide():
    pinot = FakePinot()
    pinot.add(definition(nulls=False), ROWS)
    request = {"dataset": "nulls", "metrics": ["mean"]}
    service = serve(pinot, model(), now=END)
    answer = service.query_metrics(QueryRequest.model_validate(request)).content
    assert answer["status"] != "complete"
    assert "missing: skip" in json.dumps(answer)


@pytest.mark.parametrize("nulls", [True, False])
def test_a_hidden_default_is_said_in_verified_sql(nulls):
    # The controller writes this default without its time zone.
    seen = {"dataType": "TIMESTAMP", "defaultNullValue": 86_400_000}
    described = table("t", {"seen": seen}, nulls=nulls)
    hidden = {
        **model(),
        "id": "hidden",
        "dataset": {"table": "t"},
        "dimensions": [{"id": "seen", "column": "seen"}],
        "measures": [{"id": "rows_", "aggregation": "count"}],
        "metrics": [{"id": "rows_", "measure": "rows_", "description": "Rows."}],
        "verified_queries": [
            {
                "id": "listed",
                "question": "When was it seen?",
                "sql": 'SELECT "seen", COUNT(*) AS "found" FROM "t" '
                'GROUP BY "seen" ORDER BY "seen" LIMIT {{limit}}',
                "verified": {"by": "conformance", "at": "2026-12-26"},
            }
        ],
    }
    pinot = FakePinot()
    pinot.add(described, [{"seen": 172_800_000}, {"seen": None}])
    service = serve(pinot, hidden, now=END)
    answer = service.run_verified_query(
        VerifiedRequest.model_validate({"dataset": "hidden", "id": "listed"})
    ).content
    assert answer["status"] == "complete", answer
    assert any("schema doesn't tell" in note for note in answer["notices"]), answer


@pytest.fixture(scope="module")
def cluster() -> PinotClient:
    """Check the version, and load the table once, in two segments."""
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
        for part in range(2):
            lines = "\n".join(map(json.dumps, ROWS[part::2])).encode()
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


@pytest.fixture(scope="module")
def native(cluster):
    return serve(cluster, model(), now=int(time.time() * 1000))


@live
def test_live_is_null_reads_null_vectors_without_the_option(cluster):
    """Everything below rests on this. COUNT(x) shows that the option is off."""
    answer = requests.post(
        f"{BROKER}/query/sql",
        json={
            "sql": "SELECT COUNT(x), COUNT(*) FILTER (WHERE x IS NULL), "  # noqa: S608
            "COUNT(*) FILTER (WHERE x IS NOT NULL), COUNT(*) FILTER (WHERE x = 0) "
            f'FROM "{TABLE}"',
            "queryOptions": "useMultistageEngine=false;enableNullHandling=false",
        },
        timeout=60,
    ).json()
    assert not answer["exceptions"], answer
    missing = sum(row["x"] is None for row in ROWS)
    zeros = sum(row["x"] in (0, None) for row in ROWS)
    assert answer["resultTable"]["rows"] == [
        [len(ROWS), missing, len(ROWS) - missing, zeros]
    ]


@live
def test_live_compiled_groups_equal_null_aware_numbers(native):
    check_groups(native)


@live
def test_live_a_group_of_the_default_does_not_take_in_missing_rows(native):
    check_default_group(native)


@live
@pytest.mark.parametrize(("op", "value", "keeps"), FILTERS)
def test_live_compiled_filters_tell_false_from_missing(native, op, value, keeps):
    check_filter(native, op, value, keeps)
