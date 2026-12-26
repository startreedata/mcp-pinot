"""Hold the compiler to rows that are counted independently of its SQL.

These cover replaced rows of upsert tables, missing values with null vectors, and
columns with several values per row.
"""

import pytest
from semantic_pinot import DAY, HOUR, FakePinot, ms, serve, table

from mcp_pinot.semantic.deadlines import agent_budget
from mcp_pinot.semantic.request import DescribeRequest, FindRequest, QueryRequest

NOW = ms("2026-06-10T12:00:00")
# One row is real and newest, and one is real and oldest.
LIVE = [ms("2026-05-20"), ms("2026-06-09")]


def model(dataset, dimensions, measures):
    """Write a model whose metrics have the ids of its measures."""
    return {
        "format": "pinot.semantic/v0",
        "id": "t",
        "version": "1.0.0",
        "status": "approved",
        "owner": "data",
        "description": "Some rows.",
        "dataset": {"table": "t", **dataset},
        "dimensions": dimensions,
        "measures": measures,
        "metrics": [
            {"id": item["id"], "measure": item["id"], "description": "A number."}
            for item in measures
        ],
    }


def ask(service, *metrics, **request):
    request = {"dataset": "t", "metrics": metrics or ["n"]} | request
    return service.query_metrics(QueryRequest.model_validate(request)).content


def upserted(replaced, live=LIVE):
    pinot = FakePinot(fresh=NOW)
    definition = table(
        "t",
        times={"ts": {"dataType": "LONG", "format": "1:MILLISECONDS:EPOCH"}},
        parts=("realtime",),
        upsertConfig={"mode": "FULL"},
    )
    rows = ([{"ts": at} for at in times] for times in ((), live, replaced))
    pinot.add(definition, *rows)
    counted = model(
        {"time": {"column": "ts"}}, [], [{"id": "n", "aggregation": "count"}]
    )
    return pinot, serve(pinot, counted, now=NOW)


@pytest.mark.parametrize("age", [HOUR, 3 * DAY, 90 * DAY])
def test_replaced_rows_do_not_start_the_data(age):
    _, service = upserted([LIVE[0] - age])
    seen = service.session("t").seen()
    assert (seen.earliest, seen.latest) == (LIVE[0], LIVE[-1])


@pytest.mark.parametrize(
    ("live", "replaced", "has_future"),
    [
        (LIVE, [NOW + DAY], False),
        ([*LIVE, NOW + DAY], [NOW + 2 * DAY], True),
    ],
)
def test_only_live_rows_are_from_the_future(live, replaced, has_future):
    _, service = upserted(replaced, live)
    assert service.session("t").seen().has_future == has_future


def test_an_unfinished_look_leaves_the_start_unknown_rather_than_replaced():
    pinot, service = upserted([LIVE[0] - DAY])

    def fail(sql, payload):
        if 'AS "first"' in sql and 'AS "last"' not in sql:
            payload["exceptions"] = [{"errorCode": 250, "message": "late"}]

    pinot.tamper = fail
    seen = service.session("t").seen()
    assert (seen.earliest, seen.latest) == (None, LIVE[-1])


# A real 0 is the default of this metric column, too. Only the null vector tells.
HELD = [0, 0, None, 4, None, 8]


def with_nulls():
    pinot = FakePinot()
    pinot.add(table("t", metrics={"x": "INT"}), [{"x": value} for value in HELD])
    measures = [{"id": "n", "aggregation": "count"}] + [
        {"id": kind, "aggregation": kind, "column": "x"}
        for kind in ("sum", "avg", "min")
    ]
    dimension = {"id": "x", "column": "x", "null_label": "none"}
    return pinot, serve(pinot, model({}, [dimension], measures))


def test_missing_values_are_left_out_and_real_defaults_stay():
    pinot, service = with_nulls()
    present = [value for value in HELD if value is not None]
    answer = ask(service, "n", "sum", "avg", "min")
    expected = [len(HELD), sum(present), sum(present) / len(present), min(present)]
    assert answer["rows"] == [expected]
    # The SQL asks the null vectors itself, so Pinot's own null handling stays off.
    assert all("enableNullHandling=false" in query.options for query in pinot.queries)


@pytest.mark.parametrize(
    ("op", "values", "passes"),
    [
        ("eq", [0], lambda x: x == 0),
        ("ne", [0], lambda x: x != 0),
        ("eq", ["none"], lambda x: x is None),
        ("in", ["none", 0], lambda x: x is None or x == 0),
        ("not_in", ["none", 0], lambda x: x is not None and x != 0),
        ("not_in", [4], lambda x: x != 4),
        ("lt", [5], lambda x: x is not None and x < 5),
    ],
)
def test_each_row_counts_once_with_or_without_a_value(op, values, passes):
    _, service = with_nulls()
    rule = {"dimension": "x", "op": op, "values": values}
    answer = ask(service, filters=[rule])
    assert answer["rows"] == [[sum(map(passes, HELD))]]


def several_values():
    """Serve a column with several values per row, which the stand-in can't hold."""
    definition = table("t", {"tag": "STRING"})
    pinot = FakePinot()
    pinot.add(definition, [{"tag": "a"}])
    definition["schema"]["dimensionFieldSpecs"][0]["singleValueField"] = False
    tags = {"id": "tag", "column": "tag", "values": ["a", "b"]}
    counted = model({}, [tags], [{"id": "n", "aggregation": "count"}])
    return pinot, serve(pinot, counted)


@pytest.mark.parametrize("dry_run", [False, True])
def test_an_agent_cannot_group_by_several_values(dry_run):
    pinot, service = several_values()
    with agent_budget():
        answer = ask(service, dimensions=["tag"], dry_run=dry_run)
    [reason] = answer["refusal"]["reasons"]
    assert reason["code"] == "MV_SEMANTICS_REQUIRED"
    assert pinot.queries == []


def test_an_agent_is_not_offered_a_grouping_it_cannot_run():
    _, service = several_values()
    question = FindRequest(query="n by tag")
    with agent_budget():
        found = service.find_metrics(question).content
        described = service.describe_dataset(DescribeRequest(dataset="t")).content
    assert not any(f["tool"] == "query_metrics" for f in found.get("follow_ups", []))
    assert found["datasets"][0]["dimensions"][0]["only_for_filters"]
    assert described["dataset"]["dimensions"][0]["only_for_filters"]
    legacy = service.find_metrics(question).content
    assert legacy["follow_ups"][0]["arguments"]["dimensions"] == ["tag"]
    assert "only_for_filters" not in legacy["datasets"][0]["dimensions"][0]


def test_an_agent_can_filter_by_several_values():
    _, service = several_values()
    rule = {"dimension": "tag", "op": "eq", "values": ["a"]}
    with agent_budget():
        answer = ask(service, filters=[rule])
    assert answer["rows"] == [[1]]


def test_the_legacy_tools_still_group_by_several_values():
    _, service = several_values()
    answer = ask(service, dimensions=["tag"])
    assert "several values of tag" in " ".join(answer["notices"])
