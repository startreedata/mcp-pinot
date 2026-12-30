"""What the layer reads from a table, and which of its rows count in a number."""

from collections import Counter
from contextlib import closing
from copy import copy
from datetime import timedelta
from decimal import Decimal
from itertools import batched, product
import json
import math
import operator
import random
import re
import sqlite3

from pydantic import ValidationError
import pytest
from semantic_pinot import (
    EPOCH,
    FakePinot,
    events,
    events_model,
    events_pinot,
    ms,
    serve,
    table,
)
import sqlglot
from sqlglot import exp

from mcp_pinot.semantic.deadlines import cost_scope
from mcp_pinot.semantic.physical import literal, read_table
from mcp_pinot.semantic.request import (
    DescribeRequest,
    FindRequest,
    LookupRequest,
    QueryRequest,
    VerifiedRequest,
)

# What Pinot stores for a missing value in a dimension, if it can't be a real value.
MARKERS = {
    "INT": -(2**31),
    "LONG": -(2**63),
    "FLOAT": -math.inf,
    "DOUBLE": -math.inf,
    "STRING": "null",
    "TIMESTAMP": 0,
}
NUMBERS = ["INT", "LONG", "FLOAT", "DOUBLE", "BIG_DECIMAL"]
# The values of a column for each type. None is a missing one.
HELD = {
    "INT": [7, 0, -3, 7, None, None],
    "LONG": [2**40, 0, -(2**40), 5, None],
    "FLOAT": [1.5, 0.0, -2.25, 1.5, None],
    "DOUBLE": [0.1, 0.0, -1e10, 0.1, None],
    "BIG_DECIMAL": [2.5, 0, -8, 2.5, None],
    "STRING": ["b", "", "it's", "b", None],
    "BOOLEAN": [True, False, True, None],
    "TIMESTAMP": [ms("2026-10-26"), 1000, ms("2027-01-01"), 1000, None],
}
# A kind of column, its type, and the default that the schema sets, if it does. These
# defaults are also real values, except for the markers.
COLUMNS = [
    *(("dimension", data_type, None) for data_type in [*MARKERS, "BOOLEAN"]),
    *(("metric", data_type, None) for data_type in NUMBERS),
    ("dimension", "INT", 7),
    ("dimension", "LONG", 0),
    ("dimension", "FLOAT", 1.5),
    ("dimension", "DOUBLE", 0.1),
    ("dimension", "STRING", "b"),
    ("dimension", "BOOLEAN", True),
    ("dimension", "TIMESTAMP", 1000),
    ("metric", "INT", 7),
    ("metric", "LONG", -(2**63)),
    ("metric", "DOUBLE", -math.inf),
]
CASES = [(*column, nulls) for column in COLUMNS for nulls in (True, False)]
RANGES = {
    "gt": operator.gt,
    "gte": operator.ge,
    "lt": operator.lt,
    "lte": operator.le,
}

# Three days of events in New York, as the model counts them.
DAYS = {"start": "2026-10-26", "end": "2026-10-29"}
ON_EVENTS = {"dataset": "events", "time": {"range": DAYS}}
FROM, TO = ms("2026-10-26T04:00:00"), ms("2026-10-29T04:00:00")
EVENTS = [row for row in events() if FROM <= row["ts"] < TO and not row["is_bot"]]


def small_model(columns, measures=(), **more):
    """Write a model with each column as a dimension and each measure as a metric."""
    measures = [{"id": "n", "aggregation": "count"}, *measures]
    return {
        "format": "pinot.semantic/v0",
        "id": "t",
        "version": "1.0.0",
        "status": "approved",
        "owner": "data",
        "description": "Some rows.",
        "dataset": {"table": "t"},
        "dimensions": [{"id": name, "column": name} for name in columns],
        "measures": measures,
        "metrics": [
            {"id": item["id"], "measure": item["id"], "description": "A number."}
            for item in measures
        ],
        **more,
    }


def measured(aggregation, **more):
    """Write a measure of the column x."""
    percentile = {"percentile": 50} if aggregation == "percentile_tdigest" else {}
    measure = {"id": aggregation, "aggregation": aggregation, "column": "x"}
    return measure | percentile | more


def small(rows, columns, metrics=None, nulls=True, measures=(), **more):
    """Serve some rows with a small model, and return the stand-in, too."""
    pinot = FakePinot()
    pinot.add(table("t", columns, metrics, nulls=nulls), rows)
    model = small_model([*columns, *(metrics or {})], measures, **more)
    return pinot, serve(pinot, model)


def one_column(kind, data_type, default, nulls, **more):
    """Serve the values of a type in a column of its own, called x."""
    spec = {"dataType": data_type}
    if default is not None:
        spec["defaultNullValue"] = default
    kinds = {"dimension": {}, "metric": {}} | {kind: {"x": spec}}
    rows = [{"x": value} for value in HELD[data_type]]
    return small(rows, kinds["dimension"], kinds["metric"], nulls, **more)


def stored_default(kind, data_type, default):
    if default is not None:
        return default
    return 0 if kind == "metric" else MARKERS.get(data_type, False)


def defined(definition, model):
    """Serve a table without rows, for questions about the SQL."""
    return serve(FakePinot(definitions={"t": definition}), model)


def ask(service, *metrics, **request):
    """Ask for some metrics, or for the number of rows."""
    request = {"dataset": "t", "metrics": metrics or ["n"]} | request
    return service.query_metrics(QueryRequest.model_validate(request)).content


def where(op, *values, on="x"):
    """Write a filter."""
    return {"dimension": on, "op": op, "values": values}


def count(service, op, *values):
    """Count the rows that a filter lets through."""
    answer = ask(service, filters=[where(op, *values)])
    return answer["rows"][0][0] if "rows" in answer else answer["verdict"]


def plan(service, *metrics, **request):
    """Return the SQL for a question."""
    return ask(service, *metrics, dry_run=True, **request)["plan"]["sql"]


def run(service, name, **request):
    request = {"dataset": "t", "id": name} | request
    return service.run_verified_query(VerifiedRequest.model_validate(request)).content


def look(service, dimension, *values, **request):
    request = {"dataset": "t", "dimension": dimension, "values": values} | request
    return service.lookup_values(LookupRequest.model_validate(request)).content


def describe(service, dataset="events"):
    return service.describe_dataset(DescribeRequest(dataset=dataset)).content


def find(service, query=""):
    return service.find_metrics(FindRequest(query=query)).content


def codes(answer):
    return [item["code"] for item in answer.get("refusal", {}).get("reasons", [])]


def reasons(answer):
    return " ".join(item["message"] for item in answer["refusal"]["reasons"])


def notices(answer):
    return " ".join(answer.get("notices", []))


def verified(name, **query):
    """Write a verified query, as sql or as a request."""
    checked = {"by": "data", "at": "2026-01-01"}
    return {"id": name, "question": f"What is {name}?", "verified": checked, **query}


@pytest.fixture(scope="module")
def stock():
    """Start one stand-in with the events. Tests change nothing in it."""
    return events_pinot()


# What the controller says about a table.


@pytest.mark.parametrize(
    ("data_type", "default", "in_a_metric"),
    [
        ("INT", -(2**31), 0),
        ("LONG", -(2**63), 0),
        ("FLOAT", -math.inf, 0),
        ("DOUBLE", -math.inf, 0),
        ("BIG_DECIMAL", 0, 0),
        ("BOOLEAN", False, False),
        ("TIMESTAMP", 0, 0),
        ("STRING", "null", "null"),
    ],
)
def test_the_stored_default_depends_on_the_type_and_the_kind(
    data_type, default, in_a_metric
):
    found = []
    for kind in ("dimension", "dateTime", "metric"):
        schema = {f"{kind}FieldSpecs": [{"name": "x", "dataType": data_type}]}
        known = read_table("t", {"schema": schema, "offline": {}})
        found.append(known.columns["x"].default)
    assert found == [default, default, in_a_metric]


@pytest.mark.parametrize(
    ("form", "default", "is_kept"),
    [
        ("1:MILLISECONDS:EPOCH", None, False),
        ("1:MILLISECONDS:EPOCH", 0, False),
        ("1:MILLISECONDS:EPOCH", ms("1971-01-01") - 1, False),
        ("1:MILLISECONDS:EPOCH", ms("1971-01-01"), True),
        ("1:MILLISECONDS:EPOCH", ms("2071-01-01"), True),
        ("1:MILLISECONDS:EPOCH", ms("2071-01-01") + 1, False),
        ("1:DAYS:EPOCH", 20_000, True),
        # This is a time, but not one that can be read here.
        ("1:DAYS:SIMPLE_DATE_FORMAT:yyyyMMdd", 20_260_101, False),
    ],
)
def test_the_time_of_a_table_has_only_a_default_that_is_one(form, default, is_kept):
    # Otherwise Pinot stores the time of the load for a missing one.
    spec = {"dataType": "LONG", "format": form, "defaultNullValue": default}
    found = read_table("t", table("t", times={"own": spec, "other": spec})).columns
    stored = -(2**63) if default is None else default
    assert found["other"].default == stored
    assert found["own"].default == (stored if is_kept else None)


@pytest.mark.parametrize(
    ("data_type", "written", "literal"),
    [
        ("INT", None, "-2147483648"),
        ("INT", 0, "0"),
        ("INT", "-1", "-1"),
        ("LONG", None, "-9223372036854775808"),
        ("FLOAT", 0.5, "0.5"),
        ("DOUBLE", None, "'-Infinity'"),
        ("DOUBLE", "-Infinity", "'-Infinity'"),
        ("DOUBLE", -1, "-1.0"),
        ("BIG_DECIMAL", "0.10", "'0.10'"),
        ("BOOLEAN", None, "false"),
        ("BOOLEAN", True, "true"),
        ("BOOLEAN", "true", "true"),
        ("STRING", None, "'null'"),
        ("STRING", "", "''"),
        ("STRING", 0, "'0'"),
        ("STRING", "it's", "'it''s'"),
        ("TIMESTAMP", None, "0"),
    ],
)
def test_skip_leaves_out_the_default_that_the_table_has(data_type, written, literal):
    spec = {"dataType": data_type, "defaultNullValue": written}
    measure = measured("distinct_count_hll", missing="skip")
    definition = table("t", {"x": spec}, nulls=False)
    sql = plan(defined(definition, small_model(["x"], [measure])), measure["id"])
    assert f'FILTER (WHERE "x" <> {literal})' in sql


@pytest.mark.parametrize(
    ("halves", "by_column", "not_null", "kept"),
    [
        ({"offline": True}, None, None, True),
        ({"offline": "true"}, None, None, True),
        ({"offline": False}, None, None, False),
        ({"offline": None}, None, None, False),
        ({"realtime": True}, None, None, True),
        ({"offline": True, "realtime": True}, None, None, True),
        ({"offline": True, "realtime": False}, None, None, False),
        ({"offline": False, "realtime": True}, None, None, False),
        # Then the columns decide, and the config doesn't matter.
        ({"offline": False}, True, None, True),
        ({"offline": False}, True, False, True),
        ({"offline": True}, True, True, False),
        ({"offline": True}, False, True, True),
    ],
)
def test_null_vectors_count_only_if_all_of_the_table_has_them(
    halves, by_column, not_null, kept
):
    definition = table("t", {}, {"x": {"dataType": "INT", "notNull": not_null}})
    del definition["offline"]
    for half, enabled in halves.items():
        definition[half] = {"tableIndexConfig": {"nullHandlingEnabled": enabled}}
    definition["schema"]["enableColumnBasedNullHandling"] = by_column
    service = defined(definition, small_model(["x"], [measured("avg")]))
    answer = ask(service, "avg", dry_run=True)
    if kept:
        assert '"x" IS NOT NULL' in answer["plan"]["sql"]
    else:
        # A 0 may be a real value here, so the model has to say what it means.
        assert codes(answer) == ["STALE_MODEL"]
        assert "missing: skip" in reasons(answer) and "keep" in reasons(answer)


@pytest.mark.parametrize(
    "payload",
    [
        None,
        {},
        {"schema": {"schemaName": "t"}},
        {"offline": {}},
        {"schema": {}, "offline": None, "realtime": None},
        {"schema": None, "realtime": {}},
    ],
)
def test_a_table_without_a_schema_or_a_config_is_gone(payload):
    answer = ask(defined(payload, small_model(["x"])))
    assert codes(answer) == ["STALE_MODEL"]
    assert "no table t" in reasons(answer)


@pytest.mark.parametrize(
    "config", [{}, {"tableIndexConfig": None, "upsertConfig": None}]
)
def test_a_definition_may_lack_parts(config):
    schema = {
        "dimensionFieldSpecs": [{"name": "x", "dataType": "int"}],
        "metricFieldSpecs": None,
    }
    model = small_model(["x"], [measured("max")])
    sql = plan(defined({"schema": schema, "realtime": config}, model), "max")
    assert 'MAX("x") FILTER (WHERE "x" <> -2147483648)' in sql


@pytest.mark.parametrize(
    ("offline", "realtime", "upserts"),
    [
        ({}, {"mode": "FULL"}, True),
        ({"mode": "partial"}, {"mode": "NONE"}, True),
        ({"mode": "NONE"}, None, False),
    ],
)
def test_a_table_replaces_rows_if_one_of_its_halves_does(offline, realtime, upserts):
    configs = {
        "offline": {"upsertConfig": offline},
        "realtime": {"upsertConfig": realtime},
    }
    found = read_table("t", {"schema": {}, **configs})
    assert found.is_upsert == upserts


def timed(rows, **spec):
    """Serve rows that have only a time."""
    pinot = FakePinot()
    pinot.add(table("t", times={"ts": spec}), rows)
    dataset = {"table": "t", "time": {"column": "ts"}}
    now = ms("2026-10-31T10:30:00")
    return serve(pinot, small_model([], dataset=dataset), now=now)


def between(start, end):
    return {"range": {"start": start, "end": end}}


@pytest.mark.parametrize(
    ("data_type", "written", "units_of_a_day"),
    [
        ("TIMESTAMP", "TIMESTAMP", 86_400_000),
        ("TIMESTAMP", "1:MILLISECONDS:TIMESTAMP", 86_400_000),
        ("LONG", "1:MILLISECONDS:EPOCH", 86_400_000),
        ("LONG", "EPOCH", 86_400_000),
        ("LONG", "TIMESTAMP", 86_400_000),
        ("LONG", "1:NANOSECONDS:EPOCH", 86_400_000_000_000),
        ("LONG", "1:MICROSECONDS:EPOCH", 86_400_000_000),
        ("LONG", "1:SECONDS:EPOCH", 86_400),
        ("INT", "EPOCH|SECONDS|1", 86_400),
        ("INT", "EPOCH|MINUTES", 1440),
        ("INT", "1:HOURS:EPOCH", 24),
        ("INT", "1:DAYS:EPOCH", 1),
        ("LONG", "1:DAYS:TIMESTAMP", 86_400_000),
    ],
)
def test_a_day_is_cut_in_the_unit_of_the_time_column(
    data_type, written, units_of_a_day
):
    # 2026-10-26 is day 20752 since 1970.
    first, after = 20_752 * units_of_a_day, 20_753 * units_of_a_day
    rows = [{"ts": at} for at in (first - 1, first, after - 1, after)]
    service = timed(rows, dataType=data_type, format=written)
    answer = ask(service, time=between("2026-10-26", "2026-10-27"))
    assert answer["rows"] == [[2]]
    assert f'"ts" >= {first}\n  AND "ts" < {after}\n' in answer["provenance"]["sql"]


@pytest.mark.parametrize(
    ("kind", "spec"),
    [
        ("dateTime", {"dataType": "LONG", "format": "15:MINUTES:EPOCH"}),
        ("dateTime", {"dataType": "LONG", "format": "EPOCH|MINUTES|15"}),
        ("dateTime", {"dataType": "LONG", "format": "1:WEEKS:EPOCH"}),
        (
            "dateTime",
            {"dataType": "INT", "format": "1:DAYS:SIMPLE_DATE_FORMAT:yyyyMMdd"},
        ),
        ("dateTime", {"dataType": "LONG", "format": "SIMPLE_DATE_FORMAT|yyyyMMddHH"}),
        ("dateTime", {"dataType": "STRING", "format": "SIMPLE_DATE_FORMAT|yyyy-MM-dd"}),
        ("dateTime", {"dataType": "STRING", "format": "1:MILLISECONDS:EPOCH"}),
        ("dateTime", {"dataType": "LONG"}),
        ("dimension", {"dataType": "TIMESTAMP"}),
    ],
)
def test_a_time_that_counts_no_single_unit_is_refused(kind, spec):
    specs = {f"{kind}FieldSpecs": [{"name": "ts", **spec}]}
    dataset = {"table": "t", "time": {"column": "ts"}}
    answer = ask(
        defined({"schema": specs, "offline": {}}, small_model([], dataset=dataset))
    )
    assert codes(answer) == ["STALE_MODEL"]
    assert "ts" in reasons(answer) and "1:MILLISECONDS:EPOCH" in reasons(answer)


@pytest.mark.parametrize(
    ("unit", "newest", "through"),
    [
        # The current day and the current hour aren't over yet.
        ("DAYS", 20_757, "10:30:00Z"),
        ("HOURS", 498_178, "10:30:00Z"),
        ("SECONDS", 1_793_440_800, "10:00:01Z"),
        ("MILLISECONDS", 1_793_440_800_001, "10:00:00.002Z"),
        ("MICROSECONDS", 1_793_440_800_001_000, "10:00:00.002Z"),
        ("NANOSECONDS", 1_793_440_800_001_000_000, "10:00:00.002Z"),
    ],
)
def test_the_complete_data_includes_the_newest_row(unit, newest, through):
    rows = [{"ts": newest - 1}, {"ts": newest}]
    service = timed(rows, dataType="LONG", format=f"1:{unit}:EPOCH")
    answer = ask(service, time=between("2026-10-30", "2026-11-01"))
    assert answer["rows"] == [[2]]
    assert answer["time"]["data_through"] == f"2026-10-31T{through}"


# Missing values.


def middle(values):
    return sorted(values)[math.ceil(len(values) / 2) - 1]


AGGREGATIONS = {
    "sum": sum,
    "min": min,
    "max": max,
    "avg": lambda values: sum(values) / len(values),
    "percentile_tdigest": middle,
    "distinct_count": lambda values: len(set(values)),
    "distinct_count_hll": lambda values: len(set(values)),
}


def that_count(held, default, marker, nulls, missing, is_sum, is_time):
    """Choose the values that count by the guide, or None if the model has to say it."""
    real = [value for value in held if value is not None]
    stored = [default if value is None else value for value in held]
    if default == marker:
        return None if missing == "keep" else real
    if missing == "keep":
        return stored
    if nulls:
        return real
    if missing == "skip":
        # Nobody can tell which default a time has.
        return None if is_time else [value for value in stored if value != default]
    return stored if is_sum and default == 0 else None


@pytest.mark.parametrize(("kind", "data_type", "default", "nulls"), CASES)
def test_an_aggregate_takes_real_values_or_asks_the_model(
    kind, data_type, default, nulls
):
    measures, wanted = [], {}
    for name, missing in product(AGGREGATIONS, (None, "skip", "keep")):
        values = that_count(
            HELD[data_type],
            stored_default(kind, data_type, default),
            MARKERS.get(data_type),
            nulls,
            missing,
            is_sum=name == "sum",
            is_time=data_type == "TIMESTAMP",
        )
        if name == "distinct_count":
            fits = data_type != "BIG_DECIMAL"
        else:
            fits = name == "distinct_count_hll" or data_type in NUMBERS
        item = f"{name}_{missing}".lower()
        wanted[item] = (
            AGGREGATIONS[name](values) if fits and values is not None else "STALE_MODEL"
        )
        measures.append(measured(name, id=item, missing=missing))
    _, service = one_column(kind, data_type, default, nulls, measures=measures)
    found = {}
    computed = [item for item in wanted if wanted[item] != "STALE_MODEL"]
    for some in batched(computed, 5):
        [row] = ask(service, *some)["rows"]
        found |= dict(zip(some, row, strict=True))
    for item in wanted.keys() - found.keys():
        [found[item]] = codes(ask(service, item))
    assert found == pytest.approx(wanted)


@pytest.mark.parametrize(
    ("kind", "aggregation", "more", "empty"),
    [
        *(("dimension", name, {}, None) for name in list(AGGREGATIONS)[:5]),
        ("dimension", "sum", {"on_empty": "zero"}, 0),
        ("dimension", "distinct_count", {}, 0),
        ("dimension", "distinct_count_hll", {}, 0),
        *(("metric", name, {}, None) for name in list(AGGREGATIONS)[:5]),
        ("metric", "sum", {"on_empty": "zero"}, 0),
        ("metric", "sum", {"missing": "skip"}, None),
    ],
)
def test_a_group_whose_rows_have_no_value_has_no_number(kind, aggregation, more, empty):
    columns = {"dimension": {"g": "STRING"}, "metric": {}}
    columns[kind]["x"] = "INT"
    rows = [{"g": "full", "x": 4}, {"g": "full"}, {"g": "empty"}, {"g": "empty"}]
    measures = [measured(aggregation, **more)]
    # With null vectors, nobody has to say what a stored default means.
    nulls = "missing" not in more
    _, service = small(rows, *columns.values(), nulls=nulls, measures=measures)
    answer = ask(service, aggregation, "n", dimensions=["g"])
    full = 1 if aggregation.startswith("distinct") else 4
    assert answer["rows"] == [["empty", empty, 2], ["full", full, 2]]


@pytest.mark.parametrize(
    ("default", "more", "has_condition"),
    [(0, {}, True), (0, {"on_empty": "zero"}, False), (7, {"on_empty": "zero"}, True)],
)
def test_a_sum_has_a_condition_only_if_it_changes_the_answer(
    default, more, has_condition
):
    # Pinot may not use a star-tree index with one.
    columns = {"x": {"dataType": "INT", "defaultNullValue": default}}
    measures = [measured("sum", **more)]
    _, service = small([{"x": 4}, {}], {}, columns, measures=measures)
    assert ask(service, "sum")["rows"] == [[4]]
    assert ('"x" IS NOT NULL' in plan(service, "sum")) == has_condition


@pytest.mark.parametrize(("more", "empty"), [({}, None), ({"on_empty": "zero"}, 0)])
def test_a_sum_of_nothing_is_unknown_unless_the_model_says_zero(more, empty):
    # Group b has no matching row, and the matching row of group c has no value.
    rows = [
        {"g": "a", "s": "yes", "x": 4},
        {"g": "b", "s": "no", "x": 5},
        {"g": "c", "s": "yes"},
        {"g": "c", "s": "no", "x": 6},
    ]
    total = measured("sum", filters=[where("eq", "yes", on="s")], **more)
    columns = {"g": "STRING", "s": "STRING", "x": "INT"}
    _, service = small(rows, columns, measures=[total])
    answer = ask(service, "sum", "n", dimensions=["g"])
    assert answer["rows"] == [["a", 4, 1], ["b", empty, 1], ["c", empty, 2]]
    nothing = [where("eq", "a", on="g"), where("eq", "no", on="s")]
    none = ask(service, "sum", "n", filters=nothing)
    assert none["rows"] == [[empty, 0]]


@pytest.mark.parametrize("dry_run", [False, True])
def test_a_group_cannot_mix_a_real_value_with_missing_rows(dry_run):
    rows = [{"x": 0}, {"x": 5}, {}]
    _, service = small(rows, {}, {"x": "INT"})
    answer = ask(service, dimensions=["x"], dry_run=dry_run)
    assert codes(answer) == ["PARAMETER_INVALID"]
    assert "missing: keep" in reasons(answer)


def test_a_missing_row_arriving_after_the_check_cannot_merge_with_a_real_zero():
    pinot, service = small([{"x": 0}, {"x": 5}], {}, {"x": "INT"})

    def backfill(sql, payload):
        if 'COUNT(*) FILTER (WHERE "x" IS NULL)' in sql and "GROUP BY" not in sql:
            assert payload["resultTable"]["rows"] == [[0]]
            pinot._db.execute('INSERT INTO "t_REALTIME" VALUES (0, 1)')

    pinot.tamper = backfill
    answer = ask(service, dimensions=["x"])
    assert codes(answer) == ["PARAMETER_INVALID"]
    assert "missing: keep" in reasons(answer)
    assert "rows" not in answer


@pytest.mark.parametrize("op", [("ne", "null"), ("eq", 0)])
def test_a_filter_that_leaves_out_missing_rows_allows_the_group(op):
    rows = [{"x": 0}, {"x": 5}, {}]
    _, service = small(rows, {}, {"x": "INT"})
    answer = ask(service, dimensions=["x"], filters=[where(*op)])
    assert answer["rows"] == ([[0, 1], [5, 1]] if op[0] == "ne" else [[0, 1]])


@pytest.mark.parametrize("default_filter", [False, True])
def test_a_filter_that_guarantees_a_value_keeps_the_star_tree(default_filter):
    filters = [where("eq", 5)]
    default = {**filters[0], "id": "five", "text": "Only five."}
    dataset = {"table": "t", "default_filters": [default] if default_filter else []}
    pinot, service = small([{"x": 0}, {"x": 5}, {}], {}, {"x": "INT"}, dataset=dataset)
    index = pinot.definitions["t"]["offline"]["tableIndexConfig"]
    index["starTreeIndexConfigs"] = [
        {"dimensionsSplitOrder": ["x"], "functionColumnPairs": ["COUNT__*"]}
    ]
    with cost_scope({"A", "B"}) as cost:
        answer = ask(
            service, dimensions=["x"], filters=[] if default_filter else filters
        )
    assert cost.predicted == "A"
    assert answer["rows"] == [[5, 1]]


def test_a_filter_that_keeps_missing_rows_still_checks_groups():
    _, service = small([{"x": 0}, {"x": 5}, {}], {}, {"x": "INT"})
    answer = ask(service, dimensions=["x"], filters=[where("ne", 5)])
    assert codes(answer) == ["PARAMETER_INVALID"]


def test_missing_rows_can_be_grouped_with_the_default_if_the_model_says_so():
    kept = [{"id": "x", "column": "x", "missing": "keep"}]
    rows = [{"x": 0}, {"x": 5}, {}]
    _, service = small(rows, {}, {"x": "INT"}, dimensions=kept)
    answer = ask(service, dimensions=["x"])
    assert answer["rows"] == [[0, 2], [5, 1]]
    assert "may also hold rows without a value" in notices(answer)


@pytest.mark.parametrize("nulls", [True, False])
@pytest.mark.parametrize("data_type", ["INT", "LONG", "FLOAT", "DOUBLE", "STRING"])
def test_rows_without_a_value_are_a_group_of_their_own(data_type, nulls):
    value = HELD[data_type][0]
    rows = [{"x": value}, {"x": None}, {"x": None}]
    _, service = small(rows, {"x": data_type}, nulls=nulls)
    assert dict(ask(service, dimensions=["x"])["rows"]) == {value: 1, None: 2}
    labeled = [{"id": "x", "column": "x", "null_label": "none"}]
    _, service = small(rows, {"x": data_type}, nulls=nulls, dimensions=labeled)
    assert dict(ask(service, dimensions=["x"])["rows"]) == {value: 1, "none": 2}
    assert count(service, "eq", "None") == count(service, "eq", "null") == 2


@pytest.mark.parametrize(
    ("spec", "other", "shown"),
    [
        ({"dataType": "INT", "defaultNullValue": 0}, 5, "0"),
        ({"dataType": "BOOLEAN"}, True, "false"),
        ({"dataType": "STRING", "defaultNullValue": ""}, "b", "''"),
        ({"dataType": "BIG_DECIMAL"}, 5, "0"),
    ],
)
def test_a_group_that_may_hold_missing_rows_says_so(spec, other, shown):
    _, service = small([{"x": other}, {}], {"x": spec}, nulls=False)
    answer = ask(service, dimensions=["x"])
    assert [rows for _, rows in answer["rows"]] == [1, 1]
    assert f"x stores a missing value as {shown}, so that row may" in notices(answer)
    answer = ask(service, dimensions=["x"], filters=[where("eq", other)])
    assert [rows for _, rows in answer["rows"]] == [1]
    assert "missing" not in notices(answer)


@pytest.mark.parametrize(
    ("op", "value", "nulls", "found", "warned"),
    [
        ("eq", 0, False, 3, True),
        ("lt", 5, False, 3, True),
        ("lte", 0, False, 3, True),
        ("gte", 0, False, 4, True),
        ("ne", 5, False, 3, True),
        ("gt", 0, False, 1, False),
        ("in", 5, False, 1, False),
        # Null vectors tell which rows have the real 0.
        ("eq", 0, True, 1, False),
        ("lt", 5, True, 1, False),
    ],
)
def test_a_filter_that_lets_missing_rows_in_says_so(op, value, nulls, found, warned):
    rows = [{"x": 0}, {"x": 5}, {}, {}]
    _, service = small(rows, {}, {"x": "INT"}, nulls=nulls)
    answer = ask(service, filters=[where(op, value)])
    assert answer["rows"] == [[found]]
    assert ("rows without a value count as 0" in notices(answer)) == warned


def test_a_label_for_missing_rows_needs_a_way_to_tell_them():
    labeled = {"dimensions": [{"id": "x", "column": "x", "null_label": "none"}]}
    rows = [{"x": 0}, {}]
    _, service = small(rows, {}, {"x": "INT"}, nulls=False, **labeled)
    answer = ask(service, dimensions=["x"])
    assert codes(answer) == ["STALE_MODEL"] and "null_label" in reasons(answer)
    # Null vectors tell them in a filter.
    _, service = small(rows, {}, {"x": "INT"}, **labeled)
    assert count(service, "eq", "none") == 1


NOT_A_NUMBER = {"dataType": "DOUBLE", "defaultNullValue": "NaN"}


def test_a_default_that_is_no_number_is_not_taken_for_zero():
    definition = table("t", {}, {"x": NOT_A_NUMBER}, nulls=False)
    service = defined(definition, small_model(["x"], [measured("sum")]))
    answer = ask(service, "sum", dry_run=True)
    assert codes(answer) == ["STALE_MODEL"] and "missing" in reasons(answer)


def test_a_reason_only_recommends_what_works():
    definition = table("t", {}, {"x": NOT_A_NUMBER}, nulls=False)
    measures = [measured("avg"), measured("avg", id="skipped", missing="skip")]
    service = defined(definition, small_model(["x"], measures))
    advice = reasons(ask(service, "avg", dry_run=True))
    skipped = ask(service, "skipped", dry_run=True)
    assert "skip" not in advice or skipped["status"] == "planned"


@pytest.mark.parametrize(
    ("op", "hours", "found"),
    [
        ("eq", 0, 0),
        ("ne", 0, 5),
        ("gte", 0, 2),
        ("gt", 1, 1),
        ("eq", 1, 1),
        ("eq", None, 3),
        ("ne", None, 2),
    ],
)
def test_a_default_that_is_a_time_is_told_by_the_null_vector(op, hours, found):
    # The controller writes the default in its own time zone, and doesn't say which.
    noon, hour = ms("2026-10-26T12:00:00"), 3_600_000
    spec = {"dataType": "TIMESTAMP", "defaultNullValue": noon}
    rows = [{"x": noon + hour}, {"x": noon + 2 * hour}, {}, {}, {}]
    _, service = small(rows, {"x": spec})
    asked = None if hours is None else noon + hours * hour
    assert count(service, op, written(asked, "TIMESTAMP")) == found


def test_a_time_that_may_be_a_default_says_so_without_a_null_vector():
    spec = {"dataType": "TIMESTAMP", "defaultNullValue": ms("2026-10-26")}
    _, service = small([{"x": ms("2026-10-27")}, {}], {"x": spec}, nulls=False)
    answer = ask(service, filters=[where("gte", "2026-10-26")])
    said = "a value that isn't known here, so rows without a value may count, too"
    assert answer["rows"] == [[2]] and said in notices(answer)
    answer = ask(service, filters=[where("eq", "null")])
    assert codes(answer) == ["PARAMETER_INVALID"]
    assert "can't be told from the others" in reasons(answer)


@pytest.mark.parametrize("data_type", ["TIMESTAMP", "LONG"])
def test_a_range_on_the_time_column_needs_no_word_about_missing_ones(data_type):
    form = "TIMESTAMP" if data_type == "TIMESTAMP" else "1:MILLISECONDS:EPOCH"
    times = {"x": {"dataType": data_type, "format": form}}
    pinot = FakePinot()
    pinot.add(table("t", times=times, nulls=False), [{"x": ms("2026-10-27")}] * 2)
    first = written(ms("2026-10-26"), data_type)
    answer = ask(serve(pinot, small_model(times)), filters=[where("gte", first)])
    assert answer["rows"] == [[2]] and "without a value" not in notices(answer)


@pytest.mark.parametrize(
    ("rule", "found"), [('"x" = {{at}}', 2), ('"x" = {{at}} AND "x" IS NOT NULL', 1)]
)
def test_a_parameter_that_may_be_a_default_says_so(rule, found):
    spec = {"dataType": "TIMESTAMP", "defaultNullValue": ms("2026-10-26")}
    sql = f'SELECT COUNT(*) AS "n" FROM "t" WHERE {rule} LIMIT {{{{limit}}}}'  # noqa: S608
    query = verified("one", sql=sql, parameters=[{"name": "at", "dimension": "x"}])
    rows = [{"x": ms("2026-10-26")}, {}]
    _, service = small(rows, {"x": spec}, verified_queries=[query])
    answer = run(service, "one", parameters={"at": "2026-10-26T00:00:00Z"})
    assert answer["rows"] == [[found]]
    assert ("rows without a value may count, too" in notices(answer)) == (found == 2)


@pytest.mark.parametrize(
    ("spec", "missing", "words"),
    [
        ({"dataType": "BOOLEAN"}, None, "false"),
        ({"dataType": "DOUBLE"}, "keep", "-Infinity"),
        (NOT_A_NUMBER, None, "nothing can be compared with the default of x"),
    ],
)
def test_a_reason_says_what_is_stored_for_a_missing_value(spec, missing, words):
    measure = measured("distinct_count", missing=missing)
    definition = table("t", {"x": spec}, nulls=False)
    service = defined(definition, small_model(["x"], [measure]))
    assert words in reasons(ask(service, "distinct_count"))


# A model that no longer fits its table.


def without(*names):
    """Drop some columns."""

    def change(schema):
        for kind, specs in schema.items():
            if kind.endswith("FieldSpecs"):
                schema[kind] = [spec for spec in specs if spec["name"] not in names]

    return change


def with_spec(name, /, **spec):
    """Change what the schema says about a column."""

    def change(schema):
        for kind in schema:
            if kind.endswith("FieldSpecs"):
                for item in schema[kind]:
                    item |= spec if item["name"] == name else {}

    return change


def changed(stock, change, **more):
    """Serve the events after a change of their schema."""
    pinot = copy(stock)
    definition = json.loads(json.dumps(pinot.definitions["events"]))
    change(definition["schema"])
    pinot.definitions = {"events": definition}
    return serve(pinot, events_model(**more))


NAMES = {
    "metrics": [item["id"] for item in events_model()["metrics"]],
    "dimensions": ["platform", "country", "city", "level"],
}


@pytest.mark.parametrize(
    ("change", "refused"),
    [
        (without("duration_ms"), {"avg_duration", "p95_duration"}),
        (without("user_id"), {"active_users", "revenue_per_user"}),
        (without("platform"), {"platform", "web_share"}),
        (without("level"), {"level"}),
        (with_spec("amount", name="Amount"), {"revenue", "revenue_per_user"}),
        (with_spec("amount", dataType="STRING"), {"revenue", "revenue_per_user"}),
        (with_spec("user_id", dataType="BYTES"), {"active_users", "revenue_per_user"}),
        (with_spec("level", dataType="JSON"), {"level"}),
        (with_spec("platform", dataType="INT"), {"platform", "web_share"}),
        (with_spec("score", singleValueField=False), {"best_score"}),
        (with_spec("country", singleValueField=False), set()),
    ],
)
def test_only_what_needs_a_changed_column_is_refused(stock, change, refused):
    service = changed(stock, change)
    unusable = set()
    for name in [*NAMES["metrics"], *NAMES["dimensions"]]:
        splits = {"dimensions": [name]} if name in NAMES["dimensions"] else {}
        metric = "event_count" if splits else name
        answer = ask(service, metric, dry_run=True, **ON_EVENTS, **splits)
        if answer["status"] != "planned":
            assert codes(answer) == ["STALE_MODEL"]
            unusable.add(name)
    assert unusable == refused
    # Both overviews leave these parts out, and say why.
    [found] = find(service)["datasets"]
    for overview in (describe(service)["dataset"], found):
        gone = overview.get("unavailable", [])
        assert {item["id"] for item in gone} == refused
        assert all(item["reason"] for item in gone)
        for kind, names in NAMES.items():
            listed = [item["id"] for item in overview[kind]]
            assert listed == [name for name in names if name not in refused]


def test_the_reason_names_the_column_and_a_spelling_that_exists(stock):
    service = changed(stock, with_spec("amount", name="Amount"))
    said = reasons(ask(service, "revenue", **ON_EVENTS))
    assert "no column amount" in said and "Amount" in said


@pytest.mark.parametrize(
    ("change", "name"),
    [
        (without("is_bot"), "is_bot"),
        (with_spec("is_bot", dataType="INT"), "is_bot"),
        (without("ts"), "ts"),
        (with_spec("ts", dataType="STRING"), "ts"),
        (with_spec("ts", singleValueField=False), "ts"),
        (dict.clear, "events"),
    ],
)
def test_nothing_works_without_the_time_or_a_default_filter(stock, change, name):
    service = changed(stock, change)
    for answer in (ask(service, "event_count", **ON_EVENTS), describe(service)):
        assert (answer["status"], codes(answer)) == ("refused", ["STALE_MODEL"])
        assert name in reasons(answer)
    [found] = find(service)["datasets"]
    assert "metrics" not in found
    [gone] = found["unavailable"]
    assert gone["id"] == "events" and name in gone["reason"]


def test_a_column_that_only_makes_queries_faster_is_not_missed(stock):
    dataset = events_model()["dataset"]
    dataset["time"]["bucket_columns"] = [{"column": "ts_hour", "grain": "hour"}]
    service = changed(stock, without("ts_hour"), dataset=dataset)
    answer = ask(service, "event_count", **ON_EVENTS)
    assert answer.get("rows") == [[len(EVENTS)]]


def test_an_exact_variant_that_cannot_use_the_column_is_refused(stock):
    service = changed(stock, with_spec("user_id", dataType="BIG_DECIMAL"))
    assert ask(service, "active_users", **ON_EVENTS)["status"] == "complete"
    answer = ask(service, "active_users", exactness="exact", **ON_EVENTS)
    assert codes(answer) == ["EXACTNESS_UNAVAILABLE"]
    assert "distinct_count can't use a BIG_DECIMAL column" in reasons(answer)


def test_a_verified_query_is_refused_with_the_column_that_it_needs(stock):
    by_level = verified(
        "by_level",
        sql='SELECT "level" AS "level", COUNT(*) AS "n" FROM "events" '
        "WHERE {{time_range}} AND {{default_filters}} "
        'GROUP BY "level" ORDER BY "level" LIMIT {{limit}}',
    )
    total = verified(
        "total",
        sql='SELECT SUM("amount") AS "total" FROM "events" '
        "WHERE {{time_range}} AND {{default_filters}} LIMIT {{limit}}",
    )
    bonn = where("eq", "Bonn", on="city")
    needy = {
        "saved": {"metrics": ["revenue"]},
        "split": {"metrics": ["event_count"], "dimensions": ["city"]},
        "filtered": {"metrics": ["event_count"], "filters": [bonn]},
    }
    queries = [verified(name, request=request) for name, request in needy.items()]
    lost = without("amount", "city")
    service = changed(stock, lost, verified_queries=[by_level, total, *queries])
    for name in ("total", *needy):
        answer = run(service, name, dataset="events", time=DAYS)
        assert codes(answer) == ["STALE_MODEL"] and name in reasons(answer)
    answer = run(service, "by_level", dataset="events", time=DAYS)
    levels = Counter(row["level"] for row in EVENTS)
    assert dict(answer["rows"]) == levels
    listed = [item["id"] for item in describe(service)["dataset"]["verified_queries"]]
    assert listed == ["by_level"]


def test_a_map_is_refused_as_a_map_and_not_as_missing():
    definition = table("t", {"x": "INT"})
    definition["schema"]["complexFieldSpecs"] = [{"name": "tags", "dataType": "MAP"}]
    answer = ask(defined(definition, small_model(["x", "tags"])), dimensions=["tags"])
    assert codes(answer) == ["STALE_MODEL"]
    assert "MAP" in reasons(answer) and "no column" not in reasons(answer)


@pytest.mark.parametrize("name", ["platform", "amount"])
def test_an_example_for_a_question_can_be_sent(stock, name):
    service = changed(stock, without(name))
    examples = find(service, "revenue by platform").get("follow_ups", [])
    sent = [QueryRequest.model_validate(item["arguments"]) for item in examples]
    assert all(codes(service.query_metrics(item).content) == [] for item in sent)


@pytest.mark.parametrize(
    "rule",
    [
        where("eq", "high"),
        where("gt", "null"),
        where("gt", "a", on="s"),
    ],
)
def test_a_saved_request_whose_filter_does_not_fit_is_refused(rule):
    saved = verified("saved", request={"metrics": ["n"], "filters": [rule]})
    columns = {"x": "INT", "s": "STRING"}
    _, service = small([{"x": 1, "s": "a"}], columns, verified_queries=[saved])
    assert codes(run(service, "saved")) == ["STALE_MODEL"]


def test_a_saved_request_by_the_hour_does_not_fit_a_column_of_days():
    saved = verified("saved", request={"metrics": ["n"], "time": {"grain": "hour"}})
    daily = verified("daily", request={"metrics": ["n"], "time": {"grain": "day"}})
    model = events_model(verified_queries=[saved, daily])
    model["dataset"] = {"table": "events", "time": {"column": "day", "zone": "UTC"}}
    model["metrics"].append({"id": "n", "measure": "all_events", "description": "All."})
    service = serve(events_pinot(), model)
    answer = run(service, "saved", dataset="events")
    assert codes(answer) == ["STALE_MODEL"]
    assert "whole days, and it asks for hour" in reasons(answer)
    week = {"range": {"last": 7, "unit": "day"}}
    assert run(service, "daily", dataset="events", time=week)["status"] == "complete"


# Conditions.


def written(value, data_type):
    """Write a value as a caller would."""
    if value is None:
        return "null"
    if data_type == "TIMESTAMP":
        return (EPOCH + timedelta(milliseconds=value)).isoformat()
    return value


def questions(chance, data_type, tells):
    """Choose values for every operator, also a missing one alone and with others."""
    values = list(dict.fromkeys(v for v in HELD[data_type] if v is not None))
    for op, several in product(("eq", "ne", "in", "not_in"), (1, 2)):
        yield op, chance.sample(values, several)
        if tells:
            yield op, [None, *chance.sample(values, several - 1)]
    if data_type not in ("STRING", "BOOLEAN"):
        for op in RANGES:
            yield from ((op, [value]) for value in chance.sample(values, 2))


@pytest.mark.parametrize(
    ("kind", "data_type", "default", "nulls"),
    CASES,
)
def test_a_filter_finds_what_python_finds(kind, data_type, default, nulls):
    pinot, service = one_column(kind, data_type, default, nulls)
    stored = stored_default(kind, data_type, default)
    tells = nulls or stored == MARKERS.get(data_type)
    held = [stored if row is None and not tells else row for row in HELD[data_type]]
    chance = random.Random(5)  # noqa: S311
    for op, values in questions(chance, data_type, tells):
        if op in RANGES:
            wanted = [v is not None and RANGES[op](v, values[0]) for v in held]
        else:
            wanted = [(value in values) == (op in ("eq", "in")) for value in held]
        found = count(service, op, *(written(value, data_type) for value in values))
        assert found == sum(wanted), (op, values, pinot.queries[-1].sql)


@pytest.mark.parametrize(
    ("kind", "data_type", "default", "nulls"),
    CASES,
)
def test_the_request_in_an_answer_is_read_as_the_same_filter(
    kind, data_type, default, nulls
):
    pinot, service = one_column(kind, data_type, default, nulls)
    tells = nulls or stored_default(kind, data_type, default) == MARKERS.get(data_type)
    chance = random.Random(6)  # noqa: S311
    for op, values in questions(chance, data_type, tells):
        asked = where(op, *(written(value, data_type) for value in values))
        first = ask(service, filters=[asked])
        sql = pinot.queries[-1].sql
        again = ask(service, **first["request"])
        assert pinot.queries[-1].sql == sql
        assert (again["rows"], again["request"]) == (first["rows"], first["request"])


def test_rows_have_to_pass_every_filter():
    rows = [{"x": x, "g": g} for x, g in product((True, False, None), "ab")]
    rules = [where("in", True, "null"), where("eq", "a", on="g")]
    both = {"id": "both", "aggregation": "count", "filters": rules}
    _, service = small(rows, {"x": "BOOLEAN", "g": "STRING"}, measures=[both])
    assert ask(service, "both")["rows"] == [[2]]
    assert ask(service, filters=rules)["rows"] == [[2]]


@pytest.mark.parametrize(
    ("data_type", "text", "literal"),
    [
        ("INT", "+7", "7"),
        ("INT", "7.0", "7"),
        ("INT", 2_147_483_647, "2147483647"),
        ("LONG", "9007199254740993", "9007199254740993"),
        ("LONG", 9_007_199_254_740_993, "9007199254740993"),
        ("LONG", "-9223372036854775807", "-9223372036854775807"),
        ("FLOAT", "0.1", "0.1"),
        ("DOUBLE", "1e3", "1000.0"),
        ("DOUBLE", "-1.5E-7", "-1.5e-07"),
        ("DOUBLE", "3", "3.0"),
        # Pinot reads a plain number as a LONG or a DOUBLE, and a text as it is.
        ("BIG_DECIMAL", "12345678901234567890.123", "'12345678901234567890.123'"),
        ("BIG_DECIMAL", "1e3", "1000"),
        ("BIG_DECIMAL", "0.10", "'0.10'"),
        ("BIG_DECIMAL", "9007199254740993.0", "9007199254740993"),
        ("BIG_DECIMAL", "-9223372036854775807", "-9223372036854775807"),
        ("BIG_DECIMAL", "9223372036854775808", "'9223372036854775808'"),
        ("BOOLEAN", "TRUE", "true"),
        ("BOOLEAN", True, "true"),
        ("BOOLEAN", 1, "true"),
        ("BOOLEAN", 0, "false"),
        ("TIMESTAMP", "2026-10-26", "1792972800000"),
        ("TIMESTAMP", "2026-10-26 00:00", "1792972800000"),
        ("TIMESTAMP", "2026-10-26T00:00:00.001Z", "1792972800001"),
        ("TIMESTAMP", "2026-10-25T20:00:00-04:00", "1792972800000"),
    ],
)
def test_a_value_is_written_in_the_type_of_its_column(data_type, text, literal):
    service = defined(table("t", {"x": data_type}, nulls=False), small_model(["x"]))
    assert f'WHERE "x" = {literal}\n' in plan(service, filters=[where("eq", text)])


@pytest.mark.parametrize(
    ("data_type", "text"),
    [
        ("INT", "2147483648"),
        ("INT", "7.5"),
        ("INT", "seven"),
        ("INT", "7 OR 1=1"),
        ("LONG", "9223372036854775808"),
        ("LONG", "0x10"),
        ("DOUBLE", "nan"),
        ("DOUBLE", "1,5"),
        ("BIG_DECIMAL", "Infinity"),
        ("BOOLEAN", "yes"),
        ("BOOLEAN", 2),
        ("TIMESTAMP", "yesterday"),
        ("TIMESTAMP", "2026-02-30"),
        ("TIMESTAMP", 1_792_972_800_000),
        ("DOUBLE", "-1e400"),
    ],
)
def test_a_value_that_does_not_fit_its_type_is_refused(data_type, text):
    service = defined(table("t", {"x": data_type}), small_model(["x"]))
    for op in ["eq"] if data_type == "BOOLEAN" else ["eq", "gte"]:
        answer = ask(service, filters=[where(op, text)], dry_run=True)
        assert codes(answer) == ["PARAMETER_INVALID"]
        assert str(text) in reasons(answer)


@pytest.mark.parametrize(
    ("data_type", "values", "said"),
    [
        ("INT", ["1", "2"], "one value"),
        ("INT", ["null"], "null"),
        ("STRING", ["a"], "needs a number or a time"),
        ("BOOLEAN", ["true"], "needs a number or a time"),
    ],
)
@pytest.mark.parametrize("op", RANGES)
def test_a_range_needs_one_number_or_time(op, data_type, values, said):
    service = defined(table("t", {"x": data_type}), small_model(["x"]))
    answer = ask(service, filters=[where(op, *values)])
    assert codes(answer) == ["PARAMETER_INVALID"] and said in reasons(answer)


@pytest.mark.parametrize("op", RANGES)
def test_a_model_range_needs_one_value_even_after_expanding_an_alias(op):
    dimension = {"id": "x", "column": "x", "value_aliases": {"band": [10, 20]}}
    filters = [where(op, "band")]
    measure = {"id": "some", "aggregation": "count", "filters": filters}
    _, service = small(
        [{"x": 15}], {"x": "INT"}, measures=[measure], dimensions=[dimension]
    )
    answer = ask(service, "some")
    assert codes(answer) == ["STALE_MODEL"]
    assert f"{op} takes one value" in reasons(answer)


@pytest.mark.parametrize("value", ["launch", "2026-10-26T04:00:00Z"])
def test_timestamp_values_and_aliases_use_the_dataset_zone(value):
    day = "2026-10-26"
    time = {"column": "x", "zone": "America/New_York", "range_required": False}
    model = small_model(["x"], dataset={"table": "t", "time": time})
    model["dimensions"][0].update(values=[day], value_aliases={"launch": day})
    pinot = FakePinot()
    pinot.add(table("t", times={"x": "TIMESTAMP"}), [{"x": ms("2026-10-26T04:00:00")}])
    answer = ask(
        serve(pinot, model), filters=[where("eq", value)], time={"zone": "UTC"}
    )
    assert answer["rows"] == [[1]]
    assert "doesn't list" not in notices(answer)


@pytest.mark.parametrize("last", [2**63 - 1, "9999-12-31T23:59:59Z"])
def test_a_timestamp_outside_the_local_calendar_does_not_break_choices(last):
    time = {"column": "x", "zone": "Asia/Tokyo", "range_required": False}
    model = small_model(["x"], dataset={"table": "t", "time": time})
    model["dimensions"][0].update(values=[last, "2026-10-26"])
    pinot = FakePinot()
    pinot.add(table("t", times={"x": "TIMESTAMP"}), [{"x": ms("2026-10-26")}])
    service = serve(pinot, model)
    answer = ask(service, filters=[where("eq", "2026-10-27")])
    [item] = answer["clarification"]["open_items"]
    choices = [c["value"] for c in item["choices"]]
    assert "2026-10-26T00:00:00+09:00" in choices
    assert (str(last) in choices) == isinstance(last, str)
    for choice in choices:
        assert ask(service, filters=[where("eq", choice)])["status"] == "complete"


def test_timestamp_values_are_shown_and_offered_as_times():
    days = {"launch": "2026-10-26", "relaunch": "2026-10-28"}
    time = {"column": "x", "zone": "America/New_York", "range_required": False}
    model = small_model(["x"], dataset={"table": "t", "time": time})
    model["dimensions"][0].update(values=[*days.values()], value_aliases=days)
    pinot = FakePinot()
    pinot.add(table("t", times={"x": "TIMESTAMP"}), [{"x": ms("2026-10-26T04:00:00")}])
    service = serve(pinot, model)
    answer = ask(service, filters=[where("eq", "launch")])
    assert "'launch' stands for 2026-10-26T00:00:00-04:00." in answer["assumptions"]
    [item] = ask(service, filters=[where("eq", "2026-10-27")])["clarification"][
        "open_items"
    ]
    offered = [choice["value"] for choice in item["choices"]]
    assert offered[0] == "2026-10-26T00:00:00-04:00"
    assert ask(service, filters=[where("eq", offered[0])])["rows"] == [[1]]


@pytest.mark.parametrize("zone", ["America/New_York", "Europe/Berlin", "Asia/Kolkata"])
def test_a_marker_for_no_end_is_a_value_in_every_zone(zone):
    # East of UTC, the first one is in the year 10000, for which Python has no dates.
    day, end, never = "2026-10-26T00:00:00Z", "9999-12-31T23:59:59Z", 2**63 - 1
    time = {"column": "ts", "zone": zone, "range_required": False}
    model = small_model(["x"], dataset={"table": "t", "time": time})
    names = {"open": end, "never": never}
    model["dimensions"][0].update(values=[day, end, never], value_aliases=names)
    pinot = FakePinot()
    held = [ms("2026-10-26"), *[ms("9999-12-31T23:59:59")] * 2, *[never] * 3]
    rows = [{"ts": ms("2026-10-26"), "x": value} for value in held]
    pinot.add(table("t", times={"ts": "TIMESTAMP", "x": "TIMESTAMP"}), rows)
    service = serve(pinot, model)
    assert [count(service, op, end) for op in ("eq", "ne", "lt", "gte")] == [2, 4, 1, 5]
    assert [count(service, "eq", name) for name in names] == [2, 3]
    [item] = ask(service, filters=[where("eq", "2026-10-27")])["clarification"][
        "open_items"
    ]
    # No caller could write the last one as a time.
    times = [choice["value"] for choice in item["choices"]]
    assert [count(service, "eq", text) for text in times] == [1, 2]


@pytest.mark.parametrize(
    ("data_type", "value", "says"),
    [
        ("STRING", 1.1, "1.1 is not a text. Put it in quotes, as it is stored"),
        ("STRING", True, "true is not a text. Put it in quotes, as it is stored"),
        ("BOOLEAN", "yes", "'yes' is not a BOOLEAN value; write true or false"),
    ],
)
def test_a_value_of_a_model_that_does_not_fit_says_what_to_write(
    data_type, value, says
):
    listed = [{"id": "x", "column": "x", "values": [value]}]
    model = small_model(["x"], dimensions=listed)
    answer = ask(defined(table("t", {"x": data_type}), model), dimensions=["x"])
    assert codes(answer) == ["STALE_MODEL"]
    assert says in reasons(answer)


def test_a_value_counts_once_and_no_value_is_an_error():
    service = defined(table("t", {"x": "INT"}), small_model(["x"]))
    assert 'WHERE "x" = 7\n' in plan(service, filters=[where("in", "7", "7.0", 7)])
    with pytest.raises(ValidationError):
        ask(service, filters=[where("in")])


def test_missing_rows_that_nothing_tells_apart_cannot_be_asked_for():
    _, service = small([{"x": 0}, {}], {}, {"x": "INT"}, nulls=False)
    answer = ask(service, filters=[where("eq", "null")])
    assert codes(answer) == ["PARAMETER_INVALID"]
    assert "can't be told from the others" in reasons(answer)


@pytest.mark.parametrize("op", ["eq", "ne"])
def test_a_model_cannot_ask_for_them_either(op):
    spec = {"dataType": "STRING", "defaultNullValue": ""}
    empty = {"id": "empty", "aggregation": "count", "filters": [where(op, "null")]}
    rows = [{"x": "a"}, {"x": "a"}, {}]
    _, service = small(rows, {"x": spec}, nulls=False, measures=[empty])
    assert codes(ask(service, "empty")) == ["STALE_MODEL"]


@pytest.mark.parametrize(
    ("data_type", "asked", "found"),
    [("STRING", "null", 2), ("STRING", "NULL", 3), ("INT", "NULL", 2)],
)
def test_a_model_means_a_text_as_it_is_written(data_type, asked, found):
    held = "NULL" if data_type == "STRING" else 7
    counted = {"id": "some", "aggregation": "count", "filters": [where("eq", asked)]}
    rows = [{"x": held}] * 3 + [{}] * 2
    _, service = small(rows, {"x": data_type}, measures=[counted])
    assert ask(service, "some")["rows"] == [[found]]


def test_a_label_for_the_missing_times_can_be_any_word():
    spec = {"dataType": "TIMESTAMP", "defaultNullValue": ms("2026-10-26")}
    labeled = [{"id": "x", "column": "x", "null_label": "none"}]
    rows = [{"x": ms("2026-10-27")}, {}, {}]
    _, service = small(rows, {"x": spec}, dimensions=labeled)
    assert count(service, "eq", "none") == 2


def test_a_label_that_is_also_a_value_means_one_thing():
    spec = {"dataType": "STRING", "defaultNullValue": "none"}
    labeled = [{"id": "x", "column": "x", "null_label": "none"}]
    rows = [{"x": "none"}, {"x": "none"}, {}, {"x": "a"}]
    _, service = small(rows, {"x": spec}, dimensions=labeled)
    groups = dict(ask(service, dimensions=["x"])["rows"])
    assert groups["none"] == count(service, "eq", "none")


TEXTS = [
    "it's",
    "'",
    "''",
    "'''",
    "3/4'",
    "3/4''",
    "''x''''y'",
    "\\",
    "\\'",
    "100%",
    "a_b",
    "%",
    "two\nlines",
    "\ttab",
    "é",
    "É日本😀",
    '"x"',
    "; DROP TABLE t; --",
    "' OR '1' = '1",
    "/* x */",
    "{{limit}}",
    "$1 ? :x",
    "null'",
    "b' UNION SELECT 1 FROM t --",
]


def texts_in(node):
    """List the texts that a statement compares with, also those joined from parts."""
    if isinstance(node, exp.Like):
        # What Pinot does with two quotes in a row depends on its settings.
        assert "''" not in node.expression.this
        return []
    if isinstance(node, exp.Concat):
        return ["".join(text for part in node.expressions for text in texts_in(part))]
    if isinstance(node, exp.Literal) and node.is_string:
        assert "''" not in node.this
        return [node.this]
    return [text for part in node.iter_expressions() for text in texts_in(part)]


def test_any_text_is_found_and_stays_inside_its_literals():
    pinot, service = small([{"x": text} for text in TEXTS] * 2, {"x": "STRING"})
    for text in TEXTS:
        assert count(service, "eq", text) == 2, text
        [select] = sqlglot.parse(pinot.queries[-1].sql)
        assert texts_in(select) == [text]
    assert count(service, "in", *TEXTS) == 2 * len(TEXTS)
    assert count(service, "not_in", *TEXTS) == 0
    # The lookups before a query look for the same texts, or for patterns of them.
    for query in pinot.queries:
        [select] = sqlglot.parse(query.sql.removeprefix("EXPLAIN PLAN FOR "))
        assert {*texts_in(select)} <= {*TEXTS}


def test_large_whole_numbers_keep_all_digits():
    big = 2**60 + 1
    rows = [{"x": big}, {"x": big + 2}, {"x": big + 2}, {}]
    _, service = small(rows, {"x": "LONG"})
    assert count(service, "eq", big) == 1
    assert count(service, "gt", str(big)) == 2
    assert ask(service, dimensions=["x"])["rows"] == [
        [None, 1],
        [big, 1],
        [big + 2, 2],
    ]


@pytest.mark.parametrize("op", ["eq", "ne", *RANGES])
def test_a_decimal_is_compared_with_all_of_its_digits(op):
    numbers = [
        "123456789.123456789",
        "123456789.1234567",
        "18446744073709551617",
        "100000000000000000000",
        "-9223372036854775809",
        "0.1",
        "1",
    ]
    _, service = small([{"x": number} for number in numbers], {"x": "BIG_DECIMAL"})
    compare = {**RANGES, "eq": operator.eq, "ne": operator.ne}[op]
    for number in numbers:
        bound = Decimal(number)
        wanted = sum(compare(Decimal(other), bound) for other in numbers)
        assert count(service, op, number) == wanted, number


@pytest.mark.parametrize(
    ("data_type", "aggregation"),
    [("LONG", "min"), ("LONG", "max"), ("BIG_DECIMAL", "sum")],
)
def test_a_large_number_is_exact_or_has_a_notice(data_type, aggregation):
    # Pinot returns all three as DOUBLE.
    large, measures = 2**60 + 1, [measured(aggregation)]
    _, service = small([{"x": large}], {}, {"x": data_type}, measures=measures)
    answer = ask(service, aggregation)
    assert answer["rows"] == [[large]] or "exact" in notices(answer)


@pytest.mark.parametrize("nulls", [True, False])
def test_infinity_is_a_value_like_any_other(nulls):
    # Only the smallest number stands for a missing value.
    rows = [{"x": math.inf}] * 3 + [{"x": 1.5}] * 2 + [{}] * 4
    labeled = [{"id": "x", "column": "x", "null_label": "none", "lookup": True}]
    _, service = small(rows, {"x": "DOUBLE"}, nulls=nulls, dimensions=labeled)
    everything = [["none", 4], [1.5, 2], ["Infinity", 3]]
    assert ask(service, dimensions=["x"])["rows"] == everything
    down = {
        "order_by": [{"dimension": "x", "direction": "desc"}],
        "having": [{"metric": "n", "op": "gt", "value": 0}],
    }
    assert ask(service, dimensions=["x"], **down)["rows"] == everything[::-1]
    assert look(service, "x")["rows"] == [["none", 4], ["Infinity", 3], [1.5, 2]]
    assert count(service, "eq", "Infinity") == 3
    assert count(service, "eq", "none") == 4


def test_a_text_that_looks_like_infinity_is_a_text():
    rows = [{"x": "-Infinity"}] * 3 + [{"x": "a"}] * 2 + [{}] * 4
    listed = [{"id": "x", "column": "x", "lookup": True}]
    _, service = small(rows, {"x": "STRING"}, dimensions=listed)
    assert look(service, "x")["rows"] == [[None, 4], ["-Infinity", 3], ["a", 2]]


def test_decimals_are_sorted_as_numbers():
    numbers = [9, 80.5, 700]
    _, service = small([{"x": n} for n in numbers], {}, {"x": "BIG_DECIMAL"})
    order = [{"metric": "n", "direction": "desc"}, {"dimension": "x"}]
    answer = ask(service, dimensions=["x"], order_by=order)
    assert [float(value) for value, _ in answer["rows"]] == numbers


def test_a_decimal_without_a_dictionary_can_be_a_dimension():
    _, service = small([{"x": x} for x in (1.5, 2.5, 2.5)], {"x": "BIG_DECIMAL"})
    assert ask(service, dimensions=["x"])["rows"] == [["1.5", 1], ["2.5", 2]]


def test_a_decimal_is_looked_up_as_a_number():
    _, service = small([{"x": 0.5}, {"x": 0.5}], {}, {"x": "BIG_DECIMAL"})
    [[*_, rows]] = look(service, "x", "0.50")["rows"]
    assert rows == count(service, "eq", "0.50") == 2


@pytest.mark.parametrize(
    ("data_type", "text"),
    [
        ("DOUBLE", "0.5"),
        ("DOUBLE", "Infinity"),
        ("BIG_DECIMAL", "0.5"),
    ],
)
def test_a_number_that_was_looked_up_can_be_sent_as_json(data_type, text):
    _, service = small([{"x": 0.5}], {}, {"x": data_type})
    assert json.dumps(look(service, "x", text), allow_nan=False)


# Measures.


WEB = where("eq", "web", on="platform")


@pytest.mark.parametrize(
    ("rule", "test"),
    [
        (WEB, lambda row: row["platform"] == "web"),
        (
            where("eq", "mobile", on="platform"),
            lambda row: row["platform"] in ("ios", "android"),
        ),
        (where("ne", "web", on="platform"), lambda row: row["platform"] != "web"),
        (
            where("in", "unknown", "web", on="platform"),
            lambda row: row["platform"] in ("web", None),
        ),
        (
            where("not_in", 1, "2", "null", on="level"),
            lambda row: row["level"] not in (1, 2, None),
        ),
        (
            where("lt", 1, on="level"),
            lambda row: row["level"] is not None and row["level"] < 1,
        ),
        (where("eq", "US", on="country"), lambda row: row["country"] == "US"),
    ],
)
def test_a_measure_counts_the_rows_of_its_filter(stock, rule, test):
    model = events_model()
    model["measures"] += [
        {"id": "some", "aggregation": "count", "filters": [rule]},
        {"id": "both", "aggregation": "count", "filters": [rule, WEB]},
        measured("avg", id="mean", column="level", filters=[rule]),
    ]
    model["metrics"] += [
        {"id": name, "measure": name, "description": "A number."}
        for name in ("some", "both", "mean")
    ]
    service = serve(stock, model)
    [row] = ask(service, "some", "both", "mean", **ON_EVENTS)["rows"]
    some = [event for event in EVENTS if test(event)]
    levels = [event["level"] for event in some if event["level"] is not None]
    web = [event for event in some if event["platform"] == "web"]
    mean = sum(levels) / len(levels)
    assert row == [len(some), len(web), pytest.approx(mean)]


def test_metrics_that_share_measures_and_filters_ask_for_each_only_once(stock):
    model = events_model()
    web_time = measured("avg", id="web_time", column="duration_ms", filters=[WEB, WEB])
    model["measures"] += [
        {"id": "web_too", "aggregation": "count", "filters": [WEB]},
        web_time,
    ]
    model["metrics"] += [
        {"id": name, "measure": name, "description": "Only the web."}
        for name in ("web_too", "web_time")
    ]
    answer = ask(
        serve(stock, model),
        *("web_too", "web_share", "web_time", "avg_duration", "event_count"),
        **ON_EVENTS,
    )
    web = [row for row in EVENTS if row["platform"] == "web"]
    held = [[row["duration_ms"] for row in rows] for rows in (web, EVENTS)]
    known = [[value for value in some if value is not None] for some in held]
    means = [sum(values) / len(values) for values in known]
    wanted = [len(web), len(web) / len(EVENTS), *means, len(EVENTS)]
    assert answer["rows"] == [pytest.approx(wanted)]
    items = sqlglot.parse_one(answer["provenance"]["sql"]).expressions
    is_web, is_known = "\"platform\" = 'web'", 'NOT "duration_ms" IS NULL'
    assert sorted(item.unalias().sql() for item in items) == [
        "COUNT(*)",
        f"COUNT(*) FILTER(WHERE {is_web} AND {is_known})",
        f"COUNT(*) FILTER(WHERE {is_web})",
        f"COUNT(*) FILTER(WHERE {is_known})",
        f'SUM("duration_ms") FILTER(WHERE {is_web} AND {is_known})',
        f'SUM("duration_ms") FILTER(WHERE {is_known})',
    ]


def test_every_answer_leaves_out_what_the_dataset_leaves_out(stock):
    by_platform = verified(
        "by_platform",
        sql='SELECT "platform" AS "platform", COUNT(*) AS "n" FROM "events" '
        "WHERE {{default_filters}} AND {{time_range}} "
        'GROUP BY "platform" ORDER BY "platform" LIMIT {{limit}}',
    )
    model = events_model(verified_queries=[by_platform])
    ranked = where("ne", "null", on="level") | {"id": "ranked", "text": "With a level."}
    model["dataset"]["default_filters"] += [ranked]
    service = serve(stock, model)
    rows = [row for row in EVENTS if row["level"] is not None]
    wanted = Counter(row["platform"] or "unknown" for row in rows)

    split = ask(service, "event_count", dimensions=["platform"], **ON_EVENTS)
    same = {"dataset": "events", "time": DAYS}
    listed = look(service, "platform", **same)
    for answer in (split, listed, run(service, "by_platform", **same)):
        assert dict(answer["rows"]) == wanted
        assert answer["always_applied"] == ["Bots are left out.", "With a level."]
    [[*_, rows]] = look(service, "platform", "web", **same)["rows"]
    assert rows == wanted["web"]


def test_nobody_can_ask_for_a_hidden_dimension(stock):
    service = serve(stock)
    bots = [where("eq", True, on="is_bot")]
    answers = [
        ask(service, "event_count", dimensions=["is_bot"], **ON_EVENTS),
        ask(service, "event_count", filters=bots, **ON_EVENTS),
        look(service, "is_bot", dataset="events"),
    ]
    for answer in answers:
        assert codes(answer) == ["DIMENSION_NOT_MODELED"]
    assert "is_bot" not in json.dumps([describe(service), find(service, "is_bot")])


def test_a_filter_keeps_out_missing_values_only_once(stock):
    known = where("ne", "null", on="level")
    model = events_model()
    model["measures"] += [measured("avg", id="mean", column="level", filters=[known])]
    model["metrics"] += [{"id": "mean", "measure": "mean", "description": "A number."}]
    answer = ask(serve(stock, model), "mean", **ON_EVENTS)
    levels = [row["level"] for row in EVENTS if row["level"] is not None]
    assert answer["rows"] == [[pytest.approx(sum(levels) / len(levels))]]
    items = sqlglot.parse_one(answer["provenance"]["sql"]).expressions
    rules = [item.find(exp.Filter).expression.this.sql() for item in items[:2]]
    assert rules == ['"level" <> -2147483648'] * 2


@pytest.mark.parametrize(
    ("measure", "call"),
    [
        (measured("distinct_count_hll"), 'DISTINCTCOUNTHLL("x", 12)'),
        (measured("distinct_count_hll", log2m=14), 'DISTINCTCOUNTHLL("x", 14)'),
        (measured("percentile_tdigest"), 'PERCENTILETDIGEST("x", 50, 100)'),
        (
            measured("percentile_tdigest", percentile=99.9, compression=250),
            'PERCENTILETDIGEST("x", 99.9, 250)',
        ),
        (
            measured("percentile_tdigest", percentile=99.99995),
            'PERCENTILETDIGEST("x", 99.99995, 100)',
        ),
    ],
)
def test_an_estimate_is_as_precise_as_the_model_says(measure, call):
    service = defined(table("t", {"x": "INT"}), small_model(["x"], [measure]))
    assert f"{call} FILTER (WHERE" in plan(service, measure["id"])


def test_columns_can_have_any_name():
    rows = [{"Group By": "a", "order": 1}, {"Group By": "a"}, {"Group By": "b"}]
    _, service = small(
        *(rows, {"Group By": "STRING", "order": "INT"}),
        measures=[measured("avg", column="order")],
        dimensions=[{"id": "kind", "column": "Group By"}],
    )
    not_b = where("ne", "b", on="kind")
    answer = ask(service, "avg", "n", dimensions=["kind"], filters=[not_b])
    assert answer["rows"] == [["a", 1, 2]]


def test_no_output_column_is_named_like_another_column():
    # Pinot takes a name in GROUP BY for the output column, if there is one.
    rows = [{"a": "x", "b": "y", "n": 1, "top": 7}, {"a": "x", "b": "z", "n": 2}]
    swapped = [{"id": "b", "column": "a"}, {"id": "a", "column": "b"}]
    _, service = small(
        *(rows, {"a": "STRING", "b": "STRING"}, {"n": "INT", "top": "INT"}),
        measures=[measured("max", id="top", column="n")],
        dimensions=[*swapped, {"id": "a_2", "column": "b"}],
    )
    answer = ask(service, "top", "n", dimensions=["a", "b", "a_2"])
    assert answer["rows"] == [["y", "x", "y", 1, 1], ["z", "x", "z", 2, 1]]
    names = sqlglot.parse_one(answer["provenance"]["sql"]).named_selects
    assert len({*names, "a", "b", "n", "top"}) == len(names) + 4


# Columns with several values per row, which the stand-in can't have.


def tagged(data_type, rows, *measures, **more):
    """Serve a table whose rows have several tags, and set the rows of its answers."""
    definition = table("t", {"tag": data_type})
    [spec] = definition["schema"]["dimensionFieldSpecs"]
    spec["singleValueField"] = False
    pinot, service = small([], {"tag": data_type}, measures=measures, **more)
    pinot.definitions["t"] = definition

    def answer(sql, payload):
        if "GROUP BY" in sql and "EXPLAIN" not in sql:
            payload["resultTable"]["rows"] = rows

    pinot.tamper = answer
    return service


@pytest.mark.parametrize(
    ("op", "values", "condition"),
    [
        # Pinot looks for a row with one of the values, or with none of them.
        ("eq", ["a"], "\"tag\" = 'a'"),
        ("in", ["a", "null"], "\"tag\" IN ('a', 'null')"),
        ("ne", ["a"], "\"tag\" <> 'a'"),
        ("not_in", ["a", "b"], "\"tag\" NOT IN ('a', 'b')"),
        ("not_in", ["null"], "\"tag\" <> 'null'"),
    ],
)
def test_a_filter_on_several_values_leaves_the_rest_to_pinot(op, values, condition):
    rule = where(op, *values, on="tag")
    tags = {"id": "tag", "column": "tag", "values": ["a", "b"]}
    some = {"id": "some", "aggregation": "count", "filters": [rule]}
    service = tagged("STRING", [], some, dimensions=[tags])
    sql = plan(service, "n", "some", filters=[rule])
    assert f"COUNT(*) FILTER (WHERE {condition})" in sql
    assert f"\nWHERE {condition}\n" in sql


def test_a_filter_on_several_values_also_picks_the_groups():
    tags = {"id": "tag", "column": "tag", "values": ["a", "b", "c"]}
    service = tagged("STRING", [["a", 3], ["b", 2], ["null", 1]], dimensions=[tags])
    everything = ask(service, dimensions=["tag"])
    assert everything["rows"] == [["a", 3], ["b", 2], [None, 1]]
    assert "several values of tag" in notices(everything)
    assert "twice for a value that it has twice" in notices(everything)
    rule = where("in", "a", "null", on="tag")
    some = ask(service, dimensions=["tag"], filters=[rule])
    assert some["rows"] == [["a", 3], [None, 1]]


def test_a_filter_on_infinity_also_picks_its_group():
    groups = [["-Infinity", 4], [1.5, 2], ["Infinity", 3]]
    service = tagged("DOUBLE", groups)
    for asked, rows in (("Infinity", 3), ("null", 4)):
        wanted = [where("in", asked, on="tag")]
        answer = ask(service, dimensions=["tag"], filters=wanted)
        shown = None if asked == "null" else asked
        assert answer["rows"] == [[shown, rows]]


def test_a_range_on_several_values_also_picks_the_groups():
    service = tagged("INT", [[2, 1], [5, 3], [9, 2]])
    answer = ask(service, dimensions=["tag"], filters=[where("gte", 5, on="tag")])
    assert answer["rows"] == [[5, 3], [9, 2]]


@pytest.mark.parametrize(
    ("ops", "dimensions", "is_said"),
    [
        (["gte", "lt"], [], True),
        (["gt", "lte"], [], True),
        (["gt", "gte"], [], False),
        (["eq", "lte"], [], False),
        # Of its groups, only those between the bounds are shown.
        (["gte", "lte"], ["tag"], False),
    ],
)
def test_two_bounds_can_be_met_by_two_values_of_a_row(ops, dimensions, is_said):
    asked = {
        "dimensions": dimensions,
        "filters": [where(op, 5, on="tag") for op in ops],
    }
    answer = ask(tagged("INT", [[5, 3]]), **asked)
    assert ("without a value in between" in notices(answer)) == is_said
    _, service = small([{"tag": 5}], {"tag": "INT"})
    assert "in between" not in notices(ask(service, **asked))


def test_a_measure_needs_one_value_per_row():
    service = tagged("INT", [], measured("max", column="tag"))
    answer = ask(service, "max")
    assert codes(answer) == ["STALE_MODEL"]
    assert "several values per row" in reasons(answer)


# SQL that people write next to the model.


CHECKED = {"policy": {"read_query": "check"}}


def statement(call, condition="", name="t"):
    """Write SQL as people do."""
    rules = ["WHERE", condition] if condition else []
    return " ".join(["SELECT", call, "FROM", name, *rules])


@pytest.fixture(scope="module")
def careful():
    """Serve a model that has SQL on its table checked."""
    columns = {"x": "INT", "s": "STRING", "score": "DOUBLE", "other": "INT"}
    measures = [
        measured("avg"),
        measured("distinct_count", id="names", column="s"),
        measured("max", id="best", column="score"),
        measured("avg", id="late", column="delay", missing="skip"),
        measured("sum", id="costs", column="cost"),
        measured("avg", id="stocks", column="stock", missing="keep"),
    ]
    metrics = {"delay": "INT", "cost": "LONG", "stock": "INT"}
    return small([], columns, metrics, nulls=False, measures=measures, **CHECKED)[1]


@pytest.mark.parametrize(
    "call",
    [
        'AVG("x")',
        'SUM("x")',
        'MIN("x")',
        'avg("X")',
        'AVG("delay")',
        'AVG("score")',
        'COUNT("x")',
        'COUNT(DISTINCT "s")',
        'PERCENTILETDIGEST("x", 95)',
        'PERCENTILE_EST("delay", 50)',
        'MINMAXRANGE("x")',
        'AVG("x" + 1)',
        'SUM("delay" + 1)',
        'SUM("cost" * "x")',
        'AVG("x") FILTER (WHERE "x" < 5)',
        'AVG("x") FILTER (WHERE "x" IN (5, 0 - 2147483648))',
        'DISTINCTCOUNT("x")',
        'DISTINCTCOUNTHLL("s")',
        'STDDEV_POP("x")',
        'MODE("x")',
        'AVG("other")',
        # Any text before "null" is less than that.
        'MAXSTRING("s")',
        'EXPR_MAX("x", "s")',
    ],
)
def test_sql_that_takes_a_stored_default_for_a_value_comes_back(careful, call):
    found = " ".join(careful.objections(statement(call)))
    assert "would also take rows without a value" in found
    assert "query_metrics with dataset t" in found


@pytest.mark.parametrize("clause", ['HAVING AVG("x") > 5', 'ORDER BY AVG("x") DESC'])
def test_an_average_comes_back_from_every_clause(careful, clause):
    sql = f'{statement("COUNT(*)")} GROUP BY "s" {clause}'
    assert "would also take rows without a value" in " ".join(careful.objections(sql))


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT COUNT(*) FROM t",
        'SELECT SUM("cost") FROM t',
        'SELECT MAX("score") FROM t',
        'SELECT AVG("stock") FROM t',
        'SELECT "s", COUNT(*) FROM t GROUP BY "s"',
        'SELECT AVG("x") FROM t WHERE "x" <> -2147483648',
        'SELECT AVG("x") FROM t WHERE "X" > -5 AND "s" = \'a\'',
        'SELECT AVG("x") FILTER (WHERE "x" BETWEEN 0 AND 9) FROM t',
        'SELECT AVG("delay") FROM t WHERE NOT "delay" <= 0',
        'SELECT COUNT(*) FROM t WHERE "x" = -2147483648',
        'SELECT COUNT(*) FROM t WHERE "x" IS NULL OR "x" = -2147483648',
        'SELECT AVG(CASE WHEN "x" > 0 THEN "x" ELSE 0 END) FROM t',
        # Nobody can judge these.
        'SELECT COUNT(*) FROM t WHERE "x" > "other"',
        "SELECT COUNT(*) FROM t WHERE \"x\" < 'a'",
        'SELECT AVG("x") FROM another',
        "SELECT AVG(",
    ],
)
def test_other_sql_runs(careful, sql):
    assert careful.objections(sql) == []


def test_the_check_goes_by_null_vectors_if_the_default_is_no_number():
    average = [measured("avg")]
    _, service = small([], {}, {"x": NOT_A_NUMBER}, measures=average, **CHECKED)
    [found, _] = service.objections(statement('AVG("x")', '"x" > 5'))
    assert found.endswith('Add the condition "x" IS NOT NULL.')
    known = '"x" > 5 AND "x" IS NOT NULL'
    assert service.objections(statement('AVG("x")', known)) == []


@pytest.mark.parametrize(("missing", "objected"), [("keep", False), (None, True)])
def test_a_sum_does_not_decide_which_rows_another_number_has(missing, objected):
    measures = [measured("avg", missing=missing), measured("sum")]
    _, service = small([], {}, {"x": "INT"}, measures=measures, **CHECKED)
    assert bool(service.objections(statement('AVG("x")'))) == objected


@pytest.mark.parametrize(("default", "objected"), [(0, False), (7, True)])
def test_a_sum_that_takes_a_default_comes_back_if_that_changes_it(default, objected):
    measures = [measured("avg", missing="keep"), measured("sum")]
    columns = {"x": {"dataType": "INT", "defaultNullValue": default}}
    _, service = small([], {}, columns, measures=measures, **CHECKED)
    assert bool(service.objections(statement('SUM("x")'))) == objected


@pytest.mark.parametrize(
    ("condition", "objected"),
    [
        ('"x" < 5', True),
        ('NOT "x" > 5', True),
        ('5 > "x"', True),
        ('"delay" >= 0', True),
        ("\"s\" >= 'a'", True),
        ('"x" < 5 OR "s" = \'a\'', True),
        ('"other" > 1 AND "x" < 5', True),
        ("\"x\" < '5'", True),
        ('"x" < 5 AND "x" <> -2147483648', False),
        ('"x" BETWEEN -9 AND 5', False),
        ('"delay" > 0', False),
        ("\"s\" = 'null'", False),
        # Whoever names the default means the rows that have it.
        ('"x" IN (5, -2147483648) OR "x" > 9', False),
    ],
)
def test_a_condition_that_lets_missing_rows_in_comes_back(careful, condition, objected):
    found = " ".join(careful.objections(statement("COUNT(*)", condition)))
    assert ("would also let rows without a value in" in found) == objected
    assert bool(found) == objected


@pytest.mark.parametrize(
    "column",
    [
        "x",
        "s",
        "delay",
        "score",
    ],
)
def test_following_the_advice_is_enough(careful, column):
    call = f'COUNT(DISTINCT "{column}")'
    [advice, _] = careful.objections(statement(call))
    condition = re.search(r"Add the condition (.+)\.$", advice)[1]
    assert careful.objections(statement(call, condition)) == []


def a_condition(chance, column, literals, depth=0):
    """Make up a condition on one column, and sometimes on another one."""

    def another():
        return a_condition(chance, column, literals, depth + 1)

    forms = [
        lambda: f'"{column}" {chance.choice(["=", "<>", "<", "<=", ">", ">="])} {one}',
        lambda: f'{one} {chance.choice(["=", "<", ">="])} "{column}"',
        lambda: f'"{column}" {maybe}BETWEEN {one} AND {two}',
        lambda: f'"{column}" {maybe}IN ({one}, {two})',
        lambda: f'"{column}" IS {maybe}NULL',
        lambda: f'"other" = {chance.randrange(100)}',
    ]
    if depth < 2:
        forms += [
            lambda: f"NOT ({another()})",
            lambda: f"({another()} AND {another()})",
            lambda: f"({another()} OR {another()})",
        ]
    one, two = chance.choice(literals), chance.choice(literals)
    maybe = chance.choice(["", "NOT "])
    return chance.choice(forms)()


def results(condition, column, default, is_null):
    """Tell whether a missing row passes, for each thing that the other column holds."""
    for name, empty in (("IS NOT NULL", not is_null), ("IS NULL", is_null)):
        condition = condition.replace(f'"{column}" {name}', str(int(empty)))
    others = re.findall(r'"other" = \d+', condition)
    with closing(sqlite3.connect(":memory:")) as row:
        for truths in product("01", repeat=len(others)):
            known = iter(truths)
            fixed = re.sub(r'"other" = \d+', lambda _, k=known: next(k), condition)
            sql = f'SELECT {fixed} FROM (SELECT ? AS "{column}")'  # noqa: S608
            yield row.execute(sql, [default]).fetchone()[0]


@pytest.mark.parametrize("nulls", [True, False])
@pytest.mark.parametrize(
    ("column", "data_type", "default", "missing", "literals"),
    [
        ("x", "INT", -(2**31), None, ["-2147483648", "-5", "0", "7"]),
        ("delay", "INT", 0, "skip", ["-3", "0", "4"]),
        ("s", "STRING", "null", None, ["'null'", "'a'", "''", "'zz'"]),
        ("flag", "BOOLEAN", False, "skip", ["true", "false"]),
    ],
)
def test_sql_comes_back_only_if_a_missing_row_can_count(
    column, data_type, default, missing, literals, nulls
):
    measure = measured("distinct_count", column=column, missing=missing)
    columns, metrics = {"other": "INT"}, {}
    (metrics if column == "delay" else columns)[column] = data_type
    _, service = small([], columns, metrics, nulls, measures=[measure], **CHECKED)
    literal = r"(?:-?\d+|'\w*'|true|false)"
    # These only tell whether there is a value, because none is less than this one.
    a_test = r'"x" (?:>|<=) -2147483648|-2147483648 (?:<|>=) "x"'
    a_range = re.compile(
        rf"(?!{a_test})"
        rf'(?:"{column}" (?:[<>]=?|(?:NOT )?BETWEEN {literal} AND) {literal}'
        rf'|(?<![-\d]){literal} (?:<|>=) "{column}")'
    )
    chance = random.Random(3)  # noqa: S311
    for _ in range(60):
        condition = a_condition(chance, column, literals)
        passes = [*results(condition, column, default, nulls)]
        found = service.objections(statement(f'COUNT(DISTINCT "{column}")', condition))
        assert any("also take" in item for item in found) == any(passes), condition
        # Whoever asks for a range doesn't say what a missing value is.
        meant = results(a_range.sub("NULL", condition), column, default, is_null=True)
        wrong = {(1, 0), (1, None), (0, 1)} & {*zip(passes, meant, strict=True)}
        found = service.objections(statement("COUNT(*)", condition))
        assert bool(found) == bool(wrong), condition


def test_a_text_that_the_server_joins_from_parts_is_read_as_one(careful):
    condition = f'"s" = {literal("a ''big'' one", "STRING")}'
    assert "CONCAT(" in condition
    assert careful.objections(statement('COUNT(DISTINCT "s")', condition)) == []


@pytest.mark.parametrize(
    "rule",
    [where("eq", 7), where("in", 0, "null"), where("lt", 5), where("gte", -3)],
)
def test_the_sql_of_an_answer_passes_the_check(rule):
    average = [measured("avg")]
    _, service = one_column("dimension", "INT", None, True, measures=average, **CHECKED)
    answer = ask(service, "avg", filters=[rule])
    assert service.objections(answer["provenance"]["sql"]) == []


@pytest.mark.parametrize(
    ("call", "advice"),
    [
        ('COUNT(DISTINCT "user_id")', '"user_id" <> -9223372036854775808'),
        ('COUNT(DISTINCT "user_id") FILTER (WHERE "user_id" > 0)', None),
        ('DISTINCTCOUNT("user_id")', '"user_id" <> -9223372036854775808'),
        ('MIN("level")', '"level" <> -2147483648'),
    ],
)
def test_a_verified_query_never_takes_a_stored_default(stock, call, advice):
    slots = "{{time_range}} AND {{default_filters}} LIMIT {{limit}}"
    query = verified("number", sql=statement(f'{call} AS "number"', slots, "events"))
    service = serve(stock, events_model(verified_queries=[query]))
    answer = run(service, "number", dataset="events", time=DAYS)
    if advice:
        assert codes(answer) == ["STALE_MODEL"] and advice in reasons(answer)
    else:
        users = {row["user_id"] for row in EVENTS} - {None}
        assert answer["rows"] == [[len(users)]]


@pytest.mark.parametrize(
    ("data_type", "stored", "shown"),
    [
        ("BIG_DECIMAL", "123456789.123456789", "123456789.123456789"),
        ("BIG_DECIMAL", "9007199254740993", "9007199254740993"),
        ("DOUBLE", 0.1, 0.1),
        ("DOUBLE", math.inf, "Infinity"),
        ("DOUBLE", None, None),
        ("LONG", 2**63 - 1, 2**63 - 1),
        ("LONG", None, None),
    ],
)
def test_a_verified_query_shows_a_stored_value_as_it_is(data_type, stored, shown):
    query = verified("all", sql='SELECT "x" AS "x" FROM "t" LIMIT {{limit}}')
    rows, columns = [{"x": stored}], {"x": data_type}
    _, service = small(rows, columns, verified_queries=[query])
    assert run(service, "all")["rows"] == [[shown]]
    assert ask(service, dimensions=["x"])["rows"] == [[shown, 1]]


PRICES = ["123456789.123456789", "123456789.1234567", "18446744073709551617", "5.5"]


@pytest.mark.parametrize(
    ("rule", "fits"),
    [
        ('"x" = {{at}}', lambda row, at: row["x"] == at),
        ('(({{at}}) < ("x"))', lambda row, at: at < row["x"]),
        ('"x" IN ({{at}}, 1)', lambda row, at: row["x"] in (at, 1)),
        ('"x" BETWEEN {{at}} AND {{at}}', lambda row, at: row["x"] == at),
        ('"y" >= {{at}}', lambda row, at: row["y"] >= at),
        ('"y" > {{at}} AND "x" > 5', lambda row, at: row["y"] > at and row["x"] > 5),
        ('"x" > 5 AND "y" + 1 > {{at}}', lambda row, at: row["y"] + 1 > at),
    ],
)
def test_a_number_goes_into_sql_as_its_column_needs_it(rule, fits):
    rows = [{"x": Decimal(text), "y": y} for y, text in enumerate(PRICES, 3)]
    sql = f'SELECT COUNT(*) AS "n" FROM "t" WHERE {rule} LIMIT {{{{limit}}}}'  # noqa: S608
    at = {"name": "at", "type": "number", "minimum": 1, "maximum": 1e20}
    query = verified("some", sql=sql, parameters=[at])
    columns = {"x": "BIG_DECIMAL", "y": "INT"}
    _, service = small(rows, columns, verified_queries=[query])
    for text in PRICES:
        answer = run(service, "some", parameters={"at": text})
        assert answer["rows"] == [[sum(fits(row, Decimal(text)) for row in rows)]], text


@pytest.mark.parametrize(
    ("price", "written"),
    [
        ("9007199254740993.0", "9007199254740993"),
        ("123456789.123456789", "'123456789.123456789'"),
    ],
)
def test_a_decimal_comparison_stays_exact_when_a_parameter_is_reused(price, written):
    sql = (
        'SELECT COUNT(*) AS "n" FROM "t" '
        'WHERE "price" = {{at}} AND "amount" >= {{at}} LIMIT {{limit}}'
    )
    at = {"name": "at", "type": "number", "minimum": 1, "maximum": 1e16}
    query = verified("some", sql=sql, parameters=[at])
    rows = [{"price": Decimal(text), "amount": 10**16} for text in (price, "1")]
    columns = {"price": "BIG_DECIMAL", "amount": "LONG"}
    _, service = small(rows, columns, verified_queries=[query])
    answer = run(service, "some", parameters={"at": price})
    assert answer["rows"] == [[1]]
    assert f'"price" = {written} AND' in answer["provenance"]["sql"]


def test_a_decimal_is_a_number_if_it_has_a_scale():
    sql = 'SELECT "x" AS "x" FROM "t" LIMIT {{limit}}'
    query = verified("all", sql=sql, columns=[{"name": "x", "scale": 0.01}])
    rows, columns = [{"x": "1250.5"}], {"x": "BIG_DECIMAL"}
    _, service = small(rows, columns, verified_queries=[query])
    assert run(service, "all")["rows"] == [[12.505]]


@pytest.mark.parametrize(
    ("kind", "aggregation", "call"),
    [
        ("dimension", "max", 'MAX("x")'),
        ("metric", "sum", 'MIN("x")'),
    ],
)
def test_a_verified_query_shows_no_default_for_a_number(kind, aggregation, call):
    columns = {"dimension": {"g": "STRING"}, "metric": {}}
    columns[kind]["x"] = "INT"
    groups = 'GROUP BY "g" ORDER BY "g" LIMIT {{limit}}'
    sql = f'SELECT "g" AS "g", {call} AS "x_of_g" FROM "t" {groups}'  # noqa: S608
    _, service = small(
        *([{"g": "a", "x": 4}, {"g": "b"}], *columns.values()),
        measures=[measured(aggregation)],
        verified_queries=[verified("by_g", sql=sql)],
    )
    answer = run(service, "by_g")
    assert codes(answer) == ["STALE_MODEL"] or answer["rows"] == [["a", 4], ["b", None]]
