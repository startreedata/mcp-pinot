"""Exact distinct counts of a column that the table marks isSegmentPartitioned."""

from contextlib import nullcontext
import json

import pytest
import requests
from semantic_pinot import FakePinot, events, events_model, events_table, serve
from test_agent_answers import GOOD, Client, ask, execution, write

from mcp_pinot.agent_answers import sql_answer
from mcp_pinot.semantic import deadlines
from mcp_pinot.semantic.budget import partitioned_counts
from mcp_pinot.semantic.locks import check_drift, lock_text
from mcp_pinot.semantic.physical import read_table
from mcp_pinot.semantic.request import QueryRequest, VerifiedRequest
from mcp_pinot.semantic.templates import prepare

ROWS = events()
WEEK = {"last": 7, "unit": "day"}
FLAG = [{"name": "user_id", "properties": {"isSegmentPartitioned": "true"}}]
CODE = "EXACTNESS_UNAVAILABLE"
USERS, CITIES = 'AND "user_id" > 0', 'AND "city" IS NOT NULL'


def flagged(flags=FLAG):
    pinot = FakePinot()
    pinot.add(events_table(fieldConfigList=flags), ROWS)
    return pinot


def model(**changes):
    """Add metrics that are exact without being asked, one of them on another column."""
    base = events_model()
    measures = [
        *base["measures"],
        {"id": "cities_exact", "aggregation": "distinct_count", "column": "city"},
    ]
    metrics = [
        *base["metrics"],
        {"id": "people", "measure": "users_exact", "description": "People."},
        {"id": "cities", "measure": "cities_exact", "description": "Cities."},
        {
            "id": "revenue_per_person",
            "expression": "revenue / people",
            "description": "Revenue for each person.",
        },
    ]
    return base | {"measures": measures, "metrics": metrics} | changes


def query(service, metric, agent=False, **more):
    asked = {"dataset": "events", "metrics": [metric], "time": WEEK} | more
    with deadlines.agent_budget() if agent else nullcontext():
        return service.query_metrics(QueryRequest.model_validate(asked)).content


def written(item, where, pinot, agent, *, warm=False):
    """Run a verified query that has one number."""
    lines = [f'SELECT {item} AS "u"', 'FROM "events"']
    lines += ["WHERE {{time_range}} AND {{default_filters}}", where, "LIMIT {{limit}}"]
    saved = {
        "id": "asked",
        "question": "How many are there?",
        "verified": {"by": "growth-data", "at": "2026-10-01"},
        "sql": "\n".join(lines),
    }
    service = serve(pinot, model(verified_queries=[saved]))
    if warm:
        service.session("events")
        pinot.definitions["events"]["offline"]["fieldConfigList"] = FLAG
    request = VerifiedRequest.model_validate(
        {"dataset": "events", "id": "asked", "time": WEEK}
    )
    with deadlines.agent_budget() if agent else nullcontext():
        return service.run_verified_query(request).content


def codes(content):
    return [reason["code"] for reason in content["refusal"]["reasons"]]


def counts_users(pinot):
    return any('DISTINCTCOUNT("user_id")' in query.sql for query in pinot.queries)


# The flag, and the lock.


@pytest.mark.parametrize("part", ["offline", "realtime"])
@pytest.mark.parametrize("value", [True, "true", "TRUE"])
def test_the_flag_counts_in_any_part_of_the_table(part, value):
    definition = events_table(parts=("offline", "realtime"))
    flag = {"name": "user_id", "properties": {"isSegmentPartitioned": value}}
    definition[part]["fieldConfigList"] = [flag]
    columns = read_table("events", definition).columns
    assert [it.name for it in columns.values() if it.segment_partitioned] == ["user_id"]


@pytest.mark.parametrize(
    "flags",
    [
        None,
        [None, "x", {"name": 3, "properties": {"isSegmentPartitioned": "true"}}],
        [{"name": "user_id"}, {"name": "city", "properties": "true"}],
        [{"name": "user_id", "properties": {"isSegmentPartitioned": "false"}}],
        [{"name": "user_id", "properties": {"isSegmentPartitioned": False}}],
    ],
)
def test_anything_but_true_is_no_flag(flags):
    columns = read_table("events", events_table(fieldConfigList=flags)).columns
    assert not any(column.segment_partitioned for column in columns.values())


def test_a_lock_has_the_flag_only_where_it_is_true(tmp_path):
    file = tmp_path / "events.json"
    file.write_text(json.dumps(model()), encoding="utf-8")
    plain, marked = lock_text(file, flagged([])), lock_text(file, flagged())
    assert "segment_partitioned" not in plain
    content = json.loads(marked)
    columns = content["models"][0]["table"]["columns"]
    assert [name for name in columns if "segment_partitioned" in columns[name]] == [
        "user_id"
    ]
    # Without the flag, it is the same lock as before.
    partitioned = columns["user_id"].pop("segment_partitioned")
    assert partitioned is True
    assert content == json.loads(plain)

    lock = tmp_path / "events.lock"
    place = "events (approved): columns.user_id.segment_partitioned"
    lock.write_text(plain, encoding="utf-8")
    assert check_drift(file, lock, flagged([])) == []
    assert [str(it) for it in check_drift(file, lock, flagged())] == [
        f"{place}: was false, is now true"
    ]
    lock.write_text(marked, encoding="utf-8")
    assert check_drift(file, lock, flagged()) == []
    assert [str(it) for it in check_drift(file, lock, flagged([]))] == [
        f"{place}: was true, is now false"
    ]


# Compiled requests.


@pytest.mark.parametrize("agent", [False, True])
@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize(
    ("metric", "more"),
    [
        ("active_users", {"exactness": "exact"}),
        ("people", {}),
        ("people", {"exactness": "exact"}),
        ("revenue_per_person", {}),
    ],
)
def test_a_compiled_exact_count_is_refused(metric, more, dry_run, agent):
    pinot = flagged()
    content = query(serve(pinot, model()), metric, agent, dry_run=dry_run, **more)
    assert codes(content) == [CODE]
    assert "user_id" in content["refusal"]["reasons"][0]["message"]
    assert "rows" not in content and not counts_users(pinot)


@pytest.mark.parametrize("agent", [False, True])
def test_other_compiled_counts_still_run(agent):
    service = serve(flagged(), model())
    estimate = query(service, "active_users", agent)
    assert estimate["status"] == "complete" and estimate["approximation"]
    exact = query(service, "cities", agent, exactness="exact")
    assert exact["status"] == "complete" and "approximation" not in exact
    # Without the flag, the exact variant is there as before.
    plain = query(serve(flagged([]), model()), "active_users", agent, exactness="exact")
    assert plain["status"] == "complete" and "approximation" not in plain


@pytest.mark.parametrize("agent", [False, True])
def test_exact_count_rechecks_partitioning_after_an_ordinary_call(agent):
    pinot = flagged([])
    service = serve(pinot, model())
    assert query(service, "event_count", agent)["status"] == "complete"
    pinot.definitions["events"]["offline"]["fieldConfigList"] = FLAG
    pinot.queries.clear()
    assert codes(query(service, "active_users", agent, exactness="exact")) == [CODE]
    assert not counts_users(pinot)


@pytest.mark.parametrize(
    "error, code",
    [(requests.Timeout, "TIMEOUT"), (requests.ConnectionError, "BROKER_UNAVAILABLE")],
)
def test_exact_count_requires_a_current_definition(error, code):
    pinot = flagged([])
    service = serve(pinot, model())
    assert query(service, "event_count", agent=True)["status"] == "complete"
    pinot.definitions["events"] = error()
    pinot.queries.clear()
    answer = query(service, "people", agent=True)
    assert answer["incomplete"]["code"] == code
    assert "rows" not in answer and not counts_users(pinot)


def test_ordinary_metrics_still_use_cached_metadata(monkeypatch):
    pinot = flagged([])
    service = serve(pinot, model())
    service.session("events")
    monkeypatch.setattr(pinot, "get_table_definition", lambda _: pytest.fail("read"))
    for metric in ("event_count", "active_users"):
        assert query(service, metric, agent=True)["status"] == "complete"


def test_the_look_at_the_broker_uses_a_column_without_the_flag():
    # The plan for a flagged column would hide that the broker estimates the others.
    pinot = flagged()

    def estimate(sql, payload):
        if sql.startswith("EXPLAIN") and 'DISTINCTCOUNT("city")' in sql:
            payload["resultTable"]["rows"].append(["distinctCountSmartHLL(city)", 3, 2])

    pinot.tamper = estimate
    assert query(serve(pinot, model()), "cities")["approximation"]
    assert not counts_users(pinot)


# SQL that an owner wrote.


@pytest.mark.parametrize("agent", [False, True])
def test_verified_sql_rechecks_partitioning_and_refuses_a_forced_rewrite(agent):
    pinot = flagged([])
    assert codes(
        written('DISTINCTCOUNT("user_id")', USERS, pinot, agent, warm=True)
    ) == [CODE]
    assert not pinot.queries
    pinot = flagged([])
    forced = 'SEGMENT_PARTITIONED_DISTINCT_COUNT("user_id")'
    assert codes(written(forced, USERS, pinot, agent)) == [CODE]
    assert not pinot.queries


@pytest.mark.parametrize("agent", [False, True])
@pytest.mark.parametrize(
    "item",
    [
        'DISTINCTCOUNT("user_id")',
        'distinct_count("user_id")',
        'COUNT(DISTINCT "user_id")',
        'SEGMENT_PARTITIONED_DISTINCT_COUNT("user_id")',
    ],
)
def test_verified_sql_with_an_exact_count_is_refused(item, agent):
    pinot = flagged()
    content = written(item, USERS, pinot, agent)
    assert codes(content) == [CODE]
    assert "rows" not in content and not pinot.queries


@pytest.mark.parametrize("agent", [False, True])
@pytest.mark.parametrize(
    ("item", "where"),
    [
        ('DISTINCTCOUNTHLL("user_id", 12)', USERS),
        ('DISTINCTCOUNT("city")', CITIES),
        ('COUNT(DISTINCT "city")', CITIES),
        ('COUNT("user_id") AS "city", DISTINCTCOUNT("city")', f"{CITIES} {USERS}"),
    ],
)
def test_other_verified_counts_still_run(item, where, agent):
    assert written(item, where, flagged(), agent)["status"] == "complete"


@pytest.mark.parametrize(
    ("items", "rest", "names"),
    [
        ('DISTINCTCOUNT(ABS("USER_ID")) AS "u"', "", ["user_id"]),
        ('COUNT(DISTINCT "user_id") FILTER (WHERE "level" > 0) AS u', "", ["user_id"]),
        (
            '"user_id" AS "u", COUNT(*) AS "n"',
            'GROUP BY "user_id" ORDER BY DISTINCTCOUNT("u")',
            ["user_id"],
        ),
        (
            '"user_id" AS "u", COUNT(*) AS "n"',
            'GROUP BY "u" HAVING COUNT(DISTINCT "u") > 0 ORDER BY "u"',
            ["user_id"],
        ),
        (
            '"city" AS "city"',
            'GROUP BY "city" HAVING COUNT(DISTINCT "user_id") > 1 ORDER BY "city"',
            ["user_id"],
        ),
        # The flagged column is only in the condition here.
        ('DISTINCTCOUNT("city") FILTER (WHERE "user_id" > 0) AS "u"', "", []),
        ('DISTINCTCOUNTHLL("user_id", 12) AS "u", COUNT("user_id") AS "n"', "", []),
    ],
)
def test_the_check_finds_a_count_wherever_it_is(items, rest, names):
    sql = "\n".join([f"SELECT {items}", 'FROM "events"', rest, "LIMIT {{limit}}"])
    select = prepare(sql, "events", [], ["limit"]).select
    table = read_table("events", events_table(fieldConfigList=FLAG))
    columns = {name.lower(): column for name, column in table.columns.items()}
    assert partitioned_counts(select, columns) == names


# SQL that a caller wrote.


def governed(item, where):
    return GOOD.replace("SUM(amount)", item).replace(" LIMIT", f" {where} LIMIT")


def test_governed_sql_rechecks_partitioning_after_a_cached_read():
    pinot = flagged([])
    service = serve(pinot, model())
    service.session("events")
    pinot.definitions["events"]["offline"]["fieldConfigList"] = FLAG
    client = Client(pinot, execution([[123]]))
    answer = sql_answer(
        write(governed("COUNT(DISTINCT user_id)", USERS)), client, service
    )
    assert answer["reasons"][0]["code"] == CODE
    assert not client.calls and not pinot.queries


@pytest.mark.parametrize("item", ["COUNT(DISTINCT user_id)", "DISTINCTCOUNT(USER_ID)"])
def test_governed_sql_with_an_exact_count_is_refused(item):
    pinot = flagged()
    answer, client = ask(governed(item, USERS), pinot=pinot)
    assert answer["status"] == "refused" and "rows" not in answer
    assert [reason["code"] for reason in answer["reasons"]] == [CODE]
    assert answer["executed"] is False
    assert not client.calls and not pinot.queries


@pytest.mark.parametrize("item", ["COUNT(DISTINCT city)", "DISTINCTCOUNT(city)"])
def test_other_governed_counts_still_run(item):
    answer, client = ask(governed(item, CITIES), pinot=flagged())
    assert answer["status"] == "complete" and len(client.calls) == 1


def test_governed_count_uses_the_column_even_when_another_output_has_its_name():
    sql = governed("COUNT(user_id) AS city, COUNT(DISTINCT city)", f"{CITIES} {USERS}")
    answer, client = ask(sql, execution([[23, 4]], ["city", "total"]), pinot=flagged())
    assert answer["status"] == "complete" and len(client.calls) == 1
