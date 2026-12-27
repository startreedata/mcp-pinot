"""Verified queries, and the commands that draft, check and try a model."""

from collections import Counter, defaultdict
from copy import copy, deepcopy
from functools import partial
import io
import json
from pathlib import Path
import re
from zoneinfo import ZoneInfo

import httpx
import pytest
import requests
from semantic_pinot import (
    DAY,
    END,
    MINUTE,
    FakePinot,
    events,
    events_model,
    events_pinot,
    events_table,
    floor,
    ms,
    serve,
    table,
)

from mcp_pinot.config import PinotConfig
from mcp_pinot.pinot_client import MalformedAnswerError, PinotClient
from mcp_pinot.semantic import cli
from mcp_pinot.semantic.aggregates import counted_defaults
from mcp_pinot.semantic.checks import check
from mcp_pinot.semantic.draft import draft
from mcp_pinot.semantic.loader import Loaded, load_models
from mcp_pinot.semantic.model import Model
from mcp_pinot.semantic.request import QueryRequest, VerifiedRequest
from mcp_pinot.semantic.service import Service
from mcp_pinot.semantic.timeline import to_datetime

ROOT = Path(__file__).parent.parent
NEW_YORK = ZoneInfo("America/New_York")
ROWS, FEW = events(), events(150)
NEWEST = ROWS[-1]["ts"]
WEEK = {"last": 7, "unit": "day"}
# These seven days in New York, of which one has 25 hours.
FIRST, LAST = ms("2026-10-31T00:00:00-04:00"), ms("2026-11-07T00:00:00-05:00")
COUNT = 'COUNT(*) AS "n"'
NOWHERE = "AND \"city\" = 'nowhere'"


def seen(start=FIRST, end=LAST, rows=ROWS):
    """List the events of a time that the model counts, which are not from bots."""
    return [row for row in rows if start <= row["ts"] < end and not row["is_bot"]]


def select(items, *rest):
    """Write SQL on the events, with the slots that their model needs."""
    where = 'FROM "events"\nWHERE {{time_range}} AND {{default_filters}}'
    return "\n".join([f"SELECT {items}", where, *rest, "LIMIT {{limit}}"])


def by(*names):
    """Write the clauses that split the rows by some columns, in their order."""
    listed = ", ".join(f'"{name}"' for name in names)
    return f"GROUP BY {listed}\nORDER BY {listed}"


def checked(sql=None, **more):
    """Write a verified query as a model has it."""
    query = {
        "id": "asked",
        "question": "How many events were there?",
        "verified": {"by": "growth-data", "at": "2026-10-01"},
    }
    return query | ({"sql": sql} if sql else {}) | more


def counting(rule="", **parameter):
    """Write a query that counts events, with a parameter x if the rule has one."""
    sql = select(COUNT, *([f"AND {rule}"] if rule else []))
    return checked(sql, parameters=[{"name": "x", **parameter}] if parameter else [])


def dataset(**time):
    """Change what the model says about the time column."""
    whole = events_model()["dataset"]
    return {"dataset": whole | {"time": whole["time"] | time}}


def run(service, **request):
    """Run a verified query, for the last seven days if nothing else is said."""
    asked = {"dataset": "events", "id": "asked", "time": WEEK} | request
    return service.run_verified_query(VerifiedRequest.model_validate(asked)).content


def ask(pinot, query, now=END, model=None, **request):
    """Run the one verified query of a model."""
    changed = events_model(verified_queries=[query], **(model or {}))
    return run(serve(pinot, changed, now=now), **request)


def holding(rows, **more):
    """Start a stand-in with other events."""
    pinot = FakePinot()
    pinot.add(events_table(**more), rows)
    return pinot


def client(database):
    """Make a client of its own for a table that other tests read, too."""
    mine = copy(database)
    mine.queries, mine.definitions = [], dict(database.definitions)
    return mine


@pytest.fixture(scope="module")
def database():
    return events_pinot()


@pytest.fixture(scope="module")
def small_database():
    return holding(FEW)


@pytest.fixture
def pinot(database):
    return client(database)


@pytest.fixture
def small(small_database):
    return client(small_database)


# What a checked query answers.


def test_sql_gives_the_numbers_of_the_rows_in_its_own_order(pinot):
    query = checked(
        select(
            '"country" AS "land", COUNT(*) AS "n", SUM("amount") AS "revenue", '
            'MAX("score") AS "best"',
            'GROUP BY "country"\nORDER BY SUM("amount") DESC',
        ),
        columns=[
            {"name": "revenue", "scale": 0.01, "unit": "USD", "description": "Sales."}
        ],
    )
    content = ask(pinot, query)
    groups = defaultdict(list)
    for row in seen():
        groups[row["country"]].append(row)
    wanted = [
        [
            country,
            len(rows),
            round(sum(row["amount"] for row in rows) / 100, 2),
            max(row["score"] for row in rows if row["score"] is not None),
        ]
        for country, rows in groups.items()
    ]
    assert content["status"] == "complete"
    assert content["rows"] == sorted(wanted, key=lambda line: -line[2])
    assert content["columns"] == [
        {"name": "land", "kind": "column"},
        {"name": "n", "kind": "column"},
        {"name": "revenue", "kind": "column", "unit": "USD", "description": "Sales."},
        {"name": "best", "kind": "column"},
    ]


@pytest.mark.parametrize(
    "revenue",
    [
        'SUM("amount")',
        'CAST(SUM("amount") AS LONG)',
        'COALESCE(SUM("amount"), 0)',
        'CASE WHEN COUNT(*) > 0 THEN SUM("amount") END',
    ],
)
def test_a_number_has_its_unit_whatever_is_around_its_aggregate(pinot, revenue):
    cents = {"name": "revenue", "scale": 0.01, "unit": "USD"}
    query = checked(select(f'{revenue} AS "revenue"'), columns=[cents])
    assert ask(pinot, query)["rows"] == [[sum(values_of("amount")) / 100]]


def test_an_answer_says_who_checked_the_query_and_what_it_leaves_out(pinot):
    rules = [{"id": "test_events", "text": "Tests count, too."}]
    content = ask(pinot, counting(), model={"rules": rules})
    source = content["provenance"]
    assert source["verified_query"] == "asked"
    assert source["verified_by"] == "growth-data, 2026-10-01"
    assert source["sql"] == pinot.queries[-1].sql
    assert content["always_applied"] == ["Bots are left out."]
    assert "Tests count, too." in content["notices"]
    assert content["summary"].startswith("How many events were there? For 2026-10-31")


COVERS = "2026-10-31 to 2026-11-06 (7 days, America/New_York)"


@pytest.mark.parametrize(
    ("rule", "parameter", "said", "words"),
    [
        ("", {}, {}, ""),
        ('"platform" IN ({{x}})', {"dimension": "platform"}, "WEB", ", with x web"),
        (
            '"platform" IN ({{x}})',
            {"dimension": "platform"},
            "mobile",
            ", with x ios or android",
        ),
        (
            '"platform" IN ({{x}})',
            {"dimension": "platform"},
            ["web", "null"],
            ", with x web or null",
        ),
        (
            '"amount" > {{x}}',
            {"type": "integer", "minimum": 0, "maximum": 5000},
            "2.5e3",
            ", with x 2500",
        ),
    ],
)
@pytest.mark.parametrize("dry_run", [False, True])
def test_an_answer_says_what_was_asked_and_how_to_read_it(
    pinot, rule, parameter, said, words, dry_run
):
    query = counting(rule, **parameter)
    query["description"] = "Each event\ncounts once (for a day)\n"
    given = {"x": said} if said else {}
    content = ask(pinot, query, parameters=given, dry_run=dry_run)
    assert content["summary"] == (
        f"How many events were there? For {COVERS}{words}. Each event counts once "
        "(for a day)."
    )


def test_an_answer_to_a_saved_request_names_all_of_its_filters(pinot):
    query = checked(
        question="Events by country",
        description="Only the higher levels.",
        request={
            "metrics": ["event_count"],
            "dimensions": ["country"],
            "filters": [
                {"dimension": "level", "op": "gte", "values": [1]},
                {"dimension": "is_bot", "values": [False]},
            ],
        },
        parameters=[{"name": "where", "dimension": "platform"}],
    )
    content = ask(pinot, query, parameters={"where": "mobile"})
    assert content["summary"] == (
        f"Events by country. event_count by country, {COVERS}, where level >= 1, and a "
        "condition holds that isn't shown here, and platform is ios or android. Only "
        "the higher levels."
    )


def test_an_answer_in_sql_explains_the_codes_of_a_dimension(pinot):
    query = checked(select(f'"country" AS "land", {COUNT}', by("country")))
    assert ask(pinot, query)["notices"] == ["land: GB is England."]
    dimensions = events_model()["dimensions"]
    dimensions[2]["hidden"] = True
    content = ask(pinot, query, model={"dimensions": dimensions})
    assert ["GB" in row for row in content["rows"]].count(True) == 1
    assert "notices" not in content


@pytest.mark.parametrize(
    ("said", "platforms", "limit"),
    [(None, None, 0), ("mobile", ["ios", "android"], 4), ("null", [None], 2)],
)
def test_a_saved_request_takes_parameters_as_further_filters(
    pinot, said, platforms, limit
):
    query = checked(
        request={
            "metrics": ["event_count", "web_share"],
            "dimensions": ["country"],
            "filters": [{"dimension": "level", "op": "gte", "values": [0]}],
            "order_by": ["event_count"],
            "limit": 3,
        },
        parameters=[{"name": "where", "dimension": "platform", "required": False}],
    )
    given = {"where": said} if said else {}
    content = ask(pinot, query, parameters=given, limit=limit)
    groups = defaultdict(list)
    for row in seen():
        fits = platforms is None or row["platform"] in platforms
        if fits and row["level"] is not None and row["level"] >= 0:
            groups[row["country"]].append(row["platform"] == "web")
    order = sorted(groups, key=lambda name: (-len(groups[name]), name or "null"))
    assert content["status"] == "truncated"
    assert content["total_rows"] == len(groups)
    assert content["rows"] == [
        [name, len(groups[name]), pytest.approx(sum(groups[name]) / len(groups[name]))]
        for name in order[: limit or 3]
    ]


def test_a_saved_request_keeps_its_grain_its_zone_and_its_conditions(pinot):
    days, zone = [f"2026-10-{day}" for day in range(26, 32)], "Asia/Tokyo"
    users = defaultdict(set)
    for row in seen(ms(f"{days[0]}T00:00+09:00"), ms("2026-11-01T00:00+09:00")):
        users[floor(row["ts"], "day", zone)].add(row["user_id"])
    counts = [len(users[ms(f"{day}T00:00+09:00")] - {None}) for day in days]
    least = sorted(counts)[3]
    request = {
        "metrics": ["active_users"],
        "time": {"grain": "day", "zone": zone},
        "having": [{"metric": "active_users", "op": "gte", "value": least}],
        "exactness": "exact",
    }
    time = {"start": days[0], "end": "2026-11-01"}
    content = ask(pinot, checked(request=request), time=time)
    assert content["rows"] == [
        [day, count] for day, count in zip(days, counts, strict=True) if count >= least
    ]
    assert "approximation" not in content


SHOPS = {
    "id": "shops",
    "dataset": {"table": "shops"},
    "dimensions": [{"id": "city", "column": "city"}, {"id": "open", "column": "open"}],
    "measures": [{"id": "all", "aggregation": "count"}],
    "metrics": [{"id": "shop_count", "measure": "all", "description": "Shops."}],
}


def shops(*rows):
    """Start a stand-in with a table that has no time column."""
    pinot = FakePinot()
    named = ({"city": city, "open": is_open} for city, is_open in rows)
    pinot.add(table("shops", {"city": "STRING", "open": "BOOLEAN"}), named)
    return pinot


def test_a_dataset_without_a_time_column_needs_no_time():
    query = checked(
        'SELECT "city" AS "city", COUNT(*) AS "n"\nFROM "shops"\n'
        + by("city")
        + "\nLIMIT {{limit}}"
    )
    pinot = shops(("Bonn", True), (None, True), ("Bonn", False))
    service = serve(pinot, events_model(**SHOPS, verified_queries=[query]))
    assert run(service, dataset="shops", time={})["rows"] == [["Bonn", 2], [None, 1]]
    refused = run(service, dataset="shops")
    assert refused["status"] == "refused"
    assert "no time column" in refused["refusal"]["reasons"][0]["message"]


def test_a_range_can_hold_the_default_of_a_missing_time():
    clock = {"dataType": "LONG", "format": "1:MILLISECONDS:EPOCH"}
    times = {"ts": clock, "at": clock | {"defaultNullValue": 0}}
    pinot, columns = FakePinot(), {"city": "STRING", "open": "BOOLEAN"}
    rows = [{"ts": FIRST, "at": FIRST}, {"ts": FIRST}]
    pinot.add(table("shops", columns, times=times, nulls=False), rows)
    model = SHOPS | {
        "dataset": {"table": "shops", "time": {"column": "at"}},
        "policy": {"max_time_range": "P36500D"},
    }
    sql = 'SELECT COUNT(*) AS "n" FROM "shops" WHERE {{time_range}} LIMIT {{limit}}'
    service = serve(pinot, events_model(**model, verified_queries=[checked(sql)]))
    time = {"start": "1970-01-01", "end": "2026-11-01"}
    content = run(service, dataset="shops", time=time)
    assert content["rows"] == [[2]]
    assert "at stores a missing time as 1970-01-01" in " ".join(content["notices"])


# Parameters.


@pytest.mark.parametrize(
    ("dimension", "said", "stored"),
    [
        ("platform", "web", ["web"]),
        ("platform", "WEB", ["web"]),
        ("platform", ["web", "ios"], ["web", "ios"]),
        ("platform", ["mobile", "ios"], ["ios", "android"]),
        ("platform", "unknown", [None]),
        ("platform", ["web", "null"], ["web", None]),
        ("country", "US", ["US"]),
        ("country", "us", ["us"]),
        ("country", ["de", "England"], ["DE", "GB"]),
        ("city", "City_07", ["city_07"]),
        ("level", 3, [3]),
        ("level", ["-3", "null"], [-3, None]),
    ],
)
def test_a_parameter_takes_the_values_and_names_of_its_dimension(
    pinot, dimension, said, stored
):
    query = counting(f'"{dimension}" IN ({{{{x}}}})', dimension=dimension)
    content = ask(pinot, query, parameters={"x": said})
    assert content["rows"] == [[sum(row[dimension] in stored for row in seen())]]


@pytest.mark.parametrize(
    "rule",
    [
        '"level" >= {{x}}',
        '"level" BETWEEN {{x}} AND 3',
        '"level" + 1 > {{x}} AND "level" <> -2147483648',
    ],
)
def test_the_end_of_a_range_needs_a_value(pinot, rule):
    query = counting(rule, dimension="level")
    [reason] = ask(pinot, query, parameters={"x": "null"})["refusal"]["reasons"]
    assert reason["code"] == "PARAMETER_INVALID"
    assert "x is the end of a range, so it needs a value" in reason["message"]
    assert ask(pinot, query, parameters={"x": "0"})["status"] == "complete"


@pytest.mark.parametrize(
    ("dimension", "said", "field", "words"),
    [
        ("platform", "WEB", "assumptions", "'web'"),
        ("platform", "mobile", "assumptions", "ios, android"),
        ("platform", "unknown", "assumptions", "without a value"),
        ("country", "US", "notices", "'us'"),
    ],
)
def test_an_answer_says_how_it_read_a_value(pinot, dimension, said, field, words):
    query = counting(f'"{dimension}" IN ({{{{x}}}})', dimension=dimension)
    content = ask(pinot, query, parameters={"x": said})
    assert any(words in text for text in content[field])


ODD = [
    "O'Brien",
    "'); DROP TABLE events; --",
    "{{limit}}",
    "{{ time_range }}",
    "SLOT__limit__END",
    "918273645",
    "-- none",
    "100%",
    "a_b",
    "back\\slash",
    'the "old" one',
    "two\nlines",
    "Zürich",
]


@pytest.fixture(scope="module")
def odd_cities():
    """Start a stand-in with one event in the first odd city, two in the next..."""
    rows = [
        {"ts": FIRST, "city": city, "is_bot": False}
        for count, city in enumerate(ODD, 1)
        for _ in range(count)
    ]
    return holding([*rows, {"ts": LAST}])


@pytest.mark.parametrize("city", ODD)
def test_a_value_stays_a_value_whatever_it_looks_like(odd_cities, city):
    query = counting('"city" IN ({{x}})', dimension="city")
    content = ask(odd_cities, query, parameters={"x": city})
    assert content["rows"] == [[ODD.index(city) + 1]]


@pytest.mark.parametrize("rule", ['"platform" = {{x}}', '"platform" IN ({{x}}, {{x}})'])
def test_a_slot_is_filled_wherever_it_is(pinot, rule):
    query = counting(f'{rule} AND NOT "platform" <> {{{{x}}}}', dimension="platform")
    content = ask(pinot, query, parameters={"x": "web"})
    assert content["rows"] == [[sum(row["platform"] == "web" for row in seen())]]


@pytest.mark.parametrize("said", [["web", "ios"], "mobile"])
@pytest.mark.parametrize(
    "rule",
    [
        '("platform" IN ({{x}}) OR "platform" = {{x}})',
        '("platform" = {{x}} OR "platform" IN ({{x}}))',
    ],
)
def test_several_values_do_not_go_where_one_is_compared(pinot, rule, said):
    content = ask(pinot, counting(rule, dimension="platform"), parameters={"x": said})
    [reason] = content["refusal"]["reasons"]
    assert reason["code"] == "PARAMETER_INVALID"
    assert "parameters[0]: x takes one value" in reason["message"]


def test_times_are_named_as_times_if_a_parameter_takes_only_one(pinot):
    named = {"both": ["2026-10-26", "2026-10-27"]}
    stamp = {"id": "stamp", "column": "stamp", "value_aliases": named}
    model = {"dimensions": [*events_model()["dimensions"], stamp]}
    query = counting('"stamp" = {{x}}', dimension="stamp")
    content = ask(pinot, query, model=model, parameters={"x": "both"})
    [reason] = content["refusal"]["reasons"]
    assert reason["message"] == (
        "parameters[0]: x takes one value, not 2026-10-26T00:00:00-04:00, "
        "2026-10-27T00:00:00-04:00."
    )


@pytest.mark.parametrize(
    ("dimension", "said", "code", "meant"),
    [
        ("platform", "andriod", "VALUE_NOT_FOUND", ["android"]),
        ("country", "Us", "AMBIGUOUS_VALUE", ["US", "us"]),
    ],
)
def test_an_unclear_value_comes_back_with_calls_that_work(
    pinot, dimension, said, code, meant
):
    query = counting(f'"{dimension}" IN ({{{{x}}}})', dimension=dimension)
    service = serve(pinot, events_model(verified_queries=[query]))
    content = run(service, parameters={"x": said})
    assert content["status"] == "needs_clarification"
    [item] = content["clarification"]["open_items"]
    assert (item["code"], item["field"]) == (code, "parameters[0].values[0]")
    assert [choice["value"] for choice in item["choices"]] == meant
    assert [
        run(service, **call["arguments"])["rows"] for call in content["follow_ups"]
    ] == [[[sum(row[dimension] == value for row in seen())]] for value in meant]


CHEAPER = '"amount" IS NOT NULL AND "amount" < {{x}}'


@pytest.mark.parametrize(
    ("kind", "said", "written", "number"),
    [
        ("integer", 2500, "2500", 2500),
        ("integer", "2500", "2500", 2500),
        ("integer", "2.5e3", "2500", 2500),
        ("integer", 2500.0, "2500", 2500),
        ("integer", "0", "0", 0),
        ("integer", 5000, "5000", 5000),
        ("number", 2500.25, "2500.25", 2500.25),
        ("number", " 1e-7 ", "0.0000001", 1e-7),
        # Pinot can't compare an INT with 5000.0 inside a FILTER.
        ("number", "5000.0", "5000", 5000),
    ],
)
def test_a_number_is_written_out_for_the_sql(pinot, kind, said, written, number):
    query = counting(CHEAPER, type=kind, minimum=0, maximum=5000)
    content = ask(pinot, query, parameters={"x": said})
    assert content["rows"] == [[sum(row["amount"] < number for row in seen())]]
    assert f'"amount" < {written}\n' in content["provenance"]["sql"]


@pytest.mark.parametrize(
    ("rule", "said", "written"),
    [
        ('"amount" > {{x}}', "0.0", '"amount" > 0'),
        ('"amount" > -{{x}}', "1.0", '"amount" > -1'),
        ('-({{x}}) < "amount"', "1.0", '-(1) < "amount"'),
    ],
)
def test_one_number_can_be_a_double_and_an_integer_comparison(
    pinot, rule, said, written
):
    total = f'SUM("amount") FILTER (WHERE {rule})'
    divisor = "COALESCE(NULLIF(" + total + ", {{x}}), 1)"
    item = f'ROUND(COUNT(*) / {divisor}, 1) AS "each"'
    params = [{"name": "x", "type": "number", "minimum": 0, "maximum": 9}]
    query = checked(select(item, 'AND "amount" <> 0'), parameters=params)
    plan = ask(pinot, query, parameters={"x": said}, dry_run=True)["plan"]
    # Both the calculation and the evidence for the divisor use the same types.
    expected = f'COALESCE(NULLIF(SUM("amount") FILTER (WHERE {written}), {said}), 1)'
    assert plan["sql"].count(expected) == 2


@pytest.mark.parametrize(
    ("kind", "said", "words"),
    [
        ("integer", 5001, "is from 0 to 5000, not '5001'"),
        ("integer", -1, "is from 0 to 5000, not '-1'"),
        ("integer", 5.5, "is a whole number, not '5.5'"),
        ("integer", "many", "is a whole number, not 'many'"),
        ("integer", "", "is a whole number, not ''"),
        ("integer", [1, 2], "takes one value"),
        ("number", "5000.01", "is from 0 to 5000, not '5000.01'"),
        ("number", "NaN", "is a number, not 'NaN'"),
        ("number", "-inf", "is a number, not '-inf'"),
        ("number", True, "is a number, not 'true'"),
    ],
)
def test_a_number_that_does_not_fit_is_refused(pinot, kind, said, words):
    query = counting(CHEAPER, type=kind, minimum=0, maximum=5000)
    content = ask(pinot, query, parameters={"x": said})
    [reason] = content["refusal"]["reasons"]
    assert reason["code"] == "PARAMETER_INVALID"
    assert f"parameters[0]: x {words}" in reason["message"]
    assert not any('"amount" <' in query.sql for query in pinot.queries)


def test_zero_can_be_the_most(pinot):
    rule = '"amount" - 5000 > {{x}}'
    query = counting(rule, type="integer", minimum=-5, maximum=0)
    assert ask(pinot, query, parameters={"x": 1})["status"] == "refused"
    content = ask(pinot, query, parameters={"x": 0})
    assert content["rows"] == [[sum(row["amount"] > 5000 for row in seen())]]


@pytest.mark.parametrize("said", ["0.1", 0.7])
def test_the_limits_of_a_number_are_allowed(pinot, said):
    query = counting('"score" > {{x}}', type="number", minimum=0.1, maximum=0.7)
    content = ask(pinot, query, parameters={"x": said})
    assert content["status"] == "complete"


def test_a_negative_number_can_be_subtracted(pinot):
    rule = '"amount" > 5000-{{x}} AND "country" = \'DE\''
    query = counting(rule, type="integer", minimum=-100, maximum=100)
    content = ask(pinot, query, parameters={"x": -100})
    wanted = [row["amount"] > 5100 and row["country"] == "DE" for row in seen()]
    assert content["rows"] == [[sum(wanted)]]


def test_a_huge_whole_number_gets_an_answer(pinot):
    query = counting(CHEAPER, type="integer", minimum=0, maximum=1e30)
    content = ask(pinot, query, parameters={"x": 10**29})
    assert content["status"] in {"complete", "refused"}


IS_OPEN = checked(
    'SELECT COUNT(*) AS "n"\nFROM "shops"\nWHERE "open" IN ({{x}})\nLIMIT {{limit}}',
    parameters=[{"name": "x", "dimension": "open"}],
)


def ask_shops(said):
    """Count the shops that are open or not, of which one doesn't say."""
    pinot = shops(("Bonn", True), ("Ulm", False), ("Kiel", False), ("Trier", None))
    service = serve(pinot, events_model(**SHOPS, verified_queries=[IS_OPEN]))
    return run(service, dataset="shops", time={}, parameters={"x": said})


@pytest.mark.parametrize(
    ("said", "count"),
    [
        (True, 1),
        (["false", "null"], 3),
        ("false", 3),
    ],
)
def test_a_parameter_that_is_the_default_takes_in_the_missing_ones(said, count):
    # The SQL compares the stored values, and doesn't ask the null vector.
    content = ask_shops(said)
    assert content["rows"] == [[count]]
    assert ("without a value" in str(content.get("notices"))) == (said == "false")


def test_sql_can_not_look_for_missing_values_that_look_like_real_ones():
    [reason] = ask_shops("null")["refusal"]["reasons"]
    assert reason["code"] == "PARAMETER_INVALID"
    assert "can't look for rows without one" in reason["message"]


STAMP = {"id": "stamp", "column": "stamp"}


def test_a_date_as_a_parameter_begins_in_the_zone_of_the_model(pinot):
    model = {"dimensions": [*events_model()["dimensions"], STAMP]}
    query = counting('"stamp" >= {{x}}', dimension="stamp")
    content = ask(pinot, query, model=model, parameters={"x": "2026-11-05"})
    assert content["rows"] == [[len(seen(ms("2026-11-05T00:00-05:00")))]]


def test_all_problems_of_a_request_come_back_at_once(pinot):
    query = checked(
        select(COUNT, 'AND "city" = {{city}} AND "amount" > {{most}}'),
        parameters=[
            {"name": "city", "dimension": "city", "description": "Where it was."},
            {"name": "most", "type": "integer", "minimum": 0, "maximum": 9},
        ],
    )
    given = [{"name": "most", "values": ["10"]}, {"name": "ctiy", "values": ["x"]}]
    content = ask(pinot, query, parameters=given, time={"last": 100, "unit": "day"})
    assert content["status"] == "refused"
    said = [(item["code"], item["message"]) for item in content["refusal"]["reasons"]]
    assert sorted(code for code, _ in said) == [
        "PARAMETER_INVALID",
        "PARAMETER_INVALID",
        "TIME_RANGE_TOO_LARGE",
    ]
    assert any("parameters[1]" in text and "city, most" in text for _, text in said)
    assert any("parameters[0]" in text and "0 to 9" in text for _, text in said)
    [item] = content["clarification"]["open_items"]
    assert (item["code"], item["field"]) == ("PARAMETER_REQUIRED", "parameters")
    assert "city. Where it was." in item["question"]


@pytest.mark.parametrize(
    ("query", "words"),
    [
        (counting('"city" IN ({{x}})', dimension="city"), "parameters[1]: x is there"),
        (counting(), "parameters[0]: asked has no parameter 'x', and takes none"),
    ],
)
def test_a_parameter_is_given_once_to_a_query_that_has_it(pinot, query, words):
    twice = [{"name": "x", "values": [city]} for city in ("city_01", "city_02")]
    reasons = ask(pinot, query, parameters=twice)["refusal"]["reasons"]
    assert {reason["code"] for reason in reasons} == {"PARAMETER_INVALID"}
    assert reasons[0]["message"].startswith(words)


# Time, limits and what else a request can say.


@pytest.mark.parametrize(
    ("time", "start", "end"),
    [
        (
            {"last": 48, "unit": "hour"},
            "2026-11-05T18:00-05:00",
            "2026-11-07T18:00-05:00",
        ),
        (
            {"last": 1, "unit": "week"},
            "2026-10-26T00:00-04:00",
            "2026-11-02T00:00-05:00",
        ),
        (
            {"start": "2026-11-01", "end": "2026-11-02"},
            "2026-11-01T00:00-04:00",
            "2026-11-02T00:00-05:00",
        ),
        ({"to_date": "week"}, "2026-11-02T00:00-05:00", None),
        ({"start": "2026-11-06T12:00"}, "2026-11-06T12:00-05:00", None),
    ],
)
def test_a_range_is_read_in_the_zone_of_the_model(pinot, time, start, end):
    ends = [ms(start), ms(end) if end else NEWEST + 1]
    content = ask(pinot, counting(), time=time)
    assert content["rows"] == [[len(seen(*ends))]]
    assert [ms(content["time"][key]) for key in ("start", "end")] == ends


def test_a_range_that_ends_after_the_data_says_so(pinot):
    content = ask(pinot, counting(), time={"start": "2026-11-05", "end": "2026-12-01"})
    assert content["rows"] == [[len(seen(ms("2026-11-05T00:00:00-05:00"), END))]]
    assert ms(content["time"]["end"]) == NEWEST + 1
    assert any("the range ends there" in text for text in content["notices"])


def test_a_range_that_starts_before_the_data_says_so(pinot):
    content = ask(pinot, counting(), time={"start": "2026-10-01", "end": "2026-11-02"})
    assert content["rows"] == [[len(seen(0, ms("2026-11-02T00:00:00-05:00")))]]
    assert any("starts at 2026-10-24" in text for text in content["notices"])


def test_an_answer_says_that_the_newest_batch_may_still_be_loading():
    loaded = holding([row for row in ROWS if row["ts"] < LAST + 20 * MINUTE])
    model = dataset(batch_grain="day", batch_zone="America/New_York")
    [text] = ask(loaded, counting(), model=model, time={"to_date": "week"})["notices"]
    assert "2026-11-07" in text
    assert "may still be loading" in text


def test_a_request_without_a_range_comes_back_with_calls_that_work(pinot):
    service = serve(pinot, events_model(verified_queries=[counting()]))
    content = run(service, time={})
    [item] = content["clarification"]["open_items"]
    assert (item["code"], item["field"]) == ("TIME_RANGE_REQUIRED", "time")
    answers = [run(service, **call["arguments"]) for call in content["follow_ups"]]
    assert [answer["status"] for answer in answers] == ["complete"] * 3
    assert answers[0]["rows"] == [[len(seen())]]


def test_a_month_without_data_comes_back_with_the_last_complete_one(pinot):
    # The newest row is from November, so the last complete month is October.
    model = events_model(verified_queries=[counting()])
    service = serve(pinot, model, now=ms("2026-12-02"))
    content = run(service, time={"to_date": "month"})
    [reason], [item] = content["refusal"]["reasons"], content["follow_ups"]
    assert (reason["code"], item["why"]) == (
        "DATA_NOT_READY",
        "The last complete month",
    )
    answer = run(service, **item["arguments"])
    assert answer["rows"] == [[len(seen(0, ms("2026-11-01T00:00-04:00")))]]


def test_a_dataset_can_have_a_range_for_requests_without_one(pinot):
    model = dataset(default_range={"last": 7, "unit": "day"})
    content = ask(pinot, counting(), model=model, time={})
    assert content["rows"] == [[len(seen())]]
    assert any("last 7 complete days" in text for text in content["assumptions"])


def test_a_dataset_that_needs_no_range_counts_all_rows(pinot):
    model = dataset(range_required=False)
    content = ask(pinot, counting(), model=model, time={})
    assert content["rows"] == [[len(seen(0, END))]]
    assert "For all rows." in content["summary"]
    query = counting('"platform" = {{x}}', dimension="platform")
    content = ask(pinot, query, model=model, time={}, parameters={"x": "web"})
    assert "For all rows with x web." in content["summary"]


def test_as_of_also_holds_for_all_rows(pinot):
    then = "2026-11-02T12:00:00-05:00"
    model = dataset(range_required=False)
    content = ask(pinot, counting(), model=model, time={}, as_of=then)
    assert content["rows"] == [[len(seen(0, ms(then)))]]


@pytest.mark.parametrize("time", [WEEK, {}])
@pytest.mark.parametrize(
    "query",
    [counting(), checked(request={"metrics": ["event_count"]})],
    ids=["sql", "request"],
)
def test_as_of_after_the_complete_data_is_refused(pinot, query, time):
    # The newest row is a few minutes before now, and so is the end of complete data.
    model = dataset(range_required=False)
    content = ask(pinot, query, model=model, time=time, as_of="2026-11-08T00:00:00Z")
    [reason] = content["refusal"]["reasons"]
    assert reason["message"].startswith("as_of: the data is complete only up to")
    assert "rows" not in content


@pytest.mark.parametrize(
    "query",
    [counting(), checked(request={"metrics": ["event_count"]})],
    ids=["sql", "request"],
)
def test_an_answer_can_be_had_again_after_more_rows_arrived(pinot, query):
    noon = ms("2026-11-05T12:00:00-05:00")
    early = holding([row for row in ROWS if row["ts"] < noon])
    first = ask(early, query, now=noon, time={"to_date": "week"})
    assert first["rows"] == [[len(seen(ms("2026-11-02T00:00:00-05:00"), noon))]]
    held = ask(pinot, query, time={"to_date": "week"}, as_of=first["as_of"])
    again = ask(pinot, query, **first["request"])
    for later in (held, again):
        assert later["rows"] == first["rows"]
        assert later["time"]["end"] == first["time"]["end"]


@pytest.mark.parametrize(
    ("grain", "days", "code"),
    [("hour", 35, "GRAIN_WINDOW_EXCEEDED"), ("total", 100, "TIME_RANGE_TOO_LARGE")],
)
def test_a_range_that_is_too_long_comes_back_with_a_shorter_one(
    pinot, grain, days, code
):
    request = {"metrics": ["event_count"], "time": {"grain": grain}}
    service = serve(pinot, events_model(verified_queries=[checked(request=request)]))
    content = run(service, time={"last": days, "unit": "day"})
    assert content["refusal"]["reasons"][0]["code"] == code
    [call] = content["follow_ups"]
    assert run(service, **call["arguments"])["status"] == "complete"


LISTING = checked(select('"amount" AS "amount"', 'ORDER BY "ts"'))
IN_ORDER = [[row["amount"]] for row in seen()]
ALL = len(IN_ORDER)


@pytest.mark.parametrize(
    ("limit", "shown"),
    [(0, 200), (1, 1), (ALL - 1, ALL - 1), (ALL, ALL), (1000, ALL), (5000, ALL)],
)
def test_a_limit_cuts_the_rows_and_the_answer_says_so(pinot, limit, shown):
    content = ask(pinot, LISTING, limit=limit)
    assert content["rows"] == IN_ORDER[:shown]
    assert content["status"] == ("complete" if shown == ALL else "truncated")
    assert content.get("total_rows") == (ALL if shown == ALL else None)
    assert ("lowered to 1000" in str(content.get("notices"))) == (limit > 1000)


def test_the_model_can_allow_fewer_rows(pinot):
    content = ask(pinot, LISTING, model={"policy": {"max_rows": 10}}, limit=11)
    assert content["rows"] == IN_ORDER[:10]
    assert content["status"] == "truncated"
    assert "lowered to 10," in str(content["notices"])


def test_rows_that_the_broker_cuts_off_are_not_called_complete(pinot):
    pinot.lowers_limit_to = 20
    content = ask(pinot, LISTING, limit=500)
    assert content["status"] == "truncated"
    assert content["rows"]
    assert content["rows"] == IN_ORDER[: len(content["rows"])]


def test_the_next_step_names_a_limit_that_is_allowed(pinot):
    changes = {"policy": {"max_rows": 500, "max_groups": 40}}
    content = ask(pinot, LISTING, model=changes, limit=499)
    assert len(content["rows"]) == 499
    assert "raise limit to up to 500," in content["next_step"]
    content = ask(pinot, LISTING, model=changes, limit=501)
    assert len(content["rows"]) == 500
    assert content["next_step"] == "For all rows, use a shorter time range."


def test_the_next_step_after_all_rows_that_there_can_be_is_to_say_so(pinot):
    changes = {"dataset": TIMELESS, "policy": {"max_rows": 10}}
    query = checked(
        'SELECT "amount" AS "amount" FROM "events" WHERE {{default_filters}} '
        'ORDER BY "ts" LIMIT {{limit}}'
    )
    content = ask(pinot, query, model=changes, limit=10, time=None)
    assert (content["status"], len(content["rows"])) == ("truncated", 10)
    said = "Tell the user that this shows no more than 10 rows."
    assert content["next_step"] == said


def test_a_time_that_pinot_writes_comes_with_the_zone_that_it_is_in(pinot):
    content = ask(pinot, checked(select('"stamp" AS "at"', 'ORDER BY "ts"')), limit=1)
    [[at]] = content["rows"]
    assert ms(at) == seen()[0]["stamp"]
    assert any("times in at in the time zone" in text for text in content["notices"])


@pytest.mark.parametrize(
    ("column", "time"),
    [("ts", '"ts"'), ("stamp", '"stamp"'), ("seconds", '"seconds" * 1000')],
)
def test_the_sql_of_the_guide_splits_by_the_days_of_the_zone(pinot, column, time):
    guide = (ROOT / "docs/semantic-layer.md").read_text(encoding="utf-8")
    [sql] = re.findall(r"^```sql\n(SELECT TODATETIME.*?)```", guide, re.M | re.S)
    sql = sql.replace("web_events", "events").replace('"event_time"', time)
    days = Counter(to_datetime(row["ts"], NEW_YORK).date() for row in seen())
    wanted = [[str(day), count] for day, count in sorted(days.items())]
    answer = ask(pinot, checked(sql), model=dataset(column=column))
    assert (len(wanted), answer["rows"]) == (7, wanted)


@pytest.mark.parametrize(
    "items",
    ['DISTINCTCOUNT("user_id") AS "users"', 'COUNT(DISTINCT "user_id") AS "users"'],
)
def test_a_distinct_count_that_the_broker_estimates_is_called_an_estimate(pinot, items):
    def tamper(sql, payload):
        if sql.startswith("EXPLAIN"):
            step = "AGGREGATE(aggregations:distinctCountSmartHLL(ts))"
            payload["resultTable"]["rows"].append([step, 3, 2])

    query = checked(select(items, 'AND "user_id" IS NOT NULL'))
    assert "approximation" not in ask(pinot, query)
    # The broker is asked about it, whichever way the SQL writes it.
    assert any(
        q.sql.startswith("EXPLAIN") and "DISTINCTCOUNT(" in q.sql for q in pinot.queries
    )
    pinot.tamper = tamper
    assert "users" in str(ask(pinot, query)["approximation"])


@pytest.mark.parametrize(
    "query",
    [
        counting('"platform" = {{x}}', dimension="platform"),
        checked(
            request={"metrics": ["event_count"]},
            parameters=[{"name": "x", "dimension": "platform"}],
        ),
    ],
    ids=["sql", "request"],
)
def test_dry_run_shows_the_sql_and_runs_only_checks(pinot, query):
    service = serve(pinot, events_model(verified_queries=[query]))
    planned = run(service, parameters={"x": "web"}, dry_run=True)
    assert planned["status"] == "planned"
    assert "rows" not in planned
    assert "\"platform\" = 'web'" in planned["plan"]["sql"]
    assert planned["plan"]["sql"] not in [query.sql for query in pinot.queries]
    assert run(service, **planned["request"])["status"] == "complete"
    assert planned["plan"]["sql"] == pinot.queries[-1].sql


def test_an_unknown_id_comes_back_with_the_ones_that_look_like_it(pinot):
    queries = [counting() | {"id": name} for name in ("top_cities", "daily", "slow")]
    service = serve(pinot, events_model(verified_queries=queries))
    [reason] = run(service, id="top_city")["refusal"]["reasons"]
    assert reason["code"] == "QUERY_NOT_MODELED"
    assert "top_cities" in reason["message"]
    assert "daily" not in reason["message"]
    [reason] = run(service, id="xyz")["refusal"]["reasons"]
    assert "top_cities, daily, slow" in reason["message"]
    [reason] = run(serve(pinot, events_model()), id="xyz")["refusal"]["reasons"]
    assert reason["message"].endswith("no verified query 'xyz'.")
    assert not pinot.queries


def test_an_unknown_dataset_comes_back_with_the_known_ones(pinot):
    [reason] = ask(pinot, counting(), dataset="sales")["refusal"]["reasons"]
    assert reason["code"] == "NOT_FOUND_OR_NOT_PERMITTED"
    assert "events" in reason["message"]


def drop(pinot, column):
    """Take a column away, so that Pinot also refuses SQL with it."""
    definition = deepcopy(pinot.definitions["events"])
    for specs in definition["schema"].values():
        if isinstance(specs, list):
            specs[:] = [spec for spec in specs if spec["name"] != column]
    pinot.definitions["events"] = definition
    pinot.tamper = failing(f'"{column}"', 710)


def failing(word, code):
    """Answer each query that has a word with an error."""

    def tamper(sql, payload):
        if word in sql:
            payload.update(resultTable=None, exceptions=[{"errorCode": code}])

    return tamper


@pytest.mark.parametrize(
    "alias",
    [
        "place",
        "city",
    ],
)
def test_only_the_query_that_needs_a_missing_column_is_refused(pinot, alias):
    drop(pinot, "city")
    sql = select(f'"city" AS "{alias}", {COUNT}', by("city"))
    queries = [checked(sql), counting() | {"id": "total"}]
    service = serve(pinot, events_model(verified_queries=queries))
    assert run(service, id="total")["rows"] == [[len(seen())]]
    [reason] = run(service)["refusal"]["reasons"]
    assert reason["code"] == "STALE_MODEL"
    assert "city" in reason["message"]


def test_no_query_runs_without_the_time_column(pinot):
    drop(pinot, "ts")
    [reason] = ask(pinot, counting())["refusal"]["reasons"]
    assert reason["code"] == "STALE_MODEL"
    assert "no column ts" in reason["message"]
    assert not pinot.queries


# The cells of an answer.


def test_cells_hold_the_values_of_the_rows_and_nothing_for_a_missing_one(pinot):
    score = {"id": "score", "column": "score", "null_label": "no score"}
    model = {"dimensions": [*events_model()["dimensions"], score]}
    names = ["platform", "score", "country", "level", "user_id", "is_bot", "ts"]
    items = ", ".join(f'"{name}" AS "{name}_"' for name in names)
    query = checked(select(items, 'ORDER BY "ts"'))
    time = {"last": 2, "unit": "day"}
    content = ask(pinot, query, model=model, time=time, limit=1000)
    labels = {"platform": "unknown", "score": "no score"}
    wanted = [
        [labels.get(name) if row[name] is None else row[name] for name in names]
        for row in seen(LAST - 2 * DAY)
    ]
    assert content["rows"] == wanted
    assert [type(cell) for cell in content["rows"][0]] == [
        type(cell) for cell in wanted[0]
    ]


@pytest.mark.parametrize(
    ("rule", "is_said"), [("", True), ('AND "duration_ms" > 0', False)]
)
def test_a_zero_that_can_also_stand_for_no_value_is_named(pinot, rule, is_said):
    query = checked(select('"duration_ms" AS "length"', rule, 'ORDER BY "ts"'))
    content = ask(pinot, query, limit=1000)
    said = "length has 0 for rows without a value, too, because Pinot stores that."
    assert (said in content.get("notices", [])) == is_said
    stored = [row["duration_ms"] or 0 for row in seen()]
    assert content["rows"] == [[value] for value in stored if value or is_said]


def test_an_answer_with_long_texts_is_cut_before_it_floods_the_caller(pinot):
    query = checked(
        select('"city" AS "a", "city" AS "b", "city" AS "c"', 'ORDER BY "ts"')
    )
    content = ask(pinot, query, limit=1000)
    assert content["status"] == "truncated"
    assert content["total_rows"] == ALL
    assert 0 < len(content["rows"]) < ALL
    assert (
        content["rows"] == [[row["city"]] * 3 for row in seen()][: len(content["rows"])]
    )


def test_aggregates_of_no_rows_have_no_value_but_a_count(pinot):
    items = (
        f'{COUNT}, MIN("score") AS "low", MAX("score") AS "high", '
        'PERCENTILETDIGEST("score", 50, 100) AS "middle"'
    )
    query = checked(
        select(items, NOWHERE, 'AND "score" IS NOT NULL'),
        columns=[{"name": "low", "scale": 0.5}],
    )
    assert ask(pinot, query)["rows"] == [[0, None, None, None]]


def test_no_group_is_a_complete_answer_without_rows(pinot):
    query = checked(select(f'"platform" AS "p", {COUNT}', NOWHERE, by("platform")))
    content = ask(pinot, query)
    assert (content["status"], content["rows"]) == ("complete", [])
    assert "No rows" in content["verdict"]


def test_groups_with_the_same_name_all_stay(pinot):
    sql = select(f'"platform" AS "platform", {COUNT}', by("platform", "country"))
    rows = ask(pinot, checked(sql))["rows"]
    pairs = {(row["platform"], row["country"]) for row in seen()}
    assert len(rows) == len(pairs)
    assert sum(count for _, count in rows) == len(seen())


def test_more_groups_than_allowed_give_no_rows(pinot):
    query = checked(select(f'"city" AS "city", {COUNT}', by("city")))
    content = ask(pinot, query, model={"policy": {"max_groups": 10}})
    assert content["status"] == "incomplete"
    assert content["incomplete"]["code"] == "NUM_GROUPS_LIMIT_REACHED"
    assert "rows" not in content


def broken(**changes):
    """Change the answers to the checked SQL, and to no other query."""

    def tamper(sql, payload):
        if COUNT in sql and "EXPLAIN" not in sql:
            payload.update(changes)

    return tamper


@pytest.mark.parametrize(
    ("change", "status", "code"),
    [
        ({"exceptions": [{"errorCode": 250}]}, "incomplete", "TIMEOUT"),
        ({"exceptions": [{"errorCode": 710}]}, "refused", "STALE_MODEL"),
        ({"exceptions": [{"message": "?"}]}, "incomplete", "BROKER_EXCEPTION"),
        ({"partialResult": True}, "incomplete", "PARTIAL_RESULT"),
        ({"numServersResponded": 0}, "incomplete", "SERVERS_MISSING"),
        ({"groupsTrimmed": True}, "incomplete", "GROUPS_TRIMMED"),
        ({"resultTable": None}, "incomplete", "UNVERIFIABLE_RESPONSE"),
    ],
)
def test_an_answer_with_something_missing_shows_no_rows(pinot, change, status, code):
    pinot.tamper = broken(**change)
    content = ask(pinot, counting())
    assert content["status"] == status
    assert code in content["verdict"]
    assert "rows" not in content


@pytest.mark.parametrize("kind", ["LONG", "DOUBLE", "STRING", "BOOLEAN"])
def test_a_cell_that_pinot_leaves_empty_stays_empty(pinot, kind):
    schema = {"columnNames": ["n"], "columnDataTypes": [kind]}
    pinot.tamper = broken(resultTable={"dataSchema": schema, "rows": [[None]]})
    assert ask(pinot, counting())["rows"] == [[None]]


def test_an_answer_that_is_not_readable_shows_no_rows(pinot):
    def tamper(sql, payload):
        if COUNT in sql:
            raise MalformedAnswerError("not JSON")

    pinot.tamper = tamper
    content = ask(pinot, counting())
    assert content["incomplete"]["code"] == "UNVERIFIABLE_RESPONSE"


@pytest.mark.parametrize(
    ("names", "types"), [(["n"], None), (["n", "m"], ["LONG", "LONG"])]
)
def test_an_answer_in_another_form_shows_no_rows(pinot, names, types):
    schema = {"columnNames": names, "columnDataTypes": types}
    rows = [[1] * len(names)]
    pinot.tamper = broken(resultTable={"dataSchema": schema, "rows": rows})
    assert ask(pinot, counting())["status"] == "incomplete"


def test_sql_that_pinot_can_not_run_is_said_to_be_the_one_of_the_model(pinot):
    pinot.tamper = failing("NOPE", 700)
    content = ask(pinot, checked(select('NOPE("amount") AS "n"')))
    assert "this server wrote" not in json.dumps(content)


def test_a_column_in_another_case_shows_missing_values_the_same_way(pinot):
    query = checked(select(f'"PLATFORM" AS "platform", {COUNT}', by("PLATFORM")))
    named = {line[0] for line in ask(pinot, query)["rows"]}
    assert named == {"web", "ios", "android", "unknown"}


@pytest.mark.parametrize(
    "most",
    [
        'MAX("level")',
        'CAST(MAX("level") AS LONG)',
        'COALESCE(MAX("level"), 0)',
        'MAX(LEAST(5, "level"))',
        'CASE WHEN COUNT(*) > 5 THEN MAX("level") ELSE 0 END',
        'CASE WHEN COUNT(*) < 5 THEN NULL ELSE MAX("level") END',
    ],
)
def test_the_most_of_only_missing_values_is_no_value(most):
    rows = [row | {"level": row["platform"] == "web" or None} for row in FEW]
    query = checked(select(f'"platform" AS "p", {most} AS "top"', by("platform")))
    assert dict(ask(holding(rows), query)["rows"])["ios"] is None


@pytest.mark.parametrize(
    "top",
    [
        "{most} / 60",
        "1 + CAST(({most}) AS LONG)",
        "-{most}",
        "ROUND({most}, 1)",
        "GREATEST({most}, 0)",
        "FLOOR(COALESCE({most}, 0) / 60)",
        "CAST({most} AS FLOAT)",
        "{most} < 5",
    ],
    ids=str,
)
def test_nothing_is_computed_from_the_most_of_only_missing_values(top):
    rows = [row | {"level": row["platform"] == "web" or None} for row in FEW]
    most = top.format(most='MAX("level")')
    query = checked(select(f'"platform" AS "p", {most} AS "top"', by("platform")))
    [reason] = ask(holding(rows), query)["refusal"]["reasons"]
    assert "MAX(level) would also take rows without a value" in reason["message"]


@pytest.mark.parametrize(
    ("top", "is_kept"),
    [
        ('CAST(MAX("level") AS INT)', True),
        ('CAST(MAX("user_id") AS LONG)', True),
        ('CAST(MAX("stamp") AS LONG)', True),
        # An INT has another least value, and LONG and INT have no -Infinity.
        ('CAST(MAX("user_id") AS INT)', False),
        ('CAST(MAXLONG("user_id") AS INT)', False),
        ('CAST(MAX("score") AS LONG)', False),
        ('CAST(FLOOR(MAX("score")) AS INT)', False),
        # Only the values count here, and not the times.
        ('CAST(LASTWITHTIME("level", "ts", \'INT\') AS INT)', False),
    ],
)
def test_a_cast_must_keep_what_stands_for_a_missing_value(top, is_kept):
    query = checked(select(f'"platform" AS "p", {top} AS "top"', by("platform")))
    content = ask(holding(FEW), query)
    assert (content["status"] == "complete") is is_kept
    if not is_kept:
        [reason] = content["refusal"]["reasons"]
        assert "would also take rows without a value" in reason["message"]


@pytest.mark.parametrize(
    ("item", "accepted"),
    [
        ('IFNOTFINITE(MAX("score"), 0)', True),
        ('ISFINITE(MAX("score"))', True),
        ('ISNAN((MAX("score")))', True),
        ('ISINFINITE(MAX("score") FILTER (WHERE "level" > 0))', True),
        ('IFNOTFINITE(FLOOR(MAX("score")), 0)', True),
        ('IFNOTFINITE(MAX("score") + 1, 0)', True),
        ('IFNOTFINITE(CAST(MAX("score") AS DOUBLE), 0)', True),
        # A finite marker or a conversion to one cannot be detected this way.
        ('IFNOTFINITE(MAX("level"), 0)', False),
        ('ISFINITE(MAX("user_id"))', False),
        ('ISFINITE(MAX("amount"))', False),
        ('IFNOTFINITE(CAST(MAX("score") AS LONG), 0)', False),
        ('IFNOTFINITE(MAX(CAST("score" AS LONG)), 0)', False),
        ('IFNOTFINITE(MAXLONG("score"), 0)', False),
        ('IFNOTFINITE(ROUND(MAX("score"), 1), 0)', False),
        ('IFNOTFINITE(1 / MAX("score"), 0)', False),
        # Only the first argument is checked, and missing scores can change a MIN.
        ('IFNOTFINITE(1, MAX("score"))', False),
        ('ISFINITE(MIN("score"))', False),
    ],
)
def test_an_explicit_nonfinite_check_can_handle_a_missing_maximum(
    pinot, item, accepted
):
    query = checked(select(f'{item} AS "best"'))
    result = ask(pinot, query, dry_run=True)
    assert result["status"] == ("planned" if accepted else "refused")
    if not accepted:
        [reason] = result["refusal"]["reasons"]
        assert "would also take rows without a value" in reason["message"]


def test_a_finite_double_default_is_not_an_infinity(pinot):
    fields = pinot.definitions["events"]["schema"]["dimensionFieldSpecs"]
    score = next(field for field in fields if field["name"] == "score")
    score["defaultNullValue"] = -42.0
    query = checked(select('IFNOTFINITE(MAX("score"), 0) AS "best"'))
    [reason] = ask(pinot, query, dry_run=True)["refusal"]["reasons"]
    assert "MAX(score) would also take rows without a value" in reason["message"]


def test_the_most_of_no_rows_stays_no_value_if_something_is_computed_from_it():
    rows = [row | {"level": row["platform"] == "web" or None} for row in FEW]
    known = 'MAX("level") FILTER (WHERE "level" IS NOT NULL) / 60'
    query = checked(select(f'"platform" AS "p", {known} AS "top"', by("platform")))
    assert dict(ask(holding(rows), query)["rows"])["ios"] is None


@pytest.mark.parametrize(
    ("asked", "policy", "code"),
    [
        ({"metrics": ["event_count"]}, {"max_groups": 2}, "GROUP_BUDGET_EXCEEDED"),
        # Only the model can leave out this exactness.
        (
            {"metrics": ["active_users"], "exactness": "exact"},
            {"max_sketch_state_bytes": 1024},
            "SKETCH_STATE_EXCEEDED",
        ),
    ],
)
def test_a_verified_query_over_a_limit_says_what_a_caller_can_change(
    pinot, asked, policy, code
):
    query = checked(request=asked | {"dimensions": ["city"]})
    content = ask(pinot, query, model={"policy": policy})
    [reason] = content["refusal"]["reasons"]
    assert reason["code"] == code
    assert reason["message"].endswith(
        "Use a shorter time range, or other parameters if there are any."
    )


def test_only_a_column_as_it_is_has_the_label_for_a_missing_value():
    rows = [row | {"score": None} for row in FEW]
    score = {"id": "score", "column": "score", "null_label": "no score"}
    model = {"dimensions": [*events_model()["dimensions"], score]}
    query = checked(select('"score" AS "own", MAX("score") AS "top"', by("score")))
    assert ask(holding(rows), query, model=model)["rows"] == [["no score", None]]


@pytest.mark.parametrize(
    ("call", "kind", "marker"),
    [
        ('MINLONG("amount")', "LONG", 2**63 - 1),
        ('MAXLONG("amount")', "LONG", -(2**63)),
        ('PERCENTILEEST("amount", 95)', "LONG", -(2**63)),
        ('LASTWITHTIME("amount", "ts", \'LONG\')', "LONG", -(2**63)),
        ('LASTWITHTIME("amount", "ts", \'INT\')', "INT", -(2**31)),
        ('CAST(MAX("amount") AS LONG)', "OBJECT", -(2**63)),
        ('CAST(MIN("amount") AS INT)', "OBJECT", 2**31 - 1),
        ('COALESCE(AVG("amount"), 0)', "OBJECT", "-Infinity"),
        ('PERCENTILEEST95("amount")', "LONG", -(2**63)),
        ('CAST(PERCENTILE("amount", 95) AS LONG)', "OBJECT", -(2**63)),
        ('CAST(PERCENTILETDIGEST("amount", 95) AS LONG)', "OBJECT", 0),
        ('CAST(COALESCE(MAX("amount"), 0) AS INT)', "OBJECT", -(2**31)),
        ('ROUND(AVG("amount"), 1)', "LONG", -(2**63)),
        ('ROUND(MAX("amount"), 5)', "LONG", -9223372036854775805),
        ('FROMEPOCHDAYS(MAX("amount"))', "LONG", -(2**63)),
        ('MAXLONG("amount") - MINLONG("amount")', "LONG", 1),
        ('MAXLONG("amount") / 60', "DOUBLE", -1.5372286728091293e17),
        ('GREATEST(MAX("amount"), 0)', "DOUBLE", 0.0),
        ('MAX("amount") > 5', "BOOLEAN", False),
        ('BOOL_OR("is_bot")', "BOOLEAN", False),
        # Pinot has NaN for 0 / 0, and these make a real result of it.
        ('ROUND(SUM("amount") / COUNT(*), 1)', "LONG", 0),
        ('CAST(100.0 * SUM("amount") / NULLIF(COUNT(*), 0) AS INT)', "OBJECT", 0),
        ('100 - ROUND(COUNT("amount") / CAST(COUNT(*) AS DOUBLE), 1)', "LONG", 100),
        ('INTDIV(SUM("amount"), COUNT(*))', "LONG", 0),
        ('SUM("amount") / COUNT(*) > 5', "BOOLEAN", False),
        # A CASE in an aggregate only says something about rows.
        (
            'ROUND(SUM(CASE WHEN "amount" > 5 THEN 1 ELSE 0 END) / COUNT(*), 1)',
            "LONG",
            0,
        ),
        ('MAX(CASE WHEN "amount" > 5 THEN 1 ELSE 0 END) = 1', "BOOLEAN", False),
        ('LASTWITHTIME("city", "ts", \'STRING\')', "STRING", ""),
        (
            "TODATETIME(MAXLONG(\"amount\"), 'yyyy-MM-dd')",
            "STRING",
            "-292275055-05-16",
        ),
    ],
)
def test_what_pinot_returns_for_no_rows_is_no_value(pinot, call, kind, marker):
    def answer(sql, payload):
        if call in sql:
            schema = {"columnNames": ["found", "n"], "columnDataTypes": [kind, "LONG"]}
            result = {"dataSchema": schema, "rows": [[marker, 0]]}
            payload |= {"exceptions": [], "resultTable": result}

    pinot.tamper = answer
    query = checked(select(f'{call} AS "found", {COUNT}', 'AND "amount" > 0', NOWHERE))
    assert ask(pinot, query)["rows"] == [[None, 0]]


@pytest.mark.parametrize(
    ("call", "found"),
    [
        ('CASE WHEN COUNT(*) = 0 THEN -1 ELSE MAX("amount") / 2 END', -1),
        ('CASE WHEN MAX("amount") > 100 THEN 1 ELSE 0 END', 0),
        ('CASE WHEN COUNT(*) > 0 THEN SUM("amount") / COUNT(*) ELSE 0 END', 0),
        ('SUM("amount")', 0),
        ('COUNT("amount")', 0),
    ],
)
def test_what_the_sql_says_for_no_rows_is_a_value(pinot, call, found):
    query = checked(select(f'{call} AS "found", {COUNT}', 'AND "amount" > 0', NOWHERE))
    assert ask(pinot, query)["rows"] == [[found, 0]]


@pytest.mark.parametrize(
    ("items", "rest", "added"),
    [
        # Each group has rows, and these say themselves that there are none.
        ('CAST(MAX("amount") AS LONG) AS "top"', by("city"), []),
        ('MAX("amount") AS "top", AVG("amount") AS "mean"', "", []),
        ('SUM("amount") / COUNT(*) AS "mean"', "", []),
        # One count is enough, and one that the SQL has is as good.
        (f'MAXLONG("amount") AS "a", MINLONG("amount") AS "b", {COUNT}', "", []),
        ('MAXLONG("amount") AS "a", MINLONG("amount") AS "b"', "", ["COUNT(*)"]),
        (
            'MAX("amount") FILTER (WHERE "city" = \'Rome\') / 2 AS "half"',
            by("city"),
            ["COUNT(*) FILTER (WHERE \"city\" = 'Rome')"],
        ),
        # What the SQL divides by can be 0, but not if it is a number.
        ('ROUND(MAX("amount") / 60, 1) AS "top"', by("city"), []),
        ('SUM("amount") / COUNT("amount") * 100 AS "mean"', by("city"), []),
        # This one shows that it is no number, too.
        ('ROUND_DECIMAL(COUNT(*) / SUM("amount"), 2) AS "x"', by("city"), []),
        (
            'ROUND(FLOOR(COUNT(*) / SUM("amount")), 5) AS "x"',
            by("city"),
            ['SUM("amount")'],
        ),
        ('ROUND(COUNT(*) / SUM("amount"), 1) AS "x"', by("city"), ['SUM("amount")']),
        (
            'CAST(COUNT(*) / (SUM("amount") / 60.0) AS INT) AS "x"',
            "",
            ['(SUM("amount") / 60.0)'],
        ),
        # Here, x / 0 is Infinity, and a number divided by that is 0.
        ('COUNT(*) / (COUNT(*) / SUM("amount")) AS "x"', "", ['SUM("amount")']),
        # Pinot compares the DOUBLE sum differently with 0 and 0.0 in NULLIF.
        (
            'ROUND(COUNT(*) / COALESCE(NULLIF(SUM("amount"), 0), 1), 1) AS "x"',
            "",
            ['COALESCE(NULLIF(SUM("amount"), 0), 1)'],
        ),
        (
            'ROUND(COUNT(*) / COALESCE(NULLIF(SUM("amount"), 0.0), 1), 1) AS "x"',
            "",
            ['COALESCE(NULLIF(SUM("amount"), 0.0), 1)'],
        ),
        ('IFNOTFINITE(COUNT(*) / SUM("amount"), -1) AS "x"', "", []),
        ('ISFINITE(COUNT(*) / SUM("amount")) AS "x"', "", []),
        ('IFNOTFINITE((AVG("amount")), 0) AS "x"', "", []),
        ('IFNOTFINITE(DIV(COUNT(*), SUM("amount")), -1) AS "x"', "", []),
        ('DIV(COUNT(*), DIV(COUNT(*), SUM("amount"))) AS "x"', "", ['SUM("amount")']),
        ('ROUND(SUM("amount") / GREATEST(COUNT(*), 1), 1) AS "x"', "", []),
        # It is what the SQL really divides by. Rounded, that can be 0 instead of 0.4.
        (
            'ROUND(COUNT(*) / ROUND_DECIMAL(SUM("amount") / 60.0, 2), 1) AS "x"',
            by("city"),
            ['ROUND_DECIMAL(SUM("amount") / 60.0, 2)'],
        ),
        (
            'ROUND(COUNT(*) / CAST(SUM("amount") / 60 AS LONG), 1) AS "x"',
            by("city"),
            ['CAST((SUM("amount") / 60) AS BIGINT)'],
        ),
        (
            'ROUND(COUNT(*) / CAST(ABS(SUM("amount")) AS INT), 1) AS "x"',
            by("city"),
            ['CAST(ABS(SUM("amount")) AS INT)'],
        ),
        (
            'ROUND(COUNT(*) / (SUM("amount") * -1), 1) AS "x"',
            by("city"),
            ['(SUM("amount") * -1)'],
        ),
        (
            'ROUND(COUNT(*) / GREATEST(SUM("amount"), 0), 1) AS "x"',
            by("city"),
            ['GREATEST(SUM("amount"), 0)'],
        ),
        (
            'ROUND(COUNT(*) / SQRT(ABS(SUM("amount"))), 1) AS "x"',
            by("city"),
            ['SQRT(ABS(SUM("amount")))'],
        ),
        (
            'ROUND(9 / FLOOR(GREATEST(COUNT(*), 1) / 100.0), 1) AS "x"',
            by("city"),
            ["FLOOR(GREATEST(COUNT(*), 1) / 100.0)"],
        ),
        # These have no number for 0 either.
        ('ROUND(MOD(9, SUM("amount")), 1) AS "x"', by("city"), ['SUM("amount")']),
        ('ROUND(LN(SUM("amount")), 1) AS "x"', by("city"), ['SUM("amount")']),
        # A single row has no spread.
        ('ROUND(STDDEV_SAMP("amount"), 1) AS "x"', by("city"), ["COUNT(*) > 1"]),
        ('STDDEV_SAMP("amount") AS "x"', by("city"), []),
        ('IFNOTFINITE(STDDEV_SAMP("amount"), 0) AS "x"', by("city"), []),
        ('ISFINITE(VAR_SAMP("amount")) AS "x"', "", []),
        ('ISINFINITE(COVAR_SAMP("amount", "amount")) AS "x"', "", []),
        ('ISNAN(STDDEV_POP("amount")) AS "x"', "", []),
        (
            'IFNOTFINITE((STDDEV_SAMP("amount") FILTER (WHERE "amount" > 1)), 0) '
            'AS "x"',
            "",
            [],
        ),
        ('IFNOTFINITE(ABS(STDDEV_SAMP("amount") + 1), 0) AS "x"', "", []),
        ('IFNOTFINITE(SQRT(COUNT(*) / SUM("amount")), 0) AS "x"', "", []),
        ('ISFINITE(CAST(AVG("amount") AS DOUBLE)) AS "x"', "", []),
        # ROUND can hide an Infinity before the explicit check sees it.
        (
            'IFNOTFINITE(ROUND(STDDEV_SAMP("amount"), 1), 0) AS "x"',
            "",
            ["COUNT(*) > 1"],
        ),
        ('IFNOTFINITE(1 / AVG("amount"), 0) AS "x"', "", ["COUNT(*)"]),
        ('IFNOTFINITE(MAXLONG("amount"), 0) AS "x"', "", ["COUNT(*)"]),
        (
            'IFNOTFINITE(1.0, ROUND(STDDEV_SAMP("amount"), 1)) AS "x"',
            "",
            ["CASE WHEN ISFINITE(1.0) = 0 THEN COUNT(*) > 1 ELSE 1 END"],
        ),
    ],
)
def test_a_count_is_only_added_where_the_result_does_not_tell(
    pinot, items, rest, added
):
    if rest:
        items = f'"city" AS "city", {items}'
    query = checked(select(items, 'AND "amount" > 0', rest))
    sql = ask(pinot, query, dry_run=True)["plan"]["sql"]
    selected, _ = re.split(r'\s+FROM "events"', sql)
    more = selected.removeprefix(f"SELECT {items}")
    assert re.findall(r', (.+?) AS "__pinot_evidence_\d+"', more) == added
    assert more.count(' AS "') == len(added)


def test_a_compound_divisor_keeps_the_sign_change_inside_it():
    rows = [
        {"ts": FIRST, "amount": 3, "is_bot": False},
        {"ts": FIRST + 1, "amount": -4, "is_bot": False},
        {"ts": LAST},
    ]
    # SUM is -1, so removing ABS would turn the divisor from 2 into 0.
    item = 'ROUND(COUNT(*) / (ABS(SUM("amount")) + 1), 1) AS "each"'
    assert ask(holding(rows), checked(select(item)))["rows"] == [[1]]


@pytest.mark.parametrize(
    "divisor",
    [
        'ROUND(SUM("amount"), 5)',
        'CAST(AVG("amount") AS INT)',
        'FLOOR(AVG("amount"))',
        '(-SUM("amount") + 1)',
        '(SUM("amount") - {{x}})',
    ],
)
def test_the_divisor_itself_can_be_zero(pinot, divisor):
    item = f'ROUND(COUNT(*) / {divisor}, 1) AS "each"'
    params = [{"name": "x", "type": "number", "minimum": 0, "maximum": 9}]
    query = checked(
        select(item, 'AND "amount" <> 0'),
        parameters=params if "{{x}}" in divisor else [],
    )
    values = {"x": 1} if "{{x}}" in divisor else {}
    plan = ask(pinot, query, parameters=values, dry_run=True)["plan"]
    assert plan["sql"].count(divisor.replace("{{x}}", "1")) == 2


def test_only_the_selected_coalesce_argument_needs_rows():
    rows = [
        {"ts": FIRST, "amount": 3, "city": "Bonn", "is_bot": False},
        {"ts": FIRST + 1, "amount": -3, "city": "Bonn", "is_bot": False},
        {"ts": LAST},
    ]
    bonn = """MAX("amount") FILTER (WHERE "city" = 'Bonn')"""
    rome = """MAX("amount") FILTER (WHERE "city" = 'Rome')"""
    ratio = 'ROUND(COUNT(*) / SUM("amount"), 1)'
    items = [
        f'COALESCE({bonn}, {rome}) AS "first"',
        f'COALESCE({rome}, {bonn}) AS "empty"',
        f'COALESCE({bonn}, {ratio}) AS "unused"',
        f'COALESCE(NULL, {bonn}, {rome}) AS "second"',
        f'COALESCE(NULLIF(COUNT(*), COUNT(*)), {bonn}, {rome}) AS "later"',
    ]
    query = checked(select(", ".join(items), 'AND "amount" <> 0'))
    # With null handling off, even an empty MAX supplies a non-null marker.
    assert ask(holding(rows), query)["rows"] == [[3, None, 3, 3, 3]]


@pytest.mark.parametrize("literal", [-(2**31), 2**31 - 1, -(2**63), 2**63 - 1])
@pytest.mark.parametrize(
    "choice",
    [
        'CASE WHEN COUNT(*) = 0 THEN {literal} ELSE MAX("amount") END',
        'CASE WHEN COUNT(*) > 0 THEN MAX("amount") ELSE {literal} END',
        'CASE COUNT(*) WHEN 0 THEN {literal} WHEN 1 THEN MAX("amount") ELSE 1 END',
        'CASE WHEN MAX("amount") > 100 THEN 1 ELSE {literal} END',
    ],
)
def test_a_case_can_explicitly_return_an_integer_boundary(pinot, literal, choice):
    item = choice.format(literal=literal)
    query = checked(select(f'{item} AS "found", {COUNT}', 'AND "amount" > 0', NOWHERE))
    assert ask(pinot, query)["rows"] == [[literal, 0]]


@pytest.mark.parametrize(
    "choice",
    [
        'CASE WHEN COUNT(*) = 0 THEN -2147483648 ELSE MAX("level") END',
        'CASE WHEN COUNT(*) > 0 THEN MAX("level") ELSE -2147483648 END',
        'CASE WHEN COUNT(*) > 0 THEN MAX("level") ELSE CAST(-2147483648.5 AS INT) END',
        'COALESCE(CASE WHEN COUNT(*) > 0 THEN MAX("level") ELSE -2147483648 END, 0)',
        'FLOOR(CASE WHEN COUNT(*) > 0 THEN MAX("level") ELSE -2147483647.5 END)',
        'CASE WHEN COUNT(*) > 0 THEN MAX("level") ELSE FLOOR(-2147483647.5) END',
        'CASE WHEN COUNT(*) > 0 THEN MAX("level") ELSE COALESCE(-2147483648, 0) END',
        'CASE WHEN COUNT(*) > 0 THEN MAX("level") ELSE {{x}} END',
    ],
)
def test_a_case_distinguishes_a_literal_from_the_same_stored_marker(choice):
    pinot = holding([row | {"level": None} for row in FEW])
    params = [{"name": "x", "type": "integer", "minimum": -(2**31), "maximum": 0}]
    values = {"x": -(2**31)} if "{{x}}" in choice else {}
    for rule, expected in [(NOWHERE, -(2**31)), ("", None)]:
        sql = select(f'{choice} AS "top"', rule)
        query = checked(sql, parameters=params if values else [])
        assert ask(pinot, query, parameters=values)["rows"] == [[expected]]


@pytest.mark.parametrize("literal", ["'null'", " CAST('null' AS STRING)"])
def test_nested_case_tests_are_not_sources_of_the_result(literal):
    rows = [
        {"ts": FIRST + i, "country": country, "is_bot": False}
        for i, country in enumerate(["US", "CA", "DE"])
    ]
    pinot = holding([*rows, {"ts": LAST}])
    items = f"""CASE WHEN "country" = 'US' THEN "level"
                     ELSE CASE WHEN "country" = 'CA' THEN 0 ELSE -2147483648 END
                END AS "top",
                "country",
                CASE WHEN "country" = 'US' THEN{literal} ELSE "city" END AS "place" """
    query = checked(select(items, 'ORDER BY "country"'))
    assert ask(pinot, query)["rows"] == [
        [0, "CA", None],
        [-(2**31), "DE", None],
        [None, "US", "null"],
    ]


def test_distinct_does_not_split_equal_case_literals():
    items = """DISTINCT CASE "country" WHEN 'US' THEN -2147483648
                 WHEN 'GB' THEN -2147483648 ELSE "level" END AS "top" """
    query = checked(select(items, """AND "country" IN ('US', 'GB') ORDER BY "top" """))
    assert ask(holding(FEW), query)["rows"] == [[-(2**31)]]


@pytest.mark.parametrize("value", ["CAST(0 AS INT)", "{{x}}"])
def test_distinct_keeps_equal_results_from_a_case_and_a_column_together(value):
    pinot = holding([row | {"level": 0} for row in FEW])
    choice = f"""CASE WHEN "country" = 'US' THEN {value} ELSE "level" END"""
    where = """AND "country" IN ('US', 'GB') ORDER BY "top" """
    sql = select(f'DISTINCT {choice} AS "top"', where)
    params = [{"name": "x"} | UP_TO_9] if value == "{{x}}" else []
    given = {"x": 0} if params else {}
    assert ask(pinot, checked(sql, parameters=params), parameters=given)["rows"] == [
        [0]
    ]


def test_a_case_argument_only_counts_if_it_supplies_the_marker():
    rows = [
        {"ts": FIRST + i, "country": country, "is_bot": False}
        for i, country in enumerate(["US", "CA"])
    ]
    pinot = holding([*rows, {"ts": LAST}])
    choice = """CASE WHEN "country" = 'US' THEN -2147483648 ELSE "level" END"""
    items = f"""MAX({choice}) AS "top",
                MAX({choice}) FILTER (WHERE "country" = 'CA') AS "stored",
                MAX({choice}) FILTER (WHERE "country" = 'DE') AS "empty" """
    assert ask(pinot, checked(select(items)))["rows"] == [[-(2**31), None, None]]
    other = choice.replace("-2147483648", "1")
    choices = f"""LEAST(3, {choice}) AS "low", LEAST({other}, "level") AS "other",
                  GREATEST({choice}, -2147483648) AS "high" """
    query = checked(select(choices, 'ORDER BY "country"'))
    assert ask(pinot, query)["rows"] == [
        [None, None, None],
        [-(2**31), None, -(2**31)],
    ]


def test_a_grouped_case_keeps_one_row_per_key():
    rows = [
        {"ts": FIRST + i, "country": country, "is_bot": False}
        for i, country in enumerate(["CA", "US", "GB"])
    ]
    item = """CASE WHEN "country" = 'US' THEN -2147483648 ELSE "level" END AS "top" """
    query = checked(select(f"{item}, {COUNT}", "GROUP BY 1 ORDER BY 1"))
    assert ask(holding([*rows, {"ts": LAST}]), query)["rows"] == [[-(2**31), 3]]


@pytest.mark.parametrize("bad", [None, 2, "bad", "1.0", False])
def test_a_case_needs_a_valid_marker_check(bad):
    def corrupt(sql, payload):
        if ' AS "top"' in sql and not sql.startswith("EXPLAIN"):
            payload["resultTable"]["rows"][0][-1] = bad

    pinot = holding([row | {"level": None} for row in FEW])
    pinot.tamper = corrupt
    item = 'CASE WHEN COUNT(*) > 0 THEN MAX("level") ELSE -2147483648 END AS "top"'
    result = ask(pinot, checked(select(item)))
    assert result["incomplete"]["code"] == "UNVERIFIABLE_RESPONSE"
    assert "rows" not in result


def test_only_the_selected_case_result_needs_evidence(pinot):
    # For the same 0 / 0, Pinot gives 0 after ROUND. The other 0 is intentional.
    ratio = "ROUND(0.0 * COUNT(*) / COUNT(*), 1)"
    items = (
        f'CASE WHEN COUNT(*) = 0 THEN {ratio} ELSE 0 END AS "active", '
        f'CASE WHEN COUNT(*) > 0 THEN {ratio} ELSE 0 END AS "inactive"'
    )

    def rounded(sql, payload):
        if ' AS "active"' in sql and not sql.startswith("EXPLAIN"):
            payload["resultTable"]["rows"][0][0] = 0

    pinot.tamper = rounded
    assert ask(pinot, checked(select(items, NOWHERE)))["rows"] == [[None, 0]]


def _added(pinot, item, **more):
    """List what the server adds to the select list of a query."""
    params = [{"name": "x"} | UP_TO_9] if "{{x}}" in item else []
    query = checked(select(f'{item} AS "it"', 'AND "amount" > 0'), parameters=params)
    sql = ask(pinot, query, dry_run=True, **more)["plan"]["sql"]
    added = sql.partition(' AS "it"')[2].partition("FROM ")[0]
    return re.findall(r', (.+?) AS "__pinot_evidence_\d+"', added)


@pytest.mark.parametrize(
    "choice",
    [
        # Pinot has no TEXT, which is what others call this type.
        "CASE WHEN CAST(COUNT(*) AS STRING) != '0' THEN THIS END",
        "CASE COUNT(*) WHEN 0 THEN OTHER WHEN {{x}} THEN THIS ELSE OTHER END",
        "case when COUNT(*) FILTER (WHERE \"city\" NOT IN ('END', 'a THEN b')) > 0 "
        "then THIS else OTHER end",
        'CASE WHEN SUM(CASE WHEN "amount" > 5 THEN 1 ELSE 0 END) > 9 THEN THIS '
        "WHEN COUNT(*) > 5 THEN OTHER ELSE OTHER END",
    ],
)
def test_the_choice_of_a_case_is_copied_as_its_owner_wrote_it(pinot, choice):
    item = choice.replace("THIS", 'ROUND(MAX("amount"), 1)').replace("OTHER", "5")
    given = {"x": 9} if "{{x}}" in choice else {}
    same = choice.replace("THIS", "1").replace("OTHER", "0").replace("{{x}}", "9")
    assert _added(pinot, item, parameters=given) == [
        f"CASE WHEN ({same}) = 1 THEN COUNT(*) ELSE 1 END"
    ]


def test_each_case_around_a_result_is_copied(pinot):
    result = 'CASE WHEN COUNT(*) > 4 THEN ROUND(MAX("amount"), 1) ELSE 5 END'
    item = (
        "CASE WHEN COUNT(*) > 1 THEN 1 ELSE 2 END + "
        f"CASE WHEN COUNT(*) > 3 THEN {result} ELSE 6 END"
    )
    assert _added(pinot, item) == [
        "CASE WHEN (CASE WHEN COUNT(*) > 3 THEN 1 ELSE 0 END) = 1 THEN "
        "CASE WHEN (CASE WHEN COUNT(*) > 4 THEN 1 ELSE 0 END) = 1 THEN COUNT(*) "
        "ELSE 1 END ELSE 1 END"
    ]


def test_an_unrelated_case_cannot_hide_a_zero_divisor(pinot):
    def answer(sql, payload):
        if ' AS "ratio"' in sql:
            schema = {
                "columnNames": ["ratio", "__pinot_evidence_1"],
                "columnDataTypes": ["DOUBLE", "DOUBLE"],
            }
            result = {"dataSchema": schema, "rows": [[0.0, 0.0]]}
            payload |= {"exceptions": [], "resultTable": result}

    pinot.tamper = answer
    item = (
        'ROUND(0.0 * COUNT(*) / SUM("amount"), 1) + '
        'CASE WHEN COUNT(*) > 0 THEN 0 ELSE 1 END AS "ratio"'
    )
    assert ask(pinot, checked(select(item)))["rows"] == [[None]]


def test_each_filter_needs_rows_of_its_own():
    rows = [
        {"ts": FIRST, "amount": 9, "city": "Bonn", "is_bot": False},
        {"ts": FIRST + 1, "amount": 4, "city": "Oslo", "is_bot": False},
        {"ts": LAST},
    ]

    def top(city):
        return f"""CAST(MAX("amount") FILTER (WHERE "city" = '{city}') AS LONG)"""

    def without_null(sql, payload):
        # Pinot has the end of the type there, and calculates with it.
        if ' AS "one"' in sql and not sql.startswith("EXPLAIN"):
            for row in payload["resultTable"]["rows"]:
                row[:] = [-(2**63) + 9 if cell is None else cell for cell in row]

    pinot = holding(rows)
    pinot.tamper = without_null
    both = f'{top("Bonn")} - {top("Oslo")} AS "both"'
    one = f'{top("Bonn")} - {top("Rome")} AS "one"'
    query = checked(select(f"{both}, {one}", 'AND "amount" > 0'))
    assert ask(pinot, query)["rows"] == [[5, None]]


@pytest.mark.parametrize(
    ("divisor", "found"),
    [
        (4, 7),
        (2.5, 7),
        # Pinot writes a decimal as text.
        ("12.50", 7),
        (0.0, None),
        ("0", None),
        ("-Infinity", None),
        ("NaN", None),
    ],
)
def test_a_rounded_ratio_is_no_value_if_it_is_divided_by_0(pinot, divisor, found):
    def answer(sql, payload):
        if ' AS "each"' in sql:
            names = ["each", "__pinot_evidence_1"]
            schema = {"columnNames": names, "columnDataTypes": ["LONG", "OBJECT"]}
            result = {"dataSchema": schema, "rows": [[7, divisor]]}
            payload |= {"exceptions": [], "resultTable": result}

    pinot.tamper = answer
    each = 'ROUND(COUNT(*) / SUM_PRECISION("amount"), 1) AS "each"'
    assert ask(pinot, checked(select(each)))["rows"] == [[found]]


@pytest.mark.parametrize(("least", "found"), [("0", 1), ("1e9", None)])
def test_a_parameter_can_be_a_part_of_what_the_sql_divides_by(pinot, least, found):
    amounts = 'SUM("amount") FILTER (WHERE "amount" >= {{least}})'
    each = f'CAST({amounts} / ({amounts} * {{{{times}}}}) AS INT) AS "each"'
    allowed = {"type": "number", "minimum": 0, "maximum": 1e9}
    names = [{"name": name} | allowed for name in ("least", "times")]
    query = checked(select(each, 'AND "amount" > 0'), parameters=names)
    given = {"least": least, "times": "1"}
    assert ask(pinot, query, parameters=given)["rows"] == [[found]]


def test_a_number_computed_from_a_missing_value_is_no_value(pinot):
    query = checked(select('ABS("level") AS "size"', 'ORDER BY "ts"'))
    content = ask(pinot, query, limit=1000)
    levels = [row["level"] for row in seen()]
    assert content["status"] == "refused" or content["rows"] == [
        [None if level is None else abs(level)] for level in levels
    ]


def values_of(column):
    """List the values that the events have in a column."""
    return [row[column] for row in seen() if row[column] is not None]


BELOW = sum(level < 0 for level in values_of("level"))
SHORT = sum(time < 100 for time in values_of("duration_ms"))


@pytest.mark.parametrize(
    ("item", "rule", "number"),
    [
        ('SUM("level")', "", sum(values_of("level"))),
        ('COUNT("country")', "", len(values_of("country"))),
        ("COUNT(*)", 'AND "level" < 0', BELOW),
        ('DISTINCTCOUNT("user_id")', "", len(set(values_of("user_id")))),
        ('COUNT(*) FILTER (WHERE "duration_ms" < 100)', "", SHORT),
        ('SUM(CASE WHEN "duration_ms" < 100 THEN 1 ELSE 0 END)', "", SHORT),
    ],
)
def test_sql_does_not_take_a_missing_value_for_a_real_one(pinot, item, rule, number):
    content = ask(pinot, checked(select(f'{item} AS "n"', rule)))
    assert content["status"] == "refused" or content["rows"] == [[number]]


ABOVE = [level for level in values_of("level") if level > 0]
HOME = [row["level"] or 0 for row in seen() if row["country"] == "US"]


@pytest.mark.parametrize("nulls", [True, False])
@pytest.mark.parametrize(
    ("item", "rule", "number"),
    [
        ('AVG("level") FILTER (WHERE "level" > 0)', "", sum(ABOVE) / len(ABOVE)),
        # This engine has a 0 where a CASE without an ELSE stands for no value.
        ('AVG(CASE WHEN "level" > 0 THEN "level" END)', "", sum(ABOVE) / len(ABOVE)),
        ("COUNT(CASE WHEN \"country\" = 'US' THEN 1 END)", "", len(HOME)),
        ('SUM(CASE WHEN "country" = \'US\' THEN "level" END)', "", sum(HOME)),
        ("COUNT(*)", 'AND "country" IS NOT NULL', len(values_of("country"))),
        (
            'SUM(CASE WHEN "country" IS NULL THEN 1 ELSE 0 END)',
            "",
            len(seen()) - len(values_of("country")),
        ),
    ],
)
def test_case_and_null_stand_for_the_right_rows(nulls, item, rule, number):
    content = ask(holding(ROWS, nulls=nulls), checked(select(f'{item} AS "n"', rule)))
    right = [[pytest.approx(number)]]
    assert content["status"] == "refused" or content["rows"] == right


def test_a_large_sum_keeps_all_its_digits():
    large = 2**53 - 1
    rows = [{"ts": FIRST, "amount": large, "is_bot": False}, {"ts": LAST}]
    content = ask(holding(rows), checked(select('SUM("amount") AS "total"')))
    assert content["rows"] == [[large]]


@pytest.mark.parametrize("total", [-(2**31) - 1, -(2**31), -(2**31) + 1])
def test_a_sum_can_equal_another_types_missing_value(total):
    rows = [
        {"ts": FIRST, "amount": total // 2, "is_bot": False},
        {"ts": FIRST + 1, "amount": total - total // 2, "is_bot": False},
        {"ts": LAST},
    ]
    query = checked(select(f'SUM("amount") AS "total", {COUNT}'))
    content = ask(holding(rows), query)
    assert content["status"] == "complete"
    assert content["rows"] == [[total, 2]]


@pytest.mark.parametrize("stamp", [0, 1, 3723123, 3600000, -1])
@pytest.mark.parametrize("offset", [0, -7, 5.5])
def test_only_the_epoch_is_a_missing_timestamp(stamp, offset):
    # The broker's local time has no offset in it. Both 00:00 and 01:00
    # could spell the epoch, but only one stored millisecond value does.
    from datetime import timedelta, timezone

    from semantic_pinot import _time_text

    shown = _time_text(stamp, timezone(timedelta(hours=offset)))
    rows = [
        {"ts": FIRST, "city": "Bonn", "stamp": stamp, "is_bot": False},
        {"ts": LAST},
    ]
    pinot = holding(rows)

    def local_time(sql, payload):
        if ' AS "at"' in sql and not sql.startswith("EXPLAIN"):
            payload["resultTable"]["rows"][0][1] = shown

    pinot.tamper = local_time
    query = checked(select('"city" AS "city", "stamp" AS "at"', 'ORDER BY "city"'))
    content = ask(pinot, query)
    assert content["status"] == "complete"
    assert content["rows"] == [["Bonn", shown if stamp else None]]
    assert [item["name"] for item in content["columns"]] == ["city", "at"]


def test_empty_filtered_aggregate_needs_its_own_input_count():
    rows = [
        {"ts": FIRST, "amount": 2**31 - 1, "city": "Bonn", "is_bot": False},
        {"ts": FIRST + 1, "amount": 123, "city": "Oslo", "is_bot": False},
        {"ts": LAST},
    ]
    pinot = holding(rows)

    # Pinot casts the empty minimum (+Infinity) to the largest INT.
    def cast_min(sql, payload):
        if ' AS "low"' in sql and not sql.startswith("EXPLAIN"):
            table = payload["resultTable"]
            table["dataSchema"]["columnDataTypes"][1] = "OBJECT"
            for row in table["rows"]:
                row[1] = 2**31 - 1

    pinot.tamper = cast_min
    item = """CAST(MIN("amount") FILTER (WHERE "city" = 'Bonn') AS INT) AS "low" """
    query = checked(
        select(f'"city" AS "city", {item}, {COUNT}', 'AND "amount" > 0', by("city"))
    )
    content = ask(pinot, query)
    assert content["status"] == "complete"
    assert content["rows"] == [["Bonn", 2**31 - 1, 1], ["Oslo", None, 1]]


@pytest.mark.parametrize(
    ("call", "kind", "rows", "expected"),
    [
        ('MAXLONG("user_id")', "LONG", 1, None),
        ('MAXLONG("amount")', "LONG", 1, -(2**63)),
        ('MAXLONG("amount")', "LONG", 0, None),
        ('CAST(MAXLONG("amount") AS LONG)', "OBJECT", 0, None),
        ('COALESCE(MAXLONG("amount"), 0)', "OBJECT", 0, None),
        ('COALESCE(MAXLONG("amount"), 0)', "OBJECT", 1, -(2**63)),
    ],
)
def test_an_empty_marker_can_also_be_a_stored_long(pinot, call, kind, rows, expected):
    def answer(sql, payload):
        if call in sql:
            schema = {"columnNames": ["found", "n"], "columnDataTypes": [kind, "LONG"]}
            result = {"dataSchema": schema, "rows": [[-(2**63), rows]]}
            payload |= {"exceptions": [], "resultTable": result}

    pinot.tamper = answer
    query = checked(select(f'{call} AS "found", {COUNT}', 'AND "amount" IS NOT NULL'))
    content = ask(pinot, query)
    assert content["rows"] == [[expected, rows]]


def test_only_the_matching_filtered_rows_count_as_input():
    rows = [
        {"ts": FIRST, "amount": 2**31 - 1, "city": "FROM (Bonn)", "is_bot": False},
        {"ts": LAST},
    ]
    param = {"name": "town", "dimension": "city"}
    item = 'CAST(MIN("amount") FILTER (WHERE ("city" = {{town}})) AS INT)'
    query = checked(
        select(f'{item} AS "__pinot_evidence_1"', 'AND "amount" > 0'),
        parameters=[param],
    )
    pinot = holding(rows)
    planned = ask(pinot, query, parameters={"town": "FROM (Bonn)"}, dry_run=True)
    sql = planned["plan"]["sql"]
    assert sql.count("""FILTER (WHERE ("city" = 'FROM (Bonn)'))""") == 2
    assert sql.count('AS "__pinot_evidence_1"') == 1
    assert ask(pinot, query, parameters={"town": "FROM (Bonn)"})["rows"] == [
        [2**31 - 1]
    ]


def test_a_missing_time_is_no_value():
    rows = [{"ts": FIRST, "city": "Bonn", "is_bot": False}, {"ts": LAST}]
    query = checked(select('"city" AS "city", "stamp" AS "at"', 'ORDER BY "city"'))
    assert ask(holding(rows), query)["rows"] == [["Bonn", None]]


def test_a_value_like_the_label_for_missing_ones_is_told_from_them():
    rows = [row | {"country": row["country"] and "unknown"} for row in FEW]
    dimensions = events_model()["dimensions"]
    dimensions[2]["null_label"] = "unknown"
    query = checked(select(f'"country" AS "country", {COUNT}', by("country")))
    content = ask(holding(rows), query, model={"dimensions": dimensions})
    names = [line[0] for line in content["rows"]]
    assert len(set(names)) == len(names) or content.get("notices")


def test_a_rule_for_a_dimension_goes_with_sql_that_splits_by_it(pinot):
    rule = {"id": "apps", "text": "Apps send late.", "applies_to": ["platform"]}
    query = checked(select(f'"platform" AS "platform", {COUNT}', by("platform")))
    content = ask(pinot, query, model={"rules": [rule]})
    assert "Apps send late." in content.get("notices", [])


def test_an_estimate_in_sql_is_named(pinot):
    users = 'DISTINCTCOUNTHLL("user_id", 12) AS "users"'
    query = checked(select(f"{COUNT}, {users}", 'AND "user_id" > 0'))
    [estimate] = ask(pinot, query)["approximation"]
    assert estimate == {"metric": "users", "method": "DISTINCTCOUNTHLL"}


HIGH = {"dimension": "level", "op": "gte", "values": ["high"]}


@pytest.mark.parametrize(
    "rule", [HIGH, {"dimension": "country", "op": "gt", "values": ["DE"]}]
)
def test_a_saved_filter_that_does_not_fit_its_column_is_refused(pinot, rule):
    request = {"metrics": ["event_count"], "filters": [rule]}
    assert ask(pinot, checked(request=request))["status"] == "refused"


# Validate: a healthy model has no findings, and a mistake has one that names its place.

DAILY = {"batch_grain": "day", "batch_zone": "America/New_York"}


def healthy(**changes):
    """Write a model that fits the events, so that there is nothing to say about it."""
    return events_model(**dataset(**DAILY) | changes)


# Nothing says here how whole days get into the table, and that brings a warning.
UNSURE = events_model(**dataset(column="day", zone="UTC"))


def timed(**changes):
    """Write the healthy model with something else about its time column."""
    return events_model(**dataset(**DAILY | changes))


def edited(part, name, **changes):
    """Write the healthy model with a change in one of its parts."""
    model = healthy()
    [item] = [item for item in model[part] if item["id"] == name]
    item |= changes
    return model


def filtered(dimension, op, *values):
    """Write the dataset of the healthy model with one more default filter."""
    whole = healthy()["dataset"]
    rule = {"id": "more", "dimension": dimension, "op": op, "values": [*values]}
    filters = [*whole["default_filters"], rule | {"text": "Some rows are left out."}]
    return whole | {"default_filters": filters}


def asking(*queries, **more):
    """Write the healthy model with verified queries."""
    return healthy(verified_queries=[*queries], **more)


def validate(pinot, model, now=END):
    """List the findings about a model as the command prints them."""
    loaded = Loaded({"m.json": Model.model_validate_json(json.dumps(model))}, {})
    service = Service(loaded, pinot, now=lambda: now, drafts=True)
    return [
        f"{'error' if item.is_error else 'warning'}: {item.place}: {item.text}"
        for item in check(service, loaded.models["m.json"])
    ]


ANY_LEVEL = {"dimension": "level", "op": "gt", "values": [-10]}
US = {"dimension": "country", "values": ["us"]}
NOT_US = [US | {"op": "ne", "values": [text]} for text in ("us", "US")]
TIMELESS = {
    "table": "events",
    "default_filters": healthy()["dataset"]["default_filters"],
}
PARAMETERS = [
    {"name": "platform", "dimension": "platform"},
    {"name": "level", "dimension": "level"},
    {"name": "least", "type": "integer", "minimum": 0.5, "maximum": 9},
    {"name": "most", "type": "number", "minimum": 0.5, "maximum": 1},
]
RULES = (
    'AND "platform" IN ({{platform}}) AND "level" = {{level}} '
    'AND "amount" >= {{least}} AND "score" BETWEEN 0 AND {{most}}'
)
MEAN_LEVEL = checked(select('AVG("level") AS "n"'))


@pytest.mark.parametrize(
    "model",
    [
        healthy(),
        healthy(policy={"max_groups": 5}),
        healthy(dataset=TIMELESS),
        timed(column="seconds"),
        timed(column="stamp", range_required=False),
        events_model(),
        timed(column="day", zone="UTC", batch_zone="UTC"),
        events_model(**dataset(column="day", zone="UTC", completeness_lag="PT2H")),
        timed(column="ts_hour", resolution="hour"),
        timed(bucket_columns=[{"column": "ts_hour", "grain": "hour"}]),
        timed(bucket_columns=[{"column": "day", "grain": "day"}]),
        edited("dimensions", "country", value_aliases={"de": "DE", "England": "GB"}),
        edited("dimensions", "country", value_aliases={"America": ["us", "US"]}),
        edited("measures", "web_events", filters=[ANY_LEVEL]),
        edited("measures", "web_events", filters=NOT_US),
        # What a default filter leaves out is in no result.
        edited("dimensions", "platform", values=["web", "ios"], value_aliases={})
        | {"dataset": filtered("platform", "ne", "android")},
        asking(MEAN_LEVEL, dataset=filtered("level", "gte", 1)),
        asking(MEAN_LEVEL, dataset=filtered("level", "in", 1, 2)),
        # The stored defaults and an empty text stand for rows without a value.
        asking(counting("\"platform\" NOT IN ('web', 'null', '')")),
        asking(counting('"ts" > 0 AND "ts" <> -9223372036854775808 AND "ts" > "day"')),
        asking(counting('"ts" >= {{x}}', type="integer", minimum=1, maximum=LAST)),
        asking(counting("LOWER(\"country\") = 'us' AND \"city\" LIKE 'City%'")),
        asking(
            checked(select(COUNT, RULES), parameters=PARAMETERS),
            checked(
                id="by_day",
                request={"metrics": ["event_count"], "time": {"grain": "day"}},
                parameters=[{"name": "city", "dimension": "city", "required": False}],
            ),
        ),
    ],
)
def test_validate_has_nothing_to_say_about_a_healthy_model(small, model):
    assert validate(small, model) == []


@pytest.mark.parametrize("parts", [("realtime",), ("offline", "realtime")])
def test_validate_asks_for_no_batches_of_a_stream(parts):
    pinot = FakePinot()
    pinot.add(events_table(parts=parts), [], FEW)
    pinot.fresh = END - MINUTE
    assert validate(pinot, events_model()) == []


LEAST = {"type": "number", "minimum": 0.1, "maximum": 1}


@pytest.mark.parametrize(
    "model",
    [
        events_model(**dataset(complete_through="clock")),
        healthy(policy={"max_time_range": "PT12H"}),
        healthy(policy={"max_time_range": "PT20M"}),
        healthy(dimensions=[*events_model()["dimensions"], STAMP]),
        edited("metrics", "event_count", description="Tasks in the state TODO."),
        asking(counting('"score" > {{x}}', **LEAST)),
        asking(
            counting('"stamp" <> 0 AND "stamp" < {{x}}', dimension="stamp"),
            dimensions=[*events_model()["dimensions"], STAMP],
        ),
    ],
    ids=[
        "clock",
        "short ranges",
        "very short ranges",
        "a time to filter by",
        "todo",
        "decimal limits",
        "a time as a parameter",
    ],
)
def test_validate_has_no_false_alarms(small, model):
    assert validate(small, model) == []


def split_by(grain):
    """Write a verified query that is a saved request with a grain."""
    return checked(request={"metrics": ["event_count"], "time": {"grain": grain}})


# What a table has that began today, at two in the afternoon.
TODAY = LAST + 14 * DAY // 24
NEW = [row for row in ROWS if LAST <= row["ts"] < TODAY]


@pytest.mark.parametrize(
    "time",
    [{}, {"column": "day", "zone": "UTC", "batch_grain": "day"}],
    ids=["any time", "whole days"],
)
@pytest.mark.parametrize(
    "query",
    [counting(), counting('"city" = {{x}}', dimension="city"), split_by("day")],
    ids=["a count", "a parameter", "by day"],
)
def test_validate_tries_a_query_before_the_table_has_a_whole_day(query, time):
    model = events_model(**dataset(**time), verified_queries=[query])
    assert validate(holding(NEW), model, now=TODAY) == []


def test_validate_finds_an_empty_query_before_the_table_has_a_whole_day():
    model = events_model(verified_queries=[checked(select(COUNT, NOWHERE))])
    lines = validate(holding(NEW), model, now=TODAY)
    assert any("it finds nothing in 2026-11-07T" in line for line in lines), lines


def test_validate_blames_no_query_if_no_row_is_complete_yet():
    time = dataset(completeness_lag="P1D")
    model = events_model(**time, verified_queries=[counting()])
    assert validate(holding(NEW), model, now=TODAY) == []


def test_validate_tries_a_fine_grain_if_the_policy_allows_no_hour(pinot):
    model = asking(split_by("5m"), policy={"max_time_range": "PT40M"})
    assert validate(pinot, model) == []
    assert any("DATETIMECONVERT" in query.sql for query in pinot.queries)


@pytest.mark.parametrize("sign", ["<", "<=", "=", ">=", ">"])
@pytest.mark.parametrize("column", ["stamp", "amount"])
def test_validate_tries_a_value_with_others_on_both_sides(small, column, sign):
    rule = f'"{column}" IS NOT NULL AND "{column}" {sign} {{{{x}}}}'
    query = counting(rule, dimension=column)
    dimensions = [*events_model()["dimensions"], {"id": column, "column": column}]
    model = asking(query, dimensions=dimensions)
    # The data can be old, so that a time from yesterday would find nothing.
    assert validate(small, model, now=END + 400 * DAY) == []


@pytest.mark.parametrize("never", [ms("9999-12-31"), 2**63 - 1])
def test_validate_tries_no_time_that_stands_for_never(never):
    rows = [row if row["platform"] else row | {"stamp": never} for row in FEW]
    rule = '"stamp" >= {{x}} AND "stamp" < 4000000000000 AND "stamp" <> 0'
    query = counting(rule, dimension="stamp")
    model = asking(query, dimensions=[*events_model()["dimensions"], STAMP])
    assert validate(holding(rows), model) == []


def test_validate_tries_a_value_that_is_also_the_default():
    pinot = shops(("Bonn", False), ("Ulm", False))
    assert validate(pinot, events_model(**SHOPS, verified_queries=[IS_OPEN])) == []


def test_validate_minds_that_a_row_can_have_several_values():
    definition = events_table()
    definition["schema"]["dimensionFieldSpecs"][0]["singleValueField"] = False

    def tamper(sql, payload):
        # Pinot also returns the other values of the rows that have a wanted one.
        if 'SELECT DISTINCT "platform"' in sql:
            rows, most = payload["resultTable"]["rows"], int(sql.split("LIMIT ")[1])
            rows[:] = [["car"], ["tv"], *rows][:most]

    pinot = FakePinot(tamper=tamper)
    pinot.add(definition, FEW)
    [line] = validate(pinot, healthy())
    assert line.endswith("platform also has 'car', 'tv'")


BONN = {"dimension": "city", "values": ["Bonn"]}
BOTS = {"dimension": "is_bot", "values": [True]}
PRICES = {"id": "prices", "aggregation": "sum", "column": "price"}
INCOME = {"id": "income", "measure": "prices", "description": "Income."}


@pytest.mark.parametrize(
    ("model", "words"),
    [
        (UNSURE, "warning: dataset.time: the newest day counts as complete as soon as"),
        (
            events_model(**dataset(column="ts_hour", resolution="hour")),
            "warning: dataset.time: the newest hour counts as complete as soon as",
        ),
        (timed(column="when"), "error: dataset: the table events has no column when"),
        (timed(column="city"), "error: dataset: city is not a date-time column"),
        (
            timed(resolution="hour"),
            "error: dataset.time.resolution: ts has finer times than one per hour",
        ),
        (
            timed(column="ts_hour"),
            "warning: dataset.time: ts_hour only holds starts of UTC hours, so say "
            "resolution: hour",
        ),
        (
            timed(bucket_columns=[{"column": "seconds", "grain": "hour"}]),
            "error: dataset.time.bucket_columns: seconds does not hold the start",
        ),
        (
            timed(bucket_columns=[{"column": "day", "grain": "hour"}]),
            "error: dataset.time.bucket_columns: day can't hold the start of each hour",
        ),
        (
            timed(column="day", zone="UTC", default_range={"last": 6, "unit": "hour"}),
            "error: dataset.time.default_range: day holds whole days, so a range can't",
        ),
        (
            edited("dimensions", "city", column="town"),
            "error: dimensions[city]: the table events has no column town",
        ),
        (
            edited("dimensions", "country", value_aliases={"spain": "ES"}),
            "warning: dimensions[country].value_aliases[spain]: no row of country has",
        ),
        (
            edited("dimensions", "platform", values=["web", "ios", "android", "tv"]),
            "warning: dimensions[platform].values: no row of platform has 'tv'",
        ),
        (
            edited("dimensions", "country", value_aliases={"fr": "DE"}),
            "error: dimensions[country]: 'fr' stands for something else, but it is ",
        ),
        (
            edited("dimensions", "country", null_label="gb"),
            "error: dimensions[country]: 'gb' stands for something else, but it is ",
        ),
        (
            edited("measures", "amounts", column="price"),
            "error: measures[amounts]: the table events has no column price",
        ),
        (edited("measures", "amounts", column="Amount"), "but there is amount"),
        (
            edited("measures", "amounts", column="city"),
            "error: measures[amounts]: sum can't use a STRING column",
        ),
        (
            edited("measures", "web_events", filters=[BONN]),
            "warning: measures[web_events].filters: no row of city has 'Bonn'",
        ),
        (
            edited("measures", "web_events", filters=[BONN]),
            "warning: measures[web_events]: no row matches its filters",
        ),
        (
            edited("measures", "web_events", filters=[BOTS]),
            "warning: measures[web_events]: no row matches its filters",
        ),
        (
            edited("measures", "durations_p95", percentile=0.95),
            "warning: measures[durations_p95]: percentile 0.95 is almost the smallest "
            "value. The number goes up to 100, such as 95",
        ),
        (
            healthy(measures=[PRICES], metrics=[INCOME]),
            "error: metrics[income]: measure prices: the table events has no column",
        ),
        (healthy(owner="TODO"), "error: owner: still says TODO"),
        (healthy(owner="TODO", status="draft"), "warning: owner: still says TODO"),
        (
            asking(checked(select('SUM("price") AS "n"'))),
            "error: verified_queries[asked]: the table events has no column price",
        ),
        (
            asking(checked(select('NOPE("user_id") AS "n"', 'AND "user_id" > 0'))),
            "error: verified_queries[asked]: a small query gives no numbers: Pinot",
        ),
        (
            asking(checked(select('COUNT(CASE WHEN "is_bot" THEN 1 END) AS "n"'))),
            "error: verified_queries[asked]: Pinot can make 0 or an empty text of t",
        ),
        (
            asking(checked(select('SUM(CASE WHEN "is_bot" THEN "level" END) AS "n"'))),
            "error: verified_queries[asked]: SUM(level) would also take rows without ",
        ),
        (
            asking(checked(select('MAX("level") AS "top"', 'HAVING "top" < 0'))),
            'error: verified_queries[asked]: The condition on MAX("level") would al',
        ),
        (
            asking(
                counting(
                    '("city" = \'Bonn\' OR "amount" < {{x}})',
                    type="integer",
                    minimum=0,
                    maximum=9,
                )
            ),
            'Write ("amount" < {{x}} AND "amount" IS NOT NULL) in its place.',
        ),
        (
            asking(split_by("month"), policy={"max_time_range": "P30D"}),
            "warning: verified_queries[asked]: it splits by month, and the policy all",
        ),
        (
            asking(split_by("week"), policy={"grain_limits": {"week": "P6D"}}),
            "warning: verified_queries[asked]: it splits by week, and the policy all",
        ),
    ],
)
def test_validate_names_the_place_of_a_mistake(small, model, words):
    lines = validate(small, model)
    assert any(words in line for line in lines), lines


def divided(expression):
    """Write a ratio as an expression."""
    return {"numerator": None, "denominator": None, "expression": expression}


@pytest.mark.parametrize(
    ("unit", "way"),
    [("percent", {}), ("%", {}), ("Pct", divided("web_events / all_events"))],
)
def test_validate_finds_a_share_that_is_called_percent(small, unit, way):
    [line] = validate(small, edited("metrics", "web_share", unit=unit, **way))
    assert line.startswith("warning: metrics[web_share]: is 0.")
    assert line.endswith(f"a ratio is a share of 1. For {unit}, add scale: 100")


@pytest.mark.parametrize(
    "way",
    [
        {"scale": 100},
        divided("100 * web_events / all_events"),
        # If the column holds percents, their average is a ratio, too.
        {"numerator": "amounts"},
    ],
)
def test_validate_has_nothing_to_say_about_a_real_percent(small, way):
    assert validate(small, edited("metrics", "web_share", unit="percent", **way)) == []


def at_midnight(row):
    """Move the time of an event to the start of its day, and keep the other columns."""
    return row | {"stamp": row["day"] * DAY}


@pytest.mark.parametrize(
    ("rows", "is_said"),
    [
        ([at_midnight(row) for row in FEW], True),
        # A few rows can all be at midnight by chance, and one day can be odd.
        ([at_midnight(row) for row in FEW[-5:]], False),
        ([at_midnight(row) if row["ts"] >= LAST else row for row in FEW], False),
    ],
    ids=["all days", "a few rows", "the newest day"],
)
def test_validate_finds_a_column_that_only_holds_whole_days(rows, is_said):
    lines = validate(holding(rows), timed(column="stamp"))
    said = "dataset.time: stamp only holds starts of UTC days, so say resolution: day"
    assert (f"warning: {said}" in lines) == is_said


def test_validate_names_an_unknown_value_once(small):
    values = {"values": ["web", "ios", "android", "tv"], "value_aliases": {"TV": "tv"}}
    [line] = validate(small, edited("dimensions", "platform", **values))
    assert line.endswith("value_aliases[TV]: no row of platform has 'tv'")


@pytest.mark.parametrize(
    ("place", "model"),
    [
        (
            "dataset.default_filters[more]",
            healthy(dataset=filtered("country", "eq", "us")),
        ),
        (
            "measures[web_events].filters",
            edited("measures", "web_events", filters=[US]),
        ),
        (
            "measures[web_events].filters",
            edited("measures", "web_events", filters=NOT_US[:1]),
        ),
        (
            "dimensions[country].value_aliases[America]",
            edited("dimensions", "country", value_aliases={"America": "us"}),
        ),
        (
            "verified_queries[asked].request",
            asking(checked(request={"metrics": ["event_count"], "filters": [US]})),
        ),
        ("verified_queries[asked]", asking(counting("\"country\" = 'us'"))),
    ],
)
def test_validate_finds_rows_with_another_spelling_of_a_value(small, place, model):
    said = "country has rows with 'US', which 'us' doesn't cover"
    assert validate(small, model) == [f"warning: {place}: {said}"]


def test_validate_misses_no_rows_that_a_default_filter_leaves_out(small):
    model = edited("measures", "web_events", filters=[US])
    [line] = validate(small, model | {"dataset": filtered("country", "ne", "US")})
    assert line.startswith("warning: dataset.default_filters[more]: country has rows")


BY_APP = 'GROUP BY "platform"\nHAVING "app" <> \'Web\'\nORDER BY "platform"'


@pytest.mark.parametrize(
    ("items", "rest"),
    [
        (COUNT, "AND \"platform\" = 'Web'"),
        (COUNT, "AND 'Web' <> \"Platform\""),
        (COUNT, "AND (\"platform\") IN ('ios', ('Web'))"),
        (f'{COUNT}, COUNT(*) FILTER (WHERE "platform" = \'Web\') AS "web"', ""),
        ('SUM(CASE "platform" WHEN \'Web\' THEN 1 ELSE 0 END) AS "n"', ""),
        (f'"platform" AS "app", {COUNT}', BY_APP),
    ],
    ids=["equal", "unequal", "in a list", "in FILTER", "in CASE", "in HAVING"],
)
def test_validate_compares_the_texts_in_sql_with_the_stored_ones(small, items, rest):
    lines = validate(small, asking(checked(select(items, rest))))
    assert [line for line in lines if "'Web'" in line] == [
        "warning: verified_queries[asked]: no row of platform has 'Web'",
        "warning: verified_queries[asked]: platform has rows with 'web', which 'Web' "
        "doesn't cover",
    ]


BUCKETS = {"bucket_columns": [{"column": "day", "grain": "day"}]}


@pytest.mark.parametrize(
    ("column", "rule"),
    [
        ("ts", f'"Ts" >= {FIRST}'),
        ("ts", f'NOT ({FIRST} > "ts")'),
        ("ts", f'"ts" BETWEEN 0 AND {LAST}'),
        ("ts", f'"ts" >= {LAST} - 86400000'),
        ("day", f'"day" IN ({LAST // DAY}, {LAST // DAY - 1})'),
    ],
)
def test_validate_finds_a_time_in_the_sql_itself(small, column, rule):
    model = asking(counting(rule), **dataset(**DAILY, **BUCKETS))
    assert validate(small, model) == [
        f"warning: verified_queries[asked]: the SQL compares {column} with a time of "
        "its own, so an answer can lack a part of the range that it names"
    ]


@pytest.mark.parametrize(
    ("item", "places"),
    [
        ('ROUND(SUM("amount") / COUNT(*), 2)', [2]),
        ("ROUND(100.0 * COUNT(*) FILTER (WHERE \"app\" = 'web') / COUNT(*), 1)", [1]),
        ('SUM(round("amount", 2)) + ROUND(SUM("amount"), 4)', [2, 4]),
        ('ROUND_DECIMAL(SUM("amount") / COUNT(*), 2)', []),
        # This splits by steps of ten, and the other one is for whole numbers.
        ('ROUND(SUM("amount"), 10)', []),
        ('ROUND_DECIMAL(SUM("amount"))', []),
    ],
)
def test_validate_finds_a_round_that_does_not_set_the_decimals(small, item, places):
    lines = validate(small, asking(checked(select(f'{item} AS "x"'))))
    assert [line for line in lines if "ROUND" in line] == [
        f"warning: verified_queries[asked]: ROUND(x, {n}) gives a multiple of {n}. To "
        f"set the number of decimals, write ROUND_DECIMAL(x, {n})"
        for n in places
    ]


def test_validate_says_why_pinot_can_not_round_to_a_multiple_of_0(small):
    lines = validate(small, asking(checked(select('ROUND(SUM("amount"), 0) AS "x"'))))
    assert (
        "warning: verified_queries[asked]: ROUND(x, 0) divides by 0. To set the number "
        "of decimals, write ROUND_DECIMAL(x, 0)"
    ) in lines


@pytest.mark.parametrize(
    ("rule", "is_found"),
    [
        ('NOT ("level" = 1)', True),
        ('NOT "is_bot"', True),
        ('"level" NOT BETWEEN 1 AND 3', True),
        ('("app" = \'web\' OR NOT ("level" = 1 AND "app" = \'ios\'))', True),
        ("\"app\" NOT LIKE 'w%'", True),
        ("NOT \"app\" LIKE 'w%'", True),
        ('NOT "level" IN (1, 2)', True),
        ('"level" <> 1', False),
        ('"level" NOT IN (1, 2)', False),
        ("(\"app\" LIKE 'w%') = false", False),
        ('("level" = 1 AND "app" = \'ios\') = false', False),
        ('"level" is not null', False),
        ("\"app\" <> 'a NOT b'", False),
    ],
)
def test_validate_finds_a_not_next_to_a_filter(small, rule, is_found):
    """Pinot counts the first row of each segment that such a NOT leaves out."""
    web = "COUNT(*) FILTER (WHERE NOT (\"app\" <> 'web'))"
    items = web, "COUNT(*)"
    both = [checked(select(f'{item} AS "x"', f"AND {rule}")) for item in items]
    lines = [" ".join(validate(small, asking(query))) for query in both]
    assert ["WHERE has a NOT" in line for line in lines] == [is_found, False]


def splitting(part, **time):
    """Write a verified query that splits the events by a part of their time."""
    sql = select(f'{part} AS "part", {COUNT}', f"GROUP BY {part}\nORDER BY {part}")
    return asking(checked(sql), **dataset(**DAILY | BUCKETS | time))


@pytest.mark.parametrize(
    ("part", "said"),
    [
        ("DATETRUNC('DAY', \"ts\")", "DATETRUNC without a zone goes by UTC"),
        (
            "DATE_TRUNC('week', \"Ts\", 'MILLISECONDS')",
            "DATETRUNC without a zone goes by UTC",
        ),
        ("TODATETIME(\"ts\", 'yyyy-MM-dd')", "TODATETIME without a zone goes by UTC"),
        (
            "DATETIMECONVERT(\"ts\", '1:MILLISECONDS:EPOCH', '1:DAYS:EPOCH', '1:DAYS')",
            "DATETIMECONVERT without a zone goes by UTC",
        ),
        (
            "TIMECONVERT(\"ts\", 'MILLISECONDS', 'DAYS')",
            "TIMECONVERT without a zone goes by UTC",
        ),
        ('TOEPOCHDAYS("ts")', "TOEPOCHDAYS without a zone goes by UTC"),
        ('HOUR("ts")', "HOUR without a zone goes by UTC"),
        ('EXTRACT(DAY FROM "ts")', "DAY without a zone goes by UTC"),
        ('"day"', "day holds the days of UTC"),
    ],
)
def test_validate_finds_sql_that_splits_a_time_by_the_days_of_utc(small, part, said):
    assert (
        f"warning: verified_queries[asked]: {said}, but the days of this dataset are "
        "those of America/New_York. Use a function with the zone, such as "
        "TODATETIME(..., 'yyyy-MM-dd', 'America/New_York')"
    ) in validate(small, splitting(part))


QUARTER_HOURS = "'1:MILLISECONDS:EPOCH', '1:MILLISECONDS:EPOCH', '15:MINUTES'"
DAYS_THERE = "'1:DAYS:SIMPLE_DATE_FORMAT:yyyy-MM-dd tz(America/New_York)', '1:DAYS'"


@pytest.mark.parametrize(
    ("part", "zone", "is_said"),
    [
        ("TODATETIME(\"ts\", 'yyyy-MM-dd', 'America/New_York')", None, False),
        ("DATETRUNC('DAY', \"ts\", 'MILLISECONDS', '-05:00')", None, False),
        (f"DATETIMECONVERT(\"ts\", '1:MILLISECONDS:EPOCH', {DAYS_THERE})", None, False),
        # Another column can hold whole days, or a duration.
        ("TODATETIME(\"stamp\", 'yyyy-MM-dd')", None, False),
        ("DATETRUNC('DAY', \"ts\")", "UTC", False),
        ('"day"', "UTC", False),
        # An hour starts at the same moment in most zones, but not in all of them.
        ("DATETRUNC('HOUR', \"ts\")", None, False),
        ("DATETRUNC('HOUR', \"ts\")", "Asia/Kolkata", True),
        (f'DATETIMECONVERT("ts", {QUARTER_HOURS})', "Asia/Kolkata", False),
    ],
)
def test_validate_only_minds_a_split_in_another_zone(small, part, zone, is_said):
    lines = validate(small, splitting(part, **({"zone": zone} if zone else {})))
    assert any("the days of this dataset are" in line for line in lines) == is_said


@pytest.mark.parametrize(
    ("rule", "others"),
    [
        ('"country" IN ({{x}})', "country"),
        ('LOWER("country") = LOWER({{x}})', "country"),
        ('("country" = {{x}} OR "city" = {{x}})', "city, country"),
        ("'web' = {{x}} AND \"platform\" <> 'ios'", "no column"),
    ],
)
def test_validate_finds_a_parameter_beside_another_column(small, rule, others):
    lines = validate(small, asking(counting(rule, dimension="platform")))
    said = f"x takes values of platform, but the SQL compares it with {others}"
    assert f"warning: verified_queries[asked]: {said}" in lines


@pytest.mark.parametrize(
    ("items", "rest"),
    [
        (COUNT, 'AND LOWER("Platform") = LOWER({{x}})'),
        (COUNT, 'AND ("country" = {{x}} OR "platform" = {{x}})'),
        ('SUM(CASE "platform" WHEN {{x}} THEN "level" ELSE 0 END) AS "n"', ""),
        (f'"platform" AS "app", {COUNT}', BY_APP.replace("<> 'Web'", "= {{x}}")),
    ],
)
def test_validate_finds_the_column_of_a_parameter_wherever_it_is(small, items, rest):
    parameters = [{"name": "x", "dimension": "platform"}]
    lines = validate(small, asking(checked(select(items, rest), parameters=parameters)))
    assert not [line for line in lines if "x takes values" in line]


def test_validate_tries_every_measure(small):
    ids = [f"m{index}" for index in range(45)]
    many = [{"id": name, "aggregation": "count", "filters": [BONN]} for name in ids]
    lines = validate(small, healthy(measures=[*events_model()["measures"], *many]))
    empty = [line for line in lines if "no row matches its filters" in line]
    assert [line.split(": ")[1] for line in empty] == [f"measures[{n}]" for n in ids]


def test_validate_lists_every_mistake_once(small):
    model = edited("measures", "amounts", column="price")
    for dimension in model["dimensions"]:
        if dimension["id"] in {"platform", "city"}:
            dimension["column"] = "lost"
    model["verified_queries"] = [checked(select('SUM("cost") AS "n"'))]
    assert sorted(line.split(": ")[1] for line in validate(small, model)) == [
        "dimensions[city]",
        "dimensions[platform]",
        "measures[amounts]",
        "measures[web_events]",
        "metrics[revenue]",
        "metrics[revenue_per_user]",
        "metrics[web_share]",
        "verified_queries[asked]",
    ]


@pytest.mark.parametrize(
    "column",
    [
        "duration_ms",
        "user_id",
        "score",
    ],
)
def test_the_condition_that_validate_asks_for_settles_it(small, column):
    items = f'PERCENTILETDIGEST("{column}", 50, 100) AS "n"'
    [line] = validate(small, asking(checked(select(items))))
    assert line.startswith("error: verified_queries[asked]: ")
    rule = line.split("Add the condition ")[1].rstrip(".")
    assert validate(small, asking(checked(select(items, f"AND {rule}")))) == []


@pytest.mark.parametrize(
    "item", ['UPPER("country")', 'SUBSTR("city", 0, 3)', '"amount" / 100.0']
)
def test_a_stored_text_or_zero_does_not_spoil_what_is_computed_from_it(small, item):
    sql = select(f'{item} AS "key", {COUNT}', f"GROUP BY {item}\nORDER BY {item}")
    assert validate(small, asking(checked(sql))) == []


@pytest.mark.parametrize(
    ("item", "is_right"),
    [
        ('AVG(ABS("level"))', False),
        ('MAX(ABS("level"))', False),
        ('SUM(ABS("level"))', False),
        ('AVG(GREATEST("level", 0))', False),
        ('PERCENTILE(ROUND("level" / 60, 1), 95)', False),
        ('COUNT(DISTINCT UPPER("city"))', False),
        ('MIN(LENGTH("city"))', False),
        ('AVG(INT_DIV("level", 60))', False),
        ('SUM(DIV("level", 60))', False),
        ('COUNT(DISTINCT DATE_TRUNC(day, "stamp"))', False),
        ('SUM(TIMESTAMPDIFF(DAY, "ts", "stamp"))', False),
        # Such rows add nothing to these sums, and are never the largest one.
        ('SUM(GREATEST("level", 0))', True),
        ('SUM(GREATEST(("level" - 5) / 60.0, 0))', True),
        ('SUM(GREATEST(CAST("level" / 60 AS INT), 0))', True),
        ('SUM(GREATEST(LEAST("level", 5), 0) + GREATEST("level", 0))', True),
        ('SUM(GREATEST(COALESCE("level", 0), 0))', True),
        ('SUM(GREATEST(CASE WHEN "level" > 5 THEN "level" END, 0))', True),
        ('SUM(INTDIV(CASE WHEN "level" > 5 THEN "level" END, 60))', True),
        ('SUM(ABS("amount"))', True),
        ('SUM(POWER("amount", 2))', True),
        ('SUM(EXP("amount"))', False),
        ('AVG(POWER("level", 2))', False),
        ("COUNT(DISTINCT CONCAT(\"city\", '!'))", False),
        ('MIN(YEAR("stamp"))', False),
        ('SUM(GREATEST("level", "amount"))', True),
        ('MAX(FLOOR("level"))', True),
        ('MAX(CAST("level" AS LONG))', True),
        ('MAX(CAST("user_id" AS DOUBLE))', True),
        ('SUM(INT_DIV("amount", 60))', True),
        ('MAX(LEAST("level", 5))', True),
        ('MAX(GREATEST("level", "day"))', True),
        # These add a number for each such row, or show it as the largest one.
        ('SUM(GREATEST("level", 5))', False),
        ('SUM(GREATEST("level", -5))', False),
        ('SUM(GREATEST("amount", 5))', False),
        ('SUM(GREATEST(5 - "level", 0))', False),
        ('SUM(GREATEST(ABS("level"), 0))', False),
        ('SUM(GREATEST("level", 0) + 5)', False),
        ('SUM(GREATEST("level", "day"))', False),
        ('MAX(GREATEST("level", 0))', False),
        ('MAX(CAST("score" AS LONG))', False),
        ('MAX(CAST("user_id" AS INT))', False),
        ('AVG(CAST("user_id" AS INT))', False),
        ('MAX(GREATEST("level", "day")) / 60', False),
        # The defaults of these two aren't the same, and one of them would show up.
        ('MAX(GREATEST("level", "user_id"))', False),
        # Next to -5, the 0 of a missing amount would be the larger one.
        ('AVG(GREATEST("level", "amount"))', False),
        # This day is a unit, and not the column with the same name.
        ('COUNT(DISTINCT DATE_TRUNC(day, "ts"))', True),
        # This function has a default of its own.
        ("COUNT(JSONEXTRACTSCALAR(\"city\", '$.a', 'STRING', 'x'))", True),
        # The SQL itself tells an infinite maximum from a value.
        ('IFNOTFINITE(MAX("score"), 0)', True),
        ('ISFINITE(MAX("score"))', True),
        ('IFNOTFINITE(AVG("score"), 0)', False),
        ('IFNOTFINITE(MAX("level"), 0)', False),
        ('COUNT(DISTINCT UPPER("city")) FILTER (WHERE "city" <> \'null\')', True),
    ],
)
def test_a_function_does_not_make_a_value_of_a_missing_one(small, item, is_right):
    said = " ".join(validate(small, asking(checked(select(f'{item} AS "n"')))))
    assert len(re.findall("take rows without a(?:ny)? value", said)) == (not is_right)


@pytest.mark.parametrize(
    "item", ['TIMESTAMPADD(HOUR, 1, "ts")', 'TIMESTAMPDIFF(HOUR, 0, "ts")']
)
def test_the_unit_of_a_function_is_not_a_column(small, item):
    # The stand-in doesn't have these functions, so it can't run the query.
    said = " ".join(validate(small, asking(checked(select(f'MAX({item}) AS "n"')))))
    assert "no column" not in said
    assert "Pinot can make 0" not in said


@pytest.mark.parametrize("call", ["SUM(GREATEST({}))", "AVG(GREATEST({}) / 60)"])
def test_the_larger_of_two_columns_needs_a_value_in_one_of_them(small, call):
    item = call.format('"level", "day"') + ' AS "n"'
    least = -(2**31)
    in_one = f'("level" <> {least} OR "day" <> {least})'

    def said(rule=""):
        return " ".join(validate(small, asking(checked(select(item, rule)))))

    advice = f"without any value of level and day, which Pinot stores as {least}. "
    assert f"{advice}Add the condition {in_one}." in said()
    for rule in (in_one, '("level" > 0 OR "day" > 0)', f'"day" <> {least}'):
        assert said(f"AND {rule}") == ""
    assert advice in said(f'AND ("level" <> {least} OR "city" <> \'null\')')


@pytest.mark.parametrize("rest", ["", f'AND ("level" <> {-(2**31)} OR "day" > 0)'])
def test_the_most_of_two_columns_is_that_of_the_one_with_a_value(rest):
    known = {"web": {"level": 5}, "ios": {"day": 3}}
    none = {"level": None, "day": None}
    rows = [row | none | known.get(row["platform"], {}) for row in FEW]
    most = 'MAX(GREATEST("level", "day")) AS "top"'
    query = checked(select(f'"platform" AS "p", {most}', rest, by("platform")))
    found = dict(ask(holding(rows), query)["rows"])
    others = {} if rest else {"android": None, "unknown": None}
    assert found == {"web": 5, "ios": 3} | others


@pytest.mark.parametrize("most", ['GREATEST("level", "day")', 'FLOOR("level")'])
def test_having_can_not_compare_the_most_of_only_missing_values(small, most):
    """Nobody would see that such a group has no value."""
    having = f'GROUP BY "platform" HAVING MAX({most}) < 5 ORDER BY "platform"'
    query = checked(select(f'"platform" AS "p", {COUNT}', having))
    assert "would also take rows without a" in " ".join(validate(small, asking(query)))


@pytest.mark.parametrize(
    ("rule", "safe"),
    [
        ('"user_id" > 0', True),
        ('"user_id" = 4', True),
        ('-2147483648 < "user_id"', True),
        ('"user_id" >= -2147483648', True),
        ('"user_id" > -2147483649', True),
        ('"user_id" >= -2147483649', False),
        ('"user_id" BETWEEN 1 AND 4', True),
        ('"user_id" IN (4, 11)', True),
        ('"user_id" IN (1, -3000000000)', False),
        ('NOT "user_id" <= 0', True),
        ('"level" <> -2147483648 OR "user_id" > 0', True),
        ('"level" <> -2147483648 OR "user_id" <> -9223372036854775808', False),
    ],
)
def test_a_long_can_keep_the_missing_int_out_of_greatest(rule, safe):
    small = holding([row | {"user_id": 4} for row in FEW])
    item = 'AVG(GREATEST("user_id", "level"))'
    for sql in (
        select(f'{item} FILTER (WHERE {rule}) AS "n"'),
        select(f'{item} AS "n"', f"AND ({rule})"),
    ):
        said = validate(small, asking(checked(sql)))
        if safe:
            assert said == []
        else:
            assert len(said) == 1 and "without a value" in said[0]


@pytest.mark.parametrize("aggregate", ["AVG", "MAX"])
def test_tied_int_markers_can_beat_a_real_long(small, aggregate):
    item = f'{aggregate}(GREATEST("level", "user_id", "day")) AS "n"'

    def said(condition=""):
        return validate(small, asking(checked(select(item, condition))))

    either = '("level" <> -2147483648 OR "day" <> -2147483648)'
    for condition in ("", 'AND "user_id" <> -9223372036854775808'):
        [error] = said(condition)
        assert f"Add the condition {either}." in error
    assert said(f"AND {either}") == []
    assert said('AND "day" > 0') == []
    assert said('AND "user_id" > 0') == []


@pytest.mark.parametrize(
    ("item", "safe"),
    [
        ('GREATEST(0, GREATEST("level", "user_id"))', True),
        ('GREATEST(GREATEST("level", "user_id"), -2147483648)', True),
        ('GREATEST(-2147483649, GREATEST("level", "user_id"))', False),
        ('GREATEST(0, ABS(GREATEST("level", "user_id")))', False),
    ],
)
def test_only_an_adjacent_greatest_sets_a_floor(small, item, safe):
    sql = select(f'AVG({item}) FILTER (WHERE "user_id" <> -9223372036854775808) AS "n"')
    said = validate(small, asking(checked(sql)))
    assert (said == []) is safe
    if not safe:
        assert "without a value" in said[0]


@pytest.mark.parametrize(
    ("item", "rule", "safe"),
    [
        ('GREATEST("day", {})', '"day" <> -2147483648', True),
        ('GREATEST("score", {})', '"score" > 0', True),
        ('GREATEST("score", {})', '"score" > -3000000000', False),
        ('GREATEST("day", ABS({}))', '"day" <> -2147483648', False),
    ],
)
def test_an_outer_greatest_can_supply_a_guarded_column(small, item, rule, safe):
    value = item.format('GREATEST("level", "user_id")')
    guard = f'{rule} AND "user_id" <> -9223372036854775808'
    sql = select(f'AVG({value}) FILTER (WHERE {guard}) AS "n"')
    said = " ".join(validate(small, asking(checked(sql))))
    assert ("AVG(level) would also take" in said) is not safe


@pytest.mark.parametrize(
    ("choice", "safe"),
    [
        ('"user_id" WHEN 4 THEN {} ELSE 0', True),
        ('"user_id" WHEN -3000000000 THEN {} ELSE 0', False),
        ('WHEN "user_id" <= 0 THEN 0 ELSE {}', True),
        ('WHEN "user_id" <= 0 THEN 0 WHEN "day" > 0 THEN {} ELSE 0', True),
        ('WHEN "user_id" <= -3000000000 THEN 0 ELSE {}', False),
        ('WHEN "user_id" <= 0 AND "day" > 0 THEN 0 ELSE {}', False),
        ('WHEN "day" > 0 THEN {} WHEN "user_id" <= 0 THEN 0 ELSE 0', False),
    ],
)
def test_greatest_checks_the_conditions_reaching_its_case_branch(small, choice, safe):
    branch = choice.format('GREATEST("level", "user_id")')
    sql = select(f'AVG(CASE {branch} END) AS "n"')
    said = " ".join(validate(small, asking(checked(sql))))
    if "<=" in choice:
        # The comparison still admits the missing LONG into its own branch.
        assert "The condition on user_id" in said
    assert ("AVG(level) would also take" in said) is not safe


@pytest.mark.parametrize(
    ("item", "rule", "safe"),
    [
        ('GREATEST({}, GREATEST("day", 0))', '"day" <> -2147483648', True),
        ('GREATEST((GREATEST("day", 0)), ({}))', '"day" <> -2147483648', True),
        ('GREATEST({}, GREATEST("day", -3000000000))', '"day" > 0', True),
        ('GREATEST({}, GREATEST("score", -3000000000))', '"score" > 0', True),
        (
            'GREATEST({}, GREATEST("score", -3000000000))',
            '"score" > -3000000000',
            False,
        ),
        ('GREATEST({}, -ABS(GREATEST("day", 0)))', '"day" > 0', False),
        ('GREATEST(0, {}, "amount")', '"amount" <> 0', True),
        ('GREATEST({}, GREATEST("day", "user_id"))', "1 = 1", False),
    ],
)
def test_sibling_greatest_calls_share_bounds(small, item, rule, safe):
    value = item.format('GREATEST("level", "user_id")')
    guard = f'{rule} AND "user_id" <> -9223372036854775808'
    sql = select(f'AVG({value}) FILTER (WHERE {guard}) AS "n"')
    said = validate(small, asking(checked(sql)))
    if safe:
        assert said == []
    else:
        assert len(said) == 1 and "would also take" in said[0]


@pytest.mark.parametrize(
    ("item", "safe"),
    [
        ("{} * 0", True),
        ("0 * ({})", True),
        ("SIGN({}) + 1", True),
        ("1 + SIGN(({}))", True),
        ('GREATEST({}, GREATEST("day", 0))', True),
        ("{} * 0 + 1", False),
        ("SIGN({}) + 2", False),
        ("SIGN({} + 2147483648)", False),
        ("MOD({}, 2)", False),
    ],
)
def test_a_sum_must_be_zero_also_for_displaced_values(small, item, safe):
    value = item.format('GREATEST("level", "user_id")')
    sql = select(f'SUM({value}) AS "n"')
    said = " ".join(validate(small, asking(checked(sql))))
    assert ("would also take" in said) is not safe


@pytest.mark.parametrize(
    ("item", "rule", "is_right"),
    [
        # A missing INT beats a real LONG such as -3000000000, not vice versa.
        ('AVG(GREATEST("level", "user_id"))', f'"user_id" <> {-(2**63)}', False),
        ('AVG(GREATEST("level", "user_id"))', f'"level" <> {-(2**31)}', True),
        ('AVG(GREATEST("level", "user_id", 0))', '"user_id" > 0', True),
        ('SUM(GREATEST("level", "user_id", 0))', "1 = 1", True),
        (
            'SUM(GREATEST("level", "user_id") + 2147483648)',
            f'"user_id" <> {-(2**63)}',
            False,
        ),
        (
            'AVG(CASE WHEN "user_id" > 0 THEN GREATEST("level", "user_id") ELSE 0 END)',
            "1 = 1",
            True,
        ),
        ('AVG(ABS("level"))', 'ABS("level") <= 2', True),
        ('AVG("level")', 'ABS("level") BETWEEN 1 AND 2', True),
        ('AVG(ABS("score"))', 'NOT ABS("score") >= 2', True),
        ('SUM(CASE WHEN ABS("level") < 3 THEN ABS("level") ELSE 0 END)', "1 = 1", True),
        ('COUNT(DISTINCT UPPER("city"))', "UPPER(\"city\") <> 'NULL'", True),
        ('COUNT(DISTINCT UPPER("city"))', "LOWER(\"city\") IN ('bonn', 'rome')", True),
        ('COUNT(DISTINCT LOWER("city"))', 'LENGTH("city") = 6', True),
        ('AVG("score")', "\"score\" > CAST('-Infinity' AS DOUBLE)", True),
        ('AVG("level")', '("level" > 5) = true', True),
        ('AVG("level")', '("level" > 5) <> false', True),
        ('AVG("level")', 'CAST("level" / 2 AS INT) > 0', True),
        ('COUNT(DISTINCT "city")', "\"city\" LIKE 'B%'", True),
        ('COUNT(DISTINCT "city")', "\"city\" NOT LIKE 'NULL'", True),
        ('COUNT(DISTINCT "city")', "\"city\" NOT LIKE 'n%'", True),
        # A missing value meets these, too.
        ('AVG("level")', '("level" > 5) = false', False),
        ('AVG("level")', 'CAST("level" / 2 AS INT) < 5', False),
        # Pinot ignores upper and lower case here, and stores 'null'.
        ('COUNT(DISTINCT "city")', "\"city\" LIKE 'N%'", False),
        ('COUNT(DISTINCT "city")', "\"city\" NOT LIKE 'B%'", False),
        ('AVG(ABS("level"))', 'ABS("level") >= 2', False),
        ('AVG(POWER("level", 2))', 'POWER("level", 2) > 4', False),
        ('AVG(POWER("level", 2))', 'POWER("level", 2) <= 4', True),
        ('AVG(ABS("level"))', '(ABS("level") <= 2 OR "amount" > 5)', False),
        ('COUNT(DISTINCT LOWER("city"))', 'LENGTH("city") >= 4', False),
        ('COUNT(DISTINCT UPPER("city"))', "UPPER(\"city\") <> 'null'", False),
    ],
)
def test_a_condition_on_a_function_can_leave_out_missing_values(
    small, item, rule, is_right
):
    query = checked(select(f'{item} FILTER (WHERE {rule}) AS "n"'))
    said = " ".join(validate(small, asking(query)))
    assert said.count("would also take rows without a value") == (not is_right)


@pytest.mark.parametrize(
    "rule",
    [
        f'"level" <= {-(2**31)}',
        f'NOT ("level" > {-(2**31)})',
        "NOT \"score\" > CAST('-Infinity' AS DOUBLE)",
    ],
)
def test_a_range_up_to_the_least_value_means_the_rows_without_one(small, rule):
    assert validate(small, asking(checked(select(COUNT, f"AND {rule}")))) == []


UP_TO_9 = {"type": "number", "minimum": 0, "maximum": 9}


@pytest.mark.parametrize(
    ("rule", "allowed", "is_right"),
    [
        # A missing amount is stored as 0.
        ('"amount" < {{x}}', UP_TO_9, False),
        ('"amount" > {{x}}', UP_TO_9, True),
        ('"amount" > {{x}}', UP_TO_9 | {"minimum": -0.5}, False),
        ('"amount" > {{x}}', UP_TO_9 | {"minimum": -0.5, "type": "integer"}, True),
        ('"amount" IS NOT NULL AND "amount" < {{x}}', UP_TO_9, True),
        ('"amount" >= {{x}} AND "amount" < {{y}}', UP_TO_9, False),
        # This is only wrong if both of them are 0.
        ('"amount" >= {{x}} AND "Amount" >= {{y}}', UP_TO_9, False),
        ('({{x}} = 0 OR "amount" >= {{x}})', UP_TO_9, True),
        # What is compared with one column can also decide about another one.
        ('"user_id" = {{x}} AND ({{x}} = 9 OR "amount" >= {{y}})', UP_TO_9, False),
        # Here, {{x}} can't be 0, because {{y}} can't be less than that.
        ('{{x}} > {{y}} AND "amount" >= {{x}}', UP_TO_9, True),
        # It is only wrong for a value between the least and the largest one.
        ('({{x}} <> 5 OR "amount" < 3)', UP_TO_9, False),
        ('({{x}} <> 1.2345678901 OR "amount" < 3)', UP_TO_9, False),
        (
            '(10000000000000000 <> {{x}} OR "amount" < 3)',
            UP_TO_9 | {"maximum": 2e16},
            False,
        ),
        ('{{x}} > {{y}} AND {{x}} < 1 AND "amount" < 3', UP_TO_9, False),
        # At the lower and upper limits of y, x can be 1.5 and 7.5 respectively.
        ('{{x}} > {{y}} + 1 AND {{x}} < 2 AND "amount" < 3', UP_TO_9, False),
        ('{{x}} < {{y}} - 1 AND {{x}} > 7 AND "amount" < 3', UP_TO_9, False),
        ('{{x}} > {{y}} + 1 AND {{x}} < 1 AND "amount" < 3', UP_TO_9, True),
        ('({{x}} = 0 OR {{x}} = 9 OR "amount" < 3)', UP_TO_9, False),
        ('({{x}} <= 2 OR {{x}} >= 3 OR "amount" < 3)', UP_TO_9, False),
        (
            '({{x}} <= 2 OR {{x}} >= 3 OR "amount" < 3)',
            UP_TO_9 | {"type": "integer"},
            True,
        ),
        ('({{x}} <> 5 OR "amount" > 0 AND "amount" < 3)', UP_TO_9, True),
        ('({{x}} = 9 OR "amount" < {{x}})', UP_TO_9, False),
        ('({{x}} = 0 OR "amount" < {{x}})', UP_TO_9, False),
        (
            '{{x}} > -2 AND "amount" > {{x}}',
            UP_TO_9 | {"minimum": -2, "type": "integer"},
            False,
        ),
        ('({{x}} > 2.5 OR "amount" < 3)', UP_TO_9 | {"type": "integer"}, False),
        ('({{x}} <> 2.5 OR "amount" < 3)', UP_TO_9 | {"type": "integer"}, True),
        ('"amount" < {{x}} * 60', UP_TO_9, False),
        ('"amount" > {{x}} * 60', UP_TO_9, True),
        ('"amount" > {{x}} - 1', UP_TO_9, False),
        ('"amount" > {{x}} + 1', UP_TO_9, True),
        # This is right for the least and the largest value, but not for 0.
        (
            '"amount" >= {{x}} AND "amount" < {{x}} + 5',
            UP_TO_9 | {"minimum": -9},
            False,
        ),
        ('"amount" >= {{x}} AND "amount" < {{x}} + 5', UP_TO_9 | {"minimum": 1}, True),
        (
            '"amount" >= {{x}} * 10 - 45 AND "amount" < {{x}} * 10 - 35',
            UP_TO_9 | {"type": "integer"},
            False,
        ),
        (
            '"amount" >= {{x}} * {{y}} AND "amount" < {{x}} * {{y}} + {{y}}',
            UP_TO_9 | {"minimum": -9},
            False,
        ),
        ('({{x}} * 0.9 <> 4.5 OR "amount" < 3)', UP_TO_9, False),
        ('({{x}} * 10 <> 12.345678901 OR "amount" < 3)', UP_TO_9, False),
        ('({{x}} * {{x}} <> 4 OR "amount" < 3)', UP_TO_9, False),
        ('({{x}} * {{x}} - 6 * {{x}} <> -9 OR "amount" < 3)', UP_TO_9, False),
        (
            '{{x}} * {{x}} * {{x}} > 1 AND {{x}} * {{x}} * {{x}} < 4 AND "amount" < 3',
            UP_TO_9,
            False,
        ),
        ('({{x}} <> 5 OR "amount" < 3)', UP_TO_9 | {"type": "integer"}, False),
        # No caller gives a number so small that 0.01 of it is 0.
        ('({{x}} = 0 OR "amount" >= {{x}} * 0.01)', UP_TO_9, True),
        ('"amount" = {{x}}', UP_TO_9, True),
        # With 0, this gives nothing, and that is right.
        ('{{x}} > 0 AND "amount" >= {{x}}', UP_TO_9, True),
        ('{{x}} > 3 AND {{x}} < 6 AND "amount" < 3', UP_TO_9, False),
        # A caller can give any value for a dimension, unless the model lists them.
        ('"amount" > {{x}}', {"dimension": "amount"}, False),
        ('"amount" > {{x}}', {"dimension": "listed"}, True),
        ('"amount" = {{x}}', {"dimension": "amount"}, True),
        ('"amount" > {{x}} - 5 AND "amount" <= {{x}}', {"dimension": "amount"}, False),
        ('"amount" > {{x}} - 1 AND "amount" < {{x}}', {"dimension": "amount"}, True),
        ('"amount" >= {{x}} AND "amount" < {{x}} + 5', {"dimension": "level"}, False),
        # The list has 1245, but neither starts nor ends with it.
        (
            '"amount" >= {{x}} - 1300 AND "amount" < {{x}} - 1000',
            {"dimension": "listed"},
            False,
        ),
        ('"country" >= {{x}}', {"dimension": "country"}, False),
        ('"country" < {{x}}', {"dimension": "country"}, False),
        # No level is less than the default that stands for a missing one.
        ('"level" > {{x}}', {"dimension": "level"}, True),
        ('"level" < {{x}}', {"dimension": "level"}, False),
        ('"level" >= {{x}} AND "level" < {{x}} + 5', {"dimension": "amount"}, True),
        ('"stamp" > {{x}}', {"dimension": "stamp"}, True),
        ('"stamp" >= {{x}} AND {{x}} <= {{y}}', {"dimension": "stamp"}, True),
        ('"stamp" < {{x}}', {"dimension": "stamp"}, False),
    ],
)
def test_sql_has_to_be_right_for_every_value_of_a_parameter(
    small, rule, allowed, is_right
):
    names = sorted({*re.findall(r"\{\{(\w)\}\}", rule)})
    parameters = [{"name": name} | allowed for name in names]
    amounts = sorted({row["amount"] for row in seen(rows=FEW) if row["amount"]})
    model = asking(
        checked(select(COUNT, f"AND {rule}"), parameters=parameters),
        dimensions=[
            *events_model()["dimensions"],
            {"id": "amount", "column": "amount"},
            {"id": "listed", "column": "amount", "values": amounts[:50]},
            STAMP,
        ],
    )
    errors = [line for line in validate(small, model) if line.startswith("error")]
    said = "would also let rows without a value in"
    assert [said in line for line in errors] == ([] if is_right else [True])
    value = "2026-11-05" if "stamp" in rule else 5
    answer = run(serve(small, model), parameters=dict.fromkeys(names, value))
    assert (answer["status"] == "refused") != is_right


@pytest.mark.parametrize(
    ("low", "high", "value", "safe"),
    [(0, 9, 1.5, False), (-9, 0, -1.5, False), (2, 9, 2, True)],
)
def test_a_squared_parameter_can_admit_missing_values(small, low, high, value, safe):
    # The only unsafe intervals are (-2, -1) and (1, 2).
    rule = '{{x}} * {{x}} > 1 AND {{x}} * {{x}} < 4 AND "amount" < 3'
    query = counting(rule, type="number", minimum=low, maximum=high)
    model = asking(query)
    errors = [line for line in validate(small, model) if line.startswith("error")]
    rows = [{"ts": FIRST, "amount": None, "is_bot": False}, {"ts": LAST}]
    result = run(serve(holding(rows), model), parameters={"x": value})
    if safe:
        assert not errors
        assert result["rows"] == [[0]]
    else:
        assert result["status"] == "refused"
        [error] = errors
        assert "The condition on amount would also let rows without a value in" in error


IS_LARGE = 'CASE WHEN "amount" >= {{x}} THEN 1 ELSE 0 END'


@pytest.mark.parametrize(
    ("item", "rest"),
    [
        (f'{IS_LARGE} AS "n"', ""),
        (COUNT, f'GROUP BY {IS_LARGE} ORDER BY "n"'),
        (COUNT, f'GROUP BY "amount" ORDER BY {IS_LARGE}, "amount"'),
        (COUNT, 'GROUP BY "city" HAVING MAX("level") < {{x}} ORDER BY "city"'),
    ],
)
def test_each_part_has_to_be_right_for_every_value_of_a_parameter(small, item, rest):
    query = checked(select(item, rest), parameters=[{"name": "x"} | UP_TO_9])
    [line] = validate(small, asking(query))
    assert "The condition on" in line


@pytest.mark.parametrize(
    ("rule", "allowed"),
    [
        ('({{x}} = 5 OR "level" > {{x}})', UP_TO_9),
        # A caller can also ask for the rows without a level.
        ('"level" IN ({{x}})', {"dimension": "level"}),
    ],
)
def test_a_parameter_can_let_the_rows_without_a_value_in(small, rule, allowed):
    sql = select('AVG("level") AS "n"', f"AND {rule}")
    query = checked(sql, parameters=[{"name": "x"} | allowed])
    [line] = validate(small, asking(query))
    assert "AVG(level) would also take rows without a value" in line


def test_a_case_has_to_be_right_for_every_value_of_a_parameter(small):
    sql = select('AVG(CASE {{x}} WHEN 5 THEN "level" ELSE 1 END) AS "n"')
    [line] = validate(small, asking(checked(sql, parameters=[{"name": "x"} | UP_TO_9])))
    assert "AVG(level) would also take rows without a value" in line


def test_each_parameter_can_keep_the_rows_without_a_value_out(small):
    sql = select(
        'AVG("level") AS "n", AVG("duration_ms") AS "m"',
        'AND "level" >= {{x}} AND "duration_ms" > {{y}}',
    )
    query = checked(sql, parameters=[{"name": name} | UP_TO_9 for name in "xy"])
    assert validate(small, asking(query)) == []


@pytest.mark.parametrize("value", ["5", "1.2345678901"])
def test_independent_comparisons_keep_their_exact_samples(small, value):
    # Five samples each instead of three would exceed the 1,024-round limit
    # and leave just the ends. All five must equal the literal to admit a missing row.
    names = "abcde"
    tests = [f"{{{{{name}}}}} <> {value}" for name in names]
    rule = " OR ".join([*tests, '"amount" < 3'])
    parameters = [{"name": name} | UP_TO_9 for name in names]
    query = checked(select(COUNT, f"AND ({rule})"), parameters=parameters)
    [line] = validate(small, asking(query))
    assert "The condition on amount would also let rows without a value in" in line


def test_many_parameters_for_a_column_are_only_tried_with_their_ends(
    small, monkeypatch
):
    judged = []

    def count(select, defaults):
        judged.append(select)
        return counted_defaults(select, defaults)

    monkeypatch.setattr("mcp_pinot.semantic.binding.counted_defaults", count)
    # This is only wrong with the least value of the first four and the largest of e.
    signs = {"a": ">=", "b": ">=", "c": ">=", "d": ">=", "e": "<="}
    rule = 'AND ({{%s}} = 5 OR "amount" %s {{%s}})'
    rules = [rule % (name, sign, name) for name, sign in signs.items()]
    allowed = {"type": "integer", "minimum": -5, "maximum": 100}
    parameters = [{"name": name} | allowed for name in signs]
    query = checked(select(COUNT, *rules), parameters=parameters)
    [line] = validate(small, asking(query))
    assert "The condition on amount would also let rows without a value in" in line
    assert len(judged) <= 1024


def test_another_parameter_does_not_double_the_work(small, monkeypatch):
    judged = []

    def count(select, defaults):
        judged.append(select)
        return counted_defaults(select, defaults)

    monkeypatch.setattr("mcp_pinot.semantic.binding.counted_defaults", count)
    columns = ["level", "duration_ms", "amount", "score", "user_id"]
    rules = [f'AND "{column}" > {{{{{column}}}}}' for column in columns]
    rules.append('AND ({{switch}} <> 5 OR "city" <> "country")')
    parameters = [{"name": name} | UP_TO_9 for name in (*columns, "switch")]
    query = checked(select(COUNT, *rules), parameters=parameters)
    assert validate(small, asking(query)) == []
    # A few values of each, and not each pair of them.
    assert len(judged) <= 3 * len(parameters)


@pytest.mark.parametrize("rule", [("ne", 1), ("in", 1, "null")])
def test_a_default_filter_can_let_the_rows_without_a_value_in(small, rule):
    [line] = validate(small, asking(MEAN_LEVEL, dataset=filtered("level", *rule)))
    assert "AVG(level) would also take rows without a value" in line


def half_with_nulls():
    """Describe a hybrid table of which only one half marks missing values."""
    definition = events_table(parts=("offline", "realtime"))
    definition["realtime"]["tableIndexConfig"] = {"nullHandlingEnabled": False}
    return definition


@pytest.mark.parametrize(
    ("definition", "rows", "model", "words"),
    [
        (
            events_table(nulls=False),
            FEW,
            healthy(),
            "warning: dataset.default_filters[no_bots]: rows without a value pass, too",
        ),
        (
            half_with_nulls(),
            FEW,
            events_model(),
            "error: measures[durations]: duration_ms stores a missing value as 0",
        ),
        (
            events_table(nulls=False),
            FEW,
            asking(checked(select(COUNT, 'AND "country" IS NOT NULL'))),
            "error: verified_queries[asked]: country IS NOT NULL would also be true ",
        ),
        (
            events_table(nulls=False),
            FEW,
            asking(checked(select('COALESCE("country", \'none\') AS "place"'))),
            "error: verified_queries[asked]: COALESCE would change nothing in rows wit",
        ),
        (
            events_table(nulls=False),
            FEW,
            asking(
                counting('COALESCE("level", 5) BETWEEN {{x}} AND {{x}} + 1', **UP_TO_9)
            ),
            "error: verified_queries[asked]: COALESCE would change nothing in rows wit",
        ),
        (
            events_table(),
            [row | {"duration_ms": None} for row in FEW],
            healthy(),
            "warning: measures[durations]: no row has a value of duration_ms",
        ),
        (
            events_table(),
            [row | {"city": None} for row in FEW],
            asking(counting('"city" = {{x}}', dimension="city")),
            "warning: verified_queries[asked]: parameter x: there is no value to try",
        ),
        (
            events_table(),
            [row | {"stamp": None} for row in FEW],
            asking(
                counting('"stamp" > {{x}}', dimension="stamp"),
                dimensions=[*events_model()["dimensions"], STAMP],
            ),
            "warning: verified_queries[asked]: parameter x: there is no value to try",
        ),
        (
            events_table(),
            [FEW[0] | {"ts_hour": None}, *FEW[1:]],
            timed(bucket_columns=[{"column": "ts_hour", "grain": "hour"}]),
            "warning: dataset.time.bucket_columns: ts_hour isn't used, because its fir",
        ),
        (
            events_table(parts=("realtime",), upsertConfig={"mode": "FULL"}),
            FEW,
            events_model(
                **dataset(bucket_columns=[{"column": "ts_hour", "grain": "hour"}])
            ),
            "warning: dataset.time.bucket_columns: ts_hour isn't used, because the tab",
        ),
        (events_table(), [], healthy(), "error: dataset: the table has no rows"),
        (
            events_table(name="other"),
            FEW,
            healthy(),
            "error: dataset: Pinot has no table events",
        ),
    ],
)
def test_validate_finds_what_only_the_table_shows(definition, rows, model, words):
    pinot = FakePinot()
    pinot.add(definition, rows)
    lines = validate(pinot, model)
    assert any(words in line for line in lines), lines


@pytest.mark.parametrize("missing", [0, 2])
def test_validate_says_what_a_text_like_null_stands_for(missing):
    cities = [*[None] * missing, "NULL", "NULL"]
    rows = [
        row | dict.fromkeys(("city", "country"), city)
        for row, city in zip(FEW, cities, strict=False)
    ]
    nowhere = {"dimension": "city", "values": ["NULL"]}
    model = edited("measures", "web_events", filters=[nowhere])
    aliases = {"nowhere": "NULL", "no land": "null", "England": "GB"}
    model["dimensions"][2]["value_aliases"] = aliases
    said = [line for line in validate(holding(rows), model) if "like any" in line]
    places = ["value_aliases[nowhere]", "measures[web_events].filters"]
    assert len(said) == (2 if missing else 0)
    for line, place in zip(said, places, strict=bool(missing)):
        assert line.startswith("warning: ") and place in line
        assert line.endswith("2 rows without a value, which a filter calls null")


@pytest.mark.parametrize("nulls", [True, False])
@pytest.mark.parametrize(
    ("time", "place"), [("ts", "dimensions[stamp]"), ("stamp", "dataset.time")]
)
def test_validate_says_if_a_default_is_not_known(time, place, nulls):
    definition = events_table(nulls=nulls)
    [stamp] = [
        spec
        for spec in definition["schema"]["dateTimeFieldSpecs"]
        if spec["name"] == "stamp"
    ]
    stamp["defaultNullValue"] = ms("2026-01-01")
    pinot = FakePinot()
    pinot.add(definition, FEW)
    model = timed(column=time)
    model["dimensions"].append(STAMP)
    said = [line for line in validate(pinot, model) if "nobody can tell" in line]
    assert len(said) == (0 if nulls else 1)
    assert all(line.startswith(f"warning: {place}: ") for line in said)


def test_validate_says_if_results_can_not_show_a_label(small):
    bot = {"id": "bot", "column": "is_bot", "null_label": "unknown"}
    [line] = validate(small, healthy(dimensions=[*events_model()["dimensions"], bot]))
    assert line.startswith("warning: dimensions[bot].null_label: only filters know it.")


def test_validate_says_how_to_decide_about_missing_values():
    pinot = holding(FEW, nulls=False)
    [line] = [line for line in validate(pinot, healthy()) if "[durations]" in line]
    assert line.startswith("error: ")
    for missing in ("skip", "keep"):
        assert f"missing: {missing}" in line or f"or {missing}" in line
        model = healthy()
        for measure in model["measures"]:
            if measure.get("column") == "duration_ms":
                measure["missing"] = missing
        assert not any("duration" in line for line in validate(pinot, model))


@pytest.mark.parametrize(
    ("word", "places"),
    [
        ("PERCENTILETDIGEST", ["metrics[p95_duration]"]),
        ('GROUP BY "country"', ["dimensions[country]"]),
        ("'WEEK'", ["dataset.time, by week"]),
        ('SELECT DISTINCT "', ["dataset"]),
    ],
)
def test_a_query_that_takes_too_long_is_named_and_the_rest_is_tried(
    small, word, places
):
    small.tamper = failing(word, 250)
    lines = validate(small, healthy())
    assert [line.split(": ")[1] for line in lines] == places
    assert all(line.startswith("error: ") and "time limit" in line for line in lines)


def refusal(status, url="http://broker.test:8099/query/sql"):
    """Make the error of the HTTP client for an answer with some status."""
    request = httpx.Request("POST", url)
    response = httpx.Response(status, request=request)
    return httpx.HTTPStatusError("no", request=request, response=response)


def test_a_query_with_an_http_error_is_named_and_the_rest_is_tried(small):
    def tamper(sql, payload):
        if '"slow"' in sql:
            raise refusal(504)

    small.tamper = tamper
    slow, empty = checked(select('COUNT(*) AS "slow"')), select(COUNT, NOWHERE)
    lines = validate(small, asking(slow, checked(empty, id="empty")))
    assert (
        "error: verified_queries[asked]: a small query gives no numbers: Pinot "
        "answered with HTTP 504 at http://broker.test:8099/query/sql."
    ) in lines
    assert any("verified_queries[empty]: it finds nothing" in line for line in lines)


def test_validate_stops_if_even_the_first_look_takes_too_long(small):
    small.tamper = failing("SELECT", 250)
    [line] = validate(small, healthy())
    assert line.startswith("error: dataset: ") and "time limit" in line


def test_validate_calls_no_value_missing_if_there_are_too_many_to_list(small):
    small.lowers_limit_to = 2
    model = edited("dimensions", "platform", values=["web", "ios", "android", "tv"])
    assert not any("no row of platform" in line for line in validate(small, model))


def test_a_check_that_takes_too_long_hides_no_mistake(small):
    small.tamper = failing("SELECT DISTINCT", 250)
    lines = validate(small, asking(checked(select('NOPE("score") AS "n"'))))
    assert any("verified_queries[asked]" in line for line in lines), lines


def test_validate_says_why_a_default_filter_does_not_work(small):
    drop(small, "is_bot")
    lines = validate(small, healthy())
    assert any("no column is_bot" in line for line in lines), lines


@pytest.mark.parametrize(
    "model",
    [
        edited("measures", "web_events", filters=[HIGH]),
        asking(checked(request={"metrics": ["event_count"], "filters": [HIGH]})),
    ],
    ids=["measure", "saved request"],
)
def test_validate_goes_on_after_a_filter_of_the_wrong_type(small, model):
    lines = validate(small, model)
    assert any("'high' is not an INT value" in line for line in lines), lines


def test_validate_can_try_a_query_on_a_column_of_long_texts():
    pinot = holding([row | {"city": "x" * 1025} for row in FEW])
    model = asking(counting('"city" IN ({{x}})', dimension="city"))
    assert not any(line.startswith("error") for line in validate(pinot, model))


ALIASES = {f"name {number}": "DE" for number in range(20)} | {"fr": "DE"}
SWAPPED = {"numerator": "all_events", "denominator": "web_events"}
OPPOSITE = BOTS | {"id": "bots", "text": "Only bots."}
NOTHING_LEFT = TIMELESS | {"default_filters": [*TIMELESS["default_filters"], OPPOSITE]}


@pytest.mark.parametrize(
    ("change", "model", "place"),
    [
        (
            {},
            edited("dimensions", "platform", values=["web", "ios"], value_aliases={}),
            "dimensions[platform]",
        ),
        ({}, edited("dimensions", "country", value_aliases=ALIASES), "[country]"),
        ({}, edited("metrics", "web_share", **SWAPPED), "metrics[web_share]"),
        ({}, healthy(dataset=NOTHING_LEFT), "dataset.default_filters"),
        ({"amount": None}, healthy(), "amounts"),
        ({}, asking(checked(select('MAX("score") AS "n"', NOWHERE))), "[asked]"),
        (
            {},
            asking(checked(request={"metrics": ["event_count"], "filters": [BONN]})),
            "[asked]",
        ),
    ],
    ids=[
        "a value that the model lacks",
        "an alias that is a value",
        "a ratio over 1",
        "filters that leave nothing",
        "a sum that is always empty",
        "a query without a number",
        "a saved filter without rows",
    ],
)
def test_validate_finds_a_mistake_that_the_data_shows(change, model, place):
    lines = validate(holding([row | change for row in FEW]), model)
    assert any(place in line for line in lines), lines


@pytest.mark.parametrize(
    ("time", "words"),
    [
        (lambda ts: None, "no time, so no range has them"),
        (lambda ts: ts + 400 * DAY, "a time after now, so no range has them yet"),
        (lambda ts: ts // 1000, "a time in the first weeks of 1970"),
    ],
    ids=["missing", "in the future", "in seconds"],
)
def test_validate_finds_times_that_can_not_be_right(time, words):
    rows = [row | {"ts": time(row["ts"])} for row in FEW[::2]] + FEW[1::2]
    lines = validate(holding(rows), healthy())
    said = f"warning: dataset.time: 75 of 150 rows have {words}"
    assert any(line.startswith(said) for line in lines), lines


def test_validate_does_not_call_a_table_empty_that_only_has_no_times():
    [line] = validate(holding([row | {"ts": None} for row in FEW]), healthy())
    assert "none of its 150 rows has a time up to now" in line


@pytest.mark.parametrize(
    "time",
    [{"resolution": "hour"}, {"bucket_columns": [{"column": "day", "grain": "day"}]}],
)
def test_validate_holds_only_rows_with_a_time_against_the_model(time):
    hours = [row | {"ts": row["ts_hour"]} for row in FEW]
    # Pinot loads this one within the newest hour, and stores that as its time.
    pinot = FakePinot(loaded=hours[-1]["ts"] + MINUTE)
    pinot.add(events_table(), [*hours, FEW[0] | {"ts": None, "day": None}])
    lines = validate(pinot, events_model(**dataset(**time)))
    assert not any(line.startswith("error") for line in lines), lines


# Init: a draft loads, and only its owner's words are missing.

MILLIS = {"dataType": "LONG", "format": "1:MILLISECONDS:EPOCH"}
DAYS = {"dataType": "INT", "format": "1:DAYS:EPOCH"}
TEXT = {"dataType": "STRING", "format": "1:DAYS:SIMPLE_DATE_FORMAT:yyyy-MM-dd"}


def drafted(folder, definition):
    """Write the draft for a table to a file, and read it as a model."""
    file = folder / "draft.yaml"
    file.write_text(draft(definition["tableName"], definition), encoding="utf-8")
    loaded = load_models(file)
    assert loaded.problems == {}
    return loaded.models[file.name]


def summed(definition):
    """Give every metric column a star-tree that sums it, so that a draft does."""
    pairs = [f"SUM__{it['name']}" for it in definition["schema"]["metricFieldSpecs"]]
    tree = {"dimensionsSplitOrder": [], "functionColumnPairs": pairs}
    for part in ("offline", "realtime"):
        if part in definition:
            definition[part]["tableIndexConfig"]["starTreeIndexConfigs"] = [tree]
    return definition


def opened(model, pinot):
    """Serve a draft."""
    loaded = Loaded({"draft.yaml": model}, {})
    return Service(loaded, pinot, now=lambda: END, drafts=True)


def test_a_draft_uses_each_column_as_its_type_allows(tmp_path):
    kinds = ["INT", "LONG", "FLOAT", "DOUBLE", "BIG_DECIMAL", "BOOLEAN", "STRING"]
    several = {"dataType": "INT", "singleValueField": False}
    definition = table(
        "all_types",
        {f"d_{kind}": kind for kind in [*kinds, "JSON", "BYTES"]} | {"tags": several},
        {f"m_{kind}": kind for kind in [*kinds[:5], "BYTES"]} | {"parts": several},
        {"ts": MILLIS, "updated": {"dataType": "TIMESTAMP"}, "day": TEXT},
    )
    model = drafted(tmp_path, summed(definition))
    assert model.status == "draft"
    columns = [item.column for item in model.dimensions]
    assert columns == [*(f"d_{kind}" for kind in kinds), "tags", "day"]
    assert not any(item.lookup for item in model.dimensions)
    assert [(item.aggregation, item.column) for item in model.measures] == [
        ("count", None),
        *(("sum", f"m_{kind}") for kind in kinds[:5]),
    ]


@pytest.mark.parametrize(
    ("times", "parts", "column", "words"),
    [
        ({"ts": MILLIS, "day": DAYS}, ("offline",), "ts", "loaded in whole days"),
        ({"day": DAYS}, ("offline",), "day", "zone: UTC\n"),
        ({"ts": MILLIS}, ("realtime",), "ts", "# completeness_lag"),
        ({"ts": MILLIS}, ("offline", "realtime"), "ts", "# completeness_lag"),
        ({"day": TEXT}, ("offline",), None, "day doesn't count one unit since 1970"),
        ({}, ("offline",), None, "has no time column"),
    ],
)
def test_a_draft_says_what_there_is_to_know_about_time(
    tmp_path, times, parts, column, words
):
    definition = table("visits", {"city": "STRING"}, {}, times, parts=parts)
    time = drafted(tmp_path, definition).dataset.time
    assert (time and time.column) == column
    assert words in draft("visits", definition)


@pytest.mark.parametrize(
    ("column", "granularity", "resolution"),
    [
        (MILLIS, "1:DAYS", "day"),
        (MILLIS, "DAYS|1", "day"),
        (MILLIS, "1:HOURS", "hour"),
        ({"dataType": "TIMESTAMP"}, "HOURS", "hour"),
        ({"dataType": "LONG", "format": "1:HOURS:EPOCH"}, "1:DAYS", "day"),
        (MILLIS, "1:SECONDS", None),
        (MILLIS, "15:MINUTES", None),
        (DAYS, "1:DAYS", None),
        (DAYS, "1:HOURS", None),
    ],
)
def test_a_draft_says_what_the_schema_knows_about_the_resolution(
    tmp_path, column, granularity, resolution
):
    time = {"at": column | {"granularity": granularity}}
    definition = table("visits", {"city": "STRING"}, {}, time)
    found = drafted(tmp_path, definition).dataset.time
    assert (found.resolution, found.zone) == (resolution, "UTC")
    # Whole days are those of UTC, so there is no zone to choose.
    has_choice = "zone in which a day begins" in draft("visits", definition)
    assert has_choice == (resolution != "day" and column is not DAYS)


def test_a_draft_knows_the_older_way_to_describe_a_time_column():
    definition = table("visits", {"city": "STRING"}, {}, {"ts": MILLIS})
    del definition["schema"]["dateTimeFieldSpecs"]
    time = {"name": "ts", "dataType": "LONG", "timeType": "MILLISECONDS"}
    definition["schema"]["timeFieldSpec"] = {"incomingGranularitySpec": time}
    assert "has no time column" not in draft("visits", definition)


@pytest.mark.parametrize("nulls", [False, True])
def test_a_draft_says_that_a_sum_can_be_null(nulls):
    definition = table("sales", {}, {"refund": "INT"}, nulls=nulls)
    assert ("on_empty: zero" in draft("sales", summed(definition))) == nulls


def test_a_table_without_columns_can_still_be_counted(tmp_path):
    model = drafted(tmp_path, table("empty"))
    assert model.dimensions == []
    assert [item.id for item in model.metrics] == ["row_count"]


@pytest.mark.parametrize(
    ("columns", "ids"),
    [
        (["ArrDelay", "userID", "HTTPCode"], ["arr_delay", "user_id", "http_code"]),
        (["userId", "user_id", "User-Id"], ["user_id", "user_id_2", "user_id_3"]),
        (["1st", "_", "time_bucket"], ["c_1st", "c_", "c_time_bucket"]),
        (["it's", "x: y", "#h", "yes"], ["it_s", "x_y", "h", "yes"]),
        (["A" * 100, "A" * 99 + "B"], ["a" * 56, "a" * 56 + "_2"]),
    ],
)
def test_a_draft_makes_ids_from_names(tmp_path, columns, ids):
    model = drafted(tmp_path, table("names", dict.fromkeys(columns, "STRING")))
    assert [item.column for item in model.dimensions] == columns
    assert [item.id for item in model.dimensions] == ids


def test_a_draft_has_an_id_of_its_own_for_each_metric(tmp_path):
    columns = ["rows", "Rows", "total_x", "x", "null"]
    kinds = {"total_rows": "STRING"}, dict.fromkeys(columns, "INT")
    model = drafted(tmp_path, summed(table("names", *kinds)))
    names = [item.id for item in [*model.dimensions, *model.metrics]]
    assert len(set(names)) == len(names) == 7
    assert [item.column for item in model.measures[1:]] == columns


@pytest.mark.parametrize(
    ("dimensions", "metrics"),
    [
        (["rowCount"], []),
        (["total_x", "Total_X"], ["x"]),
        (["true"], []),
        (["null"], []),
    ],
)
def test_a_draft_loads_whatever_the_columns_are_called(tmp_path, dimensions, metrics):
    columns = dict.fromkeys(dimensions, "INT"), dict.fromkeys(metrics, "INT")
    drafted(tmp_path, summed(table("names", *columns)))


def test_a_draft_loads_for_one_half_of_a_table(tmp_path):
    definition = table("visits", {"city": "STRING"})
    drafted(tmp_path, definition | {"tableName": "visits_OFFLINE"})


@pytest.mark.parametrize(
    ("nulls", "rule", "total"), [(True, None, 6), (False, "skip", 7)]
)
def test_a_draft_does_not_add_up_defaults(tmp_path, nulls, rule, total):
    kinds = {
        name: {"dataType": "INT", "defaultNullValue": default}
        for name, default in [("left", -1), ("sold", 0), ("late", -(2**31))]
    }
    definition = table("stock", {"shop": "STRING"}, kinds, nulls=nulls)
    pinot = FakePinot()
    pinot.add(definition, [dict.fromkeys(kinds, count) for count in (5, None, 2, -1)])
    model = drafted(tmp_path, summed(definition))
    assert [measure.missing for measure in model.measures] == [None, rule, None, None]
    metrics = ["total_left", "total_sold", "total_late", "row_count"]
    request = QueryRequest(dataset="stock", metrics=metrics)
    content = opened(model, pinot).query_metrics(request).content
    assert content["rows"] == [[total, 6, 6, 4]]


def test_validate_lists_what_the_owner_still_has_to_write(tmp_path, small):
    model = drafted(tmp_path, summed(deepcopy(small.definitions["events"])))
    found = [*check(opened(model, small), model)]
    assert not any(item.is_error for item in found)
    assert {item.place for item in found if "TODO" in item.text} == {
        "owner",
        "description",
        "metrics[row_count]",
        "metrics[total_duration_ms]",
        "metrics[total_amount]",
    }


# The commands.


@pytest.fixture
def command(capsys, monkeypatch, small):
    """Run a command at the time of the data, and give its code and what it wrote."""
    monkeypatch.setattr(cli, "Service", partial(Service, now=lambda: END))

    def run(*words, client=small):
        code = cli.main([str(word) for word in words], client)
        written = capsys.readouterr()
        return code, written.out, written.err

    return run


def write(file, content):
    """Write some JSON to a file, and return the file."""
    file.parent.mkdir(exist_ok=True)
    file.write_text(json.dumps(content), encoding="utf-8")
    return file


LOST = edited("dimensions", "city", column="town")


@pytest.mark.parametrize(
    ("model", "options", "code", "last"),
    [
        (healthy(), ["--strict"], 0, "no errors, no warnings"),
        (UNSURE, [], 0, "no errors, 1 warning"),
        (UNSURE, ["--strict"], 1, "no errors, 1 warning"),
        (UNSURE, ["--strict", "--offline"], 0, "no errors, no warnings"),
        (LOST, [], 1, "1 error, no warnings"),
        (LOST, ["--offline"], 0, "no errors, no warnings"),
        (healthy(owners="me"), ["--offline"], 1, "1 error, no warnings"),
    ],
)
def test_validate_ends_with_a_count_and_a_code(
    command, small, tmp_path, model, options, code, last
):
    file = write(tmp_path / "events.json", model)
    found, out, err = command("validate", file, *options)
    assert (found, out.splitlines()[-1], err) == (code, last, "")
    assert bool(small.queries) == ("--offline" not in options)


def test_validate_needs_no_pinot_to_see_that_a_text_is_missing(command, tmp_path):
    file = write(tmp_path / "events.json", events_model(owner="TODO"))
    code, out, _ = command("validate", file, "--offline")
    assert code == 1
    assert "owner: still says TODO" in out


def test_validate_goes_through_every_file_of_a_folder(command, tmp_path):
    write(tmp_path / "a.json", events_model(id="Wrong", owner=5))
    (tmp_path / "b.yaml").write_text("id: [\n", encoding="utf-8")
    write(tmp_path / "c.json", LOST)
    write(tmp_path / "d.json", healthy(id="other", status="draft"))
    (tmp_path / "notes.txt").write_text("nothing", encoding="utf-8")
    code, out, _ = command("validate", tmp_path)
    lines = out.splitlines()
    assert code == 1
    assert [line for line in lines if not line.startswith(" ")] == [
        "a.json: can't be used",
        "b.yaml: can't be used",
        "c.json: events 1.0.0, approved",
        "d.json: other 1.0.0, draft",
        "4 errors, no warnings",
    ]
    for place in ("id", "owner", "line 2, column 1", "dimensions[city]"):
        assert any(line.startswith(f"  error: {place}: ") for line in lines), place


def test_validate_says_that_the_table_filter_leaves_out_a_table(command, tmp_path):
    file = write(tmp_path / "m.json", events_model())
    code, out, _ = command("validate", file, client=FakePinot(hidden={"events"}))
    assert code == 1
    assert "  error: dataset: the table filter leaves out events, so " in out


@pytest.mark.parametrize(
    ("error", "said"),
    [
        (requests.ConnectionError("refused"), "Pinot can't be reached: refused"),
        (refusal(403), "Pinot answered with HTTP 403"),
        (KeyError("dataType"), "the check broke off with KeyError('dataType')"),
    ],
)
def test_what_ends_the_check_of_one_model_hides_nothing_about_the_next(
    command, small, tmp_path, error, said
):
    small.definitions["gone"] = error
    write(tmp_path / "a.json", events_model(id="gone", dataset={"table": "gone"}))
    write(tmp_path / "b.json", LOST)
    code, out, _ = command("validate", tmp_path)
    first, broken, second, *rest = out.splitlines()
    assert (code, first) == (1, "a.json: gone 1.0.0, approved")
    assert broken.startswith(f"  error: dataset: {said}")
    assert second == "b.json: events 1.0.0, approved"
    assert any("dimensions[city]" in line for line in rest)
    assert rest[-1] == "2 errors, no warnings"


@pytest.mark.parametrize("name", ["missing", "missing.yaml", "."])
@pytest.mark.parametrize(("word", "rest"), [("validate", []), ("query", ["{}"])])
def test_a_path_without_models_is_an_error(command, tmp_path, name, word, rest):
    code, out, err = command(word, tmp_path / name, *rest)
    assert (code, out) == (1, "")
    assert str(tmp_path / name) in err


def test_the_models_of_the_guide_and_of_the_examples_are_valid(command, tmp_path):
    guide = (ROOT / "docs/semantic-layer.md").read_text(encoding="utf-8")
    [small] = [
        block.split("```")[0]
        for block in guide.split("```yaml\n")
        if block.startswith("format: ")
    ]
    (tmp_path / "guide.yaml").write_text(small, encoding="utf-8")
    for path in (tmp_path, ROOT / "examples/semantic_models"):
        code, out, _ = command("validate", path, "--offline")
        assert (code, out.splitlines()[-1]) == (0, "no errors, no warnings"), out


def test_init_writes_a_draft_that_answers_questions(command, small, tmp_path):
    small.definitions["events"] = summed(deepcopy(small.definitions["events"]))
    file = tmp_path / "events.yaml"
    code, out, err = command("init", "events", "--output", file)
    assert (code, err) == (0, "")
    assert str(file) in out
    request = {
        "metrics": ["row_count", "total_amount"],
        "dimensions": ["country"],
        "time": {"start": "2026-10-27", "end": "2026-11-03"},
    }
    code, out, _ = command("query", file, json.dumps(request), "--json")
    groups = defaultdict(list)
    for row in FEW:
        if ms("2026-10-27T00:00:00") <= row["ts"] < ms("2026-11-03T00:00:00"):
            groups[row["country"]].append(row["amount"])
    wanted = [[name, len(found), sum(found)] for name, found in groups.items()]
    assert code == 0
    assert json.loads(out)["rows"] == sorted(wanted, key=lambda row: row[0] or "null")


def test_init_prints_nothing_but_the_draft(command, tmp_path):
    code, out, err = command("init", "events")
    assert (code, err) == (0, "")
    (tmp_path / "piped.yaml").write_text(out, encoding="utf-8")
    assert load_models(tmp_path / "piped.yaml").problems == {}


def test_init_keeps_a_file_that_is_there(command, tmp_path):
    file = tmp_path / "events.yaml"
    file.write_text("mine", encoding="utf-8")
    code, out, err = command("init", "events", "-o", file)
    assert (code, out) == (1, "")
    assert file.name in err
    assert file.read_text(encoding="utf-8") == "mine"


def test_init_says_that_there_is_no_such_table(command):
    code, out, err = command("init", "evnts")
    assert (code, out) == (1, "")
    assert "no table evnts" in err


def test_the_first_step_of_the_guide_works_in_an_empty_folder(command, tmp_path):
    code, _, _ = command("init", "events", "--output", tmp_path / "models/events.yaml")
    assert code == 0


ASKED = {"metrics": ["event_count"], "time": WEEK}
WEEKLY = len(seen(rows=FEW))


@pytest.mark.parametrize("mark", ["", "\ufeff"], ids=["", "from Windows"])
def test_a_request_can_be_an_argument_a_file_or_the_standard_input(
    command, monkeypatch, tmp_path, mark
):
    file = write(tmp_path / "models/events.json", events_model())
    request = tmp_path / "request.json"
    request.write_text(mark + json.dumps(ASKED), encoding="utf-8")
    monkeypatch.setattr("sys.stdin", io.StringIO(mark + json.dumps(ASKED)))
    ways = [f" {json.dumps(ASKED)}", request, "-"]
    answers = [command("query", file.parent, way) for way in ways]
    assert [code for code, _, _ in answers] == [0, 0, 0]
    assert len({out for _, out, _ in answers}) == 1
    assert f"| {WEEKLY} |" in answers[0][1]


@pytest.mark.parametrize(
    ("given", "field", "words"),
    [
        (ASKED, "rows", f"[[{WEEKLY}]]"),
        ({"id": "asked", "time": WEEK}, "rows", f"[[{WEEKLY}]]"),
        ({"dimension": "platform", "values": ["WEB"]}, "rows", "'web'"),
        ({"query": "revenue"}, "datasets", "revenue_per_user"),
        ({}, "dataset", "growth-data"),
    ],
)
def test_the_fields_of_a_request_say_which_tool_it_is_for(
    command, tmp_path, given, field, words
):
    file = write(tmp_path / "m.json", events_model(verified_queries=[counting()]))
    code, out, err = command("query", file, json.dumps(given), "--json")
    assert (code, err) == (0, "")
    content = json.loads(out)
    assert content["status"] == "complete"
    assert words in str(content[field])


@pytest.mark.parametrize(
    ("written", "words"),
    [
        ('{"metrics": ["event_count"', "line 1"),
        ('{"metrics": ["event_count"], "limit": -1}', "for query_metrics.\nlimit: "),
        ('{"id": "asked", "time": {"lsat": 7}}', "for run_verified_query.\ntime.lsat"),
        ("request.json", "request.json"),
        ("-", "JSON object"),
    ],
)
def test_a_request_that_can_not_be_read_is_an_error(
    command, monkeypatch, tmp_path, written, words
):
    monkeypatch.setattr("sys.stdin", io.StringIO("[1]"))
    file = write(tmp_path / "m.json", events_model())
    code, out, err = command("query", file, written)
    assert (code, out) == (1, "")
    assert words in err


def test_a_misspelt_field_brings_up_the_right_one(command, tmp_path):
    file = write(tmp_path / "m.json", events_model())
    _, _, err = command("query", file, json.dumps({"metric": ["event_count"]}))
    assert "metrics" in err


def test_with_several_models_a_request_names_one(command, tmp_path):
    write(tmp_path / "a.json", events_model())
    write(tmp_path / "b.json", events_model(id="other", status="draft"))
    code, out, err = command("query", tmp_path, json.dumps(ASKED))
    assert (code, out) == (1, "")
    assert "dataset" in err
    for name in ("events", "other"):
        request = json.dumps(ASKED | {"dataset": name})
        code, out, _ = command("query", tmp_path, request, "--json")
        assert json.loads(out)["provenance"]["model"] == f"{name}@1.0.0"
    _, out, _ = command("query", tmp_path, json.dumps(ASKED | {"dataset": "x"}))
    assert "events, other" in out


def test_a_draft_beside_the_approved_model_is_tried_by_its_own_file(command, tmp_path):
    write(tmp_path / "events.json", events_model())
    changes = {"version": "1.1.0", "status": "draft"}
    draft = write(tmp_path / "next.json", events_model(**changes))
    for path, version in {tmp_path: "1.0.0", draft: "1.1.0"}.items():
        _, out, _ = command("query", path, json.dumps(ASKED), "--json")
        assert json.loads(out)["provenance"]["model"] == f"events@{version}"


def test_query_uses_the_models_that_have_no_problem(command, tmp_path):
    write(tmp_path / "a.json", {"id": "a"})
    file = write(tmp_path / "b.json", events_model())
    code, out, _ = command("query", tmp_path, json.dumps(ASKED), "--json")
    assert (code, json.loads(out)["rows"]) == (0, [[WEEKLY]])
    file.unlink()
    code, out, err = command("query", tmp_path, json.dumps(ASKED))
    assert (code, out) == (1, "")
    assert "a.json: version: is required" in err


@pytest.mark.parametrize("word", ["init", "validate", "query"])
@pytest.mark.parametrize(
    "error", [requests.ConnectionError("refused"), httpx.ConnectTimeout("too late")]
)
def test_a_pinot_that_does_not_answer_is_an_error(command, tmp_path, word, error):
    file = write(tmp_path / "m.json", events_model())
    rest = {"init": ["events"], "validate": [file], "query": [file, json.dumps(ASKED)]}
    client = FakePinot(definitions={"events": error})
    code, out, err = command(word, *rest[word], client=client)
    assert code == 1
    assert f"Pinot can't be reached: {error}\n" in out + err


@pytest.mark.parametrize("word", ["validate", "query"])
@pytest.mark.parametrize(
    ("error", "said"),
    [
        (requests.ConnectionError("refused"), "Pinot can't be reached: refused\n"),
        (refusal(404), "/query/sql. Check the address in PINOT_BROKER_URL.\n"),
    ],
)
def test_a_broker_that_does_not_answer_is_an_error(
    command, small, tmp_path, word, error, said
):
    def tamper(sql, payload):
        raise error

    small.tamper = tamper
    file = write(tmp_path / "m.json", events_model())
    rest = [json.dumps(ASKED)] if word == "query" else []
    code, out, err = command(word, file, *rest)
    assert code == 1
    assert said in out + err


@pytest.mark.parametrize("word", ["init", "validate", "query"])
@pytest.mark.parametrize(
    ("status", "body", "said"),
    [
        (
            401,
            "",
            "Pinot answered with HTTP 401 at http://pinot.test:9000/tableConfigs/events"
            ". The PINOT_* settings have no credentials with the right to read that.\n",
        ),
        (
            404,
            '{"code":404,"error":"HTTP 404 Not Found"}',
            "Pinot answered with HTTP 404 at http://pinot.test:9000/tableConfigs/events"
            ". Check the address in PINOT_CONTROLLER_URL.\n",
        ),
        (
            503,
            "",
            "Pinot answered with HTTP 503 at http://pinot.test:9000/tableConfigs/events"
            ".\n",
        ),
        (200, "<html>Sign in</html>", "isn't what Pinot's controller sends. Check"),
    ],
)
def test_an_answer_without_a_table_is_told_from_no_answer(
    command, monkeypatch, caplog, tmp_path, word, status, body, said
):
    def get(url, **_):
        response = requests.Response()
        response.status_code, response.url = status, url
        response._content = body.encode()
        return response

    monkeypatch.setattr(requests, "get", get)
    address = "http://admin:s3cr3t@pinot.test:9000"
    login = [None, None, None]
    client = PinotClient(PinotConfig(address, "broker", 80, "http", *login, "", False))
    file = write(tmp_path / "m.json", events_model())
    rest = {"init": ["events"], "validate": [file], "query": [file, json.dumps(ASKED)]}
    code, out, err = command(word, *rest[word], client=client)
    assert code == 1
    assert said in out + err
    assert "can't be reached" not in out + err
    assert "s3cr3t" not in out + err + caplog.text


@pytest.mark.parametrize(
    ("words", "code", "said"),
    [
        (["--help"], 0, ["init", "validate", "query"]),
        (["init", "--help"], 0, ["table", "--output"]),
        (["validate", "--help"], 0, ["path", "--offline", "--strict"]),
        (["query", "--help"], 0, ["path", "request", "--json", "stdin"]),
        ([], 2, ["COMMAND"]),
        (["check"], 2, ["check", "validate"]),
        (["query", "models"], 2, ["request"]),
    ],
)
def test_help_and_wrong_usage(capsys, words, code, said):
    with pytest.raises(SystemExit) as stopped:
        cli.main(words, FakePinot())
    assert stopped.value.code == code
    written = capsys.readouterr()
    assert all(word in (written.err if code else written.out) for word in said)
