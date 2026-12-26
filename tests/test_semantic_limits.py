"""The time and the memory that a call may take, also for SQL that an owner wrote."""

from contextlib import nullcontext
from dataclasses import replace
from threading import Event, Thread
import time

import httpx
import httpx2
import pytest
import requests
from semantic_pinot import FakePinot, events, events_model, events_table, serve

from mcp_pinot.pinot_client import BeforeSubmission
from mcp_pinot.semantic import deadlines
from mcp_pinot.semantic.budget import shape_of
from mcp_pinot.semantic.cost import cost_class, evidence
from mcp_pinot.semantic.engine import Answer, Cache, WaitTimeout
from mcp_pinot.semantic.findings import Reason
from mcp_pinot.semantic.physical import read_table
from mcp_pinot.semantic.request import QueryRequest, VerifiedRequest
from mcp_pinot.semantic.templates import prepare

ROWS = events()
WEEK = {"last": 7, "unit": "day"}
BY_CITY = 'GROUP BY "city"\nORDER BY "city"'
COUNT = 'COUNT(*) AS "n"'
HLL = 'DISTINCTCOUNTHLL("user_id", 12)'
# The stand-in stores a missing user as the smallest LONG and a missing score as null.
USERS, SCORED = 'AND "user_id" > 0', 'AND "score" IS NOT NULL'
LOW = {"max_sketch_state_bytes": 28 * 1024}
STALE = [{"errorCode": 190, "message": "unknown column"}]


@pytest.fixture
def clock(monkeypatch):
    """The seconds on a clock that only a test moves."""
    hand = [1000.0]
    monkeypatch.setattr("time.monotonic", lambda: hand[0])
    return hand


def start(items=COUNT, *rest, policy=None):
    """Serve a model with one verified query, over the events of a stand-in."""
    lines = [f"SELECT {items}", 'FROM "events"']
    lines += ["WHERE {{time_range}} AND {{default_filters}}", *rest, "LIMIT {{limit}}"]
    query = {
        "id": "asked",
        "question": "How many events were there?",
        "verified": {"by": "growth-data", "at": "2026-10-01"},
        "sql": "\n".join(lines),
    }
    pinot = FakePinot()
    pinot.add(events_table(), ROWS)
    more = {"policy": policy} if policy else {}
    return pinot, serve(pinot, events_model(verified_queries=[query], **more))


def run(service, agent=True, **request):
    """Run the verified query, in a call with a budget unless told otherwise."""
    asked = {"dataset": "events", "id": "asked", "time": WEEK} | request
    with deadlines.agent_budget() if agent else nullcontext():
        return service.run_verified_query(VerifiedRequest.model_validate(asked)).content


def reasons(content):
    return [reason["code"] for reason in content["refusal"]["reasons"]]


def sent(pinot, text):
    return any(text in query.sql for query in pinot.queries)


# Time.


def test_a_budget_belongs_to_one_call_and_is_not_nested(clock):
    assert deadlines.current() is None
    with deadlines.agent_budget() as outer:
        clock[0] += 1
        with deadlines.agent_budget() as inner:
            assert inner is outer
        assert outer.left_ms() == 3500
        assert deadlines.is_agent()
    assert deadlines.current() is None


def test_a_statement_gets_no_more_than_4_seconds_in_a_call_with_a_budget(clock):
    pinot, service = start()
    run(service, agent=False)
    assert pinot.queries[-1].timeout_ms == 10_000
    pinot, service = start()
    run(service)
    assert pinot.queries[-1].timeout_ms == 4000


@pytest.mark.parametrize(
    ("agent", "status"), [(False, "complete"), (True, "incomplete")]
)
def test_a_late_answer_is_not_used_in_a_call_with_a_budget(clock, agent, status):
    pinot, service = start()

    def ignore_the_timeout(sql, payload):
        clock[0] += 5 * ('AS "n"' in sql)

    pinot.tamper = ignore_the_timeout
    content = run(service, agent)
    assert content["status"] == status
    if agent:
        assert content["incomplete"]["code"] == "TIMEOUT"
        assert "rows" not in content


def test_a_late_answer_is_judged_by_the_timeout_that_was_sent(clock):
    pinot, service = start(policy={"timeout_ms": 1000})

    def take_two_seconds(sql, payload):
        clock[0] += 2 * ('AS "n"' in sql)

    pinot.tamper = take_two_seconds
    content = run(service)
    # It was in time for the call and for the 4 seconds, but not for its own second.
    assert pinot.queries[-1].timeout_ms == 1000
    assert content["incomplete"]["code"] == "TIMEOUT"


@pytest.mark.parametrize(
    "error, sent",
    [
        (requests.Timeout, True),
        (httpx.ReadTimeout, True),
        (httpx2.ReadTimeout, True),
        (BeforeSubmission, False),
    ],
)
def test_transport_timeout_discards_rows_and_tracks_submission(error, sent):
    pinot, service = start()

    def late(sql, payload):
        if 'AS "n"' in sql:
            raise error("late")

    pinot.tamper = late
    content = run(service)
    assert content["incomplete"]["code"] == "TIMEOUT"
    assert "rows" not in content
    assert content["cost"]["answer_query_sent"] is sent


@pytest.mark.parametrize("sdk", [httpx, httpx2])
@pytest.mark.parametrize(
    "failure, code, sent",
    [
        ("ReadError", "BROKER_UNAVAILABLE", True),
        ("RemoteProtocolError", "BROKER_UNAVAILABLE", True),
        ("ConnectError", "BROKER_UNAVAILABLE", False),
        ("ConnectTimeout", "TIMEOUT", False),
        ("PoolTimeout", "TIMEOUT", False),
    ],
)
def test_transport_failure_preserves_dispatched_queries(sdk, failure, code, sent):
    pinot, service = start()
    error = getattr(sdk, failure)

    def fail(sql, payload):
        if 'AS "n"' in sql:
            raise error("private broker details")

    pinot.tamper = fail
    content = run(service)
    assert content["incomplete"]["code"] == code
    assert "rows" not in content and "private broker details" not in str(content)
    # The fake records every attempt, including connection setup failures.
    dispatched = pinot.queries if sent else pinot.queries[:-1]
    assert content["cost"]["queries"] == len(dispatched) > 0
    assert content["cost"]["answer_query_sent"] is sent
    assert content["provenance"]["request_id"] == dispatched[-1].request_id
    with pytest.raises(error):
        run(service, agent=False)


def test_waiting_for_another_loader_ends_at_the_deadline():
    cache: Cache[str, int] = Cache(60)
    started, release = Event(), Event()

    def slow():
        started.set()
        release.wait(5)
        return 1

    thread = Thread(target=cache.get, args=("key", slow))
    thread.start()
    assert started.wait(5)
    try:
        with pytest.raises(WaitTimeout):
            cache.get("key", lambda: 2, until=time.monotonic() + 0.05)
    finally:
        release.set()
        thread.join()
    assert cache.get("key", lambda: 2) == 1


def test_all_queries_of_a_call_share_its_time(clock):
    pinot, service = start()

    def take_two_seconds(sql, payload):
        clock[0] += 2

    pinot.tamper = take_two_seconds
    content = run(service)
    assert [query.timeout_ms for query in pinot.queries] == [4000, 2500, 500]
    assert content["status"] == "incomplete"
    assert content["cost"]["queries"] == len(pinot.queries)


def test_a_new_start_after_a_stale_model_gets_what_is_left(clock):
    pinot, service = start()

    def change(sql, payload):
        if len(pinot.queries) == 1:
            clock[0] += 2
            payload["exceptions"] = STALE

    pinot.tamper = change
    content = run(service)
    assert pinot.queries[0].timeout_ms == 4000
    assert all(query.timeout_ms <= 2500 for query in pinot.queries[1:])
    assert content["status"] == "complete"


@pytest.mark.parametrize(
    "error, code",
    [(requests.Timeout, "TIMEOUT"), (requests.ConnectionError, "BROKER_UNAVAILABLE")],
)
def test_failed_stale_model_refresh_keeps_the_queries_already_sent(error, code):
    pinot, service = start()

    def change(sql, payload):
        if 'AS "n"' in sql:
            payload["exceptions"] = STALE
            pinot.definitions["events"] = error()

    pinot.tamper = change
    content = run(service)
    assert content["incomplete"]["code"] == code
    assert content["cost"]["queries"] == len(pinot.queries)
    assert content["cost"]["answer_query_sent"] is True
    assert content["provenance"]["request_id"] == pinot.queries[-1].request_id


# Cost.


def done(reason=None, **cost):
    return Answer("", "", (), (), (), reason, cost)


@pytest.mark.parametrize(
    ("cost", "kind"),
    [
        ({"docs_scanned": 5, "total_docs": 1000}, "small"),
        ({"docs_scanned": 100, "total_docs": 1000}, "medium"),
        ({"docs_scanned": 900, "total_docs": 1000}, "large"),
        ({"docs_scanned": 5}, "unknown"),
        ({"docs_scanned": 5, "total_docs": 0}, "unknown"),
        ({"total_docs": 1000}, "unknown"),
    ],
)
def test_a_class_is_only_told_from_what_pinot_reports(cost, kind):
    assert cost_class(done(**cost)) == kind


def test_the_worst_statement_gives_the_class_and_a_plan_is_not_known():
    small = done(docs_scanned=1, total_docs=1000)
    large = done(docs_scanned=999, total_docs=1000)
    failed = done(Reason("TIMEOUT", "late"), docs_scanned=1, total_docs=1000)
    assert evidence([small, large])["class"] == "large"
    assert evidence([small, failed])["class"] == "unknown"
    assert evidence([small], is_run=False)["class"] == "unknown"
    # The size of the table is the same for all of them, so it is not added up.
    observed = evidence([small, large])["observed"]
    assert (observed["docs_scanned"], observed["total_docs"]) == (1000, 1000)


def test_cost_evidence_is_for_agent_calls_and_claims_no_index():
    _, service = start()
    assert "evidence" not in run(service, agent=False)["cost"]
    _, service = start()
    plan = run(service, dry_run=True)["cost"]
    assert plan["prediction"]["class"] == "C"
    answered = run(service)["cost"]
    assert answered["prediction"] == plan["prediction"]
    seen = answered["evidence"]
    assert (seen["class"], seen["index"]) == ("unknown", "not reported")
    assert seen["observed"]["docs_scanned"] > 0 and "wall_ms" in seen["observed"]
    pinot, service = start()
    pinot.tamper = lambda sql, payload: payload.update(totalDocs=100_000)
    assert run(service)["cost"]["evidence"]["class"] == "small"


@pytest.mark.parametrize("refused", [True, False])
def test_unsuccessful_dry_run_keeps_counts_but_never_rates_the_plan(refused):
    pinot, service = start('DISTINCTCOUNT("user_id") AS "u"', USERS)

    def probe(sql, payload):
        payload["totalDocs"] = 100_000
        if 'AS "values_1"' in sql:
            if refused:
                payload["resultTable"]["rows"] = [[10_000_000, 10_000_000]]
            else:
                payload["resultTable"]["rows"] = []

    pinot.tamper = probe
    content = run(service, dry_run=True)
    assert content["status"] == ("refused" if refused else "incomplete")
    cost = content["cost"]
    assert cost["queries"] == len(pinot.queries) > 0
    assert cost["answer_query_sent"] is False
    assert cost["evidence"]["observed"]["docs_scanned"] > 0
    assert cost["evidence"]["class"] == "unknown"


@pytest.mark.parametrize("dry_run", [True, False])
def test_cost_policy_stops_the_planned_answer_before_submission(dry_run):
    pinot, service = start(policy={"allowed_cost_classes": ["A"]})
    request = QueryRequest.model_validate(
        {
            "dataset": "events",
            "metrics": ["event_count"],
            "time": WEEK,
            "dry_run": dry_run,
        }
    )
    with deadlines.agent_budget():
        compiled = service.query_metrics(request).content
    for result in (compiled, run(service, dry_run=dry_run)):
        assert reasons(result) == ["COST_CLASS_NOT_ALLOWED"]
        assert result["cost"]["prediction"]["class"] in {"B", "C"}
    assert not sent(pinot, COUNT)


def test_a_grain_specific_time_limit_is_class_d():
    _, service = start()
    request = QueryRequest.model_validate(
        {
            "dataset": "events",
            "metrics": ["event_count"],
            "time": {"last": 15, "unit": "day", "grain": "hour"},
        }
    )
    with deadlines.agent_budget():
        content = service.query_metrics(request).content
    assert content["cost"]["prediction"] == {
        "class": "D",
        "limit": "GRAIN_WINDOW_EXCEEDED",
    }


# SQL of an owner.


def test_an_ordinary_query_runs_with_the_memory_of_its_sketches_in_its_limit():
    items = f'"city" AS "city", {HLL} AS "u"'
    pinot, service = start(items, USERS, BY_CITY)
    assert run(service)["status"] in {"complete", "truncated"}
    # A sketch of 2828 bytes for each group leaves room for 11865 of them.
    assert "numGroupsLimit=11866" in pinot.queries[-1].options
    pinot, service = start(items, USERS, BY_CITY)
    run(service, agent=False)
    assert "numGroupsLimit=20001" in pinot.queries[-1].options


def test_a_dry_run_has_the_options_and_the_budget_of_the_real_run():
    items = f'"city" AS "city", {HLL} AS "u"'
    megabyte = {"max_sketch_state_bytes": 1024 * 1024}
    pinot, service = start(items, USERS, BY_CITY, policy=megabyte)
    plan = run(service, dry_run=True)["plan"]
    assert "numGroupsLimit=371" in plan["options"]
    assert plan["groups"].startswith("estimated up to ")
    assert plan["groups"].endswith("of 10000 allowed")
    assert plan["memory"].startswith("estimated up to ")
    assert not sent(pinot, 'AS "u"')
    _, service = start(items, USERS, BY_CITY, policy=megabyte)
    assert set(run(service, agent=False, dry_run=True)["plan"]) == {"sql"}


@pytest.mark.parametrize(
    ("items", "where", "policy"),
    [
        ('PERCENTILETDIGEST("score", 50, 200)', SCORED, LOW),
        ('DISTINCTCOUNTHLL("user_id", 20)', USERS, LOW),
        ('DISTINCTCOUNT("user_id")', USERS, {"max_sketch_state_bytes": 1024}),
        ('COUNT(DISTINCT "user_id")', USERS, {"max_sketch_state_bytes": 1024}),
    ],
)
@pytest.mark.parametrize("dry_run", [False, True])
def test_sql_that_needs_too_much_memory_is_refused_in_a_call_with_a_budget(
    items, where, policy, dry_run
):
    sql = f'"city" AS "city", {items} AS "u"'
    pinot, service = start(sql, where, BY_CITY, policy=policy)
    assert reasons(run(service, dry_run=dry_run)) == ["SKETCH_STATE_EXCEEDED"]
    assert not sent(pinot, 'AS "u"')
    _, service = start(sql, where, BY_CITY, policy=policy)
    assert "refusal" not in run(service, agent=False, dry_run=dry_run)


@pytest.mark.parametrize("dry_run", [False, True])
def test_idset_cannot_run_with_unaccounted_state(dry_run):
    pinot, service = start(
        'IDSET("user_id") AS "ids"', USERS, policy={"max_sketch_state_bytes": 1024}
    )
    content = run(service, dry_run=dry_run)
    assert reasons(content) == ["SKETCH_STATE_EXCEEDED"]
    assert "IDSET" in content["refusal"]["reasons"][0]["message"]
    assert not sent(pinot, "IDSET")


def test_a_state_without_a_size_is_refused_but_a_default_size_is_not():
    sql = '"city" AS "city", PERCENTILE("score", 95) AS "p"'
    _, service = start(sql, SCORED, BY_CITY)
    content = run(service, dry_run=True)
    assert reasons(content) == ["SKETCH_STATE_EXCEEDED"]
    assert "PERCENTILE" in content["refusal"]["reasons"][0]["message"]
    _, service = start(sql, SCORED, BY_CITY)
    assert run(service, agent=False, dry_run=True)["status"] == "planned"
    _, service = start('PERCENTILETDIGEST("score", 50) AS "p"', SCORED)
    assert run(service, dry_run=True)["status"] == "planned"


def test_groups_are_counted_when_pinot_has_not_reached_its_own_limit():
    # numGroupsLimit is twice the groups that are allowed, so 12 groups don't reach it.
    cities = ", ".join(f"'city_{number:02d}'" for number in range(12))
    asked = ('"city" AS "city", ' + COUNT, f'AND "city" IN ({cities})', BY_CITY)
    _, service = start(*asked, policy={"max_groups": 12})
    assert len(run(service)["rows"]) == 12
    _, service = start(*asked, policy={"max_groups": 10})
    content = run(service)
    assert reasons(content) == ["GROUP_BUDGET_EXCEEDED"] and "rows" not in content
    assert content["cost"]["answer_query_sent"] is True
    assert content["cost"]["prediction"] == {
        "class": "D",
        "limit": "GROUP_BUDGET_EXCEEDED",
    }
    _, service = start(*asked, policy={"max_groups": 10})
    assert len(run(service, agent=False)["rows"]) == 12


def test_having_cannot_hide_groups_from_the_verified_query_budget():
    cities = ", ".join(f"'city_{number:02d}'" for number in range(12))
    grouped = 'GROUP BY "city" HAVING "city" = \'city_00\' ORDER BY "city"'
    asked = ('"city" AS "city", ' + COUNT, f'AND "city" IN ({cities})', grouped)
    pinot, service = start(*asked, policy={"max_groups": 10})
    content = run(service)
    assert reasons(content) == ["GROUP_BUDGET_EXCEEDED"] and "rows" not in content
    assert content["cost"]["answer_query_sent"] is False
    assert not sent(pinot, "HAVING")
    _, service = start(*asked, policy={"max_groups": 12})
    assert [row[0] for row in run(service)["rows"]] == ["city_00"]


def probes(pinot):
    return sum('AS "values_1"' in query.sql for query in pinot.queries)


def test_an_agent_call_counts_again_after_a_backfill():
    pinot, service = start('DISTINCTCOUNT("user_id") AS "u"', USERS)
    values = [10, 10_000_000]

    def backfill(sql, payload):
        if 'AS "values_1"' in sql:
            payload["resultTable"]["rows"] = [[values[0], values[0]]]

    pinot.tamper = backfill
    assert run(service, dry_run=True)["status"] == "planned"
    values.reverse()
    assert reasons(run(service, dry_run=True)) == ["SKETCH_STATE_EXCEEDED"]
    assert probes(pinot) == 2


def test_the_counts_of_a_structured_request_are_not_kept_in_an_agent_call():
    pinot, service = start()
    asked = {"dataset": "events", "metrics": ["active_users"], "time": WEEK}
    asked |= {"exactness": "exact", "dry_run": True}
    for agent, wanted in [(False, 1), (True, 3)]:
        for _ in range(2):
            with deadlines.agent_budget() if agent else nullcontext():
                service.query_metrics(QueryRequest.model_validate(asked))
        assert probes(pinot) == wanted
    sql = '"city" AS "city", DISTINCTCOUNT("user_id") AS "u"'
    _, service = start(sql, USERS, BY_CITY)
    assert run(service)["rows"]
    _, service = start(f'"city" AS "city", {COUNT}', BY_CITY, policy={"max_groups": 10})
    content = run(service)
    assert content["incomplete"]["code"] == "NUM_GROUPS_LIMIT_REACHED"
    assert "rows" not in content


def by_city(model, **request):
    """Count the events of each city, in a call with a budget."""
    pinot = FakePinot()
    pinot.add(events_table(), ROWS)
    service = serve(pinot, model)
    asked = {"dataset": "events", "metrics": ["event_count"], "time": WEEK}
    asked |= {"dimensions": ["city"]} | request
    with deadlines.agent_budget():
        return service.query_metrics(QueryRequest.model_validate(asked)).content


@pytest.mark.parametrize("limit", [100, 5])
def test_declared_values_do_not_bound_the_groups_of_a_metric(limit):
    declared = ["city_01", "city_02"]
    column = {"sensitivity": "public", "value_exposure": "enumerated"}
    model = events_model(policy={"max_groups": 40}, columns={"city": column})
    for dimension in model["dimensions"]:
        if dimension["id"] == "city":
            dimension["values"] = declared
    content = by_city(model, limit=limit)
    assert reasons(content) == ["GROUP_BUDGET_EXCEEDED"] and "rows" not in content
    assert content["cost"]["answer_query_sent"] is False
    # A filter is enforced, so a query with one is approved.
    only = [{"dimension": "city", "op": "in", "values": declared}]
    content = by_city(model, limit=limit, filters=only)
    assert sorted(row[0] for row in content["rows"]) == declared


def test_a_page_with_too_many_groups_is_refused():
    pinot = FakePinot()
    pinot.add(events_table(), ROWS)
    service = serve(pinot, events_model(policy={"max_groups": 40}))

    def count_too_few(sql, payload):
        if 'AS "values_1"' in sql:
            payload["resultTable"]["rows"][0][0] = 40

    pinot.tamper = count_too_few
    asked = {"dataset": "events", "metrics": ["event_count"], "time": WEEK}
    asked |= {"dimensions": ["city"], "limit": 40}
    content = service.query_metrics(QueryRequest.model_validate(asked)).content
    assert reasons(content) == ["GROUP_BUDGET_EXCEEDED"] and "rows" not in content
    # The main query ran, and its 41 rows gave the estimate away.
    assert sent(pinot, "LIMIT 41")


# What is read from the SQL.


def shape(items, *rest, table=None):
    """Read the shape of SQL on the events."""
    where = "WHERE {{time_range}} AND {{default_filters}}"
    sql = "\n".join(
        [f"SELECT {items}", 'FROM "events"', where, *rest, "LIMIT {{limit}}"]
    )
    template = prepare(sql, "events", [], ["time_range", "default_filters", "limit"])
    columns = read_table("events", events_table()).columns
    table = table or {name.lower(): column for name, column in columns.items()}
    return shape_of(template.select, table), table


def test_distinct_counts_are_states_of_their_own_also_with_a_filter():
    items = (
        'COUNT(DISTINCT "user_id") AS "a", DISTINCTCOUNT("user_id") AS "b", '
        'DISTINCTCOUNT("user_id") FILTER (WHERE "level" > 0) AS "c", '
        'SUM(NULLIFZERO("level")) AS "d"'
    )
    found, _ = shape(items)
    assert [column.name for column in found.counted] == ["user_id"] * 3
    assert not found.open


@pytest.mark.parametrize(
    ("items", "rest", "keys"),
    [
        ('"city" AS "c", COUNT(*) AS "n"', "GROUP BY 1\nORDER BY 1", ["city"]),
        ('1 AS "c", COUNT(*) AS "n"', "GROUP BY 1\nORDER BY 1", [None]),
        ('UPPER("city") AS "c", COUNT(*) AS "n"', 'GROUP BY "c"\nORDER BY 1', [None]),
    ],
)
def test_a_group_key_is_a_column_only_when_that_is_what_it_names(items, rest, keys):
    found, _ = shape(items, rest)
    assert [key and key.name for key in found.keys] == keys


@pytest.mark.parametrize(
    ("call", "size"),
    [
        ('PERCENTILETDIGEST("score", 50)', 51200),
        ('PERCENTILETDIGEST("score", 50, 200)', 102400),
        # A small compression is estimated as 100.
        ('PERCENTILETDIGEST("score", 50, 2 + 1)', 51200),
        ('PERCENTILETDIGEST95("score", 200)', 102400),
        ('DISTINCTCOUNTHLL("user_id", 12)', 2828),
        ('DISTINCTCOUNTHLL("user_id")', 2828),
    ],
)
def test_the_state_of_a_sketch_is_read_from_its_arguments(call, size):
    found, _ = shape(f'{call} AS "s"')
    assert (found.sketch_bytes, found.open) == (size, [])


def test_a_key_with_several_values_and_a_size_that_is_not_a_number_are_open():
    _, table = shape(COUNT)
    table["city"] = replace(table["city"], single_value=False)
    found, _ = shape('"city" AS "c", COUNT(*) AS "n"', BY_CITY, table=table)
    assert found.open
    found, _ = shape('PERCENTILETDIGEST("score", 50, "level") AS "s"')
    assert found.open == ["PERCENTILETDIGEST"]
