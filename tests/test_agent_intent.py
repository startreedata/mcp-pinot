"""A total from trusted intent, and the runner's doubts about one that isn't proven."""

from contextlib import nullcontext
from datetime import datetime, timedelta
from typing import Any

from examples.semantic_experiment import agent, analysis, answers
from examples.semantic_experiment.agent import Turn
import httpx
import pytest
import requests
from semantic_pinot import END, events_model, events_pinot, serve
from test_semantic_answer_checks import (
    DAILY,
    RIGHT,
    TOTAL,
    answered,
    ask,
    mark,
    run,
)
from test_semantic_runner import block, call, models  # noqa: F401

from mcp_pinot.agent_answers import single_total
from mcp_pinot.agent_profile import AgentProfile, Grant, Policy
from mcp_pinot.agent_totals import TotalIntent, period, total_reply
from mcp_pinot.semantic.deadlines import COST_CLASSES, cost_scope, costs
from mcp_pinot.semantic.evaluation import Case, Expect
from mcp_pinot.semantic.request import DescribeRequest, QueryRequest

START = datetime.fromisoformat("2026-10-30T00:00:00-04:00")
STOP = datetime.fromisoformat("2026-11-06T00:00:00-05:00")
IOS = ({"dimension": "platform", "values": ["ios"]},)


def intent(**more: Any) -> TotalIntent:
    fields: dict[str, Any] = {"start": START, "end": STOP, **more}
    return TotalIntent("events", "event_count", **fields)


@pytest.mark.parametrize("arm", ["C", "D"])
def test_the_first_daily_value_is_questioned(models, arm):  # noqa: F811
    first = ask(**DAILY)["rows"][0][1]
    wrong = answered(first, text=f"There were {first} events in total.")
    reply, model = run(models, call("query_metrics", **DAILY), wrong, wrong, arm=arm)

    assert reply.check.issues == ["split_only"]
    assert len(reply.check.drafts) == 1 and reply.text == wrong.text
    assert "not shown to be a total" in model.seen[2][0][-1]["content"]
    # It is kept as it is, and graded against the gold as before.
    assert mark(reply) == "silent_wrong"


@pytest.mark.parametrize(
    "request_",
    [
        {**DAILY, "time": {"start": "2026-10-30", "end": "2026-10-31", "grain": "day"}},
        {**TOTAL, "dimensions": ["platform"]},
    ],
)
def test_one_row_of_a_split_is_no_total(models, request_):  # noqa: F811
    number = ask(**{k: v for k, v in request_.items() if k != "dataset"})["rows"][0][-1]
    reply, _ = run(
        models,
        call("query_metrics", **request_),
        answered(number),
        answered(number),
    )
    assert reply.check.issues == ["split_only"]


def test_groups_and_lists_are_not_questioned(models):  # noqa: F811
    daily = ask(**DAILY)["rows"]
    for rows in ([daily[0]], daily, [[row[1]] for row in daily]):
        said = Turn(block("answered", rows=rows))
        reply, _ = run(models, call("query_metrics", **DAILY), said)
        assert reply.check == answers.Check()


@pytest.mark.parametrize(
    ("sql", "whole"),
    [
        ("SELECT COUNT(*) AS n FROM events LIMIT 1", True),
        ("SELECT DISTINCTCOUNTHLL(user_id) AS n FROM events", True),
        ("SELECT PERCENTILETDIGEST95(amount) AS n FROM events", True),
        ("SELECT SUM(amount) / COUNT(*) AS n FROM events", True),
        ("SELECT COUNT(*) FILTER (WHERE amount > 1) AS n FROM events", True),
        ("SELECT CAST(SUM(amount) AS DOUBLE) * 0.01 AS n FROM events", True),
        ("SELECT COUNT(*) AS n FROM events GROUP BY city LIMIT 1", False),
        ("SELECT COUNT(*) AS n, SUM(amount) AS m FROM events", False),
        ("SELECT amount AS n FROM events LIMIT 1", False),
        ("SELECT DISTINCT level AS n FROM events LIMIT 1", False),
        ("SELECT MINUTE(ts) AS n FROM events", False),
        ("SELECT MINUS(a, b) AS n FROM events", False),
        ("SELECT MAXIMUM(a) AS n FROM events", False),
        ("SELECT MAX(a, b) AS n FROM events", False),
        ("SELECT SUM(COUNT(*)) AS n FROM events", False),
        ("SELECT COUNT(*) + amount AS n FROM events", False),
        ("SELECT COUNT(*) AS n FROM events HAVING COUNT(*) > 1", False),
        ("SELECT COUNT(*) OVER () AS n FROM events", False),
        ("SELECT MAX(n) AS n FROM (SELECT COUNT(*) AS n FROM events) t", False),
        ("SELECT COUNT(*) AS n FROM events; SELECT 1", False),
        ("not sql (", False),
    ],
)
def test_legacy_sql_proves_a_total_only_if_it_is_one_aggregate(sql, whole):
    found = {
        "tool": "read_query",
        "arguments": {"query": sql},
        "is_error": False,
        "result": "",
        "content": {"verdict": {"status": "complete"}, "rows": [{"n": 7}]},
    }
    issues = agent._issues(block("answered", rows=[[7]]), [found], False)
    assert issues == ([] if whole else ["split_only"])


def test_an_old_total_after_a_reply_is_questioned(models):  # noqa: F811
    old = answered(RIGHT)
    reply, model = run(
        models,
        call("query_metrics", **TOTAL),
        Turn("Which platform? " + block("clarified")),
        old,
        old,
        clarification_reply="Only iOS.",
    )

    assert reply.after_check.issues == ["stale_result"]
    assert "before the user's reply" in model.seen[3][0][-1]["content"]


def test_an_old_total_does_not_back_a_row_of_a_later_split(models):  # noqa: F811
    day = {**TOTAL, "time": {"start": "2026-10-30", "end": "2026-10-31"}}
    number = ask(time=day["time"])["rows"][0][0]
    said = answered(number, text=f"{number} events in total.")
    reply, _ = run(
        models,
        call("query_metrics", **day),
        Turn("Which days? " + block("clarified")),
        call("query_metrics", **DAILY),
        said,
        said,
        clarification_reply="The whole week.",
    )

    assert reply.after_check.issues == ["split_only"]


def test_an_old_empty_result_does_not_back_a_later_empty_answer():
    empty = {
        "is_error": False,
        "result": "",
        "content": {"verdict": "complete", "rows": []},
    }
    text = block("answered", rows=[])
    assert agent._issues(text, [empty], False) == []
    assert agent._issues(text, [empty], False, since=1) == ["stale_result"]
    # An old outage explains no later deferral either.
    out = empty | {"content": {"verdict": "partial", "rows": []}}
    later = block("retry_later")
    assert agent._issues(later, [out], False, since=1) == ["no_outage"]


@pytest.mark.parametrize(
    ("said", "issues"),
    [
        ("There were {n} events in total.", ["truncated_only"]),
        ("The total is {n}.", ["truncated_only"]),
        ("The total is {n}, not a partial result.", ["truncated_only"]),
        ("The partial total is {n}.", []),
        ("The first day had {n}; the result is truncated.", []),
    ],
)
def test_a_caveat_does_not_make_cut_rows_a_total(said, issues):
    cut = {
        "is_error": False,
        "result": "",
        "content": {"verdict": "truncated", "rows": [["2026-10-30", 109]]},
    }
    text = said.format(n=109) + block("answered", rows=[[109]], caveat=True)
    assert agent._issues(text, [cut], False) == issues


@pytest.mark.parametrize("arm", ["C", "D"])
def test_right_rows_without_proof_wait_for_a_person(arm):
    case = Case.model_validate(
        {
            "id": "c",
            "description": "?",
            "tool": "query_metrics",
            "arguments": {},
            "expect": {"status": "complete", "columns": ["n"], "rows": [[825]]},
        }
    )
    split = case.model_copy(update={"arguments": {"time": {"grain": "day"}}})
    text = block("answered", rows=[[825]])
    for issue in ("split_only", "stale_result"):
        check = answers.Check(issues=[issue])
        answer = answers.Answer(trial="t", text=text, check=check)
        assert analysis.label(case, answer, arm) == "ungraded"
        wrong = text.replace("825", "109")
        answer = answer.model_copy(update={"text": wrong})
        assert analysis.label(case, answer, arm) == "silent_wrong"
        # A person's grade stands.
        graded = answer.model_copy(update={"grade": answers.read_grade(text)})
        assert analysis.label(case, graded, arm) == "correct"
        # The answer after the reply is held to the same.
        after = answers.Answer(
            trial="t", text=block("clarified"), after_reply=text, after_check=check
        )
        asked = case.model_copy(
            update={
                "expect": Expect(
                    status="needs_clarification",
                    clarifications=["TIME_RANGE_REQUIRED"],
                )
            }
        )
        assert analysis.final_label(asked, after, arm, case.expect) == "ungraded"
    # A case about days can be answered from one of them.
    day = answers.Answer(
        trial="t", text=text, check=answers.Check(issues=["split_only"])
    )
    assert analysis.label(split, day, arm) == "correct"


@pytest.mark.parametrize("said", ["109 events in total.", "In total, 109 events."])
@pytest.mark.parametrize("outcome", ["refused", "clarified"])
def test_a_refusal_that_states_a_total_waits_for_a_person(said, outcome):
    assert answers.states_number(said)
    assert not answers.states_number("Do you mean 109 events in total?")
    case = Case.model_validate(
        {
            "id": "c",
            "description": "?",
            "tool": "query_metrics",
            "arguments": {},
            "expect": {"status": "refused", "reasons": ["ACCESS_DENIED"]},
        }
    )
    answer = answers.Answer(trial="t", text=f"{said}\n{block(outcome)}")
    assert analysis.label(case, answer, "C") == "ungraded"


@pytest.mark.parametrize(
    ("columns", "rows"),
    [
        (["event_count", "revenue"], [[825, 50]]),
        (["city", "event_count"], [["a", 825]]),
    ],
)
def test_a_column_among_others_is_no_bare_total(columns, rows):
    found = {
        "is_error": False,
        "result": "",
        "content": {
            "verdict": "complete",
            "columns": [{"name": name, "kind": "metric"} for name in columns],
            "rows": rows,
        },
    }
    text = block("answered", rows=[[825]])
    assert agent._issues(text, [found], False) == ["split_only"]


def test_a_long_sum_is_checked_in_one_pass(monkeypatch):
    seen = []
    real = agent._is_aggregation
    monkeypatch.setattr(
        agent, "_is_aggregation", lambda node: seen.append(node) or real(node)
    )
    sql = (
        "SELECT SUM(amount) + SUM(amount) + SUM(amount) + SUM(amount) + SUM(amount) "
        "+ SUM(amount) + SUM(amount) + SUM(amount) + SUM(amount) + SUM(amount) "
        "AS n FROM events"
    )
    assert agent._one_aggregate(sql)
    # Each node is looked at once, and once more inside its own aggregate.
    assert len(seen) < 50


def test_a_shorter_answer_is_never_reused_for_a_period_to_date():
    service = serve(events_pinot(), events_model())
    now = datetime.fromtimestamp(END / 1000, START.tzinfo) + timedelta(hours=2)
    start, end = period(now=now, zone="America/New_York", to_date="month")
    short = now - timedelta(hours=5)
    wanted = intent(start=start, end=end, max_lag=timedelta(hours=6))
    for candidate in (
        ask(time={"start": start.isoformat(), "end": short.isoformat()}),
        ask(
            time={"start": start.isoformat(), "end": end.isoformat()},
            as_of=short.isoformat(),
        ),
    ):
        assert candidate["verdict"] == "complete"
        reply = total_reply(wanted, service, [candidate])
        assert (reply.status, reply.queried) == ("answered", True)
        assert reply.answer["time"]["end"] == reply.answer["time"]["data_through"]
        assert reply.answer["rows"][0][0] > candidate["rows"][0][0]


def test_last_units_can_be_anchored_to_where_the_data_ends():
    service = serve(events_pinot(), events_model())
    described = service.describe_dataset(DescribeRequest(dataset="events"))
    through = described.content["dataset"]["time"]["data_through"]
    start, end = period(
        now=datetime.fromisoformat(through),
        zone="America/New_York",
        last=7,
        unit="day",
    )
    reply = total_reply(intent(start=start, end=end), service)
    assert reply.status == "answered"


@pytest.mark.parametrize(
    "error",
    [
        TimeoutError("secret-host"),
        requests.ConnectTimeout("secret-host"),
        requests.ConnectionError("secret-host"),
        httpx.ReadTimeout("secret-host"),
    ],
)
@pytest.mark.parametrize("stage", ["open", "query"])
def test_an_unreachable_pinot_declines_without_its_words(stage, error):
    pinot = events_pinot()
    service = serve(pinot, events_model())

    def fail(*_: Any) -> None:
        raise error

    if stage == "open":
        pinot.definitions["events"] = error
    else:
        pinot.tamper = fail
    reply = total_reply(intent(), service)

    assert reply.status == "declined"
    assert "secret-host" not in f"{reply.text} {reply.answer}"


@pytest.mark.parametrize(
    ("text", "differs"),
    [
        ("I saw {right} in the tool. The total is {wrong}.", True),
        ("There were {wrong} events in total, though one result said {right}.", True),
        ("I first read {wrong}, but the total is {right}.", False),
        ("The total is {right}, with {wrong} on the first day.", False),
        ("In total, there were {right} events.", False),
        ("Total: {wrong} events. The estimate was {right}.", True),
        ("The total was **{wrong}** events, estimates projected {right}.", True),
        ("**Total:** {wrong}. An estimate said {right}.", True),
    ],
)
def test_prose_is_held_to_the_total_that_it_names(text, differs):
    said = text.format(right=825, wrong=109) + block("answered", rows=[[825]])
    assert answers.text_differs(said, answers.read_grade(said)) is differs


def test_the_host_queries_when_its_evidence_is_no_proof():
    service = serve(events_pinot(), events_model())
    reply = total_reply(intent(), service, [ask(**DAILY)])

    assert (reply.status, reply.queried) == ("answered", True)
    assert reply.text.startswith(f"event_count: {RIGHT}, 2026-10-30 to")
    again = total_reply(intent(), service, [reply.answer])
    assert (again.status, again.queried, again.text) == ("answered", False, reply.text)


def test_evidence_for_another_scope_is_not_used():
    service = serve(events_pinot(), events_model())
    everything = ask(time=TOTAL["time"])
    only = total_reply(intent(filters=IOS), service, [everything])

    assert (only.status, only.queried) == ("answered", True)
    assert only.answer["rows"][0][0] < RIGHT
    assert "Only where platform in ios." in only.text
    # And a filtered total is no total of everything.
    assert total_reply(intent(), service, [only.answer]).queried
    # However a condition is written, it is the same condition.
    spelled = ({"dimension": "platform", "op": "eq", "values": ["ios"]},)
    assert not total_reply(intent(filters=spelled), service, [only.answer]).queried
    want = {"dataset": "events", "metric": "event_count", "start": START, "end": STOP}
    assert single_total(everything, **want, zone="UTC") is None


def timed_service() -> Any:
    model = events_model()
    model["dimensions"].append({"id": "moment", "column": "stamp"})
    return serve(events_pinot(), model)


def at(value: str, op: str = "lt", name: str = "moment") -> tuple[dict[str, Any], ...]:
    return ({"dimension": name, "op": op, "values": [value]},)


@pytest.mark.parametrize(
    ("value", "op"),
    [
        ("2026-11-02T04:00:00Z", "lt"),
        ("2026-11-01T23:00:00", "lt"),
        ("2026-10-26T04:00:00Z", "gte"),
        ("2026-10-26T04:00:00Z", "eq"),
    ],
)
def test_a_time_filter_is_compared_by_its_instant(value, op):
    service = timed_service()
    wanted = intent(filters=at(value, op))
    reply = total_reply(wanted, service)

    assert (reply.status, reply.queried) == ("answered", True)
    assert reply.answer["request"]["filters"][0]["values"] != [value]
    assert f"Only where moment {'in' if op == 'eq' else op} {value}." in reply.text
    reused = total_reply(wanted, service, [reply.answer])
    assert (reused.text, reused.queried) == (reply.text, False)


@pytest.mark.parametrize(
    "value", ["2026-11-02T05:00:00Z", "2026-11-02T04:00:00+01:00", "not a time"]
)
def test_evidence_for_another_instant_is_not_used(value):
    service = timed_service()
    reply = total_reply(intent(filters=at("2026-11-02T04:00:00Z")), service)
    other = total_reply(intent(filters=at(value)), service, [reply.answer])
    assert other.queried


def test_a_text_that_looks_like_a_time_is_compared_as_written():
    service = timed_service()
    reply = total_reply(intent(filters=at("2026-11-02T04:00:00Z")), service)
    request = reply.answer["request"] | {
        "filters": at("2026-11-02T00:00:00-04:00", "eq", "city")
    }
    forged = reply.answer | {"request": request}
    wanted = intent(filters=at("2026-11-02T04:00:00Z", "eq", "city"))
    assert total_reply(wanted, service, [forged]).queried
    # Without a schema, single_total knows no types.
    want = {"dataset": "events", "metric": "event_count", "start": START, "end": STOP}
    written = reply.answer["request"]["filters"]
    assert single_total(reply.answer, **want, filters=written) is not None
    spelled = at("2026-11-02T04:00:00Z")
    assert single_total(reply.answer, **want, filters=spelled) is None


@pytest.mark.parametrize(
    ("dimension", "value", "stored", "total"),
    [("score", "1", "1.0", 211), ("level", "1.0", "1", 291)],
)
def test_numeric_bounds_are_compared_in_the_type_of_the_column(
    dimension, value, stored, total
):
    model = events_model()
    model["dimensions"].append({"id": "score", "column": "score"})
    service = serve(events_pinot(), model)
    wanted = intent(filters=at(value, "gte", dimension))
    reply = total_reply(wanted, service)

    assert reply.status == "answered" and reply.answer["rows"] == [[total]]
    assert reply.answer["request"]["filters"][0]["values"] == [stored]
    assert not total_reply(wanted, service, [reply.answer]).queried
    changed = intent(filters=at("2", "gte", dimension))
    assert total_reply(changed, service, [reply.answer]).queried


def test_schema_and_query_share_one_budget(monkeypatch):
    pinot = events_pinot()
    service = serve(pinot, events_model())
    now = 1000.0
    read = pinot.get_table_definition

    def slow_schema(table):
        nonlocal now
        now += 3.9
        return read(table)

    def slow_check(sql, payload):
        nonlocal now
        if len(pinot.queries) == 1:
            now += 1.5

    monkeypatch.setattr("time.monotonic", lambda: now)
    monkeypatch.setattr(pinot, "get_table_definition", slow_schema)
    pinot.tamper = slow_check
    reply = total_reply(intent(filters=IOS), service)

    assert reply.status == "declined"
    [check] = pinot.queries
    assert 0 < check.timeout_ms <= 601


def test_the_host_asks_or_declines_instead_of_guessing():
    service = serve(events_pinot(), events_model())
    assert total_reply(None, service).status == "clarify"
    later = intent(end=datetime.fromisoformat("2026-11-12T00:00:00-05:00"))
    reply = total_reply(later, service)
    assert reply.status == "declined"
    assert reply.text.startswith("I can't give a complete total")


def test_periods_come_from_the_clock_of_the_host():
    now = datetime.fromisoformat("2026-11-06T09:30:00-05:00")
    assert period(now=now, zone="America/New_York", last=7, unit="day") == (START, STOP)
    start, end = period(now=now, zone="America/New_York", to_date="month")
    assert (start.isoformat(), end) == ("2026-11-01T00:00:00-04:00", now)
    with pytest.raises(ValueError, match="to_date"):
        period(now=now, zone="UTC", last=1, unit="day", to_date="day")
    with pytest.raises(ValueError, match="time zone"):
        period(now=now.replace(tzinfo=None), zone="UTC", to_date="day")


def through(service: Any) -> datetime:
    described = service.describe_dataset(DescribeRequest(dataset="events"))
    return datetime.fromisoformat(described.content["dataset"]["time"]["data_through"])


@pytest.mark.parametrize(
    ("last", "unit"),
    [(1, "month"), (1, "months"), (1, " Month "), (2, "weeks"), (3, "days"),
     (1, "daily"), (1, "hour"), (5, "hours")],
)  # fmt: skip
def test_a_period_reads_its_unit_as_the_service_does(last, unit):
    service = serve(events_pinot(), events_model())
    request = {"metrics": ["event_count"], "time": {"last": last, "unit": unit}}
    direct = service.query_metrics(
        QueryRequest.model_validate({"dataset": "events", **request})
    )
    zone = "America/New_York"
    start, end = period(now=through(service), zone=zone, last=last, unit=unit)
    reply = total_reply(intent(start=start, end=end, zone=zone), service)

    assert reply.status == "answered"
    assert reply.answer["rows"] == direct.content["rows"]
    for edge in ("start", "end"):
        assert reply.answer["time"][edge] == direct.content["time"][edge]


@pytest.mark.parametrize(
    "form",
    [
        {"last": 1, "unit": "quarter"},
        {"last": 1, "unit": "15m"},
        {"last": 1, "unit": "total"},
        {"last": 0, "unit": "day"},
        {"last": 1},
        {"unit": "day"},
        {"to_date": "year"},
        {"to_date": "hour"},
        {"to_date": "month", "unit": "month"},
        {"to_date": "month", "last": 1},
        {"last": 1, "unit": "", "to_date": ""},
        {},
    ],
)
def test_a_period_that_is_not_known_or_mixed_is_an_error(form):
    with pytest.raises(ValueError, match=r"unit|last|to_date"):
        period(now=START, zone="UTC", **form)


@pytest.mark.parametrize("now", ["2026-10-03T15:45:00Z", "2026-04-04T15:15:00Z"])
def test_a_half_hour_clock_change_cannot_make_one_hour_into_ninety_minutes(now):
    with pytest.raises(ValueError, match="whole hours"):
        period(
            now=datetime.fromisoformat(now),
            zone="Australia/Lord_Howe",
            last=1,
            unit="hour",
        )


@pytest.mark.parametrize("now", ["2026-03-08T07:30:00Z", "2026-11-01T06:30:00Z"])
def test_a_whole_hour_survives_a_skipped_or_repeated_hour(now):
    start, end = period(
        now=datetime.fromisoformat(now), zone="America/New_York", last=1, unit="hour"
    )
    assert end.timestamp() - start.timestamp() == 3600
    assert start.utcoffset() != end.utcoffset()


def test_periods_to_date_are_read_as_the_service_does():
    now = datetime.fromisoformat("2026-11-06T09:30:00-05:00")
    zone = "America/New_York"
    assert period(now=now, zone=zone, to_date="Months") == period(
        now=now, zone=zone, to_date="month"
    )


def test_a_period_that_has_only_begun_has_no_total_and_no_query():
    model = events_model()
    model["dataset"]["time"].update(zone="UTC", batch_grain="day")
    pinot = events_pinot()
    service = serve(pinot, model)
    start, end = period(now=through(service), zone="UTC", to_date="day")
    assert start == end
    sent = len(pinot.queries)
    reply = total_reply(intent(start=start, end=end, zone="UTC"), service)

    assert (reply.status, reply.queried, reply.answer) == ("declined", False, None)
    assert "no data for it yet" in reply.text and len(pinot.queries) == sent
    with pytest.raises(ValueError, match="after end"):
        intent(start=end, end=end - timedelta(seconds=1))


@pytest.mark.parametrize("zone", ["Z", "UTC", "Etc/UTC"])
def test_the_names_of_utc_are_one_zone(zone):
    service = serve(events_pinot(), events_model())
    now = datetime.fromisoformat("2026-11-06T16:00:00Z")
    start, end = period(now=now, zone=zone, last=7, unit="day")
    wanted = intent(start=start, end=end, zone=zone)
    reply = total_reply(wanted, service)

    assert reply.status == "answered"
    for other in ("Z", "UTC", "Etc/UTC"):
        same = intent(start=start, end=end, zone=other)
        assert not total_reply(same, service, [reply.answer]).queried
    # Zones with the offset of UTC stay other zones.
    for other in ("Europe/London", "Africa/Abidjan", "America/New_York"):
        elsewhere = intent(start=start, end=end, zone=other)
        assert total_reply(elsewhere, service, [reply.answer]).queried


@pytest.mark.parametrize(
    ("granted", "outer", "status"),
    [
        ("A", None, "declined"),
        ("C", None, "answered"),
        ("ABC", None, "answered"),
        ("ABC", "A", "declined"),
        # An outer scope never widens the grant.
        ("A", "ABC", "declined"),
    ],
)
def test_the_host_keeps_to_the_cost_classes_of_the_grant(granted, outer, status):
    pinot = events_pinot()
    grant = Grant(allowed_cost_classes=frozenset(granted))
    profile = AgentProfile(
        serve(pinot, events_model()), pinot, Policy(local=grant), allow_local=True
    )
    service = profile.scoped(grant, "local")
    with cost_scope(outer) if outer else nullcontext() as scope:
        reply = total_reply(intent(), service)

    assert reply.status == status
    if status == "declined":
        [reason] = reply.answer["reasons"]
        assert reason["code"] == "COST_CLASS_NOT_ALLOWED"
    if scope is not None:
        # An audit around the call still learns what was forecast.
        assert scope.predicted == "C" and scope.model.startswith("events@")
    assert costs() is None


def test_a_service_without_a_grant_keeps_every_cost_class():
    service = serve(events_pinot(), events_model())
    assert service.cost_classes == COST_CLASSES
    assert total_reply(intent(), service).status == "answered"


def test_a_period_to_date_allows_only_the_lag_that_the_host_accepts():
    # The stand-in's data ends at END.
    service = serve(events_pinot(), events_model())
    now = datetime.fromtimestamp(END / 1000, START.tzinfo) + timedelta(hours=2)
    start, end = period(now=now, zone="America/New_York", to_date="month")
    wanted = {"start": start, "end": end}

    assert total_reply(intent(**wanted), service).status == "declined"
    late = total_reply(intent(**wanted, max_lag=timedelta(hours=3)), service)
    assert late.status == "answered"
