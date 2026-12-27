"""The psm.result/v1 answers: from semantic results, and from governed SQL."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
import json
from typing import Any

import httpx
import httpx2
import pytest
import requests
from semantic_pinot import (
    DAY,
    FakePinot,
    events,
    events_model,
    events_pinot,
    events_table,
    ms,
    serve,
    table,
)

from mcp_pinot.agent_answers import (
    CONTRACT,
    render_answer,
    semantic_answer,
    sql_answer,
)
from mcp_pinot.models import QueryExecutionMetadata, QueryExecutionResult
from mcp_pinot.pinot_client import PinotBrokerQueryError, PinotClient
from mcp_pinot.semantic.deadlines import agent_budget, cost_scope, costs
from mcp_pinot.semantic.findings import Choice, Findings
from mcp_pinot.semantic.request import FindRequest
from mcp_pinot.semantic.results import CONTRACT as LEGACY_CONTRACT
from mcp_pinot.semantic.results import Result, build
from mcp_pinot.sql_text import bound_rows

SINCE = ms("2026-11-01")
# The conditions that the events model asks for: a closed range of time, and no bots.
RANGE = f"ts >= {SINCE} AND ts < {SINCE + DAY}"
BOTS = 'is_bot = false AND "is_bot" IS NOT NULL'
# SQL as templates, so that a test can change one part.
GOOD = "SELECT SUM(amount) AS total FROM events WHERE {range} AND {bots} LIMIT 5"
LISTING = (
    "SELECT city, amount FROM events WHERE {range} AND {bots} ORDER BY ts, city LIMIT 2"
)
AIRLINE = (
    'SELECT COUNT(*) AS "flights" FROM "airlineStats" WHERE "DaysSinceEpoch" >= 16095 '
    'AND "DaysSinceEpoch" < 16102 LIMIT 1'
)
INVALID, NOT_FOUND = "INVALID_REQUEST", "NOT_FOUND_OR_NOT_PERMITTED"


def execution(
    rows: Sequence[Sequence[Any]],
    columns: Sequence[str] = ("total",),
    **metadata: Any,
) -> QueryExecutionResult:
    """Write what the client returns for a query that Pinot finished."""
    evidence: dict[str, Any] = {
        "completeness": "complete",
        "servers_queried": 1,
        "servers_responded": 1,
        "partial_result": False,
        "execution_limit_reached": False,
        "native_stats": {"numDocsScanned": 10, "timeUsedMs": 2},
    }
    return QueryExecutionResult(
        columns=list(columns),
        rows=[dict(zip(columns, row, strict=True)) for row in rows],
        metadata=QueryExecutionMetadata(**(evidence | metadata)),
        single_row=len(rows) == 1 and len(columns) == 1,
    )


@dataclass
class Client:
    """The part of the Pinot client that governed SQL uses."""

    pinot: FakePinot
    answer: QueryExecutionResult | Exception
    calls: list[dict[str, Any]] = field(default_factory=list)
    database: str = ""
    during: Callable[[], None] | None = None

    def is_table_visible(self, table_name: str) -> bool:
        return self.pinot.is_table_visible(table_name)

    def execute_query_with_metadata(
        self,
        query: str,
        max_rows: int = 501,
        *,
        timeout_seconds: float | None = None,
        request_id: str | None = None,
        application_name: str | None = None,
        query_options: Any = None,
    ) -> QueryExecutionResult:
        self.calls.append(
            {
                "query": query,
                "max_rows": max_rows,
                "timeout_seconds": timeout_seconds,
                "request_id": request_id,
                "options": query_options,
            }
        )
        if self.during:
            self.during()
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


def write(sql: str) -> str:
    """Fill in the usual conditions of a template."""
    return sql.format_map(
        {"range": RANGE, "bots": BOTS, "since": SINCE, "wide": SINCE + 93 * DAY}
    )


def ask(
    sql: str,
    answer: QueryExecutionResult | Exception | None = None,
    *,
    model: dict[str, Any] | None = None,
    pinot: FakePinot | None = None,
    hidden: Sequence[str] = (),
    remaining: Callable[[], float | None] | None = None,
    during: Callable[[], None] | None = None,
) -> tuple[dict[str, Any], Client]:
    """Run governed SQL on the events, with a client that gives the answer."""
    pinot = pinot or events_pinot()
    pinot.hidden.update(hidden)
    service = serve(pinot, model or events_model())
    client = Client(pinot, answer or execution([[123]]), during=during)
    return sql_answer(write(sql), client, service, remaining_ms=remaining), client


def airline() -> tuple[FakePinot, dict[str, Any]]:
    """Make a table and a model like those of the airlineStats example."""
    pinot = FakePinot()
    day = {"dataType": "INT", "format": "1:DAYS:EPOCH"}
    times = {"DaysSinceEpoch": day}
    definition = table("airlineStats", {"Carrier": "STRING"}, times=times)
    pinot.add(definition, [{"DaysSinceEpoch": 16095, "Carrier": "AA"}])
    model = events_model(
        id="airline_stats",
        owner="flight-data-team",
        dataset={
            "table": "airlineStats",
            "time": {"column": "DaysSinceEpoch", "zone": "UTC"},
        },
        dimensions=[],
        measures=[{"id": "flights", "aggregation": "count"}],
        metrics=[
            {"id": "flight_count", "measure": "flights", "description": "Flights."}
        ],
        verified_queries=[],
    )
    return pinot, model


def has_no_rows(answer: dict[str, Any]) -> bool:
    return not {"rows", "columns", "row_count", "total_rows"} & answer.keys()


# Governed SQL.


class ProjectedClient(Client):
    """Keep the real client's projection of native broker statistics."""

    def execute_query_with_metadata(self, query, **options):
        self.calls.append({"query": query})
        request_id = options["request_id"]
        native = self.pinot.run_generated_query(
            query, table="events", options=[], timeout_ms=1000, request_id=request_id
        )
        return PinotClient._project_native_result(
            native, request_id, bound_rows(query, options["max_rows"]), False
        )


GROUPS = (
    "SELECT city, COUNT(*) AS n FROM events WHERE {range} AND {bots} "
    "GROUP BY city ORDER BY city LIMIT 100"
)


def from_native(pinot):
    client = ProjectedClient(pinot, execution([]))
    with agent_budget():
        answer = sql_answer(write(GROUPS), client, serve(pinot, events_model()))
    return answer, client.calls


def test_governed_sql_detects_a_silently_reduced_broker_limit():
    pinot = events_pinot()
    reference, _ = from_native(pinot)
    assert reference["status"] == "complete" and len(reference["rows"]) > 1
    pinot.lowers_limit_to = 1
    answer, sent = from_native(pinot)
    assert answer["status"] == "refused" and has_no_rows(answer)
    assert answer["reasons"][0]["code"] == "RESOURCE_LIMIT_REACHED"
    assert answer["reasons"][0]["limit"] == 1
    assert not sent and answer["executed"]  # Only the EXPLAIN ran.


@pytest.mark.parametrize("transport", [httpx, httpx2])
def test_governed_sql_counts_an_explain_that_received_http_503(transport):
    pinot = events_pinot()

    def unavailable(sql, payload):
        assert sql.startswith("EXPLAIN")
        request = transport.Request("POST", "https://broker.test/query/sql")
        transport.Response(503, request=request).raise_for_status()

    pinot.tamper = unavailable
    answer, client = ask(GROUPS, pinot=pinot)
    assert not client.calls and has_no_rows(answer)
    assert answer["status"] == "incomplete"
    assert answer["reasons"][0]["code"] == "BROKER_UNAVAILABLE"
    assert answer["reasons"][0]["retry"] == "retry_later"
    assert answer["executed"] is True
    assert answer["cost"]["queries"] == len(pinot.queries) == 1
    assert answer["cost"]["answer_query_sent"] is False


@pytest.mark.parametrize(
    "change", [{"numSegmentsPrunedInvalid": 2}, {"groupsTrimmed": True}]
)
def test_governed_sql_withholds_rows_when_pinot_reports_loss(change):
    pinot = events_pinot()

    def tamper(sql, payload):
        # Only the answer query, not the EXPLAIN or the probe of the groups.
        if not sql.startswith("EXPLAIN") and "COUNT(*)\nFROM" not in sql:
            payload.update(change)

    pinot.tamper = tamper
    answer, sent = from_native(pinot)
    assert sent and answer["executed"]
    assert answer["status"] == "incomplete" and has_no_rows(answer)


@pytest.mark.parametrize(
    ("message", "code"),
    [
        (
            "Serialized query response size 144352 exceeds threshold 10000 "
            "for requestId 1000 from broker Broker_broker.test_8099",
            "RESOURCE_LIMIT_REACHED",
        ),
        ("No broker is available, token=hunter2", "BROKER_EXCEPTION"),
    ],
)
def test_governed_sql_tells_a_response_cap_from_other_503s(message, code):
    pinot = events_pinot()

    def tamper(sql, payload):
        if not sql.startswith("EXPLAIN") and "COUNT(*)\nFROM" not in sql:
            payload["exceptions"] = [{"errorCode": 503, "message": message}] * 2
            payload["partialResult"] = True

    pinot.tamper = tamper
    answer, sent = from_native(pinot)
    assert sent and answer["executed"]
    assert answer["status"] == "incomplete" and has_no_rows(answer)
    assert answer["reasons"][0]["code"] == code
    shown = json.dumps(answer) + render_answer(answer)
    assert "144352" not in shown and "hunter2" not in shown


@pytest.mark.parametrize("distinct", ["COUNT(DISTINCT city)", "DISTINCTCOUNT(city)"])
def test_governed_sql_rejects_a_distinct_count_that_pinot_would_estimate(distinct):
    pinot = events_pinot()

    def tamper(sql, payload):
        if sql.startswith("EXPLAIN") and "DISTINCTCOUNT(" in sql:
            payload["resultTable"]["rows"].append(["distinctCountSmartHLL(ts)", 3, 2])

    pinot.tamper = tamper
    statement = GOOD.replace("SUM(amount)", distinct).replace(
        " LIMIT", " AND city IS NOT NULL LIMIT"
    )
    answer, client = ask(statement, pinot=pinot)
    assert answer["status"] == "refused" and has_no_rows(answer)
    assert answer["reasons"][0]["code"] == "EXACTNESS_UNAVAILABLE"
    assert not client.calls


def test_checked_sql_runs_as_written_and_a_finished_query_is_complete() -> None:
    answer, client = ask(GOOD)
    written = write(GOOD)
    assert answer["contract"] == CONTRACT
    assert (answer["tool"], answer["tier"]) == ("read_query", "governed_sql")
    assert (answer["status"], answer["verdict"]) == ("complete", "complete")
    assert (answer["answered"], answer["executed"]) == (True, True)
    assert answer["columns"] == [{"name": "total"}]
    assert (answer["rows"], answer["row_count"]) == ([[123]], 1)
    assert answer["always_applied"] == ["Bots are left out."]
    assert answer["provenance"]["sql"] == written
    assert answer["cost"] == {"queries": 1, "docs_scanned": 10, "time_ms": 2}
    assert "as_of" not in answer
    [call] = client.calls
    assert (call["query"], call["max_rows"]) == (written, 5)
    assert call["timeout_seconds"] <= 4.0
    assert call["options"].use_multi_stage_engine is False
    text = render_answer(answer)
    assert text.startswith("COMPLETE. 1 row.")
    assert "Always applied: Bots are left out." in text
    assert "SQL that the caller wrote" in text


@pytest.mark.parametrize(
    ("sql", "code"),
    [
        pytest.param(GOOD.replace(" LIMIT 5", ""), INVALID, id="no limit"),
        pytest.param(GOOD.replace("LIMIT 5", "LIMIT 5 OFFSET 1"), INVALID, id="offset"),
        pytest.param(GOOD.replace("LIMIT 5", "LIMIT 5000"), INVALID, id="large limit"),
        pytest.param(GOOD.replace("SUM(amount) AS total", "*"), INVALID, id="star"),
        pytest.param(GOOD.replace(" AS total", ""), INVALID, id="no alias"),
        pytest.param(
            GOOD.replace("SUM(amount)", "FOO(amount)"), INVALID, id="function"
        ),
        pytest.param(GOOD.replace("SUM(amount)", "SUM(nope)"), INVALID, id="column"),
        pytest.param(
            GOOD.replace("FROM events", "FROM events a JOIN events b ON a.ts = b.ts"),
            INVALID,
            id="join",
        ),
        pytest.param(
            "SELECT SUM(x) AS total FROM (SELECT amount AS x FROM events) LIMIT 5",
            INVALID,
            id="subquery",
        ),
        pytest.param(
            GOOD.replace("LIMIT 5", "LIMIT 5 OPTION(timeoutMs=1)"), INVALID, id="option"
        ),
        pytest.param(
            GOOD.replace("LIMIT 5", "LIMIT 5; SELECT 1"), INVALID, id="two statements"
        ),
        pytest.param("DELETE FROM events", INVALID, id="delete"),
        pytest.param(
            "SELECT SUM(amount) AS total FROM events LIMIT 5",
            INVALID,
            id="no range or filter",
        ),
        pytest.param(GOOD.replace(" AND {bots}", ""), INVALID, id="no filter"),
        pytest.param(
            GOOD.replace("{bots}", "({bots} OR city = 'x')"), INVALID, id="or filter"
        ),
        pytest.param(GOOD.replace("{bots}", "is_bot = true"), INVALID, id="value"),
        pytest.param(
            "SELECT is_bot, SUM(amount) AS total FROM events WHERE {range} "
            "GROUP BY is_bot ORDER BY is_bot LIMIT 5",
            INVALID,
            id="filter only in the columns",
        ),
        pytest.param(GOOD.replace("{bots}", "is_bot = 0"), INVALID, id="typed"),
        pytest.param(GOOD.replace("{range}", "ts >= {since}"), INVALID, id="open"),
        pytest.param(
            GOOD.replace("{range}", "ts > {since} AND ts < {wide}"),
            INVALID,
            id="not half open",
        ),
        pytest.param(
            GOOD.replace("{range}", "ts BETWEEN {since} AND {wide}"),
            INVALID,
            id="between",
        ),
        pytest.param(
            GOOD.replace("{range}", "ts >= {wide} AND ts < {since}"),
            INVALID,
            id="backwards",
        ),
        pytest.param(
            GOOD.replace("{range}", "ts >= {since} AND ts < {since} + 5"),
            INVALID,
            id="computed end",
        ),
        pytest.param(
            GOOD.replace("{range}", "ts >= {since} AND ts < {wide} AND ts < {since}"),
            INVALID,
            id="two ends",
        ),
        pytest.param(
            GOOD.replace("{range}", "ts >= 1000 AND ts < 2000"), INVALID, id="unit"
        ),
        pytest.param(
            GOOD.replace("{range}", "DATETRUNC('day', ts) >= {since} AND ts < {wide}"),
            INVALID,
            id="function",
        ),
        pytest.param(
            GOOD.replace("{range}", "ts >= {since} AND ts < {wide}"),
            "TIME_RANGE_TOO_LARGE",
            id="too wide",
        ),
        pytest.param(
            "SELECT city, SUM(amount) AS total FROM events WHERE {range} AND {bots} "
            "GROUP BY city ORDER BY total DESC LIMIT 5",
            INVALID,
            id="ranked by a total",
        ),
        pytest.param(
            GOOD.replace("FROM events", "FROM clicks"), NOT_FOUND, id="other table"
        ),
        pytest.param(
            GOOD.replace("FROM events", "FROM events_OFFLINE"), NOT_FOUND, id="half"
        ),
    ],
)
def test_sql_outside_of_the_plain_form_is_refused_and_never_sent(
    sql: str, code: str
) -> None:
    answer, client = ask(sql)
    assert client.calls == []
    assert (answer["verdict"], answer["answered"], answer["executed"]) == (
        "refused",
        False,
        False,
    )
    assert has_no_rows(answer)
    assert answer["reasons"][0]["code"] == code
    assert answer["reasons"][0]["retry"] == "fix_request"
    assert render_answer(answer).startswith(f"REFUSED {code}")


@pytest.mark.parametrize("column", ["city", "CITY", "CiTy"])
def test_governed_cost_uses_physical_column_names_without_rewriting_sql(column):
    model = events_model(policy={"allowed_cost_classes": ["A", "B"]})
    pinot = events_pinot(
        tableIndexConfig={"nullHandlingEnabled": True, "invertedIndexColumns": ["city"]}
    )
    sql = GOOD.replace(" LIMIT", f" AND {column}='city_01' LIMIT")
    answer, client = ask(sql, model=model, pinot=pinot)
    assert answer["verdict"] == "complete"
    [call] = client.calls
    assert call["query"] == write(sql)


def test_governed_sql_observes_the_same_cost_policy() -> None:
    model = events_model(policy={"allowed_cost_classes": ["A"]})
    answer, client = ask(GROUPS, model=model)
    assert answer["reasons"][0]["code"] == "COST_CLASS_NOT_ALLOWED"
    assert client.calls == []


def test_the_model_decides_what_governed_sql_may_read() -> None:
    small = events_model(policy={"max_rows": 10})
    answer, _ = ask(GOOD.replace("LIMIT 5", "LIMIT 50"), model=small)
    reason = answer["reasons"][0]
    assert (reason["code"], reason["limit"], reason["requested"]) == (
        "RESOURCE_LIMIT_REACHED",
        10,
        50,
    )
    assert "The limit is 10, and this is 50." in render_answer(answer)
    closed, client = ask(GOOD, model=events_model(policy={"read_query": "refuse"}))
    assert closed["reasons"][0]["code"] == NOT_FOUND
    assert "query_metrics with dataset events" in closed["next_step"]
    assert ask(GOOD, hidden=["events"])[0]["verdict"] == "refused"
    assert ask(GOOD, model=events_model(status="draft"))[0]["verdict"] == "refused"
    assert client.calls == []


def test_governed_sql_distinguishes_a_missing_flag_from_false() -> None:
    pinot = FakePinot()
    pinot.add(
        events_table(),
        [
            {"ts": SINCE + 100, "is_bot": False, "amount": 10},
            {"ts": SINCE + 200, "is_bot": True, "amount": 20},
            {"ts": SINCE + 300, "is_bot": None, "amount": 1000},
        ],
    )
    service = serve(pinot)
    client = ProjectedClient(pinot, execution([]))
    for predicate in (
        "is_bot = false",
        "is_bot IN (false) AND city IS NOT NULL",
        "is_bot = false AND (is_bot IS NOT NULL OR amount > 0)",
    ):
        answer = sql_answer(write(GOOD.replace("{bots}", predicate)), client, service)
        assert answer["status"] == "refused"
        assert "IS NOT NULL" in answer["reasons"][0]["message"]
    assert not client.calls
    answer = sql_answer(write(GOOD), client, service)
    assert answer["status"] == "complete"
    assert answer["rows"] == [[10.0]]


def test_governed_sql_needs_no_null_guard_for_a_safe_subset_or_no_null_vector():
    model = events_model()
    model["dataset"]["default_filters"][0].update(op="in", values=[False, True])
    subset, _ = ask(GOOD.replace("{bots}", "is_bot IN (true)"), model=model)
    assert subset["status"] == "complete"
    no_vector, _ = ask(
        GOOD.replace("{bots}", "is_bot = false"), pinot=events_pinot(nulls=False)
    )
    assert no_vector["status"] == "complete"


def test_the_default_rules_of_the_model_have_to_be_in_the_sql() -> None:
    answer, client = ask("SELECT SUM(amount) AS total FROM events LIMIT 5")
    said = " ".join(reason["message"] for reason in answer["reasons"])
    assert "Bots are left out." in said
    assert "time range" in said
    assert client.calls == []


def test_the_budget_of_the_call_bounds_the_query() -> None:
    answer, client = ask(GOOD, remaining=lambda: 1000)
    assert answer["verdict"] == "complete"
    assert client.calls[0]["timeout_seconds"] == 0.75
    late, client = ask(GOOD, remaining=lambda: 100)
    assert (late["verdict"], late["executed"]) == ("incomplete", False)
    assert late["reasons"][0]["code"] == "CHECK_TIMEOUT"
    assert late["reasons"][0]["retry"] == "retry_later"
    assert client.calls == []
    quick = events_model(policy={"timeout_ms": 1000})
    _, client = ask(GOOD, model=quick)
    assert client.calls[0]["timeout_seconds"] == 1.0


def test_rows_that_come_after_the_time_limit_are_not_used() -> None:
    spent: list[int] = []
    answer, client = ask(
        GOOD,
        remaining=lambda: 0 if spent else 5000,
        during=lambda: spent.append(1),
    )
    assert len(client.calls) == 1
    assert (answer["verdict"], answer["executed"]) == ("incomplete", True)
    assert answer["reasons"][0]["code"] == "TIMEOUT"
    assert has_no_rows(answer)


def test_a_range_in_the_unit_of_the_time_column_is_accepted() -> None:
    pinot, model = airline()
    count = execution([[7]], ["flights"])
    answer, client = ask(AIRLINE, count, model=model, pinot=pinot)
    assert (answer["verdict"], answer["rows"]) == ("complete", [[7]])
    assert "always_applied" not in answer
    assert client.calls[0]["query"] == AIRLINE
    wider = AIRLINE.replace("16102", "16200")
    refused, _ = ask(wider, model=model, pinot=pinot)
    assert refused["reasons"][0]["code"] == "TIME_RANGE_TOO_LARGE"


@pytest.mark.parametrize(
    ("unit", "per_millisecond"), [("MICROSECONDS", 1_000), ("NANOSECONDS", 1_000_000)]
)
def test_a_finer_time_range_has_to_start_and_end_on_whole_milliseconds(
    unit: str, per_millisecond: int
) -> None:
    payload = events_table()
    for spec in payload["schema"]["dateTimeFieldSpecs"]:
        if spec["name"] == "ts":
            spec["format"] = f"1:{unit}:EPOCH"
    pinot = FakePinot()
    pinot.add(payload, events())
    model = events_model()
    model["dataset"]["time"]["zone"] = "UTC"
    start = ms("2026-10-01") * per_millisecond
    end = ms("2026-11-01") * per_millisecond
    sql = (
        "SELECT COUNT(*) AS n FROM events WHERE ts >= {} AND ts < {} "
        "AND {{bots}} LIMIT 1"
    )
    count = execution([[7]], ["n"])

    answer, client = ask(sql.format(start, end), count, model=model, pinot=pinot)
    assert answer["verdict"] == "complete"
    assert len(client.calls) == 1
    assert answer["time"]["start"].startswith("2026-10-01")
    assert answer["time"]["end"].startswith("2026-11-01")

    for low, high, wrong in (
        (start + 1, end, start + 1),
        (start - 1, end, start - 1),
        (start, end + 1, end + 1),
        (start, end - 1, end - 1),
    ):
        answer, client = ask(sql.format(low, high), count, model=model, pinot=pinot)
        assert client.calls == []
        assert (answer["verdict"], answer["executed"]) == ("refused", False)
        assert "time" not in answer
        [reason] = answer["reasons"]
        assert reason["code"] == INVALID
        assert str(wrong) in reason["message"]
        assert f"multiples of {per_millisecond} {unit.lower()}" in reason["message"]


def test_a_full_page_is_truncated_and_never_a_total() -> None:
    page = execution([["a", 1], ["b", 2]], ["city", "amount"], row_limit_reached=True)
    answer, _ = ask(LISTING, page)
    assert (answer["verdict"], answer["answered"]) == ("truncated", True)
    assert answer["rows"] == [["a", 1], ["b", 2]]
    assert "total_rows" not in answer
    assert answer["next_step"]
    text = render_answer(answer)
    assert text.startswith(
        "TRUNCATED. Only the first 2 rows, and there may be more. They are not a total."
    )
    assert "| a | 1 |" in text


@pytest.mark.parametrize(
    ("answer", "code", "retry"),
    [
        pytest.param(
            execution([[123]], completeness="partial", partial_result=True),
            "PARTIAL_RESULT",
            "retry_later",
            id="partial",
        ),
        pytest.param(
            execution(
                [[123]],
                completeness="partial",
                servers_queried=2,
                servers_responded=0,
            ),
            "SERVERS_MISSING",
            "retry_later",
            id="servers",
        ),
        pytest.param(
            execution([[123]], completeness="unknown"),
            "UNVERIFIABLE_RESPONSE",
            "do_not_retry",
            id="no evidence",
        ),
        pytest.param(
            execution(
                [[123]],
                completeness="unknown",
                unknown_reasons=["column_types_missing"],
            ),
            "UNVERIFIABLE_RESPONSE",
            "do_not_retry",
            id="not attested",
        ),
        pytest.param(
            execution([[123]]).model_copy(update={"group_trimming": "reported"}),
            "NUM_GROUPS_LIMIT_REACHED",
            "fix_request",
            id="groups dropped",
        ),
    ],
)
def test_rows_are_not_shown_when_the_evidence_is_missing_or_partial(
    answer: QueryExecutionResult, code: str, retry: str
) -> None:
    shown, _ = ask(GOOD, answer)
    assert (shown["verdict"], shown["answered"], shown["executed"]) == (
        "incomplete",
        False,
        True,
    )
    assert has_no_rows(shown)
    assert (shown["reasons"][0]["code"], shown["reasons"][0]["retry"]) == (code, retry)
    assert shown["cost"]["queries"] == 1
    text = render_answer(shown)
    assert text.startswith(f"INCOMPLETE {code}. No rows are shown")
    assert "123" not in text


def test_a_truncated_page_needs_the_same_evidence_as_a_complete_one() -> None:
    page = execution(
        [["a", 1], ["b", 2]],
        ["city", "amount"],
        completeness="unknown",
        unknown_reasons=["column_types_missing"],
        row_limit_reached=True,
    )
    answer, _ = ask(LISTING, page)
    assert (answer["verdict"], answer["answered"]) == ("incomplete", False)
    assert has_no_rows(answer)
    dropped = execution([["a", 1]], ["city", "amount"], row_limit_reached=True)
    dropped = dropped.model_copy(update={"group_trimming": "by_value"})
    assert ask(LISTING, dropped)[0]["verdict"] == "incomplete"


@pytest.mark.parametrize("rows", [[], [[1], [2]]])
def test_scalar_sql_requires_one_row(rows):
    answer, _ = ask(GOOD, execution(rows))
    assert answer["status"] == "incomplete" and has_no_rows(answer)
    assert answer["reasons"][0]["code"] == "UNVERIFIABLE_RESPONSE"


@pytest.mark.parametrize("transport", [httpx, httpx2])
def test_sql_failure_without_probes_still_counts_the_statement(transport):
    answer, _ = ask(GOOD, transport.ReadTimeout("late"))
    assert answer["executed"] and answer["cost"]["queries"] == 1
    assert answer["reasons"][0]["code"] == "TIMEOUT"
    assert has_no_rows(answer)


@pytest.mark.parametrize("transport", [httpx, httpx2])
@pytest.mark.parametrize("failure", ["ConnectError", "ConnectTimeout", "PoolTimeout"])
def test_governed_sql_counts_only_probes_if_connection_failed(transport, failure):
    error = getattr(transport, failure)("unavailable")
    answer, _ = ask(GOOD, error)
    assert not answer["executed"] and "cost" not in answer
    after_probe, _ = ask(GROUPS, error)
    # The EXPLAIN and the probe of the groups.
    assert after_probe["executed"] and after_probe["cost"]["queries"] == 2
    assert after_probe["cost"]["answer_query_sent"] is False


def test_columns_that_differ_from_the_sql_are_not_an_answer() -> None:
    answer, _ = ask(GOOD, execution([[123]], ["other"]))
    assert answer["verdict"] == "incomplete"
    assert has_no_rows(answer)


def test_errors_say_what_happened_without_what_pinot_wrote() -> None:
    rejected = PinotBrokerQueryError([{"errorCode": 710, "message": "token=hunter2"}])
    cases: list[tuple[Exception, str, str]] = [
        (rejected, "refused", "INVALID_REQUEST"),
        (requests.Timeout("host=secret.example"), "incomplete", "TIMEOUT"),
        (
            requests.ConnectionError("host=secret.example"),
            "incomplete",
            "BROKER_UNAVAILABLE",
        ),
        (ValueError("token=hunter2"), "incomplete", "UNVERIFIABLE_RESPONSE"),
        (PinotBrokerQueryError([{"errorCode": 235}]), "incomplete", "SERVERS_MISSING"),
    ]
    for error, verdict, code in cases:
        answer, _ = ask(GOOD, error)
        assert (answer["verdict"], answer["executed"]) == (verdict, True)
        assert answer["reasons"][0]["code"] == code
        assert has_no_rows(answer)
        assert "Nothing was run" not in render_answer(answer)
        for shown in (json.dumps(answer), render_answer(answer)):
            assert "hunter2" not in shown
            assert "secret.example" not in shown


# Results of the semantic layer.


def source(**more: Any) -> dict[str, Any]:
    return {
        "columns": [{"name": "revenue", "kind": "metric"}],
        "rows": [[5]],
        "provenance": {
            "model": "events@1.0.0",
            "owner": "growth-data",
            "table": "events",
            "request_id": "r-1",
            "sql": "SELECT 1",
        },
        "cost": {"queries": 1, "docs_scanned": 3, "time_ms": 4},
        "as_of": "first",
        "time": {"data_through": "2026-11-07"},
    } | more


def test_a_complete_result_is_kept_and_the_text_follows_its_as_of() -> None:
    result = build("complete", Findings(), source())
    answer = semantic_answer("query_metrics", result)
    assert answer["contract"] == CONTRACT
    assert answer["status"] == answer["verdict"] == "complete"
    assert (answer["tool"], answer["tier"]) == ("query_metrics", "compiled")
    assert (answer["verdict"], answer["answered"], answer["executed"]) == (
        "complete",
        True,
        True,
    )
    assert (answer["rows"], answer["row_count"]) == ([[5]], 1)
    assert answer["cost"] == result.content["cost"]
    assert answer["provenance"] == result.content["provenance"]
    assert render_answer(answer).startswith("COMPLETE. 1 row.")
    assert "pass as_of: first" in render_answer(answer)
    answer["as_of"] = "replay-token"
    text = render_answer(answer)
    assert "pass as_of: replay-token" in text
    assert "first" not in text
    assert "The data is complete up to 2026-11-07." in text


def made(status: str = "complete", **content: Any) -> Result:
    """Make a result as a tool would, but without the checks that build() makes."""
    head = {"contract": LEGACY_CONTRACT, "status": status, "verdict": "COMPLETE."}
    return Result(head | content, "")


def test_a_result_without_evidence_for_its_rows_is_incomplete() -> None:
    for content in (
        source(cost=None),
        source(provenance={"model": "events@1.0.0"}),
        source(rows=[[1, 2]]),
    ):
        answer = semantic_answer("query_metrics", made(**content))
        assert answer["status"] == "incomplete"
        assert (answer["verdict"], answer["answered"]) == ("incomplete", False)
        assert has_no_rows(answer)
        assert answer["reasons"][0]["code"] == "UNVERIFIABLE_RESPONSE"
        text = render_answer(answer)
        assert text.startswith("INCOMPLETE UNVERIFIABLE_RESPONSE.")
        assert "| 5 |" not in text


def test_a_truncated_result_says_how_much_of_what_it_shows() -> None:
    content = source(total_rows=10, sorted_by="revenue desc")
    result = build("truncated", Findings(), content)
    answer = semantic_answer("run_verified_query", result)
    assert (answer["tier"], answer["verdict"], answer["answered"]) == (
        "verified",
        "truncated",
        True,
    )
    assert answer["total_rows"] == 10
    assert render_answer(answer).startswith(
        "TRUNCATED. Only the first 1 of 10 rows by revenue desc. They are not a total."
    )


def test_refusals_carry_typed_reasons_and_what_to_do() -> None:
    findings = Findings()
    findings.refuse("TIME_RANGE_TOO_LARGE", "Too long.", limit=92, requested=100)
    result = build("refused", findings, executed=False)
    answer = semantic_answer("query_metrics", result)
    assert (answer["verdict"], answer["answered"], answer["executed"]) == (
        "refused",
        False,
        False,
    )
    assert answer["reasons"] == [
        {
            "code": "TIME_RANGE_TOO_LARGE",
            "message": "Too long.",
            "limit": 92,
            "requested": 100,
            "retry": "fix_request",
        }
    ]
    assert answer["next_step"]
    text = render_answer(answer)
    assert text.startswith("REFUSED TIME_RANGE_TOO_LARGE.")
    assert "The limit is 92, and this is 100." in text
    assert f"Next: {answer['next_step']}" in text


def test_questions_for_the_user_are_not_an_answer() -> None:
    findings = Findings()
    choices = [Choice("7d", "a week")]
    findings.ask("TIME_RANGE_REQUIRED", ("time",), "Which range?", choices)
    result = build("needs_clarification", findings, executed=False)
    answer = semantic_answer("query_metrics", result)
    assert (answer["verdict"], answer["answered"]) == ("needs_clarification", False)
    assert answer["questions"][0]["question"] == "Which range?"
    text = render_answer(answer)
    assert text.startswith("NEEDS CLARIFICATION.")
    assert "Which range?" in text


def test_a_dry_run_is_a_plan_and_not_an_answer() -> None:
    content = source(plan={"sql": "SELECT 1", "queries": 1})
    del content["columns"], content["rows"]
    answer = semantic_answer("query_metrics", build("planned", Findings(), content))
    assert answer["verdict"] == "incomplete"
    # The probes that a plan needs are queries, and its cost says so.
    assert (answer["planned"], answer["answered"], answer["executed"]) == (
        True,
        False,
        True,
    )
    assert "dry_run" in answer["next_step"]
    text = render_answer(answer)
    assert text.startswith("PLANNED. The query for the answer was not run")
    assert "SELECT 1" in text


def test_a_lookup_that_queried_pinot_says_so() -> None:
    rows = {"columns": [{"name": "country"}], "rows": [["US"]]}
    asked = semantic_answer("lookup_values", made(cost={"queries": 1}, **rows))
    assert (asked["tier"], asked["verdict"], asked["executed"]) == (
        "context",
        "complete",
        True,
    )
    assert asked["rows"] == [["US"]]
    assert semantic_answer("lookup_values", made(**rows))["executed"] is False


def test_context_keeps_its_datasets_and_ran_no_query() -> None:
    service = serve(events_pinot(), events_model())
    result = service.find_metrics(FindRequest(query="revenue"))
    answer = semantic_answer("find_metrics", result)
    assert (answer["tier"], answer["verdict"], answer["executed"]) == (
        "context",
        "complete",
        False,
    )
    assert answer["datasets"] == result.content["datasets"]
    assert answer["summary"] == "1 dataset."
    assert "rows" not in answer
    text = render_answer(answer)
    assert text.startswith("COMPLETE.")
    assert "## events" in text


def test_what_is_not_a_result_of_a_tool_is_not_passed_on() -> None:
    with pytest.raises(ValueError, match="no semantic tool"):
        semantic_answer("read_query", build("complete", Findings(), source()))
    result = build("complete", Findings(), source())
    result.content["contract"] = "other/v1"
    answer = semantic_answer("query_metrics", result)
    assert (answer["verdict"], answer["answered"]) == ("incomplete", False)
    assert has_no_rows(answer)


# The text.


def test_whoami_is_written_as_context() -> None:
    who = {
        "tier": "context",
        "summary": "You are alice.",
        "datasets": ["events", "clicks"],
        "scopes": ["pinot:read"],
    }
    text = render_answer(who)
    assert text.splitlines()[:2] == ["CONTEXT. Nothing was queried.", "You are alice."]
    assert "Datasets: events, clicks" in text
    assert "Scopes: pinot:read" in text
    assert "## events" in render_answer(who | {"datasets": [{"id": "events"}]})


def test_the_text_never_has_rows_that_the_verdict_does_not_allow() -> None:
    columns, rows = [{"name": "n"}], [[777]]
    for odd in (
        {"verdict": "complete", "answered": False},
        {"verdict": "incomplete", "answered": True},
        {"verdict": "refused", "answered": True},
        {"verdict": "unknown", "answered": True},
        {"answered": True},
    ):
        assert "777" not in render_answer(odd | {"columns": columns, "rows": rows})
    complete = {"verdict": "complete", "answered": True}
    assert "777" in render_answer(complete | {"columns": columns, "rows": rows})
    unanswered = render_answer({"verdict": "complete", "answered": False})
    assert unanswered.startswith("UNVERIFIED.")


@pytest.mark.parametrize(
    ("dataset", "granted", "allowed"),
    [
        (["A", "B", "C"], "AB", False),
        (["A", "B", "C"], "C", True),
        (["C"], "AB", False),
        (["A"], "C", False),
    ],
)
def test_governed_sql_needs_the_class_from_the_dataset_and_the_caller(
    dataset: list, granted: str, allowed: bool
) -> None:
    """GROUPS is class C here, so both sides have to allow C."""
    model = events_model(policy={"allowed_cost_classes": dataset})
    with cost_scope(granted) as cost:
        answer, client = ask(GROUPS, model=model)
    assert cost.predicted == "C" and cost.model == "events@1.0.0"
    assert bool(client.calls) is allowed
    if not allowed:
        assert answer["reasons"][0]["code"] == "COST_CLASS_NOT_ALLOWED"


def test_a_cost_scope_can_only_narrow_and_ends_with_its_block() -> None:
    with cost_scope("AB"), cost_scope("ABC") as inner:
        assert inner.allowed == {"A", "B"}
    assert costs() is None
