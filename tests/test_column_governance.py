"""Column tags: what they close in a model, in answers, in SQL and for each caller."""

from dataclasses import dataclass, field
import json
from pathlib import Path
from typing import Any

import pytest
from semantic_pinot import DAY, FakePinot, events_model, events_pinot, ms, serve, table
import sqlglot

from mcp_pinot.agent_answers import sql_answer
from mcp_pinot.agent_profile import (
    AgentProfile,
    Grant,
    Policy,
    PolicyError,
    load_policy,
)
from mcp_pinot.models import QueryExecutionMetadata, QueryExecutionResult
from mcp_pinot.semantic.checks import check
from mcp_pinot.semantic.loader import load_models
from mcp_pinot.semantic.request import (
    DescribeRequest,
    FindRequest,
    LookupRequest,
    QueryRequest,
    VerifiedRequest,
)

SINCE = ms("2026-11-01")
WHERE = (
    f'ts >= {SINCE} AND ts < {SINCE + DAY} AND is_bot = false AND "is_bot" IS NOT NULL'
)
WEEK = {"start": "2026-10-28", "end": "2026-11-04"}
CHECKED = {"by": "growth-data", "at": "2026-12-01"}
PERSONAL = {"sensitivity": "restricted", "classes": ["personal_direct"]}
CLOSED = {"sensitivity": "internal"}
LIVE = {"sensitivity": "internal", "value_exposure": "live_lookup"}


def problems(tmp_path: Path, model: dict[str, Any], *others: dict[str, Any]) -> str:
    for index, item in enumerate([model, *others]):
        (tmp_path / f"m{index}.json").write_text(json.dumps(item), encoding="utf-8")
    return "\n".join(load_models(tmp_path).lines)


def template(select: str, rest: str = "", where: str = "", **more: Any) -> Any:
    """Write a verified query in SQL."""
    sql = (
        f"SELECT {select} FROM events WHERE {{{{time_range}}}} AND "  # noqa: S608
        f"{{{{default_filters}}}} {where} {rest} LIMIT {{{{limit}}}}"
    )
    return {"id": "q", "question": "What?", "sql": sql, "verified": CHECKED, **more}


def parameter(**more: Any) -> dict[str, Any]:
    return {"name": "x", "type": "integer", "minimum": 0, "maximum": 9, **more}


def codes(result: Any) -> list[str]:
    refusal = result.content.get("refusal", {})
    return [reason["code"] for reason in refusal.get("reasons", [])]


# The model file.


@pytest.mark.parametrize(
    ("columns", "says"),
    [
        ({"user_id": {"classes": ["secret"], "usable": True}}, "never be usable"),
        ({"user_id": {"classes": ["pci_pam"]}}, "columns.user_id.classes"),
        ({"user_id": {"classes": ["personal_direct"]}}, "say its sensitivity"),
        ({"user_id": {"sensitivty": "public"}}, "but sensitivity is"),
        ({"city": {"usable": False, "value_exposure": "enumerated"}}, "none"),
        ({"city": CLOSED, "CITY": CLOSED}, "twice, in another case"),
        # Every kind of use of a column that nothing may use, in any case.
        ({"USER_ID": {"classes": ["credential"]}}, "measures[users]"),
        ({"user_id": {**PERSONAL, "usable": False}}, "measures[users]"),
        ({"user_id": {"sensitivity": "restricted", "classes": ["phi"]}}, "[users]"),
        ({"city": {"classes": ["pci_pan"]}}, "dimensions[city]"),
        ({"is_bot": {"usable": False}}, "dimensions[is_bot]"),
        ({"ts": {"usable": False}}, "dataset.time.column"),
        # Values that the tag doesn't open.
        ({"country": CLOSED}, "dimensions[country].lookup"),
        ({"platform": CLOSED}, "dimensions[platform].values"),
        ({"platform": LIVE}, "dimensions[platform].values"),
        ({"country": CLOSED}, "dimensions[country].value_aliases"),
        ({"score": CLOSED}, "measures[best]: max returns a stored value"),
        ({"duration_ms": CLOSED}, "measures[durations_p95]"),
    ],
)
def test_a_model_that_goes_against_its_tags_is_refused(
    tmp_path: Path, columns: Any, says: str
) -> None:
    assert says in problems(tmp_path, events_model(columns=columns))


@pytest.mark.parametrize(
    "columns",
    [
        {"user_id": PERSONAL, "amount": CLOSED},
        {"user_id": {**PERSONAL, "classes": ["phi"], "usable": True}},
        {"country": LIVE, "platform": {**CLOSED, "value_exposure": "enumerated"}},
        {"seconds": {"classes": ["secret"]}},
    ],
)
def test_counts_and_sums_of_a_closed_column_are_fine(
    tmp_path: Path, columns: Any
) -> None:
    assert problems(tmp_path, events_model(columns=columns)) == ""


@pytest.mark.parametrize(
    ("query", "tag", "says"),
    [
        (template("MAX(city) AS a"), {"classes": ["secret"]}, "nothing can use it"),
        (
            template("COUNT(*) AS city", where="AND city = 'x'"),
            {"classes": ["secret"]},
            "nothing can use it",
        ),
        (template("city", "ORDER BY city"), CLOSED, "shows values of city"),
        (
            template("COUNT(*) AS n", "GROUP BY city ORDER BY COUNT(*)"),
            CLOSED,
            "shows values of city",
        ),
        (template("MIN(city) AS a"), CLOSED, "shows values of city"),
        (template("DISTINCTCOUNT(city) AS a"), CLOSED, ""),
        (
            template("COUNT(*) FILTER (WHERE city = 'a') AS a", where="AND city > 'a'"),
            CLOSED,
            "",
        ),
        (
            template(
                "COUNT(*) AS a", where="AND city > {{x}}", parameters=[parameter()]
            ),
            CLOSED,
            "shows values of city",
        ),
        (
            template(
                "COUNT(*) FILTER (WHERE LENGTH(city) = {{x}}) AS a",
                parameters=[parameter()],
            ),
            CLOSED,
            "shows values of city",
        ),
        (
            {
                "id": "q",
                "question": "What?",
                "request": {"metrics": ["event_count"], "dimensions": ["city"]},
                "verified": CHECKED,
            },
            CLOSED,
            "can't split by city",
        ),
    ],
)
def test_a_verified_query_keeps_to_the_tags(
    tmp_path: Path, query: Any, tag: Any, says: str
) -> None:
    model = events_model(columns={"city": tag}, verified_queries=[query])
    if "classes" in tag:
        model["dimensions"] = [d for d in model["dimensions"] if d["id"] != "city"]
    found = problems(tmp_path, model)
    assert says in found if says else found == ""


def test_a_second_model_of_the_table_cant_open_a_column(tmp_path: Path) -> None:
    tagged = events_model(columns={"city": CLOSED})
    found = problems(tmp_path, tagged, events_model(id="other"))
    assert "m1.json: columns: city needs the same tag as in m0.json" in found
    assert not any(line.startswith("m0.json") for line in found.splitlines())
    same = events_model(id="other", columns={"city": CLOSED})
    assert problems(tmp_path, tagged, same) == ""


PHI = {"sensitivity": "restricted", "classes": ["phi"]}
BOTH = ["personal_direct", "personal_quasi"]


@pytest.mark.parametrize(
    ("one", "other", "is_same"),
    [
        ({**CLOSED, "classes": BOTH}, {**CLOSED, "classes": BOTH[::-1]}, True),
        ({**CLOSED, "classes": BOTH[:1]}, {**CLOSED, "classes": BOTH[:1] * 2}, True),
        (CLOSED, {**CLOSED, "usable": True, "value_exposure": "none"}, True),
        ({"classes": ["secret"]}, {"classes": ["secret"], "usable": False}, True),
        # Without a word from the owner, phi stays closed.
        (PHI, {**PHI, "usable": False}, True),
        (PHI, {**PHI, "usable": True}, False),
        (CLOSED, {**CLOSED, "usable": False}, False),
        (CLOSED, {**CLOSED, "sensitivity": "public"}, False),
        (CLOSED, LIVE, False),
        (CLOSED, {**CLOSED, "classes": BOTH[:1]}, False),
    ],
)
def test_models_of_a_table_need_tags_that_mean_the_same(
    tmp_path: Path, one: Any, other: Any, is_same: bool
) -> None:
    # No part of the model uses this column, so that only the tags can be wrong.
    first = events_model(columns={"seconds": one})
    second = events_model(id="other", columns={"SECONDS": other})
    found = problems(tmp_path, first, second)
    if is_same:
        assert found == ""
    else:
        assert "m0.json: columns: SECONDS needs the same tag" in found
        assert "m1.json: columns: seconds needs the same tag" in found


def test_a_model_without_tags_keeps_its_hash() -> None:
    [plain] = serve(FakePinot(), events_model()).entries.values()
    [empty] = serve(FakePinot(), events_model(columns={})).entries.values()
    [tagged] = serve(
        FakePinot(), events_model(columns={"city": CLOSED})
    ).entries.values()
    assert plain.model.hash == empty.model.hash != tagged.model.hash


def test_a_tag_for_a_column_that_is_gone_closes_the_dataset() -> None:
    service = serve(events_pinot(), events_model(columns={"old_ssn": CLOSED}))
    bound = service.session("events").bound
    assert "columns[old_ssn]" in bound.problems
    result = service.describe_dataset(DescribeRequest(dataset="events"))
    assert codes(result) == ["STALE_MODEL"]
    assert "old_ssn" not in json.dumps(result.content)
    assert "old_ssn" not in json.dumps(service.find_metrics(FindRequest()).content)


# Answers.


def ask(service: Any, **request: Any) -> Any:
    asked = {"dataset": "events", "metrics": ["event_count"], "time": {"range": WEEK}}
    return service.query_metrics(QueryRequest.model_validate(asked | request))


def test_a_closed_dimension_is_only_for_filters() -> None:
    service = serve(events_pinot(), events_model(columns={"city": CLOSED}))
    assert codes(ask(service, dimensions=["city"])) == ["VALUE_EXPOSURE_DISABLED"]
    match = {"dimension": "city", "values": ["city_01"]}
    assert ask(service, filters=[match]).content["rows"][0][0] > 0
    lookup = LookupRequest(dataset="events", dimension="city", search="city")
    assert codes(service.lookup_values(lookup)) == ["VALUE_EXPOSURE_DISABLED"]
    unknown = ask(service, filters=[{**match, "values": ["city_1"]}])
    assert "city_01" not in json.dumps(unknown.content)
    described = service.describe_dataset(DescribeRequest(dataset="events")).content
    [city] = [d for d in described["dataset"]["dimensions"] if d["id"] == "city"]
    assert city["only_for_filters"] is True
    found = service.find_metrics(FindRequest(query="events by city")).content
    assert "query_metrics" not in json.dumps(found.get("follow_ups", []))


def test_a_closed_number_takes_no_range() -> None:
    service = serve(events_pinot(), events_model(columns={"level": CLOSED}))
    level = {"dimension": "level", "op": "gte", "values": ["1"]}
    assert codes(ask(service, filters=[level])) == ["VALUE_EXPOSURE_DISABLED"]
    assert ask(service, filters=[{**level, "op": "in"}]).content["rows"]


def test_a_lookup_only_lists_the_values_that_the_owner_approved() -> None:
    model = events_model(
        columns={"platform": {**CLOSED, "value_exposure": "enumerated"}}
    )
    model["dimensions"][1] |= {"values": ["web", "ios"], "value_aliases": {}}
    model["dimensions"][1].pop("null_label")
    service = serve(events_pinot(), model)
    lookup = LookupRequest(dataset="events", dimension="platform")
    result = service.lookup_values(lookup).content
    assert {row[0] for row in result["rows"]} - {None} == {"web", "ios"}
    assert "android" not in json.dumps(result)


@pytest.mark.parametrize(
    ("kind", "approved", "stored", "expected"),
    [
        ("BIG_DECIMAL", "1.10", "1.1", [["1.1", 2]]),
        ("BIG_DECIMAL", "0.00", "0", [["0", 2]]),
        ("DOUBLE", "Infinity", float("inf"), [["Infinity", 2], [None, 1]]),
        ("STRING", "1.10", "1.10", [["1.10", 2], [None, 1]]),
    ],
)
def test_enumerated_lookup_matches_typed_values(kind, approved, stored, expected):
    pinot = FakePinot()
    rows = [{"x": stored}, {"x": stored}, {"x": None}]
    pinot.add(table("events", {"x": kind}), rows)
    model = events_model(
        dataset={"table": "events"},
        columns={"x": {**CLOSED, "value_exposure": "enumerated"}},
        dimensions=[{"id": "x", "column": "x", "values": [approved]}],
        measures=[{"id": "n", "aggregation": "count"}],
        metrics=[{"id": "n", "measure": "n", "description": "Rows."}],
    )
    service = serve(pinot, model)
    lookup = LookupRequest(dataset="events", dimension="x")
    assert service.lookup_values(lookup).content["rows"] == expected


# The ceiling of a caller.


def profile(model: dict[str, Any]) -> AgentProfile:
    pinot = events_pinot()
    return AgentProfile(serve(pinot, model), pinot, Policy(), allow_local=True)


def test_what_is_above_the_ceiling_looks_as_if_it_isnt_there() -> None:
    model = events_model(
        columns={
            "city": {"sensitivity": "confidential", "value_exposure": "live_lookup"},
            "score": {"sensitivity": "restricted", "value_exposure": "live_lookup"},
            "user_id": PERSONAL,
        },
        rules=[
            {"id": "r", "text": "Cities are odd.", "applies_to": ["city"]},
            {"id": "s", "text": "Scores too.", "applies_to": ["best_score"]},
        ],
        verified_queries=[
            template("city", "ORDER BY city"),
            template(
                "COUNT(*) AS n",
                where="AND city = {{x}}",
                id="by_city",
                parameters=[{"name": "x", "dimension": "city"}],
            ),
            template("DISTINCTCOUNTHLL(user_id) AS n", id="people"),
        ],
    )
    server = profile(model)
    low = server.scoped(Grant(), "sub:a")
    high = server.scoped(Grant(max_sensitivity="restricted"), "sub:a")
    assert low is not high
    seen = json.dumps(
        [
            low.describe_dataset(DescribeRequest(dataset="events")).content,
            low.find_metrics(FindRequest(query="best score by city")).content,
        ]
    )
    for name in ('"city"', "best_score", "by_city", '"q"', "Cities", "Scores"):
        assert name not in seen
    assert "people" in seen and "active_users" in seen

    def said(name: str) -> str:
        return json.dumps(ask(low, dimensions=[name]).content).replace(name, "X")

    said("nope")  # The first call also runs checks, which are kept for the others.
    assert said("city") == said("nope")
    for name in ("q", "by_city"):
        asked = VerifiedRequest(dataset="events", id=name, time=WEEK)
        assert codes(low.run_verified_query(asked)) == ["QUERY_NOT_MODELED"]
    assert codes(ask(low, metrics=["best_score"])) == ["METRIC_NOT_MODELED"]
    # What the owner defined can still count such a column.
    users = {"metrics": ["active_users"]}
    assert ask(low, **users).content["rows"] == ask(high, **users).content["rows"]
    assert ask(high, dimensions=["city"], metrics=["best_score"]).content["rows"]
    entries = low.entries["events"], server.service.entries["events"]
    assert entries[0].model.hash == entries[1].model.hash


def test_a_default_filter_above_the_ceiling_still_applies_unseen() -> None:
    model = events_model(
        columns={"is_bot": {"sensitivity": "restricted", "value_exposure": "none"}}
    )
    low = profile(model).scoped(Grant(), "sub:a")
    plain = serve(events_pinot(), events_model())
    assert ask(low).content["rows"] == ask(plain).content["rows"]
    answer, client = run(f"SELECT COUNT(*) AS n {FROM} LIMIT 1", low)
    assert answer["reasons"][0]["code"] == "COLUMN_NOT_PERMITTED"
    assert "is_bot" not in json.dumps(answer) and not client.calls


def test_a_time_above_the_ceiling_takes_the_dataset_away() -> None:
    model = events_model(columns={"ts": {"sensitivity": "confidential"}})
    server = profile(model)
    assert not server.scoped(Grant(), "sub:a").entries
    assert server.scoped(Grant(max_sensitivity="confidential"), "sub:a").entries


def test_the_policy_file_sets_the_ceiling(tmp_path: Path) -> None:
    path = tmp_path / "policy.json"

    def read(value: Any) -> Policy:
        grant = {"datasets": ["events"], "max_sensitivity": value}
        path.write_text(json.dumps({"default": grant}), encoding="utf-8")
        return load_policy(str(path), {"events"})

    policy = read("confidential")
    assert policy.default and policy.default.max_sensitivity == "confidential"
    assert policy.local and policy.local.max_sensitivity == "internal"
    for wrong in ("secret", None, ["public"]):
        with pytest.raises(PolicyError, match="max_sensitivity"):
            read(wrong)


# SQL.


@dataclass
class Client:
    """The part of the Pinot client that governed SQL uses, with one fixed answer."""

    calls: list[str] = field(default_factory=list)
    database: str = ""

    def is_table_visible(self, table_name: str) -> bool:
        return True

    def execute_query_with_metadata(self, query: str, *_: Any, **__: Any) -> Any:
        self.calls.append(query)
        names = [item.alias_or_name for item in sqlglot.parse_one(query).expressions]
        return QueryExecutionResult(
            columns=names,
            rows=[dict.fromkeys(names, 1)],
            metadata=QueryExecutionMetadata(
                completeness="complete",
                servers_queried=1,
                servers_responded=1,
                partial_result=False,
                execution_limit_reached=False,
                native_stats={"numDocsScanned": 1, "timeUsedMs": 1},
            ),
            single_row=len(names) == 1,
        )


def run(sql: str, service: Any) -> tuple[dict[str, Any], Client]:
    client = Client()
    return sql_answer(sql, client, service), client


SECRET = {"seconds": {"classes": ["secret"]}}
FROM = f"FROM events WHERE {WHERE}"


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT COUNT(seconds) AS n {FROM} LIMIT 1",
        f"SELECT SUM(ABS(Seconds)) AS n {FROM} LIMIT 1",
        f'SELECT "seconds" AS city {FROM} ORDER BY city LIMIT 5',
        f"SELECT COUNT(*) AS n {FROM} AND seconds = 1 LIMIT 1",
        f"SELECT COUNT(*) FILTER (WHERE seconds > 1) AS n {FROM} LIMIT 1",
        f"SELECT city, amount {FROM} ORDER BY city, seconds LIMIT 5",
        f"SELECT COUNT(*) AS seconds {FROM} AND seconds > 1 LIMIT 1",
        f"SELECT SUM(CASE WHEN seconds > 1 THEN 1 ELSE 0 END) AS n {FROM} LIMIT 1",
    ],
)
def test_sql_cant_name_a_column_that_isnt_usable(sql: str) -> None:
    service = serve(events_pinot(), events_model(columns=SECRET))
    answer, client = run(sql, service)
    [reason] = answer["reasons"]
    assert reason["code"] == "COLUMN_NOT_PERMITTED"
    assert reason["retry"] == "do_not_retry" and not client.calls
    # A column that isn't there gets the same answer.
    other = sql.replace("seconds", "nothing").replace("Seconds", "nothing")
    if "AS nothing" not in other:
        assert run(other, service)[0]["reasons"][0] == {
            **reason,
            "message": reason["message"]
            .replace("seconds", "nothing")
            .replace("Seconds", "nothing"),
        }


@pytest.mark.parametrize(
    ("sql", "is_fine"),
    [
        (f"SELECT DISTINCTCOUNTHLL(city) AS n {FROM} LIMIT 1", False),
        (f"SELECT COUNT(*) AS n {FROM} AND city = 'city_01' LIMIT 1", True),
        (f"SELECT COUNT(*) AS n {FROM} AND city IN ('a', 'b') LIMIT 1", True),
        (f"SELECT COUNT(*) AS n {FROM} AND city LIKE 'c%' LIMIT 1", False),
        (f"SELECT COUNT(*) AS n {FROM} AND city > 'c' LIMIT 1", False),
        (f"SELECT COUNT(*) AS n {FROM} AND NOT (city < 'c') LIMIT 1", False),
        (f"SELECT MAX(city) AS n {FROM} LIMIT 1", False),
        (f"SELECT city {FROM} ORDER BY city LIMIT 5", False),
        (f"SELECT DISTINCT city {FROM} ORDER BY city LIMIT 5", False),
        (f"SELECT amount {FROM} ORDER BY amount, city LIMIT 5", False),
        (
            f"SELECT city, COUNT(*) AS n {FROM} GROUP BY city ORDER BY city LIMIT 5",
            False,
        ),
        (
            f"SELECT CASE WHEN city = 'a' THEN 1 ELSE 0 END AS n {FROM} "
            "ORDER BY amount LIMIT 5",
            False,
        ),
    ],
)
def test_sql_can_count_and_match_a_closed_column_but_not_show_it(
    sql: str, is_fine: bool
) -> None:
    service = serve(events_pinot(), events_model(columns={"city": CLOSED}))
    answer, client = run(sql, service)
    if is_fine:
        assert answer["verdict"] == "complete" and client.calls
    else:
        assert answer["verdict"] == "refused" and not client.calls
        code = answer["reasons"][0]["code"]
        assert code == (
            "INVALID_REQUEST" if "HLL" in sql else "VALUE_EXPOSURE_DISABLED"
        )


def test_a_closed_time_still_takes_the_range_that_the_model_asks_for() -> None:
    service = serve(events_pinot(), events_model(columns={"ts": CLOSED}))
    answer, _ = run(f"SELECT COUNT(*) AS n {FROM} LIMIT 1", service)
    assert answer["verdict"] == "complete"
    answer, _ = run(f"SELECT MAX(ts) AS n {FROM} LIMIT 1", service)
    assert answer["reasons"][0]["code"] == "VALUE_EXPOSURE_DISABLED"


def test_the_ceiling_holds_for_sql_even_in_a_count() -> None:
    server = profile(events_model(columns={"user_id": PERSONAL}))
    sql = f"SELECT COUNT(*) AS n {FROM} AND user_id = 7 LIMIT 1"
    low = server.scoped(Grant(None, True), "sub:a")
    high = server.scoped(Grant(None, True, "restricted"), "sub:a")
    assert run(sql, low)[0]["reasons"][0]["code"] == "COLUMN_NOT_PERMITTED"
    assert run(sql, high)[0]["verdict"] == "complete"


def test_validation_accepts_a_model_with_closed_columns() -> None:
    tags = {"city": CLOSED, "level": CLOSED, "user_id": PERSONAL}
    model = events_model(columns=tags)
    tagged = serve(events_pinot(), model)
    plain = serve(events_pinot(), events_model())

    def errors(service: Any) -> set[Any]:
        found = check(service, service.entries["events"].model)
        return {finding for finding in found if finding.is_error}

    assert errors(tagged) <= errors(plain)
