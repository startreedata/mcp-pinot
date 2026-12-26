"""Tests for a server with semantic models: its tools, its checks of SQL, its start."""

from collections import Counter, defaultdict
from datetime import timedelta
import importlib.util
import json
import os
import re
import sys
import time
from types import SimpleNamespace
from unittest.mock import patch
from zoneinfo import ZoneInfo

from fastmcp import Client
import httpx
import httpx2
import pytest
import requests
from semantic_pinot import (
    DAY,
    END,
    EPOCH,
    START,
    FakePinot,
    events,
    events_model,
    events_pinot,
    events_table,
    ms,
    serve,
)

from mcp_pinot import server
from mcp_pinot.config import PinotConfig, load_server_config
from mcp_pinot.models import QueryExecutionResult
from mcp_pinot.pinot_client import MalformedAnswerError, PinotClient
from mcp_pinot.semantic import deadlines, engine, guard
from mcp_pinot.semantic import service as semantic_service
from mcp_pinot.semantic.request import QueryRequest

TOOLS = {
    "find_metrics": "Find metrics",
    "describe_dataset": "Describe dataset",
    "lookup_values": "Look up values",
    "query_metrics": "Query metrics",
    "run_verified_query": "Run verified query",
}
CHECK = {"read_query": "check"}
REFUSE = {"read_query": "refuse"}
# The first of November has 25 hours in the zone of the model.
WEEK = {"start": "2026-10-28", "end": "2026-11-04"}
COUNT = {"dataset": "events", "metrics": ["event_count"], "time": WEEK}
SPENDERS = {
    "id": "big_spenders",
    "question": "Who spends the most in a country?",
    "parameters": [{"name": "country", "dimension": "country"}],
    "sql": (
        'SELECT "user_id" AS "person", SUM("amount") AS "spent" FROM "events" '
        'WHERE {{time_range}} AND {{default_filters}} AND "country" IN ({{country}}) '
        'AND "user_id" <> -9223372036854775808 '
        'GROUP BY "user_id" ORDER BY SUM("amount") DESC, "user_id" LIMIT {{limit}}'
    ),
    "verified": {"by": "growth-data", "at": "2026-12-01"},
}
CALLS = {
    "find_metrics": {"dataset": "events"},
    "describe_dataset": {"dataset": "events"},
    "lookup_values": {"dataset": "events", "dimension": "country"},
    "query_metrics": COUNT,
    "run_verified_query": {
        "dataset": "events",
        "id": "big_spenders",
        "parameters": {"country": "DE"},
        "time": WEEK,
    },
}


def day_of(row):
    """Return the day of a row in the zone of the model."""
    at = EPOCH + timedelta(milliseconds=row["ts"])
    return at.astimezone(ZoneInfo("America/New_York")).date().isoformat()


PEOPLE = [row for row in events() if not row["is_bot"]]
IN_WEEK = [row for row in PEOPLE if WEEK["start"] <= day_of(row) < WEEK["end"]]


@pytest.fixture(scope="module")
def store():
    return events_pinot()


@pytest.fixture
def pinot(store, monkeypatch):
    """Take the events, and keep nothing that a test does to them."""
    monkeypatch.setattr(store, "queries", [])
    monkeypatch.setattr(store, "hidden", set())
    monkeypatch.setattr(store, "tamper", lambda sql, payload: None)
    monkeypatch.setattr(store, "definitions", dict(store.definitions))
    return store


@pytest.fixture
def start(pinot):
    """Give models to the server, and take them away after the test."""

    def give(*models, **changes):
        service = serve(pinot, *(models or [events_model(**changes)]))
        server._serve_semantic_models(service)
        return service

    yield give
    server._serve_semantic_models(None)


async def ask_all(*calls):
    """Call tools as a client does, which checks each answer against its schema."""
    async with Client(server.mcp) as client:
        return [
            await client.call_tool(tool, arguments, raise_on_error=False)
            for tool, arguments in calls
        ]


async def ask(tool, arguments):
    [result] = await ask_all((tool, arguments))
    return result


async def listed():
    """Return what a client knows after it has connected."""
    async with Client(server.mcp) as client:
        tools = await client.list_tools()
        return client.instructions, {tool.name: tool for tool in tools}


async def prompt():
    """Return what a client is told for a question about Pinot."""
    async with Client(server.mcp) as client:
        result = await client.get_prompt("pinot_query")
    return result.messages[0].content.text


def text(result):
    return result.content[0].text


def problem(result):
    """Read the error of a call that failed."""
    assert result.is_error
    return json.loads(text(result))


def model_of(name, **changes):
    """Write a model of another table with these events."""
    model = events_model(**changes)
    return model | {"dataset": model["dataset"] | {"table": name}}


# The tools with and without models.


@pytest.mark.asyncio
async def test_without_models_nothing_points_to_the_semantic_tools():
    instructions, tools = await listed()
    assert len(tools) == 18
    descriptions = [tool.description for tool in tools.values()]
    for words in [instructions, await prompt(), *tools, *descriptions]:
        assert not any(name in words for name in TOOLS)


@pytest.mark.asyncio
async def test_without_models_their_tools_are_as_unknown_as_any_other_name():
    calls = {**CALLS, "no_such_tool": {}}
    right = await ask_all(*calls.items())
    wrong = await ask_all(*((tool, {"wrong": None}) for tool in calls))
    for tool, *results in zip(calls, right, wrong, strict=True):
        for result in results:
            assert result.is_error
            assert text(result) == f"Unknown tool: '{tool}'"


@pytest.mark.asyncio
async def test_with_models_a_client_sees_what_the_tools_take_and_return(start):
    start()
    _, tools = await listed()
    assert len(tools) == 23
    for name, title in TOOLS.items():
        tool, hints = tools[name], tools[name].annotations
        assert hints.title == title
        assert hints.read_only_hint
        assert hints.idempotent_hint
        assert hints.open_world_hint
        assert not hints.destructive_hint
        assert "Failure recovery:" in tool.description
        fields = tool.input_schema["properties"].values()
        assert all(field.get("description") for field in fields)
        assert tool.input_schema["additionalProperties"] is False
        assert set(tool.output_schema["properties"]["status"]["enum"]) == {
            "complete",
            "truncated",
            "needs_clarification",
            "refused",
            "incomplete",
            "planned",
        }
    needed = {name: tools[name].input_schema.get("required", []) for name in TOOLS}
    assert needed == {
        "find_metrics": [],
        "describe_dataset": ["dataset"],
        "lookup_values": ["dataset", "dimension"],
        "query_metrics": ["dataset", "metrics"],
        "run_verified_query": ["dataset", "id"],
    }


@pytest.mark.asyncio
async def test_input_schemas_are_small_and_have_no_references(start):
    start()
    _, tools = await listed()
    schemas = [json.dumps(tools[name].input_schema) for name in TOOLS]
    for schema in schemas:
        assert not re.search(r'"(\$ref|\$defs|anyOf|oneOf|allOf)"', schema)
        assert len(schema) < 5_000
    assert sum(map(len, schemas)) < 10_000


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("name", "argument", "parts"),
    [
        ("lookup_values", "", ["default_range", "at most 7", "all rows"]),
        ("lookup_values", "time", ["default_range", "at most 7", "all rows"]),
        ("query_metrics", "", ["cover the same time in the next question"]),
        ("query_metrics", "as_of", ["cover the same time"]),
        ("query_metrics", "dry_run", ["Run only checks", "if that is known"]),
        ("run_verified_query", "dry_run", ["Run only checks", "if that is known"]),
    ],
)
async def test_a_description_holds_for_every_model(start, name, argument, parts):
    start()
    tool = (await listed())[1][name]
    fields = tool.input_schema["properties"]
    said = fields[argument]["description"] if argument else tool.description
    assert [part for part in parts if part not in " ".join(said.split())] == []


@pytest.mark.asyncio
@pytest.mark.parametrize("closed", [0, 1, 19, 21])
@pytest.mark.parametrize("count", [1, 10, 20, 21])
async def test_the_instructions_fit_in_what_clients_keep(start, count, closed):
    """Clients cut them after 4,096 characters, and a table name can have 128."""
    usual, _ = await listed()
    names = [f"{number:03}".ljust(128, "x") for number in range(count)]
    models = [model_of(name, id=f"set_{name[:3]}") for name in names]
    start(*(model | {"policy": REFUSE} for model in models[:closed]), *models[closed:])
    instructions, tools = await listed()
    assert len(instructions) <= 4096
    assert instructions.endswith(usual)
    for words in (instructions, tools["read_query"].description):
        assert "find_metrics" in words
        # A part of the names would look like all of them.
        others = names[closed:]
        assert [name for name in others if name in words] in (others, [])
        assert names[0] in words or count > 10


@pytest.mark.asyncio
async def test_only_the_tools_for_sql_change_and_name_the_metrics_first(start):
    _, before = await listed()
    start()
    _, after = await listed()
    for name, tool in before.items():
        if name in {"list_tables", "read_query"}:
            pointer, _, rest = after[name].description.partition("\n\n")
            assert pointer.startswith("events has checked metrics")
            assert "find_metrics first" in pointer
            assert rest == tool.description
        else:
            assert after[name] == tool


@pytest.mark.asyncio
async def test_the_prompt_names_the_metrics_first(start):
    usual = await prompt()
    start()
    before, after = (await prompt()).split("\n\nSome tables have metrics")
    assert "Call find_metrics first" in after
    assert usual.startswith(before)
    assert after.endswith(usual.removeprefix(before))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("closed", "is_open", "said"),
    [
        ([], True, ""),
        (["clicks"], True, "clicks isn't open to SQL"),
        (["clicks", "events"], False, "clicks, events aren't open to SQL"),
    ],
)
async def test_no_text_offers_sql_on_a_table_that_is_closed(
    start, pinot, closed, is_open, said
):
    usual, before = await listed()
    pinot.definitions["clicks"] = events_table("clicks")
    rules = {name: REFUSE if name in closed else CHECK for name in ("events", "clicks")}
    start(*(model_of(name, id=name, policy=rule) for name, rule in rules.items()))
    instructions, tools = await listed()
    usual_pointer = before["read_query"].description
    for words in (
        instructions.removesuffix(usual),
        tools["read_query"].description.removesuffix(usual_pointer),
    ):
        assert ("metrics don't cover" in words) == is_open
        end = ": if no metric fits, tell the user that it isn't defined here."
        assert (f". {said}{end}" in words) if said else ("open to SQL" not in words)
    note = " ".join(tools["find_metrics"].description.split())
    assert "If the table is open to SQL, read_query can help" in note
    for name in rules:
        described = await ask("describe_dataset", {"dataset": name})
        assert ("This table isn't open to SQL." in text(described)) == (name in closed)


@pytest.mark.asyncio
async def test_switching_the_models_off_restores_everything(start):
    before = await listed()
    start()
    assert await listed() != before
    server._serve_semantic_models(None)
    assert await listed() == before


@pytest.mark.asyncio
async def test_only_tables_of_the_table_filter_are_named(start, pinot):
    pinot.hidden.add("clicks")
    start(events_model(), model_of("clicks", id="clicks"))
    instructions, tools = await listed()
    assert instructions.startswith("events has metrics")
    assert "clicks" not in instructions
    assert tools["list_tables"].description.startswith("events has checked metrics")
    pinot.hidden.add("events")
    _, tools = await listed()
    assert "events" not in tools["list_tables"].description


@pytest.mark.asyncio
async def test_without_a_table_to_see_nothing_points_to_metrics(start, pinot):
    instructions, before = await listed()
    usual = await prompt()
    pinot.hidden.add("events")
    start()
    now, after = await listed()
    assert now == instructions
    assert await prompt() == usual
    assert {name: after[name] for name in before} == before
    found = await ask("find_metrics", {"query": "sales"})
    assert text(found).strip() == "COMPLETE. No dataset is available here."


@pytest.mark.asyncio
async def test_the_instructions_follow_a_change_of_the_table_filter(
    start, pinot, monkeypatch
):
    def reload(dry_run=True, **_):
        if not dry_run:
            pinot.hidden.add("clicks")
        return {
            "status": "preview" if dry_run else "success",
            "message": "",
            "applied": not dry_run,
            "previous_filter_count": 0,
            "new_filter_count": 1,
            "new_filters": ["events"],
        }

    client = SimpleNamespace(reload_table_filters=reload)
    monkeypatch.setattr(server, "pinot_client", client)
    start(events_model(), model_of("clicks", id="clicks"))
    preview = (await ask("reload_table_filters", {})).structured_content
    instructions, _ = await listed()
    assert "clicks" in instructions
    token = {"dry_run": False, "confirmation_token": preview["confirmation_token"]}
    assert not (await ask("reload_table_filters", token)).is_error
    instructions, _ = await listed()
    assert instructions.startswith("events has metrics")
    assert "clicks" not in instructions


# What a call returns.


def table_in(said):
    """Read the head and the rows of the table in the text of a result."""
    lines = [line for line in said.splitlines() if line.startswith("| ")]
    return [[cell.strip() for cell in line.strip("|").split("|")] for line in lines]


def reads_as(shown, value):
    """Tell whether a cell of the text stands for a value. It rounds numbers."""
    if isinstance(value, str) or value is None:
        return shown == ("null" if value is None else value)
    return float(shown) == pytest.approx(value, abs=1e-6)


def leaves(value):
    """List all texts and numbers in some data."""
    if isinstance(value, dict):
        value = list(value.values())
    if isinstance(value, list):
        return [leaf for item in value for leaf in leaves(item)]
    return [value]


# A reader finds these in the verdict, the summary, the table and the source.
FOR_PROGRAMS = {
    "contract",
    "status",
    "columns",
    "rows",
    "sorted_by",
    "time",
    "request",
    "provenance",
    "cost",
}


def wordy():
    """Write a model with texts as long as they may be, and with many values."""
    late, bots = "Phones send their events late.", "Bots are left out."
    rule = {"id": "late", "text": " ".join([late] * 19)}
    model = events_model(verified_queries=[SPENDERS], rules=[rule])
    model["dataset"]["default_filters"][0]["text"] = " ".join([bots] * 31)
    towns = [f"town {number}" for number in range(100)]
    model["dimensions"][3]["values"] = towns
    rows = {"aggregation": "count", "filters": [{"dimension": "city", "values": towns}]}
    model["measures"].append({"id": "in_towns", **rows})
    metric = {"id": "town_events", "description": "Events in one of these towns."}
    model["metrics"].append(metric | {"measure": "in_towns"})
    return model


ANSWERS = {
    "metrics": ("find_metrics", {"query": "sales"}, "complete", 0),
    "a dataset": ("describe_dataset", {"dataset": "events"}, "complete", 0),
    "values": ("lookup_values", CALLS["lookup_values"], "complete", 6),
    "checked values": (
        "lookup_values",
        CALLS["lookup_values"] | {"values": ["England", "Atlantis"]},
        "complete",
        2,
    ),
    "all rows": (
        "query_metrics",
        COUNT
        | {"metrics": ["revenue", "web_share", "best_score"], "dimensions": ["level"]},
        "complete",
        8,
    ),
    "the first rows": (
        "query_metrics",
        COUNT | {"dimensions": ["city"], "limit": 3},
        "truncated",
        3,
    ),
    "no rows": (
        "query_metrics",
        COUNT | {"having": [{"metric": "event_count", "op": "gt", "value": 9999}]},
        "complete",
        0,
    ),
    "a verified query": (
        "run_verified_query",
        CALLS["run_verified_query"] | {"limit": 2},
        "truncated",
        2,
    ),
    "a question": (
        "query_metrics",
        {"dataset": "events", "metrics": ["event_count"]},
        "needs_clarification",
        0,
    ),
    "a refusal": ("query_metrics", COUNT | {"metrics": ["profit"]}, "refused", 0),
    "a wrong argument": ("query_metrics", COUNT | {"limit": "x"}, "refused", 0),
    "a plan": ("query_metrics", COUNT | {"dry_run": True}, "planned", 0),
}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("tool", "arguments", "status", "rows"), ANSWERS.values(), ids=ANSWERS
)
async def test_text_and_structured_content_say_the_same(
    start, tool, arguments, status, rows
):
    start(wordy())
    result = await ask(tool, arguments)
    said, content = text(result), result.structured_content
    assert not result.is_error
    assert content["status"] == status
    assert said.startswith(content["verdict"])
    # The next step says this in words.
    content.get("refusal", {}).pop("retry", None)
    for leaf in leaves([content[key] for key in content.keys() - FOR_PROGRAMS]):
        words = leaf.removesuffix(".") if isinstance(leaf, str) else json.dumps(leaf)
        assert words in said
    assert len(content.get("rows", [])) == rows
    if rows:
        head, *lines = table_in(said)
        names = [column["name"] for column in content["columns"]]
        assert [cell.split(" (")[0] for cell in head] == names
        for cells, values in zip(lines, content["rows"], strict=True):
            assert all(map(reads_as, cells, values))
            assert len(cells) == len(values)


@pytest.mark.asyncio
async def test_a_part_of_an_answer_is_reported_without_its_rows(start, pinot):
    start()
    pinot.tamper = lambda sql, payload: payload.update(partialResult=True)
    result = await ask("query_metrics", COUNT)
    content = result.structured_content
    assert (result.is_error, content["status"]) == (False, "incomplete")
    assert content["incomplete"]["code"] == "PARTIAL_RESULT"
    assert "rows" not in content
    assert table_in(text(result)) == []
    assert str(len(IN_WEEK)) not in text(result)


@pytest.mark.asyncio
async def test_a_client_gets_the_numbers_of_the_rows(start):
    start()
    days = defaultdict(list)
    for row in IN_WEEK:
        days[day_of(row)].append(row)
    result = await ask(
        "query_metrics",
        COUNT
        | {
            "metrics": ["event_count", "revenue", "active_users"],
            "time": WEEK | {"grain": "day"},
        },
    )
    assert result.structured_content["rows"] == [
        [
            day,
            len(rows),
            pytest.approx(sum(row["amount"] for row in rows) / 100),
            len({row["user_id"] for row in rows} - {None}),
        ]
        for day, rows in sorted(days.items())
    ]
    assert len(days) == 7


@pytest.mark.asyncio
async def test_a_client_gets_the_values_with_their_rows(start):
    start()
    result = await ask("lookup_values", CALLS["lookup_values"])
    # The newest event is in the evening of the seventh, so that day isn't complete.
    counts = Counter(
        row["country"] for row in PEOPLE if "2026-10-31" <= day_of(row) < "2026-11-07"
    )
    assert dict(result.structured_content["rows"]) == counts
    assert counts[None]


@pytest.mark.asyncio
async def test_a_client_gets_the_answer_of_a_verified_query(start):
    start(verified_queries=[SPENDERS])
    spent = Counter()
    for row in IN_WEEK:
        if row["country"] == "DE" and row["user_id"] is not None:
            spent[row["user_id"]] += row["amount"]
    result = await ask("run_verified_query", CALLS["run_verified_query"])
    assert result.structured_content["rows"] == [
        [user, amount]
        for user, amount in sorted(spent.items(), key=lambda item: (-item[1], item[0]))
    ]


# Arguments.


WRONG = {
    "one is missing": (
        "query_metrics",
        {"metrics": ["event_count"]},
        ["dataset: is required"],
    ),
    "null for one that is needed": (
        "describe_dataset",
        {"dataset": None},
        ["dataset: is required"],
    ),
    "one that doesn't exist": (
        "find_metrics",
        {"search": "sales"},
        ["search: there is no such field", "query, dataset"],
    ),
    "a request in a request": (
        "query_metrics",
        {"request": COUNT},
        ["request: there is no such field", "dataset: is required"],
    ),
    "a field that a filter doesn't have": (
        "query_metrics",
        COUNT | {"filters": [{"column": "platform", "values": ["web"]}]},
        ["filters[0].column: there is no such field", "dimension, op, values"],
    ),
    "an operator that doesn't exist": (
        "query_metrics",
        COUNT
        | {"filters": [{"dimension": "city", "op": "like", "values": ["city_01"]}]},
        ["filters[0].op: use 'eq', 'ne'", "'lte'"],
    ),
    "a grain that doesn't exist": (
        "query_metrics",
        COUNT | {"time": WEEK | {"grain": "fortnight"}},
        ["time.grain: use '5m'", "'month'"],
    ),
    "words for a time": (
        "query_metrics",
        COUNT | {"time": "last week"},
        ["time: write an object with range, grain"],
    ),
    "a word for a number": (
        "query_metrics",
        COUNT | {"limit": "ten"},
        ["limit: ", "integer"],
    ),
    "too small a number": (
        "lookup_values",
        CALLS["lookup_values"] | {"limit": 0},
        ["limit: ", "greater than or equal to 1"],
    ),
    "no metrics": ("query_metrics", COUNT | {"metrics": []}, ["metrics: ", "1 item"]),
    "half a JSON text": (
        "query_metrics",
        COUNT | {"filters": '[{"dimension": '},
        ["filters[0]: write an object with dimension, op, values"],
    ),
    "several at once": (
        "run_verified_query",
        {"dataset": 5, "limit": "x", "query": "big_spenders"},
        [
            "dataset: ",
            "id: is required",
            "limit: ",
            "query: there is no such field here, only dataset, id, parameters",
        ],
    ),
}


@pytest.mark.asyncio
@pytest.mark.parametrize(("tool", "arguments", "words"), WRONG.values(), ids=WRONG)
async def test_wrong_arguments_are_refused_with_what_to_write(
    start, pinot, tool, arguments, words
):
    start()
    result = await ask(tool, arguments)
    content = result.structured_content
    assert not result.is_error
    assert content["verdict"].startswith("REFUSED INVALID_REQUEST.")
    assert content["refusal"]["retry"] == "fix_request"
    assert {item["code"] for item in content["refusal"]["reasons"]} == {
        "INVALID_REQUEST"
    }
    for word in words:
        assert word in text(result)
    assert "pydantic" not in text(result)
    assert pinot.queries == []


WEB = COUNT | {"filters": [{"dimension": "platform", "op": "in", "values": ["web"]}]}
SAME = {
    "null for what is left out": WEB
    | dict.fromkeys(["dimensions", "order_by", "having", "limit", "as_of", "dry_run"]),
    "an empty text for what is left out": WEB
    | dict.fromkeys(["dimensions", "order_by", "having", "limit"], "")
    | dict.fromkeys(["exactness", "as_of", "dry_run"], ""),
    "null in an object": WEB | {"time": WEEK | {"grain": None, "zone": None}},
    "a list as JSON text": WEB | {"filters": json.dumps(WEB["filters"])},
    "an object as JSON text": WEB | {"time": json.dumps(WEEK)},
    "one name for a list": WEB | {"metrics": "event_count"},
    "a number as text": WEB | {"limit": "10"},
    "a filter as an object": WEB | {"filters": {"platform": "web"}},
}


@pytest.mark.asyncio
async def test_other_ways_to_write_a_request_get_the_same_number(start):
    start()
    results = await ask_all(*(("query_metrics", given) for given in SAME.values()))
    web = sum(row["platform"] == "web" for row in IN_WEEK)
    assert {
        name: result.structured_content.get("rows")
        for name, result in zip(SAME, results, strict=True)
    } == {name: [[web]] for name in SAME}


@pytest.mark.asyncio
async def test_an_empty_text_is_no_value_to_look_for(start):
    start()
    plain = CALLS["lookup_values"]
    empty = plain | dict.fromkeys(["values", "search", "time", "limit"], "")
    first, second = await ask_all(("lookup_values", plain), ("lookup_values", empty))
    assert first.structured_content["rows"]
    assert text(second) == text(first)


# Every argument that there is, with a value that isn't its default.
EVERY = {
    "find_metrics": {"query": "revenue by city", "dataset": "events"},
    "describe_dataset": {"dataset": "events"},
    "lookup_values": {
        "dataset": "events",
        "dimension": "country",
        "values": ["DE"],
        "search": "ger",
        "time": WEEK,
        "limit": 7,
    },
    "query_metrics": {
        "dataset": "events",
        "metrics": ["revenue"],
        "dimensions": ["city"],
        "filters": {"country": "DE"},
        "time": WEEK | {"grain": "day"},
        "order_by": "-revenue",
        "having": [{"metric": "revenue", "op": "gt", "value": 1}],
        "limit": 7,
        "exactness": "exact",
        "as_of": "2026-11-02",
        "dry_run": True,
    },
    "run_verified_query": {
        "dataset": "events",
        "id": "big_spenders",
        "parameters": {"country": "DE"},
        "time": WEEK,
        "limit": 7,
        "as_of": "2026-11-02",
        "dry_run": True,
    },
}


@pytest.mark.asyncio
async def test_every_argument_of_a_tool_reaches_the_layer(start, monkeypatch):
    service, found = start(), []

    def note(request):
        found.append(request)
        return server.invalid(["noted"])

    for tool in EVERY:
        monkeypatch.setattr(service, tool, note)
    await ask_all(*EVERY.items())
    kinds = server.semantic.TOOLS
    assert found == [kinds[tool].model_validate(EVERY[tool]) for tool in EVERY]
    # A request writes down what differs from the defaults.
    assert [set(request.model_dump()) for request in found] == [
        set(kinds[tool].model_fields) for tool in TOOLS
    ]


# Failures.

ADDRESS = "https://reader:hunter2@pinot.internal:8099/query/sql"


def refused_by(module, status, **headers):
    """Make the error of an HTTP client for an answer with this status."""
    if module is requests:
        response = requests.Response()
        response.status_code, response._content = status, ADDRESS.encode()
        response.headers.update(headers)
        return requests.HTTPError(f"{status} from {ADDRESS}", response=response)
    request = module.Request("POST", ADDRESS)
    response = module.Response(status, headers=headers, text=ADDRESS, request=request)
    return module.HTTPStatusError(
        f"{status} from {ADDRESS}", request=request, response=response
    )


FAILURES = {
    "a failed sign-in": (401, "PINOT_AUTHENTICATION_REQUIRED", False),
    "no permission": (403, "PINOT_PERMISSION_DENIED", False),
    "too many requests": (429, "PINOT_RATE_LIMITED", True),
    "an error of Pinot": (500, "PINOT_SERVER_ERROR", True),
    "a restart": (503, "PINOT_SERVER_ERROR", True),
}
BROKER = {
    "no connection": (httpx2.ConnectError(ADDRESS), "PINOT_UNAVAILABLE", True),
    "a lost connection": (httpx2.ReadError(ADDRESS), "PINOT_UNAVAILABLE", True),
    "no answer in time": (httpx2.ReadTimeout(ADDRESS), "PINOT_TIMEOUT", True),
    "the older client": (httpx.ConnectError(ADDRESS), "PINOT_UNAVAILABLE", True),
    "a bug": (KeyError(ADDRESS), "PINOT_INTERNAL_ERROR", False),
} | {
    name: (refused_by(httpx2, status), code, retry)
    for name, (status, code, retry) in FAILURES.items()
}
CONTROLLER = {
    "no connection": (requests.ConnectionError(ADDRESS), "PINOT_UNAVAILABLE", True),
    "no answer in time": (requests.Timeout(ADDRESS), "PINOT_TIMEOUT", True),
    "a bug": (RuntimeError(ADDRESS), "PINOT_INTERNAL_ERROR", False),
} | {
    name: (refused_by(requests, status), code, retry)
    for name, (status, code, retry) in FAILURES.items()
}


def check_failure(result, code, retry):
    error = problem(result)
    assert (error["code"], error["retryable"]) == (code, retry)
    assert error["message"]
    assert error["recovery_steps"]
    for secret in ("hunter2", "pinot.internal", "Traceback", "Error("):
        assert secret not in repr(result)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "code", "retry"),
    [
        *(pytest.param(*case, id=name) for name, case in BROKER.items()),
        pytest.param(
            httpx2.RemoteProtocolError(ADDRESS),
            "PINOT_UNAVAILABLE",
            True,
            id="a broker that hangs up",
        ),
    ],
)
async def test_a_failure_of_the_broker_says_whether_to_retry(
    start, pinot, error, code, retry
):
    def fail(sql, payload):
        raise error

    start(verified_queries=[SPENDERS])
    pinot.tamper = fail
    tools = ("query_metrics", "run_verified_query")
    for result in await ask_all(*((tool, CALLS[tool]) for tool in tools)):
        check_failure(result, code, retry)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "code", "retry"), CONTROLLER.values(), ids=CONTROLLER
)
async def test_a_failure_of_the_controller_says_whether_to_retry(
    start, pinot, error, code, retry
):
    start(verified_queries=[SPENDERS])
    pinot.definitions["events"] = error
    tools = ("describe_dataset", "lookup_values", "query_metrics")
    for result in await ask_all(*((tool, CALLS[tool]) for tool in tools)):
        check_failure(result, code, retry)
    assert pinot.queries == []


@pytest.mark.asyncio
async def test_an_unexpected_failure_blames_no_argument(start, pinot):
    start(verified_queries=[SPENDERS])
    pinot.definitions["events"] = RuntimeError(ADDRESS)
    for result in await ask_all(*CALLS.items()):
        [step] = problem(result)["recovery_steps"]
        assert "isn't a mistake in your arguments" in step


@pytest.mark.asyncio
async def test_a_refusal_for_too_many_requests_says_how_long_to_wait(start, pinot):
    start()
    pinot.definitions["events"] = refused_by(requests, 429, **{"Retry-After": "7"})
    error = problem(await ask("query_metrics", COUNT))
    assert error["retry_after_seconds"] == 7


@pytest.mark.asyncio
async def test_definitions_can_be_read_while_pinot_is_away(start, pinot):
    """The words of a model need no Pinot, but a result says what wasn't checked."""

    def fail(sql, payload):
        raise httpx2.ConnectError(ADDRESS)

    start()
    pinot.tamper = fail
    described = await ask("describe_dataset", CALLS["describe_dataset"])
    assert described.structured_content["status"] == "complete"
    assert "complete isn't known" in text(described)
    pinot.definitions["events"] = requests.ConnectionError(ADDRESS)
    start()
    found = await ask("find_metrics", {"query": "sales"})
    assert "revenue" in text(found)
    assert "controller" in " ".join(found.structured_content["notices"])
    assert "hunter2" not in repr(found) + repr(described)


# Who may use the tools, and on which tables.


@pytest.fixture
def locked(pinot, monkeypatch):
    """Import the server a second time, as it is with a token for a static client."""

    def load(scopes):
        monkeypatch.setattr("mcp_pinot.config.load_dotenv", lambda **more: None)
        environment = {
            "AUTH_PROVIDER": "static",
            "MCP_STATIC_TOKEN": "a-token-for-tests",
            "MCP_STATIC_SCOPES": scopes,
        }
        name = "mcp_pinot.server_with_a_token"
        spec = importlib.util.spec_from_file_location(name, server.__file__)
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, name, module)
        with patch.dict(os.environ, environment, clear=True):
            spec.loader.exec_module(module)
        model = events_model(verified_queries=[SPENDERS])
        module._serve_semantic_models(serve(pinot, model))
        return module.mcp

    return load


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("scopes", "allowed"), [("pinot:read", True), ("pinot:write", False)]
)
async def test_the_tools_need_the_scope_that_reads_need(locked, scopes, allowed):
    app = locked(scopes).http_app(path="/mcp", stateless_http=True, json_response=True)
    headers = {
        "Accept": "application/json, text/event-stream",
        "MCP-Protocol-Version": "2025-06-18",
    }
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://127.0.0.1:8080",
            headers=headers,
        ) as client,
    ):

        async def post(method, **params):
            body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
            return await client.post("/mcp", json=body)

        assert (await post("tools/list")).status_code == 401
        client.headers["Authorization"] = "Bearer a-token-for-tests"
        tools = (await post("tools/list")).json()["result"]["tools"]
        names = {tool["name"]: tool["description"] for tool in tools}
        assert ("read_query" in names) == allowed
        assert names.keys() & TOOLS.keys() == (TOOLS.keys() if allowed else set())
        if allowed:
            assert names["read_query"].startswith("events has checked metrics")
        for name, arguments in CALLS.items():
            answer = await post("tools/call", name=name, arguments=arguments)
            result = answer.json()["result"]
            if allowed:
                assert result["structuredContent"]["status"] == "complete"
            else:
                assert result["isError"]
                assert result["content"][0]["text"] == f"Unknown tool: '{name}'"


def test_with_sign_in_the_instructions_name_no_table(locked):
    """Callers without the scope for reads see them, too."""
    instructions = locked("pinot:write").instructions
    assert "start with find_metrics" in instructions
    assert "events" not in instructions


@pytest.mark.asyncio
async def test_a_dataset_outside_of_the_table_filter_isnt_there(start, pinot):
    start(verified_queries=[SPENDERS])
    pinot.hidden.add("events")
    made_up = ((tool, given | {"dataset": "made_up"}) for tool, given in CALLS.items())
    results = await ask_all(*CALLS.items())
    for result, other in zip(results, await ask_all(*made_up), strict=True):
        verdict = result.structured_content["verdict"]
        assert verdict.startswith("REFUSED NOT_FOUND_OR_NOT_PERMITTED.")
        assert text(result) == text(other).replace("made_up", "events")
    assert pinot.queries == []


@pytest.mark.asyncio
async def test_only_datasets_of_the_table_filter_are_found(start, pinot):
    start(events_model(), model_of("clicks", id="clicks"))
    pinot.definitions["clicks"] = events_table("clicks")
    pinot.hidden.add("events")
    found, refused = await ask_all(
        ("find_metrics", {}), ("describe_dataset", {"dataset": "events"})
    )
    assert [item["id"] for item in found.structured_content["datasets"]] == ["clicks"]
    assert "There are: clicks." in text(refused)


# The checks of read_query.

SINCE = ms("2026-11-01")


def write(sql, where=""):
    """Fill in the usual conditions and times of some SQL."""
    return sql.replace("{where}", where).format(
        ok=f"ts >= {SINCE} AND is_bot = false",
        since=f"ts >= {SINCE}",
        start=START,
        week=SINCE,
        seconds=SINCE // 1000,
        day=SINCE // DAY,
        end=END,
    )


@pytest.fixture
def sent(pinot, monkeypatch):
    """Let read_query ask the stand-in, and list the SQL that gets there."""
    statements = []

    def run(query, max_rows, **_):
        statements.append(query)
        answer = pinot.run_generated_query(
            f"{query} LIMIT {max_rows}",
            table="events",
            options=[],
            timeout_ms=1000,
            request_id="read",
        )
        rows = [dict(zip(answer.columns, row, strict=True)) for row in answer.rows]
        return QueryExecutionResult(columns=answer.columns, rows=rows)

    client = SimpleNamespace(execute_query_with_metadata=run)
    monkeypatch.setattr(server, "pinot_client", client)
    return statements


NAIVE = "SELECT AVG(duration_ms) AS mean FROM events"


@pytest.mark.asyncio
async def test_all_sql_runs_unless_the_model_asks_for_checks(start, sent):
    start()
    result = await ask("read_query", {"query": NAIVE})
    assert not result.is_error
    assert sent == [NAIVE]


@pytest.mark.asyncio
async def test_check_sends_sql_back_with_what_to_change(start, sent):
    start(policy=CHECK)
    error = problem(await ask("read_query", {"query": NAIVE}))
    assert error["code"] == "SEMANTIC_MODEL_MISMATCH"
    assert (error["category"], error["retryable"]) == ("permanent", False)
    value, time, bots, other = error["recovery_steps"]
    assert 'Add the condition "duration_ms" IS NOT NULL.' in value
    assert 'Add "ts" >= a number of milliseconds since 1970' in time
    assert 'Bots are left out. Add the condition "is_bot" = false' in bots
    assert other == (
        "Or use query_metrics with dataset events, if one of its metrics is what the "
        "user means."
    )
    assert sent == []


def mean(values):
    known = [value for value in values if value is not None]
    return sum(known) / len(known)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("call", "truth"),
    [
        ("COUNT(*)", len),
        ("SUM(amount)", lambda rows: sum(row["amount"] for row in rows)),
        ("AVG(duration_ms)", lambda rows: mean(row["duration_ms"] for row in rows)),
        (
            "COUNT(DISTINCT user_id)",
            lambda rows: len({row["user_id"] for row in rows} - {None}),
        ),
        ("AVG(score)", lambda rows: mean(row["score"] for row in rows)),
    ],
)
async def test_whoever_follows_the_advice_gets_the_right_number(
    start, sent, call, truth
):
    start(policy=CHECK)
    sql = write("SELECT {where} AS number FROM events WHERE ts < {end}", call)
    steps = problem(await ask("read_query", {"query": sql}))["recovery_steps"]
    advice = [re.search(r"Add the condition (.+)\.$", step) for step in steps]
    sql = " AND ".join([sql, write('"ts" >= {week}'), *(a[1] for a in advice if a)])
    result = await ask("read_query", {"query": sql})
    assert not result.is_error
    [row] = result.structured_content["rows"]
    rows = [row for row in PEOPLE if row["ts"] >= SINCE]
    assert row["number"] == pytest.approx(truth(rows))


@pytest.mark.asyncio
async def test_refuse_names_the_tools_to_use_instead(start, sent):
    start(policy=REFUSE)
    right = write("SELECT SUM(amount) FROM events WHERE {ok}")
    error = problem(await ask("read_query", {"query": right}))
    assert error["code"] == "SEMANTIC_MODEL_MISMATCH"
    assert not error["retryable"]
    assert "events isn't open to SQL" in error["recovery_steps"][0]
    assert "find_metrics" in error["recovery_steps"][1]
    assert "query_metrics with dataset events" in error["recovery_steps"][1]
    assert "tell the user that it isn't defined here" in error["recovery_steps"][2]
    assert sent == []
    other = "SELECT SUM(amount) FROM events_OFFLINE_2025"
    await ask("read_query", {"query": other})
    assert sent == [other]


UNREADABLE = {
    "no SQL": "SELEC",
    "no condition": "SELECT SUM(amount) FROM events WHERE",
    "two statements": "SELECT 1; SELECT SUM(amount) FROM events",
    "not a SELECT": "DROP TABLE events",
    "a plan": "EXPLAIN PLAN FOR SELECT SUM(amount) FROM events",
    "backticks": "SELECT SUM(amount) FROM `events`",
    "an open quote": "SELECT SUM(amount) FROM events WHERE city = 'a",
    "no number of rows": "SELECT SUM(amount) FROM events LIMIT ALL",
    "a union outside": "SELECT 1 FROM clicks UNION SELECT SUM(amount) FROM events",
    "options": "SELECT SUM(amount) FROM events OPTION(timeoutMs=1)",
}


@pytest.mark.asyncio
@pytest.mark.parametrize("sql", UNREADABLE.values(), ids=UNREADABLE)
async def test_sql_that_cant_be_read_gets_its_own_error(
    start, broker, monkeypatch, sql
):
    """The checks leave it to read_query, which doesn't send it to Pinot either."""
    monkeypatch.setattr(server, "pinot_client", a_client())
    for policy in (CHECK, REFUSE):
        start(policy=policy)
        error = problem(await ask("read_query", {"query": sql}))
        assert error["code"] == "INVALID_INPUT"
    assert broker.asked == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "sql",
    [
        pytest.param(
            "SELECT SUM(amount) FROM events WHERE ts >= 1e400 AND is_bot = false",
            id="a number without end",
        ),
        pytest.param(
            "SELECT SUM(amount) FROM events WHERE {ok} AND (user_id = 0{more})",
            id="a long list of conditions",
        ),
        pytest.param(
            "SELECT SUM(amount" + " + amount" * 1000 + ") FROM events WHERE {ok}",
            id="a long sum",
        ),
    ],
)
async def test_unusual_sql_runs_or_gets_a_reason(start, monkeypatch, sql):
    def run(**_):
        return QueryExecutionResult(columns=["n"], rows=[{"n": 1}])

    client = SimpleNamespace(execute_query_with_metadata=run)
    monkeypatch.setattr(server, "pinot_client", client)
    start(policy=CHECK)
    more = "".join(f" OR user_id = {number}" for number in range(1, 1000))
    result = await ask("read_query", {"query": write(sql.replace("{more}", more))})
    assert not result.is_error or problem(result)["code"] == "SEMANTIC_MODEL_MISMATCH"


@pytest.mark.asyncio
async def test_sql_runs_if_the_check_fails(start, sent, monkeypatch, caplog):
    def fail(*_):
        raise RecursionError("maximum recursion depth exceeded")

    start(policy=CHECK)
    monkeypatch.setattr(semantic_service, "mistakes", fail)
    assert not (await ask("read_query", {"query": NAIVE})).is_error
    assert sent == [NAIVE]
    [record] = [item for item in caplog.records if item.name == "mcp-pinot.semantic"]
    assert record.levelname == "ERROR"
    assert record.exc_info[0] is RecursionError


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("setting", "option", "comes_back"),
    [
        (False, None, True),
        (True, None, False),
        (True, False, True),
        (False, True, False),
    ],
)
async def test_sql_is_judged_for_the_engine_that_runs_it(
    start, sent, monkeypatch, setting, option, comes_back
):
    """Only the single-stage engine ignores a FILTER that no output has."""
    monkeypatch.setattr(server.pinot_config, "use_msqe", setting)
    start(policy=CHECK)
    busy = (
        "SELECT platform FROM events WHERE {ok} GROUP BY platform "
        "HAVING COUNT(*) FILTER (WHERE level > 0) > 9"
    )
    query = {"query": write(busy)}
    if option is not None:
        query["query_options"] = {"use_multi_stage_engine": option}
    result = await ask("read_query", query)
    assert result.is_error == comes_back
    assert bool(sent) != comes_back


# The checks themselves.

KINDS = {
    "value": "without a value",
    "null": "0 or an empty text of the NULL",
    "ignored": "ignores a FILTER",
    "range": "start of the time range",
    "filter": "Bots are left out",
}
WITHOUT = "platform = 'web'"
LONG_DEFAULT = '"user_id" <> -9223372036854775808'


@pytest.fixture(scope="module")
def checked(store):
    return serve(store, events_model(policy=CHECK))


@pytest.fixture(scope="module")
def closed(store):
    return serve(store, events_model(policy=REFUSE))


@pytest.fixture(scope="module")
def plain():
    """Serve a table without null vectors, which only stores a default."""
    model = events_model(policy=CHECK)
    for measure in model["measures"]:
        if measure.get("column") == "duration_ms":
            measure["missing"] = "skip"
    return serve(events_pinot(nulls=False), model)


def kinds(service, sql, where="", is_multi_stage=False):
    """List which kinds of mistakes the checks find in some SQL."""
    found = service.objections(write(sql, where), is_multi_stage)
    named = [kind for kind, words in KINDS.items() if words in " ".join(found)]
    assert bool(found) == bool(named)
    return named


FORMS = {
    "plain": "SELECT SUM(amount) FROM events WHERE {where}",
    "quoted": 'SELECT SUM("amount") FROM "events" WHERE {where}',
    "in another case": "select Sum(Amount) from EVENTS where {where}",
    "an alias": "SELECT SUM(e.amount) FROM events AS e WHERE {where}",
    "a database": "SELECT SUM(amount) FROM default.events WHERE {where}",
    "a quoted database": 'SELECT SUM(amount) FROM "default"."events" WHERE {where}',
    "the offline part": "SELECT SUM(amount) FROM events_OFFLINE WHERE {where}",
    "the streamed part": 'SELECT SUM(amount) FROM "events_REALTIME" WHERE {where}',
    "groups": "SELECT city, SUM(amount) FROM events WHERE {where} GROUP BY city",
    "only HAVING": (
        "SELECT city FROM events WHERE {where} GROUP BY city HAVING SUM(amount) > 5"
    ),
    "only ORDER BY": (
        "SELECT city FROM events WHERE {where} GROUP BY city ORDER BY SUM(amount) DESC"
    ),
    "a condition in an aggregate": (
        "SELECT SUM(amount) FILTER (WHERE city = 'city_01') FROM events WHERE {where}"
    ),
    "a CASE": (
        "SELECT SUM(CASE WHEN city = 'city_01' THEN 1 ELSE 0 END) FROM events "
        "WHERE {where}"
    ),
    "a calculation": "SELECT 100.0 * SUM(amount) / COUNT(*) FROM events WHERE {where}",
    "a window": (
        "SELECT city, SUM(amount) OVER (PARTITION BY city) FROM events WHERE {where}"
    ),
    "a CTE": (
        "WITH sums AS (SELECT SUM(amount) AS total FROM events WHERE {where}) "
        "SELECT total FROM sums"
    ),
    "a subquery": (
        "SELECT MAX(total) FROM (SELECT city, SUM(amount) AS total FROM events "
        "WHERE {where} GROUP BY city) t"
    ),
    "a subquery in a condition": (
        "SELECT name FROM users WHERE id IN (SELECT user_id FROM events "
        "WHERE {where} GROUP BY user_id HAVING SUM(amount) > 5)"
    ),
    "a union": (
        "SELECT total FROM (SELECT SUM(price) AS total FROM orders UNION ALL "
        "SELECT SUM(amount) AS total FROM events WHERE {where}) t"
    ),
    "a join": (
        "SELECT SUM(e.amount) FROM users u JOIN events e ON e.user_id = u.id "
        "WHERE {where}"
    ),
    "a join with commas": (
        "SELECT SUM(e.amount) FROM users u, events e WHERE e.user_id = u.id AND {where}"
    ),
    "a join in parentheses": (
        "SELECT SUM(e.amount) FROM (users u JOIN events e ON e.user_id = u.id) "
        "WHERE {where}"
    ),
    "joins in more parentheses": (
        "SELECT SUM(e.amount) FROM ((users u JOIN events e ON e.user_id = u.id) "
        "JOIN orders o ON o.user_id = u.id) WHERE {where}"
    ),
    "comments": "SELECT SUM(amount) -- all\nFROM /* the */ events WHERE {where}",
    "a semicolon": "SELECT SUM(amount) FROM events WHERE {where};",
    "a page": "SELECT SUM(amount) FROM events WHERE {where} LIMIT 10 OFFSET 5",
}


@pytest.mark.parametrize("sql", FORMS.values(), ids=FORMS)
def test_sql_is_checked_however_it_is_written(checked, closed, sql):
    assert kinds(checked, sql, "{ok}") == []
    assert kinds(checked, sql, WITHOUT) == ["range", "filter"]
    assert "events isn't open" in closed.objections(write(sql, "{ok}"))[0]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT LOOKUP('events', 'city', 'user_id', id) FROM users",
        "SELECT COUNT(*) FROM users WHERE "
        "IN_SUBQUERY(id, 'SELECT ID_SET(user_id) FROM events') = 1",
    ],
)
def test_a_closed_table_is_not_open_to_functions(checked, closed, sql):
    assert "events isn't open" in closed.objections(sql)[0]
    assert checked.objections(sql) == []


OTHERS = {
    "another table": "SELECT SUM(amount) FROM clicks",
    "a longer name": "SELECT SUM(amount) FROM events_archive",
    "the name as an alias": "SELECT SUM(amount) FROM clicks AS events",
    "the name as a column": "SELECT events, COUNT(*) FROM clicks GROUP BY events",
    "the name in a text": "SELECT COUNT(*) FROM clicks WHERE page = 'FROM events'",
    "the name in a comment": "SELECT COUNT(*) FROM clicks -- not FROM events",
}


@pytest.mark.parametrize(
    "sql",
    [
        *(pytest.param(sql, id=name) for name, sql in OTHERS.items()),
        pytest.param(
            "WITH events AS (SELECT * FROM clicks) SELECT SUM(amount) FROM events",
            id="the name as a CTE",
        ),
        pytest.param(
            "SELECT SUM(amount) FROM archive.events", id="the name in another database"
        ),
        "SELECT LOOKUP('users', 'events', 'user_id', id) FROM clicks",
        "SELECT LOOKUP(table_name, 'events', 'user_id', id) FROM clicks",
    ],
)
def test_sql_on_other_tables_is_left_alone(checked, closed, sql):
    assert checked.objections(sql) == closed.objections(sql) == []


@pytest.mark.parametrize(
    "name",
    [
        '"shop.events"',
        "shop.events",
        '"shop"."events"',
    ],
)
def test_a_table_of_a_database_is_checked(name):
    pinot = FakePinot(definitions={"shop.events": events_table("shop.events")})
    service = serve(pinot, model_of("shop.events", policy=CHECK))
    sql = "SELECT SUM(amount) FROM {where}"
    assert kinds(service, sql, name) == ["range", "filter"]


@pytest.mark.parametrize("table", ["events", "shop.events"])
@pytest.mark.parametrize(
    ("name", "is_it"),
    [
        ("events", True),
        ("shop.events", True),
        ('Shop."EVENTS"', True),
        ('"shop.events_OFFLINE"', True),
        ("market.events", False),
        ("shop.clicks", False),
    ],
)
def test_a_table_has_two_names_on_a_server_with_a_database(table, name, is_it):
    pinot = FakePinot(definitions={table: events_table(table)}, database="shop")
    checked, closed = (
        serve(pinot, model_of(table, policy=rule)) for rule in (CHECK, REFUSE)
    )
    sql = "SELECT SUM(amount) FROM {where}"
    assert kinds(checked, sql, name) == (["range", "filter"] if is_it else [])
    assert bool(closed.objections(write(sql, name))) == is_it


def test_sql_is_read_once_and_only_if_it_can_be_about_a_model(pinot, monkeypatch):
    read = []

    def parse(sql):
        read.append(sql)
        return guard.parse(sql)

    monkeypatch.setattr(semantic_service, "parse", parse)
    rules = {"first": CHECK, "second": CHECK, "third": {}}
    service = serve(pinot, *(events_model(id=id, policy=rules[id]) for id in rules))
    assert service.objections("SELECT COUNT(*) FROM clicks") == []
    assert read == []
    assert service.objections("SELECT SUM(amount) FROM EVENTS") != []
    assert len(read) == 1


def doubled(steps, form):
    """Write a WITH in which every query reads the one before twice."""
    queries = ["q0 AS (SELECT * FROM events)"]
    queries += [
        f"q{step} AS ({form.format(before=f'q{step - 1}')})"
        for step in range(1, steps + 1)
    ]
    return f"WITH {', '.join(queries)} SELECT SUM(amount) FROM q{steps}"  # noqa: S608


@pytest.mark.parametrize(
    "form",
    [
        "SELECT * FROM {before} UNION ALL SELECT * FROM {before}",
        "SELECT a.* FROM {before} a JOIN {before} b ON a.user_id = b.user_id",
    ],
    ids=["a union", "a join"],
)
def test_sql_that_takes_too_long_to_follow_only_runs_on_an_open_table(
    checked, closed, form
):
    """The rows can take 4,096 ways through 12 such queries."""
    assert kinds(checked, doubled(3, form)) == ["range", "filter"]
    assert kinds(checked, doubled(12, form)) == []
    assert "events isn't open" in closed.objections(doubled(12, form))[0]


STARTS = {
    ">=": "ts >= {week}",
    ">": "ts > {week}",
    "=": "ts = {week}",
    "BETWEEN": "ts BETWEEN {week} AND {end}",
    "IN": "ts IN ({week}, {end})",
    "the value first": "{week} <= ts",
    "the value first, without it": "{week} < ts",
    "both ends": "ts < {end} AND ts >= {week}",
    "parentheses": "((ts) >= ({week}) AND (platform = 'web'))",
    "a quoted name": '"TS" >= {week}',
    "a name with its table": "events.ts >= {week}",
    "a decimal number": "ts >= {week}.0",
    "a number as text": "ts >= '{week}'",
    "a cast": "ts >= CAST('{week}' AS LONG)",
    "ago": "ts >= ago('P7D')",
    "now": "ts >= now() - 604800000",
    "a date": "ts >= FROMDATETIME('2026-11-01', 'yyyy-MM-dd')",
    "a number of units": "ts >= TIMESTAMPADD(DAY, -7, now())",
}


@pytest.mark.parametrize(
    "condition",
    [
        *(pytest.param(item, id=name) for name, item in STARTS.items()),
        pytest.param(
            "((ts >= {start} AND ts < {start} + 5) OR (ts >= {week} AND ts < {end}))",
            id="either of two ranges",
        ),
        pytest.param("NOT ts < {week}", id="not before"),
        pytest.param("{week} = ts", id="equal, with the value first"),
        pytest.param(
            "ts >= (SELECT MAX(ts) - 604800000 FROM events)", id="by the newest row"
        ),
        pytest.param("DATETRUNC('DAY', ts) >= {week}", id="of its day"),
        pytest.param("TODATETIME(ts, 'yyyy-MM-dd') >= '2026-11-01'", id="as a text"),
        pytest.param("CAST(ts AS LONG) >= {week}", id="of a cast"),
        pytest.param("TIMESTAMPDIFF(DAY, ts, now()) <= 7", id="by its age"),
        pytest.param("EXTRACT(YEAR FROM ts) = 2026", id="by its year"),
    ],
)
def test_a_start_of_the_time_range_is_seen(checked, condition):
    sql = "SELECT SUM(amount) FROM events WHERE {where} AND is_bot = false"
    assert kinds(checked, sql, condition) == []


@pytest.mark.parametrize(
    "sql",
    [
        pytest.param(
            "SELECT SUM(amount) FROM (SELECT * FROM events) t WHERE {ok}",
            id="outside of a subquery",
        ),
        pytest.param(
            "WITH every AS (SELECT * FROM events) SELECT SUM(amount) FROM every "
            "WHERE {ok}",
            id="outside of a CTE",
        ),
        pytest.param(
            "SELECT SUM(e.amount) FROM users u JOIN events e "
            "ON e.user_id = u.id AND {ok}",
            id="in the condition of a join",
        ),
        pytest.param(
            "SELECT SUM(e.amount) FROM (users u JOIN events e "
            "ON e.user_id = u.id AND {ok})",
            id="in the condition of a join in parentheses",
        ),
    ],
)
def test_a_time_range_is_seen_wherever_it_is(checked, sql):
    assert kinds(checked, sql) == []


@pytest.mark.parametrize(
    ("join", "expected"),
    [
        ("events e LEFT JOIN users u ON e.user_id = u.id AND {ok}", ["range"]),
        ("users u RIGHT JOIN events e ON e.user_id = u.id AND {ok}", ["range"]),
        ("events e FULL JOIN users u ON e.user_id = u.id AND {ok}", ["range"]),
        ("users u LEFT JOIN events e ON e.user_id = u.id AND {ok}", []),
        ("events e RIGHT JOIN users u ON e.user_id = u.id AND {ok}", []),
    ],
)
def test_an_outer_join_keeps_the_rows_that_do_not_meet_its_condition(
    checked, join, expected
):
    sql = "SELECT SUM(e.amount) FROM {where}"
    assert kinds(checked, sql, join, is_multi_stage=True) == expected


NO_STARTS = {
    "nothing": (WITHOUT, 'Add "ts" >='),
    "only an end": ("ts < {week}", 'Add "ts" >='),
    "only an end, with the value first": ("{week} > ts", 'Add "ts" >='),
    "all but one time": ("ts <> {week}", 'Add "ts" >='),
    "one side of an OR": ("(ts >= {week} OR city = 'a')", 'Add "ts" >='),
    "NOT": ("NOT ts >= {week}", 'Add "ts" >='),
    "BETWEEN zero and an end": ("ts BETWEEN 0 AND {end}", "1970-01-01"),
    "NOT BETWEEN": ("ts NOT BETWEEN {week} AND {end}", 'Add "ts" >='),
    "NOT IN": ("ts NOT IN ({week})", 'Add "ts" >='),
    "IS NOT NULL": ("ts IS NOT NULL", 'Add "ts" >='),
    "another column": ("ts >= user_id", 'Add "ts" >='),
    "another column in a function": (
        "ts >= TIMESTAMPADD(DAY, -7, stamp)",
        'Add "ts" >=',
    ),
    "a column that isn't the time": ("day >= {day}", 'Add "ts" >='),
    "only in a text": ("city = 'ts >= {week}'", 'Add "ts" >='),
    "only in a comment": (WITHOUT + " /* AND ts >= {week} */", 'Add "ts" >='),
    "seconds": ("ts >= {seconds}", "1970-01-21"),
    "seconds in a product": ("ts >= 20000 * 24 * 3600", "1970-01-21"),
    "seconds in a difference": ("ts >= {seconds} - 7 * 86400", "1970-01-21"),
    "zero": ("ts >= 0", "1970-01-01"),
    "microseconds": ("ts >= {week}000", "milliseconds since 1970"),
}


@pytest.mark.parametrize(("condition", "words"), NO_STARTS.values(), ids=NO_STARTS)
def test_a_missing_start_of_the_time_range_is_found(checked, condition, words):
    sql = "SELECT SUM(amount) FROM events WHERE {where} AND is_bot = false"
    assert kinds(checked, sql, condition) == ["range"]
    assert words in checked.objections(write(sql, condition))[0]


COLUMNS = {
    "seconds": ("seconds >= {seconds}", ""),
    "seconds from now": ("seconds >= now() / 1000 - 604800", ""),
    "milliseconds for seconds": ("seconds >= {week}", "seconds counts seconds"),
    "ago for seconds": ("seconds >= ago('P7D')", "ago gives milliseconds"),
    "now for seconds": ("seconds >= NOW()", "NOW gives milliseconds"),
    "a date for seconds": (
        "seconds >= from_date_time('2026-11-01', 'yyyy-MM-dd')",
        "from_date_time gives milliseconds",
    ),
    "no start in seconds": ("seconds < {seconds}", "a number of seconds since 1970."),
    "days": ("day >= {day}", ""),
    "one day": ("day = {day}", ""),
    "milliseconds for days": ("day >= {week}", "day counts days"),
    "a written date for days": ("day >= 20261101", "day counts days"),
    "a date for days": (
        "day >= FROMDATETIME('2026-11-01', 'yyyy-MM-dd')",
        "FROMDATETIME gives milliseconds",
    ),
    "a TIMESTAMP": ("stamp >= {week}", ""),
    "a TIMESTAMP as text": ("stamp >= '2026-11-01 00:00:00'", ""),
    "seconds for a TIMESTAMP": ("stamp >= {seconds}", "1970-01-21"),
}


@pytest.mark.parametrize(("condition", "words"), COLUMNS.values(), ids=COLUMNS)
def test_the_unit_of_the_time_column_counts(store, condition, words):
    model = events_model(policy=CHECK)
    time = {"column": condition.split()[0], "zone": "UTC"}
    model["dataset"] |= {"time": time}
    sql = "SELECT SUM(amount) FROM events WHERE {where} AND is_bot = false"
    found = serve(store, model).objections(write(sql, condition))
    assert words in " ".join(found)
    assert bool(found) == bool(words)


BUCKETS = [{"column": "ts_hour", "grain": "hour"}, {"column": "day", "grain": "day"}]


@pytest.mark.parametrize(
    ("condition", "words"),
    [
        ("ts_hour >= {week}", ""),
        ("day >= {day}", ""),
        ("day >= {week}", "day counts days"),
        ("ts_hour >= {seconds}", "ts_hour counts milliseconds"),
        ("day >= {week} AND ts >= {week}", ""),
    ],
)
def test_a_start_can_be_on_a_bucket_column(store, condition, words):
    model = events_model(policy=CHECK)
    model["dataset"]["time"] = {"column": "ts", "bucket_columns": BUCKETS}
    sql = "SELECT SUM(amount) FROM events WHERE {where} AND is_bot = false"
    found = serve(store, model).objections(write(sql, condition))
    assert words in " ".join(found)
    assert bool(found) == bool(words)


@pytest.mark.parametrize(
    ("dataset", "expected"),
    [
        ({"time": {"column": "ts", "range_required": False}}, ["filter"]),
        ({"time": None}, ["filter"]),
        ({"default_filters": []}, ["range"]),
        ({"time": None, "default_filters": []}, []),
    ],
    ids=["a free range", "no time", "no filters", "neither"],
)
def test_only_what_the_model_asks_for_is_checked(store, dataset, expected):
    model = events_model(policy=CHECK)
    model["dataset"] |= dataset
    assert kinds(serve(store, model), "SELECT SUM(amount) FROM events") == expected


@pytest.mark.parametrize(
    ("condition", "expected"),
    [
        ("is_bot = false", []),
        ("NOT is_bot", []),
        ("is_bot IN (false)", []),
        ("events.is_bot = false", []),
        ('"IS_BOT" <> true', []),
        ("is_bot IS FALSE", []),
        ("is_bot = 'false'", []),
        # Whoever asks for the bots means them.
        ("is_bot = true", []),
        (WITHOUT, ["filter"]),
        ("city = 'is_bot = false'", ["filter"]),
    ],
)
def test_a_default_filter_can_be_written_in_many_ways(checked, condition, expected):
    sql = "SELECT SUM(amount) FROM events WHERE {since} AND {where}"
    assert kinds(checked, sql, condition) == expected


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT is_bot, SUM(amount) FROM events WHERE {since} GROUP BY is_bot",
        "SELECT is_bot, city FROM (SELECT is_bot, city, level, MAX(level) OVER "
        "(PARTITION BY city) AS most FROM events WHERE {since}) t WHERE level = most",
        "SELECT SUM(CASE WHEN is_bot THEN 1 ELSE 0 END) FROM events WHERE {since}",
        "SELECT COUNT(*) FILTER (WHERE is_bot = false) FROM events WHERE {since}",
        "SELECT COUNT(*) FROM (SELECT is_bot AS b FROM events WHERE {since}) t "
        "WHERE NOT b",
        "SELECT b, COUNT(*) FROM (SELECT is_bot AS b FROM events WHERE {since}) t "
        "GROUP BY b",
        "SELECT MAX(n) FROM (SELECT is_bot, COUNT(*) AS n FROM events WHERE {since} "
        "GROUP BY 1) t",
    ],
)
def test_a_default_filter_can_be_applied_later(checked, sql):
    assert kinds(checked, sql) == []


def test_only_the_missing_default_filter_is_named(store):
    model = events_model(policy=CHECK)
    web = {"id": "web", "dimension": "platform", "values": ["web"], "text": "Web only."}
    filters = [*model["dataset"]["default_filters"], web]
    model["dataset"] |= {"default_filters": filters}
    service = serve(store, model)
    sql = "SELECT SUM(amount) FROM events WHERE {ok}"
    [found, _] = service.objections(write(sql))
    assert found.startswith("This dataset always applies: Web only.")
    assert found.endswith("Add the condition \"platform\" = 'web'.")
    assert service.objections(write(sql + " AND platform = 'web'")) == []


HAS_DURATION = '"duration_ms" IS NOT NULL'
MARK = f'{HAS_DURATION} AS "has_duration_ms"'
HAS_LEVEL, NO_LEVEL = '"level" <> -2147483648', '"level" = -2147483648'
HAS_SCORE = "\"score\" <> CAST('-Infinity' AS DOUBLE)"
NO_SCORE = HAS_SCORE.replace("<>", "=")
TAKES = {
    "AVG(duration_ms)": HAS_DURATION,
    "MIN(duration_ms)": HAS_DURATION,
    # Zero can be the largest, if all others are below it.
    "MAX(duration_ms)": HAS_DURATION,
    "COUNT(duration_ms)": HAS_DURATION,
    "avg(Duration_MS)": HAS_DURATION,
    "PERCENTILE(duration_ms, 95)": HAS_DURATION,
    "PERCENTILETDIGEST(duration_ms, 95)": HAS_DURATION,
    "percentile_tdigest(duration_ms, 95)": HAS_DURATION,
    "AVG(duration_ms / 1000.0)": HAS_DURATION,
    "AVG(CAST(duration_ms AS DOUBLE))": HAS_DURATION,
    "ROUND(AVG(duration_ms), 1)": HAS_DURATION,
    # A zero does change these sums.
    "SUM(duration_ms + 5)": HAS_DURATION,
    "SUM(amount * (duration_ms + 1))": HAS_DURATION,
    "SUM(amount / duration_ms)": HAS_DURATION,
    "COUNT(DISTINCT user_id)": LONG_DEFAULT,
    "MIN(user_id)": LONG_DEFAULT,
    "DISTINCTCOUNT(user_id)": LONG_DEFAULT,
    "DISTINCTCOUNTHLL(user_id)": LONG_DEFAULT,
    "MODE(user_id)": LONG_DEFAULT,
    "STDDEV_POP(duration_ms)": HAS_DURATION,
    # No measure uses these columns.
    "AVG(level)": HAS_LEVEL,
    "COUNT(DISTINCT country)": "\"country\" <> 'null'",
    "MIN(score)": HAS_SCORE,
}


@pytest.mark.parametrize(("call", "rule"), TAKES.items(), ids=TAKES)
def test_an_aggregate_that_takes_a_default_is_found(checked, call, rule):
    sql = write("SELECT {where} FROM events WHERE {ok}", call)
    [found, _] = checked.objections(sql)
    assert KINDS["value"] in found
    assert found.endswith(f"Add the condition {rule}.")
    assert checked.objections(f"{sql} AND {rule}") == []


@pytest.mark.parametrize(
    ("call", "columns"),
    [
        ("COVAR_POP(level, user_id)", ["level", "user_id"]),
        ("COVAR_SAMP(user_id, level)", ["user_id", "level"]),
        ("COVAR_POP(level, user_id) FILTER (WHERE level > 0)", ["user_id"]),
        ("FIRSTWITHTIME(level, stamp, 'INT')", ["level", "stamp"]),
        # A row without a time is never the last one.
        ("LASTWITHTIME(level, stamp, 'INT')", ["level"]),
        ("LASTWITHTIME(amount, ts, 'LONG')", ["amount"]),
        # What is shown here belongs to the row with the least value of the others.
        ("EXPRMIN(level, user_id)", ["user_id"]),
        ("EXPRMAX(level, user_id)", []),
        ("PERCENTILE(level, 5)", ["level"]),
    ],
)
def test_each_argument_that_is_a_value_counts(checked, call, columns):
    found = checked.objections(write("SELECT {where} FROM events WHERE {ok}", call))
    name = call.partition("(")[0].replace("_", "")
    assert [step.partition(" ")[0] for step in found[:-1]] == [
        f"{name}({column})" for column in columns
    ]


@pytest.mark.parametrize(
    ("sql", "advice"),
    [
        (
            "SELECT AVG(level) OVER (), COUNT(*) OVER () FROM events WHERE {ok}",
            f"Add the condition {HAS_LEVEL}, and compute the other numbers in a "
            "SELECT of their own, because they would lose these rows, too.",
        ),
        (
            "SELECT COUNT(*) FROM users u JOIN events e ON e.user_id = u.id "
            "AND e.level < 5 WHERE {ok}",
            f"Add the condition e.{HAS_LEVEL} to that JOIN.",
        ),
        (
            "SELECT SUM(e.amount) FROM users u LEFT JOIN events e ON e.user_id = u.id "
            "AND e.duration_ms < 5 AND {ok}",
            f"Add the condition e.{HAS_DURATION} to that JOIN.",
        ),
        (
            "SELECT AVG(e.duration_ms) FROM users u LEFT JOIN events e "
            "ON e.user_id = u.id AND {ok}",
            f'Add FILTER (WHERE e."has_duration_ms") to it. Compute {MARK} in a '
            "subquery that reads the table, because Pinot can't tell these rows apart "
            "here.",
        ),
        (
            "SELECT duration_ms, COUNT(*) FROM events WHERE {ok} GROUP BY duration_ms "
            "HAVING duration_ms < 5",
            f"Add the condition {HAS_DURATION} to WHERE.",
        ),
        (
            "SELECT city FROM events WHERE {ok} GROUP BY city "
            "HAVING MAX(duration_ms) < 5",
            f"Add the condition {HAS_DURATION}.",
        ),
    ],
    ids=[
        "a window next to another one",
        "a join",
        "an outer join",
        "a number above an outer join",
        "the key of a group",
        "a maximum that can be the default itself",
    ],
)
def test_advice_says_where_a_condition_goes(checked, sql, advice):
    [found, _] = checked.objections(write(sql), is_multi_stage=True)
    assert found.endswith(advice)


def test_greatest_sees_the_lower_bound_before_a_rename(checked):
    sql = (
        "SELECT AVG(GREATEST(l, u)) FROM (SELECT level AS l, user_id AS u "
        "FROM events WHERE {ok} AND {where}) t"
    )
    assert kinds(checked, sql, "user_id > 0") == []
    assert kinds(checked, sql, LONG_DEFAULT) == ["value"]


RENAMED = {
    "a subquery": (
        "SELECT AVG(l) FROM (SELECT level AS l FROM events WHERE {ok}) t WHERE {where}"
    ),
    "a WITH": (
        "WITH t AS (SELECT city, level AS l FROM events WHERE {ok}) "
        "SELECT city, MIN(l) FROM t WHERE {where} GROUP BY city"
    ),
    "the names of a WITH": (
        "WITH t (c, l) AS (SELECT city, level FROM events WHERE {ok}) "
        "SELECT AVG(l) FROM t WHERE {where}"
    ),
    "two new names": (
        "SELECT AVG(l) FROM (SELECT x AS l FROM (SELECT level AS x FROM events "
        "WHERE {ok}) a) b WHERE {where}"
    ),
    "a star in between": (
        "WITH a AS (SELECT level AS l FROM events WHERE {ok}), "
        "b AS (SELECT a.*, 1 AS one FROM a) SELECT AVG(l) FROM b WHERE {where}"
    ),
    "a name from the first side of a UNION": (
        "SELECT AVG(l) FROM (SELECT price AS l FROM orders UNION ALL "
        "SELECT level FROM events WHERE {ok}) t WHERE {where}"
    ),
    "a join": (
        "SELECT AVG(t.l) FROM users u JOIN (SELECT user_id, level AS l FROM events "
        "WHERE {ok}) t ON t.user_id = u.id WHERE {where}"
    ),
}


@pytest.mark.parametrize("sql", RENAMED.values(), ids=RENAMED)
def test_a_column_is_followed_under_a_new_name(checked, sql):
    [found, _] = checked.objections(write(sql, "1 = 1"), is_multi_stage=True)
    assert "would also take rows without a value of level, which" in found
    before = sql.replace("{ok}", "{ok} AND level > 0")
    for better, where in ((before, "1 = 1"), (sql, "l > 0")):
        assert kinds(checked, better, where, is_multi_stage=True) == []


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT AVG(level) FROM (SELECT ts AS level FROM events WHERE {ok}) t",
        "SELECT AVG(u.level) FROM users u JOIN (SELECT user_id, level FROM events "
        "WHERE {ok}) t ON t.user_id = u.id",
        "SELECT AVG(level) FROM (SELECT city, COUNT(*) AS level FROM events "
        "WHERE {ok} GROUP BY city) t",
    ],
    ids=["a time", "another table", "a count"],
)
def test_something_else_under_the_name_of_a_column_passes(checked, sql):
    assert kinds(checked, sql, is_multi_stage=True) == []


@pytest.mark.parametrize(
    "call",
    [
        "COUNT(*)",
        "COUNT(1)",
        "SUM(duration_ms)",
        "SUM(duration_ms) / 1000.0",
        "MAX(score)",
        "MAX(ts)",
        "SUM(CASE WHEN duration_ms > 1000 THEN 1 ELSE 0 END)",
        "AVG(duration_ms) FILTER (WHERE duration_ms > 0)",
        "SUM(duration_ms / 1000.0)",
        "SUM(duration_ms + amount)",
        "SUM(-duration_ms)",
        "SUM(CAST(duration_ms AS DOUBLE) * 0.001)",
        "SUM(amount * duration_ms)",
        "SUM(CASE WHEN level > 0 THEN level END)",
        "SUM(CASE WHEN platform = 'web' THEN duration_ms ELSE 0 END)",
        "AVG(CASE WHEN level > 0 THEN level ELSE 0 END)",
        "AVG(CASE WHEN level = -2147483648 THEN 0 ELSE level END)",
        "SUM(CASE level WHEN 3 THEN level ELSE 0 END)",
        "SUM(CASE WHEN level = -2147483648 THEN 0 WHEN level < 0 THEN 1 ELSE 2 END)",
        "MAX(CASE WHEN platform = 'web' THEN level ELSE -9 END)",
        "COUNT(CASE WHEN platform = 'web' THEN 1 ELSE 0 END)",
        "AVG(level) FILTER (WHERE level > 0), COUNT(*) FILTER (WHERE level < 0 AND "
        "level > -9)",
    ],
)
def test_an_aggregate_that_no_default_changes_passes(checked, call):
    assert kinds(checked, "SELECT {where} FROM events WHERE {ok}", call) == []


@pytest.mark.parametrize(
    ("call", "expected"),
    [
        ("SUM(CASE WHEN platform = 'web' THEN level ELSE 0 END)", ["value"]),
        ("SUM(CASE WHEN platform = 'web' THEN level END)", ["value"]),
        ("SUM(CASE platform WHEN 'web' THEN level ELSE 0 END)", ["value"]),
        ("SUM(CASE WHEN level > 0 THEN 1 ELSE level END)", ["value"]),
        ("SUM(amount * CASE WHEN is_bot THEN 0 ELSE level END)", ["value"]),
        (
            "SUM(CASE WHEN platform = 'web' THEN CASE WHEN city = 'a' THEN level "
            "ELSE 0 END ELSE 0 END)",
            ["value"],
        ),
        ("AVG(CASE WHEN platform = 'web' THEN level END)", ["value", "null"]),
        (
            "COUNT(DISTINCT CASE WHEN platform = 'web' THEN user_id END)",
            ["value", "null"],
        ),
        ("AVG(CASE WHEN level > 0 THEN level END)", ["null"]),
        ("AVG(CASE WHEN level > 0 THEN level ELSE NULL END)", ["null"]),
        ("AVG(CASE WHEN level < 0 THEN NULL ELSE 1 END)", ["value", "null"]),
        ("COUNT(CASE WHEN platform = 'web' THEN 1 END) * 1.0 / COUNT(*)", ["null"]),
        ("COUNT(CASE WHEN platform = 'web' THEN city END)", ["value", "null"]),
        ("COUNT(NULLIF(platform, 'web'))", ["value", "null"]),
        ("COUNT(NULLIF(platform, 'null'))", ["null"]),
        ("MAX(level) / 60", ["value"]),
        ("MAX(level) FILTER (WHERE level > 0) / 60", []),
        ("MAX(ts) / 1000", []),
        ("MAX(CASE WHEN level > 0 THEN level END)", ["null"]),
        ("PERCENTILE(CASE WHEN level > 0 THEN level END, 50)", ["null"]),
        ("SUM(CASE WHEN level > 0 THEN level END + 5)", ["null"]),
    ],
)
def test_the_values_of_a_case_count_like_any_other(checked, call, expected):
    sql = "SELECT {where} FROM events WHERE {ok}"
    assert kinds(checked, sql, call) == expected


@pytest.mark.parametrize(
    ("call", "expected"),
    [
        ("COUNT(CASE WHEN level > 0 THEN 1 END)", ["null"]),
        ("AVG(NULLIF(level, -2147483648))", ["null"]),
        ("SUM(CASE WHEN level > 0 THEN level END)", []),
        # A window can't have a FILTER, so there is nothing simple to advise.
        ("AVG(CASE WHEN level > 0 THEN level END) OVER ()", []),
    ],
)
def test_both_engines_can_lose_the_null_of_a_case(checked, call, expected):
    sql = "SELECT {where} FROM events WHERE {ok}"
    for is_multi_stage in (True, False):
        assert kinds(checked, sql, call, is_multi_stage) == expected


SOURCES = {
    "a subquery": ("(SELECT * FROM events WHERE {ok}) t", ["null"]),
    "a join": ("events e JOIN users u ON e.user_id = u.id WHERE {ok}", ["null"]),
    "a union": (
        "(SELECT * FROM events WHERE {ok} UNION ALL SELECT * FROM events WHERE {ok}) t",
        ["null"],
    ),
    # No server computes the CASE for these, so its NULL stays.
    "an outer join": (
        "users u LEFT JOIN events e ON e.user_id = u.id AND {ok}",
        [],
    ),
    "a column of another table": (
        "(SELECT user_id FROM events WHERE {ok}) e JOIN users u ON e.user_id = u.id",
        [],
    ),
    "a computed column": (
        "(SELECT city, COUNT(*) AS level FROM events WHERE {ok} GROUP BY city) t",
        [],
    ),
}


@pytest.mark.parametrize(("source", "expected"), SOURCES.values(), ids=SOURCES)
def test_the_null_of_a_case_is_lost_where_a_server_computes_it(
    checked, source, expected
):
    sql = f"SELECT COUNT(CASE WHEN level > 0 THEN 1 END) FROM {source}"  # noqa: S608
    assert kinds(checked, sql, is_multi_stage=True) == expected
    better = f"SELECT COUNT(*) FILTER (WHERE level > 0) FROM {source}"  # noqa: S608
    assert kinds(checked, better, is_multi_stage=True) == []


@pytest.mark.parametrize(
    "condition",
    [
        "duration_ms IS NOT NULL",
        "duration_ms > 0",
        "duration_ms >= 1",
        "duration_ms <> 0",
        "0 < duration_ms",
        "0 != duration_ms",
        "NOT duration_ms IS NULL",
        "NOT duration_ms = 0",
        "NOT (duration_ms IS NULL OR duration_ms > 4000)",
        "duration_ms BETWEEN 1 AND 50",
        "duration_ms IN (7, 14)",
        "duration_ms NOT IN (0, 7)",
        "(duration_ms = 7 OR duration_ms > 100)",
        "(platform = 'web' AND duration_ms > 5)",
        "duration_ms > '0'",
        "ABS(duration_ms) > 0",
        "NOT 5 >= ABS((duration_ms))",
    ],
)
def test_a_condition_that_leaves_the_default_out_is_enough(checked, condition):
    sql = "SELECT AVG(duration_ms) FROM events WHERE {ok} AND {where}"
    assert kinds(checked, sql, condition) == []


@pytest.mark.parametrize(
    "condition",
    [
        "duration_ms >= 0",
        "duration_ms > -1",
        "duration_ms < 5000",
        "5000 > duration_ms",
        "duration_ms BETWEEN 0 AND 50",
        "duration_ms BETWEEN -50 AND 0",
        "NOT duration_ms > 50",
        "(duration_ms > 50 OR duration_ms < 5)",
        "level < 5",
        # The least INT is a large number without its sign.
        "ABS(level) > 5",
        "5 < ABS(level)",
        "NOT ABS(level) BETWEEN 0 AND 5",
        "ABS(duration_ms) < 5",
        "level / 60 < 5",
        "CAST(level / 60 AS INT) < 5",
        "CAST(level / 60 AS LONG) < 5",
        "CAST(level AS FLOAT) < 5",
        "CAST(score AS INT) < 5",
        # The least LONG ends with 32 bits that are 0, but what is computed is a DOUBLE.
        "CAST(user_id AS INT) < 5",
        "CAST(user_id AS INT) = 0",
        "CAST(user_id / 1000 AS INT) < 0",
        "CAST((user_id * 2) AS INT) < 0",
        # A missing value isn't meant here, but others below a minute are.
        "CAST(duration_ms / 60000 AS INT) = 0",
        "INT_DIV(level, 60) < 5",
        "DIVIDE(level, 60) < 5",
        "ROUND(level, 10) < 5",
        "TRUNCATE(level / 60.0) < 5",
        "TRUNCATE(level / 60.0, 1) < 5",
        "SIGN(level) < 1",
        "LEAST(level, 5) < 5",
        "0 - level > 5",
        # The text null has four letters, and nobody means it here.
        "LENGTH(city) >= 4",
        "LENGTH(city) = 4",
        # For LIKE, Pinot doesn't look at upper and lower case.
        "city LIKE 'N%'",
        "city LIKE '%%UL%'",
        "city LIKE '____'",
        "city LIKE '%'",
        "city ILIKE 'n%'",
        "LOWER(city) LIKE 'n_ll'",
        "NOT city NOT LIKE 'N%'",
        "(city LIKE 'B%' OR city LIKE '%l')",
        "(level > 5) = false",
        "(level > 5) <> true",
        "(level > 5 AND platform = 'web') = false",
        "NOT (level > 5) = true",
    ],
)
def test_a_condition_that_lets_the_default_in_is_found(checked, condition):
    """The rows without a value would count, whatever is computed."""
    sql = "SELECT COUNT(*) FROM events WHERE {ok} AND {where}"
    assert kinds(checked, sql, condition) == ["value"]


@pytest.mark.parametrize(
    "condition",
    [
        "ABS(level) <= 5",
        "GREATEST(level - 5, 0) > 0",
        "level / 60 > 0",
        "LENGTH(city) > 4",
        "UPPER(city) = 'BONN'",
        "CAST(level AS INT) > 5",
        "CAST(user_id AS INT) < 0",
        "CAST(user_id AS INT) > 0",
        "CAST(0 - user_id AS INT) < 5",
        "CAST(score * 0 AS INT) < 5",
        "CAST(duration_ms AS LONG) = 0",
        "(level > 5) = true",
        "(level > 5) != false",
        "(level < 5) = false",
        "city LIKE 'B%'",
        "city LIKE 'N'",
        "city LIKE '___'",
        r"city LIKE 'n\_ll'",
        "city LIKE 'n.*'",
        "city LIKE 'n*'",
        "city LIKE '[n]ull'",
        r"city LIKE 'nul\%'",
        "city NOT LIKE 'N%'",
        "NOT city LIKE 'N%'",
        "city LIKE 'N%' AND city <> 'null'",
        # Whoever asks for these means what the rows without a value have, too.
        "UPPER(city) = 'NULL'",
        "city LIKE 'NULL'",
        "city LIKE '%null%'",
        "city NOT LIKE 'B%'",
        "ABS(level) <> 5",
        # Nobody knows what these do with a default.
        "HAMMINGDISTANCE(city, 'Bonn') > 2",
        "LENGTH(level) > 3",
        "CAST(CAST(user_id AS LONG) AS INT) < 5",
        "SUBSTR(city, 0, 1) LIKE 'N%'",
        "city LIKE platform",
        "level / 0 < 5",
        "level < user_id",
    ],
)
def test_a_condition_on_a_function_is_only_named_if_the_default_meets_it(
    checked, condition
):
    sql = "SELECT COUNT(*) FROM events WHERE {ok} AND {where}"
    assert kinds(checked, sql, condition) == []


@pytest.mark.parametrize(
    "condition",
    [
        "duration_ms = 0",
        "duration_ms IS NULL",
        "duration_ms IN (0, 7)",
        "user_id = -9223372036854775808",
        "(duration_ms IS NULL OR duration_ms > 1000)",
        "(duration_ms = 0 OR duration_ms > 1000)",
    ],
)
def test_whoever_asks_for_the_default_means_it(checked, condition):
    sql = "SELECT COUNT(*) FROM events WHERE {ok} AND {where}"
    assert kinds(checked, sql, condition) == []


@pytest.mark.parametrize(
    ("condition", "advice"),
    [
        ("country IS NOT NULL", "Write \"country\" <> 'null' instead."),
        ("NOT country IS NULL", "Write \"country\" <> 'null' instead."),
        ("NOT (country IS NULL)", "Write \"country\" = 'null' instead."),
        (
            "(country IS NOT NULL AND city = 'city_01')",
            "Write \"country\" <> 'null' instead.",
        ),
        ("country IS NULL", "Write \"country\" = 'null' instead."),
        ("(country IS NULL OR country = 'US')", "Write \"country\" = 'null' instead."),
        ("level IS NOT NULL", 'Write "level" <> -2147483648 instead.'),
        ("events.level IS NULL", 'Write events."level" = -2147483648 instead.'),
        ("COALESCE(country, 'none') = 'none'", "WHEN \"country\" = 'null' THEN …"),
        # Something else does here what these don't do.
        ("country IS NOT NULL AND country <> 'null'", ""),
        ("country IS NOT NULL AND country IN ('US', 'DE')", ""),
        ("country IS NOT NULL AND country NOT IN ('', 'null')", ""),
        ("(country IS NULL OR country = 'null')", ""),
        ("NOT (country IS NULL OR country = 'null')", ""),
        ("country IS NULL AND country = 'US'", ""),
        ("COALESCE(country, 'none') NOT IN ('none', 'null')", ""),
        # The default of these is also a value, so nobody can tell.
        ("is_bot IS NOT NULL", ""),
        ("amount IS NULL", ""),
        ("ts IS NOT NULL", ""),
    ],
)
def test_is_null_finds_nothing_without_null_vectors(plain, checked, condition, advice):
    for sql in (
        "SELECT COUNT(*) FROM events WHERE {ok} AND {where}",
        "SELECT COUNT(*) FILTER (WHERE {where}) FROM events WHERE {ok}",
        "SELECT SUM(CASE WHEN {where} THEN 1 ELSE 0 END) FROM events WHERE {ok}",
    ):
        [found, *_] = [*plain.objections(write(sql, condition)), ""]
        assert advice in found
        assert bool(advice) == bool(found)
        assert kinds(checked, sql, condition) == []


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT COALESCE(country, 'none') FROM events WHERE {ok}",
        "SELECT UPPER(COALESCE(country, 'none')), COUNT(*) FROM events WHERE {ok} "
        "GROUP BY 1",
        "SELECT COUNT(*) FROM events WHERE {ok} GROUP BY COALESCE(country, 'none')",
        "SELECT city FROM events WHERE {ok} ORDER BY COALESCE(country, 'none')",
    ],
)
def test_coalesce_replaces_nothing_where_pinot_has_no_null(plain, checked, sql):
    """Only the single-stage engine has one, and only if there are null vectors."""
    assert kinds(checked, sql) == []
    assert kinds(checked, sql, is_multi_stage=True) == ["value"]
    assert kinds(plain, sql) == ["value"]
    for old, new in (("{ok}", "{ok} AND country <> 'null'"), ("'none'", "'null'")):
        assert kinds(plain, sql.replace(old, new)) == []


ALL_ROWS = "SELECT duration_ms{mark} FROM events WHERE {ok}"
EVERYWHERE = ("WHERE", "FILTER", "CASE")
# Where IS NOT NULL finds the rows that come out of a step.
STEPS = {
    "a subquery": (ALL_ROWS, EVERYWHERE),
    "a UNION ALL": (f"{ALL_ROWS} UNION ALL {ALL_ROWS}", EVERYWHERE),
    "a UNION": (f"{ALL_ROWS} UNION {ALL_ROWS}", ("WHERE",)),
    "a DISTINCT": (ALL_ROWS.replace("SELECT", "SELECT DISTINCT"), ("WHERE",)),
    "a GROUP BY": (f"{ALL_ROWS} GROUP BY duration_ms", ("WHERE",)),
    "a GROUP BY and one more step": (
        "SELECT * FROM (SELECT duration_ms{mark} FROM events WHERE {ok} "
        "GROUP BY duration_ms) x",
        ("WHERE",),
    ),
    "a LIMIT": (f"{ALL_ROWS} LIMIT 9", ()),
    "an OFFSET": (f"{ALL_ROWS} OFFSET 1", ()),
    "a LIMIT on a UNION ALL": (f"{ALL_ROWS} UNION ALL {ALL_ROWS} LIMIT 9", ()),
    "a LIMIT and one more step": (
        "SELECT * FROM (SELECT duration_ms{mark} FROM events WHERE {ok} LIMIT 9) x",
        (),
    ),
    "a window": (
        "SELECT * FROM (SELECT duration_ms{mark}, ROW_NUMBER() OVER (PARTITION BY "
        "user_id ORDER BY ts DESC) AS place FROM events WHERE {ok}) x WHERE place = 1",
        (),
    ),
}
READS = {
    "WHERE": "SELECT AVG(duration_ms) FROM ({where}) t WHERE {known}",
    "FILTER": "SELECT AVG(duration_ms) FILTER (WHERE {known}) FROM ({where}) t",
    "CASE": "SELECT SUM(CASE WHEN {known} THEN 1 ELSE 0 END) FROM ({where}) t",
}


@pytest.mark.parametrize("clause", READS)
@pytest.mark.parametrize(("step", "works"), STEPS.values(), ids=STEPS)
def test_is_not_null_only_works_where_a_server_can_tell(checked, step, works, clause):
    """Pinot computes a WHERE above a GROUP BY on its servers, but no FILTER."""
    sql = READS[clause].replace("{known}", HAS_DURATION)
    steps = checked.objections(write(sql, step.replace("{mark}", "")), True)
    assert ("without a value" in " ".join(steps)) != (clause in works)
    if clause not in works:
        assert f"Compute {MARK} in a subquery that reads the table, bec" in steps[0]


@pytest.mark.parametrize(
    ("known", "expected"),
    [
        ('"has_duration_ms"', []),
        ("has_duration_ms = true", []),
        ("has_duration_ms IS TRUE", []),
        ("NOT has_duration_ms = false", []),
        ("has_duration_ms <> false", []),
        ("NOT has_duration_ms", ["value"]),
        ("has_duration_ms = false", ["value"]),
    ],
)
@pytest.mark.parametrize("step", [step for step, _ in STEPS.values()], ids=STEPS)
def test_a_mark_from_the_select_that_reads_the_table_works_everywhere(
    checked, step, known, expected
):
    marked = step.replace("{mark}", f", {MARK}")
    for clause in ("WHERE", "FILTER"):
        sql = READS[clause].replace("{known}", known)
        assert kinds(checked, sql, marked, is_multi_stage=True) == expected


@pytest.mark.parametrize(
    ("rest", "expected"),
    [
        ("AND e.duration_ms IS NOT NULL", []),
        ("WHERE e.duration_ms IS NOT NULL", ["value"]),
        ("JOIN users v ON v.id = u.id AND e.duration_ms IS NOT NULL", ["value"]),
    ],
)
def test_an_outer_join_adds_its_rows_after_its_condition(checked, rest, expected):
    sql = (
        "SELECT AVG(e.duration_ms) FROM users u LEFT JOIN events e "
        "ON e.user_id = u.id AND {ok} {where}"
    )
    assert kinds(checked, sql, rest, is_multi_stage=True) == expected


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT u.id FROM users u LEFT JOIN (SELECT * FROM events WHERE {ok}) e "
        "ON e.user_id = u.id WHERE e.country IS NULL",
        "SELECT u.id FROM events e RIGHT JOIN users u ON e.user_id = u.id AND {ok} "
        "WHERE e.country IS NULL",
        "SELECT u.id, COALESCE(e.country, 'none') FROM users u LEFT JOIN events e "
        "ON e.user_id = u.id AND {ok}",
        "SELECT SUM(COALESCE(e.level, 0)) FROM (SELECT * FROM events WHERE {ok} AND "
        "level > 0) e FULL JOIN users u ON e.user_id = u.id",
    ],
)
def test_an_outer_join_has_real_nulls(plain, sql):
    assert kinds(plain, sql, is_multi_stage=True) == []


def durations(op, *values):
    return {"filters": [{"dimension": "duration", "op": op, "values": [*values]}]}


@pytest.mark.parametrize(
    "changes",
    [
        {"metrics": ["event_count", "revenue", "web_share", "best_score"]},
        {"metrics": ["avg_duration", "p95_duration", "active_users"]},
        {"time": WEEK | {"grain": "day"}, "dimensions": ["platform"]},
        durations("lt", "5000"),
        durations("not_in", "7", "null"),
        durations("ne", "7"),
        durations("in", "7", "null"),
    ],
    ids=["numbers", "values", "groups", "a range", "not in", "not equal", "or none"],
)
def test_the_sql_of_the_layer_passes_its_own_checks(pinot, changes):
    """Whatever the checks send back, query_metrics has to do in another way."""
    model = events_model(policy=CHECK)
    model["dimensions"].append({"id": "duration", "column": "duration_ms"})
    service = serve(pinot, model)
    result = service.query_metrics(QueryRequest(**(COUNT | changes)))
    assert result.content["status"] == "complete"
    for query in pinot.queries:
        found = service.objections(query.sql)
        if 'DISTINCTCOUNTHLL("platform", 12) AS "values_1"' in query.sql:
            # The group estimate must include the missing-value marker.
            assert len(found) == 2
            assert found[0].startswith(
                "DISTINCTCOUNTHLL(platform) would also take rows"
            )
            assert found[1].startswith("Or use query_metrics")
        else:
            assert found == []


def test_a_text_that_a_measure_counts_is_checked_too(store):
    cities = {"id": "cities", "aggregation": "distinct_count", "column": "city"}
    model = events_model(policy=CHECK)
    model["measures"].append(cities)
    service = serve(store, model)
    sql = "SELECT COUNT(DISTINCT city) FROM events WHERE {ok} AND {where}"
    [found, _] = service.objections(write(sql, WITHOUT))
    assert found.endswith("Add the condition \"city\" <> 'null'.")
    for condition in ("\"city\" <> 'null'", "city IN ('city_01', 'city_02')"):
        assert kinds(service, sql, condition) == []
    assert kinds(service, sql, "city <> 'city_01'") == ["value"]


def test_is_not_null_leaves_nothing_out_without_null_vectors(plain):
    sql = "SELECT AVG(duration_ms) FROM events WHERE {ok} AND {where}"
    assert kinds(plain, sql, HAS_DURATION) == ["value"]
    assert '"duration_ms" <> 0' in plain.objections(write(sql, HAS_DURATION))[0]
    assert kinds(plain, sql, "duration_ms <> 0") == []


CALL = "SELECT {where} FROM events WHERE {ok}"
ROWS = "SELECT COUNT(*) FROM events WHERE {ok} AND {where}"
REPAIRS = {
    "an average": (
        "SELECT AVG(level) FROM events WHERE {ok} {where}",
        "",
        f"Add the condition {HAS_LEVEL}.",
        f"AND {HAS_LEVEL}",
        lambda rows: [mean(levels(rows))],
    ),
    "a column with a new name": (
        "SELECT AVG(l) FROM (SELECT level AS l FROM events WHERE {ok}) t {where}",
        "",
        'Add the condition "l" <> -2147483648.',
        'WHERE "l" <> -2147483648',
        lambda rows: [mean(levels(rows))],
    ),
    "an average next to a count": (
        CALL,
        "AVG(level), COUNT(*)",
        f"Add FILTER (WHERE {HAS_LEVEL}) to it.",
        f"AVG(level) FILTER (WHERE {HAS_LEVEL}), COUNT(*)",
        lambda rows: [mean(levels(rows)), len(rows)],
    ),
    "an average next to a count of what is missing": (
        CALL,
        f"AVG(level), SUM(CASE WHEN {NO_LEVEL} THEN 1 ELSE 0 END)",
        f"Add FILTER (WHERE {HAS_LEVEL}) to it.",
        f"AVG(level) FILTER (WHERE {HAS_LEVEL}), "
        f"SUM(CASE WHEN {NO_LEVEL} THEN 1 ELSE 0 END)",
        lambda rows: [mean(levels(rows)), sum(row["level"] is None for row in rows)],
    ),
    "an average with a FILTER": (
        CALL,
        "AVG(level) FILTER (WHERE platform = 'web')",
        f"Add the condition {HAS_LEVEL} to its FILTER.",
        f"AVG(level) FILTER (WHERE platform = 'web' AND {HAS_LEVEL})",
        lambda rows: [mean(row["level"] for row in rows if row["platform"] == "web")],
    ),
    "a sum of a CASE": (
        CALL,
        "SUM(CASE WHEN platform = 'web' THEN level ELSE 0 END)",
        f"Add FILTER (WHERE {HAS_LEVEL}) to it.",
        "SUM(CASE WHEN platform = 'web' THEN level ELSE 0 END) "
        f"FILTER (WHERE {HAS_LEVEL})",
        lambda rows: [sum(levels(row for row in rows if row["platform"] == "web"))],
    ),
    "a range": (
        ROWS,
        "level <= 0",
        f"Add the condition {HAS_LEVEL}.",
        f"level <= 0 AND {HAS_LEVEL}",
        lambda rows: [sum(map(is_low, rows))],
    ),
    "a range up to a number that is computed": (
        ROWS,
        "level <= 2 * 3 - 6",
        f"Add the condition {HAS_LEVEL}.",
        f"level <= 2 * 3 - 6 AND {HAS_LEVEL}",
        lambda rows: [sum(map(is_low, rows))],
    ),
    "a range next to OR": (
        ROWS,
        "(platform = 'web' OR level <= 0)",
        f"Write (level <= 0 AND {HAS_LEVEL}) in its place.",
        f"(platform = 'web' OR (level <= 0 AND {HAS_LEVEL}))",
        lambda rows: [sum(row["platform"] == "web" or is_low(row) for row in rows)],
    ),
    "one of two ranges": (
        ROWS,
        "(level > 2 OR level <= 0)",
        f"Write (level <= 0 AND {HAS_LEVEL}) in its place.",
        f"(level > 2 OR (level <= 0 AND {HAS_LEVEL}))",
        lambda rows: [sum(level <= 0 or level > 2 for level in levels(rows))],
    ),
    "the other one of two ranges": (
        ROWS,
        f"(platform = 'web' AND level <= 0 AND {HAS_LEVEL} "
        "OR platform = 'ios' AND level <= 2)",
        f"Write (level <= 2 AND {HAS_LEVEL}) in its place.",
        f"(platform = 'web' AND level <= 0 AND {HAS_LEVEL} "
        f"OR platform = 'ios' AND (level <= 2 AND {HAS_LEVEL}))",
        lambda rows: [
            sum(
                row["level"] <= {"web": 0, "ios": 2}.get(row["platform"], -9)
                for row in rows
                if row["level"] is not None
            )
        ],
    ),
    "a range for all rows and one next to OR": (
        ROWS,
        "level <= 0 AND (platform = 'web' OR level < 0)",
        f"Add the condition {HAS_LEVEL}.",
        f"level <= 0 AND (platform = 'web' OR level < 0) AND {HAS_LEVEL}",
        lambda rows: [
            sum(
                row["platform"] == "web" or row["level"] < 0
                for row in filter(is_low, rows)
            )
        ],
    ),
    "a range next to AND inside of NOT": (
        ROWS,
        "NOT (platform <> 'web' AND level > 0)",
        f"Write (level > 0 OR {NO_LEVEL}) in its place.",
        f"NOT (platform <> 'web' AND (level > 0 OR {NO_LEVEL}))",
        lambda rows: [sum(row["platform"] == "web" or is_low(row) for row in rows)],
    ),
    "a range in a FILTER": (
        CALL,
        "COUNT(*) FILTER (WHERE level <= 0), COUNT(*)",
        f"Add the condition {HAS_LEVEL} to that FILTER.",
        f"COUNT(*) FILTER (WHERE level <= 0 AND {HAS_LEVEL}), COUNT(*)",
        lambda rows: [sum(map(is_low, rows)), len(rows)],
    ),
    "a range in a CASE": (
        CALL,
        "SUM(CASE WHEN platform = 'web' THEN 2 WHEN level <= 0 THEN 1 ELSE 0 END), "
        "COUNT(*)",
        f"Put WHEN {NO_LEVEL} THEN … in front of that WHEN.",
        f"SUM(CASE WHEN platform = 'web' THEN 2 WHEN {NO_LEVEL} THEN 0 "
        "WHEN level <= 0 THEN 1 ELSE 0 END), COUNT(*)",
        lambda rows: [
            sum(2 if row["platform"] == "web" else is_low(row) for row in rows),
            len(rows),
        ],
    ),
    "a range on a fraction in a CASE": (
        CALL,
        "SUM(CASE WHEN score < 0 THEN 1 ELSE 0 END), COUNT(*)",
        f"Put WHEN {NO_SCORE} THEN … in front of that WHEN.",
        f"SUM(CASE WHEN {NO_SCORE} THEN 0 WHEN score < 0 THEN 1 ELSE 0 END), COUNT(*)",
        lambda rows: [
            sum(row["score"] is not None and row["score"] < 0 for row in rows),
            len(rows),
        ],
    ),
    "a range next to OR in a CASE": (
        CALL,
        "SUM(CASE WHEN platform = 'web' OR level <= 0 THEN 1 ELSE 0 END), COUNT(*)",
        f"Write (level <= 0 AND {HAS_LEVEL}) in its place.",
        f"SUM(CASE WHEN platform = 'web' OR (level <= 0 AND {HAS_LEVEL}) THEN 1 "
        "ELSE 0 END), COUNT(*)",
        lambda rows: [
            sum(row["platform"] == "web" or is_low(row) for row in rows),
            len(rows),
        ],
    ),
    "a range in HAVING": (
        "SELECT COUNT(*) FROM (SELECT user_id FROM events WHERE {ok} GROUP BY user_id "
        "HAVING {where}) t",
        "MAX(level) <= 0",
        "Add the condition MAX(level) <> -2147483648 to that HAVING.",
        "MAX(level) <= 0 AND MAX(level) <> -2147483648",
        lambda rows: [sum(most <= 0 for most in highest(rows))],
    ),
    "a range in HAVING next to an output with the name of its column": (
        "SELECT COUNT(*) FROM (SELECT user_id, MAX(level) AS level FROM events "
        "WHERE {ok} GROUP BY user_id HAVING {where}) t",
        "MAX(level) <= 0",
        "Add the condition MAX(level) <> -2147483648 to that HAVING.",
        "MAX(level) <= 0 AND MAX(level) <> -2147483648",
        lambda rows: [sum(most <= 0 for most in highest(rows))],
    ),
    "a range on the largest value of a group": (
        "SELECT COUNT(*) FROM (SELECT MAX(level) AS most FROM events WHERE {ok} "
        "GROUP BY user_id) t WHERE {where}",
        "most <= 0",
        'Add the condition "most" <> -2147483648.',
        'most <= 0 AND "most" <> -2147483648',
        lambda rows: [sum(most <= 0 for most in highest(rows))],
    ),
    "an average of the largest values": (
        "SELECT {where} FROM (SELECT MAX(level) AS most FROM events WHERE {ok} "
        "GROUP BY user_id) t",
        "AVG(most), COUNT(*)",
        'Add FILTER (WHERE "most" <> -2147483648) to it.',
        'AVG(most) FILTER (WHERE "most" <> -2147483648), COUNT(*)',
        lambda rows: [mean(highest(rows)), len({row["user_id"] for row in rows})],
    ),
    "an average of a CASE without ELSE": (
        CALL,
        "AVG(CASE WHEN level > 0 THEN level END)",
        "Write AVG(level) FILTER (WHERE …) instead.",
        "AVG(level) FILTER (WHERE level > 0)",
        lambda rows: [mean(level for level in levels(rows) if level > 0)],
    ),
    "a count of a CASE with ELSE NULL": (
        CALL,
        "COUNT(CASE WHEN level > 0 THEN 1 ELSE NULL END)",
        "Write COUNT(*) FILTER (WHERE …) instead.",
        "COUNT(*) FILTER (WHERE level > 0)",
        lambda rows: [sum(level > 0 for level in levels(rows))],
    ),
    "a distinct count of a CASE": (
        CALL,
        "COUNT(DISTINCT CASE WHEN level > 0 THEN level END)",
        "Write COUNT(DISTINCT level) FILTER (WHERE …) instead.",
        "COUNT(DISTINCT level) FILTER (WHERE level > 0)",
        lambda rows: [len({level for level in levels(rows) if level > 0})],
    ),
    "COALESCE": (
        CALL,
        "AVG(COALESCE(level, 0))",
        'Write CASE WHEN "level" = -2147483648 THEN … ELSE "level" END instead.',
        'AVG(CASE WHEN "level" = -2147483648 THEN 0 ELSE "level" END)',
        lambda rows: [sum(levels(rows)) / len(rows)],
    ),
    "COALESCE in a sum of something that is stored as 0": (
        CALL,
        "SUM(COALESCE(duration_ms, 5000))",
        'Write CASE WHEN "duration_ms" = 0 THEN … ELSE "duration_ms" END instead.',
        'SUM(CASE WHEN "duration_ms" = 0 THEN 5000 ELSE "duration_ms" END)',
        lambda rows: [sum(row["duration_ms"] or 5000 for row in rows)],
    ),
    "COALESCE in the key of a group": (
        "SELECT {where}, COUNT(*) AS n FROM events WHERE {ok} GROUP BY 1 "
        "ORDER BY n DESC",
        "COALESCE(level, 0)",
        'Write CASE WHEN "level" = -2147483648 THEN … ELSE "level" END instead.',
        'CASE WHEN "level" = -2147483648 THEN 0 ELSE "level" END',
        lambda rows: [0, sum(not row["level"] for row in rows)],
    ),
    "IS NOT NULL": (
        ROWS,
        "country IS NOT NULL",
        "Write \"country\" <> 'null' instead.",
        "\"country\" <> 'null'",
        lambda rows: [sum(row["country"] is not None for row in rows)],
    ),
    "IS NULL": (
        ROWS,
        "country IS NULL",
        "Write \"country\" = 'null' instead.",
        "\"country\" = 'null'",
        lambda rows: [sum(row["country"] is None for row in rows)],
    ),
}


def levels(rows):
    return [row["level"] for row in rows if row["level"] is not None]


def is_low(row):
    return row["level"] is not None and row["level"] <= 0


def highest(rows):
    """List the highest level of each user who has one."""
    found = defaultdict(list)
    for row in rows:
        found[row["user_id"]] += levels([row])
    return [max(known) for known in found.values() if known]


def first_row(service, sql):
    """Run SQL on the stand-in, and return the first row of the answer."""
    answer = service.source.pinot.run_generated_query(
        f"{sql} LIMIT 1", table="events", options=[], timeout_ms=1000, request_id="read"
    )
    return answer.rows[0]


@pytest.mark.parametrize(
    ("sql", "wrong", "advice", "right", "truth"), REPAIRS.values(), ids=REPAIRS
)
def test_sql_comes_back_with_what_gives_the_right_number(
    plain, sql, wrong, advice, right, truth
):
    expected = truth([row for row in PEOPLE if row["ts"] >= SINCE])
    before, after = write(sql, wrong), write(sql, right)
    assert first_row(plain, before) != pytest.approx(expected)
    assert any(step.endswith(advice) for step in plain.objections(before))
    assert plain.objections(after) == []
    assert first_row(plain, after) == pytest.approx(expected)


@pytest.mark.parametrize(
    ("wrong", "right"),
    [
        ("WHEN level IS NOT NULL THEN level ELSE 0", f"WHEN {HAS_LEVEL} THEN level"),
        ("WHEN level IS NULL THEN 0 ELSE level", f"WHEN {NO_LEVEL} THEN 0"),
    ],
)
def test_only_the_condition_of_a_case_is_named_if_that_is_what_is_wrong(
    plain, wrong, right
):
    """With a FILTER on top of it, the average would lose the zeros."""
    sql = "SELECT AVG(CASE {where} END) FROM events WHERE {ok}"
    [advice, _] = plain.objections(write(sql, wrong))
    condition = right.removeprefix("WHEN ").partition(" THEN")[0]
    assert advice.endswith(f"Write {condition} instead.")
    known = write(sql, right + " ELSE" + wrong.partition("ELSE")[2])
    assert plain.objections(known) == []
    rows = [row for row in PEOPLE if row["ts"] >= SINCE]
    expected = [sum(levels(rows)) / len(rows)]
    assert first_row(plain, known) == pytest.approx(expected)


MISTAKES = {
    "all of them": (
        "SELECT AVG(duration_ms) FROM events",
        ["value", "range", "filter"],
    ),
    "a count of some rows": (
        "SELECT COUNT(*) FROM events WHERE platform = 'web'",
        ["range", "filter"],
    ),
    "a count for each group": (
        "SELECT platform, COUNT(*) FROM events GROUP BY platform",
        ["range", "filter"],
    ),
    "the largest of all": (
        "SELECT MAX(amount) FROM events",
        ["value", "range", "filter"],
    ),
    "the largest time plus something else": (
        "SELECT MAX(ts + amount) FROM events",
        ["value", "range", "filter"],
    ),
    "in the inner query of two": (
        "SELECT SUM(amount) FROM events WHERE {ok} AND ts >= "
        "(SELECT MIN(ts) + AVG(duration_ms) FROM events)",
        ["value", "range", "filter"],
    ),
    "in one side of a union": (
        "SELECT * FROM (SELECT SUM(amount) FROM events WHERE {ok} UNION ALL "
        "SELECT SUM(amount) FROM events WHERE {since}) t",
        ["filter"],
    ),
    "distinct users": (
        "SELECT DISTINCTCOUNT(user_id) FROM events",
        ["value", "range", "filter"],
    ),
    "a count with a condition": (
        "SELECT COUNT(*) FILTER (WHERE platform = 'web') FROM events",
        ["range", "filter"],
    ),
    "a count of a join": (
        "SELECT COUNT(*) FROM events e JOIN users u ON e.user_id = u.id",
        ["range", "filter"],
    ),
    "a default taken around a subquery": (
        "SELECT AVG(duration_ms) FROM (SELECT * FROM events WHERE {ok}) t",
        ["value"],
    ),
    "a column that keeps its name in a subquery": (
        "SELECT AVG(level) FROM (SELECT e.level AS level FROM events e WHERE {ok}) t",
        ["value"],
    ),
    "a filter that a CTE leaves out": (
        "WITH recent AS (SELECT * FROM events WHERE {since}) "
        "SELECT platform, COUNT(*) FROM recent GROUP BY platform",
        ["filter"],
    ),
    "a filter whose column is only listed": (
        "SELECT COUNT(*) FROM (SELECT ts, is_bot FROM events WHERE {since}) t",
        ["filter"],
    ),
    "a filter whose column is only handed on": (
        "WITH a AS (SELECT is_bot AS b, city FROM events WHERE {since}), "
        "b AS (SELECT b, city FROM a) SELECT city, COUNT(*) FROM b GROUP BY city",
        ["filter"],
    ),
    "a filter whose column only a * has": (
        "SELECT * FROM (SELECT *, SUM(amount) OVER (PARTITION BY user_id) AS total "
        "FROM events WHERE {since}) t",
        ["filter"],
    ),
    "a range of another table": (
        "SELECT SUM(e.amount) FROM events e JOIN clicks c ON e.user_id = c.user_id "
        "WHERE c.ts >= {week} AND e.is_bot = false",
        ["range"],
    ),
    "a filter of another table": (
        "SELECT SUM(amount) FROM events WHERE {since} AND user_id IN "
        "(SELECT id FROM users WHERE is_bot = false)",
        ["filter"],
    ),
    "a name with its database": (
        'SELECT SUM(amount) FROM "default.events"',
        ["range", "filter"],
    ),
    "an average by hand": (
        "SELECT SUM(level) / COUNT(*) FROM events WHERE {ok}",
        ["value"],
    ),
    "one of two averages": (
        "SELECT AVG(level) FILTER (WHERE level > 0), AVG(user_id) FROM events "
        "WHERE {ok}",
        ["value"],
    ),
    "an average in HAVING": (
        "SELECT city, COUNT(*) FROM events WHERE {ok} GROUP BY city "
        "HAVING AVG(level) > 1",
        ["value"],
    ),
    "IS NOT NULL for the largest value": (
        "SELECT city, MAX(level) FROM events WHERE {ok} GROUP BY city "
        "HAVING MAX(level) IS NOT NULL AND MAX(level) < 9",
        ["value"],
    ),
    "the largest of the largest values": (
        "SELECT AVG(best) FROM (SELECT city, MAX(most) AS best FROM (SELECT city, day, "
        "MAX(level) AS most FROM events WHERE {ok} GROUP BY city, day) a "
        "GROUP BY city) b",
        ["value"],
    ),
    "a FILTER that is only in HAVING": (
        "SELECT city, COUNT(*) FROM events WHERE {ok} GROUP BY city "
        "HAVING COUNT(*) FILTER (WHERE level > 0) > 20",
        ["ignored"],
    ),
    "a range on a new name": (
        "WITH base AS (SELECT day AS d, level AS l FROM events WHERE {ok}), "
        "low AS (SELECT d, l FROM base WHERE l < 2) "
        "SELECT d, COUNT(*) FROM low GROUP BY d",
        ["value"],
    ),
    "the second average of a union": (
        "SELECT * FROM (SELECT 'level' AS name, AVG(level) AS mean FROM events "
        "WHERE {ok} AND level > 0 UNION ALL SELECT 'user', AVG(user_id) FROM events "
        "WHERE {ok}) t",
        ["value"],
    ),
}


@pytest.mark.parametrize(
    ("sql", "expected"),
    MISTAKES.values(),
    ids=MISTAKES,
)
def test_every_mistake_is_found(checked, sql, expected):
    assert kinds(checked, sql) == expected


COUNT_AS_LEVEL = (
    "SELECT city, COUNT(*) AS level FROM events WHERE {ok} GROUP BY city "
    "HAVING level < 2"
)
ORDINARY = {
    "a number for each day": (
        "SELECT day, COUNT(*) AS n FROM events WHERE {ok} GROUP BY day ORDER BY day"
    ),
    "the last week": (
        "SELECT COUNT(*) FROM events WHERE ts >= ago('P7D') AND ts < now() "
        "AND NOT is_bot"
    ),
    "a time of the week": (
        "SELECT DATETRUNC('WEEK', ts) AS week, COUNT(DISTINCT city) FROM events "
        "WHERE {ok} AND city <> 'null' GROUP BY week ORDER BY week"
    ),
    "a share": (
        "SELECT city, 100.0 * SUM(CASE WHEN level > 2 THEN 1 ELSE 0 END) / COUNT(*) "
        "AS share FROM events WHERE {ok} GROUP BY city ORDER BY share DESC LIMIT 5"
    ),
    "a share of the known": (
        "SELECT SUM(CASE WHEN level > 2 THEN 1 ELSE 0 END) * 1.0 / "
        "SUM(CASE WHEN level <> -2147483648 THEN 1 ELSE 0 END) FROM events WHERE {ok}"
    ),
    "several counts": (
        "SELECT COUNT(*), COUNT(*) FILTER (WHERE level > 2), "
        "COUNT(*) FILTER (WHERE platform = 'web') FROM events WHERE {ok}"
    ),
    "two averages": (
        "SELECT AVG(level) FILTER (WHERE level <> -2147483648), "
        "AVG(user_id) FILTER (WHERE user_id > 0) FROM events WHERE {ok}"
    ),
    "groups from the top": (
        "SELECT CASE WHEN level > 2 THEN 'high' WHEN level > 0 THEN 'low' "
        "ELSE 'other' END AS size, COUNT(*) FROM events WHERE {ok} GROUP BY 1"
    ),
    "groups from the bottom": (
        "SELECT CASE WHEN level = -2147483648 THEN 'unknown' WHEN level <= 0 "
        "THEN 'low' ELSE 'high' END AS size, COUNT(*) FROM events WHERE {ok} GROUP BY 1"
    ),
    "words for codes": (
        "SELECT CASE country WHEN 'US' THEN 'home' WHEN 'null' THEN 'unknown' "
        "ELSE 'abroad' END AS place, COUNT(*) FROM events WHERE {ok} GROUP BY 1"
    ),
    "a comparison as a group": (
        "SELECT level > 2 AS high, COUNT(*) FROM events WHERE {ok} GROUP BY level > 2"
    ),
    "either of two ranges": (
        "SELECT AVG(level) FROM events WHERE {ok} AND ((level > 0 AND "
        "platform = 'web') OR (level > 1 AND platform = 'ios'))"
    ),
    "a number as text": (
        "SELECT AVG(level) FROM events WHERE {ok} AND level <> '-2147483648'"
    ),
    "a HAVING on an average": (
        "SELECT city, AVG(level) AS mean FROM events WHERE {ok} AND level > -9 "
        "GROUP BY city HAVING mean < 2 ORDER BY mean"
    ),
    "an average with the name of its column": (
        "SELECT city, AVG(level) AS level FROM events WHERE {ok} AND level > -9 "
        "GROUP BY city HAVING level < 2 ORDER BY level"
    ),
    "a count with the name of a column": COUNT_AS_LEVEL,
    "a long count with the name of a column": (
        COUNT_AS_LEVEL.replace("COUNT(*)", "COUNT(*)" + " + 0" * 40)
    ),
    "a HAVING on the largest value": (
        "SELECT city, MAX(level) AS most FROM events WHERE {ok} GROUP BY city "
        "HAVING most > 2 OR MAX(level) = -2147483648 ORDER BY most DESC"
    ),
    "a HAVING on the largest value of the known": (
        "SELECT city, MAX(level) FROM events WHERE {ok} AND level > -9 GROUP BY city "
        "HAVING MAX(level) < 2"
    ),
    "a HAVING on a group": (
        "SELECT level, COUNT(*) FROM events WHERE {ok} GROUP BY level "
        "HAVING level <> -2147483648 ORDER BY COUNT(*) DESC"
    ),
    "a FILTER in HAVING": (
        "SELECT city, COUNT(*) FILTER (WHERE level > 0) FROM events WHERE {ok} "
        "GROUP BY city HAVING COUNT(*) FILTER (WHERE level > 0) > 20"
    ),
    "the largest rows": (
        "SELECT ts, city, level FROM events WHERE {ok} ORDER BY level DESC LIMIT 10"
    ),
}
LONGER = {
    "the end of the data": (
        "SELECT COUNT(*) FROM events WHERE NOT is_bot AND ts >= "
        "(SELECT MAX(ts) - 604800000 FROM events)"
    ),
    "the end of the data in a WITH": (
        "WITH ends AS (SELECT MAX(ts) AS last FROM events) SELECT COUNT(*) "
        "FROM events, ends WHERE NOT is_bot AND ts >= last - 604800000"
    ),
    "an average of counts": (
        "SELECT AVG(n) FROM (SELECT user_id, COUNT(*) AS n FROM events WHERE {ok} "
        "GROUP BY user_id) t"
    ),
    "a running total": (
        "SELECT day, SUM(COUNT(*)) OVER (ORDER BY day) FROM events WHERE {ok} "
        "GROUP BY day"
    ),
    "a column of a filter that * shows": (
        "SELECT * FROM (SELECT user_id, is_bot, SUM(amount) OVER (PARTITION BY "
        "user_id) AS total FROM events WHERE {since}) t"
    ),
    "a change from day to day": (
        "WITH days AS (SELECT day AS d, COUNT(*) AS n FROM events WHERE {ok} "
        "GROUP BY day) SELECT d, n - LAG(n) OVER (ORDER BY d) FROM days"
    ),
    "the first of each group": (
        "SELECT * FROM (SELECT country, city, COUNT(*) AS n, ROW_NUMBER() OVER "
        "(PARTITION BY country ORDER BY COUNT(*) DESC) AS r FROM events WHERE {ok} "
        "GROUP BY country, city) t WHERE r = 1"
    ),
    "columns from rows": (
        "SELECT city, MAX(CASE WHEN p = 'web' THEN n END), MAX(CASE WHEN p = 'ios' "
        "THEN n END) FROM (SELECT city, platform AS p, COUNT(*) AS n FROM events "
        "WHERE {ok} GROUP BY city, platform) t GROUP BY city"
    ),
    "one group divided by another": (
        "WITH a AS (SELECT city, COUNT(*) AS n FROM events WHERE {ok} GROUP BY city), "
        "b AS (SELECT city, COUNT(*) AS n FROM events WHERE {ok} AND level > 2 "
        "GROUP BY city) SELECT a.city, COALESCE(b.n, 0) * 1.0 / a.n FROM a "
        "LEFT JOIN b ON a.city = b.city"
    ),
    "only some groups": (
        "SELECT city, AVG(level) FROM events WHERE {ok} AND level > -9 AND city IN "
        "(SELECT city FROM events WHERE {ok} GROUP BY city HAVING COUNT(*) > 9) "
        "GROUP BY city"
    ),
    "an average of the largest": (
        "SELECT AVG(most), MAX(latest) FROM (SELECT city, MAX(level) AS most, "
        "MAX(ts) AS latest FROM events WHERE {ok} GROUP BY city) t WHERE most > -9"
    ),
    "a condition in the next step": (
        "WITH base AS (SELECT city, level AS l FROM events WHERE {ok}), "
        "known AS (SELECT city, l FROM base WHERE l <> -2147483648) "
        "SELECT city, AVG(l) FROM known GROUP BY city"
    ),
}


@pytest.mark.parametrize("sql", ORDINARY.values(), ids=ORDINARY)
def test_sql_without_a_mistake_runs(plain, checked, sql):
    for service in (plain, checked):
        assert kinds(service, sql) == []
        assert kinds(service, sql, is_multi_stage=True) == []


def test_having_can_name_a_long_output_many_times(checked):
    """Writing it out each time would take many seconds."""
    steps = [f"SUM(CASE WHEN level > {n} THEN 1 ELSE 0 END)" for n in range(200)]
    limits = " AND ".join(f"level < {n}" for n in range(400))
    sql = COUNT_AS_LEVEL.replace("COUNT(*)", " + ".join(steps))
    start = time.process_time()
    assert kinds(checked, sql.replace("level < 2", limits)) == []
    assert time.process_time() - start < 2


@pytest.mark.parametrize("sql", LONGER.values(), ids=LONGER)
def test_longer_sql_without_a_mistake_runs(plain, checked, sql):
    """Only the multi-stage engine can run these."""
    for service in (plain, checked):
        assert kinds(service, sql, is_multi_stage=True) == []


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT DISTINCT country FROM events",
        "SELECT country FROM events GROUP BY country",
        "SELECT * FROM events ORDER BY amount DESC LIMIT 10",
    ],
)
def test_a_list_from_all_of_time_is_found(checked, sql):
    assert "range" in kinds(checked, sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM events LIMIT 10",
        "SELECT ts, city, amount FROM events WHERE user_id = 7",
        "SELECT MIN(ts), MAX(ts) FROM events",
        "SELECT MAX(ts) FROM events WHERE ts < {end}",
        "SELECT MIN(ts), COUNT(*) FROM events WHERE ts IS NOT NULL",
        "SELECT COUNT(1), MIN(CAST(ts AS TIMESTAMP)) FROM events",
        "SELECT TODATETIME(MAX(ts + 3600000), 'yyyy-MM-dd') FROM events",
        "SELECT COUNT(*) FROM events WHERE ts IS NULL",
    ],
)
def test_a_look_at_the_table_itself_passes(checked, sql):
    """No number of these can be wrong, and they show which time to ask for."""
    assert kinds(checked, sql) == []


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT COUNT(*) FROM events WHERE ts < {end}",
        "SELECT SUM(amount) FROM events WHERE ts IS NOT NULL",
        "SELECT MAX(ts) FROM events WHERE platform = 'web'",
        "SELECT COUNT(DISTINCT ts) FROM events",
    ],
)
def test_a_number_about_some_rows_is_no_look_at_the_table(checked, sql):
    assert kinds(checked, sql) == ["range", "filter"]


def test_sql_may_leave_out_the_rows_without_a_time(checked):
    sql = "SELECT SUM(amount) FROM events WHERE {ok} AND ts IS NOT NULL"
    assert kinds(checked, sql) == []


@pytest.mark.parametrize(
    "definition",
    [None, requests.ConnectionError(ADDRESS), refused_by(requests, 401)],
    ids=["no table", "no controller", "no sign-in"],
)
def test_sql_runs_if_the_model_cant_be_compared_with_the_table(store, definition):
    """What the checks go by isn't there. A table that is closed needs none of it."""
    pinot = FakePinot(definitions={"events": definition})
    assert serve(pinot, events_model(policy=CHECK)).objections(NAIVE) == []
    assert serve(pinot, events_model(policy=REFUSE)).objections(NAIVE) != []


@pytest.mark.parametrize(
    ("definition", "why"),
    [(refused_by(requests, 403), "403 from"), (None, "Pinot has no table events")],
    ids=["no permission", "no table"],
)
def test_the_log_says_once_for_a_while_that_sql_runs_without_a_check(
    monkeypatch, caplog, definition, why
):
    clock = [0]
    monkeypatch.setattr("time.monotonic", lambda: clock[0])
    pinot = FakePinot(definitions={"events": definition})
    service = serve(pinot, events_model(policy=CHECK))
    for clock[0], times in ((0, 1), (300, 1), (601, 2)):
        assert service.objections(NAIVE) == []
        said = [item.getMessage() for item in caplog.records]
        assert len(said) == times
        assert "runs SQL on events without a check" in said[-1]
        assert why in said[-1]


def test_the_log_names_another_reason_right_away(caplog):
    pinot = FakePinot(definitions={"events": requests.ConnectionError("refused")})
    service = serve(pinot, events_model(policy=CHECK))
    for why in ("refused", "Pinot has no table events"):
        assert service.objections(NAIVE) == service.objections(NAIVE) == []
        [said] = [item.getMessage() for item in caplog.records]
        assert said.startswith("read_query runs SQL on events without a check: ")
        assert why in said
        caplog.clear()
        pinot.definitions["events"] = None


def test_each_model_decides_about_its_own_table(pinot):
    names = {"events": {}, "clicks": CHECK, "orders": REFUSE}
    for name in names:
        pinot.definitions[name] = events_table(name)
    models = [model_of(name, id=name, policy=policy) for name, policy in names.items()]
    service = serve(pinot, *models)
    sql = "SELECT SUM(amount) FROM {where}"
    assert kinds(service, sql, "events") == []
    assert kinds(service, sql, "clicks") == ["range", "filter"]
    assert "orders isn't open" in service.objections(write(sql, "orders"))[0]
    join = "SELECT SUM(e.amount) FROM events e JOIN orders o ON e.user_id = o.user_id"
    assert "orders isn't open" in service.objections(join)[0]
    pinot.hidden.update(names)
    assert service.objections(join) == service.objections(write(sql, "clicks")) == []


def test_the_strictest_model_of_a_table_decides(store):
    models = [
        events_model(id=rule, policy={"read_query": rule})
        for rule in ("check", "refuse", "allow")
    ]
    [closed, *_] = serve(store, *models).objections(NAIVE)
    assert "events isn't open" in closed


# How the server starts.


@pytest.fixture
def launch(pinot, monkeypatch):
    """Run the command of the server, up to where it would open a connection."""
    monkeypatch.setattr("mcp_pinot.config.load_dotenv", lambda **more: None)
    monkeypatch.setattr(server, "pinot_client", pinot)
    monkeypatch.setattr(server, "setup_logging", lambda: None)
    runs = []
    monkeypatch.setattr(server.mcp, "run", lambda **more: runs.append(more))
    monkeypatch.setattr(server.uvicorn, "run", lambda *args, **more: runs.append(more))

    def run(*arguments, setting=None):
        environment = {} if setting is None else {"MCP_SEMANTIC_MODELS": str(setting)}
        with patch.dict(os.environ, environment, clear=True):
            monkeypatch.setattr(server, "server_config", load_server_config())
            server.main([str(argument) for argument in arguments])

    run.runs = runs
    yield run
    server._serve_semantic_models(None)


@pytest.fixture
def folder(tmp_path):
    """Write model files into a new folder. A model is a dict, and a text is broken."""

    def make(name, **files):
        path = tmp_path / name
        path.mkdir()
        for stem, content in files.items():
            content = content if isinstance(content, str) else json.dumps(content)
            (path / f"{stem}.yaml").write_text(content)
        return path

    return make


BROKEN = "id: [events"
DRAFT = events_model(status="draft")


@pytest.mark.asyncio
async def test_a_file_or_a_folder_can_be_given_by_option_or_setting(launch, folder):
    models = folder("models", events=events_model())
    for path in (models, models / "events.yaml"):
        for arguments, setting in ((["--semantic-models", path], None), ([], path)):
            launch(*arguments, setting=setting)
            instructions, tools = await listed()
            assert instructions.startswith("events has metrics")
            assert TOOLS.keys() <= tools.keys()
    assert launch.runs == [{"transport": "stdio"}] * 4


@pytest.mark.asyncio
async def test_the_option_comes_before_the_setting(launch, folder):
    models = folder("models", events=events_model())
    clicks = folder("clicks", clicks=model_of("clicks", id="clicks"))
    launch("--semantic-models", clicks, setting=models)
    assert (await listed())[0].startswith("clicks has metrics")
    # Files that aren't used can't stop it.
    launch("--semantic-models", clicks, setting=folder("broken", events=BROKEN))
    assert len(launch.runs) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("setting", [None, "", "  "])
async def test_the_tools_are_off_without_a_model_file(launch, setting):
    launch(setting=setting)
    _, tools = await listed()
    assert not tools.keys() & TOOLS.keys()
    assert len(launch.runs) == 1


@pytest.mark.asyncio
async def test_an_empty_option_switches_the_models_off(launch, folder):
    models = folder("models", events=events_model())
    launch("--semantic-models", "", setting=models)
    _, tools = await listed()
    assert not tools.keys() & TOOLS.keys()


@pytest.mark.asyncio
async def test_a_change_of_a_file_counts_after_a_restart(launch, folder):
    models = folder("models", events=events_model())
    launch(setting=models)
    (models / "events.yaml").write_text(json.dumps(events_model(id="later")))
    for expected in ("events", "later"):
        found = await ask("find_metrics", {})
        [dataset] = found.structured_content["datasets"]
        assert dataset["id"] == expected
        launch(setting=models)


@pytest.mark.asyncio
async def test_files_that_cant_be_used_are_named_and_left_out(
    launch, folder, caplog, capsys
):
    later = events_model(id="later", status="draft")
    models = folder("models", events=events_model(), broken=BROKEN, later=later)
    launch("--semantic-models", models)
    assert len(launch.runs) == 1
    found = await ask("find_metrics", {})
    assert [item["id"] for item in found.structured_content["datasets"]] == ["events"]
    warnings = [record.getMessage() for record in caplog.records]
    assert any("broken.yaml" in item and "line 1" in item for item in warnings)
    assert any("later.yaml" in item and "draft" in item for item in warnings)
    assert not any("events.yaml" in item for item in warnings)
    # Clients read the protocol from there.
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize(
    ("files", "words"),
    [
        ({"events": BROKEN}, ["events.yaml", "line 1"]),
        ({"events": DRAFT}, ["events.yaml", "it is a draft"]),
        (
            {"events": DRAFT, "more": BROKEN, "other": {"id": "other"}},
            ["events.yaml: it is a draft", "more.yaml: line 1", "other.yaml: metrics"],
        ),
        ({}, ["no .yaml, .yml or .json file"]),
    ],
    ids=["a broken file", "a draft", "several", "no file"],
)
def test_a_server_without_a_usable_model_doesnt_start(launch, folder, files, words):
    models = folder("models", **files)
    for arguments, setting in ((["--semantic-models", models], None), ([], models)):
        with pytest.raises(SystemExit) as stopped:
            launch(*arguments, setting=setting)
        assert "None of the semantic models can be used" in str(stopped.value)
        assert all(word in str(stopped.value) for word in words)
    assert launch.runs == []


def test_a_path_that_isnt_there_is_named(launch, tmp_path):
    with pytest.raises(SystemExit, match=r"nowhere: there is no such file or folder"):
        launch("--semantic-models", tmp_path / "nowhere")
    assert launch.runs == []


def test_commands_for_models_run_without_a_server(launch, folder, capsys):
    models = folder("models", events=events_model())
    broken = folder("broken", events=BROKEN)
    for path, code, words in (
        (models, 0, "no errors"),
        (broken, 1, "events.yaml: can't be used"),
    ):
        with pytest.raises(SystemExit) as stopped:
            launch("semantic", "validate", path, setting=broken)
        assert stopped.value.code == code
        assert words in capsys.readouterr().out
    with pytest.raises(SystemExit) as stopped:
        launch("semantic")
    assert stopped.value.code == 2
    assert "mcp-pinot semantic" in capsys.readouterr().err
    assert launch.runs == []


def test_the_log_of_the_layer_is_a_part_of_the_log_of_the_server():
    """So it has the same form, and MCP_LOG_LEVEL counts for it."""
    for module in (engine, semantic_service):
        assert module.logger.name.startswith("mcp-pinot.")


@pytest.mark.asyncio
async def test_queries_carry_the_id_of_the_call(launch, folder, pinot):
    """So the logs of Pinot lead to the call that a client knows."""
    launch("--semantic-models", folder("models", events=events_model()))
    result = await ask("query_metrics", COUNT)
    call = result.meta["io.github.startreedata/mcp-pinot"]["request_id"]
    sent = {query.request_id for query in pinot.queries}
    assert sent
    assert all(item.startswith(call) for item in sent)
    assert result.structured_content["provenance"]["request_id"] in sent
    assert len(sent) == len(pinot.queries)


# The HTTP client.


def a_client(**changes):
    config = {
        "controller_url": "http://controller.test:9000",
        "broker_host": "broker.test",
        "broker_port": 8099,
        "broker_scheme": "http",
        "username": None,
        "password": None,
        "token": None,
        "database": "",
        "use_msqe": False,
        "request_timeout": 60,
        "connection_timeout": 60,
        "query_timeout": 60,
        "included_tables": None,
    }
    return PinotClient(PinotConfig(**(config | changes)))


ONE = {
    "resultTable": {
        "dataSchema": {"columnNames": ["n"], "columnDataTypes": ["LONG"]},
        "rows": [[9007199254740993]],
    }
}


@pytest.fixture
def broker(monkeypatch, broker_http):
    """Answer for a broker, and keep what it was asked."""
    state = SimpleNamespace(asked=[], status=200, body=json.dumps(ONE), error=None)

    def handle(request):
        state.asked.append(request)
        if state.error:
            raise state.error
        return broker_http.Response(state.status, content=state.body)

    class Local(broker_http.Client):
        def __init__(self, **more):
            super().__init__(transport=broker_http.MockTransport(handle), **more)

    monkeypatch.setattr(broker_http, "Client", Local)
    return state


def run(client, sql="SELECT 1", **changes):
    given = {
        "table": "events",
        "options": [],
        "timeout_ms": 10_000,
        "request_id": "a-1",
    }
    return client.run_generated_query(sql, **(given | changes))


@pytest.mark.parametrize(
    ("parameters", "audience"),
    [(None, "internal"), ({}, "tenant"), ({"tenant_id": "4242"}, "tenant")],
)
def test_agent_workload_and_tenant_parameter_reach_the_broker(
    broker, parameters, audience
):
    client = PinotClient(
        a_client(token="Bearer scoped").config,
        broker_parameters=parameters,
    )
    with deadlines.agent_budget():
        run(client)
    [request] = broker.asked
    url = "http://broker.test:8099/query/sql"
    assert str(request.url) == url + ("?tenant_id=4242" if parameters else "")
    options = json.loads(request.content)["queryOptions"].split(";")
    assert "sqlOptionsMode=REJECT" in options
    assert [opt for opt in options if opt.startswith("workloadName=")] == [
        f"workloadName=agents-{audience}"
    ]


def test_a_query_is_sent_as_written_with_its_options(broker):
    sql = "SELECT COUNT(*) AS \"100%%\" FROM events WHERE city = '%(x)s é'"
    client = a_client(database="shop", token="Bearer abc", use_msqe=True)
    answer = run(client, sql, options=["useMultistageEngine=false", "a=b"])
    [asked] = broker.asked
    assert (asked.method, str(asked.url)) == (
        "POST",
        "http://broker.test:8099/query/sql",
    )
    body = json.loads(asked.content)
    assert body["sql"] == sql
    options = body["queryOptions"].split(";")
    assert options[-2:] == ["useMultistageEngine=false", "a=b"]
    assert {
        "timeoutMs=10000",
        "clientQueryId=a-1",
        # Nothing in the SQL can change how it runs.
        "sqlOptionsMode=REJECT",
    } == set(options[:-2])
    assert asked.headers["X-Correlation-Id"] == "a-1"
    assert asked.headers["Authorization"] == "Bearer abc"
    assert asked.headers["database"] == "shop"
    assert (answer.columns, answer.rows) == (["n"], [[9007199254740993]])


@pytest.mark.parametrize(
    ("config", "timeout_ms", "pinot_stops", "connect", "read"),
    [
        ({}, 10_000, 10_000, 10, 15),
        ({}, 100, 100, 0.1, 5.1),
        ({}, 60_000, 59_000, 59, 60),
        ({"query_timeout": 3}, 10_000, 3000, 3, 8),
        ({"request_timeout": 5}, 60_000, 4500, 4.5, 5),
        ({"request_timeout": 5, "connection_timeout": 2}, 60_000, 4500, 2, 5),
    ],
)
def test_pinot_stops_before_the_client_does(
    broker, config, timeout_ms, pinot_stops, connect, read
):
    """Only Pinot can say which part of it did not finish."""
    run(a_client(**config), timeout_ms=timeout_ms)
    [asked] = broker.asked
    assert f"timeoutMs={pinot_stops};" in json.loads(asked.content)["queryOptions"]
    limits = asked.extensions["timeout"]
    assert limits["connect"] == pytest.approx(connect)
    assert limits["read"] == pytest.approx(read)
    assert limits["read"] > pinot_stops / 1000


@pytest.mark.parametrize("status", [302, 400, 401, 403, 404, 429, 500, 503])
def test_a_refused_query_is_sent_once_and_raised(broker, broker_http, status):
    broker.status = status
    with pytest.raises(broker_http.HTTPStatusError) as failed:
        run(a_client())
    assert failed.value.response.status_code == status
    assert len(broker.asked) == 1


@pytest.mark.parametrize("name", ["ConnectError", "ReadTimeout", "RemoteProtocolError"])
def test_a_query_without_an_answer_is_sent_once(broker, broker_http, name):
    broker.error = getattr(broker_http, name)("gone")
    with pytest.raises(getattr(broker_http, name)):
        run(a_client())
    assert len(broker.asked) == 1


def changed(**changes):
    """Write an answer with a part of its table replaced."""
    table = ONE["resultTable"]
    return json.dumps({"resultTable": table | changes})


UNREAD = {
    "a page": "<html>Sign in</html>",
    "nothing": "",
    "half an answer": json.dumps(ONE)[:-20],
    "not text": b"\xff\xfe\x00",
    "a list": "[]",
    "null": "null",
    "too deep": "[" * 100_000,
    "errors as text": '{"exceptions": "boom"}',
    "no columns": changed(dataSchema=None),
    "more columns than types": changed(
        dataSchema={"columnNames": ["n", "m"], "columnDataTypes": ["LONG"]},
        rows=[[1, 2]],
    ),
    "rows that aren't a list": changed(rows=5),
    "a row that isn't a list": changed(rows=[5]),
    "a row that is too short": changed(rows=[[1], []]),
}


@pytest.mark.parametrize("body", UNREAD.values(), ids=UNREAD)
def test_an_answer_in_another_form_is_malformed(broker, body):
    broker.body = body
    with pytest.raises(MalformedAnswerError) as failed:
        run(a_client())
    assert "Sign in" not in str(failed.value)
    assert len(broker.asked) == 1


def test_errors_and_gaps_in_an_answer_are_passed_on(broker):
    """The caller decides what an answer is worth, so nothing is left out here."""
    broken = [{"errorCode": 427, "message": "1 server didn't answer"}]
    broker.body = json.dumps(ONE | {"exceptions": broken, "partialResult": True})
    answer = run(a_client())
    assert answer.exceptions == broken
    assert answer.raw_response["partialResult"] is True
    assert answer.rows == ONE["resultTable"]["rows"]


@pytest.fixture
def controller(monkeypatch):
    """Answer for a controller, and keep what it was asked."""
    state = SimpleNamespace(asked=[], status=200, body="{}", error=None)

    def get(url, **more):
        state.asked.append((url, more))
        if state.error:
            raise state.error
        response = requests.Response()
        response.url, response.status_code = url, state.status
        response._content = state.body.encode()
        return response

    monkeypatch.setattr("mcp_pinot.pinot_client.requests.get", get)
    return state


def test_agent_http_requests_share_the_remaining_budget(
    controller, broker, monkeypatch
):
    client = a_client()
    now = [100.0]
    monkeypatch.setattr("time.monotonic", lambda: now[0])
    controller.body = json.dumps(events_table())
    with deadlines.agent_budget():
        now[0] += 2
        client.get_table_definition("events")
        assert sum(controller.asked[0][1]["timeout"]) <= 2.5
        now[0] += 1
        run(client)
        limits = broker.asked[0].extensions["timeout"]
        assert limits["connect"] + limits["read"] <= 1.5
        now[0] += 1.5
        with pytest.raises(requests.Timeout):
            client.get_table_definition("events")
        with pytest.raises(requests.Timeout):
            run(client)
        assert len(controller.asked) == len(broker.asked) == 1


def test_a_definition_is_read_from_the_controller(controller):
    definition = events_table()
    controller.body = json.dumps(definition)
    client = a_client(database="shop", controller_token="Bearer c")
    assert client.get_table_definition("events") == definition
    [(url, more)] = controller.asked
    assert url == "http://controller.test:9000/tableConfigs/events"
    assert more["headers"]["Authorization"] == "Bearer c"
    assert more["headers"]["database"] == "shop"


@pytest.mark.parametrize(
    "config", [{}, {"request_timeout": 2}, {"connection_timeout": 2}]
)
def test_a_definition_is_waited_for_ten_seconds_at_most(controller, config):
    a_client(**config).get_table_definition("events")
    [(_, more)] = controller.asked
    connect, read = more["timeout"]
    assert 0 < connect <= config.get("connection_timeout", 60)
    assert 0 < read <= config.get("request_timeout", 60)
    assert connect + read <= 10


@pytest.mark.parametrize("status", [500, 404])
@pytest.mark.parametrize(
    "said",
    [
        "'schema' cannot be null in TableConfigs",
        "Schema does not exist for table events Use POST to create it first.",
    ],
    ids=["Pinot 1.3", "Pinot 1.4"],
)
def test_a_table_that_isnt_there_has_no_definition(controller, status, said):
    controller.status = status
    controller.body = json.dumps({"code": status, "error": said})
    assert a_client().get_table_definition("events") is None


@pytest.mark.parametrize(
    ("status", "body"),
    [
        (401, "Unauthorized"),
        (403, "Permission is denied for access 'READ'"),
        # So Pinot answers to an address that it doesn't have, and so a proxy does.
        (404, '{"code":404,"error":"HTTP 404 Not Found"}'),
        (404, "<html>This page does not exist.</html>"),
        (500, "The connection to ZooKeeper is lost"),
        (503, ""),
        (403, "The user reader does not exist"),
    ],
)
def test_other_errors_dont_mean_that_a_table_is_missing(controller, status, body):
    controller.status, controller.body = status, body
    with pytest.raises(requests.HTTPError) as failed:
        a_client().get_table_definition("events")
    assert failed.value.response.status_code == status
    assert len(controller.asked) == 1


@pytest.mark.parametrize("body", ["<html>Sign in</html>", '"events"', "[]", "null"])
def test_an_answer_that_is_no_definition_doesnt_mean_that_a_table_is_missing(
    controller, body
):
    controller.body = body
    with pytest.raises(requests.exceptions.InvalidJSONError):
        a_client().get_table_definition("events")


def test_a_controller_that_doesnt_answer_isnt_a_missing_table(controller):
    for controller.error in (requests.ConnectionError(), requests.Timeout()):
        with pytest.raises(type(controller.error)):
            a_client().get_table_definition("events")


@pytest.mark.parametrize(
    ("patterns", "visible"),
    [
        (None, True),
        ([], True),
        (["events"], True),
        (["clicks", "ev*"], True),
        (["clicks"], False),
        (["event"], False),
        (["events_*"], False),
        (["default.events"], True),
        (["shop.*"], False),
    ],
)
def test_the_table_filter_decides_what_is_visible(
    broker, controller, patterns, visible
):
    client = a_client(included_tables=patterns)
    assert client.is_table_visible("events") is visible
    if visible:
        run(client)
        assert client.get_table_definition("events") == {}
    else:
        with pytest.raises(ValueError, match="events"):
            run(client)
        with pytest.raises(ValueError, match="events"):
            client.get_table_definition("events")
        assert broker.asked == controller.asked == []
