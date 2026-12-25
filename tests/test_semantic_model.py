"""Model files: what may be in them, how their parts fit, and what the guide says."""

from collections.abc import Iterator, Mapping
from functools import cache
import json
import os
from pathlib import Path
import random
import re
from typing import Any

import pytest
from semantic_pinot import (
    DAY,
    END,
    FakePinot,
    events,
    events_model,
    events_pinot,
    events_table,
    ms,
    serve,
)
from semantic_pinot import table as pinot_table
import yaml

from mcp_pinot.semantic.cli import main
from mcp_pinot.semantic.expressions import adds_up, evaluate, parse
from mcp_pinot.semantic.loader import Loaded, ModelError, load_models
from mcp_pinot.semantic.model import Model, Policy
from mcp_pinot.semantic.request import (
    DescribeRequest,
    FindRequest,
    LookupRequest,
    QueryRequest,
    VerifiedRequest,
)
from mcp_pinot.semantic.service import Service
from mcp_pinot.semantic.templates import prepare

ROOT = Path(__file__).parents[1]
GUIDE = (ROOT / "docs/semantic-layer.md").read_text(encoding="utf-8")
EXAMPLES = ROOT / "examples/semantic_models"
AIRLINE = (EXAMPLES / "airline_stats.yaml").read_text(encoding="utf-8")
BY_LEVEL = """
SELECT "level" AS "step", COUNT(*) AS "n"
FROM "events"
WHERE {{time_range}} AND {{default_filters}}
  AND "city" IN ({{city}}) AND "level" >= {{least}}
GROUP BY "level"
ORDER BY "level"
LIMIT {{limit}}
"""
SAVED, WRITTEN = "verified_queries[top_cities]", "verified_queries[by_level]"


def model(changes: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Write a model that has every part of the format, with some parts changed."""
    whole = events_model(
        policy={"max_time_range": "P60D", "grain_limits": {"hour": "P7D"}},
        rules=[{"id": "late", "text": "Rows can be late.", "applies_to": ["revenue"]}],
        verified_queries=[
            {
                "id": "top_cities",
                "question": "Which cities have the most events?",
                "parameters": [
                    {"name": "country", "dimension": "country", "required": False}
                ],
                "request": {
                    "metrics": ["event_count"],
                    "dimensions": ["city"],
                    "filters": [{"dimension": "platform", "values": ["mobile"]}],
                    "time": {"grain": "total"},
                    "order_by": [{"metric": "event_count"}],
                    "having": [{"metric": "event_count", "op": "gt", "value": 1}],
                    "limit": 10,
                },
                "verified": {"by": "growth-data", "at": "2026-12-18"},
            },
            {
                "id": "by_level",
                "question": "How do the events of a city split by level?",
                "parameters": [
                    {"name": "city", "dimension": "city"},
                    {"name": "least", "type": "integer", "minimum": -3, "maximum": 3},
                ],
                "sql": BY_LEVEL,
                "columns": [{"name": "n", "unit": "events"}],
                "verified": {"by": "growth-data", "at": "2026-12-18"},
            },
        ],
    )
    whole["dataset"]["time"] |= {
        "completeness_lag": "PT15M",
        "batch_grain": "day",
        "bucket_columns": [{"column": "day", "grain": "day"}],
        "default_range": {"last": 7, "unit": "day"},
    }
    return changed(whole, changes or {})


def changed(whole: dict[str, Any], changes: Mapping[str, Any]) -> dict[str, Any]:
    """Change parts of a model, each named by its place, as a problem names it.

    An item that a list doesn't have is added, and ``...`` leaves a part out.
    """
    for place, value in changes.items():
        *way, last = re.findall(r"\w+", place)
        part: Any = whole
        for step in way:
            part = part[position(part, step)]
        key = position(part, last)
        if value is ...:
            part.pop(key, None) if isinstance(part, dict) else part.pop(key)
        elif isinstance(part, list) and key == len(part):
            part.append(value)
        else:
            part[key] = value
    return whole


def position(part: Any, step: str) -> Any:
    """Find an item of a list by its id, name or number, or else the list's end."""
    if isinstance(part, dict):
        return step
    names = [item.get("id") or item.get("name") for item in part]
    if step in names:
        return names.index(step)
    return int(step) - 1 if step.isdigit() else len(part)


def about(problem: str, place: str) -> bool:
    """Tell whether a problem names a place, or at least the part that it is in."""
    where, item = problem.split(": ")[0], re.match(r"[\w.]+\[\w+\]", place)[0]
    return place.startswith(where) and where.startswith(item)


def save(folder: Path, content: Any, name: str = "model.json") -> Path:
    """Write one file, a model as JSON."""
    if isinstance(content, dict):
        content = json.dumps(content, default=str)
    data = content.encode() if isinstance(content, str) else content
    (folder / name).write_bytes(data)
    return folder / name


def load(folder: Path, content: Any, name: str = "model.json") -> Loaded:
    """Write one file, and load it."""
    return load_models(save(folder, content, name))


@pytest.fixture
def loaded(tmp_path):
    """Load the model with some parts changed."""

    def read(changes: Mapping[str, Any]) -> Model:
        found = load(tmp_path, model(changes))
        assert found.problems == {}
        return found.models["model.json"]

    return read


@pytest.fixture
def problems(tmp_path):
    """List the problems of the model with some parts changed."""

    def read(changes: Mapping[str, Any]) -> list[str]:
        found = load(tmp_path, model(changes))
        assert len(found.models) + len(found.problems) == 1
        return [*found.problems.get("model.json", ())]

    return read


TWO_DAYS = {"start": "2026-11-02T00:00:00Z", "end": "2026-11-04T00:00:00Z"}


def computed(metric: str, changes: Mapping[str, Any]) -> float:
    """Ask for a number of two days, from the model with some parts changed."""
    asked = {"dataset": "events", "metrics": [metric], "time": TWO_DAYS}
    service = serve(events_pinot(), model(changes))
    result = service.query_metrics(QueryRequest.model_validate(asked))
    [[value]] = result.content["rows"]
    return value


@cache
def rows_of_two_days() -> list[dict[str, Any]]:
    start, end = ms("2026-11-02T00:00:00"), ms("2026-11-04T00:00:00")
    return [row for row in events() if start <= row["ts"] < end and not row["is_bot"]]


# The guide.

SCHEMA = Model.model_json_schema()
PARTS = SCHEMA["$defs"]
# The parts that have a table in the guide, and where the model above has one.
TABLES = {
    "### `dataset`": ("Dataset", "dataset"),
    "### `dataset.time`": ("TimeColumn", "dataset.time"),
    "### `dimensions`": ("Dimension", "dimensions[city]"),
    "### `measures`": ("Measure", "measures[best]"),
    "### `metrics`": ("Metric", "metrics[best_score]"),
    "### `rules` and `policy`": ("Policy", "policy"),
}


def section(heading: str) -> str:
    """Return the text under a heading of the guide, up to the next one of its level."""
    text = GUIDE.split(f"\n{heading}\n", 1)[1]
    return re.split(rf"\n#{{1,{heading.index(' ')}}} ", text)[0]


def blocks(language: str, text: str = GUIDE) -> list[str]:
    return re.findall(rf"^```{language}\n(.*?)^```", text, re.DOTALL | re.MULTILINE)


def table(heading: str) -> dict[str, str]:
    """Read the table under a heading: its keys, each with its default."""
    found = {}
    for line in section(heading).splitlines():
        if re.match(r"\| `\w+`(, `\w+`)* \|", line):
            keys, default = (cell.strip() for cell in line.split("|")[1:3])
            names = re.findall(r"\w+", keys)
            defaults = default.split(", ") if "`, `" in default else [default]
            found |= zip(names, defaults * (len(names) // len(defaults)), strict=True)
    return found


def written_defaults() -> Iterator[tuple[str, Any]]:
    """List the defaults that the tables of the guide name, each with its place."""
    # These stand for what happens without the key, and are tested on their own.
    apart = {"grain_limits", "compression", "log2m"}
    for heading, (_, place) in TABLES.items():
        for key, default in table(heading).items():
            if default.endswith(" MiB"):
                yield f"{place}.{key}", int(default.split()[0]) * 1024 * 1024
            elif default.startswith("`") and key not in apart:
                yield f"{place}.{key}", yaml.safe_load(default.strip("`"))


def test_the_models_in_the_guide_load(tmp_path):
    whole, *parts = blocks("yaml", section("## Model file"))
    assert load(tmp_path, whole, "guide.yaml").problems == {}
    assert parts
    for part in parts:
        # A part of a model takes the place of the same part in the example.
        keys = tuple(re.findall(r"^\w+:", part, re.MULTILINE))
        old = re.split(r"^(?=\w+:)", AIRLINE, flags=re.MULTILINE)
        text = "".join(piece for piece in old if not piece.startswith(keys)) + part
        assert load(tmp_path, text, "guide.yaml").problems == {}


@pytest.mark.parametrize(
    ("place", "quoted"),
    [
        ("dataset.time.bucket_columns", "[{column: event_day, grain: day}]"),
        ("dataset.time.default_range", "{last: 7, unit: day}"),
        ("dimensions[origin].value_aliases", "{Delta: DL, mobile: [ios, android]}"),
        ("measures[arrivals].filters", "[{dimension: cancelled, values: [1]}]"),
        ("policy.grain_limits", "{5m: P1D, 15m: P3D, hour: P14D}"),
        ("rules[delays]", "{id: delays, text: Diverted flights have no arrival delay"),
        ("verified_queries[busiest_routes].verified", "{by: web-team, at: 2026-12-18}"),
    ],
)
def test_a_piece_that_the_guide_quotes_fits_its_place(place, quoted, tmp_path):
    [piece] = re.findall(rf"`(?:\w+: )?({re.escape(quoted)}[^`]*)`", GUIDE)
    whole = changed(yaml.safe_load(AIRLINE), {place: yaml.safe_load(piece)})
    assert load(tmp_path, whole).problems == {}


@pytest.mark.parametrize("heading", TABLES)
def test_a_table_of_the_guide_has_every_key_and_no_other(heading):
    part, documented = PARTS[TABLES[heading][0]], table(heading)
    assert documented.keys() == part["properties"].keys()
    required = {key for key, default in documented.items() if default == "required"}
    assert required == {*part.get("required", ())}


def test_the_guide_shows_the_keys_that_have_no_table():
    code = " ".join(re.findall(r"```.*?```|`[^`]+`", GUIDE, re.DOTALL))
    tabled = {name for name, _ in TABLES.values()}
    others = [SCHEMA, *(part for name, part in PARTS.items() if name not in tabled)]
    keys = {key for part in others for key in part["properties"]}
    assert keys <= {*re.findall(r"\w+", code)}


@pytest.mark.parametrize(
    ("place", "value"),
    [*written_defaults(), ("dataset.time.completeness_lag", "PT0S")],
)
def test_a_default_in_the_guide_is_what_leaving_it_out_means(place, value, loaded):
    assert loaded({place: value}).hash == loaded({place: ...}).hash


def test_the_precision_in_the_guide_is_the_one_that_pinot_is_asked_for():
    said = table("### `measures`")
    compression, log2m = said["compression"].strip("`"), said["log2m"].strip("`")
    pinot = events_pinot()
    asked = {
        "dataset": "events",
        "metrics": ["p95_duration", "active_users"],
        "time": {"last": 7, "unit": "day"},
    }
    serve(pinot).query_metrics(QueryRequest.model_validate(asked))
    assert f'"duration_ms", 95, {compression})' in pinot.queries[-1].sql
    assert f'"user_id", {log2m})' in pinot.queries[-1].sql


@pytest.mark.parametrize(("op", "meant"), [("eq", "in"), ("ne", "not_in")])
def test_several_values_change_an_operator_as_the_guide_says(op, meant):
    assert f"`{op}` means `{meant}`" in GUIDE
    counts = []
    for name in (op, meant):
        rule = {"dimension": "platform", "op": name, "values": ["web", "ios"]}
        changes = {"measures[all_events].filters": [rule]}
        counts.append(computed("event_count", changes))
    assert counts[0] == counts[1] < len(rows_of_two_days())


def test_the_requests_in_the_guide_fit_the_example():
    loaded = load_models(EXAMPLES)
    assert loaded.problems == {}
    example = loaded.models["airline_stats.yaml"]
    [arguments] = blocks("json")
    [command] = [text for text in blocks("bash") if "semantic query" in text]
    shorter = json.loads(command[command.index("{") : command.rindex("}") + 1])
    for request in (json.loads(arguments), {"dataset": example.id} | shorter):
        asked = QueryRequest.model_validate(request)
        assert asked.dataset == example.id
        assert {*asked.metrics} <= example.metric.keys()
        assert {*asked.dimensions} <= example.dimension.keys()


def test_the_guide_has_a_request_for_each_tool_that_works(airline):
    kinds = {
        "find_metrics": FindRequest,
        "describe_dataset": DescribeRequest,
        "lookup_values": LookupRequest,
        "query_metrics": QueryRequest,
        "run_verified_query": VerifiedRequest,
    }
    written = r"^- `(\w+)`: `(\{.*?\})`$"
    requests = re.findall(written, section("## Tools"), re.DOTALL | re.MULTILINE)
    assert [tool for tool, _ in requests] == [*kinds]
    for tool, request in requests:
        asked = kinds[tool].model_validate_json(request)
        assert getattr(airline, tool)(asked).content["status"] == "complete"


# The example.


@pytest.fixture
def airline() -> Service:
    """Serve the example with five flights, stored as airlineStats does it."""
    return airline_at(ms("2014-02-01T00:00:00"))


def airline_at(now: int) -> Service:
    """Serve the five flights of 2014-01-31 at some time."""
    texts = ["Carrier", "Origin", "OriginState", "Dest", "CancellationCode", "TailNum"]
    numbers = ["Cancelled", "ArrDelay", "ArrDel15", "DepDelay"]
    columns = dict.fromkeys(texts, "STRING") | dict.fromkeys(numbers, "INT")
    days = {"DaysSinceEpoch": {"dataType": "INT", "format": "1:DAYS:EPOCH"}}
    rows = [
        {"ArrDelay": 4, "ArrDel15": 0, "DepDelay": 1},
        {"ArrDelay": 30, "ArrDel15": 1, "DepDelay": 8},
        # One was diverted, one cancelled before it left, and one after that.
        {"DepDelay": 15},
        {"Cancelled": 1, "CancellationCode": "B"},
        {"Cancelled": 1, "CancellationCode": "A", "DepDelay": 40},
    ]
    pinot = FakePinot()
    pinot.add(
        pinot_table("airlineStats", columns, times=days, nulls=False),
        [{"DaysSinceEpoch": 16101, "Cancelled": 0} | row for row in rows],
    )
    return Service(load_models(EXAMPLES), pinot, now=lambda: now)


def test_the_example_is_not_complete_as_of_a_time_after_its_data():
    service = airline_at(ms("2014-02-05T00:00:00"))
    asked = {
        "dataset": "airline_stats",
        "metrics": ["total_flights"],
        "time": {"last": 7, "unit": "day"},
    }

    def ask(**more: Any) -> dict[str, Any]:
        request = QueryRequest.model_validate(asked | more)
        return service.query_metrics(request).content

    # The last day of the data is 2014-01-31, so it is complete up to February.
    first = ask()
    complete = "2014-02-01T00:00:00Z"
    assert (first["status"], first["rows"]) == ("complete", [[5]])
    assert first["time"]["data_through"] == first["as_of"] == complete
    later = ask(as_of="2014-02-03T00:00:00Z")
    [reason] = later["refusal"]["reasons"]
    assert (reason["code"], reason["limit"]) == ("PARAMETER_INVALID", complete)
    assert not {"rows", "time", "as_of"} & later.keys()
    again = ask(as_of=first["as_of"])
    assert (again["status"], again["rows"]) == ("complete", [[5]])
    assert again["time"] == first["time"]


@pytest.fixture
def flights(airline):
    """Ask the example about these flights."""

    def ask(metric: str, **request: Any) -> dict[str, Any]:
        asked = {"dataset": "airline_stats", "metrics": [metric]}
        asked |= {"time": {"last": 1, "unit": "day"}} | request
        return airline.query_metrics(QueryRequest.model_validate(asked)).content

    return ask


@pytest.mark.parametrize(
    ("metric", "value", "rules"),
    [
        ("late_flights", 1, []),
        ("late_arrival_rate", 1 / 2, []),
        ("cancellation_rate", 2 / 5, []),
        ("avg_arrival_delay", 17, ["arrivals_only"]),
        ("p95_arrival_delay", 30, ["arrivals_only"]),
        ("avg_departure_delay", 16, ["cancelled_before_departure"]),
    ],
)
def test_the_example_leaves_out_what_its_rules_say(flights, metric, value, rules):
    answer = flights(metric)
    assert answer["rows"] == [[pytest.approx(value)]]
    said = {rule["text"]: rule["id"] for rule in yaml.safe_load(AIRLINE)["rules"]}
    assert [said[text] for text in answer.get("notices", []) if text in said] == rules


def test_the_example_says_how_to_get_the_share_of_a_reason(flights):
    weather = {"filters": {"cancellation_reason": ["weather"]}}
    rate = flights("cancellation_rate", **weather)
    assert rate["rows"] == [[1]]
    advice = "divide cancelled_flights with the reason by total_flights without it"
    assert any(advice in text for text in rate["notices"])
    [[cancelled]] = flights("cancelled_flights", **weather)["rows"]
    [[every]] = flights("total_flights")["rows"]
    assert (cancelled, every) == (1, 5)


# Files and folders.


def test_a_model_is_the_same_in_every_format_and_order(tmp_path):
    def backwards(part: Any) -> Any:
        if isinstance(part, dict):
            return {key: backwards(part[key]) for key in reversed(part)}
        return [*map(backwards, part)] if isinstance(part, list) else part

    block = yaml.safe_dump(model(), sort_keys=False)
    files = {
        "block.yaml": block,
        "sorted.yml": yaml.safe_dump(model(), sort_keys=True),
        "flow.YAML": yaml.safe_dump(model(), default_flow_style=True),
        "comments.yaml": "# Ours.\n---\n" + block.replace("\nowner", "  # New.\nowner"),
        "windows.yaml": b"\xef\xbb\xbf" + block.replace("\n", "\r\n").encode(),
        "plain.json": json.dumps(model()),
        "backwards.JSON": b"\xef\xbb\xbf" + json.dumps(backwards(model())).encode(),
    }
    hashes = set()
    for name, content in files.items():
        found = load(tmp_path, content, name)
        assert found.problems == {}
        hashes.add(found.models[name].hash)
    assert len(hashes) == 1


def test_a_folder_gives_its_own_model_files_and_nothing_else(tmp_path):
    (tmp_path / "inner").mkdir()
    (tmp_path / "folder.yaml").mkdir()
    used = ["a.yaml", "b.yml", "c.JSON"]
    for name in [*used, "d.txt", ".e.yaml", "inner/f.yaml"]:
        save(tmp_path, model({"id": re.sub(r"\W", "", name.lower())}), name)
    found = load_models(tmp_path)
    assert [*found.models] == used
    assert found.problems == {}


@pytest.mark.skipif(os.name == "nt", reason="links need a special right there")
def test_a_mounted_folder_of_links_gives_each_model_once(tmp_path):
    # This is how Kubernetes mounts a ConfigMap.
    (tmp_path / "..2026_12_18").mkdir()
    save(tmp_path / "..2026_12_18", model(), "events.json")
    (tmp_path / "..data").symlink_to("..2026_12_18")
    (tmp_path / "events.json").symlink_to("..data/events.json")
    found = load_models(tmp_path)
    assert [*found.models] == ["events.json"]
    assert found.problems == {}


@pytest.mark.parametrize(
    ("names", "says"),
    [
        ([], "no .yaml, .yml or .json file"),
        (["notes.md", ".hidden.yaml"], "no .yaml, .yml or .json file"),
        ([f"{number}.yaml" for number in range(201)], "more than 200"),
    ],
    ids=["empty", "other files", "too many"],
)
def test_a_folder_that_cannot_work_says_why(names, says, tmp_path):
    for name in names:
        (tmp_path / name).touch()
    with pytest.raises(ModelError) as error:
        load_models(tmp_path)
    assert str(tmp_path) in str(error.value)
    assert says in str(error.value)


def test_a_path_that_does_not_exist_is_named(tmp_path):
    with pytest.raises(ModelError, match=r"none\.yaml: there is no such file"):
        load_models(tmp_path / "none.yaml")


def test_the_most_files_and_the_largest_file_are_still_read(tmp_path):
    for number in range(199):
        (tmp_path / f"{number}.json").touch()
    (tmp_path / "largest.json").write_text(json.dumps(model()).ljust(1024 * 1024))
    found = load_models(tmp_path)
    assert [*found.models] == ["largest.json"]
    assert len(found.problems) == 199


BROKEN_YAML = {
    "a key twice": ("id: a\nowner: b\n'id': c", "line 3, column 1: id is written"),
    "an inner key twice": ("a:\n  - b: 1\n    b: 2", "line 3, column 5: b is written"),
    "an alias": ("id: &x a\nowner: *x", "line 2, column 8: aliases"),
    "a merged key": ("<<: {id: a}", "<<: is not a key"),
    "two documents": ("id: a\n---\nid: b", "line 2, column 1"),
    "a tab": ("dataset:\n\ttable: a", "line 2, column 1"),
    "an open quote": ('id: a\nowner: "b', "line 2, column 10"),
    "an open bracket": ("a: [b, c\nid: d", "line 2, column 3"),
    "a list as a key": ("id: a\n? [b]\n: c", "line 2, column 3: a key has to be text"),
    "an unknown tag": ("id: a\nowner: !team b", "line 2, column 8"),
    "nothing": ("", "keys and values"),
    "only a comment": ("# later", "keys and values"),
    "a list": ("- id: a", "keys and values"),
    "a text": ("later", "keys and values"),
    "too deep": ("[" * 1000, "nested too deeply"),
    "Latin-1": ("owner: Zürich".encode("latin-1"), "can't be read"),
    "UTF-16": ("id: a".encode("utf-16"), "can't be read"),
}
BROKEN_JSON = {
    "too large": (" " * (1024 * 1024 + 1), "larger than 1048576 bytes"),
    "nothing": ("", "line 1 column 1"),
    "a list": ("[]", "keys and values"),
    "a comma too few": ('{\n"id": "a"\n"owner": "b"}', "line 3 column 1"),
    "a key twice": ('{"id": "a", "id": "a"}', "id is written twice"),
    "NaN": ('{"scale": NaN}', "NaN is not a number"),
    "infinity": ('{"scale": -Infinity}', "-Infinity is not a number"),
    "too deep": ("[" * 1_000_000, "nested too deeply"),
}


@pytest.mark.parametrize(
    ("name", "content", "says"),
    [
        *(("a.yaml", *case) for case in BROKEN_YAML.values()),
        *(("a.json", *case) for case in BROKEN_JSON.values()),
    ],
    ids=[*BROKEN_YAML, *(f"JSON, {case}" for case in BROKEN_JSON)],
)
def test_a_broken_file_says_why_and_leaves_the_others_in_use(
    name, content, says, tmp_path
):
    save(tmp_path, model(), "good.json")
    save(tmp_path, content, name)
    found = load_models(tmp_path)
    assert [*found.models] == ["good.json"]
    assert [*found.problems] == [name]
    assert says in "\n".join(found.problems[name])


@pytest.mark.parametrize(
    "value", ["!!bool maybe", "!!int ''", "!!float ''", "!!timestamp now", "!!map [a]"]
)
def test_a_value_that_does_not_fit_its_tag_is_a_problem_of_its_file(value, tmp_path):
    save(tmp_path, model(), "good.json")
    (tmp_path / "bad.yaml").write_text(f"owner: {value}")
    found = load_models(tmp_path)
    assert [*found.models] == ["good.json"]
    assert [*found.problems] == ["bad.yaml"]


@pytest.mark.parametrize(
    ("name", "content"),
    [
        ("a.json", '{"measures": [{"id": "a", "id": "b"}]}'),
        ("a.json", '{"metrics": [{"scale": NaN}]}'),
        ("a.yaml", "id: a\nowner: b\x07"),
        ("a.yaml", "id: a\nowner: !!int b"),
    ],
)
def test_a_problem_in_a_file_says_where(name, content, tmp_path):
    [problem] = load(tmp_path, content, name).problems[name]
    assert re.search(r"(line|position|character) \d|measures|metrics|owner", problem)


def proposed(text: str, **dataset: str) -> str:
    """Write a model in the syntax of the proposal: psm instead of format, and more."""
    text = text.replace("format: pinot.semantic/v0", "psm: pinot.semantic/v0")
    extra = "".join(f"\n  {key}: {value}" for key, value in dataset.items())
    return text.replace("\ndataset:", f"\ndataset:{extra}", 1).replace(
        "    zone: UTC", "    zone: UTC\n    week_start: monday\n    profile: daily", 1
    )


def test_a_model_in_the_syntax_of_the_proposal_says_how_to_move_it(tmp_path):
    # Like airline_stats.psm.yaml, which is for all tenants.
    text = proposed(AIRLINE, tenant="null", lock="schema")
    assert yaml.safe_load(text)["dataset"]["tenant"] is None
    problems = load(tmp_path, text, "airline_stats.psm.yaml").problems
    first, *rest = problems["airline_stats.psm.yaml"]
    assert first.startswith("psm: this is the syntax of the proposal")
    assert "format: pinot.semantic/v0" in first
    assert "examples/semantic_models/airline_stats.yaml" in first
    assert "#models-in-the-proposal-syntax" in first
    assert "\n### Models in the proposal syntax\n" in GUIDE
    assert "semantic sync" in rest[0] and "--semantic-lock" in rest[0]
    assert [problem.split(":")[0] for problem in rest] == [
        "dataset.lock",
        "dataset.time.week_start",
        "dataset.time.profile",
    ]
    # Without what the proposal adds, the same file is the example again.
    assert yaml.safe_load(AIRLINE)["format"] == "pinot.semantic/v0"
    assert load(tmp_path, AIRLINE, "airline_stats.yaml").problems == {}


@pytest.mark.parametrize("name", ["product_events.psm.yaml", "product_events.json"])
def test_a_model_for_one_tenant_is_not_served_without_its_tenant(name, tmp_path):
    # Like product_events.psm.yaml, which also has format's keys right otherwise.
    whole = model()
    whole["psm"] = whole.pop("format")
    whole["dataset"] |= {"tenant": "acme", "lock": True}
    content = json.dumps(whole) if name.endswith(".json") else yaml.safe_dump(whole)
    found = load(tmp_path, content, name)
    assert found.models == {}
    [tenant] = [line for line in found.problems[name] if "tenant" in line]
    assert tenant.startswith("dataset.tenant: a model for one tenant isn't supported")
    # Also when psm is renamed, the tenant isn't dropped.
    whole["format"] = whole.pop("psm")
    found = load(tmp_path, whole)
    assert found.models == {}
    said = found.problems["model.json"]
    assert any(line.startswith("dataset.tenant: is not a key") for line in said)


def test_other_files_keep_the_usual_problems(tmp_path):
    whole = model()
    del whole["format"]
    whole["dataset"]["tenant"] = "acme"
    problems = load(tmp_path, whole).problems["model.json"]
    assert "format: is required" in problems
    assert any(line.startswith("dataset.tenant: is not a key") for line in problems)
    assert not any("proposal" in line for line in problems)


@pytest.fixture
def lock():
    """Take away the right to read a file or a folder while a test runs."""
    locked = []

    def take(path: Path) -> None:
        path.chmod(0)
        locked.append(path)
        if os.access(path, os.R_OK):
            pytest.skip("this user can read everything")

    yield take
    for path in locked:
        path.chmod(0o700)


def test_a_file_that_cannot_be_read_leaves_the_others_in_use(lock, tmp_path):
    for name in ("closed.json", "open.json"):
        save(tmp_path, model(), name)
    lock(tmp_path / "closed.json")
    found = load_models(tmp_path)
    assert [*found.models] == ["open.json"]
    assert "can't be read" in found.problems["closed.json"][0]


@pytest.mark.parametrize("name", ["", "events.json"])
def test_a_folder_that_cannot_be_read_is_named(name, lock, tmp_path):
    save(tmp_path, model(), "events.json")
    lock(tmp_path)
    with pytest.raises(ModelError, match=re.escape(str(tmp_path))):
        load_models(tmp_path / name)


@pytest.mark.skipif(os.name == "nt", reason="links need a special right there")
def test_a_link_to_nowhere_is_named(tmp_path):
    save(tmp_path, model(), "events.json")
    (tmp_path / "orders.json").symlink_to("..data/orders.json")
    assert "orders.json" in load_models(tmp_path).problems


def test_the_first_usable_file_keeps_an_id(tmp_path):
    for name, version in {"a": "1.0", "b": "2.0.0", "c": "3.0.0"}.items():
        save(tmp_path, model({"version": version}), f"{name}.json")
    found = load_models(tmp_path)
    assert [*found.models] == ["b.json"]
    assert [*found.problems] == ["a.json", "c.json"]
    [problem] = found.problems["c.json"]
    assert problem.startswith("id: ")
    assert "events" in problem
    assert "b.json" in problem


# What the server uses.


def test_only_approved_models_are_served_and_the_log_names_the_others(tmp_path, caplog):
    save(tmp_path, model(), "approved.json")
    save(tmp_path, model({"id": "later", "status": "draft"}), "draft.json")
    # Without a status, a model is a draft.
    save(tmp_path, model({"id": "new", "status": ...}), "new.json")
    save(tmp_path, model({"id": "broken", "owner": ...}), "broken.json")
    service = Service.load(tmp_path, FakePinot())
    assert [*service.entries] == ["events"]
    said = {record.getMessage() for record in caplog.records}
    assert len(said) == 3
    for name, reason in {"draft": "draft", "new": "draft", "broken": "owner"}.items():
        assert any(f"{name}.json" in text and reason in text for text in said)


def test_the_log_names_the_models_that_the_table_filter_leaves_out(tmp_path, caplog):
    save(tmp_path, model(), "approved.json")
    Service.load(tmp_path, FakePinot(hidden={"events"}))
    [said] = [record.getMessage() for record in caplog.records]
    assert said.startswith("Model file approved.json is not used: the table filter")


def test_without_a_usable_model_every_problem_is_listed(tmp_path):
    save(tmp_path, model({"status": "draft"}), "a.json")
    save(tmp_path, model({"id": "b", "owner": "", "version": "1"}), "b.json")
    with pytest.raises(ModelError) as error:
        Service.load(tmp_path, FakePinot())
    draft, *others = sorted(str(error.value).splitlines())
    assert draft.startswith("a.json: ")
    assert "draft" in draft
    assert [line.split(": ")[:2] for line in others] == [
        ["b.json", "owner"],
        ["b.json", "version"],
    ]


@pytest.mark.parametrize(("count", "last"), [(50, "key_49"), (51, "1 more")])
def test_a_long_list_of_problems_is_cut_at_fifty(count, last, tmp_path):
    save(tmp_path, model({f"key_{number}": 1 for number in range(count)}))
    with pytest.raises(ModelError) as error:
        Service.load(tmp_path, FakePinot())
    assert len(error.value.problems) == count
    lines = str(error.value).splitlines()
    assert len(lines) == count
    assert last in lines[-1]


def test_a_draft_does_not_take_the_place_of_the_approved_model(tmp_path):
    save(tmp_path, model({"version": "2.0.0", "status": "draft"}), "events.draft.json")
    save(tmp_path, model({"version": "1.0.0"}), "events.json")
    service = Service.load(tmp_path, FakePinot())
    assert service.entries["events"].model.version == "1.0.0"


def test_validate_offline_reads_the_files_and_asks_nothing(tmp_path, capsys):
    pinot = FakePinot()
    command = ["validate", str(tmp_path), "--offline", "--strict"]
    save(tmp_path, model({"status": "draft"}), "events.json")
    assert main(command, pinot) == 0
    assert "events.json" in capsys.readouterr().out
    save(tmp_path, model({"id": "b", "owner": ..., "metrics": []}), "bad.json")
    assert main(command, pinot) == 1
    said = capsys.readouterr().out
    for text in ("bad.json", "owner: ", "metrics: ", "2 errors", "events.json"):
        assert text in said
    assert pinot.queries == []


# Values in YAML.


def in_yaml(place: str, written: str) -> str:
    """Write a short model as YAML, with one value written exactly like this."""
    count = {"id": "event_count", "measure": "all_events", "description": "x"}
    short = {
        "measures": [{"id": "all_events", "aggregation": "count"}],
        "metrics": [count],
        "rules": [],
        "verified_queries": [],
    }
    whole = yaml.safe_dump(model(short | {place: "WRITTEN"}))
    return whole.replace("WRITTEN", written)


@pytest.mark.parametrize(
    ("written", "value"),
    [
        ("true", True),
        ("false", False),
        *((text, text) for text in ("True", "FALSE", "yes", "No", "on", "OFF", "y")),
        *((text, text) for text in ("NO", "Null", "2026-12-18", "2026-12-18 10:00:00")),
        ("0", 0),
        ("-12", -12),
        *((text, text) for text in ("007", "-01", "+12", "1_000", "0x1F", "12:30")),
        ("1.50", 1.5),
        ("-2e3", -2000.0),
        *((text, text) for text in (".5", "1.", "01.5", ".nan", "-.inf", "NaN")),
        ("'true'", "true"),
        ('"12"', "12"),
        ("''", ""),
    ],
)
def test_a_yaml_value_is_what_it_looks_like(written, value, tmp_path):
    found = load(tmp_path, in_yaml("dimensions[city].values", f"[{written}]"), "a.yaml")
    assert found.problems == {}
    [read] = found.models["a.yaml"].dimension["city"].values
    assert (type(read), read) == (type(value), value)


@pytest.mark.parametrize("name", ["a.yaml", "a.json"])
def test_a_number_that_is_too_large_is_refused(name, tmp_path):
    text = in_yaml("dimensions[city].values", "[1e999]")
    if name == "a.json":
        text = json.dumps(yaml.safe_load(text)).replace('"1e999"', "1e999")
    [problem] = load(tmp_path, text, name).problems[name]
    assert problem.startswith("dimensions[city].values") and "finite" in problem


@pytest.mark.parametrize("nothing", ["null", "~", ""])
def test_a_yaml_key_without_a_value_counts_as_left_out(nothing, tmp_path):
    text = in_yaml("dataset.time.resolution", nothing)
    found = load(tmp_path, text, "a.yaml")
    assert found.models["a.yaml"].dataset.time.resolution is None


def test_a_yaml_key_is_always_text(tmp_path):
    written = "{1: x, NO: x, true: x, 2026-12-18: x}"
    text = in_yaml("dimensions[city].value_aliases", written)
    found = load(tmp_path, text, "a.yaml")
    assert found.problems == {}
    aliases = found.models["a.yaml"].dimension["city"].value_aliases
    assert [*aliases] == ["1", "NO", "true", "2026-12-18"]


@pytest.mark.parametrize("written", ["yes", "on", "True", "1"])
def test_what_is_not_true_or_false_does_not_hide_a_column(written, tmp_path):
    found = load(tmp_path, in_yaml("dimensions[city].hidden", written), "a.yaml")
    assert found.problems["a.yaml"] == ["dimensions[city].hidden: write true or false"]


@pytest.mark.parametrize("text", ["Zone: north", "%d rows", "@home", "`city`"])
def test_a_text_that_yaml_reads_as_something_else_needs_quotes(text, tmp_path):
    assert load(tmp_path, in_yaml("owner", f"'{text}'"), "a.yaml").problems == {}
    [problem] = load(tmp_path, in_yaml("owner", text), "a.yaml").problems["a.yaml"]
    assert problem.startswith("line ")
    assert problem.endswith("; if this is a text, put it in quotes")


def test_quotes_are_no_advice_about_a_tab(tmp_path):
    text = in_yaml("owner", "me").replace("dataset:\n  ", "dataset:\n\t")
    [problem] = load(tmp_path, text, "a.yaml").problems["a.yaml"]
    assert problem.startswith("line ")
    assert "quotes" not in problem


# Single values.


@pytest.mark.parametrize("name", ["a", "a1_b", "z" * 64])
def test_an_id_has_small_letters_digits_and_underscores(name, loaded):
    assert loaded({"id": name}).id == name


@pytest.mark.parametrize(
    "name",
    ["", "Events", "1st", "_a", "a-b", "a.b", "\u00e4", "a\n", "a" * 65, 7, None],
)
def test_another_id_is_refused(name, problems):
    [problem] = problems({"id": name})
    assert problem.startswith("id: ")


@pytest.mark.parametrize(
    "place",
    [
        "dataset.default_filters[no_bots].id",
        "dimensions[level].id",
        "measures[best].id",
        "metrics[web_share].id",
        "rules[late].id",
        f"{WRITTEN}.id",
        f"{WRITTEN}.parameters[city].name",
    ],
)
def test_every_id_has_the_same_rule(place, problems):
    listed, key = re.fullmatch(r"(.*)\[\w+\]\.(\w+)", place).groups()
    [problem] = problems({place: "Not-An-Id"})
    assert problem.startswith(f"{listed}[Not-An-Id].{key}: ")
    # Without an id, an item goes by its number.
    [problem] = problems({place: ...})
    assert re.match(rf"{re.escape(listed)}\[\d\]\.{key}: ", problem)


@pytest.mark.parametrize(
    ("place", "good", "bad"),
    [
        ("version", "0.0.1", "0.1"),
        ("version", "10.20.30", "1.0.0-rc1"),
        ("owner", "o", ""),
        ("owner", "o" * 100, "o" * 101),
        ("description", "d" * 600, "d" * 601),
        ("metrics[revenue].description", "d", ""),
        ("rules[late].text", "t", ""),
        ("dataset.default_filters[no_bots].text", "t", ""),
        ("verified_queries[by_level].question", "q" * 300, "q" * 301),
        ("dimensions[city].column", "c" * 256, "c" * 257),
        ("dimensions[city].column", "a b.c", 'a"b'),
        ("metrics[revenue].synonyms", [*map(str, range(50))], [*map(str, range(51))]),
        ("dimensions[city].values", [0], []),
        ("dimensions[city].values", [*range(1000)], [*range(1001)]),
        ("dataset.time.default_range.last", 1, 0),
        ("dataset.time.default_range.last", 60, 10_001),
        ("measures[durations_p95].percentile", 0.1, 0),
        ("measures[durations_p95].percentile", 100, 100.1),
        ("measures[durations_p95].compression", 20, 19),
        ("measures[durations_p95].compression", 1000, 1001),
        ("measures[users].log2m", 8, 7),
        ("measures[users].log2m", 16, 17),
        ("policy.max_rows", 10, 0),
        ("policy.max_rows", 1000, 1001),
        ("policy.max_groups", 1, 0),
        ("policy.max_groups", 50_000, 50_001),
        ("policy.max_sketch_state_bytes", 1024, 1023),
        ("policy.max_sketch_state_bytes", 2**30, 2**30 + 1),
        ("policy.timeout_ms", 100, 99),
        ("policy.timeout_ms", 60_000, 60_001),
    ],
)
def test_a_value_keeps_to_its_limits(place, good, bad, problems):
    assert problems({place: good}) == []
    [problem] = problems({place: bad})
    assert problem.startswith(f"{place}: ")


@pytest.mark.parametrize(
    ("place", "bad", "choice"),
    [
        ("format", "pinot.semantic/v1", "pinot.semantic/v0"),
        ("status", "Approved", "approved"),
        ("dataset.time.resolution", "minute", "hour"),
        ("dataset.time.complete_through", "now", "clock"),
        ("dataset.time.batch_grain", "15m", "week"),
        ("dataset.time.default_range.unit", "days", "day"),
        ("dataset.time.bucket_columns[1].grain", "month", "hour"),
        ("dataset.default_filters[no_bots].op", "is", "not_in"),
        ("measures[durations].missing", "zero", "skip"),
        ("measures[amounts].on_empty", "null", "zero"),
        ("policy.read_query", "deny", "refuse"),
        (f"{WRITTEN}.parameters[least].type", "text", "integer"),
        (f"{SAVED}.request.time.grain", "year", "month"),
    ],
)
def test_an_unknown_choice_gets_the_known_ones(place, bad, choice, problems):
    [problem] = problems({place: bad})
    assert problem.startswith(f"{place}: ")
    assert f"'{choice}'" in problem


@pytest.mark.parametrize(
    ("place", "value"),
    [
        ("version", 1.0),
        ("dataset.table", 7),
        ("dataset.time.completeness_lag", 15),
        ("dimensions[city].lookup", "true"),
        ("dimensions[city].hidden", 1),
        ("dimensions[city].values", "web"),
        ("dimensions[city].values", [None]),
        ("dimensions[city].value_aliases", {"x": [["web"]]}),
        ("dimensions[city].value_aliases", {"x": []}),
        ("measures[durations_p95].percentile", "95"),
        ("measures[durations_p95].percentile", True),
        ("metrics[revenue].scale", "0.01"),
        ("metrics[revenue].synonyms", "sales"),
        ("policy.max_rows", 10.5),
        ("policy.max_rows", "10"),
        ("policy", []),
        ("dimensions", None),
        ("measures", []),
        ("metrics", []),
    ],
)
def test_a_value_of_another_type_is_refused_not_converted(place, value, problems):
    [problem] = problems({place: value})
    assert problem.startswith(place)


@pytest.mark.parametrize(
    ("place", "written", "says"),
    [
        ("version", 1.0, "write three numbers, such as 1.0.0"),
        ("owner", 7, "put it in quotes"),
        ("owner", None, "write a text"),
        ("dimensions[city].column", 2024, "put it in quotes"),
        ("dimensions[city].synonyms", "town", "write a list, such as [first, second]"),
        ("dimensions[city].lookup", "yes", "write true or false"),
        ("policy.grain_limits", "P7D", "write keys and values here"),
        (
            "policy.grain_limits.minute",
            "P1D",
            "Input should be '5m', '15m', 'hour', 'day', 'week' or 'month'",
        ),
        (
            f"{WRITTEN}.verified.at",
            "2026-12-18T10:00:00Z",
            "write a date without a time, such as 2026-12-18",
        ),
    ],
)
def test_a_common_mistake_is_told_what_to_write(place, written, says, problems):
    assert problems({place: written}) == [f"{place}: {says}"]


@pytest.mark.parametrize(
    "place",
    [
        "",
        "dataset.",
        "dataset.time.",
        "dataset.time.default_range.",
        "dataset.time.bucket_columns[1].",
        "dataset.default_filters[no_bots].",
        "dimensions[city].",
        "measures[web_events].",
        "measures[web_events].filters[1].",
        "metrics[revenue].",
        "policy.",
        "rules[late].",
        f"{SAVED}.",
        f"{SAVED}.request.",
        f"{SAVED}.request.filters[1].",
        f"{SAVED}.request.having[1].",
        f"{SAVED}.request.order_by[1].",
        f"{SAVED}.request.time.",
        f"{WRITTEN}.columns[n].",
        f"{WRITTEN}.parameters[least].",
        f"{WRITTEN}.verified.",
    ],
)
def test_an_unknown_key_is_an_error_at_every_level(place, problems):
    [problem] = problems({f"{place}nonsense": "x"})
    start = f"{place}nonsense: is not a key of this format. Here it has "
    assert problem.startswith(start)
    part: Any = model()
    for step in re.findall(r"\w+", place):
        part = part[position(part, step)]
    assert part.keys() <= {*problem.removeprefix(start).split(", ")}


@pytest.mark.parametrize(
    ("place", "known"),
    [
        ("dimensions[city].synonym", "synonyms"),
        ("metrics[revenue].mesure", "measure"),
        ("dataset.time.default_range.units", "unit"),
        (f"{SAVED}.request.order_by[1].metrics", "metric"),
    ],
)
def test_an_unknown_key_brings_up_the_one_that_it_looks_like(place, known, problems):
    says = f"is not a key of this format, but {known} is"
    assert problems({place: "x"}) == [f"{place}: {says}"]


@pytest.mark.parametrize(
    "place",
    [
        *SCHEMA["required"],
        "dataset.table",
        "dataset.time.column",
        "dimensions[city].column",
        "measures[best].aggregation",
        "metrics[revenue].description",
        f"{WRITTEN}.question",
        f"{WRITTEN}.verified.at",
    ],
)
def test_a_key_that_is_needed_is_named(place, problems):
    [problem] = problems({place: ...})
    assert problem.startswith(f"{place}: ")
    assert "required" in problem


@pytest.mark.parametrize(
    ("written", "milliseconds"),
    [
        ("PT0S", 0),
        ("PT90S", 90_000),
        ("PT15M", 900_000),
        ("P1D", 86_400_000),
        ("P2W", 1_209_600_000),
        ("P1DT2H3M4S", 93_784_000),
    ],
)
def test_a_duration_is_read_exactly(written, milliseconds, loaded):
    time = loaded({"dataset.time.completeness_lag": written}).dataset.time
    assert time.completeness_lag == milliseconds


@pytest.mark.parametrize(
    ("place", "written"),
    [
        *(("policy.max_time_range", text) for text in ("", "P", "PT", "15m", "PT15m")),
        *(("policy.grain_limits.day", text) for text in ("P1DT", "P1D12H", "P1M")),
        *(("dataset.time.completeness_lag", text) for text in ("-PT5M", "PT0.5H")),
    ],
)
def test_another_duration_is_refused_with_an_example(place, written, problems):
    [problem] = problems({place: written})
    assert problem.startswith(f"{place}: ")
    assert "PT15M" in problem


@pytest.mark.parametrize("grain", ["10m", "total", "year", "Day"])
def test_a_limit_for_an_unknown_grain_is_refused(grain, problems):
    [problem] = problems({"policy.grain_limits": {grain: "P1D"}})
    assert problem.startswith(f"policy.grain_limits.{grain}")
    assert "'week'" in problem


GRAIN_LIMITS = yaml.safe_load(table("### `rules` and `policy`")["grain_limits"][1:-1])


@pytest.mark.parametrize(
    ("policy", "days"),
    [
        ({}, [1, 3, 14, 92, 92, 92, 92]),
        ({"grain_limits": GRAIN_LIMITS}, [1, 3, 14, 92, 92, 92, 92]),
        ({"grain_limits": {"hour": "P30D"}}, [1, 3, 30, 92, 92, 92, 92]),
        ({"grain_limits": {"month": "P1D"}}, [1, 3, 14, 92, 92, 1, 92]),
        ({"grain_limits": {"day": "P100D"}}, [1, 3, 14, 92, 92, 92, 92]),
        ({"max_time_range": "P2D"}, [1, 2, 2, 2, 2, 2, 2]),
        ({"max_time_range": "P400D"}, [1, 3, 14, 400, 400, 400, 400]),
    ],
)
def test_the_longest_range_depends_on_the_grain(policy, days):
    limits = Policy.model_validate(policy)
    grains = ["5m", "15m", "hour", "day", "week", "month", None]
    assert [limits.longest_range(grain) / DAY for grain in grains] == days


@pytest.mark.parametrize("zone", ["UTC", "Etc/UTC", "America/Argentina/Buenos_Aires"])
def test_a_zone_is_an_iana_name(zone, problems):
    assert problems({"dataset.time.zone": zone}) == []


@pytest.mark.parametrize(
    ("key", "zone"),
    [
        *(("zone", name) for name in ("", "EST", "utc", "Europe/Atlantis")),
        *(("batch_zone", name) for name in ("+02:00", "../x")),
    ],
)
def test_another_zone_is_refused_by_name(key, zone, problems):
    [problem] = problems({f"dataset.time.{key}": zone})
    assert problem.startswith(f"dataset.time: {zone!r}")


@pytest.mark.parametrize(
    ("place", "value"),
    [
        ("measures[all_events].column", "city"),
        ("measures[amounts].column", ...),
        ("measures[users].column", ...),
        ("measures[durations_p95].percentile", ...),
        ("measures[durations].percentile", 50),
        ("measures[users].compression", 100),
        ("measures[users_exact].log2m", 12),
        ("measures[durations].on_empty", "zero"),
        ("measures[all_events].on_empty", "zero"),
        ("measures[all_events].missing", "skip"),
        ("metrics[revenue].scale", 0),
        ("metrics[web_share].exact_measure", "users_exact"),
        ("dataset.table", "events_OFFLINE"),
        ("dataset.table", "events_REALTIME"),
        ("dataset.table", ""),
        ("dataset.table", "a/b"),
        ("dataset.time.range_required", False),
        ("dataset.time.complete_through", "clock"),
    ],
)
def test_a_key_that_contradicts_the_others_is_named(place, value, problems):
    [problem] = problems({place: value})
    part, _, key = place.rpartition(".")
    assert problem.startswith((f"{part}: ", f"{place}: "))
    assert key in problem


@pytest.mark.parametrize("on_empty", ["zero", None])
def test_a_sum_can_be_zero_without_rows(on_empty, loaded):
    spec = loaded({"measures[amounts].on_empty": on_empty}).measure["amounts"]
    assert spec.on_empty == on_empty


def test_an_unknown_aggregation_is_one_problem_with_all_choices(problems):
    [problem] = problems({"measures[best].aggregation": "median"})
    assert problem.startswith("measures[best].aggregation: ")
    assert "'max'" in problem


@pytest.mark.parametrize(
    ("place", "value", "wrong"),
    [
        ("version", "1.0", "characters"),
        ("id", "a" * 65, "characters that are not allowed"),
        ("dimensions[city].column", "", "characters that are not allowed"),
        ("dataset.table", 'a"b', "_OFFLINE"),
    ],
)
def test_a_refused_value_gets_the_reason_that_applies(place, value, wrong, problems):
    [problem] = problems({place: value})
    assert wrong not in problem


# How the parts fit.


@pytest.mark.parametrize(
    ("place", "value"),
    [
        ("dataset.default_filters[no_bots].dimension", "nope"),
        ("measures[web_events].filters[1].dimension", "nope"),
        ("metrics[revenue].measure", "nope"),
        ("metrics[web_share].numerator", "nope"),
        ("metrics[web_share].denominator", "nope"),
        ("metrics[active_users].exact_measure", "nope"),
        ("metrics[revenue_per_user].expression", "2 * (revenue + nope)"),
        ("rules[late].applies_to", ["revenue", "nope"]),
        (f"{SAVED}.parameters[country].dimension", "nope"),
        (f"{SAVED}.request.metrics", ["event_count", "nope"]),
        (f"{SAVED}.request.dimensions", ["nope"]),
        (f"{SAVED}.request.filters[1].dimension", "nope"),
        (f"{SAVED}.request.order_by[1].metric", "nope"),
        (f"{SAVED}.request.having[1].metric", "nope"),
        (f"{WRITTEN}.columns[n].name", "nope"),
        # Neither a value of a list nor an id of another kind will do.
        ("measures[web_events].filters[1].values", ["web", "nope"]),
        (f"{SAVED}.request.filters[1].values", ["nope"]),
    ],
)
@pytest.mark.parametrize("status", ["draft", "approved"])
def test_a_name_that_the_model_does_not_have_is_refused(status, place, value, problems):
    [problem] = problems({"status": status, place: value})
    assert about(problem, place)
    assert "nope" in problem


@pytest.mark.parametrize(
    ("place", "value"),
    [
        ("metrics[revenue].measure", "web_share"),
        ("rules[late].applies_to", ["amounts"]),
        (f"{SAVED}.request.metrics", ["all_events", "event_count"]),
        (f"{SAVED}.request.metrics", ["sales", "event_count"]),
        (f"{SAVED}.request.dimensions", ["nation"]),
    ],
)
def test_a_name_of_another_kind_is_refused(place, value, problems):
    [problem] = problems({place: value})
    assert about(problem, place)
    assert (value if isinstance(value, str) else value[0]) in problem


@pytest.mark.parametrize(
    "place",
    [
        "dataset.default_filters",
        "dataset.time.bucket_columns",
        "dimensions",
        "measures",
        "metrics",
        "rules",
        "verified_queries",
        f"{WRITTEN}.columns",
        f"{WRITTEN}.parameters",
    ],
)
def test_a_name_is_used_once_in_its_list(place, problems):
    part: Any = model()
    for step in re.findall(r"\w+", place):
        part = part[position(part, step)]
    [problem] = problems({place: [part[-1], *part]})
    assert problem.startswith(f"{place}: ")
    assert (part[-1].get("id") or part[-1].get("name") or "day") in problem


def test_a_metric_and_a_dimension_have_different_ids(problems):
    [problem] = problems({"dimensions[level].id": "revenue"})
    assert problem.startswith("metrics[revenue]: ")
    for place in ("dimensions[level]", "metrics[web_share]"):
        [problem] = problems({f"{place}.id": "time_bucket"})
        assert problem.startswith(f"{place.split('[')[0]}[time_bucket]: ")


@pytest.mark.parametrize(
    ("key", "value", "says"),
    [
        ("value_aliases", {"mobile": ["ios", "symbian"]}, "symbian"),
        ("value_aliases", {"mobile": "ios", "Mobile": "web"}, "mobile"),
        ("value_aliases", {"mobile": "ios", "WEB": "ios"}, "WEB"),
        ("values", ["web", "ios", "android", "ios"], "ios"),
        ("values", ["web", "ios", "android", 1, "1"], "1"),
        ("null_label", "Mobile", "alias"),
        ("null_label", "Web", "value"),
    ],
)
def test_a_name_for_values_has_one_meaning(key, value, says, problems):
    [problem] = problems({f"dimensions[platform].{key}": value})
    assert problem.startswith(f"dimensions[platform].{key}")
    assert says in problem


def test_other_names_of_a_metric_do_not_contradict_each_other(problems):
    revenue, average = "metrics[revenue]", "metrics[avg_duration]"
    [problem] = problems({f"{revenue}.anti_synonyms": ["profit", " SALES"]})
    assert problem.startswith(f"{revenue}.anti_synonyms: sales ")
    [problem] = problems({f"{revenue}.default_for": ["Profit"]})
    assert problem.startswith(f"{revenue}.anti_synonyms: Profit ")
    # Two metrics can share a synonym, but only one can be the default for it.
    default = {f"{average}.default_for": ["duration"]}
    assert problems(default) == []
    [problem] = problems(default | {"metrics[p95_duration].default_for": ["Duration"]})
    assert problem.startswith("metrics[p95_duration].default_for: ")
    assert "avg_duration" in problem


@pytest.mark.parametrize(
    "changes",
    [
        # A filter of the model can use every name that a value has.
        {"measures[web_events].filters[1].values": ["Mobile", "null", "Unknown"]},
        {
            "dimensions[is_bot].values": [True, False],
            "dataset.default_filters[no_bots].values": ["false"],
        },
        {"dimensions[platform].value_aliases": {"WEB": "web", "mobile": "ios"}},
        {"rules[late].applies_to": ["country", "revenue"]},
        {"rules[late].applies_to": ...},
        {"dataset.default_filters[no_bots].op": "not_in"},
        {"metrics[revenue].scale": -1},
        {f"{WRITTEN}.parameters[least].minimum": 3},
    ],
)
def test_parts_can_also_fit_like_this(changes, problems):
    assert problems(changes) == []


def test_a_bound_need_not_be_one_of_the_values(problems):
    place = "measures[web_events].filters[1]"
    levels = {"dimensions[level].values": [1, 9], f"{place}.dimension": "level"}
    assert problems(levels | {f"{place}.op": "gt", f"{place}.values": [5]}) == []
    assert problems(levels | {f"{place}.op": "in", f"{place}.values": ["9"]}) == []
    [problem] = problems(levels | {f"{place}.op": "in", f"{place}.values": [5]})
    assert "level has no value 5" in problem


@pytest.mark.parametrize(
    "ways",
    [
        {},
        {"numerator": "web_events"},
        {"denominator": "all_events"},
        {"measure": "best", "expression": "revenue"},
        {"measure": "best", "denominator": "all_events"},
        {"numerator": "best", "denominator": "best", "expression": "revenue"},
    ],
)
def test_a_metric_is_computed_in_exactly_one_way(ways, problems):
    metric = {"id": "odd", "description": "Which one?", **ways}
    [problem] = problems({"metrics[odd]": metric})
    assert problem.startswith("metrics[odd]: ")
    assert "one way" in problem


@pytest.mark.parametrize(
    ("expressions", "circular"),
    [
        ({"a": "a + 1"}, "a"),
        ({"a": "b", "b": "revenue - a"}, "ab"),
        ({"a": "b", "b": "c", "c": "a / revenue"}, "abc"),
        # One that only leads to a circle isn't part of it.
        ({"a": "b", "b": "c", "c": "b"}, "bc"),
        # Two ways to the same metric are no circle.
        ({"a": "b / c", "b": "c - 1", "c": "revenue"}, ""),
    ],
)
def test_metrics_do_not_go_round_in_a_circle(expressions, circular, problems):
    found = problems(
        {
            f"metrics[{name}]": {"id": name, "description": "x", "expression": text}
            for name, text in expressions.items()
        }
    )
    places = [text.split(": ")[0] for text in found]
    assert places == [f"metrics[{name}].expression" for name in circular]
    assert all("back to itself" in text for text in found)


def test_a_metric_can_share_its_name_with_a_measure_outside_expressions(problems):
    shared = {"measures[amounts].id": "revenue", "metrics[revenue].measure": "revenue"}
    # "revenue / active_users" would have two meanings.
    [problem] = problems(shared)
    assert problem.startswith("metrics[revenue_per_user].expression: revenue is both")
    without = shared | {"metrics[revenue_per_user]": ...}
    assert problems(without) == []
    cents = sum(row["amount"] for row in rows_of_two_days())
    assert computed("revenue", without) == pytest.approx(cents / 100)


def test_every_problem_is_listed_with_its_place(problems):
    found = problems(
        {
            "metrics[revenue].measure": "a",
            "metrics[web_share].numerator": "b",
            "metrics[web_share].denominator": "c",
            "metrics[revenue_per_user].expression": "d + e",
            "rules[late].applies_to": ["f", "g"],
            f"{SAVED}.request.metrics": ["h", "event_count"],
        }
    )
    assert [text.rpartition(" ")[2] for text in found] == [*"abcdefgh"]
    assert len({text.split(": ")[0] for text in found}) == 6


def test_an_exact_measure_is_not_an_estimate(problems):
    [problem] = problems({"metrics[active_users].exact_measure": "users"})
    assert problem.startswith("metrics[active_users].exact_measure: ")


@pytest.mark.parametrize(
    "change",
    [
        {"measures[users_exact].column": "city"},
        {
            "measures[users_exact].filters": [
                {"dimension": "platform", "values": ["web"]}
            ]
        },
        {"measures[users_exact].aggregation": "sum"},
        {
            "measures[users].missing": "skip",
            "measures[users_exact].missing": "keep",
        },
    ],
    ids=["another column", "other rows", "different aggregate", "includes missing"],
)
def test_an_exact_measure_counts_the_same_as_the_estimate(change, problems):
    [problem] = problems(change)
    assert problem.startswith("metrics[active_users].exact_measure: users_exact has")


def test_an_already_exact_distinct_count_can_keep_its_exact_measure(problems):
    # The native quickstart uses this model for its random questions.
    usual = {"measures[users].aggregation": "distinct_count"}
    assert problems(usual) == []
    [problem] = problems(usual | {"measures[users_exact].aggregation": "sum"})
    assert problem.startswith("metrics[active_users].exact_measure: ")


def test_the_mean_is_not_an_exact_percentile(problems):
    [problem] = problems({"metrics[p95_duration].exact_measure": "durations"})
    assert problem.startswith("metrics[p95_duration].exact_measure: ")


def test_an_explicit_skip_counts_the_same_as_the_default(problems):
    assert problems({"measures[users_exact].missing": "skip"}) == []


@pytest.mark.parametrize(
    "place",
    [
        "dataset.default_filters[no_bots]",
        "measures[web_events].filters[1]",
        f"{SAVED}.request.filters[1]",
    ],
)
def test_a_condition_with_a_bound_has_only_one(place, problems):
    condition = {"dimension": "level", "op": "gt", "values": [1, 2]}
    [problem] = problems({f"{place}.{key}": condition[key] for key in condition})
    assert "one value" in problem


def test_null_cannot_be_the_name_of_a_value(problems):
    [problem] = problems({"dimensions[platform].value_aliases.null": "web"})
    assert problem.startswith("dimensions[platform].value_aliases")


def test_an_alias_does_not_hide_a_value_with_another_spelling(problems):
    place = "dimensions[country]"
    aliases = {f"{place}.value_aliases": {"US": "us"}}
    [problem] = problems({f"{place}.values": ["US", "us"]} | aliases)
    assert problem.startswith(f"{place}.value_aliases")


def test_an_alias_does_not_take_true_for_a_number(problems):
    place = "dimensions[level]"
    aliases = {f"{place}.value_aliases": {"one": True}}
    [problem] = problems({f"{place}.values": [0, 1, 2, 3]} | aliases)
    assert problem.startswith(f"{place}.value_aliases")


def test_a_metric_is_not_confused_with_itself(problems):
    [problem] = problems({"metrics[revenue].anti_synonyms": ["revenue"]})
    assert problem.startswith("metrics[revenue].anti_synonyms: ")


@pytest.mark.parametrize(
    ("chosen", "longest", "fits"),
    [
        ({"last": 61, "unit": "day"}, "P60D", False),
        ({"last": 9, "unit": "week"}, "P60D", False),
        # Two months in a row have up to 62 days, and three up to 92.
        ({"last": 2, "unit": "month"}, "P61D", False),
        ({"last": 2, "unit": "month"}, "P62D", True),
        ({"last": 3, "unit": "month"}, "P92D", True),
    ],
)
def test_the_default_range_is_not_longer_than_the_longest_one(
    chosen, longest, fits, problems
):
    found = problems(
        {
            "dataset.time.default_range": chosen,
            "policy.max_time_range": longest,
            "policy.grain_limits": {},
        }
    )
    assert [text.split(": ")[0] for text in found] == (
        [] if fits else ["dataset.time.default_range"]
    )


# Verified queries.


@pytest.mark.parametrize(
    ("place", "value", "says"),
    [
        (f"{SAVED}.sql", BY_LEVEL, "request or sql"),
        (f"{SAVED}.request", ..., "request or sql"),
        (f"{SAVED}.columns", [{"name": "city"}], "columns"),
        (f"{SAVED}.verified.at", "2026-13-01", "month"),
        (f"{SAVED}.request.metrics", [], "at least 1"),
        (f"{SAVED}.request.dimensions", ["is_bot"], "is_bot is hidden"),
        (f"{SAVED}.request.order_by[1]", {"dimension": "time_bucket"}, "time_bucket"),
        (f"{SAVED}.request.limit", 1001, "1000"),
        (f"{SAVED}.request.time.zone", "EST", "'EST' is not a time zone"),
        (f"{SAVED}.parameters[country].dimension", "is_bot", "is_bot is hidden"),
        (f"{SAVED}.parameters[country].dimension", ..., "a dimension or a type"),
        (f"{SAVED}.parameters[country].minimum", 1, "minimum"),
        (f"{WRITTEN}.parameters[city].required", False, "city"),
        (f"{WRITTEN}.parameters[city].name", "town", "{{city}}"),
        (f"{WRITTEN}.parameters[least].dimension", "level", "a dimension or a type"),
        (f"{WRITTEN}.parameters[least].maximum", ..., "maximum"),
        (f"{WRITTEN}.parameters[least].minimum", 4, "minimum"),
    ],
)
def test_the_parts_of_a_verified_query_have_to_fit(place, value, says, problems):
    [problem] = problems({place: value})
    assert problem.startswith(place.split(".")[0])
    assert says in problem


def test_a_parameter_has_a_use_and_a_name_of_its_own(problems):
    extra = {"name": "country", "dimension": "country"}
    [problem] = problems({f"{WRITTEN}.parameters[country]": extra})
    assert problem.startswith(f"{WRITTEN}.sql: {{{{country}}}} ")
    for name in ("time_range", "default_filters", "limit"):
        [problem] = problems({f"{SAVED}.parameters[country].name": name})
        assert problem.startswith(f"{SAVED}.parameters[{name}]: ")
        assert "reserved" in problem
    # A request filters by its parameters, so a number has no use there.
    number = {"name": "x", "type": "number", "minimum": 0, "maximum": 1}
    [problem] = problems({f"{SAVED}.parameters[x]": number})
    assert "with a dimension" in problem


@pytest.mark.parametrize("key", ["dataset", "as_of", "time.range", "time.last"])
def test_a_saved_request_has_no_range_and_no_dataset(key, problems):
    [problem] = problems({f"{SAVED}.request.{key}": "events"})
    assert problem.startswith(f"{SAVED}.request.{key}: ")
    assert "not a key" in problem


@pytest.mark.parametrize(
    ("key", "value", "says"),
    [
        ("metrics", ["event_count"] * 6, "at most 5 items"),
        ("dimensions", ["city"] * 4, "at most 3 items"),
        ("limit", 10_001, "10000"),
    ],
)
def test_a_saved_request_has_the_limits_of_any_other(key, value, says, problems):
    [problem] = problems({f"{SAVED}.request.{key}": value})
    assert problem.startswith(f"{SAVED}.request.{key}: ")
    assert says in problem


@pytest.mark.parametrize("query", [SAVED, WRITTEN])
def test_only_an_approved_model_has_to_say_who_checked_a_query(query, problems):
    assert problems({"status": "draft", f"{query}.verified": ...}) == []
    [problem] = problems({f"{query}.verified": ...})
    assert problem.startswith(f"{query}.verified: ")


def test_a_query_by_time_needs_a_time_column(problems):
    saved, written = problems(
        {"dataset.time": ..., f"{SAVED}.request.time.grain": "day"}
    )
    assert saved.startswith(f"{SAVED}.request: time.grain")
    assert written.startswith(f"{WRITTEN}.sql: {{{{time_range}}}} is not")


def test_the_scale_of_an_output_column_is_not_zero(problems):
    [problem] = problems({f"{WRITTEN}.columns[n].scale": 0})
    assert "scale" in problem


# The SQL of a verified query, each time with one change.


@pytest.fixture
def sql_problems(problems):
    """Change the written query, and list its problems.

    A parameter that is no longer used goes too, and so does the output column.
    """

    def read(old: str, new: str) -> list[str]:
        assert old in BY_LEVEL
        sql = BY_LEVEL.replace(old, new, 1)
        changes = {f"{WRITTEN}.sql": sql, f"{WRITTEN}.columns": ...}
        for name in ("city", "least"):
            if name not in re.findall(r"\{\{\s*(\w+)", sql):
                changes[f"{WRITTEN}.parameters[{name}]"] = ...
        found = problems(changes)
        assert all(text.startswith(f"{WRITTEN}.sql: ") for text in found)
        return [text.removeprefix(f"{WRITTEN}.sql: ") for text in found]

    return read


ONE_TABLE = "without joins, subqueries or window functions"
NAMED = "name every output column"
PLAIN = "a plain GROUP BY and a plain DISTINCT, without TABLESAMPLE"
IN_WHERE = "goes in WHERE, joined to the rest with AND"
NO_QUOTES = "without quotes"
CITIES = """SELECT DISTINCT "city" FROM "events"
WHERE {{time_range}} AND {{default_filters}} LIMIT {{limit}}"""
# Pinot itself runs this one, although it has a subquery.
FILLED = f"""SELECT GAPFILL("city", '1:DAYS', '1', '9', '1:DAYS') AS "city"
FROM ({CITIES.replace("{{limit}}", "9")}) LIMIT {{{{limit}}}}"""  # noqa: S608


@pytest.mark.parametrize(
    ("old", "new", "says"),
    [
        # One table.
        ('"events"', '"events" JOIN "places" ON "city" = "name"', ONE_TABLE),
        ('"events"', '"events", "places"', ONE_TABLE),
        ('"events"', '"events" CROSS JOIN "events" AS e', ONE_TABLE),
        ('"events"', '(SELECT * FROM "events")', ONE_TABLE),
        ("{{city}}", 'SELECT "name" FROM "places"', ONE_TABLE),
        ("COUNT(*)", '(SELECT MAX("size") FROM "places")', ONE_TABLE),
        ("GROUP", 'AND EXISTS (SELECT 1 FROM "places") GROUP', ONE_TABLE),
        ("SELECT", 'WITH p AS (SELECT * FROM "places") SELECT', ONE_TABLE),
        (BY_LEVEL, FILLED, ONE_TABLE),
        ("COUNT(*)", 'RANK() OVER (ORDER BY "level")', ONE_TABLE),
        ("COUNT(*)", "MAX(LOOKUP('places', 'size', 'name', \"city\"))", ONE_TABLE),
        ("COUNT(*)", "MAX(look_up('places', 'size', 'name', \"city\"))", ONE_TABLE),
        ("GROUP", "AND inSubquery(\"city\", 'SELECT 1') = 1 GROUP", ONE_TABLE),
        ("GROUP", "AND IN_PARTITIONED_SUBQUERY(\"city\", '') = 1 GROUP", ONE_TABLE),
        ('"events"', '"events_2025"', "only the table events, not events_2025"),
        ('"events"', '"events_OFFLINE"', "only the table events, not events_OFFLINE"),
        ('"events"', '"Events"', "only the table events, not Events"),
        ('FROM "events"', "", "only the table events"),
        # Rows that are known to be all, or the first ones.
        ("LIMIT {{limit}}", "LIMIT {{limit}} OFFSET 5", "OFFSET"),
        ("LIMIT {{limit}}", "LIMIT 5, {{limit}}", "OFFSET"),
        ("LIMIT {{limit}}", "", "{{limit}} is missing"),
        ("LIMIT {{limit}}", "LIMIT 10", "{{limit}} is missing"),
        ("LIMIT {{limit}}", "LIMIT {{limit}} + 1", "LIMIT"),
        ("LIMIT {{limit}}", "FETCH FIRST {{limit}} ROWS ONLY", "LIMIT"),
        ("GROUP", 'AND "score" < {{limit}} GROUP', "LIMIT {{limit}}"),
        ("LIMIT {{limit}}", "LIMIT 9 -- {{limit}}", "LIMIT {{limit}}"),
        ('ORDER BY "level"', "", "ORDER BY"),
        (BY_LEVEL, CITIES, "ORDER BY"),
        # Columns with names.
        # Groups that aren't one per value, and samples.
        ('GROUP BY "level"', 'GROUP BY ROLLUP ("level")', PLAIN),
        ('GROUP BY "level"', 'GROUP BY CUBE ("level")', PLAIN),
        ('GROUP BY "level"', 'GROUP BY GROUPING SETS (("level"), ())', PLAIN),
        ("SELECT", 'SELECT DISTINCT ON ("city")', PLAIN),
        ('"events"', '"events" TABLESAMPLE (10 PERCENT)', PLAIN),
        (' AS "n"', "", NAMED),
        ('"level" AS "step"', '"level" + 1', NAMED),
        ('"level" AS "step"', "*", NAMED),
        ('"level" AS "step"', '"events".*', NAMED),
        ('"n"', '"step"', "a name of its own"),
        # The time range and the default filters.
        ("{{time_range}} AND", "", "{{time_range}} is missing"),
        ("AND {{default_filters}}", "", "{{default_filters}} is missing"),
        ("{{time_range}} AND", "{{time_range}} OR", f"{{{{time_range}}}} {IN_WHERE}"),
        ("{{time_range}}", '("score" > 1 OR {{time_range}})', IN_WHERE),
        ("{{time_range}}", "NOT {{time_range}}", IN_WHERE),
        ("{{time_range}}", "NOT ({{time_range}})", IN_WHERE),
        ("{{time_range}}", "({{time_range}}) IS NOT NULL", IN_WHERE),
        ("{{time_range}}", "CASE WHEN {{time_range}} THEN 1 ELSE 1 END = 1", IN_WHERE),
        ("COUNT(*)", "COUNT(*) FILTER (WHERE {{time_range}})", IN_WHERE),
        ("COUNT(*)", "{{default_filters}}", f"{{{{default_filters}}}} {IN_WHERE}"),
        ("ORDER", "HAVING {{time_range}} ORDER", IN_WHERE),
        ('ORDER BY "level"', "ORDER BY {{time_range}}", IN_WHERE),
        # Slots.
        ("{{city}}", "'{{city}}'", NO_QUOTES),
        ("{{city}}", '"{{city}}"', NO_QUOTES),
        ("IN ({{city}})", "LIKE '%{{city}}%'", NO_QUOTES),
        ('AND "city" IN ({{city}})', "/* {{city}} */", NO_QUOTES),
        ('"n"', "{{city}}", NO_QUOTES),
        ("COUNT", "{{city}}", NO_QUOTES),
        ('"events"', "{{city}}", NO_QUOTES),
        ("{{city}}", "x{{city}}", NO_QUOTES),
        ("{{city}}", "{{city}}{{city}}", NO_QUOTES),
        ("{{city}}", "{{town}}", "{{town}} is not a parameter"),
        ("{{limit}}", "{{LIMIT}}", "{{LIMIT}} is not a parameter"),
        ("{{city}}", "{{city}", "{{city}} is missing"),
        ("{{city}}", "{{city}}, {{city|upper}}", "{{name}}"),
        # These mark the slots while the SQL is checked.
        (">= {{least}}", "< 918273645", "{{name}}"),
        (">= {{least}}", "< SLOT__limit__END", "{{name}}"),
        # One statement that reads.
        ("LIMIT {{limit}}", "LIMIT {{limit}}; SELECT 1", "single"),
        ("SELECT", "SET timeoutMs = 9; SELECT", "single"),
        ("LIMIT {{limit}}", "LIMIT {{limit}} OPTION(timeoutMs=9)", "OPTION"),
        ("ORDER", 'UNION ALL SELECT 1, 1 FROM "events" ORDER', "SELECT"),
        ('SELECT "level" AS "step", COUNT(*) AS "n"', "DELETE", "SELECT"),
        ("SELECT", 'INSERT INTO "events" SELECT', "SELECT"),
        ("SELECT", "EXPLAIN PLAN FOR SELECT", "SELECT"),
        ("SELECT", "CHOOSE", "SELECT"),
        ("GROUP", "AND call = 1 GROUP", "keyword CALL. If it is a name, put it in"),
        ('"step"', '"step', "quote"),
    ],
)
def test_sql_that_could_mislead_is_refused(old, new, says, sql_problems):
    [problem] = sql_problems(old, new)
    assert says in problem


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ("SELECT", "SELECT"),
        ("LIMIT {{limit}}", "limit\n\t{{ limit }} ; "),
        ("SELECT", "-- It's for the board.\nselect /* 5\" */"),
        ("LIMIT {{limit}}", "LIMIT {{limit}} -- That's all."),
        ("{{time_range}}", '("score" > 1 AND ({{time_range}}))'),
        ('"city" IN ({{city}})', '("score" > 1 OR "city" = {{city}})'),
        ('"city" IN ({{city}})', "NOT \"city\" IN ('x', {{city}})"),
        (">= {{least}}", "BETWEEN {{least}} AND {{least}} + 1"),
        (">= {{least}}", "> 1 AND \"country\" LIKE 'O''H%'"),
        (">= {{least}}", "> 1 AND \"country\" <> 'a JOIN b; LIMIT 5 -- {x}'"),
        ("COUNT(*)", 'COUNT(*) FILTER (WHERE "country" = {{city}})'),
        ("COUNT(*)", 'COUNT(DISTINCT "city")'),
        ("COUNT(*)", 'SUM(CASE WHEN "score" > {{least}} THEN 1 ELSE 0 END) / 100.0'),
        ('"level" AS "step"', '"level", "level" AS "again", {{city}} AS "asked"'),
        ('"level" AS "step"', '"$segmentName" AS "segment", "limit"'),
        ('GROUP BY "level"', "GROUP BY 1 HAVING COUNT(*) > {{least}}"),
        ('ORDER BY "level"', 'ORDER BY 2 DESC NULLS LAST, "level"'),
        ('"events"', '"events" AS e'),
        ('"level" AS', "DATETRUNC('day', \"ts\") AS"),
        (BY_LEVEL, CITIES.replace("LIMIT", 'ORDER BY "city" LIMIT')),
    ],
)
def test_sql_that_reads_the_table_as_it_should_is_accepted(old, new, sql_problems):
    assert sql_problems(old, new) == []


@pytest.mark.parametrize(
    "limit",
    [
        "-- LIMIT {{limit}}",
        "/* LIMIT {{limit}} */",
        ", {{limit}}",
        ", 'LIMIT {{limit}}'",
        "LIMIT {{limit}}0",
        "LIMIT 1{{limit}}",
    ],
)
def test_the_limit_has_to_be_the_one_of_the_server(limit, sql_problems):
    assert len(sql_problems("LIMIT {{limit}}", limit)) == 1


@pytest.mark.parametrize("slot", ["IN {{city}}", "= {{{city}}}"])
def test_a_slot_stands_where_a_value_can_stand(slot, sql_problems):
    assert len(sql_problems("IN ({{city}})", slot)) == 1


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ("COUNT(*)", "MAX(LOOK__UP('places', 'size', 'name', \"city\"))"),
        ("GROUP", "AND IN_SUB_QUERY(\"city\", 'SELECT 1') = 1 GROUP"),
        ("GROUP", 'AND EXISTS (SELECT 1 FROM "events") AND GAPFILL("ts") = 1 GROUP'),
        ('"events"', '"archive"."events"'),
    ],
)
def test_one_table_is_the_rule_in_every_form(old, new, sql_problems):
    assert len(sql_problems(old, new)) == 1


@pytest.mark.parametrize("name", ["sales.events", '"sales"."events"'])
def test_a_table_can_be_in_a_database_of_its_own(name, problems):
    sql = BY_LEVEL.replace('"events"', name)
    assert problems({"dataset.table": "sales.events", f"{WRITTEN}.sql": sql}) == []


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ("ORDER", 'UNION ALL SELECT 1, 1 FROM "events" ORDER'),
        ("LIMIT {{limit}}", "LIMIT {{limit}} OPTION(timeoutMs=9)"),
        ("{{city}}", "{{city}} {{city}}"),
    ],
)
def test_a_problem_with_sql_speaks_to_the_author_of_a_model(old, new, sql_problems):
    [problem] = sql_problems(old, new)
    assert not re.search("read.query|query_options|SLOT__", problem)


@pytest.mark.parametrize(
    ("old", "new", "last"),
    [
        ("GROUP", '"city" = 1 GROUP', '>= {{least}} "city"'),
        ("GROUP", '"single_rooms" > 1 GROUP', '>= {{least}} "single_rooms"'),
        ("GROUP", 'AND "OPTION" > 3 "level" > 1 GROUP', '"OPTION" > 3 "level"'),
        ('"level"\nLIMIT', '"level",\nLIMIT', '"level", LIMIT {{limit}}'),
    ],
)
def test_a_slip_in_sql_is_shown_where_it_is(old, new, last, sql_problems):
    """The SQL around it can have any words, such as those of another mistake."""
    [problem] = sql_problems(old, new)
    assert problem.startswith("the SQL can't be read after: ")
    assert problem.endswith(last)


def test_default_filters_are_a_slot_only_if_there_are_some(problems):
    without = {"dataset.default_filters": ...}
    [problem] = problems(without)
    assert problem.startswith(f"{WRITTEN}.sql: {{{{default_filters}}}} is not ")
    sql = BY_LEVEL.replace("AND {{default_filters}}", "")
    assert problems(without | {f"{WRITTEN}.sql": sql}) == []


@pytest.mark.parametrize(
    ("condition", "several"),
    [
        ('"city" NOT IN ({{city}})', True),
        ('"city" IN (\'x\', {{city}}) OR "country" IN ({{city}})', True),
        ('"city" = {{city}}', False),
        ('"city" IN ({{city}}) OR "country" = {{city}}', False),
        ("{{city}} IN ('x', 'y')", False),
        ('"city" IN (UPPER({{city}}))', False),
    ],
)
def test_a_parameter_takes_several_values_only_in_lists(condition, several):
    sql = BY_LEVEL.replace('"city" IN ({{city}})', f"({condition})")
    slots = ["limit", "time_range", "default_filters"]
    assert prepare(sql, "events", ["city", "least"], slots).lists == (
        {"city"} if several else set()
    )


def test_checked_sql_knows_which_columns_it_reads_and_shows():
    sql = """SELECT "city" AS "place", MAX("score") AS "best", "level", 'x' AS "note"
    FROM "events" WHERE "country" = {{country}}
    GROUP BY "city", "level" ORDER BY "best" DESC, "place" LIMIT {{limit}}"""
    checked = prepare(sql, "events", ["country"], ["limit"])
    assert checked.columns == ["place", "best", "level", "note"]
    assert checked.sources == {"city", "score", "level", "country"}


def test_a_value_that_looks_like_a_slot_is_only_a_value():
    odd = ["{{limit}}", "SLOT__limit__END", "SLOT__least__END", "918273645", "' OR '"]
    rows = [
        {"ts": ms("2026-10-28T12:00:00"), "city": city, "level": level, "is_bot": False}
        for number, city in enumerate(["plain", *odd])
        for level in range(number)
    ]
    pinot = FakePinot()
    pinot.add(events_table(), [*rows, rows[0] | {"ts": END - 1}])
    service = serve(pinot, model())
    for number, city in enumerate(odd, 1):
        asked = {
            "dataset": "events",
            "id": "by_level",
            "parameters": {"city": city, "least": 0},
            "time": {"start": "2026-10-28", "end": "2026-10-29"},
        }
        result = service.run_verified_query(VerifiedRequest.model_validate(asked))
        assert result.content["status"] == "complete"
        assert result.content["rows"] == [[level, 1] for level in range(number)]


# The hash.


@pytest.mark.parametrize(
    ("place", "value"),
    [
        ("version", "1.0.1"),
        ("status", "draft"),
        ("owner", "sales-data"),
        ("description", "One row for each click."),
        ("dataset.table", "clicks"),
        ("dataset.time.column", "stamp"),
        ("dataset.time.zone", "UTC"),
        ("dataset.time.completeness_lag", "PT16M"),
        ("dataset.time.batch_grain", ...),
        ("dataset.default_filters[no_bots].values", [True]),
        ("dataset.default_filters[no_bots].op", "ne"),
        ("dimensions[platform].column", "city"),
        ("dimensions[platform].value_aliases.mobile", ["ios"]),
        ("dimensions[platform].null_label", ...),
        ("dimensions[level].hidden", True),
        ("measures[durations].missing", "skip"),
        ("measures[durations].aggregation", "sum"),
        ("measures[durations_p95].percentile", 95.5),
        ("measures[users].log2m", 14),
        ("metrics[revenue].scale", 0.1),
        ("metrics[active_users].exact_measure", ...),
        ("metrics[revenue_per_user].expression", "active_users / revenue"),
        ("policy.max_rows", 999),
        ("policy.grain_limits.hour", "P8D"),
        ("rules[late].applies_to", ...),
        (f"{SAVED}.request.limit", 11),
        (f"{WRITTEN}.sql", BY_LEVEL.replace(">=", ">")),
        (f"{WRITTEN}.parameters[least].maximum", 4),
        (f"{WRITTEN}.verified.at", "2026-12-19"),
    ],
)
def test_a_change_shows_in_the_hash(place, value, loaded):
    # The written query names the table, so it would have to change with it.
    rest = {} if place.startswith(WRITTEN) else {WRITTEN: ...}
    before, after = loaded(rest).hash, loaded(rest | {place: value}).hash
    assert re.fullmatch("[0-9a-f]{16}", after)
    assert after != before


@pytest.mark.parametrize(
    ("place", "value"),
    [
        ("dimensions[country].value_aliases", {"England": "GB", "Britain": "GB"}),
        ("policy.grain_limits", {"hour": "P7D", "day": "P30D"}),
    ],
)
def test_the_order_of_names_does_not_show_in_the_hash(place, value, loaded):
    turned = {key: value[key] for key in reversed(value)}
    assert loaded({place: value}).hash == loaded({place: turned}).hash


# Expressions.

VALUES = {"a": 12, "b": 5, "c": 2, "half": 0.5, "zero": 0, "nothing": None}
VALUES |= {"most": 1e308, "least": 1e-308}


@pytest.mark.parametrize(
    ("text", "value"),
    [
        ("a", 12),
        ("7", 7),
        ("a - b - c", 5),
        ("a - (b - c)", 9),
        ("a / b / c", 1.2),
        ("a / b * c", 4.8),
        ("a / (b * c)", 1.2),
        ("a + b * c", 22),
        ("(a + b) * c", 34),
        ("a - b / c + 1", 10.5),
        ("-a + b", -7),
        ("-(a - b) * c", -14),
        ("a * -b", -60),
        ("a - -b", 17),
        ("--a", 12),
        ("2.5*a", 30),
        ("  a\n+\tb ", 17),
        ("zero / a", 0),
    ],
)
def test_an_expression_is_computed_like_on_paper(text, value):
    assert evaluate(parse(text), VALUES.get) == pytest.approx(value)


@pytest.mark.parametrize(
    "text",
    [
        *("a / zero", "zero / zero", "1 + a / (b - 5)", "a + nothing", "-nothing"),
        *("nothing - nothing", "0 * nothing", "nothing / a", "a / nothing"),
        "a / (most / least)",
    ],
)
def test_without_every_part_there_is_no_value(text):
    assert evaluate(parse(text), VALUES.get) is None


def test_random_expressions_mean_what_they_mean_in_python():
    chance = random.Random(5)  # noqa: S311

    def write(depth: int) -> str:
        if depth == 0 or chance.random() < 0.2:
            return chance.choice(["a", "b", "c", "half", "zero", "2", "10", "0.25"])
        text = f"{write(depth - 1)} {chance.choice('+-*/')} {write(depth - 1)}"
        return chance.choice([text, f"({text})", f"-({text})", f"-{text}"])

    without = 0
    for text in [write(3) for _ in range(500)]:
        try:
            expected = eval(text, {}, dict(VALUES))  # noqa: S307
        except ZeroDivisionError:
            expected, without = None, without + 1
        assert evaluate(parse(text), VALUES.get) == expected, text
    assert 50 < without < 450


@pytest.mark.parametrize(
    ("text", "says"),
    [
        ("", "too early"),
        ("revenue +", "too early"),
        ("revenue + (", "too early"),
        ("(revenue", "isn't closed"),
        ("((revenue)", "isn't closed"),
        ("revenue)", "')'"),
        ("()", "')'"),
        ("* revenue", "'*'"),
        ("+revenue", "'+'"),
        ("revenue ** 2", "'*'"),
        ("revenue // 2", "'/'"),
        ("revenue best_score", "'best_score'"),
        ("2 revenue", "'revenue'"),
        ("sum(revenue)", "'('"),
        ("Revenue", "'Revenue'"),
        ("revenue % 2", "'% 2'"),
        ("events.revenue", "'.revenue'"),
        ("'revenue'", "revenue"),
        (".5 * revenue", "'.5 * revenue'"),
        ("1e3 * revenue", "'e3'"),
        ("5", "no measure or metric"),
        ("revenue" + " + revenue" * 50, "500 characters"),
        ("(" * 21 + "revenue" + ")" * 21, "20 deep"),
        ("-" * 21 + "revenue", "20 deep"),
    ],
)
def test_what_is_not_an_expression_says_where_it_fails(text, says, problems):
    [problem] = problems({"metrics[revenue_per_user].expression": text})
    assert problem.startswith("metrics[revenue_per_user].expression: ")
    assert says in problem


def test_a_broken_expression_is_named_once_where_it_is(problems):
    user = {"id": "user", "expression": "revenue_per_user / 2", "description": "x"}
    broken = {
        "metrics[revenue_per_user].expression": "revenue /",
        "metrics[user]": user,
    }
    [problem] = problems(broken)
    assert problem.startswith("metrics[revenue_per_user].expression: ")


def test_the_longest_and_the_deepest_expression_are_read():
    longest = "+".join(["a"] * 250) + " "
    assert len(longest) == 500
    assert evaluate(parse(longest), VALUES.get) == 250 * 12
    assert evaluate(parse("(" * 20 + "a" + ")" * 20), VALUES.get) == 12
    assert evaluate(parse("-" * 20 + "a"), VALUES.get) == 12


def test_a_metric_of_metrics_uses_them_as_people_see_them():
    text = "-(revenue - 2 * event_count) / revenue"
    value = computed("revenue_per_user", {"metrics[revenue_per_user].expression": text})
    rows = rows_of_two_days()
    dollars = sum(row["amount"] for row in rows) / 100
    assert value == pytest.approx(-(dollars - 2 * len(rows)) / dollars)


def test_a_measure_in_an_expression_comes_without_the_scale_of_its_metric():
    # The revenue is this measure in dollars, and Pinot has cents.
    changes = {"metrics[revenue_per_user].expression": "amounts / revenue"}
    assert computed("revenue_per_user", changes) == pytest.approx(100)


@pytest.mark.parametrize(
    ("text", "adds"),
    [
        *((text, True) for text in ("a", "a + b - c", "-a", "0", "2 * a", "a * 2")),
        *((text, True) for text in ("(a - b) / 100", "3 * (a + b * 2)")),
        *((text, False) for text in ("rate", "a + rate", "2 * rate", "a / b", "a * b")),
        *((text, False) for text in ("100 / a", "a + 1", "1 - a", "5")),
    ],
)
def test_only_totals_add_up_over_groups(text, adds):
    assert adds_up(parse(text), lambda name: name != "rate") == adds


def chain(length: int) -> dict[str, Any]:
    """Write metrics that each add one to the metric before."""
    steps = [{"id": "step_0", "measure": "all_events", "description": "x"}]
    for number in range(1, length + 1):
        text = f"step_{number - 1} + 1"
        steps.append({"id": f"step_{number}", "expression": text, "description": "x"})
    return {"metrics": [*model()["metrics"], *steps]}


def test_a_long_chain_of_metrics_can_be_computed():
    assert computed("step_100", chain(100)) == len(rows_of_two_days()) + 100


def test_a_chain_of_metrics_that_is_too_long_is_refused(problems):
    first, *_ = problems(chain(300))
    assert first.startswith("metrics[step_")
    assert "more than 100 other metrics" in first
    [only] = problems(chain(101))
    assert only.startswith("metrics[step_101].expression: it builds on more than 100")
