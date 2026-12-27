"""Selective drift, evidence for sums, routing facts and replay coverage."""

import copy
import json
from pathlib import Path
from unittest.mock import patch

import pytest
import requests
from semantic_pinot import END, FakePinot, events, events_model, events_table, table

from mcp_pinot import tenant
from mcp_pinot.config import PinotConfig
from mcp_pinot.pinot_client import PinotClient
from mcp_pinot.semantic import cli, locks
from mcp_pinot.semantic.draft import draft
from mcp_pinot.semantic.governance import within
from mcp_pinot.semantic.loader import Loaded, load_models
from mcp_pinot.semantic.locks import LockError, check_drift, lock_text, write_lock
from mcp_pinot.semantic.model import ColumnTag
from mcp_pinot.semantic.patterns import read_patterns
from mcp_pinot.semantic.quarantine import load_selectively
from mcp_pinot.semantic.request import (
    DescribeRequest,
    FindRequest,
    LookupRequest,
    QueryRequest,
    VerifiedRequest,
)
from mcp_pinot.semantic.segments import part_stats
from mcp_pinot.semantic.service import Service
from mcp_pinot.semantic.templates import prepare


@pytest.fixture
def setup(tmp_path: Path) -> tuple[FakePinot, Path, Path]:
    pinot = FakePinot()
    pinot.add(events_table(), events())
    pinot.add(events_table("other"), events())
    folder = tmp_path / "models"
    folder.mkdir()
    for name, mode in (("events", "allow"), ("other", "check")):
        model = events_model(id=name, policy={"read_query": mode})
        model["dataset"]["table"] = name
        (folder / f"{name}.json").write_text(json.dumps(model), encoding="utf-8")
    lock = tmp_path / "semantic.lock"
    write_lock(lock, lock_text(folder, pinot), folder)
    return pinot, folder, lock


def drop_city(pinot: FakePinot, name: str) -> None:
    definition = copy.deepcopy(pinot.definitions[name])
    schema = definition["schema"]
    schema["dimensionFieldSpecs"] = [
        spec for spec in schema["dimensionFieldSpecs"] if spec["name"] != "city"
    ]
    pinot.definitions[name] = definition


def drop_time(pinot: FakePinot, name: str) -> None:
    """Change what every answer depends on, so that the whole model is held."""
    definition = copy.deepcopy(pinot.definitions[name])
    schema = definition["schema"]
    schema["dateTimeFieldSpecs"] = [
        spec for spec in schema["dateTimeFieldSpecs"] if spec["name"] != "ts"
    ]
    pinot.definitions[name] = definition


def test_selective_loading_holds_back_only_the_drifted_model(setup):
    pinot, folder, lock = setup
    drop_time(pinot, "other")
    service = load_selectively(load_models(folder), lock, pinot)
    assert list(service.entries) == ["events"]
    assert list(service.quarantined) == ["other"]
    assert "out of date" in service.objections("SELECT city FROM other LIMIT 1")[0]
    assert service.objections("SELECT city FROM events LIMIT 1") == []
    assert pinot.queries == []


@pytest.mark.parametrize(
    ("name", "before"),
    [
        ("events", "complete"),  # Held id, also another model's table.
        ("events_raw", "complete"),  # Held table, near a healthy model's id.
        ("Events", "refused"),  # Ambiguous before the table changed.
    ],
)
def test_selective_loading_never_redirects_to_another_dataset(tmp_path, name, before):
    pinot = FakePinot()
    for dataset, table_name, count in (
        ("events", "events_raw", 2000),
        ("mobile_events", "events", 1000),
        ("event_raw", "mobile", 1000),
    ):
        model = events_model(id=dataset)
        model["dataset"]["table"] = table_name
        (tmp_path / f"{dataset}.json").write_text(json.dumps(model), "utf-8")
        pinot.add(events_table(table_name), events(count))
    lock = tmp_path / "semantic.lock"
    write_lock(lock, lock_text(tmp_path, pinot), tmp_path)
    loaded = load_models(tmp_path)

    def ask(dataset):
        request = QueryRequest(
            dataset=dataset,
            metrics=["event_count"],
            time={"start": "2026-10-31", "end": "2026-11-07"},
        )
        return service.query_metrics(request).content

    service = load_selectively(loaded, lock, pinot)
    first = ask(name)
    assert first["status"] == before
    if before == "complete":
        assert first["rows"] == [[831]]
    drop_time(pinot, "events_raw")
    service = load_selectively(loaded, lock, pinot)
    assert list(service.quarantined) == ["events"]
    pinot.queries.clear()
    result = ask(name)
    assert result["status"] == "refused", result.get("rows")
    assert pinot.queries == []
    # Healthy ids and their unambiguous aliases still work.
    for healthy in ("mobile_events", "event_raw", "mobile", "Mobile"):
        assert ask(healthy)["rows"] == [[403]]


def test_selective_loading_stops_when_no_model_is_left(setup):
    pinot, folder, lock = setup
    drop_time(pinot, "events")
    drop_time(pinot, "other")
    with pytest.raises(LockError):
        load_selectively(load_models(folder), lock, pinot)


def test_selective_loading_does_not_set_aside_a_changed_model(setup):
    pinot, folder, lock = setup
    file = folder / "other.json"
    model = json.loads(file.read_text(encoding="utf-8"))
    file.write_text(json.dumps(model | {"version": "2.0.0"}), encoding="utf-8")
    with pytest.raises(LockError, match="changed since the lock"):
        load_selectively(load_models(folder), lock, pinot)


@pytest.mark.parametrize("tagged", ["seconds", "SECONDS"])
def test_a_column_that_is_only_tagged_is_locked(setup, tagged):
    pinot, folder, lock = setup
    file = folder / "other.json"
    model = json.loads(file.read_text(encoding="utf-8"))
    model["columns"] = {tagged: {"sensitivity": "public"}}
    file.write_text(json.dumps(model), encoding="utf-8")
    write_lock(lock, lock_text(folder, pinot), folder)
    changed = copy.deepcopy(pinot.definitions["other"])
    [spec] = [
        spec
        for spec in changed["schema"]["dateTimeFieldSpecs"]
        if spec["name"] == "seconds"
    ]
    spec["format"] = "1:MILLISECONDS:EPOCH"
    pinot.definitions["other"] = changed
    assert [str(it) for it in check_drift(folder, lock, pinot)] == [
        "other (approved): columns.seconds.time_unit: was SECONDS, is now MILLISECONDS"
    ]
    service = load_selectively(load_models(folder), lock, pinot)
    # Nothing that is compiled reads the column, so only SQL is closed.
    assert service.quarantined == {}
    assert service.entries["other"].model.stale == frozenset()
    assert service.objections("SELECT seconds FROM other LIMIT 1")


def test_a_lock_that_is_replaced_during_the_check_is_read_once(setup, monkeypatch):
    pinot, folder, lock = setup
    file = folder / "other.json"
    model = json.loads(file.read_text(encoding="utf-8"))
    file.write_text(json.dumps(model | {"version": "2.0.0"}), encoding="utf-8")
    newer = lock_text(folder, pinot)
    file.write_text(json.dumps(model), encoding="utf-8")
    drop_city(pinot, "events")
    read = locks.read_lock

    def replaced_after_reading(path):
        entries = read(path)
        write_lock(path, newer, folder)
        return entries

    monkeypatch.setattr(locks, "read_lock", replaced_after_reading)
    service = load_selectively(load_models(folder), lock, pinot)
    # The first snapshot fits both models, so only the changed table makes one stale.
    assert service.entries["events"].model.stale == {"dimensions[city]"}
    assert not hasattr(service.entries["other"].model, "stale")


def test_an_unreadable_table_is_held_without_trying_a_second_snapshot(
    setup, monkeypatch
):
    pinot, folder, lock = setup
    retype(pinot, "city", "INT")
    read = pinot.get_table_definition
    calls = []

    def unavailable_once(name):
        calls.append(name)
        if name == "events" and calls.count(name) == 1:
            raise requests.ConnectionError("down")
        return read(name)

    monkeypatch.setattr(pinot, "get_table_definition", unavailable_once)
    service = load_selectively(load_models(folder), lock, pinot)
    assert list(service.quarantined) == ["events"]
    assert list(service.entries) == ["other"]
    assert calls.count("events") == 1


def test_routing_is_compared_only_if_it_was_locked(setup):
    pinot, folder, lock = setup
    routed = copy.deepcopy(pinot.definitions["events"])
    routed["offline"]["routing"] = {"segmentPrunerTypes": ["time"]}
    pinot.definitions["events"] = routed
    assert check_drift(folder, lock, pinot) == []
    write_lock(lock, lock_text(folder, pinot), folder)
    del routed["offline"]["routing"]
    [found] = check_drift(folder, lock, pinot)
    assert "routing.offline.segment_pruners" in found.text


class SegmentedPinot(FakePinot):
    """A stand-in with two segments, whose metadata also holds what isn't kept."""

    incomplete = False

    def get_segment_columns(self, tableName, part, columns):
        def segment(count):
            return {
                "startTimeMillis": 123456789,
                "columns": [
                    {"fieldSpec": {"name": name}, "cardinality": count, "min": "raw"}
                    for name in columns
                ],
            }

        metadata = {"secret_1": segment(3), "secret_2": segment(5)}
        if self.incomplete:
            del metadata["secret_2"]
        return [{part: ["secret_1", "secret_2"]}], metadata


def test_segment_stats_are_opt_in_advisory_counts(setup):
    _, folder, lock = setup
    pinot = SegmentedPinot()
    pinot.add(events_table(), events())
    pinot.add(events_table("other"), events())
    assert "segment_stats" not in lock_text(folder, pinot)
    text = lock_text(folder, pinot, segment_stats=True)
    stats = json.loads(text)["models"][0]["segment_stats"]
    assert stats["advisory"] is True
    assert stats["parts"]["offline"]["segments"] == 2
    assert stats["parts"]["offline"]["columns"]["city"] == {
        "max_per_segment": 5,
        "sum": 8,
    }
    assert not any(word in text for word in ("secret", "raw", "123456789"))
    write_lock(lock, text, folder)
    assert check_drift(folder, lock, pinot) == []
    pinot.incomplete = True
    with pytest.raises(LockError, match="incomplete or not valid"):
        lock_text(folder, pinot, segment_stats=True)


def answered(content):
    response = requests.Response()
    response.status_code = 200
    response._content = json.dumps(content).encode()
    return response


@pytest.mark.parametrize(("listed", "failing"), [(3, False), (3, True), (66, False)])
def test_the_client_reads_the_segments_that_a_bulk_answer_leaves_out(
    listed, failing, caplog
):
    names = [f"secret {index}" for index in range(listed)]
    one = {"columns": [{"fieldSpec": {"name": "Dest"}, "cardinality": 9}]}
    urls = []

    def get(url, **_):
        urls.append(url)
        if url.endswith("/segments/flights_OFFLINE"):
            return answered([{"OFFLINE": names}])
        if "/flights_OFFLINE/metadata?" in url:
            return answered({names[0]: one})
        if failing:
            raise requests.ConnectionError(url)
        return answered(one)

    client = PinotClient(
        PinotConfig(
            controller_url="http://localhost:9000",
            broker_host="localhost",
            broker_port=8000,
            broker_scheme="http",
            username=None,
            password=None,
            token=None,
            database="",
            use_msqe=False,
            request_timeout=60,
            connection_timeout=60,
            query_timeout=60,
        )
    )
    with patch("mcp_pinot.pinot_client.requests.get", get):
        if failing or listed > 65:
            with pytest.raises(ValueError) as error:
                client.get_segment_columns("flights", "OFFLINE", ["Dest", "A&B"])
            assert "secret" not in str(error.value) + caplog.text
            assert len(urls) == (3 if failing else 2)
            return
        _, found = client.get_segment_columns("flights", "OFFLINE", ["Dest", "A&B"])
    assert found == dict.fromkeys(names, one)
    assert urls[2].endswith(
        "/segments/flights_OFFLINE/secret%201/metadata?columns=Dest&columns=A%26B"
    )
    assert len(urls) == 4


@pytest.mark.parametrize("listed", [["a"], ["a", "a", "b"], ["a", "b", "c"]])
def test_segment_stats_need_exactly_the_listed_segments(listed):
    column = {"fieldSpec": {"name": "Dest"}, "cardinality": 1}

    class Source:
        def get_segment_columns(self, tableName, part, columns):
            metadata = {name: {"columns": [column]} for name in ("a", "b")}
            return [{part: listed}], metadata

    with pytest.raises(ValueError, match="incomplete or not valid"):
        part_stats(Source(), "flights", "offline", ["Dest"])


def test_a_sum_needs_evidence():
    definition = table("sales", {}, {"amount": "LONG", "balance": "LONG"})
    assert "aggregation: sum" not in draft("sales", definition)
    definition["offline"]["tableIndexConfig"]["starTreeIndexConfigs"] = [
        {"dimensionsSplitOrder": [], "functionColumnPairs": ["SUM__amount"]}
    ]
    text = draft("sales", definition)
    assert "column: amount" in text
    assert "column: balance" not in text


def test_reviewed_queries_give_evidence_but_no_literals():
    patterns = read_patterns(
        "SELECT city, SUM(balance) FROM sales WHERE city = 'secret' GROUP BY city;"
        "SELECT SUM(amount) FROM elsewhere",
        "sales",
    )
    definition = table("sales", {"city": "STRING"}, {"amount": "INT", "balance": "INT"})
    text = draft("sales", definition, patterns)
    assert "column: balance" in text
    assert "column: amount" not in text
    assert "Grouped by: city (1)" in text
    assert "secret" not in text
    with pytest.raises(ValueError, match="can't be parsed") as error:
        read_patterns("SELECT 'secret", "sales")
    assert "secret" not in str(error.value)


def test_skipping_a_statement_does_not_log_reviewed_sql(caplog):
    patterns = read_patterns(
        "EXPLAIN SELECT SUM(amount) FROM sales WHERE city = 'Oslo';"
        "SELECT SUM(balance) FROM sales",
        "sales",
    )
    assert patterns.queries == 1
    assert patterns.summed == {"balance": 1}
    assert "Oslo" not in caplog.text
    assert "EXPLAIN SELECT" not in caplog.text


def test_init_reads_reviewed_queries(tmp_path, capsys):
    pinot = FakePinot()
    pinot.add(table("sales", {}, {"amount": "INT"}), [])
    queries = tmp_path / "reviewed.sql"
    queries.write_text("SELECT SUM(amount) FROM sales", encoding="utf-8")
    assert cli.main(["init", "sales", "--queries", str(queries)], pinot) == 0
    assert "column: amount" in capsys.readouterr().out


FIRST, SECOND = "other: everyone", "second: everyone"


@pytest.mark.parametrize(
    ("datasets", "change", "missing", "failed"),
    [
        (["other", "second"], None, [], 0),
        # A table that only one model has, and that is no id, still names its model.
        (["events", "second"], None, [], 0),
        (["Events", "second"], None, [], 0),
        (["other"], "bad_dataset", [FIRST, SECOND], 1),
        (["other"], "list_id", [FIRST, SECOND], 1),
        (["other"], "dict_id", [FIRST, SECOND], 1),
        # The table of the second model is the id of the first one, which is what runs.
        (["other"], None, [SECOND], 0),
        (["other", "second"], "dry_run", [FIRST, SECOND], 0),
        (["other", "second"], "wrong_rows", [FIRST, SECOND], 2),
    ],
)
def test_require_verified_needs_a_matching_run_of_each_query(
    tmp_path, capsys, monkeypatch, datasets, change, missing, failed
):
    monkeypatch.setattr("mcp_pinot.semantic.service.clock.time_ns", lambda: END * 10**6)
    pinot = FakePinot()
    folder = tmp_path / "models"
    folder.mkdir()
    query = {
        "id": "everyone",
        "question": "How many events?",
        "request": {"metrics": ["event_count"]},
        "verified": {"by": "growth-data", "at": "2026-12-01"},
    }
    for name, source in (("other", "events"), ("second", "other")):
        pinot.add(events_table(source), events())
        model = events_model(id=name, verified_queries=[query])
        model["dataset"]["table"] = source
        (folder / f"{name}.json").write_text(json.dumps(model), "utf-8")
    count = sum(not event["is_bot"] for event in events())
    expect = {
        "status": "complete",
        "columns": ["event_count"],
        "rows": [[count + (change == "wrong_rows")]],
    }
    arguments = {"id": "everyone", "time": {"start": "2026-10-24", "end": "2026-11-08"}}
    if change == "bad_dataset":
        arguments["dataset"] = []
    if change in ("list_id", "dict_id"):
        arguments["id"] = [] if change == "list_id" else {}
    if change == "dry_run":
        arguments["dry_run"] = True
        expect = {"status": "planned", "fields": {"status": "planned"}}
    cases = [
        {
            "id": name.lower(),
            "description": "All events",
            "tool": "run_verified_query",
            "arguments": {"dataset": name, **arguments},
            "expect": expect,
        }
        for name in datasets
    ]
    file = tmp_path / "cases.json"
    corpus = {"format": "pinot.semantic.eval/v1", "cases": cases}
    file.write_text(json.dumps(corpus), "utf-8")
    command = ["eval", str(folder), str(file), "--json"]

    assert cli.main(command, pinot) == int(failed > 0)
    plain = json.loads(capsys.readouterr().out)
    assert (plain["ok"], plain["failed"]) == (not failed, failed)
    assert "missing_verified" not in plain

    assert cli.main([*command, "--require-verified"], pinot) == int(bool(missing))
    out, err = capsys.readouterr()
    assert json.loads(out) == plain | {"ok": not missing, "missing_verified": missing}
    assert err.splitlines() == [
        f"No matching case has the rows of {item}" for item in missing
    ]


WEEK = {"start": "2026-10-28", "end": "2026-11-04"}
CHECKED = {"by": "growth-data", "at": "2026-12-01"}


def written(name: str, column: str) -> dict:
    """A verified query with SQL that reads one column."""
    return {
        "id": name,
        "question": f"Which {column} values are there?",
        "sql": (
            f'SELECT "{column}" AS "found", COUNT(*) AS "events" FROM "events" '  # noqa: S608
            "WHERE {{time_range}} AND {{default_filters}} "
            f'GROUP BY "{column}" ORDER BY "{column}" LIMIT {{{{limit}}}}'
        ),
        "verified": CHECKED,
    }


def saved(name: str, **request) -> dict:
    return {
        "id": name,
        "question": f"What about {name}?",
        "request": {"metrics": ["event_count"], **request},
        "verified": CHECKED,
    }


# An output column that only shares its name with a column of the table.
COUNTED = written("counted_as_city", "country")
COUNTED["sql"] = COUNTED["sql"].replace('AS "events" FROM', 'AS "city" FROM')
COUNTED["sql"] = COUNTED["sql"].replace(
    'ORDER BY "country"', 'ORDER BY "city" DESC, "country"'
)


QUERIES = [
    written("by_city", "city"),
    written("by_country", "country"),
    COUNTED,
    saved("split_by_city", dimensions=["city"]),
    saved("total"),
]


def locked(tmp_path: Path, pinot: FakePinot, *models: dict) -> tuple[Path, Path]:
    folder = tmp_path / "models"
    folder.mkdir()
    for model in models:
        file = folder / f"{model['id']}.json"
        file.write_text(json.dumps(model), encoding="utf-8")
    lock = tmp_path / "semantic.lock"
    write_lock(lock, lock_text(folder, pinot), folder)
    return folder, lock


def retype(pinot: FakePinot, column: str, kind: str) -> None:
    definition = copy.deepcopy(pinot.definitions["events"])
    for specs in definition["schema"].values():
        for spec in specs if isinstance(specs, list) else []:
            if spec["name"] == column:
                spec["dataType"] = kind
    pinot.definitions["events"] = definition


@pytest.fixture
def partial(tmp_path: Path, monkeypatch):
    """A model of which only what reads city is stale."""
    monkeypatch.setattr("mcp_pinot.semantic.service.clock.time_ns", lambda: END * 10**6)
    pinot = FakePinot()
    pinot.add(events_table(), events())
    model = events_model(verified_queries=QUERIES, policy={"read_query": "allow"})
    folder, lock = locked(tmp_path, pinot, model)
    retype(pinot, "city", "INT")
    loaded = load_models(folder)
    return pinot, loaded, load_selectively(loaded, lock, pinot)


def test_a_changed_column_makes_only_what_reads_it_stale(partial):
    pinot, loaded, service = partial
    model = service.entries["events"].model
    assert service.quarantined == {}
    assert model.stale == {
        "dimensions[city]",
        "verified_queries[by_city]",
        "verified_queries[split_by_city]",
    }
    # Provenance still names the model as it was approved.
    assert model.hash == loaded.models["events.json"].hash

    def run(query):
        request = VerifiedRequest(dataset="events", id=query, time=WEEK)
        return service.run_verified_query(request).content

    def ask(**more):
        request = QueryRequest(dataset="events", time=WEEK, **more)
        return service.query_metrics(request).content

    pinot.queries.clear()
    for refused in (
        run("by_city"),
        run("split_by_city"),
        ask(metrics=["event_count"], dimensions=["city"]),
        ask(
            metrics=["event_count"],
            filters=[{"dimension": "city", "values": ["Oslo"]}],
        ),
        service.lookup_values(
            LookupRequest(dataset="events", dimension="city", values=["Oslo"])
        ).content,
    ):
        assert refused["status"] == "refused", refused
    # Checks of the broker and the time may run, but nothing reads the column.
    assert not any('"city"' in query.sql for query in pinot.queries)
    assert run("total")["status"] == "complete"
    assert run("by_country")["status"] == "complete"
    assert run("counted_as_city")["status"] == "complete"
    assert ask(metrics=["event_count", "revenue"])["status"] == "complete"


REACHED = [
    saved("total"),
    saved("revenue_sorted", metrics=["revenue"], order_by=[{"metric": "revenue"}]),
    saved(
        "ratio_above",
        metrics=["event_count", "revenue_per_user"],
        having=[{"metric": "revenue_per_user", "op": "gt", "value": 0}],
    ),
    saved("active", metrics=["active_users"]),
    saved("on_web", filters=[{"dimension": "platform", "values": ["web"]}]),
    saved("chosen")
    | {
        "parameters": [
            {"name": "where", "dimension": "platform", "required": False},
        ]
    },
    written("by_country", "country")
    | {
        "id": "sql_filter",
        "sql": (
            'SELECT COUNT(*) AS "events" FROM "events" WHERE {{time_range}} '
            'AND {{default_filters}} AND "amount" > 5 LIMIT {{limit}}'
        ),
    },
    written("by_country", "country")
    | {
        "id": "sql_order",
        "sql": (
            'SELECT "country" AS "found" FROM "events" WHERE {{time_range}} '
            'AND {{default_filters}} GROUP BY "country" '
            'ORDER BY SUM("amount") DESC LIMIT {{limit}}'
        ),
    },
]


@pytest.mark.parametrize(
    ("column", "kind", "dimensions", "measures", "metrics", "queries"),
    [
        (
            "amount",
            "INT",
            set(),
            {"amounts"},
            {"revenue", "revenue_per_user", "revenue_index"},
            {"revenue_sorted", "ratio_above", "sql_filter", "sql_order"},
        ),
        (
            "user_id",
            "INT",
            set(),
            {"users", "users_exact"},
            {"active_users", "revenue_per_user", "revenue_index"},
            {"ratio_above", "active"},
        ),
        (  # A measure can read a column only in its filter.
            "platform",
            "INT",
            {"platform"},
            {"web_events"},
            {"web_share"},
            {"on_web", "chosen"},
        ),
    ],
)
def test_a_changed_column_reaches_all_that_is_built_on_it(
    tmp_path, monkeypatch, column, kind, dimensions, measures, metrics, queries
):
    monkeypatch.setattr("mcp_pinot.semantic.service.clock.time_ns", lambda: END * 10**6)
    pinot = FakePinot()
    pinot.add(events_table(), events())
    model = events_model(verified_queries=REACHED)
    model["metrics"].append(
        {
            "id": "revenue_index",
            "expression": "revenue_per_user * 100",
            "description": "Two steps away from its measures.",
        }
    )
    folder, lock = locked(tmp_path, pinot, model)
    retype(pinot, column, kind)
    service = load_selectively(load_models(folder), lock, pinot)
    assert service.quarantined == {}
    assert service.entries["events"].model.stale == {
        *(f"dimensions[{name}]" for name in dimensions),
        *(f"measures[{name}]" for name in measures),
        *(f"metrics[{name}]" for name in metrics),
        *(f"verified_queries[{name}]" for name in queries),
    }

    # Discovery offers exactly the rest.
    found = service.describe_dataset(DescribeRequest(dataset="events")).content
    lost = {item["id"] for item in found["dataset"]["unavailable"]}
    assert lost == dimensions | metrics | queries
    every = {item["id"] for item in model["metrics"]}
    listed = {item["id"] for item in found["dataset"]["metrics"]}
    assert listed == every - metrics
    for name in metrics:
        search = service.find_metrics(FindRequest(query=name)).content
        for dataset in search["datasets"]:
            assert name not in {item["id"] for item in dataset.get("metrics", [])}

    # Requests agree with it, and what is refused never reads the column.
    def ask(name, **more):
        request = QueryRequest(dataset="events", metrics=[name], time=WEEK, **more)
        return service.query_metrics(request).content["status"]

    def run(name):
        request = VerifiedRequest(dataset="events", id=name, time=WEEK)
        return service.run_verified_query(request).content["status"]

    pinot.queries.clear()
    assert {name: ask(name) for name in metrics} == dict.fromkeys(metrics, "refused")
    assert {name: run(name) for name in queries} == dict.fromkeys(queries, "refused")
    if "active_users" in metrics:
        assert ask("active_users", exactness="exact") == "refused"
    assert not any(f'"{column}"' in query.sql for query in pinot.queries)
    healthy = every - metrics
    assert {name: ask(name) for name in healthy} == dict.fromkeys(healthy, "complete")
    sound = {item["id"] for item in REACHED} - queries
    assert {name: run(name) for name in sound} == dict.fromkeys(sound, "complete")
    if "active_users" in healthy:
        assert ask("active_users", exactness="exact") == "complete"


def test_stale_parts_are_listed_and_sql_is_closed(partial):
    pinot, _, service = partial
    found = service.describe_dataset(DescribeRequest(dataset="events")).content
    dataset = found["dataset"]
    assert {item["id"] for item in dataset["unavailable"]} == {
        "city",
        "by_city",
        "split_by_city",
    }
    assert "city" not in {item["id"] for item in dataset["dimensions"]}
    assert dataset["sql"] == "This table isn't open to SQL."
    search = service.find_metrics(FindRequest(query="events by city")).content
    assert "city" not in {item["id"] for item in search["datasets"][0]["dimensions"]}
    pinot.queries.clear()
    # The owner allows SQL, but not while the table differs from the lock.
    for sql in (
        "SELECT COUNT(*) FROM events",
        "SELECT COUNT(*) FROM events_OFFLINE",
        "not SQL, but about events",
    ):
        assert "out of date" in service.objections(sql)[0]
    assert service.objections("SELECT COUNT(*) FROM elsewhere") == []
    assert "open to SQL" in service.guide()
    # Governed SQL starts from the session, and stops at its problem.
    assert service.session("events").bound.problem
    assert pinot.queries == []


def test_stale_parts_stay_hidden_if_the_facts_cannot_be_read(tmp_path, monkeypatch):
    pinot = FakePinot()
    pinot.add(events_table(), events())
    folder, lock = locked(tmp_path, pinot, events_model())
    retype(pinot, "amount", "INT")
    service = load_selectively(load_models(folder), lock, pinot)

    def fail(name):
        raise requests.ConnectionError("down")

    monkeypatch.setattr(pinot, "get_table_definition", fail)
    found = service.find_metrics(FindRequest(query="revenue"))
    [dataset] = found.content["datasets"]
    assert "revenue" not in {item["id"] for item in dataset["metrics"]}
    assert "event_count" in {item["id"] for item in dataset["metrics"]}
    assert all(
        "revenue" not in item["arguments"].get("metrics", [])
        for item in found.content.get("follow_ups", [])
    )


def test_stale_query_cannot_match_or_reappear_above_a_ceiling(tmp_path):
    pinot = FakePinot()
    pinot.add(events_table(), events())
    query = saved("journeys", dimensions=["city"])
    model = events_model(
        columns={
            "city": {"sensitivity": "confidential", "value_exposure": "enumerated"}
        },
        verified_queries=[query],
    )
    folder, lock = locked(tmp_path, pinot, model)
    retype(pinot, "city", "INT")
    service = load_selectively(load_models(folder), lock, pinot)
    result = service.find_metrics(FindRequest(query="journeys")).content
    assert "No metric matches" in result["verdict"]
    entry = service.entries["events"]
    narrowed = within(entry.model, entry.templates, "internal")
    assert narrowed is not None and not narrowed.verified_queries
    scoped = Service(Loaded({"events": narrowed}, {}), pinot)
    found = scoped.describe_dataset(DescribeRequest(dataset="events")).content
    assert "journeys" not in json.dumps(found)
    assert scoped.session("events").bound.problem


def test_a_narrower_view_of_a_stale_model_stays_stale(partial):
    pinot, _, service = partial
    entry = service.entries["events"]
    tagged = entry.model.model_copy(
        update={"columns": {"country": ColumnTag(sensitivity="confidential")}}
    )
    narrowed = within(tagged, entry.templates, "internal")
    assert narrowed is not None
    assert narrowed.stale == entry.model.stale
    # The agent profile serves a plain service over such a view.
    scoped = Service(Loaded({"events": narrowed}, {}), pinot)
    assert scoped.session("events").bound.problem
    request = VerifiedRequest(dataset="events", id="split_by_city", time=WEEK)
    assert scoped.run_verified_query(request).content["status"] == "refused"


@pytest.mark.parametrize("column", ["ts", "is_bot"])
def test_a_change_under_every_answer_holds_the_whole_model(tmp_path, column):
    pinot = FakePinot()
    pinot.add(events_table(), events())
    pinot.add(events_table("other"), events())
    other = events_model(id="other")
    other["dataset"]["table"] = "other"
    folder, lock = locked(tmp_path, pinot, events_model(), other)
    retype(pinot, column, "STRING")
    service = load_selectively(load_models(folder), lock, pinot)
    assert list(service.quarantined) == ["events"]
    assert list(service.entries) == ["other"]


def test_a_change_beside_the_columns_holds_the_whole_model(tmp_path):
    pinot = FakePinot()
    pinot.add(events_table(), events())
    pinot.add(events_table("other"), events())
    other = events_model(id="other")
    other["dataset"]["table"] = "other"
    folder, lock = locked(tmp_path, pinot, events_model(), other)
    retype(pinot, "city", "INT")
    definition = copy.deepcopy(pinot.definitions["events"])
    config = definition["offline"].setdefault("segmentsConfig", {})
    config["timeColumnName"] = "seconds"
    pinot.definitions["events"] = definition
    service = load_selectively(load_models(folder), lock, pinot)
    assert list(service.quarantined) == ["events"]


def test_another_model_of_the_table_keeps_its_answers_but_not_sql(tmp_path):
    pinot = FakePinot()
    pinot.add(events_table(), events())
    small = events_model(
        id="small",
        dimensions=[{"id": "is_bot", "column": "is_bot", "hidden": True}],
        measures=[{"id": "all_events", "aggregation": "count"}],
        metrics=[
            {"id": "event_count", "measure": "all_events", "description": "Events."}
        ],
    )
    folder, lock = locked(tmp_path, pinot, events_model(), small)
    retype(pinot, "city", "INT")
    service = load_selectively(load_models(folder), lock, pinot)
    assert service.entries["events"].model.stale == {"dimensions[city]"}
    assert service.entries["small"].model.stale == frozenset()
    request = QueryRequest(dataset="small", metrics=["event_count"], time=WEEK)
    assert service.query_metrics(request).content["status"] != "refused"
    assert service.session("small").bound.problem


def test_tenants_get_no_dataset_with_a_changed_table(partial, monkeypatch):
    from mcp_pinot import server

    _, _, service = partial
    seen = {}

    def load(path, models, issuers, pinot):
        seen.update(models)
        raise tenant.TenantError("stop here")

    monkeypatch.setattr(tenant, "load_tenancy", load)
    monkeypatch.setattr(server.server_config, "transport", "http")
    monkeypatch.setattr(server.server_config, "auth_provider", "oauth")
    with pytest.raises(SystemExit, match="stop here"):
        server._load_tenancy("tenants.yaml", service, "https://issuer.example")
    assert seen == {}


@pytest.mark.parametrize(
    "condition",
    [
        (
            'COUNT(*) AS "seconds" FROM "events" WHERE {{time_range}} '
            + 'AND {{default_filters}} AND "seconds" > 5'
        ),
        (
            'COUNT(*) FILTER (WHERE "seconds" > 5) AS "seconds" FROM "events" '
            + "WHERE {{time_range}} AND {{default_filters}}"
        ),
        (
            'COUNT(*) AS "seconds" FROM "events" WHERE {{time_range}} '
            + 'AND {{default_filters}} GROUP BY "country" ORDER BY MAX("seconds")'
        ),
        (
            'COUNT(*) AS "seconds" FROM "events" WHERE {{time_range}} '
            + 'AND {{default_filters}} GROUP BY "country" HAVING MAX("seconds") > 5 '
            + 'ORDER BY "seconds"'
        ),
    ],
    ids=["where", "filter", "order", "having"],
)
def test_a_column_is_a_dependency_despite_an_alias(tmp_path, monkeypatch, condition):
    monkeypatch.setattr("mcp_pinot.semantic.service.clock.time_ns", lambda: END * 10**6)
    pinot = FakePinot()
    pinot.add(events_table(), events())
    query = {
        "id": "shadowed",
        "question": "How many late events?",
        "sql": f"SELECT {condition} LIMIT {{{{limit}}}}",
        "verified": CHECKED,
    }
    # An ORDER BY still names the output column; the table has no column "total".
    ordered = written("by_country", "country")
    ordered["sql"] = ordered["sql"].replace('"events" FROM', '"total" FROM')
    ordered["sql"] = ordered["sql"].replace('ORDER BY "country"', 'ORDER BY "total"')
    model = events_model(verified_queries=[query, ordered])
    folder, lock = locked(tmp_path, pinot, model)
    [entry] = json.loads(lock.read_text(encoding="utf-8"))["models"]
    assert "seconds" in entry["table"]["columns"]
    assert "total" not in entry["table"]["columns"]

    definition = copy.deepcopy(pinot.definitions["events"])
    [spec] = [
        spec
        for spec in definition["schema"]["dateTimeFieldSpecs"]
        if spec["name"] == "seconds"
    ]
    spec["format"] = "1:MILLISECONDS:EPOCH"
    pinot.definitions["events"] = definition
    service = load_selectively(load_models(folder), lock, pinot)
    assert service.entries["events"].model.stale == {"verified_queries[shadowed]"}
    pinot.queries.clear()
    request = VerifiedRequest(dataset="events", id="shadowed", time=WEEK)
    assert service.run_verified_query(request).content["status"] == "refused"
    assert pinot.queries == []


@pytest.mark.parametrize(
    ("output", "rest", "is_read"),
    [
        ("COUNT(*)", 'ORDER BY "x" DESC', False),
        ("COUNT(*)", 'HAVING ("x") > 5 AND NOT "x" IN (7, 8) ORDER BY "x"', False),
        ("COUNT(*)", 'ORDER BY ABS("x" - 5)', False),
        ("COUNT(*)", 'ORDER BY ABS(MAX("x"))', True),
        ("COUNT(*)", 'HAVING "x" > 5 AND MAX("x") > 5 ORDER BY "x"', True),
        ("COUNT(*)", 'HAVING ANY_VALUE("x") > 5 ORDER BY 1', True),
        ("COUNT(*)", 'ORDER BY "events"."x"', True),
        ("COUNT(*)", 'GROUP BY "x" ORDER BY "x"', True),
        ("COUNT(*)", 'GROUP BY ABS("x") ORDER BY 1', True),
        ('UPPER("city")', 'GROUP BY "x" HAVING "x" <> \'A\' ORDER BY "x"', False),
        ('UPPER("city")', 'GROUP BY LOWER("x") ORDER BY 1', True),
        ('UPPER("city")', 'GROUP BY "x" ORDER BY LOWER("x")', True),
        ('UPPER("city")', 'GROUP BY "x" ORDER BY CAST("x" AS INT)', True),
        ('UPPER("city")', 'GROUP BY "x" HAVING LENGTH("x") > 5 ORDER BY "x"', True),
    ],
)
def test_a_name_after_the_select_list_is_a_column_unless_it_is_surely_an_output(
    output, rest, is_read
):
    parts = ["SELECT", output, 'AS "x" FROM "events"', rest, "LIMIT {{limit}}"]
    sql = " ".join(parts)
    assert ("x" in prepare(sql, "events", [], ["limit"]).sources) is is_read
