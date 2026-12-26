"""Selective drift, evidence for sums, routing facts and replay coverage."""

import copy
import json
from pathlib import Path
from unittest.mock import patch

import pytest
import requests
from semantic_pinot import FakePinot, events, events_model, events_table, table

from mcp_pinot.config import PinotConfig
from mcp_pinot.pinot_client import PinotClient
from mcp_pinot.semantic import cli, locks
from mcp_pinot.semantic.draft import draft
from mcp_pinot.semantic.evaluation import Corpus
from mcp_pinot.semantic.loader import load_models
from mcp_pinot.semantic.locks import LockError, check_drift, lock_text, write_lock
from mcp_pinot.semantic.patterns import read_patterns
from mcp_pinot.semantic.quarantine import load_selectively
from mcp_pinot.semantic.replay import unreplayed
from mcp_pinot.semantic.request import QueryRequest
from mcp_pinot.semantic.segments import part_stats
from mcp_pinot.semantic.service import Service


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


def test_selective_loading_holds_back_only_the_drifted_model(setup):
    pinot, folder, lock = setup
    drop_city(pinot, "other")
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
    drop_city(pinot, "events_raw")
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
    drop_city(pinot, "events")
    drop_city(pinot, "other")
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
    assert list(service.quarantined) == ["other"]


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
    # The first snapshot fits both models, so only the changed table holds one back.
    assert list(service.quarantined) == ["events"]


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


def test_replay_coverage_needs_a_case_with_rows(tmp_path):
    query = {
        "id": "everyone",
        "question": "How many events?",
        "request": {"metrics": ["event_count"]},
        "verified": {"by": "growth-data", "at": "2026-12-01"},
    }
    file = tmp_path / "events.json"
    file.write_text(json.dumps(events_model(verified_queries=[query])), "utf-8")
    case = {
        "id": "everyone",
        "description": "All events",
        "tool": "run_verified_query",
        "arguments": {"dataset": "events", "id": "everyone"},
        "expect": {"status": "planned", "fields": {"status": "planned"}},
    }
    corpus = {"format": "pinot.semantic.eval/v1", "cases": [case]}
    service = Service.load(file, FakePinot())
    assert unreplayed(service, Corpus.model_validate(corpus)) == ["events: everyone"]
    case["expect"] = {"status": "complete", "columns": ["n"], "rows": [[1]]}
    assert unreplayed(service, Corpus.model_validate(corpus)) == []


@pytest.mark.parametrize(
    ("with_sibling", "dataset", "query_id", "missing"),
    [
        # An unambiguous table name, including the service's normalized spelling.
        (False, "events", "everyone", False),
        (False, "Events", "everyone", False),
        # An exact dataset id wins over another model's table name.
        (True, "events", "everyone", True),
        # Invalid arguments are reported as case failures, not Python exceptions.
        (False, [], "everyone", True),
        (False, "events", [], True),
        (False, "events", {}, True),
    ],
)
def test_require_verified_credits_only_the_resolved_model(
    tmp_path, capsys, with_sibling, dataset, query_id, missing
):
    pinot = FakePinot()
    pinot.add(events_table(), events())
    models = tmp_path / "models"
    models.mkdir()
    query = {
        "id": "everyone",
        "question": "How many events?",
        "request": {"metrics": ["event_count"]},
        "verified": {"by": "growth-data", "at": "2026-12-01"},
    }
    if with_sibling:
        first = events_model(id="events", verified_queries=[query])
        (models / "events.json").write_text(json.dumps(first), "utf-8")
        query["request"]["metrics"] = ["revenue"]
    model = events_model(id="summary", verified_queries=[query])
    (models / "summary.json").write_text(json.dumps(model), "utf-8")
    case = {
        "id": "everyone",
        "description": "All events",
        "tool": "run_verified_query",
        "arguments": {
            "dataset": dataset,
            "id": query_id,
            "time": {"start": "2026-10-31", "end": "2026-11-07"},
        },
        "expect": {"status": "complete", "columns": ["event_count"], "rows": [[831]]},
    }
    cases = tmp_path / "cases.json"
    cases.write_text(
        json.dumps({"format": "pinot.semantic.eval/v1", "cases": [case]}), "utf-8"
    )
    args = ["eval", str(models), str(cases), "--require-verified", "--json"]
    assert cli.main(args, pinot) == int(missing)
    captured = capsys.readouterr()
    report = json.loads(captured.out)
    assert report["ok"] is not missing
    assert report["failed"] == int(not dataset or not query_id)
    line = "No case checks the rows of verified query summary: everyone\n"
    assert captured.err == (line if missing else "")
