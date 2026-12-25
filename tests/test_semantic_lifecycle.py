"""The life of a model: lock its table, find drift, compile requests and evaluate."""

from collections.abc import Callable
import copy
from functools import partial
import json
from pathlib import Path
import sys
from types import ModuleType
from typing import Any

import pytest
import requests
from semantic_pinot import END, FakePinot, events_model, events_pinot

from mcp_pinot.semantic import cli
from mcp_pinot.semantic.locks import FORMAT, LockError, check_drift, read_lock
from mcp_pinot.semantic.service import Service

type Command = Callable[..., tuple[int, str, str]]

WEEK = {"start": "2026-10-28", "end": "2026-11-04"}
COUNT = {"metrics": ["event_count"], "time": WEEK}
SPENDERS = {
    "id": "big_spenders",
    "question": "Who spends the most in a country?",
    "parameters": [{"name": "country", "dimension": "country"}],
    "sql": (
        'SELECT "user_id" AS "person", SUM("amount") AS "spent" FROM "events" '
        'WHERE {{time_range}} AND {{default_filters}} AND "country" IN ({{country}}) '
        'GROUP BY "user_id" ORDER BY SUM("amount") DESC, "user_id" LIMIT {{limit}}'
    ),
    "verified": {"by": "growth-data", "at": "2026-12-01"},
}
USED = {
    *("amount", "city", "country", "duration_ms", "is_bot"),
    *("level", "platform", "score", "ts", "user_id"),
}


def write(file: Path, content: dict[str, Any]) -> Path:
    file.write_text(json.dumps(content), encoding="utf-8")
    return file


@pytest.fixture
def pinot() -> FakePinot:
    return events_pinot()


@pytest.fixture
def models(tmp_path: Path) -> Path:
    folder = tmp_path / "models"
    folder.mkdir()
    write(folder / "events.json", events_model(verified_queries=[SPENDERS]))
    return folder


@pytest.fixture
def lock(tmp_path: Path) -> Path:
    return tmp_path / "semantic.lock"


@pytest.fixture
def command(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> Command:
    """Run a command at the time of the data, and give its code and what it wrote."""
    monkeypatch.setattr(cli, "Service", partial(Service, now=lambda: END))

    def run(pinot: FakePinot, *words: object) -> tuple[int, str, str]:
        code = cli.main([str(word) for word in words], pinot)
        written = capsys.readouterr()
        return code, written.out, written.err

    return run


def edited(pinot: FakePinot, change: Callable[[dict[str, Any]], None]) -> None:
    """Change the definition of the events table, as an operator would."""
    definition = copy.deepcopy(pinot.definitions["events"])
    change(definition)
    pinot.definitions["events"] = definition


def test_startup_serves_the_snapshot_it_checked(
    command: Command, pinot: FakePinot, models: Path, lock: Path, monkeypatch
) -> None:
    from mcp_pinot import server

    assert command(pinot, "sync", models, "--lock", lock)[0] == 0
    definition = pinot.get_table_definition

    def during_check(name):
        updated = events_model(verified_queries=[SPENDERS])
        updated["version"] = "2.0.0"
        write(models / "events.json", updated)
        return definition(name)

    monkeypatch.setattr(server, "pinot_client", pinot)
    monkeypatch.setattr(pinot, "get_table_definition", during_check)
    service = server._load_semantic_models(str(models), lock)
    assert service.entries["events"].model.version == "1.0.0"
    with pytest.raises(SystemExit, match="Semantic model drift"):
        server._load_semantic_models(str(models), lock)


# Sync.


def test_sync_locks_the_facts_that_the_model_relies_on(
    command: Command, pinot: FakePinot, models: Path, lock: Path
) -> None:
    code, out, _ = command(pinot, "sync", models, "--lock", lock)
    assert code == 0
    assert out.splitlines() == [
        "events (approved) 1.0.0: 10 columns of events",
        f"Wrote {lock}. Review the change, and keep it with the models.",
    ]
    content = json.loads(lock.read_text(encoding="utf-8"))
    assert content["format"] == FORMAT
    [entry] = content["models"]
    assert entry["id"] == "events"
    assert (entry["status"], entry["version"]) == ("approved", "1.0.0")
    assert len(entry["fingerprint"]) == 16
    table = entry["table"]
    assert set(table["columns"]) == USED
    assert {key: table[key] for key in table if key != "columns"} == {
        "name": "events",
        "parts": ["offline"],
        "upsert": False,
        "segment_time_columns": ["ts"],
        "star_trees": {"offline": []},
    }
    assert table["columns"]["amount"] == {
        "kind": "metric",
        "type": "LONG",
        "single_value": True,
        "default": 0,
        "stores_nulls": True,
        "time_unit": None,
        "indexes": {"offline": []},
    }
    # Pinot stores the time of the load for a missing time, so it has no default.
    assert table["columns"]["ts"] == {
        "kind": "date_time",
        "type": "LONG",
        "single_value": True,
        "default": None,
        "stores_nulls": True,
        "time_unit": "MILLISECONDS",
        "indexes": {"offline": []},
    }
    assert pinot.queries == []


def test_sync_writes_the_same_lock_again_and_copies_nothing_sensitive(
    command: Command, pinot: FakePinot, models: Path, lock: Path
) -> None:
    def configured(definition: dict[str, Any]) -> None:
        offline = definition["offline"]
        offline["tenants"] = {"broker": "secret-tenant"}
        offline["segmentsConfig"] |= {"replication": "3", "retentionTimeValue": "7"}
        offline["ingestionConfig"] = {
            "streamIngestionConfig": {
                "streamConfigMaps": [{"sasl.jaas.config": "password=hunter2"}]
            }
        }
        offline["metadata"] = {"customConfigs": {"token": "abc123"}}

    edited(pinot, configured)
    assert command(pinot, "sync", models, "--lock", lock)[0] == 0
    first = lock.read_text(encoding="utf-8")
    for word in ("hunter2", "secret-tenant", "abc123", "replication", "retention"):
        assert word not in first
    code, out, _ = command(pinot, "sync", models, "--lock", lock)
    assert code == 0
    assert out.endswith(f"{lock} is up to date.\n")
    assert lock.read_text(encoding="utf-8") == first


def test_sync_refuses_what_doesnt_fit_and_keeps_the_old_lock(
    command: Command, pinot: FakePinot, models: Path, lock: Path
) -> None:
    lock.write_text("the old lock\n", encoding="utf-8")

    def without_city(definition: dict[str, Any]) -> None:
        schema = definition["schema"]
        schema["dimensionFieldSpecs"] = [
            spec for spec in schema["dimensionFieldSpecs"] if spec["name"] != "city"
        ]

    edited(pinot, without_city)
    code, _, err = command(pinot, "sync", models, "--lock", lock)
    assert code == 1
    assert "events (approved): doesn't fit its table: dimensions[city]:" in err
    del pinot.definitions["events"]
    code, _, err = command(pinot, "sync", models, "--lock", lock)
    assert (code, err) == (1, "events (approved): Pinot has no table events\n")
    write(models / "broken.json", {"format": "pinot.semantic/v0"})
    code, _, err = command(pinot, "sync", models, "--lock", lock)
    assert code == 1
    assert "broken.json: id: is required" in err
    assert lock.read_text(encoding="utf-8") == "the old lock\n"


def test_sync_doesnt_write_a_lock_that_would_be_read_as_a_model(
    command: Command, pinot: FakePinot, models: Path
) -> None:
    beside = models / "semantic.lock.json"
    for source in (models, models / "events.json"):
        code, _, err = command(pinot, "sync", source, "--lock", beside)
        assert code == 1
        assert "would be read as a model" in err
        assert not beside.exists()


def _same_name(models: Path, tmp_path: Path) -> Path:
    return models / "events.json"


def _symbolic_link(models: Path, tmp_path: Path) -> Path:
    alias = tmp_path / "alias.lock"
    try:
        alias.symlink_to(models / "events.json")
    except OSError:
        pytest.skip("this system can't make symbolic links")
    return alias


def _hard_link(models: Path, tmp_path: Path) -> Path:
    alias = tmp_path / "hard.lock"
    try:
        alias.hardlink_to(models / "events.json")
    except OSError:
        pytest.skip("this system can't make hard links")
    return alias


ALIASES = {
    "the same name": _same_name,
    "a symbolic link": _symbolic_link,
    "a hard link": _hard_link,
}


@pytest.mark.parametrize("single", [False, True], ids=["folder", "file"])
@pytest.mark.parametrize("alias", ALIASES.values(), ids=ALIASES)
def test_sync_never_replaces_a_model_with_the_lock(
    command: Command,
    pinot: FakePinot,
    models: Path,
    tmp_path: Path,
    alias: Callable[[Path, Path], Path],
    single: bool,
) -> None:
    source = models / "events.json"
    before = source.read_bytes()
    lock = alias(models, tmp_path)
    code, _, err = command(pinot, "sync", source if single else models, "--lock", lock)
    assert code == 1
    assert "is a model file" in err or "would be read as a model" in err
    assert source.read_bytes() == before
    assert not source.is_symlink()
    assert command(pinot, "validate", "--offline", source)[0] == 0


def test_sync_replaces_only_a_lock(
    command: Command, pinot: FakePinot, models: Path, tmp_path: Path
) -> None:
    notes = tmp_path / "notes.txt"
    notes.write_text("keep me\n", encoding="utf-8")
    code, _, err = command(pinot, "sync", models, "--lock", notes)
    assert code == 1
    assert "exists and isn't a lock file" in err
    assert notes.read_text(encoding="utf-8") == "keep me\n"
    lock = tmp_path / "semantic.lock"
    lock.write_text(json.dumps({"format": FORMAT, "models": []}), encoding="utf-8")
    code, out, _ = command(pinot, "sync", models, "--lock", lock)
    assert code == 0
    assert f"Wrote {lock}." in out
    assert json.loads(lock.read_text(encoding="utf-8"))["models"][0]["id"] == "events"


# Drift.


@pytest.mark.parametrize(
    ("key", "value", "index"),
    [
        ("bloomFilterConfigs", {"fpp": 0.01}, "bloom_filter"),
        ("jsonIndexConfigs", {"maxLevels": 2}, "json"),
        ("noDictionaryConfig", "LZ4", "no_dictionary"),
    ],
)
def test_drift_finds_removed_indexes_configured_by_column(
    command, pinot, models, lock, key, value, index
):
    config = pinot.definitions["events"]["offline"]["tableIndexConfig"]
    config[key] = {"country": value}
    code, _, _ = command(pinot, "sync", models, "--lock", lock)
    assert code == 0
    del config[key]
    code, out, _ = command(pinot, "drift", models, "--lock", lock)
    assert code == 1
    assert f'columns.country.indexes.offline: was ["{index}"], is now []' in out


def test_count_only_model_detects_a_dropped_count_tree(command, pinot, models, lock):
    model = events_model(
        dataset={"table": "events"},
        dimensions=[],
        measures=[{"id": "rows_seen", "aggregation": "count"}],
        metrics=[
            {"id": "total", "measure": "rows_seen", "description": "Event count."}
        ],
        verified_queries=[],
        rules=[],
    )
    write(models / "events.json", model)
    config = pinot.definitions["events"]["offline"]["tableIndexConfig"]
    config["starTreeIndexConfigs"] = [
        {"dimensionsSplitOrder": ["city"], "functionColumnPairs": ["COUNT__*"]}
    ]
    assert command(pinot, "sync", models, "--lock", lock)[0] == 0
    config["starTreeIndexConfigs"] = []
    assert any("star_trees" in str(item) for item in check_drift(models, lock, pinot))


def test_drift_ignores_what_the_model_doesnt_rely_on(
    command: Command, pinot: FakePinot, models: Path, lock: Path
) -> None:
    def noise(definition: dict[str, Any]) -> None:
        schema = definition["schema"]
        schema["dimensionFieldSpecs"].reverse()
        schema["dimensionFieldSpecs"].append({"name": "new", "dataType": "STRING"})
        for spec in schema["dateTimeFieldSpecs"]:
            if spec["name"] == "ts":
                spec["format"] = "EPOCH|MILLISECONDS|1"
            if spec["name"] == "stamp":
                spec["dataType"] = "LONG"
        offline = definition["offline"]
        offline["segmentsConfig"]["replication"] = "5"
        offline["tableIndexConfig"]["invertedIndexColumns"] = ["day", "seconds"]
        # A star-tree of columns that the model doesn't use can't answer for it.
        offline["tableIndexConfig"]["starTreeIndexConfigs"] = [
            {"dimensionsSplitOrder": ["day"], "functionColumnPairs": ["SUM__seconds"]}
        ]
        offline["tenants"] = {"server": "other"}

    command(pinot, "sync", models, "--lock", lock)
    edited(pinot, noise)
    assert command(pinot, "drift", models, "--lock", lock) == (
        0,
        f"no differences from {lock}\n",
        "",
    )
    assert check_drift(models, lock, pinot) == []
    assert "up to date" in command(pinot, "sync", models, "--lock", lock)[1]


def hybrid(definition: dict[str, Any]) -> None:
    """Give the table a realtime part, with the same indexes and star-tree."""
    offline = definition["offline"]
    offline["tableIndexConfig"] |= {
        "invertedIndexColumns": ["country"],
        "starTreeIndexConfigs": [
            {
                "dimensionsSplitOrder": ["country"],
                "functionColumnPairs": ["SUM__amount"],
            }
        ],
    }
    definition["realtime"] = copy.deepcopy(offline) | {"tableName": "events_REALTIME"}


def tree(function: str) -> str:
    return (
        f'[{{"aggregations": [{{"column": "amount", "function": "{function}", '
        '"parameters": {}}], "dimensions": ["country"]}]'
    )


def test_drift_shows_each_change_that_matters(
    command: Command, pinot: FakePinot, models: Path, lock: Path
) -> None:
    def changes(definition: dict[str, Any]) -> None:
        for spec in definition["schema"]["metricFieldSpecs"]:
            if spec["name"] == "amount":
                spec["dataType"] = "DOUBLE"
        definition["realtime"]["tableIndexConfig"]["invertedIndexColumns"] = []
        [star] = definition["offline"]["tableIndexConfig"]["starTreeIndexConfigs"]
        star["functionColumnPairs"] = ["MAX__amount"]

    edited(pinot, hybrid)
    command(pinot, "sync", models, "--lock", lock)
    content = json.loads(lock.read_text(encoding="utf-8"))
    table = content["models"][0]["table"]
    assert table["columns"]["country"]["indexes"] == {
        "offline": ["inverted"],
        "realtime": ["inverted"],
    }
    edited(pinot, changes)
    code, out, _ = command(pinot, "drift", models, "--lock", lock)
    assert code == 1
    model = "events (approved)"
    assert out.splitlines() == [
        f"{model}: columns.amount.type: was LONG, is now DOUBLE",
        f'{model}: columns.country.indexes.realtime: was ["inverted"], is now []',
        f"{model}: star_trees.offline: was {tree('SUM')}, is now {tree('MAX')}",
        f"3 differences from {lock}",
    ]
    # Once the owner has looked, a new lock takes the changes.
    assert command(pinot, "sync", models, "--lock", lock)[0] == 0
    assert command(pinot, "drift", models, "--lock", lock)[0] == 0


def test_drift_follows_the_parameters_of_a_star_tree_but_not_its_storage(
    command: Command, pinot: FakePinot, models: Path, lock: Path
) -> None:
    def star(log2m: str, codec: str) -> Callable[[dict[str, Any]], None]:
        def change(definition: dict[str, Any]) -> None:
            definition["offline"]["tableIndexConfig"]["starTreeIndexConfigs"] = [
                {
                    "dimensionsSplitOrder": ["platform"],
                    "aggregationConfigs": [
                        {
                            "columnName": "user_id",
                            "aggregationFunction": "distinctCountHLL",
                            "functionParameters": {"log2m": log2m},
                            "compressionCodec": codec,
                        }
                    ],
                }
            ]

        return change

    edited(pinot, star("8", "LZ4"))
    command(pinot, "sync", models, "--lock", lock)
    [locked] = json.loads(lock.read_text(encoding="utf-8"))["models"]
    assert locked["table"]["star_trees"]["offline"] == [
        {
            "dimensions": ["platform"],
            "aggregations": [
                {
                    "function": "DISTINCTCOUNTHLL",
                    "column": "user_id",
                    "parameters": {"log2m": "8"},
                }
            ],
        }
    ]
    edited(pinot, star("8", "ZSTANDARD"))
    assert command(pinot, "drift", models, "--lock", lock)[0] == 0
    edited(pinot, star("12", "ZSTANDARD"))
    code, out, _ = command(pinot, "drift", models, "--lock", lock)
    assert code == 1
    assert out.startswith("events (approved): star_trees.offline: was ")
    assert '"log2m": "12"' in out


def test_drift_says_when_a_column_is_gone(
    command: Command, pinot: FakePinot, models: Path, lock: Path
) -> None:
    def without_city(definition: dict[str, Any]) -> None:
        specs = definition["schema"]["dimensionFieldSpecs"]
        specs[:] = [spec for spec in specs if spec["name"] != "city"]

    command(pinot, "sync", models, "--lock", lock)
    edited(pinot, without_city)
    code, out, _ = command(pinot, "drift", models, "--lock", lock)
    assert code == 1
    lines = out.splitlines()
    assert "events (approved): columns.city: the table no longer has it" in lines
    assert any("doesn't fit its table: dimensions[city]" in line for line in lines)


def test_drift_finds_changed_new_and_removed_models(
    command: Command, pinot: FakePinot, models: Path, lock: Path
) -> None:
    command(pinot, "sync", models, "--lock", lock)
    write(models / "other.json", events_model(id="other", status="draft"))
    # A server serves only approved models, so a draft needs no lock there.
    assert check_drift(models, lock, pinot, drafts=False) == []
    changed = events_model(verified_queries=[SPENDERS], version="1.1.0")
    write(models / "events.json", changed)
    code, out, _ = command(pinot, "drift", models, "--lock", lock)
    assert code == 1
    changed = "events (approved): the model changed since the lock was written"
    assert out.splitlines() == [
        f"{changed}: version 1.0.0 is now 1.1.0",
        "other (draft): is not in the lock",
        f"2 differences from {lock}",
    ]
    (models / "events.json").unlink()
    found = check_drift(models, lock, pinot)
    assert [str(item) for item in found] == [
        "events (approved): is in the lock, but there is no model",
        "other (draft): is not in the lock",
    ]


def test_without_pinot_only_the_models_are_compared_with_the_lock(
    command: Command, pinot: FakePinot, models: Path, lock: Path
) -> None:
    command(pinot, "sync", models, "--lock", lock)
    pinot.definitions["events"] = requests.ConnectionError("refused")
    assert check_drift(models, lock, None) == []
    write(models / "events.json", events_model(verified_queries=[SPENDERS], owner="x"))
    code, out, _ = command(pinot, "validate", "--offline", models, "--lock", lock)
    assert code == 1
    assert f"{lock}: drift" in out
    assert (
        "  error: events (approved): the model changed since the lock was written, "
        "but its version is still 1.0.0"
    ) in out


BAD_LOCKS = {
    "not JSON": ("{", "can't be read"),
    "another format": ('{"format": "x", "models": []}', "is not a lock file"),
    "no list": (f'{{"format": "{FORMAT}", "models": {{}}}}', "models: write a list"),
    "an entry without a table": (
        json.dumps({"format": FORMAT, "models": [{"id": "events"}]}),
        "models[1].status: write a text",
    ),
    "an id that is a list, twice": (
        json.dumps(
            {"format": FORMAT, "models": [{"id": ["events"], "status": {}}] * 2}
        ),
        "models[2].id: write a text",
    ),
    "an unknown status": (
        json.dumps({"format": FORMAT, "models": [{"id": "events", "status": "x"}]}),
        "models[1].status: write draft or approved",
    ),
}


def test_read_lock_reports_ids_that_arent_texts(lock: Path) -> None:
    entry = {"id": {"a": 1}, "status": ["approved"], "version": "1.0.0"}
    lock.write_text(json.dumps({"format": FORMAT, "models": [entry]}), "utf-8")
    with pytest.raises(LockError) as caught:
        read_lock(lock)
    assert caught.value.problems == [
        f"{lock}: models[1].id: write a text",
        f"{lock}: models[1].status: write a text",
        f"{lock}: models[1].fingerprint: write a text",
        f"{lock}: models[1].table: write the table with its columns",
    ]


@pytest.mark.parametrize(("text", "said"), BAD_LOCKS.values(), ids=BAD_LOCKS)
def test_drift_fails_on_a_lock_that_isnt_one(
    command: Command,
    pinot: FakePinot,
    models: Path,
    lock: Path,
    text: str,
    said: str,
) -> None:
    lock.write_text(text, encoding="utf-8")
    code, out, _ = command(pinot, "drift", models, "--lock", lock)
    assert code == 1
    assert out.startswith(f"lock: {lock}: ")
    assert said in out


def _unreachable(pinot: FakePinot) -> None:
    pinot.definitions["events"] = requests.ConnectionError("refused")


def _missing(pinot: FakePinot) -> None:
    del pinot.definitions["events"]


def _hidden(pinot: FakePinot) -> None:
    pinot.hidden.add("events")


TROUBLE = {
    "an unreachable controller": (_unreachable, "Pinot can't be reached: refused"),
    "a missing table": (_missing, "Pinot has no table events"),
    "a hidden table": (_hidden, "the table filter leaves out events"),
}


@pytest.mark.parametrize(("cause", "said"), TROUBLE.values(), ids=TROUBLE)
def test_drift_fails_when_the_table_cant_be_compared(
    command: Command,
    pinot: FakePinot,
    models: Path,
    lock: Path,
    cause: Callable[[FakePinot], None],
    said: str,
) -> None:
    command(pinot, "sync", models, "--lock", lock)
    cause(pinot)
    code, out, _ = command(pinot, "drift", models, "--lock", lock)
    assert code == 1
    assert out.splitlines()[0] == f"events (approved): {said}"


# Compile.


@pytest.mark.parametrize(
    "request_",
    [
        COUNT | {"dry_run": False},
        {"id": "big_spenders", "parameters": {"country": "DE"}, "time": WEEK},
    ],
    ids=["query_metrics", "run_verified_query"],
)
def test_compile_plans_without_running_the_query(
    command: Command, pinot: FakePinot, models: Path, request_: dict[str, Any]
) -> None:
    code, out, _ = command(pinot, "compile", models, json.dumps(request_), "--json")
    assert code == 0
    content = json.loads(out)
    assert content["status"] == "planned"
    sql = content["plan"]["sql"]
    assert '"events"' in sql
    # Only what the plan needs is asked, such as up to when the data is complete.
    assert sql not in [query.sql for query in pinot.queries]


def test_compile_refuses_what_it_cant_plan(
    command: Command, pinot: FakePinot, models: Path
) -> None:
    code, _, err = command(pinot, "compile", models, '{"metrics": ["profit"]}')
    assert code == 1
    assert err.endswith("This request can't be planned, so it has no SQL.\n")
    code, _, err = command(pinot, "compile", models, '{"dimension": "country"}')
    assert code == 1
    assert "This was read as a request for" in err


# Evaluation.


def test_eval_hands_its_arguments_to_the_evaluator(
    command: Command,
    pinot: FakePinot,
    models: Path,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    calls: list[tuple[Path, Path, bool]] = []

    def evaluate(path: Path, cases: Path, given: Any, *, as_json: bool = False) -> int:
        assert given is pinot
        calls.append((path, cases, as_json))
        return 3

    module = ModuleType("mcp_pinot.semantic.evaluation")
    module.evaluate = evaluate  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "mcp_pinot.semantic.evaluation", module)
    cases = tmp_path / "cases.yaml"
    assert command(pinot, "eval", models, cases, "--json")[0] == 3
    assert calls == [(models, cases, True)]
