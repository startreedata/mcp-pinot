"""From a scheduled replay to a running server: what is wrong stops answering."""

from collections.abc import Sequence
import copy
from datetime import UTC, datetime, timedelta
import json
import logging
from pathlib import Path
import threading
from typing import Any

import pytest
import requests
from scripts.semantic_ops import FOUND, INCONCLUSIVE, PASSED, REFUSED, main
from semantic_pinot import END, FakePinot, events, events_model, events_table

from mcp_pinot import server
from mcp_pinot.agent_profile import AgentProfile, load_policy
from mcp_pinot.config import load_server_config
from mcp_pinot.semantic import replays
from mcp_pinot.semantic.loader import load_models
from mcp_pinot.semantic.locks import lock_text, write_lock
from mcp_pinot.semantic.replays import (
    Evidence,
    StateError,
    create_state,
    finish_run,
    key_of,
    read_state,
    scope_of,
    start_run,
)
from mcp_pinot.semantic.replays import Tested as ReplayResult
from mcp_pinot.semantic.request import (
    DescribeRequest,
    FindRequest,
    LookupRequest,
    QueryRequest,
    VerifiedRequest,
)
from mcp_pinot.semantic.service import Service
from mcp_pinot.semantic.usage import UsageLog, read_usage

TARGET = "staging"
SCOPE = scope_of(TARGET, "")
WEEK = {"start": "2026-10-31", "end": "2026-11-07"}
BAD, GOOD = "weekly_total", "weekly_revenue"
METRICS = {BAD: "event_count", GOOD: "revenue"}


def model(**changes: Any) -> dict[str, Any]:
    queries = [
        {
            "id": name,
            "question": f"What was the {name.replace('_', ' ')}?",
            "request": {"metrics": [metric]},
            "verified": {"by": "growth-data", "at": "2026-12-18"},
        }
        for name, metric in METRICS.items()
    ]
    return events_model(**{"verified_queries": queries, **changes})


class Site:
    """One deployment: a table, models with a lock and cases, and the evidence."""

    def __init__(self, folder: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.folder, self.pinot = folder, FakePinot()
        self.pinot.add(events_table(), events())
        self.models = folder / "models"
        self.models.mkdir()
        self.lock, self.cases = folder / "models.lock", folder / "cases.json"
        self.state = folder / "evidence" / "state.json"
        self.approve()
        service = Service(load_models(self.models), self.pinot, lambda: END)
        self.expected = {}
        for name in METRICS:
            answer = service.run_verified_query(asked(name))
            self.expected[name] = answer.content["rows"]
        self.write_cases()
        for name, value in {
            "SEMANTIC_MODELS_PATH": self.models,
            "SEMANTIC_LOCK_PATH": self.lock,
            "SEMANTIC_VERIFIED_CASES": self.cases,
            "SEMANTIC_DRIFT_ENVIRONMENT": TARGET,
            "SEMANTIC_OPS_TARGET": TARGET,
            "SEMANTIC_REPLAY_STATE": self.state,
        }.items():
            monkeypatch.setenv(name, str(value))

    def approve(self, **changes: Any) -> None:
        file = self.models / "events.json"
        file.write_text(json.dumps(model(**changes)), encoding="utf-8")
        write_lock(self.lock, lock_text(self.models, self.pinot), self.models)

    def write_cases(self, *more: str, wrong: Sequence[str] = ()) -> None:
        cases = []
        for index, name in enumerate([*METRICS, *more]):
            rows = copy.deepcopy(self.expected[name])
            if name in wrong:
                rows[0][0] += 1
            cases.append(
                {
                    "id": f"private-{index}",
                    "description": "A case",
                    "tool": "run_verified_query",
                    "arguments": {"dataset": "events", "id": name, "time": WEEK},
                    "expect": {
                        "status": "complete",
                        "columns": [METRICS[name]],
                        "rows": rows,
                    },
                }
            )
        content = {"format": "pinot.semantic.eval/v1", "cases": cases}
        self.cases.write_text(json.dumps(content), encoding="utf-8")

    def replay(self, *words: str) -> int:
        report = self.folder / "report.json"
        code = main(
            ["replay", "--within", str(self.folder), "--report", str(report), *words],
            connect=lambda: self.pinot,
        )
        self.report = json.loads(report.read_text("utf-8")) if report.exists() else {}
        return code

    def serve(self) -> Service:
        evidence = Evidence(self.state, SCOPE, look_seconds=0)
        loaded = load_models(self.models)
        return Service(loaded, self.pinot, lambda: END, replays=evidence)


def asked(name: str, **more: Any) -> VerifiedRequest:
    return VerifiedRequest(dataset="events", id=name, time=WEEK, **more)


def status(service: Service, name: str) -> str:
    content = service.run_verified_query(asked(name)).content
    if content["status"] == "refused":
        assert "rows" not in content
        return content["refusal"]["reasons"][0]["code"]
    return content["status"]


def scale_counts(sql: str, payload: dict[str, Any]) -> None:
    """Let the table have other data than when the owner checked the total."""
    if "SUM(" not in sql and "COUNT(*)" in sql and "MAX(" not in sql:
        for row in payload.get("resultTable", {}).get("rows", []):
            row[:] = [v * 2 if type(v) is int else v for v in row]


def outage(sql: str, payload: dict[str, Any]) -> None:
    raise requests.ConnectionError("no route to broker.internal")


@pytest.fixture
def site(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Site:
    return Site(tmp_path, monkeypatch)


def test_a_wrong_answer_stops_a_running_server_and_a_clean_replay_brings_it_back(
    site: Site, caplog: pytest.LogCaptureFixture
) -> None:
    assert site.replay("--init-state") == PASSED
    service = site.serve()
    assert (status(service, BAD), status(service, GOOD)) == ("complete", "complete")

    site.pinot.tamper = scale_counts
    assert site.replay() == FOUND
    assert site.report["status"] == "failed"
    assert site.report["state"] == {"run": 2, "held_back": 1, "inconclusive": 0}
    site.pinot.queries.clear()
    with caplog.at_level(logging.WARNING, "mcp-pinot.semantic"):
        assert status(service, BAD) == "STALE_MODEL"
    assert f"{BAD} of events@1.0.0 is held back" in caplog.text
    # It is refused before anything is asked of Pinot.
    assert site.pinot.queries == []

    # Discovery and matching leave it out, and say why.
    question = f"What was the {BAD.replace('_', ' ')}?"
    [found] = service.find_metrics(FindRequest(query=question)).content["datasets"]
    assert [item["id"] for item in found["verified_queries"]] == [GOOD]
    assert found["unavailable"] == [{"id": BAD, "reason": replays.MISMATCH}]
    dataset = service.describe_dataset(DescribeRequest(dataset="events"))
    dataset = dataset.content["dataset"]
    assert [item["id"] for item in dataset["verified_queries"]] == [GOOD]
    assert "sql" not in dataset  # SQL of a caller isn't closed for this.

    # What doesn't depend on it goes on.
    assert status(service, GOOD) == "complete"
    query = QueryRequest(dataset="events", metrics=["revenue"], time=WEEK)
    assert service.query_metrics(query).content["status"] == "complete"
    lookup = LookupRequest(dataset="events", dimension="country", values=["US"])
    assert service.lookup_values(lookup).content["status"] == "complete"
    assert service.objections("SELECT COUNT(*) FROM events") == []

    site.pinot.tamper = lambda sql, payload: None
    assert site.replay() == PASSED
    assert status(service, BAD) == "complete"


def test_discovery_leaves_it_out_even_if_the_controller_is_away(site: Site) -> None:
    site.replay("--init-state")
    site.pinot.tamper = scale_counts
    site.replay()
    service = site.serve()
    site.pinot.definitions["events"] = requests.ConnectionError("away")
    question = f"What was the {BAD.replace('_', ' ')}?"
    [found] = service.find_metrics(FindRequest(query=question)).content["datasets"]
    assert [item["id"] for item in found["verified_queries"]] == [GOOD]


@pytest.mark.parametrize("held", [False, True])
def test_an_outage_neither_holds_back_nor_clears(site: Site, held: bool) -> None:
    site.replay("--init-state")
    if held:
        site.pinot.tamper = scale_counts
        site.replay()
    before = read_state(site.state)
    site.pinot.tamper = outage
    assert site.replay() != PASSED
    after = read_state(site.state)
    assert after.records == before.records
    assert (after.started, after.finished) == (before.started + 1, before.finished)
    site.pinot.tamper = lambda sql, payload: None
    assert status(site.serve(), BAD) == ("STALE_MODEL" if held else "complete")


def test_drift_that_stops_a_replay_clears_nothing(site: Site) -> None:
    site.replay("--init-state")
    site.pinot.tamper = scale_counts
    site.replay()
    definition = site.pinot.definitions.pop("events")
    assert site.replay() == FOUND
    assert site.report["status"] == "not_validated"
    site.pinot.definitions["events"] = definition
    assert status(site.serve(), BAD) == "STALE_MODEL"


def test_taking_out_the_case_that_failed_clears_nothing(site: Site) -> None:
    site.replay("--init-state")
    site.write_cases(BAD)
    site.pinot.tamper = scale_counts
    assert site.replay() == FOUND
    site.pinot.tamper = lambda sql, payload: None
    site.write_cases()
    assert site.replay() == FOUND
    assert site.report["status"] == "still_held"
    assert status(site.serve(), BAD) == "STALE_MODEL"
    site.write_cases(BAD)
    assert site.replay() == PASSED
    assert status(site.serve(), BAD) == "complete"


def test_corrected_expected_rows_need_a_new_version(site: Site) -> None:
    site.write_cases(wrong=[BAD])
    assert site.replay("--init-state") == FOUND
    site.write_cases()
    assert site.replay() == FOUND
    assert site.report["status"] == "still_held"
    site.approve(version="1.0.1")
    assert status(site.serve(), BAD) == "STALE_MODEL"
    assert site.replay() == PASSED
    assert status(site.serve(), BAD) == "complete"


def test_a_new_version_answers_only_after_its_own_replay(site: Site) -> None:
    site.replay("--init-state")
    old = site.serve()
    site.pinot.tamper = scale_counts
    site.replay()
    site.pinot.tamper = lambda sql, payload: None
    site.approve(version="1.0.1")
    new = site.serve()
    assert status(new, BAD) == "STALE_MODEL"
    assert site.replay() == PASSED
    assert status(new, BAD) == "complete"
    # A server that still has the old build has no such proof.
    assert status(old, BAD) == "STALE_MODEL"


def test_a_slow_run_does_not_undo_a_newer_one(site: Site) -> None:
    [loaded] = load_models(site.models).models.values()
    key = key_of(loaded, BAD)
    create_state(site.state, SCOPE)
    slow, fast = start_run(site.state, SCOPE), start_run(site.state, SCOPE)
    finish_run(site.state, SCOPE, fast, {key: ReplayResult("mismatched", 1)})
    state = finish_run(site.state, SCOPE, slow, {key: ReplayResult("matched", 1)})
    assert [item.verdict for item in state.records] == ["mismatched"]
    assert state.finished == fast.number


def test_runs_at_the_same_time_lose_nothing(site: Site) -> None:
    create_state(site.state, SCOPE)

    def work(name: str) -> None:
        run = start_run(site.state, SCOPE)
        key = ("events", "1.0.0", "hash", name)
        finish_run(site.state, SCOPE, run, {key: ReplayResult("mismatched", 1)})

    threads = [threading.Thread(target=work, args=(f"q{n}",)) for n in range(12)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    state = read_state(site.state)
    assert (state.started, len(state.records)) == (12, 12)


@pytest.mark.parametrize("damage", ["gone", "broken", "elsewhere", "emptied"])
def test_a_running_server_keeps_what_it_knows(site: Site, damage: str) -> None:
    site.replay("--init-state")
    site.pinot.tamper = scale_counts
    site.replay()
    site.pinot.tamper = lambda sql, payload: None
    service = site.serve()
    assert status(service, BAD) == "STALE_MODEL"
    site.state.unlink()
    if damage == "broken":
        site.state.write_text("{", encoding="utf-8")
    elif damage != "gone":
        create_state(
            site.state, scope_of("prod", "") if damage == "elsewhere" else SCOPE
        )
    assert status(service, BAD) == "STALE_MODEL"
    assert status(service, GOOD) == "complete"
    if damage != "emptied":
        with pytest.raises(StateError):
            site.serve()


def test_a_missing_file_is_not_a_new_start(
    site: Site, capsys: pytest.CaptureFixture[str]
) -> None:
    site.pinot.queries.clear()
    assert site.replay() == REFUSED
    assert not site.state.exists()
    assert site.pinot.queries == []
    assert "can't be written" in capsys.readouterr().err
    assert site.replay("--init-state") == PASSED
    assert site.replay("--init-state") == REFUSED


@pytest.mark.parametrize("alias", ["same", "relative", "case", "symlink", "hardlink"])
def test_a_report_never_replaces_evidence_or_usage(
    site: Site, monkeypatch: pytest.MonkeyPatch, capsys: Any, alias: str
) -> None:
    def other_name(file: Path) -> Path:
        if alias == "relative":
            monkeypatch.chdir(site.folder)
            return file.relative_to(site.folder)
        if alias == "case":
            return file.with_name(file.name.upper())
        if alias in ("symlink", "hardlink"):
            link = file.with_name(f"{alias}-{file.name}")
            if alias == "symlink":
                try:
                    link.symlink_to(file)
                except OSError as error:
                    if getattr(error, "winerror", None) == 1314:
                        pytest.skip("Creating symlinks requires a Windows privilege.")
                    raise
            else:
                link.hardlink_to(file)
            return link
        return file

    def refused(*words: object) -> None:
        capsys.readouterr()
        code = main([*map(str, words)], connect=lambda: site.pinot)
        assert code == REFUSED
        assert "--report would overwrite" in capsys.readouterr().err

    replay = ["replay", "--within", site.folder]
    # A link needs a file to point at, so the first start is only tried by name.
    if alias not in ("symlink", "hardlink"):
        refused(*replay, "--init-state", "--report", other_name(site.state))
        assert not site.state.exists()

    assert site.replay("--init-state") == PASSED
    running = site.serve()
    usage = site.folder / "usage.json"
    UsageLog(usage)
    before = site.state.read_bytes(), usage.read_bytes()
    report = other_name(site.state)
    site.pinot.tamper = scale_counts
    site.pinot.queries.clear()
    refused(*replay, "--report", report)
    refused("scheduled", "--report", report)
    assert site.pinot.queries == []
    review_ = ["review", site.models, "--report"]
    refused(*review_, report, "--state", site.state)
    # Also when the environment does not name the evidence.
    monkeypatch.delenv("SEMANTIC_REPLAY_STATE")
    refused(*review_, report, "--state", site.state)
    usage_report = other_name(usage)
    refused(*review_, usage_report, "--usage", usage)
    monkeypatch.setenv("MCP_SEMANTIC_REPLAY_STATE", str(site.state))
    monkeypatch.setenv("MCP_SEMANTIC_USAGE", str(usage))
    for destination in (report, usage_report):
        refused("scheduled", "--offline", "--report", destination)
    assert (site.state.read_bytes(), usage.read_bytes()) == before
    assert status(running, BAD) == status(site.serve(), BAD) == "complete"


def test_the_evidence_holds_no_values(site: Site) -> None:
    site.replay("--init-state")
    site.pinot.tamper = scale_counts
    site.replay()
    text = site.state.read_text(encoding="utf-8")
    [[total]] = site.expected[BAD]
    for secret in (str(total), str(total * 2), "private", "SELECT", WEEK["start"]):
        assert secret not in text
    report = (site.folder / "report.json").read_text(encoding="utf-8")
    assert BAD not in report and "private" not in report


def test_agents_get_the_same_refusal(site: Site) -> None:
    site.replay("--init-state")
    service = site.serve()
    profile = AgentProfile(
        service, site.pinot, load_policy("default", ["events"]), allow_local=True
    )
    scoped = profile.scoped(profile.policy.default, "local")
    assert status(scoped, BAD) == "complete"
    site.pinot.tamper = scale_counts
    site.replay()
    # The service of this caller was made before the replay.
    assert status(scoped, BAD) == "STALE_MODEL"


def test_a_query_that_is_found_wrong_while_it_runs_gives_no_rows(site: Site) -> None:
    site.replay("--init-state")
    service = site.serve()
    [loaded] = load_models(site.models).models.values()

    def meanwhile(sql: str, payload: dict[str, Any]) -> None:
        run = start_run(site.state, SCOPE)
        found = {key_of(loaded, BAD): ReplayResult("mismatched", 1)}
        finish_run(site.state, SCOPE, run, found)

    site.pinot.tamper = meanwhile
    assert status(service, BAD) == "STALE_MODEL"


def test_the_server_takes_its_evidence_from_the_environment(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(server, "pinot_client", site.pinot)

    def start(**settings: Any) -> Service:
        for name in ("STATE", "TARGET"):
            monkeypatch.delenv(f"MCP_SEMANTIC_REPLAY_{name}", raising=False)
        for name, value in settings.items():
            monkeypatch.setenv(f"MCP_SEMANTIC_REPLAY_{name}", str(value))
        monkeypatch.setattr(server, "server_config", load_server_config())
        return server._load_semantic_models(str(site.models), site.lock)

    assert start().replays is None  # Off by default.
    with pytest.raises(SystemExit, match="can't be read"):
        start(STATE=site.state, TARGET=TARGET)
    site.replay("--init-state")
    with pytest.raises(SystemExit, match="REPLAY_TARGET"):
        start(STATE=site.state)
    with pytest.raises(SystemExit, match="not of prod"):
        start(STATE=site.state, TARGET="prod")
    assert start(STATE=site.state, TARGET=TARGET).replays is not None
    # Asking for a maximum age must never be silently without effect.
    start()
    flags = ["--semantic-models", str(site.models), "--semantic-replay-max-age-hours"]
    with pytest.raises(SystemExit, match="MCP_SEMANTIC_REPLAY_STATE"):
        server.main([*flags, "36"])
    with pytest.raises(SystemExit, match="1 to 87600"):
        server.main([*flags, "0"])


# What owners are told.


def review(site: Site, capsys: Any, *words: object) -> tuple[int, dict[str, Any]]:
    capsys.readouterr()
    code = main(["review", str(site.models), "--json", *map(str, words)])
    return code, json.loads(capsys.readouterr().out)


def test_review_names_the_owner_of_a_wrong_answer(site: Site, capsys: Any) -> None:
    site.replay("--init-state")
    assert review(site, capsys, "--state", site.state)[0] == PASSED
    site.pinot.tamper = scale_counts
    site.replay()
    code, report = review(site, capsys, "--state", site.state)
    [signal] = report["signals"]
    assert (code, report["status"]) == (FOUND, "wrong_answers")
    assert signal["signal"] == "answer_mismatch"
    assert (signal["verified_query"], signal["owner"]) == (BAD, "growth-data")


def test_review_tells_when_no_replay_gets_through(site: Site, capsys: Any) -> None:
    site.pinot.tamper = outage
    site.replay("--init-state")
    code, report = review(site, capsys, "--state", site.state)
    assert (code, report["status"]) == (INCONCLUSIVE, "not_proven")
    kinds = [item["signal"] for item in report["signals"]]
    assert kinds == ["replay_overdue", "not_replayed", "not_replayed"]


def test_unused_queries_come_up_for_review_after_90_days(
    site: Site, tmp_path: Path, capsys: Any
) -> None:
    file = tmp_path / "usage.json"
    usage = UsageLog(file)
    service = Service(load_models(site.models), site.pinot, lambda: END, usage=usage)
    service.run_verified_query(asked(BAD, dry_run=True))
    assert read_usage(file).last_used == {}
    assert status(service, BAD) == "complete"
    today = datetime.now(UTC).date()
    assert BAD in read_usage(file).last_used["events"]
    assert review(site, capsys, "--usage", file)[1]["signals"] == []

    content = json.loads(file.read_text(encoding="utf-8"))
    content["since"] = (today - timedelta(days=90)).isoformat()
    file.write_text(json.dumps(content), encoding="utf-8")
    code, report = review(site, capsys, "--usage", file)
    [signal] = report["signals"]
    assert (code, signal["signal"], signal["verified_query"]) == (
        PASSED,
        "inactive",
        GOOD,
    )


def test_a_usage_file_that_fails_costs_no_answer(site: Site, tmp_path: Path) -> None:
    file = tmp_path / "usage.json"
    usage = UsageLog(file)
    file.write_text("{", encoding="utf-8")
    service = Service(load_models(site.models), site.pinot, lambda: END, usage=usage)
    assert status(service, BAD) == "complete"
    assert file.read_text(encoding="utf-8") == "{"


def test_a_lost_star_tree_is_a_new_cost_class_for_the_owner(
    site: Site, monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    definition = copy.deepcopy(site.pinot.definitions["events"])
    indexing = definition["offline"]["tableIndexConfig"]
    # No star-tree serves a query that has to leave out nulls.
    indexing["nullHandlingEnabled"] = False
    indexing["starTreeIndexConfigs"] = [
        {
            "dimensionsSplitOrder": ["ts", "is_bot", "platform"],
            "functionColumnPairs": ["COUNT__*", "SUM__amount"],
        }
    ]
    site.pinot.definitions["events"] = definition
    # Such a table has to say what a missing duration is.
    measures = [
        item | ({"missing": "skip"} if item.get("column") == "duration_ms" else {})
        for item in events_model()["measures"]
    ]
    queries = model()["verified_queries"]
    # The daily split needs DATETRUNC, so only the total can use the tree.
    queries[1]["request"]["time"] = {"grain": "day"}
    site.approve(
        measures=measures,
        verified_queries=queries,
        policy={"allowed_cost_classes": ["A", "B"]},
    )

    def drift() -> tuple[int, dict[str, Any]]:
        capsys.readouterr()
        words = ["drift", site.models, "--lock", site.lock, "--target", TARGET]
        code = main([*map(str, words), "--json"], connect=lambda: site.pinot)
        return code, json.loads(capsys.readouterr().out)

    assert (drift()[0], drift()[1]["signals"]) == (PASSED, [])
    lost = copy.deepcopy(definition)
    del lost["offline"]["tableIndexConfig"]["starTreeIndexConfigs"]
    site.pinot.definitions["events"] = lost
    site.pinot.queries.clear()
    code, report = drift()
    assert code == FOUND
    signals = report["signals"]
    assert signals[0]["signal"] == "index_lost"
    assert signals[0]["lost"] == "star-tree on ts, is_bot, platform"
    worse = {item.get("metric") or item.get("verified_query"): item for item in signals}
    assert (worse["event_count"]["was"], worse["event_count"]["now"]) == ("A", "C")
    assert worse["event_count"]["allowed"] is False
    assert BAD in worse
    assert GOOD not in worse
    assert "active_users" not in worse  # It never had a tree.
    assert site.pinot.queries == []


@pytest.mark.parametrize("restored", ["table", "lock"])
def test_a_lost_filter_index_of_a_saved_filter_is_a_new_cost_class(
    site: Site, capsys: Any, monkeypatch: pytest.MonkeyPatch, restored: str
) -> None:
    definition = copy.deepcopy(site.pinot.definitions["events"])
    definition["offline"]["tableIndexConfig"]["invertedIndexColumns"] = ["country"]
    site.pinot.definitions["events"] = definition
    queries = model()["verified_queries"]
    queries[0]["request"]["filters"] = [{"dimension": "country", "values": ["England"]}]
    # An exact distinct count is always class C, even with the same filter.
    queries[1]["request"] = {
        "metrics": ["active_users"],
        "exactness": "exact",
        "filters": queries[0]["request"]["filters"],
    }
    site.approve(verified_queries=queries)
    lost = copy.deepcopy(definition)
    del lost["offline"]["tableIndexConfig"]["invertedIndexColumns"]
    site.pinot.definitions["events"] = lost
    # Both the lock and the table can change while the check runs.
    reads = 0

    def definition_at_check(name: str) -> dict[str, Any]:
        nonlocal reads
        reads += 1
        if restored == "lock":
            site.lock.unlink(missing_ok=True)
        return lost if reads == 1 else definition

    monkeypatch.setattr(site.pinot, "get_table_definition", definition_at_check)
    capsys.readouterr()
    words = ["drift", site.models, "--lock", site.lock, "--target", TARGET]
    main([*map(str, words), "--json"], connect=lambda: site.pinot)
    report = json.loads(capsys.readouterr().out)
    assert any("country" in item["text"] for item in report["differences"])
    assert any(item["signal"] == "index_lost" for item in report["signals"])
    worse = {
        item["verified_query"]: (item["was"], item["now"])
        for item in report["signals"]
        if "verified_query" in item
    }
    assert worse == {BAD: ("B", "C")}
    assert reads == 1


def test_replay_of_another_build_does_not_hide_overdue_queries(
    site, monkeypatch, capsys
):
    old = (datetime.now(UTC) - timedelta(hours=72)).strftime("%Y-%m-%dT%H:%M:%SZ")
    with monkeypatch.context() as patch:
        patch.setattr(replays, "instant", lambda: old)
        assert site.replay("--init-state") == PASSED
    site.approve(version="1.0.1")
    assert site.replay() == PASSED
    assert review(site, capsys, "--state", site.state)[0] == PASSED
    site.approve()
    code, report = review(site, capsys, "--state", site.state)
    assert code == INCONCLUSIVE
    late = {
        s["verified_query"]
        for s in report["signals"]
        if s["signal"] == "replay_overdue"
    }
    assert late == {BAD, GOOD}


def test_too_large_a_replay_keeps_the_last_readable_state(
    site: Site, monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    create_state(site.state, SCOPE)
    monkeypatch.setattr(replays, "_MOST_BYTES", site.state.stat().st_size + 10)
    site.pinot.tamper = scale_counts
    assert site.replay() == REFUSED
    assert "bytes" in capsys.readouterr().err
    assert read_state(site.state, SCOPE).records == []
    assert start_run(site.state, SCOPE).number == 2


def test_too_large_a_usage_update_keeps_the_previous_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from mcp_pinot.semantic import usage

    path = tmp_path / "usage.json"
    log = UsageLog(path)
    log.note("events", GOOD)
    before = read_usage(path)
    monkeypatch.setattr(usage, "_MOST_BYTES", path.stat().st_size)
    log.note("events", BAD)
    assert read_usage(path) == before
