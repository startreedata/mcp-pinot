"""The read-only operational checks: scheduled drift, and the distributed validation."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
import hashlib
import json
import os
from pathlib import Path
import subprocess
from typing import Any

from pinotdb import NativeQueryResult
import pytest
import requests
from scripts import semantic_ops
from scripts.semantic_ops import (
    APPROVED_VARIABLE,
    CASES_FORMAT,
    ENVIRONMENT_VARIABLE,
    FOUND,
    INCONCLUSIVE,
    PASSED,
    PATH_VARIABLES,
    REFUSED,
    TARGET_VARIABLE,
    main,
    percentile,
    safe,
)
from semantic_pinot import END, FakePinot, events_model, events_pinot
import yaml

from mcp_pinot.semantic.evaluation import load_cases
from mcp_pinot.semantic.loader import load_models
from mcp_pinot.semantic.locks import lock_text, write_lock
from mcp_pinot.semantic.request import VerifiedRequest
from mcp_pinot.semantic.service import Service

TARGET = "internal-staging"
WEEK = {"start": "2026-10-28", "end": "2026-11-04"}
ROOT = Path(__file__).resolve().parents[1]

type Change = Callable[[bool, str, dict[str, Any]], None]
PLAN_ON = "semantic-ops-events_week-star_tree-plan"
PLAN_OFF = "semantic-ops-events_week-no_star_tree-plan"


@dataclass
class Cluster:
    """A broker of several servers in front of the stand-in.

    Only the queries of the checks are changed; the semantic layer's own plan sees the
    stand-in as it is. ``change`` gets whether the star-tree is on, the request id,
    and the payload of the answer. ``trees`` says in which arms an EXPLAIN shows a
    star-tree operator.
    """

    pinot: FakePinot
    change: Change | None = None
    fail: Exception | None = None
    trees: tuple[str, ...] = ("star_tree",)
    calls: list[tuple[str, tuple[str, ...]]] = field(default_factory=list)

    @property
    def database(self) -> str:
        return self.pinot.database

    def get_table_definition(self, table_name: str) -> dict[str, Any] | None:
        return self.pinot.get_table_definition(table_name)

    def is_table_visible(self, table_name: str) -> bool:
        return self.pinot.is_table_visible(table_name)

    def run_generated_query(
        self,
        sql: str,
        *,
        table: str,
        options: Sequence[str],
        timeout_ms: int,
        request_id: str,
    ) -> NativeQueryResult:
        ours = request_id.startswith("semantic-ops-")
        if ours:
            self.calls.append((request_id, tuple(options)))
            if self.fail is not None:
                raise self.fail
        tree = "useStarTree=false" not in options

        def tamper(said: str, payload: dict[str, Any]) -> None:
            if ours:
                payload |= {
                    "numServersQueried": 2,
                    "numServersResponded": 2,
                    "numDocsScanned": 40 if tree else 2000,
                    "totalDocs": 2000,
                    "numSegmentsQueried": 4,
                    "offlineThreadCpuTimeNs": 1000,
                }
                arm = "star_tree" if tree else "no_star_tree"
                if said.startswith("EXPLAIN") and arm in self.trees:
                    rows = payload["resultTable"]["rows"]
                    rows.append(["FILTER_STARTREE_INDEX", len(rows) + 1, len(rows)])
                if self.change:
                    self.change(tree, request_id, payload)

        self.pinot.tamper = tamper
        return self.pinot.run_generated_query(
            sql,
            table=table,
            options=options,
            timeout_ms=timeout_ms,
            request_id=request_id,
        )


@pytest.fixture(autouse=True)
def target(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(TARGET_VARIABLE, TARGET)


@pytest.fixture
def pinot() -> FakePinot:
    return events_pinot()


@pytest.fixture
def models(tmp_path: Path) -> Path:
    folder = tmp_path / "models"
    folder.mkdir()
    (folder / "events.json").write_text(json.dumps(events_model()), encoding="utf-8")
    return folder


@pytest.fixture
def lock(tmp_path: Path, models: Path, pinot: FakePinot) -> Path:
    file = tmp_path / "semantic.lock"
    write_lock(file, lock_text(models, pinot), models)
    return file


def cases_file(tmp_path: Path, **changes: Any) -> Path:
    content = {
        "format": CASES_FORMAT,
        "data": {"owner": "internal", "tenant": False},
        "cases": [
            {
                "id": "events_week",
                "request": {
                    "dataset": "events",
                    "metrics": ["event_count"],
                    "time": WEEK,
                },
            }
        ],
    } | changes
    file = tmp_path / "cases.json"
    file.write_text(json.dumps(content), encoding="utf-8")
    return file


def never() -> Any:
    raise AssertionError("Pinot must not be asked")


def ops(
    capsys: pytest.CaptureFixture[str], *words: object, connect: Any = never
) -> tuple[int, str, str]:
    code = main([str(word) for word in words], connect=connect, now=lambda: END)
    written = capsys.readouterr()
    return code, written.out, written.err


# Drift.


def test_drift_without_a_target_compares_only_the_files(
    capsys: pytest.CaptureFixture[str], models: Path, lock: Path, tmp_path: Path
) -> None:
    report = tmp_path / "out" / "report.json"
    code, out, _ = ops(capsys, "drift", models, "--lock", lock, "--report", report)
    assert code == PASSED
    assert out.startswith("drift: no_drift_offline (target: none)")
    assert "Pinot was not asked" in out
    content = json.loads(report.read_text(encoding="utf-8"))
    assert content["pinot_checked"] is False
    assert content["target"] is None
    assert content["models"] == ["events"]


def test_drift_without_a_target_still_finds_changed_models(
    capsys: pytest.CaptureFixture[str], models: Path, lock: Path
) -> None:
    changed = events_model(version="1.1.0")
    (models / "events.json").write_text(json.dumps(changed), encoding="utf-8")
    code, out, _ = ops(capsys, "drift", models, "--lock", lock, "--json")
    assert code == FOUND
    content = json.loads(out)
    assert content["status"] == "drift"
    assert "version 1.0.0 is now 1.1.0" in content["differences"][0]["text"]


def test_drift_with_a_target_reads_the_tables(
    capsys: pytest.CaptureFixture[str], models: Path, lock: Path, pinot: FakePinot
) -> None:
    code, out, _ = ops(
        capsys,
        "drift",
        models,
        "--lock",
        lock,
        "--target",
        TARGET,
        connect=lambda: pinot,
    )
    assert code == PASSED
    assert out.startswith(f"drift: no_drift (target: {TARGET})")
    schema = pinot.definitions["events"]["schema"]
    [amount] = [it for it in schema["metricFieldSpecs"] if it["name"] == "amount"]
    amount["dataType"] = "DOUBLE"
    code, out, _ = ops(
        capsys,
        "drift",
        models,
        "--lock",
        lock,
        "--target",
        TARGET,
        "--json",
        connect=lambda: pinot,
    )
    assert code == FOUND
    texts = [item["text"] for item in json.loads(out)["differences"]]
    assert "columns.amount.type: was LONG, is now DOUBLE" in texts
    # Only table definitions are read for drift, never rows.
    assert not pinot.queries


def test_drift_reports_the_hash_of_the_lock_it_compared(
    monkeypatch: pytest.MonkeyPatch, models: Path, lock: Path, pinot: FakePinot
) -> None:
    original = b"\xef\xbb\xbf" + lock.read_bytes()
    lock.write_bytes(original)
    read = pinot.get_table_definition

    def replace_lock(name):
        lock.write_bytes(original + b"\n")
        return read(name)

    monkeypatch.setattr(pinot, "get_table_definition", replace_lock)
    report = semantic_ops.drift(models, lock, pinot)
    assert report["status"] == "no_drift"
    assert report["lock_sha256"] == hashlib.sha256(original).hexdigest()


def test_drift_that_cannot_reach_pinot_is_inconclusive_and_masked(
    capsys: pytest.CaptureFixture[str], models: Path, lock: Path, pinot: FakePinot
) -> None:
    pinot.definitions["events"] = requests.ConnectionError(
        "https://admin:hunter2@pinot.internal.example:9000 Bearer abc.def"
    )
    code, out, _ = ops(
        capsys,
        "drift",
        models,
        "--lock",
        lock,
        "--target",
        TARGET,
        connect=lambda: pinot,
    )
    assert code == INCONCLUSIVE
    assert "unreachable" in out
    for secret in ("hunter2", "pinot.internal.example", "abc.def"):
        assert secret not in out


def test_drift_of_named_models_ignores_the_others_in_the_lock(
    capsys: pytest.CaptureFixture[str], models: Path, lock: Path, pinot: FakePinot
) -> None:
    other = events_model(id="other_events")
    (models / "other.json").write_text(json.dumps(other), encoding="utf-8")
    both = lock.with_name("both.lock")
    write_lock(both, lock_text(models, pinot), models)
    (models / "other.json").unlink()
    code, _, _ = ops(capsys, "drift", models, "--lock", both)
    assert code == FOUND
    code, _, _ = ops(capsys, "drift", models, "--lock", both, "--model", "events")
    assert code == PASSED
    code, _, err = ops(capsys, "drift", models, "--lock", both, "--model", "nope")
    assert code == REFUSED
    assert "no model has the id nope" in err


@pytest.mark.parametrize(
    ("configured", "said"),
    [(None, "is not set"), ("production", "is not the one")],
)
def test_a_target_must_be_the_one_of_the_deployment(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    models: Path,
    lock: Path,
    configured: str | None,
    said: str,
) -> None:
    if configured is None:
        monkeypatch.delenv(TARGET_VARIABLE)
    else:
        monkeypatch.setenv(TARGET_VARIABLE, configured)
    code, out, err = ops(capsys, "drift", models, "--lock", lock, "--target", TARGET)
    assert code == REFUSED
    assert said in err
    assert not out


def test_a_target_needs_the_connection_in_the_environment(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    models: Path,
    lock: Path,
) -> None:
    for name in ("PINOT_CONTROLLER_URL", "PINOT_BROKER_URL", "PINOT_BROKER_HOST"):
        monkeypatch.delenv(name, raising=False)
    code = main(["drift", str(models), "--lock", str(lock), "--target", TARGET])
    assert code == REFUSED
    assert "PINOT_CONTROLLER_URL must be set" in capsys.readouterr().err


def test_paths_outside_the_trusted_folder_are_refused(
    capsys: pytest.CaptureFixture[str], models: Path, lock: Path
) -> None:
    code, _, err = ops(capsys, "drift", models, "--lock", lock, "--within", models)
    assert code == REFUSED
    assert "is outside" in err
    code, _, _ = ops(capsys, "drift", models, "--lock", lock, "--within", lock.parent)
    assert code == PASSED


# Distributed validation.


def test_star_tree_on_and_off_match_on_several_servers(
    capsys: pytest.CaptureFixture[str], models: Path, pinot: FakePinot, tmp_path: Path
) -> None:
    cluster = Cluster(pinot)
    code, out, _ = ops(
        capsys,
        "distributed",
        models,
        cases_file(tmp_path),
        "--target",
        TARGET,
        "--runs",
        3,
        "--json",
        connect=lambda: cluster,
    )
    assert code == PASSED
    report = json.loads(out)
    assert report["status"] == "match"
    [case] = report["cases"]
    assert case["status"] == "match"
    evidence = case["evidence"]
    assert evidence["multiple_servers"] == "every_complete_answer"
    assert evidence["most_servers_responded"] == 2
    assert evidence["segment_types"] == ["offline"]
    assert evidence["table_parts"] == ["offline"]
    tree = evidence["star_tree"]
    assert tree["finding"] == "plan_shows_star_tree"
    assert tree["plans"]["star_tree"]["status"] == "available"
    assert tree["plans"]["star_tree"]["star_tree_operators"] == 1
    assert tree["plans"]["no_star_tree"]["star_tree_operators"] == 0
    assert tree["median_docs_scanned"] == {"star_tree": 40, "no_star_tree": 2000}
    assert case["ordered"] is False
    for arm in ("star_tree", "no_star_tree"):
        facts = case["arms"][arm]
        assert facts["complete_runs"] == 3
        # The plans are not among the timed runs.
        assert facts["latency_ms"]["samples"] == 3
        assert facts["latency_ms"]["p50"] <= facts["latency_ms"]["p95"]
        assert facts["runs"][0]["counters"]["totalDocs"] == 2000
    # Both plans come before every timed run, which then alternate.
    ids = [request_id for request_id, _ in cluster.calls]
    assert ids[:6] == [
        PLAN_ON,
        PLAN_OFF,
        "semantic-ops-events_week-star_tree-1",
        "semantic-ops-events_week-no_star_tree-1",
        "semantic-ops-events_week-no_star_tree-2",
        "semantic-ops-events_week-star_tree-2",
    ]
    assert len(ids) == 2 + 2 * 3
    controls = dict(cluster.calls)
    for request_id, control in ((ids[1], True), (ids[2], False), (ids[3], True)):
        assert ("useStarTree=false" in controls[request_id]) is control
    asked = {query.request_id: query.sql for query in pinot.queries}
    timed = {asked[request_id] for request_id in ids[2:]}
    assert len(timed) == 1
    (timed_sql,) = timed
    assert {asked[PLAN_ON], asked[PLAN_OFF]} == {f"EXPLAIN PLAN FOR {timed_sql}"}
    # Neither rows, SQL nor plan operators are in the report.
    assert "SELECT" not in out
    assert "FILTER_STARTREE_INDEX" not in out
    assert "GROUP_BY" not in out
    runs = [run for facts in case["arms"].values() for run in facts["runs"]]
    assert all("rows" not in run and run["row_count"] == 1 for run in runs)


def test_different_rows_are_a_mismatch(
    capsys: pytest.CaptureFixture[str], models: Path, pinot: FakePinot, tmp_path: Path
) -> None:
    def change(tree: bool, request_id: str, payload: dict[str, Any]) -> None:
        if not tree and not request_id.endswith("-plan"):
            payload["resultTable"]["rows"][0][-1] += 1

    code, out, _ = ops(
        capsys,
        "distributed",
        models,
        cases_file(tmp_path),
        "--target",
        TARGET,
        "--runs",
        2,
        connect=lambda: Cluster(pinot, change),
    )
    assert code == FOUND
    assert "events_week: mismatch" in out


def test_a_partial_answer_is_inconclusive(
    capsys: pytest.CaptureFixture[str], models: Path, pinot: FakePinot, tmp_path: Path
) -> None:
    def change(_: bool, request_id: str, payload: dict[str, Any]) -> None:
        if request_id == "semantic-ops-events_week-no_star_tree-1":
            payload["numServersResponded"] = 1

    code, out, _ = ops(
        capsys,
        "distributed",
        models,
        cases_file(tmp_path),
        "--target",
        TARGET,
        "--runs",
        2,
        "--json",
        connect=lambda: Cluster(pinot, change),
    )
    assert code == INCONCLUSIVE
    [case] = json.loads(out)["cases"]
    assert case["status"] == "incomplete"
    runs = case["arms"]["no_star_tree"]["runs"]
    assert runs[0]["status"] == "incomplete"
    assert runs[0]["reason"] == "SERVERS_MISSING"
    assert runs[0]["row_count"] is None
    assert case["arms"]["no_star_tree"]["latency_ms"]["samples"] == 1


def test_failed_calls_are_inconclusive_and_masked(
    capsys: pytest.CaptureFixture[str], models: Path, pinot: FakePinot, tmp_path: Path
) -> None:
    broken = requests.ConnectionError("http://broker.internal.example:8099 refused")
    code, out, _ = ops(
        capsys,
        "distributed",
        models,
        cases_file(tmp_path),
        "--target",
        TARGET,
        "--runs",
        1,
        connect=lambda: Cluster(pinot, fail=broken),
    )
    assert code == INCONCLUSIVE
    assert "events_week: failed" in out
    assert "broker.internal.example" not in out


def test_one_server_is_not_shown_to_be_distributed(
    capsys: pytest.CaptureFixture[str], models: Path, pinot: FakePinot, tmp_path: Path
) -> None:
    def change(_: bool, __: str, payload: dict[str, Any]) -> None:
        payload |= {"numServersQueried": 1, "numServersResponded": 1}
        del payload["offlineThreadCpuTimeNs"]

    words = ["distributed", models, cases_file(tmp_path), "--target", TARGET]
    words += ["--runs", 1, "--json"]
    code, out, _ = ops(capsys, *words, connect=lambda: Cluster(pinot, change))
    assert code == PASSED
    [case] = json.loads(out)["cases"]
    assert case["evidence"]["multiple_servers"] == "no"
    assert case["evidence"]["segment_types"] == []
    code, out, _ = ops(
        capsys, *words, "--require-distributed", connect=lambda: Cluster(pinot, change)
    )
    assert code == INCONCLUSIVE
    assert json.loads(out)["cases"][0]["status"] == "not_distributed"


def distributed(
    capsys: pytest.CaptureFixture[str], models: Path, cases: Path, cluster: Cluster
) -> tuple[int, dict[str, Any], str]:
    code, out, _ = ops(
        capsys,
        "distributed",
        models,
        cases,
        "--target",
        TARGET,
        "--runs",
        2,
        "--json",
        connect=lambda: cluster,
    )
    [case] = json.loads(out)["cases"]
    return code, case, out


def test_fewer_docs_without_a_star_tree_in_the_plan_are_no_star_tree(
    capsys: pytest.CaptureFixture[str], models: Path, pinot: FakePinot, tmp_path: Path
) -> None:
    # The star-tree arm scans fewer documents, but its plan reads no star-tree.
    cluster = Cluster(pinot, trees=())
    code, case, _ = distributed(capsys, models, cases_file(tmp_path), cluster)
    assert code == PASSED
    tree = case["evidence"]["star_tree"]
    assert tree["finding"] == "plan_shows_no_star_tree"
    assert tree["median_docs_scanned"] == {"star_tree": 40, "no_star_tree": 2000}


def test_only_operator_names_count_as_star_tree_evidence(
    capsys: pytest.CaptureFixture[str], models: Path, pinot: FakePinot, tmp_path: Path
) -> None:
    def change(_: bool, request_id: str, payload: dict[str, Any]) -> None:
        if request_id == PLAN_OFF:
            payload["resultTable"]["rows"][0][0] = (
                "FILTER_INVERTED_INDEX(predicate:company = 'StarTree')"
            )

    code, case, _ = distributed(
        capsys, models, cases_file(tmp_path), Cluster(pinot, change)
    )
    assert code == PASSED
    assert case["evidence"]["star_tree"]["finding"] == "plan_shows_star_tree"


def test_a_plan_that_fails_is_unavailable_evidence(
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    models: Path,
    pinot: FakePinot,
    tmp_path: Path,
) -> None:
    def change(_: bool, request_id: str, payload: dict[str, Any]) -> None:
        if request_id.endswith("-plan"):
            text = "secret plan detail at http://broker.internal.example"
            payload["exceptions"] = [{"errorCode": 200, "message": text}]

    code, case, out = distributed(
        capsys, models, cases_file(tmp_path), Cluster(pinot, change)
    )
    # The rows still match; the plan only adds evidence, and here it has none.
    assert code == PASSED
    tree = case["evidence"]["star_tree"]
    assert tree["finding"] == "unavailable"
    for plan in tree["plans"].values():
        assert plan == {
            "status": "unavailable",
            "reason": "BROKER_EXCEPTION",
            "operators": None,
            "star_tree_operators": None,
        }
    assert "BROKER_EXCEPTION" in caplog.text
    assert "secret plan detail" not in out + caplog.text
    assert "broker.internal.example" not in out + caplog.text


def test_a_plan_without_segments_is_unavailable_evidence(
    capsys: pytest.CaptureFixture[str], models: Path, pinot: FakePinot, tmp_path: Path
) -> None:
    def change(_: bool, request_id: str, payload: dict[str, Any]) -> None:
        if request_id.endswith("-plan"):
            payload["resultTable"]["rows"] = [["BROKER_EVALUATE", 0, -1]]

    _, case, _ = distributed(
        capsys, models, cases_file(tmp_path), Cluster(pinot, change, trees=())
    )
    tree = case["evidence"]["star_tree"]
    assert tree["finding"] == "unavailable"
    assert tree["plans"]["star_tree"]["reason"] == "NO_SEGMENT_PLAN"


def test_a_control_whose_plan_reads_a_star_tree_is_inconclusive(
    capsys: pytest.CaptureFixture[str], models: Path, pinot: FakePinot, tmp_path: Path
) -> None:
    cluster = Cluster(pinot, trees=("star_tree", "no_star_tree"))
    code, case, _ = distributed(capsys, models, cases_file(tmp_path), cluster)
    assert code == INCONCLUSIVE
    assert case["status"] == "control_not_applied"
    assert case["evidence"]["star_tree"]["finding"] == "control_plan_shows_star_tree"


def test_large_counts_that_differ_by_one_are_a_mismatch(
    capsys: pytest.CaptureFixture[str], models: Path, pinot: FakePinot, tmp_path: Path
) -> None:
    def change(tree: bool, request_id: str, payload: dict[str, Any]) -> None:
        if not request_id.endswith("-plan"):
            payload["resultTable"]["rows"][0][-1] = 2**60 + (0 if tree else 1)

    code, case, _ = distributed(
        capsys, models, cases_file(tmp_path), Cluster(pinot, change)
    )
    assert code == FOUND
    assert case["status"] == "mismatch"


def test_a_request_that_is_not_planned_fails(
    capsys: pytest.CaptureFixture[str], models: Path, pinot: FakePinot, tmp_path: Path
) -> None:
    cases = cases_file(
        tmp_path,
        cases=[
            {
                "id": "nonsense",
                "request": {"dataset": "events", "metrics": ["profit"], "time": WEEK},
            },
            {
                "id": "unknown",
                "request": {"dataset": "nope", "metrics": ["x"], "time": WEEK},
            },
        ],
    )
    cluster = Cluster(pinot)
    code, out, _ = ops(
        capsys,
        "distributed",
        models,
        cases,
        "--target",
        TARGET,
        "--json",
        connect=lambda: cluster,
    )
    assert code == INCONCLUSIVE
    first, second = json.loads(out)["cases"]
    assert first["status"] == "failed"
    assert first["reason"].startswith("the layer did not plan it (refused")
    assert second == {
        "id": "unknown",
        "dataset": "nope",
        "status": "failed",
        "reason": "the dataset is not loaded",
    }
    assert not cluster.calls


@pytest.mark.parametrize(
    ("changes", "said"),
    [
        ({"data": {"owner": "internal", "tenant": True}}, "owner"),
        ({"data": {"owner": "acme"}}, "owner"),
        ({"format": "other"}, "is not a cases file"),
        ({"cases": []}, "at least one case"),
        (
            {"cases": [{"id": "a", "request": {"dataset": "events", "metrics": []}}]},
            "fixed start and end",
        ),
        (
            {"cases": [{"id": "a b", "request": {"dataset": "events", "time": WEEK}}]},
            ".id",
        ),
    ],
)
def test_cases_are_refused_unless_they_fit(
    capsys: pytest.CaptureFixture[str],
    models: Path,
    tmp_path: Path,
    changes: dict[str, Any],
    said: str,
) -> None:
    code, _, err = ops(
        capsys,
        "distributed",
        models,
        cases_file(tmp_path, **changes),
        "--target",
        TARGET,
    )
    assert code == REFUSED
    assert said in err


def test_distributed_needs_a_target(
    capsys: pytest.CaptureFixture[str], models: Path, tmp_path: Path
) -> None:
    code, _, err = ops(capsys, "distributed", models, cases_file(tmp_path))
    assert code == REFUSED
    assert "needs --target" in err


@pytest.mark.parametrize("runs", [0, 101])
def test_runs_are_bounded(
    capsys: pytest.CaptureFixture[str],
    models: Path,
    pinot: FakePinot,
    tmp_path: Path,
    runs: int,
) -> None:
    code, _, _ = ops(
        capsys,
        "distributed",
        models,
        cases_file(tmp_path),
        "--target",
        TARGET,
        "--runs",
        runs,
        connect=lambda: Cluster(pinot),
    )
    assert code == REFUSED


# Parts.


def test_percentile_is_nearest_rank() -> None:
    values = [float(value) for value in range(1, 21)]
    assert percentile(values, 50) == 10.0
    assert percentile(values, 95) == 19.0
    assert percentile([7.0], 95) == 7.0


def test_safe_masks_addresses_and_credentials() -> None:
    text = safe("at https://u:p@host:9000/x with token=abc and Bearer xyz")
    assert text == "at <url> with token=<hidden> and Bearer <hidden>"
    assert len(safe("x" * 1000)) == 300


def rows(
    found: list[list[Any]], types: Sequence[str] = ("STRING", "LONG")
) -> semantic_ops._Call:
    columns = [f"c{index}" for index in range(len(types))]
    return semantic_ops._Call(
        "complete", rows=found, row_count=len(found), columns=columns, types=types
    )


@pytest.mark.parametrize(
    ("one", "other", "ordered", "expected"),
    [
        # Counts above 2**53 are compared exactly, not as floats.
        (rows([["a", 2**60]]), rows([["a", 2**60 + 1]]), False, "different"),
        (rows([["a", 2**60]]), rows([["a", 2**60 + 1]]), True, "different"),
        (rows([["a", 2**60]]), rows([["a", 2**60]]), True, "same"),
        # A float can't tell such a count from its neighbours.
        (rows([["a", 2**53 + 1]]), rows([["a", float(2**53 + 2)]]), False, "ambiguous"),
        (rows([["a", 5]]), rows([["a", 5.0]]), False, "same"),
        (rows([["a", 5]]), rows([["a", 5.5]]), False, "ambiguous"),
        # DOUBLE may differ in its last bits, wherever the row is.
        (
            rows([["a", 0.1 + 0.2], ["b", 1.0]], ("STRING", "DOUBLE")),
            rows([["b", 1.0], ["a", 0.3]], ("STRING", "DOUBLE")),
            False,
            "same",
        ),
        (
            rows([["a", 0.3]], ("STRING", "DOUBLE")),
            rows([["a", 0.31]], ("STRING", "DOUBLE")),
            False,
            "different",
        ),
        # The order counts where the SQL promises one, and a swap may be a tie.
        (rows([["a", 1], ["b", 2]]), rows([["b", 2], ["a", 1]]), False, "same"),
        (rows([["a", 1], ["b", 2]]), rows([["b", 2], ["a", 1]]), True, "ambiguous"),
        (rows([["a", 1], ["b", 2]]), rows([["a", 1], ["b", 3]]), True, "different"),
        (rows([["a", 1]]), rows([["a", 1], ["b", 1]]), False, "different"),
        # What can't be paired up or has another shape is not a match.
        (
            rows([["a", 1.0], ["a", 2.0]], ("STRING", "DOUBLE")),
            rows([["a", 2.0], ["a", 1.0]], ("STRING", "DOUBLE")),
            False,
            "ambiguous",
        ),
        (rows([["a", 1]]), rows([["a", 1]], ("STRING", "INT")), False, "ambiguous"),
        (
            rows([["1.50"]], ("BIG_DECIMAL",)),
            rows([["1.5"]], ("BIG_DECIMAL",)),
            False,
            "same",
        ),
        (
            rows([["1.5"]], ("BIG_DECIMAL",)),
            rows([["1.6"]], ("BIG_DECIMAL",)),
            False,
            "different",
        ),
    ],
)
def test_rows_compare_by_their_types(
    one: semantic_ops._Call, other: semantic_ops._Call, ordered: bool, expected: str
) -> None:
    assert semantic_ops.compare(one, other, ordered) == expected
    assert semantic_ops.compare(other, one, ordered) == expected


@pytest.mark.parametrize("ordered", [False, True])
def test_every_pair_of_complete_answers_must_agree(ordered: bool) -> None:
    # Both extremes are close to the first value, but not to each other.
    middle = rows([[1.0]], ("DOUBLE",))
    high = rows([[1.0 + 7.5e-10]], ("DOUBLE",))
    low = rows([[1.0 - 7.5e-10]], ("DOUBLE",))
    for first, second in [([middle, high], [low, low]), ([low, low], [middle, high])]:
        arms = {"star_tree": first, "no_star_tree": second}
        assert semantic_ops._verdict(arms, ordered) == "mismatch"


def test_an_order_is_read_from_the_sql() -> None:
    assert semantic_ops._is_ordered('SELECT "a" FROM "t" ORDER BY "a" LIMIT 5')
    assert not semantic_ops._is_ordered('SELECT COUNT(*) FROM "t" LIMIT 5')
    # What can't be read is held to its order.
    assert semantic_ops._is_ordered("SELECT FROM WHERE (")


# Scheduled drift.


def configure(monkeypatch: pytest.MonkeyPatch, **values: object) -> None:
    names = (*PATH_VARIABLES, ENVIRONMENT_VARIABLE, TARGET_VARIABLE, APPROVED_VARIABLE)
    names = (*names, "SEMANTIC_VERIFIED_CASES")
    for name in names:
        monkeypatch.delenv(name, raising=False)
    for name, value in values.items():
        monkeypatch.setenv(name, str(value))


def scheduled(
    capsys: pytest.CaptureFixture[str], *words: object, connect: Any = never
) -> tuple[int, dict[str, Any]]:
    code, out, _ = ops(capsys, "scheduled", "--json", *words, connect=connect)
    return code, json.loads(out)


def test_scheduled_drift_skips_only_when_nothing_is_configured(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    configure(monkeypatch)
    code, report = scheduled(capsys)
    assert code == PASSED
    assert report["status"] == "skipped_unconfigured"
    assert "nothing was checked" in report["note"]


@pytest.mark.parametrize(
    ("values", "said"),
    [
        ({"SEMANTIC_MODELS_PATH": "models"}, "SEMANTIC_LOCK_PATH is not set"),
        ({"SEMANTIC_LOCK_PATH": "x.lock"}, "SEMANTIC_MODELS_PATH is not set"),
        (
            {ENVIRONMENT_VARIABLE: "staging"},
            "SEMANTIC_MODELS_PATH and SEMANTIC_LOCK_PATH are not set although "
            "SEMANTIC_DRIFT_ENVIRONMENT is staging",
        ),
    ],
)
def test_scheduled_drift_with_incomplete_paths_is_refused(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    values: dict[str, str],
    said: str,
) -> None:
    configure(monkeypatch, **values)
    for offline in ((), ("--offline",)):
        code, report = scheduled(capsys, *offline)
        assert code == REFUSED
        assert report["status"] == "incomplete_configuration"
        assert said in report["note"]


def test_scheduled_drift_with_an_environment_but_no_target_is_inconclusive(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    models: Path,
    lock: Path,
) -> None:
    configure(
        monkeypatch,
        SEMANTIC_MODELS_PATH=models,
        SEMANTIC_LOCK_PATH=lock,
        **{ENVIRONMENT_VARIABLE: "staging"},
    )
    code, report = scheduled(capsys)
    assert code == INCONCLUSIVE
    assert report["status"] == "target_not_named"
    assert report["note"] == (
        "The environment staging is configured, but it sets no SEMANTIC_OPS_TARGET, "
        "so Pinot was not checked."
    )
    assert report["pinot_checked"] is False
    # The offline job of that configuration still compares the files.
    code, report = scheduled(capsys, "--offline")
    assert code == PASSED
    assert report["status"] == "no_drift_offline"
    assert "checked by another job" in report["note"]


def test_scheduled_drift_asks_the_configured_target(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    models: Path,
    lock: Path,
    pinot: FakePinot,
) -> None:
    configure(
        monkeypatch,
        SEMANTIC_MODELS_PATH=models,
        SEMANTIC_LOCK_PATH=lock,
        **{ENVIRONMENT_VARIABLE: "staging", TARGET_VARIABLE: TARGET},
    )
    code, report = scheduled(capsys, connect=lambda: pinot)
    assert code == PASSED
    assert report["status"] == "no_drift"
    assert report["pinot_checked"] is True
    assert (report["target"], report["environment"]) == (TARGET, "staging")
    code, _, err = ops(capsys, "scheduled", "--within", models, connect=lambda: pinot)
    assert code == REFUSED
    assert "is outside" in err


def test_scheduled_drift_of_paths_alone_compares_the_files(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    models: Path,
    lock: Path,
) -> None:
    configure(monkeypatch, SEMANTIC_MODELS_PATH=models, SEMANTIC_LOCK_PATH=lock)
    code, report = scheduled(capsys)
    assert code == PASSED
    assert report["status"] == "no_drift_offline"
    assert report["environment"] is None


QUERY_ID = "secret_query"


def verified_target(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    models: Path,
    pinot: FakePinot,
    *,
    queries: Sequence[str] = (QUERY_ID,),
    rows: list[list[Any]] | None = None,
    id: str = "events",
    file: str = "events.json",
) -> Path:
    """Configure a target whose model has verified queries and one replay case."""
    model = events_model(
        id=id,
        verified_queries=[
            {
                "id": name,
                "question": "How many events were there?",
                "request": {"metrics": ["event_count"]},
                "verified": {"by": "growth-data", "at": "2026-12-18"},
            }
            for name in queries
        ],
    )
    (models / file).write_text(json.dumps(model), encoding="utf-8")
    lock = tmp_path / "verified.lock"
    write_lock(lock, lock_text(models, pinot), models)
    arguments = {"dataset": id, "id": QUERY_ID, "time": WEEK}
    if rows is None:
        answer = Service.load(models, pinot, lambda: END).run_verified_query(
            VerifiedRequest.model_validate(arguments)
        )
        rows = answer.content["rows"]
    case = {
        "id": "secret-case",
        "description": "All events",
        "tool": "run_verified_query",
        "arguments": arguments,
        "expect": {"status": "complete", "columns": ["event_count"], "rows": rows},
    }
    cases = tmp_path / "cases.json"
    cases.write_text(
        json.dumps({"format": "pinot.semantic.eval/v1", "cases": [case]}), "utf-8"
    )
    configure(
        monkeypatch,
        SEMANTIC_MODELS_PATH=models,
        SEMANTIC_LOCK_PATH=lock,
        SEMANTIC_VERIFIED_CASES=cases,
        **{ENVIRONMENT_VARIABLE: "staging", TARGET_VARIABLE: TARGET},
    )
    pinot.queries.clear()
    return cases


def run_replay(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, pinot: FakePinot
) -> tuple[int, dict[str, Any]]:
    report = tmp_path / "replay.json"
    code, out, err = ops(
        capsys,
        "replay",
        "--within",
        tmp_path,
        "--report",
        report,
        connect=lambda: pinot,
    )
    content = json.loads(report.read_text(encoding="utf-8"))
    assert (out, err) == (f"replay: {content['status']}\nexit code {code}\n", "")
    assert "secret" not in report.read_text(encoding="utf-8")
    return code, content


@pytest.mark.parametrize(
    ("wrong", "said", "code"), [(0, "passed", PASSED), (1, "failed", FOUND)]
)
def test_replay_tells_only_how_it_went(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    models: Path,
    pinot: FakePinot,
    wrong: int,
    said: str,
    code: int,
) -> None:
    cases = verified_target(monkeypatch, tmp_path, models, pinot)
    content = json.loads(cases.read_text(encoding="utf-8"))
    content["cases"][0]["expect"]["rows"][0][0] += wrong
    cases.write_text(json.dumps(content), encoding="utf-8")
    found, report = run_replay(capsys, tmp_path, pinot)
    assert (found, report["status"]) == (code, said)
    assert report["approved_verified_queries"] == 1
    # A case whose rows are wrong covers nothing.
    assert report["covered_verified_queries"] == 1 - wrong
    assert (report["total"], report["failed"]) == (1, wrong)
    assert pinot.queries


@pytest.mark.parametrize(
    ("changes", "said", "code"),
    [
        ({"queries": ()}, "nothing_to_replay", INCONCLUSIVE),
        ({"queries": (QUERY_ID, "other_query")}, "incomplete_coverage", FOUND),
        ({"rows": []}, "incomplete_coverage", FOUND),
    ],
)
def test_replay_needs_a_case_with_rows_for_every_verified_query(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    models: Path,
    pinot: FakePinot,
    changes: dict[str, Any],
    said: str,
    code: int,
) -> None:
    changes = {"rows": [[1]]} | changes
    verified_target(monkeypatch, tmp_path, models, pinot, **changes)
    found, report = run_replay(capsys, tmp_path, pinot)
    assert (found, report["status"]) == (code, said)
    assert report["covered_verified_queries"] == 0
    assert pinot.queries == []


def edit_case(cases: Path, *more: dict[str, Any], **arguments: Any) -> None:
    """Change the arguments of the only case, and add cases after it."""
    content = json.loads(cases.read_text(encoding="utf-8"))
    content["cases"][0]["arguments"] |= arguments
    content["cases"] += more
    cases.write_text(json.dumps(content), encoding="utf-8")


def test_replay_uses_the_same_models_that_were_checked_for_drift(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    models: Path,
    pinot: FakePinot,
) -> None:
    verified_target(monkeypatch, tmp_path, models, pinot, queries=(QUERY_ID, "second"))
    read = pinot.get_table_definition

    def replace_model(name):
        file = models / "events.json"
        model = json.loads(file.read_text(encoding="utf-8"))
        model["verified_queries"] = model["verified_queries"][:1]
        file.write_text(json.dumps(model), encoding="utf-8")
        return read(name)

    monkeypatch.setattr(pinot, "get_table_definition", replace_model)
    code, report = run_replay(capsys, tmp_path, pinot)
    assert (code, report["status"]) == (FOUND, "incomplete_coverage")
    assert report["approved_verified_queries"] == 2
    assert report["covered_verified_queries"] == 0
    assert not pinot.queries


def test_replay_takes_the_table_as_the_name_of_a_dataset(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    models: Path,
    pinot: FakePinot,
) -> None:
    cases = verified_target(monkeypatch, tmp_path, models, pinot, id="growth")
    edit_case(cases, dataset="events")
    code, report = run_replay(capsys, tmp_path, pinot)
    assert (code, report["status"]) == (PASSED, "passed")
    assert report["covered_verified_queries"] == 1


@pytest.mark.parametrize("arguments", [{"dry_run": True}, {"dataset": "events"}])
def test_replay_does_not_count_a_dry_run_or_another_model(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    models: Path,
    pinot: FakePinot,
    arguments: dict[str, Any],
) -> None:
    # The id of the model in events.json is also the table of this one.
    cases = verified_target(
        monkeypatch, tmp_path, models, pinot, file="growth.json", id="growth"
    )
    edit_case(cases, **arguments)
    code, report = run_replay(capsys, tmp_path, pinot)
    assert (code, report["status"]) == (FOUND, "incomplete_coverage")
    assert report["covered_verified_queries"] == 0
    assert pinot.queries == []


def test_replay_fails_with_any_case_but_counts_what_matched(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    models: Path,
    pinot: FakePinot,
) -> None:
    cases = verified_target(monkeypatch, tmp_path, models, pinot)
    other = {
        "id": "other-case",
        "description": "Not what a listing says",
        "tool": "find_metrics",
        "arguments": {"question": "events"},
        "expect": {"status": "refused", "reasons": ["NOPE"]},
    }
    edit_case(cases, other)
    code, report = run_replay(capsys, tmp_path, pinot)
    assert (code, report["status"]) == (FOUND, "failed")
    assert report["covered_verified_queries"] == 1
    assert (report["total"], report["passed"], report["failed"]) == (2, 1, 1)


def test_a_target_without_approved_models_is_not_clean(
    capsys: pytest.CaptureFixture[str], models: Path, pinot: FakePinot
) -> None:
    draft = events_model(status="draft")
    (models / "events.json").write_text(json.dumps(draft), encoding="utf-8")
    lock = models.parent / "draft.lock"
    write_lock(lock, lock_text(models, pinot), models)
    words = ["drift", models, "--lock", lock, "--approved-only", "--json"]
    code, out, _ = ops(capsys, *words)
    assert code == PASSED
    code, out, _ = ops(capsys, *words, "--target", TARGET, connect=lambda: pinot)
    report = json.loads(out)
    assert (code, report["status"]) == (INCONCLUSIVE, "nothing_to_check")
    assert report["checked_models"] == []


def test_replay_asks_nothing_of_a_target_that_is_not_validated(
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    models: Path,
    lock: Path,
    pinot: FakePinot,
) -> None:
    cases = tmp_path / "cases.json"
    cases.write_text("{}", "utf-8")
    values = {
        "SEMANTIC_MODELS_PATH": models,
        "SEMANTIC_LOCK_PATH": lock,
        "SEMANTIC_VERIFIED_CASES": cases,
        ENVIRONMENT_VARIABLE: "staging",
    }
    configure(monkeypatch, **values)
    code, _, err = ops(capsys, "replay", "--within", tmp_path, connect=never)
    assert code == REFUSED
    assert TARGET_VARIABLE in err
    configure(monkeypatch, **values, **{TARGET_VARIABLE: TARGET})
    pinot.definitions.clear()
    code, out, _ = ops(capsys, "replay", "--within", tmp_path, connect=lambda: pinot)
    assert (code, out) == (FOUND, "replay: not_validated\nexit code 1\n")
    assert pinot.queries == []


def test_the_workflow_is_hourly_read_only_and_offline_for_pull_requests() -> None:
    workflow = ROOT / ".github" / "workflows" / "semantic-drift.yml"
    content = yaml.safe_load(workflow.read_text(encoding="utf-8"))
    # YAML reads the key "on" as True.
    triggers = content[True]
    assert {"schedule", "workflow_dispatch", "pull_request"} <= triggers.keys()
    # Every hour once, with the nightly one apart.
    assert triggers["schedule"] == [
        {"cron": "17 0-1,3-23 * * *"},
        {"cron": "17 2 * * *"},
    ]
    [replayed] = [
        step
        for step in content["jobs"]["target"]["steps"]
        if "semantic_ops.py replay" in step.get("run", "")
    ]
    # A target without cases fails the replay instead of skipping it.
    assert "SEMANTIC_VERIFIED_CASES" not in replayed["if"]
    assert "github.event.schedule == '17 2 * * *'" in replayed["if"]
    assert "always()" not in replayed["if"]
    assert "replay" not in json.dumps(content["jobs"]["offline"])
    assert triggers["workflow_dispatch"]["inputs"]["approved_only"]["default"] is True
    assert content["env"][APPROVED_VARIABLE] == (
        "${{ github.event_name != 'workflow_dispatch' || inputs.approved_only }}"
    )
    assert content["permissions"] == {"contents": "read"}
    offline, online = content["jobs"]["offline"], content["jobs"]["target"]
    assert "environment" not in offline
    assert "secrets." not in json.dumps(offline)
    steps = json.dumps(offline["steps"])
    assert "examples/semantic_models" in steps
    example = next(
        step["run"]
        for step in offline["steps"]
        if "semantic_ops.py drift" in step.get("run", "")
    )
    assert '"$SEMANTIC_APPROVED_ONLY" == true' in example
    assert "--approved-only" in example and '"${approval[@]}"' in example
    assert "scheduled --offline" in steps
    assert "--target" not in steps
    assert "github.event_name != 'pull_request'" in online["if"]
    assert "SEMANTIC_DRIFT_ENVIRONMENT" in online["if"]
    assert "semantic_ops.py scheduled" in json.dumps(online["steps"])


def jobs() -> dict[str, Any]:
    workflow = ROOT / ".github" / "workflows" / "semantic-drift.yml"
    return yaml.safe_load(workflow.read_text(encoding="utf-8"))["jobs"]


def test_a_run_checks_either_the_target_or_the_example() -> None:
    found = jobs()
    named = "(inputs.environment || vars.SEMANTIC_DRIFT_ENVIRONMENT)"
    assert found["target"]["if"] == (
        f"github.event_name != 'pull_request' && {named} != ''"
    )
    assert found["example"]["if"] == (
        f"github.event_name == 'pull_request' || {named} == ''"
    )
    # Every run of the example has both checks, with no condition of their own.
    for command in ("scheduled", "replay"):
        [step] = [
            step
            for step in found["example"]["steps"]
            if f"semantic_ops.py {command}" in step.get("run", "")
        ]
        assert "if" not in step
    status = found["status"]
    assert status["needs"] == ["offline", "target", "example"]
    assert status["if"] == "always() && github.event_name != 'pull_request'"
    settings = status["steps"][0]["env"]
    assert settings["TARGET_REQUIRED"] == "${{ vars.SEMANTIC_TARGET_REQUIRED }}"
    assert "vars.SEMANTIC_OPS_TARGET" in settings["TARGET_SETTINGS"]
    assert "vars.SEMANTIC_VERIFIED_CASES" in settings["TARGET_SETTINGS"]


STAGING = {
    "SEMANTIC_DRIFT_ENVIRONMENT": "staging",
    "TARGET_RESULT": "success",
    "EXAMPLE_RESULT": "skipped",
}


@pytest.mark.skipif(os.name == "nt", reason="the workflow's bash runs on Linux")
@pytest.mark.parametrize(
    ("changes", "code", "said"),
    [
        ({}, 0, "EXAMPLE ONLY"),
        ({"TARGET_REQUIRED": "false"}, 0, "EXAMPLE ONLY"),
        ({"EXAMPLE_RESULT": "failure"}, 1, "Example: NOT VERIFIED"),
        ({"EXAMPLE_RESULT": "skipped"}, 1, "Example: NOT VERIFIED"),
        ({"OFFLINE_RESULT": "failure"}, 1, "Model files: NOT VERIFIED"),
        ({"TARGET_REQUIRED": "true"}, 3, "is intended"),
        ({"TARGET_REQUIRED": "True"}, 3, "is intended"),
        ({"TARGET_SETTINGS": "cases.json"}, 3, "is intended"),
        (STAGING, 0, "Production target: no drift. Replay is not part"),
        (STAGING | {"REPLAY_DUE": "true"}, 0, "every verified query replayed"),
        (STAGING | {"TARGET_REQUIRED": "true"}, 0, "Production target: no drift"),
        (STAGING | {"TARGET_RESULT": "failure"}, 1, "Production target: NOT VERIFIED"),
        (STAGING | {"TARGET_RESULT": "skipped"}, 1, "Production target: NOT VERIFIED"),
        (STAGING | {"OFFLINE_RESULT": "cancelled"}, 1, "Model files: NOT VERIFIED"),
    ],
)
def test_the_workflow_says_what_was_verified(
    tmp_path: Path, changes: dict[str, str], code: int, said: str
) -> None:
    [step] = jobs()["status"]["steps"]
    summary = tmp_path / "summary"
    env = {
        "PATH": os.environ["PATH"],
        "GITHUB_STEP_SUMMARY": str(summary),
        "SEMANTIC_DRIFT_ENVIRONMENT": "",
        "OFFLINE_RESULT": "success",
        "TARGET_RESULT": "skipped",
        "EXAMPLE_RESULT": "success",
        "TARGET_REQUIRED": "",
        "TARGET_SETTINGS": "",
        "REPLAY_DUE": "false",
    } | changes
    done = subprocess.run(  # noqa: S603 - the step of the checked-in workflow
        ["bash", "-eo", "pipefail", "-c", step["run"]],  # noqa: S607
        env=env,
        capture_output=True,
        check=False,
    )
    text = summary.read_text(encoding="utf-8")
    assert done.returncode == code
    assert said in text
    # Without an environment, nothing may read as a success of production.
    configured = bool(env["SEMANTIC_DRIFT_ENVIRONMENT"])
    assert ("Production target: NOT CONFIGURED" in text) is not configured
    assert configured or "Production target: no drift" not in text


def test_the_local_example_is_labelled_complete_and_without_secrets() -> None:
    example = jobs()["example"]
    assert "not production" in example["name"]
    assert "environment" not in example
    assert "secrets." not in json.dumps(example)
    env = example["env"]
    loaded = load_models(ROOT / env["SEMANTIC_MODELS_PATH"])
    cases, _ = load_cases(ROOT / env["SEMANTIC_VERIFIED_CASES"])
    covered = {case.arguments["id"] for case in cases.cases if case.expect.rows}
    assert covered == {
        query.id for model in loaded.models.values() for query in model.verified_queries
    }
