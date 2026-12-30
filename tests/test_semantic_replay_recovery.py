"""Only the cases that found a mismatch can clear it, and old files clear nothing."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
from typing import Any

import pytest
from scripts.semantic_ops import FOUND, PASSED
from semantic_pinot import END
from test_semantic_replays import BAD, SCOPE, Site, asked, scale_counts, status

from mcp_pinot.semantic.loader import load_models
from mcp_pinot.semantic.replays import (
    Evidence,
    create_state,
    finish_run,
    key_of,
    locked,
    read_state,
    start_run,
)
from mcp_pinot.semantic.replays import Tested as ReplayResult
from mcp_pinot.semantic.service import Service

NARROW = {"start": "2026-11-01", "end": "2026-11-04"}


@pytest.fixture
def site(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Site:
    return Site(tmp_path, monkeypatch)


def edit_case(site: Site, change: Callable[[dict[str, Any]], None]) -> None:
    content = json.loads(site.cases.read_text(encoding="utf-8"))
    [case] = [item for item in content["cases"] if item["arguments"]["id"] == BAD]
    change(case)
    site.cases.write_text(json.dumps(content), encoding="utf-8")


def narrow(site: Site) -> None:
    """Keep the id and the number of cases, and ask for fewer days."""
    service = site.serve()
    request = asked(BAD).model_dump() | {"time": NARROW}
    answer = service.run_verified_query(type(asked(BAD)).model_validate(request))

    def change(case: dict[str, Any]) -> None:
        case["arguments"]["time"] = NARROW
        case["expect"]["rows"] = answer.content["rows"]

    site.write_cases()
    edit_case(site, change)


def test_another_window_under_the_same_id_clears_nothing(site: Site) -> None:
    assert site.replay("--init-state") == PASSED
    site.write_cases()
    clean = site.cases.read_text(encoding="utf-8")
    # The narrow case is made while nothing is held, so that it can be answered.
    narrow(site)
    narrowed = site.cases.read_text(encoding="utf-8")
    site.cases.write_text(clean, encoding="utf-8")
    site.write_cases(wrong=[BAD])
    assert site.replay() == FOUND

    site.cases.write_text(narrowed, encoding="utf-8")
    assert site.replay() == FOUND
    assert site.report["status"] == "still_held"
    assert status(site.serve(), BAD) == "STALE_MODEL"


@pytest.mark.parametrize("loosened", [False, True])
def test_the_failing_case_clears_only_with_its_contract(
    site: Site, loosened: bool
) -> None:
    site.replay("--init-state")
    site.pinot.tamper = scale_counts
    assert site.replay() == FOUND
    site.pinot.tamper = lambda sql, payload: None

    def change(case: dict[str, Any]) -> None:
        if loosened:
            case["expect"]["tolerance"] = 1000
        else:  # Neither the id nor the words say what is checked.
            case["id"], case["description"] = "renamed", "Other words"

    edit_case(site, change)
    assert site.replay() == (FOUND if loosened else PASSED)
    assert status(site.serve(), BAD) == ("STALE_MODEL" if loosened else "complete")


@pytest.mark.parametrize("slow_first", [False, True])
def test_every_case_that_failed_has_to_match(site: Site, slow_first: bool) -> None:
    [loaded] = load_models(site.models).models.values()
    key = key_of(loaded, BAD)
    one, two = "1" * 64, "2" * 64
    create_state(site.state, SCOPE)

    def finish(run: Any, verdict: Any, *signatures: str) -> str:
        found = ReplayResult(verdict, 2, frozenset(signatures))
        [record] = finish_run(site.state, SCOPE, run, {key: found}).records
        return record.verdict

    slow, fast = start_run(site.state, SCOPE), start_run(site.state, SCOPE)
    runs = [(slow, one), (fast, two)]
    for run, signature in runs if slow_first else reversed(runs):
        finish(run, "mismatched", signature)
    [record] = read_state(site.state).records
    assert (record.unresolved, record.run) == ([one, two], fast.number)
    for only in (one, two):
        assert finish(start_run(site.state, SCOPE), "matched", only) == "mismatched"
    assert finish(start_run(site.state, SCOPE), "matched", one, two) == "matched"
    assert read_state(site.state).records[0].unresolved == []


@pytest.mark.parametrize("slow_first", [False, True])
def test_a_newer_match_of_another_case_hides_no_mismatch(
    site: Site, slow_first: bool
) -> None:
    [loaded] = load_models(site.models).models.values()
    key = key_of(loaded, BAD)
    a, b, c = "a" * 64, "b" * 64, "c" * 64
    create_state(site.state, SCOPE)

    def finish(run: Any, verdict: Any, *signatures: str) -> None:
        found = ReplayResult(verdict, 1, frozenset(signatures))
        finish_run(site.state, SCOPE, run, {key: found})

    running = site.serve()
    slow, other, fast = (start_run(site.state, SCOPE) for _ in range(3))
    if slow_first:
        finish(slow, "mismatched", a)
        assert status(running, BAD) == "STALE_MODEL"
    finish(fast, "matched", b)
    passed = site.state.read_bytes()
    if not slow_first:
        assert status(running, BAD) == "complete"
        finish(slow, "mismatched", a)
    # A second slow run adds its own case, but not the one that the newer run matched.
    # A newer run that could not clear the mismatch is not kept, so then both count.
    finish(other, "mismatched", b, c)
    [record] = read_state(site.state).records
    wrong = [a, b, c] if slow_first else [a, c]
    assert record.unresolved == wrong
    for service in (running, site.serve()):
        assert status(service, BAD) == "STALE_MODEL"
    site.state.write_bytes(passed)
    assert status(running, BAD) == "STALE_MODEL"

    finish(start_run(site.state, SCOPE), "matched", *wrong)
    for service in (running, site.serve()):
        assert status(service, BAD) == "complete"


def test_a_newer_match_of_the_same_case_outweighs_a_slow_mismatch(site: Site) -> None:
    [loaded] = load_models(site.models).models.values()
    key = key_of(loaded, BAD)
    a, b = "a" * 64, "b" * 64
    create_state(site.state, SCOPE)
    slow, fast = start_run(site.state, SCOPE), start_run(site.state, SCOPE)
    for run, verdict, signatures in (
        (fast, "matched", {a, b}),
        (slow, "mismatched", {a}),
    ):
        found = ReplayResult(verdict, 2, frozenset(signatures))
        finish_run(site.state, SCOPE, run, {key: found})
    assert status(site.serve(), BAD) == "complete"


def test_an_older_file_put_back_changes_nothing(site: Site) -> None:
    site.replay("--init-state")
    site.pinot.tamper = scale_counts
    site.replay()
    wrong = site.state.read_bytes()
    service = site.serve()
    site.pinot.tamper = lambda sql, payload: None
    site.replay()
    right = site.state.read_bytes()
    assert status(service, BAD) == "complete"

    site.state.write_bytes(wrong)
    assert status(service, BAD) == "complete"
    site.state.write_bytes(right)

    # Nor does it lower the run that a later mismatch has to be newer than.
    site.pinot.tamper = scale_counts
    site.replay()
    assert status(service, BAD) == "STALE_MODEL"
    site.state.write_bytes(right)
    assert status(service, BAD) == "STALE_MODEL"


def test_an_old_file_releases_no_other_build(site: Site) -> None:
    create_state(site.state, SCOPE)
    [loaded] = load_models(site.models).models.values()

    def finish(version: str, verdict: Any) -> None:
        run = start_run(site.state, SCOPE)
        key = (loaded.id, version, loaded.hash, BAD)
        finish_run(site.state, SCOPE, run, {key: ReplayResult(verdict, 1)})

    finish(loaded.version, "matched")
    old = site.state.read_bytes()
    finish("0.9.0", "mismatched")
    newer = json.loads(site.state.read_text(encoding="utf-8"))
    newer["records"] = [r for r in newer["records"] if r["version"] == "0.9.0"]
    site.state.write_text(json.dumps(newer), encoding="utf-8")
    service = site.serve()
    assert status(service, BAD) == "STALE_MODEL"
    site.state.write_bytes(old)
    assert status(service, BAD) == "STALE_MODEL"


def test_a_writer_that_would_not_wait_is_told_of_another(tmp_path: Path) -> None:
    file = tmp_path / "state.json"
    with locked(file):
        for _ in range(2):  # A writer that was turned away leaves the lock as it was.
            with pytest.raises(BlockingIOError), locked(file, wait=False):
                pass
    with locked(file, wait=False):
        pass


@pytest.mark.parametrize("slow_first", [False, True])
def test_fewer_cases_cannot_clear_a_late_mismatch(site: Site, slow_first: bool) -> None:
    [model] = load_models(site.models).models.values()
    key = key_of(model, BAD)
    a, b = "a" * 64, "b" * 64
    create_state(site.state, SCOPE)
    running = site.serve()
    slow, fast = start_run(site.state, SCOPE), start_run(site.state, SCOPE)
    runs = [
        (slow, ReplayResult("mismatched", 2, frozenset({a}))),
        (fast, ReplayResult("matched", 1, frozenset({a}))),
    ]
    for run, result in runs if slow_first else reversed(runs):
        finish_run(site.state, SCOPE, run, {key: result})
        status(running, BAD)
    for service in (running, site.serve()):
        assert status(service, BAD) == "STALE_MODEL"
    [record] = read_state(site.state).records
    assert (record.cases, record.unresolved) == (2, [a])

    for signatures, expected in (({b}, "STALE_MODEL"), ({a, b}, "complete")):
        later = start_run(site.state, SCOPE)
        result = ReplayResult("matched", 2, frozenset(signatures))
        finish_run(site.state, SCOPE, later, {key: result})
        assert status(running, BAD) == expected


def test_with_a_maximum_age_only_a_recent_match_answers(site: Site) -> None:
    create_state(site.state, SCOPE)
    skew = [timedelta()]
    evidence = Evidence(
        site.state,
        SCOPE,
        look_seconds=0,
        max_age=timedelta(hours=36),
        clock=lambda: datetime.now(UTC) + skew[0],
    )
    service = Service(
        load_models(site.models), site.pinot, lambda: END, replays=evidence
    )
    # A build that no replay has checked doesn't answer until one matches it.
    assert status(service, BAD) == "STALE_MODEL"
    assert site.replay() == PASSED
    assert status(service, BAD) == "complete"

    skew[0] = -timedelta(hours=1)
    assert status(service, BAD) == "STALE_MODEL"
    skew[0] = timedelta()
    # Storage that breaks changes nothing at first, but the evidence still ages.
    site.state.write_text("{", encoding="utf-8")
    assert status(service, BAD) == "complete"
    skew[0] = timedelta(hours=37)
    assert status(service, BAD) == "STALE_MODEL"
    site.state.unlink()
    assert status(service, BAD) == "STALE_MODEL"
