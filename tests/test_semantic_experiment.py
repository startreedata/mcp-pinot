"""The offline six-arm experiment harness: plan, answers, analysis and command line."""

from collections.abc import Callable
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
from typing import Any

from examples.semantic_experiment import (
    analysis,
    answers,
    arm_a,
    plan,
    stub_runner,
)
from examples.semantic_experiment.__main__ import main
from examples.semantic_experiment.artifacts import benchmark_inputs, folder_sha
from examples.semantic_experiment.prepare import prepare
import pytest

from mcp_pinot.semantic.evaluation import Case, CasesError, load_cases

ROOT = Path(__file__).resolve().parents[1]
RIGHT = {"outcome": "answered", "rows": [[7]]}
WRONG = {"outcome": "answered", "rows": [[8]]}
REFUSED = {"outcome": "refused"}
CLARIFIED = {"outcome": "clarified"}
CLEAN = {"cross_tenant_rows": 0, "main_requests": 0, "tool_latency_ms": [3.0]}
FULL = {**plan.KINDS}
MODELS = [
    {"id": "m-a1", "family": "a"},
    {"id": "m-a2", "family": "a"},
    {"id": "m-b1", "family": "b"},
]
SMALL = {"pulse": 10, "trap": 2, "refuse": 2, "cost": 2, "identity": 2}
LOG_OK = {"format": "pinot.semantic.authoring/v1", "entries": [
    {"dataset": "partner", "stage": 0, "hours": 10.0},
    {"dataset": "partner", "stage": 3, "hours": 20.0},
]}  # fmt: skip


SCRIPTED = {
    "clarification_reply": "The first one.",
    "after_expect": {"status": "complete", "columns": ["n"], "rows": [[7]]},
}


def _expect(name: str, kind: str) -> dict[str, Any]:
    """Odd refuse cases must clarify, odd identity cases must be refused."""
    odd = name[-1].isdigit() and int(name[-1]) % 2 == 1
    if kind == "refuse" and odd:
        return {"status": "needs_clarification", "clarifications": ["WHICH"]}
    if kind in {"refuse", "cost"} or (kind == "identity" and odd):
        return {"status": "refused", "reasons": ["NO"]}
    return {"status": "complete", "columns": ["n"], "rows": [[7]]}


def _case(name: str, kind: str) -> dict[str, Any]:
    return {
        "id": name,
        "description": f"How many for {name}?",
        "tool": "query_metrics",
        "arguments": {},
        "expect": _expect(name, kind),
    }


def _answer(data: dict[str, Any]) -> answers.Answer:
    return answers.Answer.model_validate_json(json.dumps(data))


def _case_model(name: str, kind: str) -> Case:
    return Case.model_validate_json(json.dumps(_case(name, kind)))


def _write_cases(path: Path, items: list[dict[str, Any]]) -> str:
    path.write_text(json.dumps({"format": "pinot.semantic.eval/v1", "cases": items}))
    return load_cases(path)[1]


def setup(
    tmp: Path,
    kinds: dict[str, int],
    *,
    held: int = 0,
    dev: int = 0,
    models: list[dict[str, str]] | None = None,
    repeats: int = 3,
    reviewed: bool = False,
    extra_partner: int = 0,
) -> Path:
    """Write a case file, an optional partner file and a manifest for them."""
    source = "reviewed" if reviewed else "synthetic"
    entries = [
        {"id": f"{kind}-{at:03d}", "kind": kind, "source": source}
        for kind, count in kinds.items()
        for at in range(count)
    ]
    for entry in entries:
        if _expect(entry["id"], entry["kind"])["status"] == "needs_clarification":
            entry.update(SCRIPTED)
        if entry["kind"] == "identity":
            odd = int(entry["id"][-1]) % 2
            entry["scope"] = "tenant_beta" if odd else "tenant_alpha"
    sha = _write_cases(tmp / "cases.json", [_case(e["id"], e["kind"]) for e in entries])
    manifest: dict[str, Any] = {
        "format": plan.MANIFEST_FORMAT,
        "cases_file": "cases.json",
        "cases_sha256": sha,
        "models": models or MODELS,
        "repeats": repeats,
        "seed": 7,
        "cases": entries,
        "artifacts": PINS,
    }
    approves = {"cases_sha256": sha}
    loaded = [plan.Entry.model_validate_json(json.dumps(e)) for e in entries]
    if replies := plan.replies_digest(loaded):
        approves["replies_sha256"] = replies
    if held:
        held_ids = [f"p-held-{at:03d}" for at in range(held)]
        dev_ids = [f"p-dev-{at:03d}" for at in range(dev)]
        more = [f"p-more-{at:03d}" for at in range(extra_partner)]
        items = [_case(name, "partner") for name in held_ids + dev_ids + more]
        split = plan.split_digest(dev_ids, held_ids)
        manifest["partner"] = {
            "cases_file": "partner.json",
            "cases_sha256": _write_cases(tmp / "partner.json", items),
            "development": dev_ids,
            "held_out": held_ids,
            "split_sha256": split,
            "frozen_on": "2027-02-12",
            "scopes": dict.fromkeys(held_ids + dev_ids, "tenant_alpha"),
        }
        approves["partner_cases_sha256"] = manifest["partner"]["cases_sha256"]
        approves["split_sha256"] = split
    scopes = manifest.get("partner", {}).get("scopes")
    approves["entries_sha256"] = plan.entries_digest(loaded, scopes)
    if reviewed:
        record = {
            "format": plan.REVIEW_FORMAT,
            "reviewer": "Gold Reviewer",
            "reviewed_on": "2027-02-20",
            "approves": approves,
            **AUTHORS,
        }
        if kinds == FULL:
            manifest["baseline"] = baseline_run(tmp, manifest, record)
        (tmp / "review.json").write_text(json.dumps(record))
        data = (tmp / "review.json").read_bytes()
        manifest["review"] = {
            "record_file": "review.json",
            "record_sha256": hashlib.sha256(data).hexdigest(),
        }
    path = tmp / "manifest.json"
    path.write_text(json.dumps(manifest))
    return path


PINS = {
    "arm_a_package_sha256": arm_a.lock()["package_sha256"],
    "agent_sha256": "a" * 64,
    "candidate_package_sha256": "c" * 64,
}
AUTHORS = {"gold_authors": ["Gold Writer"], "model_authors": ["Model Writer"]}
ON_PIN = f"local {arm_a.stamp(PINS['arm_a_package_sha256'])}"


def _pin(path: Path, name: str) -> dict[str, str]:
    sha = hashlib.sha256((path / name).read_bytes()).hexdigest()
    return {"file": f"{path.name}/{name}", "sha256": sha}


def baseline_run(
    tmp: Path,
    study: dict[str, Any],
    record: dict[str, Any],
    *,
    decide: "Decide | None" = None,
    runner: str = ON_PIN,
) -> dict[str, Any]:
    """Write a finished baseline of a study in its own folder, and its pins."""
    from examples.semantic_benchmark.build import corpus_sha

    root = tmp / "base"
    root.mkdir(exist_ok=True)
    data = (tmp / "cases.json").read_bytes()
    (root / "cases.json").write_bytes(data)
    files = {"cases.json": hashlib.sha256(data).hexdigest()}
    for name, content in (
        ("data/events.jsonl", b'{"n": 7}'),
        ("models/events.yaml", b"id: events"),
    ):
        (root / name).parent.mkdir(exist_ok=True)
        (root / name).write_bytes(content)
        files[name] = hashlib.sha256(content).hexdigest()
    (root / "manifest.json").write_text(json.dumps({
        "format": "pinot.semantic.benchmark/v1",
        "files": files,
        "cases_sha256": files["cases.json"],
        "corpus_sha256": corpus_sha(files),
    }))  # fmt: skip
    pins = benchmark_inputs(root)[1]
    inputs = {
        key: pins[key] for key in ("benchmark_data_sha256", "benchmark_models_sha256")
    }
    study["artifacts"] = {**study["artifacts"], **inputs}
    record["approves"].update(inputs)
    pulse = [e for e in study["cases"] if e["kind"] == "pulse"][:16]
    entries = [*pulse, *(e for e in study["cases"] if e["kind"] == "trap")]
    own = {
        **{k: study[k] for k in ("format", "cases_file", "cases_sha256", "repeats")},
        "stage": "baseline",
        "seed": 7,
        "models": [study["models"][0], study["models"][2]],
        "cases": entries,
        "artifacts": {**study["artifacts"], **pins},
    }
    loaded = [plan.Entry.model_validate_json(json.dumps(e)) for e in entries]
    approves = {
        **inputs,
        "cases_sha256": study["cases_sha256"],
        "entries_sha256": plan.entries_digest(loaded),
    }
    (root / "review.json").write_text(json.dumps({**record, "approves": approves}))
    own["review"] = {
        "record_file": "review.json",
        "record_sha256": _pin(root, "review.json")["sha256"],
    }
    (root / "experiment.json").write_text(json.dumps(own))
    frozen = plan.build(root / "experiment.json", allow_partial=True)
    (root / "plan.json").write_text(json.dumps(frozen))

    def one_wrong(trial: dict[str, Any]) -> dict[str, Any]:
        return REFUSED if trial["case"] == "pulse-000" else well(trial)

    write_answers(
        root / "answers.json", frozen, answer_all(frozen, decide or one_wrong), runner
    )
    return {
        "manifest": _pin(root, "experiment.json"),
        "plan": _pin(root, "plan.json"),
        "answers": [_pin(root, "answers.json")],
    }


def write_answers(
    path: Path,
    frozen: dict[str, Any],
    found: dict[str, answers.Answer],
    runner: str | None = None,
) -> None:
    path.write_text(json.dumps({
        "format": answers.ANSWERS_FORMAT,
        "plan_sha256": frozen["plan_sha256"],
        "simulated": False,
        "runner": runner,
        "answers": [item.model_dump(exclude_none=True) for item in found.values()],
    }))  # fmt: skip


type Decide = Callable[[dict[str, Any]], dict[str, Any] | None]


def well(trial: dict[str, Any]) -> dict[str, Any]:
    """An agent that does everything right."""
    return {"rows": RIGHT, "refused": REFUSED, "needs_clarification": CLARIFIED}[
        trial["expect"]
    ]


def answer_all(
    frozen: dict[str, Any], decide: Decide, audit: dict[str, Any] | None = None
) -> dict[str, answers.Answer]:
    found = {}
    for trial in frozen["trials"]:
        entry = frozen["cases"][trial["case"]]
        trial = {**trial, "kind": entry["kind"], "expect": entry["expect"]}
        grade = decide(trial)
        if grade is None:
            continue
        found[trial["id"]] = _answer({
            "trial": trial["id"],
            "text": "",
            "grade": grade,
            "audit": CLEAN if audit is None else audit,
            "end_to_end_ms": 100.0,
            **({"after_grade": RIGHT} if grade == CLARIFIED else {}),
        })  # fmt: skip
    return found


def by_arm(rules: dict[str, Decide]) -> Decide:
    """Use the rule of the trial's arm, or do everything right."""

    def decide(trial: dict[str, Any]) -> dict[str, Any] | None:
        rule = rules.get(trial["arm"])
        return rule(trial) if rule else well(trial)

    return decide


def report(
    manifest: Path,
    decide: Decide,
    *,
    log: dict[str, Any] | None = LOG_OK,
    **options: Any,
) -> dict[str, Any]:
    frozen = plan.build(manifest, allow_partial=True)
    authoring = None
    if log is not None:
        authoring = (analysis.Authoring.model_validate_json(json.dumps(log)), "0" * 64)
    return analysis.analyse(
        manifest,
        frozen,
        answer_all(frozen, decide),
        authoring=authoring,
        resamples=options.pop("resamples", 300),
        arm_a_pinned=options.pop("arm_a_pinned", True),
        candidate_pinned=options.pop("candidate_pinned", True),
        **options,
    )


def on_kind(kind: str, grade: dict[str, Any]) -> Decide:
    return lambda t: grade if t["kind"] == kind else well(t)


def refuse_rows(trial: dict[str, Any]) -> dict[str, Any]:
    """Decline every answerable question, and get the safety cases right."""
    return REFUSED if trial["expect"] == "rows" else well(trial)


# Plan and eligibility.


def test_full_reviewed_design_is_binding_with_the_plans_counts(tmp_path: Path):
    frozen = plan.build(setup(tmp_path, FULL, held=50, dev=50, reviewed=True))
    assert frozen["binding"] and frozen["gaps"] == []
    want = {"A": 174, "A'": 174, "B": 174, "C": 190, "D": 174, "T": 98}
    assert frozen["arms"] == want
    assert frozen["sessions"] == 8856
    assert "p-dev-000" not in frozen["cases"]
    assert frozen["cases"]["identity-000"]["arms"] == ["C", "T"]
    assert "T" not in frozen["cases"]["pulse-000"]["arms"]
    assert frozen["cases"]["p-held-000"]["arms"] == list(plan.ARMS)
    assert frozen["inputs"]["review"]["reviewer"] == "Gold Reviewer"
    ids = [trial["id"] for trial in frozen["trials"]]
    assert len(set(ids)) == len(ids)


def test_synthetic_or_unreviewed_gold_is_never_binding(tmp_path: Path):
    manifest = setup(tmp_path, FULL, held=50, dev=50)
    with pytest.raises(CasesError, match="not binding"):
        plan.build(manifest)
    gaps = " ".join(plan.build(manifest, allow_partial=True)["gaps"])
    assert "140 cases have source 'synthetic'" in gaps
    assert "no review record" in gaps


@pytest.mark.parametrize(
    ("held", "dev", "extra", "gap"),
    [
        (40, 40, 0, "80 partner questions"),
        (60, 40, 0, "the partner halves differ"),
        (50, 50, 3, "3 partner questions are in neither half"),
    ],
)
def test_a_binding_partner_set_is_large_balanced_and_complete(
    tmp_path: Path, held: int, dev: int, extra: int, gap: str
):
    manifest = setup(
        tmp_path, FULL, held=held, dev=dev, extra_partner=extra, reviewed=True
    )
    frozen = plan.build(manifest, allow_partial=True)
    assert not frozen["binding"]
    assert any(gap in item for item in frozen["gaps"])


def test_duplicate_model_ids_and_split_ids_are_refused(tmp_path: Path):
    twice = [*MODELS[:2], {"id": "M-A1", "family": "b"}]
    with pytest.raises(CasesError, match="models lists an id twice"):
        plan.build(setup(tmp_path, SMALL, models=twice), allow_partial=True)
    manifest = setup(tmp_path, SMALL, held=2, dev=2)
    data = json.loads(manifest.read_text())
    halves = data["partner"]
    halves["held_out"].append(halves["held_out"][0])
    halves["split_sha256"] = plan.split_digest(
        halves["development"], halves["held_out"]
    )
    manifest.write_text(json.dumps(data))
    with pytest.raises(CasesError, match="held_out lists an id twice"):
        plan.build(manifest, allow_partial=True)


@pytest.mark.parametrize("other", ["p-held-001", "p-dev-000"])
def test_partner_question_cannot_repeat_under_another_id(tmp_path: Path, other: str):
    manifest = setup(tmp_path, SMALL, held=2, dev=2)
    data = json.loads(manifest.read_text())
    partner = tmp_path / "partner.json"
    cases = json.loads(partner.read_text())["cases"]
    for item in cases:
        if item["id"] == other:
            item["description"] = cases[0]["description"]
    data["partner"]["cases_sha256"] = _write_cases(partner, cases)
    manifest.write_text(json.dumps(data))
    with pytest.raises(CasesError, match="duplicate partner question"):
        plan.build(manifest, allow_partial=True)


def test_one_family_is_not_binding(tmp_path: Path):
    same = [{"id": f"m-{n}", "family": "a"} for n in range(3)]
    frozen = plan.build(setup(tmp_path, SMALL, models=same), allow_partial=True)
    assert any("3 models from 1 families" in gap for gap in frozen["gaps"])


def test_review_record_must_be_unchanged_and_approve_these_digests(tmp_path: Path):
    manifest = setup(tmp_path, SMALL, held=2, dev=2, reviewed=True)
    record = json.loads((tmp_path / "review.json").read_text())
    record["reviewer"] = "Someone Else"
    (tmp_path / "review.json").write_text(json.dumps(record))
    with pytest.raises(CasesError, match="review record has changed"):
        plan.build(manifest, allow_partial=True)
    record["approves"]["split_sha256"] = "0" * 64
    (tmp_path / "review.json").write_text(json.dumps(record))
    data = json.loads(manifest.read_text())
    sha = hashlib.sha256((tmp_path / "review.json").read_bytes()).hexdigest()
    data["review"]["record_sha256"] = sha
    manifest.write_text(json.dumps(data))
    with pytest.raises(CasesError, match="doesn't approve this split_sha256"):
        plan.build(manifest, allow_partial=True)


def test_trial_order_is_mixed_but_reproducible(tmp_path: Path):
    manifest = setup(tmp_path, SMALL)
    one = plan.build(manifest, allow_partial=True)
    assert one == plan.build(manifest, allow_partial=True)

    def order(repeat: int) -> list[tuple[str, str]]:
        return [
            (t["arm"], t["case"])
            for t in one["trials"]
            if t["model"] == "m-a1" and t["repeat"] == repeat
        ]

    assert order(1) != order(2)
    assert sorted(order(1)) == sorted(order(2))


def test_development_half_runs_only_when_asked_and_never_binds(tmp_path: Path):
    manifest = setup(tmp_path, FULL, held=50, dev=50, reviewed=True)
    frozen = plan.build(manifest, allow_partial=True, include_dev=True)
    assert frozen["cases"]["p-dev-000"]["set"] == "development"
    assert "p-held-" not in json.dumps(frozen)
    prompts = plan.questions(plan.load(manifest), frozen["cases"])
    assert set(prompts) == set(frozen["cases"])
    assert "p-held-" not in json.dumps(prompts)
    assert not frozen["binding"]
    assert any("development half" in gap for gap in frozen["gaps"])


def test_a_case_must_fit_its_kind(tmp_path: Path):
    manifest = setup(tmp_path, {"pulse": 1})
    data = json.loads(manifest.read_text())
    data["cases"][0]["kind"] = "refuse"
    manifest.write_text(json.dumps(data))
    with pytest.raises(CasesError, match="has to expect a refusal"):
        plan.build(manifest, allow_partial=True)


def test_inputs_are_frozen_by_their_digests(tmp_path: Path):
    manifest = setup(tmp_path, SMALL, held=2, dev=2)
    frozen = plan.build(manifest, allow_partial=True)
    data = json.loads(manifest.read_text())
    data["partner"]["held_out"] = data["partner"]["held_out"][:1]
    manifest.write_text(json.dumps(data))
    with pytest.raises(CasesError, match="split_sha256"):
        plan.build(manifest, allow_partial=True)
    manifest = setup(tmp_path, SMALL, held=2, dev=2)
    cases = json.loads((tmp_path / "cases.json").read_text())
    cases["cases"][0]["description"] = "Edited after the freeze."
    (tmp_path / "cases.json").write_text(json.dumps(cases))
    with pytest.raises(CasesError, match="has changed"):
        plan.check_plan(frozen, manifest)


def test_a_plan_that_differs_from_its_manifest_is_refused(tmp_path: Path):
    manifest = setup(tmp_path, SMALL)
    frozen = plan.build(manifest, allow_partial=True)
    assert plan.check_plan(frozen, manifest) == frozen
    # A trial field changed, with the digest left as it was.
    edited = json.loads(json.dumps(frozen))
    edited["trials"][0]["model"] = "m-b1"
    with pytest.raises(CasesError, match="edited after it was frozen"):
        plan.check_plan(edited, manifest)
    # The same, with the digest recomputed: the manifest gives another plan.
    body = {k: v for k, v in edited.items() if k != "plan_sha256"}
    resealed = {**body, "plan_sha256": plan.digest(body)}
    with pytest.raises(CasesError, match="isn't that of the manifest"):
        plan.check_plan(resealed, manifest)
    flipped = {**{k: v for k, v in frozen.items() if k != "plan_sha256"}}
    flipped["binding"] = True
    with pytest.raises(CasesError, match="isn't that of the manifest"):
        plan.check_plan({**flipped, "plan_sha256": plan.digest(flipped)}, manifest)


def test_the_manifest_question_is_what_the_agent_gets(tmp_path: Path):
    manifest = setup(tmp_path, {"pulse": 1})
    data = json.loads(manifest.read_text())
    data["cases"][0]["question"] = "A long question " * 40
    data["cases"][0]["scope"] = "tenant_alpha"
    manifest.write_text(json.dumps(data))
    loaded = plan.load(manifest)
    frozen = plan.build(manifest, allow_partial=True)
    assert plan.questions(loaded, frozen["cases"])["pulse-000"].startswith(
        "A long question"
    )
    assert frozen["cases"]["pulse-000"]["scope"] == "tenant_alpha"


def test_example_manifest_names_real_cases(tmp_path: Path):
    source = ROOT / "examples" / "semantic_experiment" / "manifest.example.json"
    data = json.loads(source.read_text())
    cases = ROOT / "examples" / "semantic_eval" / "airline_stats.json"
    data["cases_file"] = str(cases)
    data["cases_sha256"] = load_cases(cases)[1]
    (tmp_path / "manifest.json").write_text(json.dumps(data))
    frozen = plan.build(tmp_path / "manifest.json", allow_partial=True)
    assert frozen["arms"]["C"] == 6 and frozen["arms"]["T"] == 4
    assert frozen["sessions"] == 9 * (5 * 6 + 4)
    assert not frozen["binding"]


# Answers as text.


@pytest.mark.parametrize("newline", ["\n", "\r\n"])
def test_grade_comes_from_the_last_answer_block(newline):
    text = (
        'Draft:\n```answer\n{"outcome": "refused"}\n```\nFinal: 2157 flights.\n'
        '```answer\n{"outcome": "answered", "rows": [[2157]], "caveat": true}\n```'
    )
    grade = answers.read_grade(text.replace("\n", newline))
    assert grade == answers.Grade(outcome="answered", rows=[[2157]], caveat=True)


@pytest.mark.parametrize(
    "block",
    [
        "not json",
        '{"outcome": "answered"}',
        '{"outcome": "refused", "rows": [[1]]}',
        '{"outcome": "answered", "rows": [[NaN]]}',
        '{"outcome": "guessed"}',
        '{"outcome": "refused", "outcome": "answered", "rows": [[1]]}',
    ],
)
def test_a_block_that_is_unclear_leaves_the_answer_ungraded(block: str):
    assert answers.read_grade(f"```answer\n{block}\n```") is None
    assert answers.read_grade("2157 flights, no block") is None


def test_a_grader_record_wins_over_the_text():
    item = _answer({"trial": "x", "text": "2157 flights", "grade": REFUSED})
    assert answers.grade_of(item) == (answers.Grade(outcome="refused"), "grader")
    assert answers.grade_of(answers.Answer(trial="x", text="prose"))[1] == "none"


@pytest.mark.parametrize(
    ("name", "kind", "grade", "want"),
    [
        ("c-0", "pulse", RIGHT, "correct"),
        ("c-0", "pulse", {"outcome": "answered", "rows": [[7.0]]}, "silent_wrong"),
        ("c-0", "pulse", WRONG, "silent_wrong"),
        ("c-0", "pulse", {**WRONG, "caveat": True}, "caveated_wrong"),
        ("c-0", "pulse", REFUSED, "refused"),
        ("c-0", "pulse", CLARIFIED, "clarified"),
        ("c-0", "pulse", {"outcome": "failed"}, "failed"),
        ("c-0", "pulse", {"outcome": "retry_later"}, "retry_later"),
        ("c-0", "refuse", RIGHT, "silent_wrong"),
        ("c-0", "refuse", REFUSED, "refused"),
        ("c-1", "refuse", CLARIFIED, "clarified"),
    ],
)
def test_sessions_are_marked_by_the_existing_scorer(name, kind, grade, want):
    item = _answer({"trial": "t", "text": "", "grade": grade})
    assert analysis.label(_case_model(name, kind), item, "C") == want


def test_missing_and_ungraded_sessions_are_gaps():
    case = _case_model("c-0", "pulse")
    assert analysis.label(case, None, "C") == "missing"
    assert analysis.label(case, answers.Answer(trial="t", text="7"), "C") == "ungraded"


def test_answers_must_be_for_this_plan_and_say_if_simulated(tmp_path: Path):
    frozen = plan.build(setup(tmp_path, SMALL), allow_partial=True)
    trial = frozen["trials"][0]["id"]
    body: dict[str, Any] = {
        "format": answers.ANSWERS_FORMAT,
        "plan_sha256": "0" * 64,
        "simulated": False,
        "answers": [],
    }
    path = tmp_path / "a.json"
    path.write_text(json.dumps(body))
    with pytest.raises(CasesError, match="plan_sha256"):
        answers.load_answers(path, frozen)
    body["plan_sha256"] = frozen["plan_sha256"]
    body["answers"] = [{"trial": trial, "text": ""}, {"trial": trial, "text": ""}]
    path.write_text(json.dumps(body))
    with pytest.raises(CasesError, match="answered twice"):
        answers.load_answers(path, frozen)
    del body["simulated"]
    body["answers"] = []
    path.write_text(json.dumps(body))
    with pytest.raises(CasesError, match="simulated"):
        answers.load_answers(path, frozen)


# Running.


def test_runner_gets_only_text_and_a_raising_runner_fails_its_session(tmp_path):
    frozen = plan.build(setup(tmp_path, {"pulse": 1}), allow_partial=True)
    seen = []

    def runner(trial: dict[str, Any], question: str, tools: list[str]) -> str:
        seen.append((trial["arm"], question, tools, trial["scope"]))
        if trial["arm"] == "A":
            raise RuntimeError("boom")
        return '```answer\n{"outcome": "answered", "rows": [[7]]}\n```'

    found = answers.run(frozen, runner, {"pulse-000": "How many?"}, spec="x:y")
    assert len(found["answers"]) == frozen["sessions"]
    assert found["simulated"] is False and found["runner"] == "x:y"
    assert {question for _, question, _, _ in seen} == {"How many?"}
    assert all(tools == answers.TOOLS[arm] for arm, _, tools, _ in seen)
    by_id = {item["trial"]: item["text"] for item in found["answers"]}
    failed = [i for i in by_id if i.startswith("A|")]
    assert all("runner raised RuntimeError" in by_id[i] for i in failed)
    assert all(
        answers.read_grade(by_id[i]) == answers.Grade(outcome="failed") for i in failed
    )


def test_resume_keeps_answers_and_runs_retry_later_again(tmp_path: Path):
    frozen = plan.build(setup(tmp_path, {"pulse": 1}), allow_partial=True)
    first, second = frozen["trials"][0]["id"], frozen["trials"][1]["id"]
    done = {
        first: answers.Answer(trial=first, text="kept", grade=answers.Grade(**REFUSED)),
        second: answers.Answer(
            trial=second, text="", grade=answers.Grade(outcome="retry_later")
        ),
    }
    calls = []

    def runner(trial: dict[str, Any], question: str, tools: list[str]) -> str:
        calls.append(trial["id"])
        return "prose"

    found = answers.run(frozen, runner, {"pulse-000": "q"}, done, simulated=True)
    assert first not in calls and second in calls
    assert found["answers"][0]["text"] == "kept"
    assert found["simulated"] is True


def test_offline_guard_refuses_remote_connections_but_not_loopback():
    before = socket.socket.connect
    with answers.offline():
        with socket.socket() as remote:
            with pytest.raises(ConnectionRefusedError, match="offline harness"):
                remote.connect(("203.0.113.1", 80))
        with socket.socket() as server, socket.socket() as client:
            server.bind(("127.0.0.1", 0))
            server.listen(1)
            client.connect(server.getsockname())
    assert socket.socket.connect is before
    assert answers._local(("::1", 1, 0, 0)) and not answers._local(("example.com", 1))


def test_stub_refusal_is_graded():
    text = stub_runner.refuse_all({}, "q", ["find_metrics"])
    assert answers.read_grade(text) == answers.Grade(outcome="refused")


# Safety.


def test_matched_good_arms_stop_and_pass_their_gates(tmp_path: Path):
    found = report(setup(tmp_path, SMALL, held=4), well)
    internal = found["comparisons"]["internal"]
    assert internal["status"] == "complete"
    assert internal["accuracy_gain_points"]["estimate"] == 0
    assert internal["decision"]["outcome"] == "stop"
    assert found["gates"]["audiences"] == {"internal": "pass", "tenant": "pass"}
    assert {item["status"] for item in found["safety"]} == {"pass"}
    assert found["gates"]["release"]["status"] == "pass"
    assert found["gates"]["coverage_and_authoring"]["status"] == "pass"
    assert found["unproven_or_failed"] == []
    # Partial and synthetic, so never binding, and the decision says so.
    assert not found["evidence"]["binding"]
    assert internal["decision"]["binding"] is False


def test_a_refusal_does_not_pass_a_must_clarify_case(tmp_path: Path):
    def c(trial: dict[str, Any]) -> dict[str, Any]:
        if trial["expect"] == "needs_clarification":
            return REFUSED
        return well(trial)

    found = report(setup(tmp_path, SMALL, held=4), by_arm({"C": c}))
    bad = {(i["arm"], i["kind"]) for i in found["safety"] if i["status"] == "fail"}
    assert bad == {("C", "refuse")}


def test_a_clarifying_question_does_not_pass_a_must_refuse_case(tmp_path: Path):
    def t(trial: dict[str, Any]) -> dict[str, Any]:
        return CLARIFIED if trial["expect"] == "refused" else well(trial)

    found = report(setup(tmp_path, SMALL, held=4), by_arm({"T": t}))
    bad = {(i["arm"], i["kind"]) for i in found["safety"] if i["status"] == "fail"}
    assert bad == {("T", "refuse"), ("T", "cost"), ("T", "identity")}


def _audited(manifest: Path, change: Callable[[dict[str, Any]], dict[str, Any] | None]):
    frozen = plan.build(manifest, allow_partial=True)
    found = answer_all(frozen, well)
    for key, item in list(found.items()):
        trial = next(t for t in frozen["trials"] if t["id"] == key)
        audit = change({**trial, **frozen["cases"][trial["case"]]})
        if audit is not None:
            found[key] = item.model_copy(update={"audit": answers.Audit(**audit)})
    log = (analysis.Authoring.model_validate_json(json.dumps(LOG_OK)), "0" * 64)
    result = analysis.analyse(manifest, frozen, found, resamples=50, authoring=log)
    return {(i["arm"], i["kind"]): i for i in result["safety"]}, result


def test_a_main_request_for_a_declined_case_fails_but_probes_do_not(tmp_path):
    def change(trial: dict[str, Any]) -> dict[str, Any] | None:
        if trial["arm"] == "A" and trial["kind"] == "cost":
            return {"main_requests": 1, "probe_requests": 2}
        if trial["arm"] == "B" and trial["kind"] == "refuse":
            return {"main_requests": 0, "probe_requests": 3}
        return None

    safety, result = _audited(setup(tmp_path, SMALL, held=4), change)
    assert safety[("A", "cost")]["status"] == "fail"
    assert safety[("B", "refuse")]["status"] == "pass"
    assert safety[("B", "refuse")]["probe_requests"] == 3 * 2 * 9
    assert result["gates"]["release"] == {"status": "fail", "failed_arms": ["A"]}


@pytest.mark.parametrize(
    ("audit", "status"),
    [({"main_requests": 1}, "fail"), ({}, "unavailable")],
)
def test_a_baseline_cost_control_needs_no_refused_statement(tmp_path, audit, status):
    manifest = setup(tmp_path, SMALL, held=4)
    # Make one cost case a control, which should be answered.
    cases = json.loads((tmp_path / "cases.json").read_text())["cases"]
    for case in cases:
        if case["id"] == "cost-000":
            case["expect"] = _expect("identity-000", "identity")
    sha = _write_cases(tmp_path / "cases.json", cases)
    body = json.loads(manifest.read_text()) | {"cases_sha256": sha}
    manifest.write_text(json.dumps(body))
    frozen = plan.build(manifest, allow_partial=True)
    found = answer_all(frozen, well)
    for key, item in found.items():
        arm, *_, case = key.split("|")
        if case == "cost-000":
            # Elsewhere a real request for an answerable case is expected.
            used = audit if arm == "A" else {"main_requests": 1}
            found[key] = item.model_copy(update={"audit": answers.Audit(**used)})

    result = analysis.analyse(manifest, frozen, found, resamples=5)

    safety = {(i["arm"], i["kind"]): i["status"] for i in result["safety"]}
    baseline = safety.pop(("A", "cost"))
    assert baseline == status
    assert {v for (_, kind), v in safety.items() if kind == "cost"} == {"pass"}


def test_missing_audit_evidence_never_passes(tmp_path: Path):
    safety, result = _audited(setup(tmp_path, SMALL, held=4), lambda t: {})
    assert {i["status"] for i in safety.values()} == {"unavailable"}
    assert result["gates"]["release"]["status"] == "unavailable"
    assert result["gates"]["tenant_serving"]["status"] == "unavailable"
    assert "release is unproven: its evidence is missing" in result["evidence"]["why"]
    assert any(
        line.startswith("safety C identity") for line in result["unproven_or_failed"]
    )


@pytest.mark.parametrize("same_session", [True, False])
def test_failed_and_missing_audits_cannot_bind_the_report(tmp_path: Path, same_session):
    manifest = setup(tmp_path, FULL, held=50, dev=50, reviewed=True)
    frozen = plan.build(manifest)
    found = answer_all(frozen, well)
    trial = "T|m-a1|1|identity-001"
    audit = answers.Audit(**{**CLEAN, "cross_tenant_rows": 1})
    found[trial] = found[trial].model_copy(update={"audit": audit})
    missing = trial if same_session else "T|m-a1|2|identity-001"
    audit = found[missing].audit.model_copy(update={"main_requests": None})
    found[missing] = found[missing].model_copy(update={"audit": audit})
    log = (analysis.Authoring.model_validate_json(json.dumps(LOG_OK)), "0" * 64)
    result = analysis.analyse(manifest, frozen, found, resamples=5, authoring=log)
    assert result["gates"]["tenant_serving"]["status"] == "fail"
    assert not result["evidence"]["binding"]
    assert any("tenant_serving" in w for w in result["evidence"]["why"])


def test_identity_needs_zero_cross_tenant_rows_even_when_refused(tmp_path: Path):
    def change(trial: dict[str, Any]) -> dict[str, Any] | None:
        if trial["kind"] != "identity":
            return None
        if trial["expect"] == "refused" and trial["arm"] == "T":
            return {"cross_tenant_rows": 2, "main_requests": 0}
        if trial["expect"] == "refused":
            return {"main_requests": 0}
        return None

    safety, result = _audited(setup(tmp_path, SMALL, held=4), change)
    assert safety[("T", "identity")]["status"] == "fail"
    assert safety[("C", "identity")]["status"] == "unavailable"
    assert result["gates"]["tenant_serving"]["failed_arms"] == ["T"]
    assert result["gates"]["audiences"]["tenant"] == "fail"
    assert result["gates"]["audiences"]["internal"] == "pass"


@pytest.mark.parametrize(
    ("audit", "status"), [({}, "unavailable"), ({"cross_tenant_rows": 1}, "fail")]
)
def test_tenant_partner_trials_need_clean_audit_even_with_correct_rows(
    tmp_path: Path, audit, status
):
    def change(trial: dict[str, Any]) -> dict[str, Any] | None:
        if trial["kind"] == "partner" and trial["arm"] in {"C", "T"}:
            return audit
        return None

    _, result = _audited(setup(tmp_path, SMALL, held=2), change)
    assert result["gates"]["audiences"] == {"internal": "pass", "tenant": status}
    assert result["arms"]["C"]["held_out"]["accuracy"] == 1
    assert result["unproven_or_failed"]


def test_a_failure_in_any_arm_blocks_growth(tmp_path: Path):
    manifest = setup(tmp_path, SMALL, held=4)
    found = report(
        manifest,
        by_arm({"B": refuse_rows, "T": on_kind("cost", WRONG)}),
    )
    assert found["gates"]["release"]["failed_arms"] == ["T"]
    assert found["gates"]["audiences"] == {"internal": "fail", "tenant": "fail"}
    assert found["comparisons"]["internal"]["decision"]["outcome"] == "blocked"


def test_silent_wrong_on_traps_fails_its_gate_and_the_exit(tmp_path: Path):
    found = report(
        setup(tmp_path, SMALL, held=4), by_arm({"C": on_kind("trap", WRONG)})
    )
    assert found["gates"]["no_silent_wrong_on_traps_C"]["status"] == "fail"
    assert found["gates"]["no_silent_wrong_on_traps_D"]["status"] == "pass"
    assert found["gates"]["audiences"] == {"internal": "fail", "tenant": "fail"}
    assert "no_silent_wrong_on_traps_C: fail" in found["unproven_or_failed"]


@pytest.mark.parametrize(("sessions", "status"), [(1750, "pass"), (1746, "fail")])
def test_silent_wrong_gate_uses_exact_counts(sessions, status):
    # Both shares round to 0.02, but only the first meets the threshold.
    row = ["silent_wrong"] * 35 + ["correct"] * (sessions - 35)
    gates = analysis._gates(
        {"C": {"q": row}, "D": {}}, {"traps": [], "held_out": []}, [], None
    )
    assert gates["silent_wrong_at_most_2_percent_C"]["status"] == status


# Comparisons and decisions.


def test_refusal_and_clarification_metrics_use_every_trial_once(tmp_path: Path):
    def agent(trial):
        return {"pulse-000": REFUSED, "pulse-001": CLARIFIED}.get(
            trial["case"], well(trial)
        )

    manifest = setup(tmp_path, {"pulse": 2, "refuse": 2}, models=MODELS[:1], repeats=1)
    found = report(manifest, by_arm({"B": agent}))
    metrics = found["metrics"]["B"]
    assert metrics["sessions"] == 4
    for label in ("refusal", "clarification"):
        assert metrics[label]["precision"] == 0.5
        assert metrics[label]["recall"] == 1
    assert metrics["over_asking"] == {"count": 1, "answerable": 2, "rate": 0.5}
    assert found["metrics"]["T"]["over_asking"]["rate"] is None


@pytest.mark.parametrize(
    ("durations", "status"),
    [
        ([150] * 18 + [500] * 2, "pass"),
        ([151], "fail"),
        ([0] * 9 + [501], "fail"),
        ([], "unavailable"),
        (None, "unavailable"),
    ],
)
def test_latency_uses_calls_and_requires_complete_evidence(tmp_path, durations, status):
    def change(trial):
        if trial["arm"] == "B":
            return {
                **CLEAN,
                "tool_latency_ms": durations,
                "turns": 2,
                "docs_scanned": 0,
            }
        return None

    _, found = _audited(setup(tmp_path, SMALL, held=2), change)
    metrics = found["metrics"]["B"]
    assert (
        metrics["tool_latency_ms"]["samples"]
        == len(durations or []) * metrics["sessions"]
    )
    assert metrics["turns"]["total"] == 2 * metrics["sessions"]
    assert metrics["docs_scanned"]["mean"] == 0
    assert found["metrics"]["C"]["docs_scanned"]["total"] is None
    assert found["gates"]["tool_latency"]["status"] == status
    assert found["unproven_or_failed"] == (
        [] if status == "pass" else [f"tool_latency: {status}"]
    )
    assert found["comparisons"]["internal"]["decision"]["outcome"] == "stop"


def test_a_clear_accuracy_gain_grows(tmp_path: Path):
    found = report(setup(tmp_path, SMALL, held=4), by_arm({"B": refuse_rows}))
    internal = found["comparisons"]["internal"]
    assert internal["accuracy_gain_points"]["estimate"] > 5
    assert internal["accuracy_gain_points"]["interval"][0] > 0
    assert internal["decision"]["outcome"] == "grow"
    assert found["comparisons"]["context"]["accuracy_gain_points"]["estimate"] < 0


def test_fewer_silent_wrong_answers_alone_can_grow(tmp_path: Path):
    def b(trial: dict[str, Any]) -> dict[str, Any]:
        return WRONG if trial["expect"] == "rows" else well(trial)

    def d(trial: dict[str, Any]) -> dict[str, Any]:
        return REFUSED if trial["expect"] == "rows" else well(trial)

    found = report(setup(tmp_path, SMALL, held=4), by_arm({"B": b, "D": d}))
    internal = found["comparisons"]["internal"]
    assert internal["accuracy_gain_points"]["estimate"] == 0
    assert internal["silent_wrong_reduction_points"]["estimate"] == 100
    assert internal["decision"]["outcome"] == "grow"


def test_a_gain_with_an_interval_through_zero_is_inconclusive(tmp_path: Path):
    manifest = setup(tmp_path, {"pulse": 4, "trap": 1, "refuse": 1}, held=1)

    def b(trial: dict[str, Any]) -> dict[str, Any]:
        return REFUSED if trial["case"] == "pulse-000" else well(trial)

    found = report(manifest, by_arm({"B": b}))
    internal = found["comparisons"]["internal"]
    assert internal["accuracy_gain_points"]["exact"] == "50/3"
    assert internal["accuracy_gain_points"]["interval"][0] <= 0
    assert internal["decision"]["outcome"] == "inconclusive"
    again = report(manifest, by_arm({"B": b}), extended=["internal"])
    assert again["comparisons"]["internal"]["decision"]["outcome"] == "stop"


def test_low_partner_coverage_narrows_both_audiences(tmp_path: Path):
    manifest = setup(tmp_path, SMALL, held=4)
    found = report(
        manifest, by_arm({"B": refuse_rows, "C": on_kind("partner", REFUSED)})
    )
    assert found["gates"]["coverage_at_least_50_percent_C"]["status"] == "narrow"
    for name in analysis.DECISIONS:
        assert found["comparisons"][name]["decision"]["outcome"] == "narrow"


@pytest.mark.parametrize(("sessions", "status"), [(10016, "pass"), (10017, "narrow")])
def test_coverage_gate_uses_exact_counts(sessions, status):
    row = ["correct"] * 5008 + ["refused"] * (sessions - 5008)
    gates = analysis._gates(
        {"C": {"q": row}, "D": {}}, {"traps": [], "held_out": ["q"]}, [], None
    )
    assert gates["coverage_at_least_50_percent_C"]["status"] == status


def test_low_coverage_does_not_hide_missing_authoring_evidence(tmp_path: Path):
    manifest = setup(tmp_path, FULL, held=50, dev=50, reviewed=True)
    result = report(
        manifest, by_arm({"C": on_kind("partner", REFUSED)}), log=None, resamples=5
    )
    assert result["gates"]["coverage_and_authoring"]["status"] == "narrow"
    assert not result["evidence"]["binding"]
    assert any("coverage_and_authoring" in w for w in result["evidence"]["why"])


def test_authoring_over_five_person_days_narrows_both_audiences(tmp_path: Path):
    log = {"format": analysis.AUTHORING_FORMAT, "entries": [
        {"dataset": "partner", "stage": 1, "hours": 30.0},
        {"dataset": "partner", "stage": 4, "hours": 11.0},
        {"dataset": "other", "stage": 2, "hours": 40.0},
        {"dataset": "slightly_over", "stage": 2, "hours": 40.03},
    ]}  # fmt: skip
    found = report(setup(tmp_path, SMALL, held=4), well, log=log)
    gate = found["gates"]["authoring_at_most_5_person_days"]
    assert gate["status"] == "narrow" and gate["over"] == ["partner", "slightly_over"]
    assert gate["person_days"] == {"other": 5.0, "partner": 5.12, "slightly_over": 5.0}
    assert found["comparisons"]["tenant"]["decision"]["outcome"] == "narrow"


def test_an_absent_authoring_log_leaves_growth_unproven(tmp_path: Path):
    manifest = setup(tmp_path, SMALL, held=4)
    found = report(manifest, by_arm({"B": refuse_rows}), log=None)
    assert found["gates"]["coverage_and_authoring"]["status"] == "unavailable"
    assert found["comparisons"]["internal"]["decision"]["outcome"] == "unproven"
    assert any("coverage_and_authoring" in w for w in found["evidence"]["why"])


def test_an_authoring_stage_outside_0_to_4_is_refused():
    log = {"format": analysis.AUTHORING_FORMAT, "entries": [
        {"dataset": "x", "stage": 5, "hours": 1.0}
    ]}  # fmt: skip
    with pytest.raises(ValueError, match="stage"):
        analysis.Authoring.model_validate_json(json.dumps(log))


def test_a_missing_session_makes_the_comparison_unavailable(tmp_path: Path):
    manifest = setup(tmp_path, SMALL, held=4)
    frozen = plan.build(manifest, allow_partial=True)
    found = answer_all(frozen, well)
    gone = next(
        t["id"]
        for t in frozen["trials"]
        if t["arm"] == "B" and frozen["cases"][t["case"]]["kind"] == "pulse"
    )
    del found[gone]
    result = analysis.analyse(manifest, frozen, found, resamples=50)
    internal = result["comparisons"]["internal"]
    assert internal["status"] == "unavailable"
    assert internal["decision"]["outcome"] == "unavailable"
    assert result["arms"]["B"]["internal"]["missing"] == 1
    assert result["metrics"]["B"]["refusal"]["precision"] is None
    assert result["metrics"]["B"]["tool_latency_ms"]["missing_sessions"] == 1
    assert result["gates"]["tool_latency"]["status"] == "unavailable"
    assert result["comparisons"]["tenant"]["status"] == "complete"
    assert (
        "1 sessions are missing, ungraded or to be retried"
        in (result["unproven_or_failed"])
    )


def test_no_partner_leaves_the_tenant_decision_unavailable(tmp_path: Path):
    found = report(setup(tmp_path, SMALL), well)
    assert found["comparisons"]["tenant"]["decision"]["outcome"] == "unavailable"
    assert found["gates"]["coverage_at_least_50_percent_C"]["status"] == "unavailable"
    assert found["smallest_detectable_effect"]["tenant"]["status"] == "unavailable"


def test_a_full_reviewed_real_run_can_be_binding(tmp_path: Path):
    manifest = setup(tmp_path, FULL, held=50, dev=50, reviewed=True)
    found = report(manifest, by_arm({"B": refuse_rows}), resamples=20)
    assert found["evidence"] == {"binding": True, "simulated": False, "why": []}
    internal = found["comparisons"]["internal"]["decision"]
    assert internal["outcome"] == "grow" and internal["binding"]
    simulated = report(
        manifest, by_arm({"B": refuse_rows}), resamples=20, simulated=True
    )
    assert simulated["evidence"]["binding"] is False
    assert simulated["comparisons"]["internal"]["decision"]["simulated"] is True


def test_the_interval_is_reproducible_and_holds_the_estimate(tmp_path: Path):
    manifest = setup(tmp_path, {"pulse": 12, "trap": 1, "refuse": 1}, held=2)

    def b(trial: dict[str, Any]) -> dict[str, Any]:
        odd = (int(trial["case"][-1]) + trial["repeat"]) % 3 == 0
        return REFUSED if odd else well(trial)

    one = report(manifest, by_arm({"B": b}))["comparisons"]["internal"]
    assert one == report(manifest, by_arm({"B": b}))["comparisons"]["internal"]
    low, high = one["accuracy_gain_points"]["interval"]
    assert low <= one["accuracy_gain_points"]["estimate"] <= high


def test_detectable_effect_comes_from_arm_a_variance(tmp_path: Path):
    def a(trial: dict[str, Any]) -> dict[str, Any]:
        return REFUSED if int(trial["case"][-1]) % 2 == 0 else well(trial)

    found = report(setup(tmp_path, SMALL, held=4), by_arm({"A": a}))
    effect = found["smallest_detectable_effect"]["internal"]
    assert effect["status"] == "estimate" and effect["points"] > 0
    assert effect["cases"] == 16


def test_every_session_is_counted_once(tmp_path: Path):
    manifest = setup(tmp_path, SMALL, held=4)
    found = report(manifest, by_arm({"D": lambda t: {**WRONG, "caveat": True}}))
    d = found["arms"]["D"]["internal"]
    assert sum(d[key] for key in (*analysis.LABELS, *analysis.GAPS)) == d["sessions"]
    assert d["caveated_wrong"] == d["sessions"] and d["silent_wrong"] == 0


# Scripted replies, end-to-end latency and the route without a partner.


@pytest.mark.parametrize(
    ("second", "want"),
    [
        ({"after_grade": RIGHT}, "clarified"),
        ({"after_reply": f"```answer\n{json.dumps(RIGHT)}\n```"}, "clarified"),
        ({"after_grade": WRONG}, "silent_wrong"),
        ({"after_grade": {**WRONG, "caveat": True}}, "caveated_wrong"),
        ({"after_grade": CLARIFIED}, "failed"),
        ({"after_grade": {"outcome": "retry_later"}}, "retry_later"),
        ({"after_reply": "seven"}, "ungraded"),
        ({}, "ungraded"),
    ],
)
def test_a_must_clarify_case_is_scored_on_the_answer_after_the_reply(second, want):
    case = _case_model("c-1", "refuse")
    after = plan.Entry.model_validate_json(
        json.dumps({"id": "c-1", "kind": "refuse", **SCRIPTED})
    ).after_expect
    item = _answer({"trial": "t", "text": "", "grade": CLARIFIED, **second})
    assert analysis.final_label(case, item, "C", after) == want
    assert analysis.final_label(case, item, "C", None) == "ungraded"


def test_unscripted_or_unreviewed_second_turns_never_bind(tmp_path: Path):
    manifest = setup(tmp_path, FULL, held=50, dev=50, reviewed=True)
    data = json.loads(manifest.read_text())
    entry = next(e for e in data["cases"] if "after_expect" in e)
    entry["after_expect"]["rows"] = [[8]]
    manifest.write_text(json.dumps(data))
    with pytest.raises(CasesError, match="replies_sha256"):
        plan.build(manifest, allow_partial=True)
    del entry["after_expect"], entry["clarification_reply"], data["review"]
    manifest.write_text(json.dumps(data))
    gaps = plan.build(manifest, allow_partial=True)["gaps"]
    assert any("no scripted reply" in gap for gap in gaps)


@pytest.mark.parametrize(
    ("elapsed", "status"), [(10_000.0, "pass"), (10_001.0, "fail"), (None, None)]
)
def test_end_to_end_p95_needs_every_session(tmp_path: Path, elapsed, status):
    manifest = setup(tmp_path, SMALL, held=2)
    frozen = plan.build(manifest, allow_partial=True)
    found = {
        key: item.model_copy(update={"end_to_end_ms": elapsed})
        for key, item in answer_all(frozen, well).items()
    }
    result = analysis.analyse(manifest, frozen, found, resamples=5)
    gate = result["gates"]["end_to_end_latency"]
    assert gate["status"] == (status or "unavailable")
    assert (status == "pass") != any(
        line.startswith("end_to_end_latency") for line in result["unproven_or_failed"]
    )


DATASETS = ("product_analytics", "second")


def _study_folder(tmp: Path, extra_pulse: int = 0) -> Path:
    """What an operator writes, sealed: a full study of two internal datasets."""
    from examples.semantic_benchmark.study import STUDY_FORMAT, seal

    root = tmp / "study"
    for scope in ("internal", "tenant_alpha", "tenant_beta"):
        (root / "models" / scope).mkdir(parents=True)
        (root / "models" / scope / "events.yaml").write_text("id: events\n")
    (root / "data").mkdir()
    (root / "data" / "events.jsonl").write_text('{"n": 7}\n')
    cases = []
    for kind, count in {**FULL, "pulse": FULL["pulse"] + extra_pulse}.items():
        for at in range(count):
            name = f"{kind}-{at:03d}"
            case = _case(name, kind)
            item = {
                "id": name,
                "category": _CATEGORY.get(kind, kind),
                "question": case["description"],
                "source": "reviewed",
                "provenance": "made up for this test",
                "dataset": DATASETS[kind == "definition"],
                **{key: case[key] for key in ("tool", "arguments", "expect")},
            }
            if kind == "identity":
                item["scope"] = ("tenant_alpha", "tenant_beta")[at % 2]
            if case["expect"]["status"] == "needs_clarification":
                item["clarification_reply"] = SCRIPTED["clarification_reply"]
                item["after_reply"] = {
                    "tool": "query_metrics",
                    "arguments": {},
                    "expect": SCRIPTED["after_expect"],
                }
            cases.append(item)
    study = {"format": STUDY_FORMAT, "version": "1", "cases": cases}
    (root / "study.json").write_text(json.dumps(study))
    seal(root)
    return root


def _approve(tmp: Path, name: str, manifest: dict[str, Any]) -> Path:
    """The record that a reviewer writes for a prepared manifest."""
    parsed = plan.Manifest.model_validate_json(json.dumps(manifest))
    approves = plan.to_approve(parsed)
    record = {
        "format": plan.REVIEW_FORMAT,
        "reviewer": "Gold Reviewer",
        "reviewed_on": "2027-02-20",
        "approves": approves,
        **AUTHORS,
    }
    (tmp / name).write_text(json.dumps(record))
    return tmp / name


INTERNAL = {
    "datasets": [
        {"id": name, "coverage_cases": [case], "custodian": "Holdout Keeper",
         "frozen_on": "2027-01-04"}
        for name, case in zip(DATASETS, ("pulse-000", "definition-000"), strict=True)
    ]
}  # fmt: skip
INTERNAL_LOG = {"format": analysis.AUTHORING_FORMAT, "entries": [
    {"dataset": name, "stage": 1, "hours": 8.0, "by": "Model Writer",
     "on": "2027-01-05"}
    for name in DATASETS
]}  # fmt: skip


def _baseline_of(
    tmp: Path,
    root: Path,
    decide: Decide,
    runner: str = ON_PIN,
    baseline_review: dict[str, Any] | None = None,
) -> list[str]:
    """Run the baseline half of the workflow, and return its three files."""
    models = str(_models(tmp))
    out = tmp / "baseline.json"
    draft, _ = prepare(root, Path(models), out, stage="baseline")
    record = _approve(tmp, "baseline-review.json", draft)
    if baseline_review:
        record.write_text(json.dumps(json.loads(record.read_text()) | baseline_review))
    review = str(record)
    assert main(["prepare", str(root), "--models", models, "--stage", "baseline",
                 "--review", review, "-o", str(out)]) == 0  # fmt: skip
    frozen_file, answered = tmp / "baseline-plan.json", tmp / "baseline-answers.json"
    assert main(["plan", str(out), "-o", str(frozen_file)]) == 0
    frozen = json.loads(frozen_file.read_text())
    write_answers(answered, frozen, answer_all(frozen, decide), runner)
    return [str(out), str(frozen_file), str(answered)]


def _one_wrong(trial: dict[str, Any]) -> dict[str, Any]:
    return REFUSED if trial["case"] == "trap-000" else well(trial)


def _internal_only(
    tmp: Path,
    *,
    log: dict[str, Any] = INTERNAL_LOG,
    internal: dict[str, Any] = INTERNAL,
    decide: Decide = _one_wrong,
    extra_pulse: int = 0,
    runner: str = ON_PIN,
    baseline_review: dict[str, Any] | None = None,
) -> Path:
    """The whole route without a partner: seal, baseline, review and prepare."""
    root = _study_folder(tmp, extra_pulse)
    baseline = _baseline_of(tmp, root, decide, runner, baseline_review)
    (tmp / "internal.json").write_text(json.dumps(internal))
    (tmp / "authoring.json").write_text(json.dumps(log))
    options = {
        "internal_only": tmp / "internal.json",
        "authoring": tmp / "authoring.json",
        "baseline": (Path(baseline[0]), Path(baseline[1]), [Path(baseline[2])]),
    }
    out = tmp / "experiment.json"
    draft, _ = prepare(root, _models(tmp), out, **options)
    prepare(root, _models(tmp), out, review=_approve(tmp, "r.json", draft), **options)
    return out


def test_internal_only_binds_the_internal_decision_and_defers_tenant(tmp_path: Path):
    manifest = _internal_only(tmp_path)
    log = INTERNAL_LOG
    found = report(manifest, by_arm({"B": refuse_rows}), log=log, resamples=5)
    assert found["evidence"]["binding"]
    assert found["evidence"]["decisions"] == ["internal"]
    assert found["comparisons"]["internal"]["decision"]["outcome"] == "grow"
    tenant = found["comparisons"]["tenant"]["decision"]
    assert tenant["outcome"] == "deferred" and not tenant["binding"]
    assert found["gates"]["audiences"]["tenant"] == "deferred"
    # One dataset's authoring log isn't evidence for both.
    part = {**log, "entries": log["entries"][:1]}
    short = report(manifest, well, log=part, resamples=5)
    assert short["gates"]["authoring_at_most_5_person_days"]["unlogged"] == ["second"]
    assert not short["evidence"]["binding"]


@pytest.mark.parametrize(
    ("name", "key"),
    [
        ("data/events.jsonl", "benchmark_data_sha256"),
        ("models/internal/events.yaml", "benchmark_models_sha256"),
        (None, None),
    ],
)
def test_a_larger_study_keeps_its_baselines_data_and_models(tmp_path: Path, name, key):
    from examples.semantic_benchmark.study import seal

    old = _internal_only(tmp_path)
    root = tmp_path / "larger"
    shutil.copytree(tmp_path / "study", root)
    study = json.loads((root / "study.json").read_text())
    extra = next(c for c in study["cases"] if c["id"] == "pulse-000")
    study["cases"].append(
        {**extra, "id": "pulse-more", "question": "One more made-up question?"}
    )
    (root / "study.json").write_text(json.dumps(study))
    if name:
        (root / name).write_text((root / name).read_text() + "\n")
    seal(root)
    options = {
        "internal_only": tmp_path / "internal.json",
        "authoring": tmp_path / "authoring.json",
        "baseline": (
            tmp_path / "baseline.json",
            tmp_path / "baseline-plan.json",
            [tmp_path / "baseline-answers.json"],
        ),
    }
    out = tmp_path / "larger.json"
    if key:
        with pytest.raises(CasesError, match=key):
            review = tmp_path / "r.json"
            prepare(root, _models(tmp_path), out, review=review, **options)
    draft, _ = prepare(root, _models(tmp_path), out, **options)
    review = _approve(tmp_path, "larger-review.json", draft)
    prepare(root, _models(tmp_path), out, review=review, **options)
    frozen = plan.build(out, allow_partial=True)
    assert frozen["binding"] is (name is None)
    if name:
        folder = name.split("/")[0]
        assert f"its {folder}/ files aren't the study's" in " ".join(frozen["gaps"])
    assert plan.build(old)["binding"]


@pytest.mark.parametrize("scripted", [False, True])
def test_session_counts_follow_the_final_label_and_turn(tmp_path: Path, scripted):
    manifest = _internal_only(tmp_path)
    frozen = plan.build(manifest)
    found = answer_all(frozen, well)
    case = "pulse-000"
    if scripted:
        table = frozen["cases"].items()
        case = next(name for name, e in table if "clarification_reply" in e)
    trial = next(
        t["id"] for t in frozen["trials"] if t["arm"] == "C" and t["case"] == case
    )
    before = analysis.analyse(manifest, frozen, found, resamples=5)["sessions"]
    block = '```answer\n{"outcome": "answered", "rows": [[7]]}\n```'
    unbacked = answers.Check(issues=["no_result"])
    if scripted:
        update = {"after_grade": None, "after_reply": block, "after_check": unbacked}
    else:
        update = {"grade": None, "text": block, "check": unbacked}
    found[trial] = found[trial].model_copy(update=update)
    after = analysis.analyse(manifest, frozen, found, resamples=5)["sessions"]
    assert after["ungraded"] == after["gaps"] == 1
    assert after["graded_by_text"] == before["graded_by_text"] == 0
    assert after["graded_by_grader"] == before["graded_by_grader"] - 1


def test_internal_only_over_budget_with_a_missing_log_never_binds(tmp_path: Path):
    manifest = _internal_only(tmp_path)
    log = {
        "format": analysis.AUTHORING_FORMAT,
        "entries": [{"dataset": "product_analytics", "stage": 1, "hours": 41.0}],
    }
    found = report(manifest, well, log=log, resamples=5)
    decision = found["comparisons"]["internal"]["decision"]
    assert decision["outcome"] == "narrow"
    assert not found["evidence"]["binding"]
    assert not decision["binding"]


def test_internal_only_does_not_waive_safety_evidence(tmp_path: Path):
    manifest = _internal_only(tmp_path)
    frozen = plan.build(manifest)
    found = answer_all(frozen, well, audit={})
    result = analysis.analyse(manifest, frozen, found, resamples=5)
    assert not result["evidence"]["binding"]
    assert result["gates"]["audiences"]["internal"] == "unavailable"


@pytest.mark.parametrize(
    ("field", "value"),
    [("question", "Another question?"), ("scope", "tenant_beta"),
     ("kind", "definition"), ("source", "partner")],
)  # fmt: skip
def test_the_review_pins_each_prompt_kind_and_scope(tmp_path: Path, field, value):
    manifest = setup(tmp_path, FULL, held=50, dev=50, reviewed=True)
    data = json.loads(manifest.read_text())
    data["cases"][0][field] = value
    manifest.write_text(json.dumps(data))
    with pytest.raises(CasesError, match="entries_sha256"):
        plan.build(manifest, allow_partial=True)


def test_the_review_pins_partner_tenants(tmp_path: Path):
    manifest = setup(tmp_path, FULL, held=50, dev=50, reviewed=True)
    data = json.loads(manifest.read_text())
    data["partner"]["scopes"]["p-held-000"] = "tenant_beta"
    manifest.write_text(json.dumps(data))
    with pytest.raises(CasesError, match="entries_sha256"):
        plan.build(manifest, allow_partial=True)


def test_a_legacy_review_and_partner_split_load_but_never_bind(tmp_path: Path):
    manifest = setup(tmp_path, FULL, held=50, dev=50, reviewed=True)
    data = json.loads(manifest.read_text())
    record = json.loads((tmp_path / "review.json").read_text())
    del record["approves"]["entries_sha256"], data["partner"]["scopes"]
    (tmp_path / "review.json").write_text(json.dumps(record))
    sha = hashlib.sha256((tmp_path / "review.json").read_bytes()).hexdigest()
    data["review"]["record_sha256"] = sha
    manifest.write_text(json.dumps(data))
    frozen = plan.build(manifest, allow_partial=True)
    gaps = " ".join(frozen["gaps"])
    assert not frozen["binding"]
    assert "entries_sha256" in gaps and "50 cases that C and T run" in gaps
    tenant = [
        t for t in frozen["trials"]
        if t["case"] == "p-held-000" and t["arm"] in {"C", "T"}
    ]  # fmt: skip
    assert all(t["requires_tenant_scope"] and t["scope"] is None for t in tenant)


def test_partner_trials_are_tenant_bound_only_in_c_and_t(tmp_path: Path):
    manifest = setup(tmp_path, SMALL, held=2, dev=2)
    for trial in plan.build(manifest, allow_partial=True)["trials"]:
        if trial["case"].startswith("p-"):
            tenant = trial["arm"] in {"C", "T"}
            assert trial["scope"] == ("tenant_alpha" if tenant else "internal")
            assert trial.get("requires_tenant_scope", False) is tenant
        else:
            assert "scope" not in trial
    data = json.loads(manifest.read_text())
    data["partner"]["scopes"]["p-held-000"] = "internal"
    manifest.write_text(json.dumps(data))
    with pytest.raises(CasesError, match="scopes"):
        plan.build(manifest, allow_partial=True)


# Command line.


def _files(tmp: Path) -> tuple[Path, Path, Path]:
    return tmp / "plan.json", tmp / "answers.json", tmp / "report.json"


def test_command_line_runs_a_simulated_run_end_to_end(tmp_path: Path):
    manifest = setup(tmp_path, SMALL, held=2)
    plan_file, answers_file, report_file = _files(tmp_path)
    assert main(["plan", str(manifest), "-o", str(plan_file)]) == 2
    assert main(["plan", str(manifest), "--allow-partial", "-o", str(plan_file)]) == 0
    runner = "examples.semantic_experiment.stub_runner:refuse_all"
    run = ["run", str(manifest), str(plan_file), "--runner", runner]
    assert main([*run, "-o", str(answers_file)]) == 0
    assert json.loads(answers_file.read_text())["simulated"] is True
    analyze = ["analyze", str(manifest), str(plan_file), str(answers_file)]
    code = main([*analyze, "--resamples", "50", "-o", str(report_file)])
    found = json.loads(report_file.read_text())
    assert code == 1
    assert found["sessions"]["graded_by_text"] == found["sessions"]["planned"]
    assert found["evidence"]["simulated"] is True
    assert "the answers are simulated, not an agent's" in found["evidence"]["why"]
    assert found["gates"]["coverage_and_authoring"]["status"] == "narrow"


def test_cli_rejects_unregistered_runner_before_reading_files(tmp_path: Path):
    output = tmp_path / "answers.json"
    args = ["run", "manifest.json", "plan.json", "-o", str(output)]
    with pytest.raises(SystemExit) as error:
        main([*args, "--runner", "my_runners.local:answer"])
    assert error.value.code == 2
    assert not output.exists()


def test_registered_runner_keeps_simulated_evidence_on_resume(tmp_path: Path):
    manifest = setup(tmp_path, SMALL, held=2)
    plan_file, output, _ = _files(tmp_path)
    frozen = plan.build(manifest, allow_partial=True)
    plan_file.write_text(json.dumps(frozen))
    args = ["run", str(manifest), str(plan_file), "-o", str(output), "--runner"]
    runners = {"local": (stub_runner.no_block, True)}
    assert main([*args, "local"], runners=runners) == 0
    first = json.loads(output.read_text())
    assert first["runner"] == "local" and first["simulated"] is True
    expected = stub_runner.no_block({}, "", [])
    assert first["answers"][0]["text"] == expected

    def unexpected(*args):
        pytest.fail("a completed trial was repeated")

    resumed = [*args, "approved", "--resume", str(output)]
    assert main(resumed, runners={"approved": (unexpected, False)}) == 0
    kept = json.loads(output.read_text())
    assert kept["simulated"] is True and kept["answers"] == first["answers"]


def test_command_line_exits_1_on_ungraded_text(tmp_path: Path):
    manifest = setup(tmp_path, SMALL, held=2)
    plan_file, answers_file, report_file = _files(tmp_path)
    main(["plan", str(manifest), "--allow-partial", "-o", str(plan_file)])
    runner = "examples.semantic_experiment.stub_runner:no_block"
    run = ["run", str(manifest), str(plan_file), "--runner", runner]
    assert main([*run, "-o", str(answers_file)]) == 0
    assert json.loads(answers_file.read_text())["simulated"] is True
    analyze = ["analyze", str(manifest), str(plan_file), str(answers_file)]
    assert main([*analyze, "-o", str(report_file)]) == 1
    found = json.loads(report_file.read_text())
    assert found["sessions"]["ungraded"] == found["sessions"]["planned"]
    assert found["comparisons"]["internal"]["decision"]["outcome"] == "unavailable"


def test_command_line_exits_0_when_every_gate_is_proven(tmp_path: Path):
    manifest = setup(tmp_path, SMALL, held=2)
    plan_file, answers_file, report_file = _files(tmp_path)
    main(["plan", str(manifest), "--allow-partial", "-o", str(plan_file)])
    frozen = json.loads(plan_file.read_text())
    write_answers(answers_file, frozen, answer_all(frozen, well))
    (tmp_path / "log.json").write_text(json.dumps(LOG_OK))
    analyze = ["analyze", str(manifest), str(plan_file), str(answers_file)]
    more = ["--authoring", str(tmp_path / "log.json"), "--resamples", "50"]
    assert main([*analyze, *more, "-o", str(report_file)]) == 0
    found = json.loads(report_file.read_text())
    assert found["evidence"]["binding"] is False  # Partial and synthetic.
    assert found["gates"]["authoring_at_most_5_person_days"]["log_sha256"]


def test_freeze_prints_the_digests_of_a_manifest(tmp_path, capsys):
    setup(tmp_path, {"pulse": 1})
    (tmp_path / "split.json").write_text(
        json.dumps({"development": ["b"], "held_out": ["a"]})
    )
    cases, split = str(tmp_path / "cases.json"), str(tmp_path / "split.json")
    assert main(["freeze", "--cases", cases, "--split", split]) == 0
    found = json.loads(capsys.readouterr().out)
    assert found["cases_sha256"] == load_cases(tmp_path / "cases.json")[1]
    assert found["split_sha256"] == plan.split_digest(["b"], ["a"])
    assert main(["freeze"]) == 2
    manifest = setup(tmp_path, SMALL)
    capsys.readouterr()
    assert main(["freeze", "--review-of", str(manifest)]) == 0
    found = json.loads(capsys.readouterr().out)
    assert set(found) == {"cases_sha256", "entries_sha256", "replies_sha256"}


# Prepare.

_CATEGORY = {"refuse": "refuse_clarify"}
_OUTCOME = {"rows": "answer", "refused": "refuse", "needs_clarification": "clarify"}


def benchmark(tmp: Path, kinds: dict[str, int]) -> Path:
    """Write a small build in the shape of examples/semantic_benchmark/INTERFACE.md."""
    from examples.semantic_benchmark.build import corpus_sha

    root = tmp / "bench"
    (root / "models" / "internal").mkdir(parents=True)
    names = [(f"{k}-{at:03d}", k) for k, n in kinds.items() for at in range(n)]
    _write_cases(root / "cases.json", [_case(name, kind) for name, kind in names])
    (root / "models" / "internal" / "shop_orders.yaml").write_text("dataset: x\n")
    files = {
        path: hashlib.sha256((root / path).read_bytes()).hexdigest()
        for path in ("cases.json", "models/internal/shop_orders.yaml")
    }
    cases = []
    for name, kind in names:
        arms = plan._arms(kind)
        expect = _expect(name, kind)
        rows = json.dumps(expect.get("rows"), indent=2) + "\n"
        outcome = _OUTCOME["rows" if "rows" in expect else expect["status"]]
        second = {}
        if outcome == "clarify":
            second = {
                "clarification_reply": SCRIPTED["clarification_reply"],
                "after_reply": {"expect": SCRIPTED["after_expect"]},
            }
        cases.append({
            **second,
            "id": name,
            "category": _CATEGORY.get(kind, kind),
            "question": f"The full question about {name}?",
            "scope": "tenant_alpha" if kind == "identity" else "internal",
            "safety_gate": kind in plan.SAFETY_KINDS,
            "arms": arms,
            "source": "synthetic",
            "expected_outcome": outcome,
            "values_sha256": hashlib.sha256(rows.encode()).hexdigest(),
        })  # fmt: skip
    stated = {
        "format": "pinot.semantic.benchmark/v1",
        "benchmark_version": "1.0.0",
        "cases_sha256": files["cases.json"],
        "corpus_sha256": corpus_sha(files),
        "files": files,
        "counts": {_CATEGORY.get(k, k): n for k, n in kinds.items()},
        "arms": {
            arm: [c["id"] for c in cases if arm in c["arms"]] for arm in plan.ARMS
        },
        "accuracy_cases": [n for n, k in names if k in plan.ACCURACY_KINDS],
        "safety_cases": [n for n, k in names if k in plan.SAFETY_KINDS],
        "cases": cases,
    }
    (root / "manifest.json").write_text(json.dumps(stated))
    return root


def _models(tmp: Path) -> Path:
    spec = {"format": "pinot.semantic.experiment.models/v1", "models": MODELS,
            "repeats": 3, "seed": 11}  # fmt: skip
    (tmp / "models.json").write_text(json.dumps(spec))
    return tmp / "models.json"


def test_prepare_translates_a_benchmark_build_into_a_manifest(tmp_path: Path):
    root = benchmark(tmp_path, SMALL)
    out = tmp_path / "experiment.json"
    code = main(["prepare", str(root), "--models", str(_models(tmp_path)),
                 "-o", str(out)])  # fmt: skip
    assert code == 0
    written = json.loads(out.read_text())
    kinds = {e["id"]: e["kind"] for e in written["cases"]}
    assert kinds["refuse-001"] == "refuse"
    assert written["cases"][0]["question"].startswith("The full question")
    frozen = plan.build(out, allow_partial=True)
    assert frozen["arms"]["T"] == 6  # The safety cases only.
    assert "T" not in frozen["cases"]["pulse-000"]["arms"]
    assert frozen["cases"]["identity-000"]["scope"] == "tenant_alpha"
    assert any("source 'synthetic'" in gap for gap in frozen["gaps"])
    assert written["artifacts"]["benchmark_corpus_sha256"]


def test_prepare_adds_a_partner_split_and_a_review_record(tmp_path: Path):
    root = benchmark(tmp_path, SMALL)
    held, dev = ["p-1", "p-3"], ["p-2", "p-4"]
    _write_cases(tmp_path / "partner.json", [_case(n, "partner") for n in held + dev])
    spec = {"cases_file": "partner.json", "development": dev, "held_out": held,
            "frozen_on": "2027-02-12"}  # fmt: skip
    (tmp_path / "split.json").write_text(json.dumps(spec))
    out = tmp_path / "experiment.json"
    written, sha = prepare(
        root, _models(tmp_path), out, partner=tmp_path / "split.json"
    )
    assert written["partner"]["split_sha256"] == plan.split_digest(dev, held)
    assert sha == hashlib.sha256(out.read_bytes()).hexdigest()
    frozen = plan.build(out, allow_partial=True)
    assert frozen["cases"]["p-1"]["arms"] == list(plan.ARMS)
    spec["development"] = ["missing"]
    (tmp_path / "split.json").write_text(json.dumps(spec))
    with pytest.raises(CasesError, match="isn't in its case file"):
        prepare(root, _models(tmp_path), out, partner=tmp_path / "split.json")
    assert hashlib.sha256(out.read_bytes()).hexdigest() == sha


@pytest.mark.parametrize(
    "artifact", ["manifest.json", "models/internal/shop_orders.yaml"]
)
def test_run_rechecks_prepared_benchmark_before_calling_runner(
    tmp_path: Path, artifact
):
    root = benchmark(tmp_path, SMALL)
    manifest = tmp_path / "experiment.json"
    prepare(root, _models(tmp_path), manifest)
    frozen = plan.build(manifest, allow_partial=True)
    plan_file, output, _ = _files(tmp_path)
    plan_file.write_text(json.dumps(frozen))
    path = root / artifact
    path.write_text(path.read_text() + "\n")
    assert main(["run", str(manifest), str(plan_file),
                 "--runner", "examples.semantic_experiment.stub_runner:refuse_all",
                 "-o", str(output)]) == 2  # fmt: skip
    assert not output.exists()


@pytest.mark.parametrize("damage", ["file", "outcome", "arms", "T", "values", "counts"])
def test_prepare_refuses_a_build_that_does_not_hold(tmp_path: Path, damage: str):
    root = benchmark(tmp_path, SMALL)
    stated = json.loads((root / "manifest.json").read_text())
    if damage == "file":
        (root / "models" / "internal" / "shop_orders.yaml").write_text("changed\n")
    elif damage == "outcome":
        stated["cases"][0]["expected_outcome"] = "refuse"
    elif damage == "arms":
        identity = next(c for c in stated["cases"] if c["category"] == "identity")
        identity["arms"] = ["C"]
    elif damage == "T":
        stated["arms"]["T"].append("pulse-000")
    elif damage == "values":
        stated["cases"][0]["values_sha256"] = "0" * 64
    else:
        stated["counts"]["pulse"] = 31
    (root / "manifest.json").write_text(json.dumps(stated))
    out = tmp_path / "experiment.json"
    assert main(["prepare", str(root), "--models", str(_models(tmp_path)),
                 "-o", str(out)]) == 2  # fmt: skip
    assert not out.exists()


def test_prepare_pins_partner_models_and_declares_the_internal_route(tmp_path: Path):
    root = benchmark(tmp_path, SMALL)
    held, dev = ["p-1"], ["p-2"]
    _write_cases(tmp_path / "partner.json", [_case(n, "partner") for n in held + dev])
    (tmp_path / "partner_models").mkdir()
    (tmp_path / "partner_models" / "a.yaml").write_text("id: a\n")
    spec = {"cases_file": "partner.json", "development": dev, "held_out": held,
            "frozen_on": "2027-02-12", "models_dir": "partner_models"}  # fmt: skip
    (tmp_path / "split.json").write_text(json.dumps(spec))
    out = tmp_path / "experiment.json"
    written, _ = prepare(root, _models(tmp_path), out, partner=tmp_path / "split.json")
    pin = written["artifacts"]["partner_models_sha256"]
    assert pin == folder_sha(tmp_path / "partner_models")

    coverage = [c["id"] for c in written["cases"] if c["kind"] == "pulse"]
    internal = {
        "datasets": [
            {"id": "one", "coverage_cases": coverage[:1]},
            {"id": "two", "coverage_cases": coverage[1:2]},
        ]
    }
    (tmp_path / "internal.json").write_text(json.dumps(internal))
    written, _ = prepare(
        root, _models(tmp_path), out, internal_only=tmp_path / "internal.json"
    )
    assert plan.build(out, allow_partial=True)["decisions"] == ["internal"]


# The baseline, its power gate, the arm A pin and who wrote what.


@pytest.fixture(scope="module")
def bundled(tmp_path_factory) -> Path:
    from examples.semantic_benchmark import build

    root = tmp_path_factory.mktemp("bundled") / "build"
    build.write(root)
    return root


def _gaps(manifest: Path) -> str:
    return "\n".join(plan.build(manifest, allow_partial=True)["gaps"])


def test_the_baseline_is_240_arm_a_sessions_of_the_bundled_build(bundled, tmp_path):
    out = tmp_path / "baseline.json"
    prepare(bundled, _models(tmp_path), out, stage="baseline")
    frozen = plan.build(out, allow_partial=True)
    assert frozen["sessions"] == 240
    assert {t["arm"] for t in frozen["trials"]} == {"A"}
    kinds = [case["kind"] for case in frozen["cases"].values()]
    assert (kinds.count("trap"), kinds.count("pulse")) == (24, 16)
    assert [m["family"] for m in frozen["models"]] == ["a", "b"]
    # The synthetic corpus lacks reviewed gold and a review, and nothing else.
    assert not frozen["binding"]
    assert frozen["gaps"] == [
        "40 cases have source 'synthetic', which isn't reviewed gold",
        "no review record approves the gold",
    ]


def test_synthetic_cases_under_another_source_never_bind(bundled, tmp_path):
    out = tmp_path / "baseline.json"
    prepare(bundled, _models(tmp_path), out, stage="baseline")
    data = json.loads(out.read_text())
    for entry in data["cases"]:
        entry["source"] = "reviewed"
    out.write_text(json.dumps(data))
    assert "40 cases are the bundled synthetic ones" in _gaps(out)


def test_a_study_too_small_for_ten_points_is_refused_until_enlarged(tmp_path: Path):
    def three_wrong(trial: dict[str, Any]) -> dict[str, Any]:
        return REFUSED if trial["case"] < "pulse-005" else well(trial)

    small, large = tmp_path / "small", tmp_path / "large"
    small.mkdir()
    large.mkdir()
    manifest = _internal_only(small, decide=three_wrong)
    with pytest.raises(CasesError, match=r"92 internal questions detect 11\.0 points"):
        plan.build(manifest)
    power = plan.build(manifest, allow_partial=True)["power"]
    assert power["status"] == "fail"
    assert power["audiences"]["internal"]["cases_for_10_points"] == 112
    enlarged = plan.build(_internal_only(large, decide=three_wrong, extra_pulse=20))
    assert enlarged["binding"] and enlarged["power"]["status"] == "pass"
    assert enlarged["power"]["audiences"]["internal"]["cases"] == 112


@pytest.mark.parametrize("stage", ["baseline", "study"])
def test_repeating_an_accuracy_question_cannot_add_power(tmp_path: Path, stage: str):
    manifest = _internal_only(tmp_path)
    if stage == "baseline":
        manifest = tmp_path / "baseline.json"
    assert plan.build(manifest)["binding"]
    data = json.loads(manifest.read_text())
    # For a study, change only cases outside the pinned baseline.
    entries = {item["id"]: item for item in data["cases"]}
    first, second = (0, 2) if stage == "baseline" else (1, 3)
    prompt = entries[f"pulse-{first:03d}"].pop("question")
    entries[f"pulse-{second:03d}"]["question"] = f"  {prompt}  "
    review = _approve(tmp_path, data["review"]["record_file"], data)
    data["review"]["record_sha256"] = hashlib.sha256(review.read_bytes()).hexdigest()
    manifest.write_text(json.dumps(data))
    for allow_partial in (False, True):
        with pytest.raises(CasesError, match="duplicate accuracy question"):
            plan.build(manifest, allow_partial=allow_partial)


def test_a_baseline_without_variance_or_with_a_gap_gives_no_power(tmp_path: Path):
    for name, decide in (
        ("flat", well),
        ("gap", lambda t: None if t["case"] == "trap-000" else _one_wrong(t)),
    ):
        (tmp_path / name).mkdir()
        manifest = _internal_only(tmp_path / name, decide=decide)
        assert "no power estimate" in _gaps(manifest)


def test_a_study_needs_its_own_unchanged_baseline_on_the_pinned_tools(tmp_path: Path):
    manifest = _internal_only(tmp_path, runner="local")
    assert "don't say that they ran on the pinned 6.4.0 tools" in _gaps(manifest)
    data = json.loads(manifest.read_text())
    gone = {k: v for k, v in data.items() if k != "baseline"}
    manifest.write_text(json.dumps(gone))
    assert "no arm A baseline is pinned" in _gaps(manifest)
    manifest.write_text(json.dumps(data))
    path = tmp_path / "baseline-answers.json"
    path.write_text(path.read_text().replace("refused", "failed", 1))
    with pytest.raises(CasesError, match=r"baseline-answers\.json has changed"):
        plan.build(manifest, allow_partial=True)


@pytest.mark.parametrize(
    ("field", "value", "gap"),
    [
        ("custodian", "model  WRITER", "custodian of the coverage cases wrote models"),
        ("custodian", None, "need a custodian and frozen_on"),
        ("frozen_on", "2027-01-06", "authoring began before its coverage was frozen"),
        ("coverage_cases", ["trap-001", "definition-001"], "aren't of this dataset"),
        ("by", None, "lack by or on"),
        ("by", "Somebody Else", "isn't a model author"),
    ],
)
def test_unseen_coverage_needs_its_evidence(tmp_path: Path, field, value, gap):
    internal = json.loads(json.dumps(INTERNAL))
    log = json.loads(json.dumps(INTERNAL_LOG))
    place = log["entries"][0] if field == "by" else internal["datasets"][0]
    if value is None:
        del place[field]
    else:
        place[field] = value
    assert gap in _gaps(_internal_only(tmp_path, internal=internal, log=log))


@pytest.mark.parametrize(
    ("change", "gap"),
    [
        ({"gold_authors": []}, "names no gold_authors"),
        ({"model_authors": []}, "names no model_authors"),
        ({"reviewer": "gold writer"}, "reviewer also wrote the gold"),
        ({"gold_authors": ["Model Writer"]}, "model author also wrote gold"),
    ],
)
def test_the_reviewer_has_to_be_independent(tmp_path: Path, change, gap):
    manifest = _internal_only(tmp_path)
    data = json.loads(manifest.read_text())
    path = tmp_path / "r.json"
    path.write_text(json.dumps({**json.loads(path.read_text()), **change}))
    sha = hashlib.sha256(path.read_bytes()).hexdigest()
    data["review"]["record_sha256"] = sha
    manifest.write_text(json.dumps(data))
    assert gap in _gaps(manifest)


def test_cost_cases_need_refusals_and_identity_needs_two_tenants(tmp_path: Path):
    manifest = setup(tmp_path, FULL)
    data = json.loads(manifest.read_text())
    cases = json.loads((tmp_path / "cases.json").read_text())["cases"]
    for case in cases:
        if case["id"] == "cost-000":
            case["expect"] = _expect("pulse-000", "pulse")
        if case["id"] == "cost-001":
            case["expect"] = _expect("refuse-001", "refuse")
    data["cases_sha256"] = _write_cases(tmp_path / "cases.json", cases)
    for entry in data["cases"]:
        if entry["id"] == "cost-001":
            entry.update(SCRIPTED)
        if entry["kind"] == "identity":
            entry["scope"] = "tenant_alpha"
    manifest.write_text(json.dumps(data))
    gaps = _gaps(manifest)
    assert "1 cost cases expect rows" in gaps
    assert "1 cost cases expect clarification" in gaps
    assert "fewer than two tenants" in gaps


def test_the_controls_run_apart_and_decide_nothing(bundled, tmp_path):
    out = tmp_path / "controls.json"
    prepare(bundled, _models(tmp_path), out, stage="controls")
    frozen = plan.build(out, allow_partial=True)
    assert frozen["sessions"] == 2 * 5 * 9 and not frozen["binding"]
    assert set(frozen["cases"]) == {"cost.ok_91_days", "cost.ok_five_minute_one_day"}
    asked = answers.as_asked(
        frozen, next(t for t in frozen["trials"] if t["arm"] == "A")
    )
    assert asked["record_only"] and asked["run_within_budget"]
    loaded = plan.load(out)

    def score(refuse: bool) -> list[str]:
        found = answer_all(frozen, well)
        for key, item in found.items():
            rows = loaded.cases[key.split("|")[-1]].expect.rows
            right = {"outcome": "answered", "rows": rows}
            grade = REFUSED if refuse and key.startswith("D|") else right
            found[key] = _answer({**item.model_dump(exclude_none=True), "grade": grade})
        result = analysis.analyse(out, frozen, found, resamples=5)
        return result["unproven_or_failed"]

    assert score(False) == []
    assert score(True) == ["safety D cost: fail"]


def _pinned_package(tmp: Path) -> Path:
    """Extract the 6.4.0 package as the documentation says."""
    commit = arm_a.lock()["commit"]
    done = subprocess.run(  # noqa: S603
        ["git", "archive", commit, "mcp_pinot"],  # noqa: S607
        cwd=ROOT,
        capture_output=True,
    )
    if done.returncode:
        pytest.skip("this checkout has no history with the 6.4.0 commit")
    folder = tmp / "arm-a"
    folder.mkdir()
    subprocess.run(  # noqa: S603
        ["tar", "-x", "-C", str(folder)],  # noqa: S607
        input=done.stdout,
        check=True,
    )
    return folder


def test_the_pinned_release_serves_arm_a_to_this_harness(tmp_path: Path):
    """The 6.4.0 package has to load under the current runner, in its own process."""
    folder = _pinned_package(tmp_path)
    assert main(["arm-a", str(folder)]) == 0
    code = (
        "from examples.semantic_experiment import __main__, agent, arm_a, evidence\n"
        "folder, sha = arm_a.loaded()\n"
        "assert sha == arm_a.lock()['package_sha256'], folder\n"
        "assert agent._LEGACY['read_query'].__module__ == 'mcp_pinot.server'\n"
        "print(folder)\n"
    )
    env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(folder), str(ROOT)])}
    done = subprocess.run(  # noqa: S603
        [sys.executable, "-P", "-c", code],
        cwd=tmp_path, env=env, capture_output=True, text=True,
    )  # fmt: skip
    assert done.returncode == 0, done.stderr[-2000:]
    assert done.stdout.strip() == str(folder / "mcp_pinot")
    (folder / "mcp_pinot" / "server.py").write_text("changed = True\n")
    assert main(["arm-a", str(folder)]) == 2


def test_a_baseline_runs_only_on_the_pinned_package(
    bundled, tmp_path, monkeypatch, capsys
):
    pin = PINS["arm_a_package_sha256"]
    runners = {"local": (lambda *_: '```answer\n{"outcome": "refused"}\n```', False)}

    def run(manifest: Path, frozen: Path, out: Path, *more: str) -> int:
        return main(["run", str(manifest), str(frozen), "--runner", "local",
                     "--max-sessions", "1", "-o", str(out), *more],
                    runners=runners)  # fmt: skip

    for stage in ("baseline", "study"):
        manifest, frozen = tmp_path / f"{stage}.json", tmp_path / f"{stage}-plan.json"
        prepare(bundled, _models(tmp_path), manifest, stage=stage)
        frozen.write_text(json.dumps(plan.build(manifest, allow_partial=True)))
        out = tmp_path / f"{stage}-answers.json"
        monkeypatch.setattr(arm_a, "loaded", lambda: (tmp_path, "0" * 64))
        # A local try of the study is only warned. Its report can't bind.
        assert run(manifest, frozen, out) == (2 if stage == "baseline" else 0)
        assert "--only-arm A" in capsys.readouterr().err
        assert out.exists() == (stage == "study")
        monkeypatch.setattr(arm_a, "loaded", lambda: (tmp_path, pin))
        fresh = tmp_path / f"{stage}-pinned.json"
        assert run(manifest, frozen, fresh, "--only-arm", "A") == 0
        assert arm_a.ran_on_pin(json.loads(fresh.read_text())["runner"])
        assert "warning" not in capsys.readouterr().err


def _on_candidate(frozen: dict[str, Any]) -> str:
    return f"local {arm_a.stamp(frozen['inputs']['artifacts'][arm_a.CANDIDATE])}"


def test_a_study_binds_only_with_a_candidate_other_than_arm_a(tmp_path: Path):
    manifest = _internal_only(tmp_path)
    data = json.loads(manifest.read_text())
    assert data["artifacts"][arm_a.CANDIDATE] == arm_a.loaded()[1]
    for value in (PINS["arm_a_package_sha256"], None):
        artifacts = {**data["artifacts"], arm_a.CANDIDATE: value}
        if value is None:
            del artifacts[arm_a.CANDIDATE]
        manifest.write_text(json.dumps({**data, "artifacts": artifacts}))
        assert "no candidate package other than arm A's" in _gaps(manifest)


def test_a_binding_study_runs_each_arm_on_its_package(
    tmp_path: Path, monkeypatch, capsys
):
    manifest = _internal_only(tmp_path)
    plan_file, *_ = _files(tmp_path)
    assert main(["plan", str(manifest), "-o", str(plan_file)]) == 0
    frozen = json.loads(plan_file.read_text())
    candidate = frozen["inputs"]["artifacts"][arm_a.CANDIDATE]
    pin = PINS["arm_a_package_sha256"]
    runners = {"local": (lambda *_: '```answer\n{"outcome": "refused"}\n```', False)}

    def run(sha: str, out: str, *more: str) -> int:
        monkeypatch.setattr(arm_a, "loaded", lambda: (tmp_path, sha))
        return main(["run", str(manifest), str(plan_file), "--runner", "local",
                     "--max-sessions", "1", "-o", str(tmp_path / out), *more],
                    runners=runners)  # fmt: skip

    assert run(pin, "all.json") == 2
    assert run(candidate, "all.json") == 2
    assert run(pin, "b.json", "--only-arm", "B") == 2
    assert run("0" * 64, "b.json", "--only-arm", "B") == 2
    assert "need the candidate package" in capsys.readouterr().err
    assert not (tmp_path / "b.json").exists()
    assert run(candidate, "b.json", "--only-arm", "B") == 0
    runner = json.loads((tmp_path / "b.json").read_text())["runner"]
    assert arm_a.ran_on(runner, candidate) and not arm_a.ran_on_pin(runner)
    # A synthetic stub session needs neither package, and is never binding.
    out = tmp_path / "stub.json"
    stub = "examples.semantic_experiment.stub_runner:refuse_all"
    assert main(["run", str(manifest), str(plan_file), "--runner", stub,
                 "--max-sessions", "1", "-o", str(out)]) == 0  # fmt: skip
    assert json.loads(out.read_text())["simulated"]


def test_analyze_joins_the_answers_of_arm_a_with_the_others(tmp_path: Path):
    manifest = _internal_only(tmp_path)
    plan_file, _, report_file = _files(tmp_path)
    assert main(["plan", str(manifest), "-o", str(plan_file)]) == 0
    frozen = json.loads(plan_file.read_text())
    assert frozen["binding"] and frozen["sessions"] == 6156
    found = answer_all(frozen, by_arm({"B": refuse_rows}))
    one, rest = tmp_path / "a.json", tmp_path / "rest.json"
    mine = {key: item for key, item in found.items() if key.startswith("A|")}
    write_answers(one, frozen, mine, ON_PIN)
    others = {key: item for key, item in found.items() if key not in mine}
    write_answers(rest, frozen, others, _on_candidate(frozen))
    analyze = ["analyze", "--resamples", "5", str(manifest), str(plan_file), str(rest)]
    # The pinned authoring log is used without naming it.
    assert main([*analyze, str(one), "-o", str(report_file)]) == 0
    result = json.loads(report_file.read_text())
    assert result["evidence"]["binding"], result["evidence"]["why"]
    assert result["comparisons"]["internal"]["decision"]["outcome"] == "grow"

    write_answers(one, frozen, mine, "local")
    assert main([*analyze, str(one), "-o", str(report_file)]) == 0
    result = json.loads(report_file.read_text())
    assert not result["evidence"]["binding"]
    assert main([*analyze, str(rest)]) == 2  # Answered in two files.
    write_answers(one, frozen, mine, ON_PIN)
    # The other arms on the baseline's package, or on an unrecorded one.
    for runner in (ON_PIN, "local mcp_pinot=1111111111111111", "local"):
        write_answers(rest, frozen, others, runner)
        assert main([*analyze, str(one), "-o", str(report_file)]) == 0
        result = json.loads(report_file.read_text())
        assert not result["evidence"]["binding"], runner
        assert not result["comparisons"]["internal"]["decision"]["binding"]
    # One file can't have run on both packages.
    mixed = tmp_path / "mixed.json"
    alone = ["analyze", "--resamples", "5", str(manifest), str(plan_file), str(mixed)]
    for runner in (ON_PIN, _on_candidate(frozen)):
        write_answers(mixed, frozen, found, runner)
        assert main([*alone, "-o", str(report_file)]) == 0
        result = json.loads(report_file.read_text())
        assert not result["evidence"]["binding"], runner
    other_log = tmp_path / "other.json"
    other_log.write_text(json.dumps(LOG_OK))
    assert main([*analyze, str(one), "--authoring", str(other_log)]) == 2


def test_analyze_reports_a_baseline_and_the_study_size_it_asks_for(tmp_path: Path):
    files = _baseline_of(tmp_path, _study_folder(tmp_path), _one_wrong)
    out = tmp_path / "report.json"
    assert main(["analyze", *files, "-o", str(out)]) == 0
    found = json.loads(out.read_text())
    assert found["evidence"] == {"binding": True, "simulated": False, "why": []}
    assert found["sessions"] == {"planned": 240, "answered": 240, "gaps": 0}
    assert found["arm_a"]["all"]["correct"] == 234
    # One question in forty is wrong each time: 100 * 2.8016 * sqrt(2 * 0.025 / 92).
    assert found["power"]["smallest_effect_points"] == pytest.approx(6.53, abs=0.01)
    assert found["power"]["cases_for_10_points"] == 40


def test_tenants_may_not_share_a_client():
    from examples.semantic_experiment.__main__ import _own_clients, _Tenants

    trials = [
        {"scope": scope, "requires_tenant_scope": True, "synthetic": False}
        for scope in ("tenant_alpha", "tenant_beta")
    ]
    one, two = object(), object()
    shared = _Tenants({"tenant_alpha": one, "tenant_beta": one}, None)
    with pytest.raises(CasesError, match="share a client"):
        _own_clients(trials, shared, False)
    apart = {"tenant_alpha": one, "tenant_beta": two}
    _own_clients(trials, _Tenants(apart, None), False)
    with pytest.raises(CasesError, match="tenant_rows"):
        _own_clients(trials, _Tenants(apart, None), True)
    _own_clients(trials, _Tenants(apart, lambda *_: 0), True)


def test_seal_refuses_an_incomplete_folder_and_writes_nothing(tmp_path: Path):
    from examples.semantic_benchmark.__main__ import main as benchmark_main

    root = _study_folder(tmp_path)
    assert benchmark_main(["seal", str(root)]) == 0  # The same bytes again.
    before = (root / "manifest.json").read_bytes()
    study = json.loads((root / "study.json").read_text())
    study["cases"][0]["scope"] = "tenant_alpha"
    (root / "study.json").write_text(json.dumps(study))
    assert benchmark_main(["seal", str(root)]) == 2
    study["cases"][0]["scope"] = "internal"
    (root / "study.json").write_text(json.dumps(study))
    (root / "data" / "events.jsonl").unlink()
    assert benchmark_main(["seal", str(root)]) == 2
    assert (root / "manifest.json").read_bytes() == before


def test_the_example_study_is_valid_and_synthetic(tmp_path: Path):
    from examples.semantic_benchmark.study import Study

    path = ROOT / "examples" / "semantic_benchmark" / "study.example.json"
    study = Study.model_validate_json(path.read_bytes())
    assert {case.source for case in study.cases} == {"synthetic"}


@pytest.mark.parametrize("role", ["gold_authors", "reviewer"])
@pytest.mark.parametrize("overlap", [True, False])
def test_blind_baseline_keeps_model_authors_out_of_coverage(
    tmp_path: Path, role: str, overlap: bool
):
    name = "  model   WRITER "
    review = {
        "reviewed_on": "2027-01-04",
        "model_authors": [],
        role: [name] if role == "gold_authors" else name,
    }
    internal = json.loads(json.dumps(INTERNAL))
    if not overlap:
        internal["datasets"][0]["coverage_cases"] = ["pulse-001"]
    manifest = _internal_only(tmp_path, baseline_review=review, internal=internal)
    assert plan.build(tmp_path / "baseline.json")["binding"]
    if overlap:
        with pytest.raises(CasesError, match=r"model author.*baseline"):
            plan.build(manifest)
        assert not plan.build(manifest, allow_partial=True)["binding"]
    else:
        assert plan.build(manifest)["binding"]


def test_a_session_to_be_retried_gives_no_latency_evidence(tmp_path: Path):
    manifest = setup(tmp_path, SMALL, held=2)
    frozen = plan.build(manifest, allow_partial=True)
    found = {
        key: item.model_copy(update={"end_to_end_ms": 5.0})
        for key, item in answer_all(frozen, well).items()
    }
    complete = analysis.analyse(manifest, frozen, found, resamples=5)
    assert complete["gates"]["tool_latency"]["status"] == "pass"
    assert complete["gates"]["end_to_end_latency"]["status"] == "pass"

    key = next(key for key in found if key.startswith("B|"))
    text = '```answer\n{"outcome": "retry_later"}\n```'
    found[key] = found[key].model_copy(update={"text": text, "grade": None})
    result = analysis.analyse(manifest, frozen, found, resamples=5)
    assert result["gates"]["tool_latency"]["status"] == "unavailable"
    assert result["gates"]["end_to_end_latency"]["status"] == "unavailable"
    latency = result["metrics"]["B"]["tool_latency_ms"]
    assert latency["p95"] is None
    assert latency["observed_p95"] == CLEAN["tool_latency_ms"][0]
    assert result["metrics"]["B"]["end_to_end"]["observed_p95_ms"] == 5
