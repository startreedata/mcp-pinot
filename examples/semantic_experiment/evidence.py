"""What a study needs before it may decide: the arm A baseline, and who wrote what.

The baseline is 24 traps and 16 Pulse purposes, in arm A only, on two model families
with three repeats: 240 sessions. Its variance gives the smallest gain that the study
can detect. The study pins the baseline's manifest, plan and answers, and the gate
works that figure out again from them, so a report can't be edited to pass.
"""

from collections.abc import Mapping, Sequence
from datetime import date
import hashlib
import math
from pathlib import Path
import statistics
from typing import Any

from mcp_pinot.semantic.evaluation import CasesError, _parse, _read

from . import arm_a
from .analysis import GAPS, _summary, label, load_authoring, smallest_effect
from .answers import Answer, load_answers, recorded_runner
from .artifacts import INPUT_PINS
from .plan import ACCURACY_KINDS, KINDS, Loaded, Pinned, check_plan, load

BASELINE_REPORT = "pinot.semantic.experiment.baseline/v1"
MOST_EFFECT_POINTS = 10
UNPINNED = "arm A's answers don't say that they ran on the pinned 6.4.0 tools"


def read_answers(
    paths: Sequence[Path], plan: Mapping[str, Any]
) -> tuple[dict[str, Answer], bool, bool, bool]:
    """Join the answers files of a plan. Arm A runs in a process of its own.

    Also returns whether any file is simulated, whether every one with answers of
    arm A says that it ran on the pinned package, and whether every one with answers
    of another arm says that it ran on the candidate package. A file with both can't
    do both.
    """
    found: dict[str, Answer] = {}
    simulated, pinned, matched = False, True, True
    candidate = plan["inputs"]["artifacts"].get(arm_a.CANDIDATE)
    if candidate == arm_a.lock()["package_sha256"]:
        candidate = None
    for path in paths:
        own, pretend = load_answers(path, plan)
        if twice := set(found) & set(own):
            raise CasesError([f"{path}: {min(twice)} is also in another answers file"])
        if any(trial.startswith("A|") for trial in own):
            pinned = pinned and arm_a.ran_on_pin(recorded_runner(path))
        if any(not trial.startswith("A|") for trial in own):
            matched = matched and bool(
                candidate and arm_a.ran_on(recorded_runner(path), candidate)
            )
        simulated = simulated or pretend
        found |= own
    return found, simulated, pinned, matched


def baseline_report(
    loaded: Loaded,
    plan: Mapping[str, Any],
    answers: Mapping[str, Answer],
    *,
    simulated: bool,
    pinned: bool,
) -> dict[str, Any]:
    """Arm A's results, their variance, and the study size that it asks for."""
    marks: dict[str, list[str]] = {name: [] for name in plan["cases"]}
    by_model: dict[str, dict[str, list[str]]] = {}
    for trial in plan["trials"]:
        name = trial["case"]
        mark = label(loaded.cases[name], answers.get(trial["id"]), "A")
        marks[name].append(mark)
        by_model.setdefault(trial["model"], {}).setdefault(name, []).append(mark)
    gaps = sum(mark in GAPS for row in marks.values() for mark in row)
    why = [f"plan: {gap}" for gap in plan["gaps"]]
    if simulated:
        why.append("the answers are simulated, not an agent's")
    if not pinned:
        why.append(UNPINNED)
    if gaps:
        why.append(f"{gaps} sessions are missing, ungraded or to be retried")
    power: dict[str, Any] = {"status": "unavailable"}
    rates = [row.count("correct") / len(row) for row in marks.values()]
    spread = statistics.stdev(rates) if len(rates) > 1 else 0.0
    if gaps:
        power["why"] = "some sessions have no grade"
    elif not spread:
        power["why"] = "every question scored the same, so there is no variance to use"
    else:
        design = sum(KINDS[kind] for kind in ACCURACY_KINDS)
        power = {
            "status": "estimate",
            "question_sd": round(spread, 6),
            "design_cases": design,
            "smallest_effect_points": round(smallest_effect(spread, design), 2),
            # smallest_effect falls with the square root of the number of questions.
            "cases_for_10_points": math.ceil(
                (smallest_effect(spread, 1) / MOST_EFFECT_POINTS) ** 2
            ),
        }
    kinds = {name: entry["kind"] for name, entry in plan["cases"].items()}
    return {
        "format": BASELINE_REPORT,
        "plan_sha256": plan["plan_sha256"],
        "evidence": {"binding": not why, "simulated": simulated, "why": why},
        "sessions": {
            "planned": plan["sessions"],
            "answered": len(answers),
            "gaps": gaps,
        },
        "arm_a": {
            "all": _summary(marks, marks),
            **{
                kind: _summary(marks, [n for n in marks if kinds[n] == kind])
                for kind in ("trap", "pulse")
            },
            "models": {model: _summary(own, own) for model, own in by_model.items()},
        },
        "power": power,
    }


def pinned_file(base: Path, pin: Pinned) -> Path:
    path = base / pin.file
    if hashlib.sha256(_read(path, 64_000_000)).hexdigest() != pin.sha256:
        raise CasesError([f"{pin.file} has changed since the manifest"])
    return path


def power_gate(base: Path, loaded: Loaded) -> tuple[dict[str, Any] | None, list[str]]:
    """Whether each comparison of a study can detect ten points, and what it lacks."""
    manifest = loaded.manifest
    if manifest.baseline is None:
        return None, ["no arm A baseline is pinned: the study's power is unknown"]
    pins = manifest.baseline
    source = pinned_file(base, pins.manifest)
    plan = check_plan(_parse(_read(pinned_file(base, pins.plan), 64_000_000)), source)
    if plan["stage"] != "baseline":
        raise CasesError([f"{pins.plan.file} isn't a baseline plan"])
    answers, simulated, on_pin, _ = read_answers(
        [pinned_file(base, pin) for pin in pins.answers], plan
    )
    own = load(source)
    report = baseline_report(own, plan, answers, simulated=simulated, pinned=on_pin)
    gaps = [f"baseline: {why}" for why in report["evidence"]["why"]]
    if manifest.internal_only and loaded.review and own.review:
        coverage = {
            case
            for dataset in manifest.internal_only.datasets
            for case in dataset.coverage_cases
        }
        seen = _people([own.review.reviewer, *own.review.gold_authors])
        if coverage.intersection(own.cases) and seen & _people(
            loaded.review.model_authors
        ):
            gaps.append(
                "a model author wrote or reviewed baseline gold for blind coverage"
            )
    entries = {entry.id: entry for entry in manifest.cases}
    moved = [
        entry.id
        for entry in own.manifest.cases
        if entries.get(entry.id) != entry
        or loaded.cases[entry.id] != own.cases[entry.id]
    ]
    if moved:
        gaps.append(
            f"baseline: {len(moved)} of its cases aren't the study's, such as"
            f" {moved[0]}"
        )
    if not {m.id for m in own.manifest.models} <= {m.id for m in manifest.models}:
        gaps.append("baseline: it ran a model that the study doesn't have")
    key = "agent_sha256"
    if own.manifest.artifacts.get(key) != manifest.artifacts.get(key):
        gaps.append("baseline: it ran another version of the agent's instructions")
    for prefix, key in INPUT_PINS.items():
        if own.manifest.artifacts.get(key) != manifest.artifacts.get(key):
            gaps.append(f"baseline: its {prefix} files aren't the study's")
    held = len(manifest.partner.held_out) if manifest.partner else 0
    golden = sum(entry.kind in ACCURACY_KINDS for entry in manifest.cases)
    sizes = {"internal": golden + held} | ({"tenant": held} if held else {})
    power = report["power"]
    found: dict[str, Any] = {
        "baseline_plan_sha256": plan["plan_sha256"],
        "limit_points": MOST_EFFECT_POINTS,
        "audiences": {},
    }
    if power["status"] != "estimate":
        gaps.append(f"baseline: no power estimate: {power['why']}")
        return {**found, "status": "unavailable"}, gaps
    small = False
    for audience, cases in sizes.items():
        # Round once here. The gate itself compares against the needed count.
        points = smallest_effect(power["question_sd"], cases)
        enough = cases >= power["cases_for_10_points"]
        found["audiences"][audience] = {
            "cases": cases,
            "smallest_effect_points": round(points, 2),
            "cases_for_10_points": power["cases_for_10_points"],
            "status": "pass" if enough else "fail",
        }
        if not enough:
            small = True
            gaps.append(
                f"power: {cases} {audience} questions detect {points:.1f} points at 80"
                f" percent power; {power['cases_for_10_points']} are needed for"
                f" {MOST_EFFECT_POINTS}"
            )
    return {**found, "status": "fail" if small else "pass"}, gaps


def _people(names: Sequence[str]) -> set[str]:
    return {" ".join(name.split()).casefold() for name in names}


def review_gaps(loaded: Loaded) -> list[str]:
    """What the review record doesn't say about who wrote and who checked the gold."""
    record, study = loaded.review, loaded.manifest.stage == "study"
    if record is None:
        return []  # design_gaps says so.
    gold, models = _people(record.gold_authors), _people(record.model_authors)
    gaps = []
    if not gold:
        gaps.append("the review record names no gold_authors")
    if study and not models:
        gaps.append("the review record names no model_authors")
    if _people([record.reviewer]) & (gold | models):
        gaps.append("the reviewer also wrote the gold or the models")
    return gaps


def coverage_gaps(base: Path, loaded: Loaded) -> list[str]:
    """What the internal route lacks to call its coverage questions unseen."""
    manifest = loaded.manifest
    if manifest.internal_only is None:
        return []
    record = loaded.review
    models = _people(record.model_authors) if record else set()
    gold = _people(record.gold_authors) if record else set()
    gaps = []
    if models & gold:
        gaps.append("a model author also wrote gold, so has seen coverage questions")
    entries = []
    if manifest.authoring is None:
        gaps.append("no authoring log is pinned")
    else:
        log, _ = load_authoring(pinned_file(base, manifest.authoring))
        entries = log.entries
    of = {entry.id: entry.dataset for entry in manifest.cases}
    for dataset in manifest.internal_only.datasets:
        name = dataset.id
        if other := [n for n in dataset.coverage_cases if of[n] != name]:
            gaps.append(
                f"{name}: {len(other)} coverage cases aren't of this dataset, such as"
                f" {other[0]}"
            )
        if dataset.custodian is None or dataset.frozen_on is None:
            gaps.append(f"{name}: coverage_cases need a custodian and frozen_on")
            continue
        if _people([dataset.custodian]) & models:
            gaps.append(f"{name}: the custodian of the coverage cases wrote models")
        logged = [item for item in entries if item.dataset == name]
        if manifest.authoring and not logged:
            gaps.append(f"{name}: the authoring log has no entries")
        unsigned = [item for item in logged if item.by is None or item.on is None]
        if unsigned:
            gaps.append(f"{name}: {len(unsigned)} authoring entries lack by or on")
        if {i for item in logged if item.by for i in _people([item.by])} - models:
            gaps.append(f"{name}: someone in the authoring log isn't a model author")
        frozen = date.fromisoformat(dataset.frozen_on)
        if any(item.on and date.fromisoformat(item.on) < frozen for item in logged):
            gaps.append(f"{name}: authoring began before its coverage was frozen")
    return gaps


def relabelled(loaded: Loaded) -> list[str]:
    """Bundled synthetic cases that a manifest calls reviewed."""
    from examples.semantic_benchmark.build import CASES, CONTROLS

    from mcp_pinot.semantic.evaluation import Expect

    from .prepare import _dump

    bundled = {
        (
            entry.question,
            Expect.model_validate_json(_dump(entry.expect)).model_dump_json(),
        )
        for entry in (*CASES, *CONTROLS)
    }
    return [
        entry.id
        for entry in loaded.manifest.cases
        if entry.source != "synthetic"
        and (
            entry.question or loaded.cases[entry.id].description,
            loaded.cases[entry.id].expect.model_dump_json(),
        )
        in bundled
    ]
