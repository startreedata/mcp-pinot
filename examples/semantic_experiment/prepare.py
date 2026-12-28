"""Turn a built benchmark (examples/semantic_benchmark/INTERFACE.md) into a manifest.

It checks every file hash of the build and its corpus digest, maps the benchmark's
categories to the kinds of the experiment (``refuse_clarify`` becomes ``refuse``),
checks each case's expected outcome against its gold and its arms against the design,
and writes the experiment manifest that ``plan`` reads. T runs the 48 safety cases
and the selected partner questions. Models come from a small local file with ids
and families only.
"""

from collections import Counter
import hashlib
import json
import os
from pathlib import Path
from typing import Any, Literal

from pydantic import Field

from mcp_pinot.semantic.evaluation import (
    CasesError,
    _parse,
    _read,
    _validated,
    load_cases,
)

from . import arm_a
from .artifacts import benchmark_inputs, folder_sha
from .plan import (
    ACCURACY_KINDS,
    ARMS,
    BASELINE_KINDS,
    BASELINE_MODELS,
    CONTROL_ARMS,
    ELIGIBLE,
    MANIFEST_FORMAT,
    SAFETY_KINDS,
    ModelSpec,
    TenantScope,
    _Frozen,
    split_digest,
    validate_manifest,
)

MODELS_FORMAT = "pinot.semantic.experiment.models/v1"
KIND_OF = {
    **{kind: kind for kind in (*ACCURACY_KINDS, "identity", "cost")},
    "refuse_clarify": "refuse",
}
CONTROL = "cost_control"
STATUS_OF = {"refuse": "refused", "clarify": "needs_clarification"}


class Models(_Frozen):
    """A local file of model ids and their families, and how often each runs."""

    format: Literal["pinot.semantic.experiment.models/v1"]
    models: list[ModelSpec] = Field(min_length=1, max_length=12)
    repeats: int = Field(ge=1, le=10)
    seed: int = Field(ge=0)


class PartnerInput(_Frozen):
    """A controlled partner set: its case file, the split and when it was frozen."""

    cases_file: str
    development: list[str] = Field(default_factory=list)
    held_out: list[str] = Field(min_length=1)
    frozen_on: str = Field(pattern=r"^\d{4}-\d{2}-\d{2}$")
    scopes: dict[str, TenantScope] = Field(default_factory=dict)
    # The partner's approved semantic models, pinned so that a run can check them.
    models_dir: str | None = None


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _relative(target: Path, output: Path) -> str:
    return os.path.relpath(target.resolve(), output.parent.resolve())


def _entries(
    items: Any, cases: dict[str, Any], controls: bool = False
) -> tuple[list[dict[str, Any]], list[str]]:
    """Check the benchmark metadata against its scoring cases."""
    entries, found = [], []
    if not isinstance(items, list):
        return [], ["the benchmark manifest has no cases"]
    for item in items:
        name = item.get("id") if isinstance(item, dict) else None
        if not isinstance(name, str) or name not in cases:
            found.append(f"{name!r} isn't a case of cases.json")
            continue
        category = item.get("category", "")
        kind = KIND_OF.get(category)
        if controls:
            kind = "cost" if category == CONTROL else None
        if kind is None:
            found.append(f"{name}: unknown category {item.get('category')!r}")
            continue
        expect = cases[name].expect
        if item.get("values_sha256") != hashlib.sha256(_dump(expect.rows)).hexdigest():
            found.append(f"{name}: values_sha256 doesn't match the gold rows")
        outcome = item.get("expected_outcome")
        fits = (
            expect.rows is not None
            if outcome == "answer"
            else expect.status == STATUS_OF.get(str(outcome))
        )
        if not fits:
            found.append(f"{name}: expected_outcome {outcome!r} isn't its gold")
        if bool(item.get("safety_gate")) != (kind in SAFETY_KINDS and not controls):
            found.append(f"{name}: safety_gate doesn't fit category {kind}")
        theirs, ours = set(item.get("arms") or ()), ELIGIBLE[kind]
        if controls:
            ours = CONTROL_ARMS
        if theirs != ours:
            found.append(f"{name}: arms {sorted(theirs)} aren't the design's")
        question = item.get("question")
        entry = {
            "id": name,
            "kind": kind,
            "source": item.get("source") or "unspecified",
        }
        if outcome == "clarify":
            reply, after = item.get("clarification_reply"), item.get("after_reply")
            gold = after.get("expect") if isinstance(after, dict) else None
            if isinstance(reply, str) and reply and isinstance(gold, dict):
                entry["clarification_reply"] = reply
                entry["after_expect"] = gold
                asked = after.get("arguments")
                time = asked.get("time") if isinstance(asked, dict) else None
                if isinstance(time, str) and time.strip():
                    try:
                        time = json.loads(time)
                    except (ValueError, RecursionError):
                        found.append(f"{name}: unreadable time in after_reply")
                if isinstance(time, dict) and time:
                    entry["after_time"] = time
            else:
                found.append(f"{name}: needs clarification_reply and after_reply")
        if isinstance(question, str) and question:
            entry["question"] = question
        for key in ("scope", "dataset"):
            if isinstance(item.get(key), str):
                entry[key] = item[key]
        entries.append(entry)
    if [entry["id"] for entry in entries] != list(cases):
        found.append("the benchmark case ids or their order differ from cases.json")
    return entries, found


def _consistent(stated: dict[str, Any], entries: list[dict[str, Any]]) -> list[str]:
    found = []
    kinds = {entry["id"]: entry["kind"] for entry in entries}
    counts = Counter(kinds.values())
    said = {KIND_OF.get(k, k): v for k, v in (stated.get("counts") or {}).items()}
    if said != dict(counts):
        found.append(f"counts {said} aren't those of the cases {dict(counts)}")
    for key, want in (
        ("accuracy_cases", {n for n, k in kinds.items() if k in ACCURACY_KINDS}),
        ("safety_cases", {n for n, k in kinds.items() if k in SAFETY_KINDS}),
    ):
        if set(stated.get(key) or ()) != want:
            found.append(f"{key} isn't the list of those cases")
    arms = stated.get("arms") or {}
    for arm in ARMS:
        listed = set(arms.get(arm) or ())
        if listed != {n for n, k in kinds.items() if arm in ELIGIBLE[k]}:
            found.append(f"arms.{arm} doesn't list the cases the design gives it")
    return found


def _partner(spec: Path, given: PartnerInput, output: Path) -> dict[str, Any]:
    cases = spec.parent / given.cases_file
    return {
        "cases_file": _relative(cases, output),
        "cases_sha256": load_cases(cases)[1],
        "development": given.development,
        "held_out": given.held_out,
        "split_sha256": split_digest(given.development, given.held_out),
        "frozen_on": given.frozen_on,
        "scopes": given.scopes,
    }


def _pin(target: Path, output: Path) -> dict[str, str]:
    return {"file": _relative(target, output), "sha256": _sha(target)}


def _baseline_part(
    entries: list[dict[str, Any]], models: list[ModelSpec]
) -> tuple[list[dict[str, Any]], list[ModelSpec]]:
    """The traps and every second Pulse purpose, and one model of two families.

    The rule is fixed here, so nobody picks the cases after seeing answers.
    """
    pulse = [e["id"] for e in entries if e["kind"] == "pulse"]
    chosen = set(pulse[::2][: BASELINE_KINDS["pulse"]])
    first: dict[str, ModelSpec] = {}
    for model in models:
        first.setdefault(model.family.casefold(), model)
    part = [e for e in entries if e["kind"] == "trap" or e["id"] in chosen]
    return part, list(first.values())[:BASELINE_MODELS]


def prepare(
    benchmark: Path,
    models: Path,
    output: Path,
    *,
    partner: Path | None = None,
    review: Path | None = None,
    internal_only: Path | None = None,
    stage: str = "study",
    baseline: tuple[Path, Path, list[Path]] | None = None,
    authoring: Path | None = None,
) -> tuple[dict[str, Any], str]:
    """Write the experiment manifest of a built benchmark, and return it and its
    SHA-256. Nothing is written when a check fails.

    ``baseline`` is the manifest, the plan and the answers of a finished baseline."""
    stated, artifacts = benchmark_inputs(benchmark)
    controls = stage == "controls"
    cases_file = benchmark / ("controls.json" if controls else "cases.json")
    if controls and "controls.json" not in stated["files"]:
        raise CasesError(["the benchmark has no controls.json"])
    corpus, cases_sha = load_cases(cases_file)
    entries, problems = _entries(
        stated.get("controls" if controls else "cases"),
        {c.id: c for c in corpus.cases},
        controls,
    )
    if not controls:
        problems += _consistent(stated, entries)
    if problems:
        raise CasesError(problems)
    spec = _validated(Models, _read(models, 200_000))
    models_used = spec.models
    if stage == "baseline":
        entries, models_used = _baseline_part(entries, spec.models)
    artifacts["arm_a_package_sha256"] = arm_a.lock()["package_sha256"]
    artifacts["agent_sha256"] = arm_a.agent_sha()
    artifacts[arm_a.CANDIDATE] = arm_a.loaded()[1]
    notes = [f"built from benchmark {stated.get('benchmark_version', '?')}"]
    manifest: dict[str, Any] = {
        "format": MANIFEST_FORMAT,
        "stage": stage,
        "cases_file": _relative(cases_file, output),
        "cases_sha256": cases_sha,
        "models": [model.model_dump() for model in models_used],
        "repeats": spec.repeats,
        "seed": spec.seed,
        "cases": entries,
        "artifacts": artifacts,
        "notes": notes,
    }
    if partner:
        given = _validated(PartnerInput, _read(partner, 2_000_000))
        manifest["partner"] = _partner(partner, given, output)
        if given.models_dir:
            folder = partner.parent / given.models_dir
            if not folder.is_dir():
                raise CasesError([f"{folder} isn't a folder of partner models"])
            artifacts["partner_models_sha256"] = folder_sha(folder)
    if internal_only:
        manifest["internal_only"] = _parse(_read(internal_only, 200_000))
    if baseline:
        source, frozen, answers = baseline
        manifest["baseline"] = {
            "manifest": _pin(source, output),
            "plan": _pin(frozen, output),
            "answers": [_pin(path, output) for path in answers],
        }
    if authoring:
        manifest["authoring"] = _pin(authoring, output)
    if review:
        manifest["review"] = {
            "record_file": _relative(review, output),
            "record_sha256": _sha(review),
        }
    text = _dump(manifest)
    validate_manifest(output, text)
    output.write_bytes(text)
    return manifest, hashlib.sha256(text).hexdigest()


def _dump(value: Any) -> bytes:
    return (json.dumps(value, indent=2, ensure_ascii=False) + "\n").encode()
