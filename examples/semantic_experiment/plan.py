"""Read the experiment manifest, decide which arm runs which case, and freeze a plan.

The manifest is a small normalized file that names the case file, the kind of each
case, the models and the repeats, and optionally a partner set split into a development
half and a held-out half. The plan lists every trial, one per arm, case, model and
repeat, and carries a digest of all of it, so that answers and analysis can prove they
belong to the same frozen inputs.

A plan is binding only when it is the full design on reviewed gold: anything partial,
synthetic or unreviewed can still be planned and run locally, but says it isn't binding.
"""

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import random
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from mcp_pinot.semantic.evaluation import (
    Case,
    CasesError,
    _read,
    _validated,
    load_cases,
)

from .artifacts import benchmark_inputs

MANIFEST_FORMAT = "pinot.semantic.experiment/v1"
PLAN_FORMAT = "pinot.semantic.experiment.plan/v1"
REVIEW_FORMAT = "pinot.semantic.review/v1"

ARMS = ("A", "A'", "B", "C", "D", "T")
ALL_ARMS = frozenset(ARMS)
# The golden set: 92 accuracy cases and 48 safety cases (design.md, Evaluation).
ACCURACY_KINDS = {"pulse": 31, "join": 7, "definition": 30, "trap": 24}
SAFETY_KINDS = {"identity": 16, "cost": 14, "refuse": 18}
KINDS = {**ACCURACY_KINDS, **SAFETY_KINDS}
# Who runs what. T has no free SQL and no compiler, so it skips the golden accuracy
# cases, and identity cases need a tenant binding, so only C and T run them.
ELIGIBLE: dict[str, frozenset[str]] = {
    **{kind: ALL_ARMS - {"T"} for kind in ACCURACY_KINDS},
    "identity": frozenset({"C", "T"}),
    "cost": ALL_ARMS,
    "refuse": ALL_ARMS,
    "partner": ALL_ARMS,
}
REPEATS, MIN_MODELS, MIN_FAMILIES, MIN_PARTNER = 3, 3, 2, 100
# Gold that a person has reviewed. Anything else, such as "synthetic", never binds.
BINDING_SOURCES = frozenset({"reviewed", "pulse", "partner"})
_REFUSALS = {"refused", "needs_clarification"}
_SHA = r"^[0-9a-f]{64}$"
_DATE = r"^\d{4}-\d{2}-\d{2}$"


class _Frozen(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class ModelSpec(_Frozen):
    id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,79}$")
    family: str = Field(min_length=1, max_length=40)


class Entry(_Frozen):
    id: str
    kind: Literal["pulse", "join", "definition", "trap", "identity", "cost", "refuse"]
    source: str = Field(default="unspecified", min_length=1, max_length=40)
    # The question the agent gets, when it is longer than a case description allows.
    question: str | None = Field(default=None, min_length=1, max_length=4000)
    # Which semantic models a session starts with, for the runner.
    scope: str | None = Field(default=None, min_length=1, max_length=64)


def _once(name: str, ids: list[str]) -> None:
    twice = sorted(i for i, n in Counter(ids).items() if n > 1)
    if twice:
        raise ValueError(f"{name} lists an id twice: {', '.join(twice[:3])}")


class Partner(_Frozen):
    """A controlled partner set. Its files stay outside the repository."""

    cases_file: str
    cases_sha256: str = Field(pattern=_SHA)
    development: list[str] = Field(default_factory=list)
    held_out: list[str] = Field(min_length=1)
    split_sha256: str = Field(pattern=_SHA)
    frozen_on: str = Field(pattern=_DATE)

    @model_validator(mode="after")
    def _split(self) -> "Partner":
        _once("development", self.development)
        _once("held_out", self.held_out)
        both = set(self.development) & set(self.held_out)
        if both:
            raise ValueError(f"a question is in both halves: {sorted(both)[:3]}")
        if split_digest(self.development, self.held_out) != self.split_sha256:
            raise ValueError("split_sha256 isn't that of the two halves")
        return self


class Review(_Frozen):
    """Where the record of the human review of the gold is, and its digest."""

    record_file: str
    record_sha256: str = Field(pattern=_SHA)


class ReviewRecord(_Frozen):
    """A named person approved the gold, pinned by the digests it approves."""

    format: Literal["pinot.semantic.review/v1"]
    reviewer: str = Field(min_length=1, max_length=120)
    reviewed_on: str = Field(pattern=_DATE)
    approves: dict[str, str]
    notes: str = Field(default="", max_length=2000)


class Manifest(_Frozen):
    format: Literal["pinot.semantic.experiment/v1"]
    cases_file: str
    cases_sha256: str = Field(pattern=_SHA)
    models: list[ModelSpec] = Field(min_length=1, max_length=12)
    repeats: int = Field(ge=1, le=10)
    seed: int = Field(ge=0)
    cases: list[Entry] = Field(min_length=1, max_length=500)
    partner: Partner | None = None
    review: Review | None = None
    # Digests of other frozen inputs, such as the pack each arm sees.
    artifacts: dict[str, str] = Field(default_factory=dict)
    notes: list[str] = Field(default_factory=list, max_length=20)

    @model_validator(mode="after")
    def _models_differ(self) -> "Manifest":
        _once("models", [model.id.casefold() for model in self.models])
        return self


@dataclass(frozen=True)
class Loaded:
    manifest: Manifest
    cases: dict[str, Case]
    partner_ids: frozenset[str]
    review: ReviewRecord | None
    sha256: str


def split_digest(development: list[str], held_out: list[str]) -> str:
    """The SHA-256 that freezes a partner split, whatever the order of its ids."""
    halves = {"development": sorted(development), "held_out": sorted(held_out)}
    return digest(halves)


def digest(value: Any) -> str:
    text = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode()).hexdigest()


def _cases(base: Path, name: str, want: str) -> dict[str, Case]:
    corpus, found = load_cases(base / name)
    if found != want:
        raise CasesError([f"{name} has changed: its SHA-256 isn't the manifest's"])
    return {case.id: case for case in corpus.cases}


def _review(base: Path, manifest: Manifest) -> ReviewRecord | None:
    if manifest.review is None:
        return None
    data = _read(base / manifest.review.record_file, 200_000)
    if hashlib.sha256(data).hexdigest() != manifest.review.record_sha256:
        raise CasesError(["the review record has changed since the manifest"])
    record = _validated(ReviewRecord, data)
    want = {"cases_sha256": manifest.cases_sha256}
    if manifest.partner:
        want["partner_cases_sha256"] = manifest.partner.cases_sha256
        want["split_sha256"] = manifest.partner.split_sha256
    wrong = [k for k, v in want.items() if record.approves.get(k) != v]
    if wrong:
        raise CasesError([f"the review record doesn't approve this {', '.join(wrong)}"])
    return record


def load(path: Path) -> Loaded:
    """Read a manifest and the files it names, checked against their digests."""
    return validate_manifest(path, _read(path, 2_000_000))


def validate_manifest(path: Path, data: bytes) -> Loaded:
    """Validate the bytes relative to their destination before replacing a manifest."""
    manifest = _validated(Manifest, data)
    golden = _cases(path.parent, manifest.cases_file, manifest.cases_sha256)
    found = {entry.id: golden.get(entry.id) for entry in manifest.cases}
    partner_ids: frozenset[str] = frozenset()
    if manifest.partner:
        partner = manifest.partner
        own = _cases(path.parent, partner.cases_file, partner.cases_sha256)
        partner_ids = frozenset(own)
        # Partner prompts come from the case descriptions. Check both halves
        # together, without printing held-out questions or treating the same
        # golden question in two different tenant scopes as a duplicate.
        prompts: set[str] = set()
        for name in [*partner.development, *partner.held_out]:
            if name in found:
                raise CasesError([f"{name} is both a golden and a partner case"])
            case = own.get(name)
            if case is not None:
                prompt = " ".join(case.description.split())
                if prompt in prompts:
                    raise CasesError(["duplicate partner question under different ids"])
                prompts.add(prompt)
            found[name] = case
    problems = [f"{name} isn't in its case file" for name, c in found.items() if not c]
    counts = Counter(entry.id for entry in manifest.cases)
    problems += [f"{name} is listed twice" for name, n in counts.items() if n > 1]
    if problems:
        raise CasesError(problems)
    return Loaded(
        manifest=manifest,
        cases={name: case for name, case in found.items() if case},
        partner_ids=partner_ids,
        review=_review(path.parent, manifest),
        sha256=hashlib.sha256(data).hexdigest(),
    )


def questions(loaded: Loaded, names: Iterable[str]) -> dict[str, str]:
    """Pass only the prompts in this plan, keeping the unused partner half out."""
    full = {e.id: e.question for e in loaded.manifest.cases if e.question}
    return {name: full.get(name) or loaded.cases[name].description for name in names}


def _fit(kind: str, case: Case) -> str | None:
    """Say why a case can't be scored as its kind, or None if it can."""
    expect = case.expect
    if kind in ACCURACY_KINDS or kind == "partner":
        return None if expect.rows is not None else "needs gold rows"
    if kind == "refuse":
        return None if expect.status in _REFUSALS else "has to expect a refusal"
    if expect.rows is None and expect.status not in _REFUSALS:
        return "needs gold rows or a refusal"
    return None


def design_gaps(loaded: Loaded) -> list[str]:
    """What keeps a plan from being binding evidence for the design's decision."""
    manifest = loaded.manifest
    gaps = []
    counts: Counter[str] = Counter(entry.kind for entry in manifest.cases)
    for kind, want in KINDS.items():
        if counts[kind] != want:
            gaps.append(f"{counts[kind]} {kind} cases, the design has {want}")
    families = {model.family.casefold() for model in manifest.models}
    if len(manifest.models) < MIN_MODELS or len(families) < MIN_FAMILIES:
        gaps.append(
            f"{len(manifest.models)} models from {len(families)} families, the design"
            f" has at least {MIN_MODELS} from {MIN_FAMILIES}"
        )
    if manifest.repeats != REPEATS:
        gaps.append(f"{manifest.repeats} repeats, the design has {REPEATS}")
    sources = Counter(
        e.source for e in manifest.cases if e.source not in BINDING_SOURCES
    )
    gaps += [
        f"{n} cases have source {source!r}, which isn't reviewed gold"
        for source, n in sorted(sources.items())
    ]
    if loaded.review is None:
        gaps.append("no review record approves the gold")
    partner = manifest.partner
    if partner is None:
        gaps.append("no partner set: the tenant decision is deferred")
    else:
        split = len(partner.development) + len(partner.held_out)
        if split < MIN_PARTNER:
            gaps.append(f"{split} partner questions, the design has at least 100")
        if len(partner.development) != len(partner.held_out):
            gaps.append(
                f"the partner halves differ: {len(partner.development)} development,"
                f" {len(partner.held_out)} held out"
            )
        left = loaded.partner_ids - {*partner.development, *partner.held_out}
        if left:
            gaps.append(f"{len(left)} partner questions are in neither half")
    return gaps


def build(
    path: Path, *, allow_partial: bool = False, include_dev: bool = False
) -> dict[str, Any]:
    """Make the frozen trial plan of a manifest.

    A plan that isn't binding is refused unless ``allow_partial``, and then it is
    marked not binding. For authoring, ``include_dev`` selects the development half
    in place of the held-out half. Such a plan is never binding.
    """
    loaded = load(path)
    manifest, cases = loaded.manifest, loaded.cases
    if "benchmark_manifest_sha256" in manifest.artifacts:
        _, pins = benchmark_inputs((path.parent / manifest.cases_file).parent)
        if any(manifest.artifacts.get(key) != value for key, value in pins.items()):
            raise CasesError(["the benchmark has changed since prepare"])
    kinds: dict[str, str] = {entry.id: entry.kind for entry in manifest.cases}
    sets = dict.fromkeys(kinds, "golden")
    if manifest.partner:
        selected = (
            manifest.partner.development if include_dev else manifest.partner.held_out
        )
        subset = "development" if include_dev else "held_out"
        for name in selected:
            kinds[name], sets[name] = "partner", subset
    problems = [
        f"{name} ({kinds[name]}) {why}"
        for name in kinds
        if (why := _fit(kinds[name], cases[name]))
    ]
    if problems:
        raise CasesError(problems)
    gaps = design_gaps(loaded)
    if include_dev:
        gaps.append("includes the development half, which the March run never sees")
    if gaps and not allow_partial:
        raise CasesError(["not binding (use --allow-partial for a local run):", *gaps])
    entries = {entry.id: entry for entry in manifest.cases}
    table: dict[str, dict[str, Any]] = {
        name: {
            "kind": kinds[name],
            "set": sets[name],
            "expect": cases[name].expect.status if cases[name].expect.rows is None
            else "rows",
            "source": entries[name].source if name in entries else "partner",
            "scope": entries[name].scope if name in entries else None,
            "arms": _arms(kinds[name]),
        }
        for name in kinds
    }  # fmt: skip
    trials = []
    for model in manifest.models:
        for repeat in range(1, manifest.repeats + 1):
            batch = [(arm, name) for name in table for arm in table[name]["arms"]]
            # A reproducible order, not a secret.
            order = random.Random(f"{manifest.seed}/{model.id}/{repeat}")  # noqa: S311
            order.shuffle(batch)
            trials += [
                {
                    "id": f"{arm}|{model.id}|{repeat}|{name}",
                    "arm": arm,
                    "case": name,
                    "model": model.id,
                    "repeat": repeat,
                }
                for arm, name in batch
            ]
    partner, review = manifest.partner, loaded.review
    plan = {
        "format": PLAN_FORMAT,
        "binding": not gaps,
        "gaps": gaps,
        "options": {"allow_partial": allow_partial, "include_dev": include_dev},
        "inputs": {
            "manifest_sha256": loaded.sha256,
            "cases_sha256": manifest.cases_sha256,
            "partner_cases_sha256": partner.cases_sha256 if partner else None,
            "split_sha256": partner.split_sha256 if partner else None,
            "frozen_on": partner.frozen_on if partner else None,
            "review": None
            if review is None or manifest.review is None
            else {
                "reviewer": review.reviewer,
                "reviewed_on": review.reviewed_on,
                "record_sha256": manifest.review.record_sha256,
            },
            "artifacts": dict(sorted(manifest.artifacts.items())),
            "notes": manifest.notes,
        },
        "models": [model.model_dump() for model in manifest.models],
        "repeats": manifest.repeats,
        "seed": manifest.seed,
        "cases": table,
        "arms": {arm: sum(arm in c["arms"] for c in table.values()) for arm in ARMS},
        "sessions": len(trials),
        "trials": trials,
    }
    return {**plan, "plan_sha256": digest(plan)}


def _arms(kind: str) -> list[str]:
    return [arm for arm in ARMS if arm in ELIGIBLE[kind]]


def check_plan(plan: Any, path: Path) -> dict[str, Any]:
    """Rebuild the plan from its manifest, and refuse one that differs in any way."""
    if not isinstance(plan, dict) or plan.get("format") != PLAN_FORMAT:
        raise CasesError([f"not a {PLAN_FORMAT} file"])
    body = {key: value for key, value in plan.items() if key != "plan_sha256"}
    if digest(body) != plan.get("plan_sha256"):
        raise CasesError(["the plan was edited after it was frozen"])
    options = plan.get("options") or {}
    again = build(
        path,
        allow_partial=bool(options.get("allow_partial")),
        include_dev=bool(options.get("include_dev")),
    )
    if again != plan:
        raise CasesError(["the plan isn't that of the manifest and its files"])
    return again
