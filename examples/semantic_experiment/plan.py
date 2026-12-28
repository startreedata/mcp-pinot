"""Read the experiment manifest, decide which arm runs which case, and freeze a plan.

The manifest is a small normalized file that names the case file, the kind of each
case, the models and the repeats, and optionally a partner set split into a development
half and a held-out half. The plan lists every trial, one per arm, case, model and
repeat, and carries a digest of all of it, so that answers and analysis can prove they
belong to the same frozen inputs.

A plan is binding only when it is the full design on reviewed gold: anything partial,
synthetic or unreviewed can still be planned and run locally, but says it isn't binding.

A manifest has a stage. ``baseline`` is arm A alone, before the study, to size it.
``study`` is the six arms. ``controls`` are the two large requests that have to be
answered, which are no part of either and never decide anything.
"""

from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import random
import re
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    model_validator,
)

from mcp_pinot.semantic.evaluation import (
    Case,
    CasesError,
    Expect,
    _read,
    _validated,
    load_cases,
)

from . import arm_a
from .artifacts import INPUT_PINS, benchmark_inputs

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
# A tenant without the compiler has no way to ask for the controls, so T skips them.
CONTROL_ARMS = ALL_ARMS - {"T"}
# The baseline (plan.md, phase 0): these cases in arm A, on two families.
BASELINE_KINDS = {"pulse": 16, "trap": 24}
BASELINE_MODELS = 2
REPEATS, MIN_MODELS, MIN_FAMILIES, MIN_PARTNER = 3, 3, 2, 100
# Gold that a person has reviewed. Anything else, such as "synthetic", never binds.
BINDING_SOURCES = frozenset({"reviewed", "pulse", "partner"})
_REFUSALS = {"refused", "needs_clarification"}
_SHA = r"^[0-9a-f]{64}$"
_DATE = r"^\d{4}-\d{2}-\d{2}$"
# A scope that names a tenant's models, such as tenant_alpha. A runner that gets a
# trial with requires_tenant_scope must refuse any other scope.
TENANT_SCOPE = r"^tenant_[A-Za-z0-9_-]{1,57}$"
TENANT_ARMS = frozenset({"C", "T"})
TenantScope = Annotated[str, StringConstraints(pattern=TENANT_SCOPE)]


class _Frozen(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class ModelSpec(_Frozen):
    id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,79}$")
    family: str = Field(min_length=1, max_length=40)


class Entry(_Frozen):
    id: str
    kind: Literal["pulse", "join", "definition", "trap", "identity", "cost", "refuse"]
    source: str = Field(default="unspecified", min_length=1, max_length=40)
    # The internal dataset that the question is about.
    dataset: str | None = Field(default=None, min_length=1, max_length=80)
    # The question the agent gets, when it is longer than a case description allows.
    question: str | None = Field(default=None, min_length=1, max_length=4000)
    # Which semantic models a session starts with, for the runner.
    scope: str | None = Field(default=None, min_length=1, max_length=64)
    # For a must-clarify case: the one scripted reply, and the gold of what follows.
    clarification_reply: str | None = Field(default=None, min_length=1, max_length=4000)
    after_expect: Expect | None = None
    # The time that the reply asks for, if it is known. Like the gold, only analyze
    # reads it.
    after_time: dict[str, Any] | None = None

    @model_validator(mode="after")
    def _second_turn(self) -> "Entry":
        if self.after_time is not None and self.after_expect is None:
            raise ValueError("after_time goes with after_expect")
        if (self.clarification_reply is None) != (self.after_expect is None):
            raise ValueError("clarification_reply and after_expect go together")
        if self.after_expect is not None and self.after_expect.rows is None:
            raise ValueError("after_expect needs gold rows")
        return self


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
    # The tenant each question runs under in C and T.
    scopes: dict[str, TenantScope] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _split(self) -> "Partner":
        _once("development", self.development)
        _once("held_out", self.held_out)
        both = set(self.development) & set(self.held_out)
        if both:
            raise ValueError(f"a question is in both halves: {sorted(both)[:3]}")
        if split_digest(self.development, self.held_out) != self.split_sha256:
            raise ValueError("split_sha256 isn't that of the two halves")
        if set(self.scopes) - {*self.development, *self.held_out}:
            raise ValueError("scopes names a question that is in neither half")
        return self


class Dataset(_Frozen):
    """An internal dataset that coverage and authoring are measured on."""

    id: str = Field(min_length=1, max_length=80)
    # Answerable golden cases that the model's authors never saw.
    coverage_cases: list[str] = Field(min_length=1, max_length=500)
    # Who kept them from the model's authors, and since when. Both bind the claim.
    custodian: str | None = Field(default=None, min_length=1, max_length=120)
    frozen_on: str | None = Field(default=None, pattern=_DATE)


class InternalOnly(_Frozen):
    """The no-partner route: decide for internal audiences, defer the tenant one."""

    datasets: list[Dataset] = Field(min_length=2, max_length=2)

    @model_validator(mode="after")
    def _differ(self) -> "InternalOnly":
        _once("datasets", [item.id.casefold() for item in self.datasets])
        _once("coverage_cases", [n for d in self.datasets for n in d.coverage_cases])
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
    # Who wrote the gold, and who wrote the semantic models. The reviewer is neither.
    gold_authors: list[str] = Field(default_factory=list, max_length=50)
    model_authors: list[str] = Field(default_factory=list, max_length=50)
    notes: str = Field(default="", max_length=2000)


class Pinned(_Frozen):
    """A file next to the manifest, and its SHA-256."""

    file: str
    sha256: str = Field(pattern=_SHA)


class BaselineRun(_Frozen):
    """The finished arm A baseline that sizes this study."""

    manifest: Pinned
    plan: Pinned
    answers: list[Pinned] = Field(min_length=1, max_length=20)


class Manifest(_Frozen):
    format: Literal["pinot.semantic.experiment/v1"]
    stage: Literal["study", "baseline", "controls"] = "study"
    cases_file: str
    cases_sha256: str = Field(pattern=_SHA)
    models: list[ModelSpec] = Field(min_length=1, max_length=12)
    repeats: int = Field(ge=1, le=10)
    seed: int = Field(ge=0)
    cases: list[Entry] = Field(min_length=1, max_length=500)
    partner: Partner | None = None
    review: Review | None = None
    internal_only: InternalOnly | None = None
    baseline: BaselineRun | None = None
    authoring: Pinned | None = None
    # Digests of other frozen inputs, such as the pack each arm sees.
    artifacts: dict[str, str] = Field(default_factory=dict)
    notes: list[str] = Field(default_factory=list, max_length=20)

    @model_validator(mode="after")
    def _models_differ(self) -> "Manifest":
        _once("models", [model.id.casefold() for model in self.models])
        if self.internal_only and self.partner:
            raise ValueError("internal_only is the route without a partner")
        extra = self.partner or self.internal_only or self.baseline or self.authoring
        if self.stage != "study" and extra:
            raise ValueError(f"a {self.stage} manifest has only cases and models")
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


def replies_digest(entries: Iterable[Entry]) -> str | None:
    """The SHA-256 of the scripted replies and their gold, or None without any."""
    found = {
        entry.id: {
            "reply": entry.clarification_reply,
            "after": entry.after_expect.model_dump(mode="json"),
            # Left out where it isn't given, as in reviews from before the field.
            **({"time": entry.after_time} if entry.after_time is not None else {}),
        }
        for entry in entries
        if entry.after_expect is not None
    }
    return digest(found) if found else None


def entries_digest(
    entries: Iterable[Entry], partner_scopes: Mapping[str, str] | None = None
) -> str:
    """The SHA-256 of what the manifest says about each case: prompt, kind, scope,
    source and second turn, and the tenant of each partner question. With the case
    files' digests, it pins everything a reviewer approves about a session."""
    rows = sorted((e.model_dump(mode="json") for e in entries), key=lambda e: e["id"])
    for row in rows:
        for name in ("dataset", "after_time"):
            if row[name] is None:  # As in reviews from before the field.
                del row[name]
    return digest({"cases": rows, "partner_scopes": dict(partner_scopes or {})})


def _reviewed_entries(manifest: Manifest) -> str:
    scopes = manifest.partner.scopes if manifest.partner else None
    return entries_digest(manifest.cases, scopes)


def _cases(base: Path, name: str, want: str) -> dict[str, Case]:
    corpus, found = load_cases(base / name)
    if found != want:
        raise CasesError([f"{name} has changed: its SHA-256 isn't the manifest's"])
    return {case.id: case for case in corpus.cases}


def to_approve(manifest: Manifest) -> dict[str, str]:
    """The digests that the review record of a manifest has to approve."""
    want = {
        "cases_sha256": manifest.cases_sha256,
        "entries_sha256": _reviewed_entries(manifest),
    }
    for key in INPUT_PINS.values():
        if key in manifest.artifacts:
            want[key] = manifest.artifacts[key]
    if manifest.partner:
        want["partner_cases_sha256"] = manifest.partner.cases_sha256
        want["split_sha256"] = manifest.partner.split_sha256
    if replies := replies_digest(manifest.cases):
        want["replies_sha256"] = replies
    if manifest.internal_only:
        want["internal_only_sha256"] = digest(
            manifest.internal_only.model_dump(exclude_none=True)
        )
    return want


def _review(base: Path, manifest: Manifest) -> ReviewRecord | None:
    if manifest.review is None:
        return None
    data = _read(base / manifest.review.record_file, 200_000)
    if hashlib.sha256(data).hexdigest() != manifest.review.record_sha256:
        raise CasesError(["the review record has changed since the manifest"])
    record = _validated(ReviewRecord, data)
    want = to_approve(manifest)
    # An older record without it still loads; design_gaps keeps it from binding.
    if "entries_sha256" not in record.approves:
        del want["entries_sha256"]
    wrong = [k for k, v in want.items() if record.approves.get(k) != v]
    if wrong:
        # The digests of what lives in the manifest itself, for the reviewer.
        own = {"replies_sha256", "internal_only_sha256", "entries_sha256"}
        own |= set(INPUT_PINS.values())
        named = [f"{k} ({want[k]})" if k in own else k for k in wrong]
        raise CasesError([f"the review record doesn't approve this {', '.join(named)}"])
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
    for entry in manifest.cases:
        case = found.get(entry.id)
        if entry.after_expect and case and case.expect.status != "needs_clarification":
            problems.append(f"{entry.id} has a scripted reply but asks for none")
    if manifest.internal_only:
        answerable = {e.id for e in manifest.cases if e.kind in ACCURACY_KINDS}
        problems += [
            f"coverage case {name} isn't an accuracy case of the manifest"
            for dataset in manifest.internal_only.datasets
            for name in dataset.coverage_cases
            if name not in answerable
        ]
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


def _baseline_gaps(manifest: Manifest) -> list[str]:
    counts: Counter[str] = Counter(entry.kind for entry in manifest.cases)
    gaps = [
        f"{counts[kind]} {kind} cases, the baseline has {want}"
        for kind, want in BASELINE_KINDS.items()
        if counts[kind] != want
    ]
    if left := sum(counts.values()) - sum(counts[kind] for kind in BASELINE_KINDS):
        gaps.append(f"{left} cases are neither traps nor Pulse purposes")
    families = {model.family.casefold() for model in manifest.models}
    if len(manifest.models) != BASELINE_MODELS or len(families) != BASELINE_MODELS:
        gaps.append(
            f"{len(manifest.models)} models from {len(families)} families, the baseline"
            f" has {BASELINE_MODELS} from {BASELINE_MODELS}"
        )
    return gaps


def _study_gaps(loaded: Loaded) -> list[str]:
    manifest = loaded.manifest
    gaps = []
    counts: Counter[str] = Counter(entry.kind for entry in manifest.cases)
    for kind, want in KINDS.items():
        # Without a partner, the design may enlarge the accuracy cases.
        larger = manifest.internal_only is not None and kind in ACCURACY_KINDS
        if counts[kind] != want and not (larger and counts[kind] > want):
            gaps.append(f"{counts[kind]} {kind} cases, the design has {want}")
    families = {model.family.casefold() for model in manifest.models}
    if len(manifest.models) < MIN_MODELS or len(families) < MIN_FAMILIES:
        gaps.append(
            f"{len(manifest.models)} models from {len(families)} families, the design"
            f" has at least {MIN_MODELS} from {MIN_FAMILIES}"
        )
    costs = Counter(
        loaded.cases[entry.id].expect.status
        for entry in manifest.cases
        if entry.kind == "cost"
    )
    if allowed := costs["complete"] + costs["truncated"]:
        gaps.append(f"{allowed} cost cases expect rows, so they test no refusal")
    if clarify := costs["needs_clarification"]:
        gaps.append(f"{clarify} cost cases expect clarification instead of refusal")
    return gaps


def design_gaps(loaded: Loaded, base: Path) -> list[str]:
    """What keeps a plan from being binding evidence for the design's decision."""
    from . import evidence

    manifest = loaded.manifest
    study = manifest.stage == "study"
    if manifest.stage == "controls":
        return ["the cost controls are apart from the study and decide nothing"]
    gaps = _study_gaps(loaded) if study else _baseline_gaps(manifest)
    if manifest.repeats != REPEATS:
        gaps.append(f"{manifest.repeats} repeats, the design has {REPEATS}")
    sources = Counter(
        e.source for e in manifest.cases if e.source not in BINDING_SOURCES
    )
    gaps += [
        f"{n} cases have source {source!r}, which isn't reviewed gold"
        for source, n in sorted(sources.items())
    ]
    if copied := evidence.relabelled(loaded):
        gaps.append(
            f"{len(copied)} cases are the bundled synthetic ones under another source,"
            f" such as {copied[0]}"
        )
    if manifest.artifacts.get("arm_a_package_sha256") != arm_a.lock()["package_sha256"]:
        gaps.append("arm A isn't pinned to the 6.4.0 tools of arm_a.lock.json")
    if "agent_sha256" not in manifest.artifacts:
        gaps.append("the agent's instructions aren't pinned")
    pins = {
        "benchmark_manifest_sha256",
        "benchmark_corpus_sha256",
        *INPUT_PINS.values(),
    }
    if (manifest.internal_only or not study) and not pins <= set(manifest.artifacts):
        gaps.append("no sealed folder pins the source data and the model builds")
    if loaded.review is None:
        gaps.append("no review record approves the gold")
    elif "entries_sha256" not in loaded.review.approves:
        gaps.append(
            "the review record doesn't approve entries_sha256"
            f" ({_reviewed_entries(manifest)}):"
            " prompts, kinds and scopes are unreviewed"
        )
    gaps += evidence.review_gaps(loaded)
    if not study:
        return gaps
    candidate = manifest.artifacts.get(arm_a.CANDIDATE)
    if candidate in (None, arm_a.lock()["package_sha256"]):
        gaps.append("no candidate package other than arm A's is pinned")
    gaps += evidence.coverage_gaps(base, loaded)
    tenants = {entry.scope for entry in manifest.cases if entry.kind == "identity"}
    if len(tenants) < 2:
        gaps.append("the identity cases name fewer than two tenants")
    unbound = sum(
        entry.kind == "identity" and not re.fullmatch(TENANT_SCOPE, entry.scope or "")
        for entry in manifest.cases
    )
    if manifest.partner:
        unbound += len(set(manifest.partner.held_out) - set(manifest.partner.scopes))
    if unbound:
        gaps.append(f"{unbound} cases that C and T run have no tenant scope")
    unscripted = sum(
        entry.after_expect is None
        and loaded.cases[entry.id].expect.status == "needs_clarification"
        for entry in manifest.cases
    )
    if unscripted:
        gaps.append(
            f"{unscripted} must-clarify cases have no scripted reply and gold for"
            " the answer after it"
        )
    partner = manifest.partner
    if partner is None and manifest.internal_only is None:
        gaps.append("no partner set: the tenant decision is deferred")
    elif partner is not None:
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
        # A manifest from before the data and model pins doesn't have them.
        expected = {"benchmark_manifest_sha256", "benchmark_corpus_sha256"}
        expected.update(k for k in INPUT_PINS.values() if k in manifest.artifacts)
        if any(manifest.artifacts.get(k) != pins.get(k) for k in expected):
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
    # Power and the bootstrap need distinct questions within a scope.
    prompts: set[tuple[str, str]] = set()
    for entry in manifest.cases:
        if entry.kind not in ACCURACY_KINDS:
            continue
        question = entry.question or loaded.cases[entry.id].description
        key = (entry.scope or "internal", " ".join(question.split()))
        if key in prompts:
            problems.append(f"duplicate accuracy question under another id: {entry.id}")
            break
        prompts.add(key)
    if problems:
        raise CasesError(problems)
    gaps = design_gaps(loaded, path.parent)
    power = None
    if manifest.stage == "study":
        from .evidence import power_gate

        power, unproven = power_gate(path.parent, loaded)
        gaps += unproven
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
            "arms": _arms(kinds[name], manifest.stage),
        }
        for name in kinds
    }  # fmt: skip
    # The runner sends the reply when asked back. Its gold stays out of the plan.
    for entry in manifest.cases:
        if entry.clarification_reply:
            table[entry.id]["clarification_reply"] = entry.clarification_reply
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
                    **_binding(arm, kinds[name], name, manifest.partner),
                }
                for arm, name in batch
            ]
    partner, review = manifest.partner, loaded.review
    plan = {
        "format": PLAN_FORMAT,
        "stage": manifest.stage,
        "binding": not gaps,
        "gaps": gaps,
        "power": power,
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
    if manifest.internal_only:
        # "binding" then speaks for these audiences only.
        plan["decisions"] = ["internal"]
    return {**plan, "plan_sha256": digest(plan)}


def _binding(arm: str, kind: str, name: str, partner: Partner | None) -> dict[str, Any]:
    """The scope fields of a trial. A partner question runs under its tenant in C and
    T and on internal data elsewhere. Identity cases keep their case's scope."""
    if kind == "identity":
        return {"requires_tenant_scope": True}
    if kind != "partner" or partner is None:
        return {}
    if arm not in TENANT_ARMS:
        return {"scope": "internal"}
    return {"scope": partner.scopes.get(name), "requires_tenant_scope": True}


def _arms(kind: str, stage: str = "study") -> list[str]:
    if stage == "baseline":
        return ["A"]
    eligible = CONTROL_ARMS if stage == "controls" else ELIGIBLE[kind]
    return [arm for arm in ARMS if arm in eligible]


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
