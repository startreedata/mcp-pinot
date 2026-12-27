"""Replay frozen requests on the semantic tools, and score recorded agent answers.

``evaluate`` sends each request of a case file to the tools of the layer, on a real
Pinot, and compares the result with what the case expects. It is a deterministic
replay of tool calls, not a test of an agent. ``score`` reads the final answers that
agents gave to the same cases, recorded elsewhere, and counts them. See
docs/semantic-evaluation.md.
"""

import argparse
from collections import Counter, deque
from collections.abc import Mapping, Sequence
from fractions import Fraction
import hashlib
import json
import math
from pathlib import Path
import sys
from typing import Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictFloat,
    StrictInt,
    StrictStr,
    ValidationError,
    field_validator,
    model_validator,
)

from .deadlines import agent_budget
from .engine import Pinot
from .request import TOOLS, misfits, place_of
from .results import Result, invalid
from .service import VERIFIED, Service

REPORT_FORMAT = "pinot.semantic.report/v1"
SCORE_FORMAT = "pinot.semantic.score/v1"
# Exit codes: 1 for a case that fails, 2 for a file that can't be used.
MISMATCH, UNUSABLE = 1, 2

_MOST_BYTES = 2_000_000
_MOST_CASES = 500
_MAX_SAFE_INTEGER = (1 << sys.float_info.mant_dig) - 1
# Bounds of what a report says.
_PROBLEMS, _FAILURES, _LINES, _CLIP = 8, 25, 20, 160
_NO_NUMBERS = {"refused", "needs_clarification", "incomplete"}
_ANSWERED = {"complete", "truncated"}
_NOT_NUMBERS = {"nan", "inf", "+inf", "-inf", "infinity", "+infinity", "-infinity"}
_MISSING = object()

Cell = StrictBool | StrictInt | StrictFloat | StrictStr | None
Table = list[list[Cell]]


class CasesError(ValueError):
    """A file that can't be used. It says what is wrong, but not more than a few."""

    def __init__(self, problems: Sequence[str]) -> None:
        shown = [*problems[:_LINES]]
        if len(problems) > _LINES:
            shown.append(f"and {len(problems) - _LINES} more")
        super().__init__("\n".join(shown))
        self.problems = shown


class _Frozen(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class Expect(_Frozen):
    """What a result has to be. What isn't written here isn't checked."""

    status: Literal[
        "complete",
        "truncated",
        "incomplete",
        "refused",
        "needs_clarification",
        "planned",
    ]
    # The codes of the reasons for a refusal, of the open questions, or of the failure.
    reasons: list[str] = Field(default_factory=list)
    clarifications: list[str] = Field(default_factory=list)
    incomplete: str = ""
    # Words that the messages of a refusal, or its questions, have to contain.
    message_contains: list[str] = Field(default_factory=list)
    columns: list[str] | None = None
    rows: Table | None = None
    ordered: bool = True
    # How far a number that is written with a fraction may be from the result.
    tolerance: float = Field(default=0, ge=0, allow_inf_nan=False)
    # Values of the content, by path such as time.data_through or datasets.0.id.
    fields: dict[str, Cell] = Field(default_factory=dict)
    absent: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _says_something(self) -> "Expect":
        """Refuse a case that any result could pass."""
        status = self.status
        if (self.rows is None) != (self.columns is None):
            raise ValueError("write columns and rows together")
        if self.rows is not None and self.columns is not None:
            if status not in {"complete", "truncated"}:
                raise ValueError(f"a {status} result has no rows")
            if not all(self.columns) or len(set(self.columns)) != len(self.columns):
                raise ValueError("columns need unique names")
            if any(len(row) != len(self.columns) for row in self.rows):
                raise ValueError("each row needs a cell for each column")
        for cell in [*self.fields.values(), *(c for r in self.rows or () for c in r)]:
            is_text = isinstance(cell, str) and cell.casefold() in _NOT_NUMBERS
            if is_text or (isinstance(cell, float) and not math.isfinite(cell)):
                raise ValueError("a cell can't be NaN or infinite")
        needed = {
            "complete": self.rows is not None or self.fields,
            "truncated": self.rows is not None or self.fields,
            "planned": self.fields,
            "refused": self.reasons,
            "needs_clarification": self.clarifications,
            "incomplete": self.incomplete,
        }[status]
        if not needed:
            raise ValueError(f"a {status} result needs more than its status")
        for name, kinds in (
            ("reasons", ("refused",)),
            ("clarifications", ("refused", "needs_clarification")),
            ("incomplete", ("incomplete",)),
        ):
            if getattr(self, name) and status not in kinds:
                raise ValueError(f"{name} only go with {' or '.join(kinds)}")
        if self.message_contains and (
            status not in _NO_NUMBERS or not all(self.message_contains)
        ):
            raise ValueError("message_contains takes words, for a result without rows")
        if not all(all(path.split(".")) for path in [*self.fields, *self.absent]):
            raise ValueError("a path is names or numbers, joined with dots")
        return self


class Case(_Frozen):
    """One request, and what its result has to be."""

    id: str = Field(pattern=r"^[a-z0-9][a-z0-9_.-]{0,63}$")
    description: str = Field(min_length=1, max_length=300)
    tool: str
    arguments: dict[str, Any]
    expect: Expect

    @field_validator("tool")
    @classmethod
    def _is_a_tool(cls, tool: str) -> str:
        if tool not in TOOLS:
            raise ValueError(f"use one of {', '.join(TOOLS)}")
        return tool


class Corpus(_Frozen):
    """The cases of a file."""

    format: Literal["pinot.semantic.eval/v1"]
    cases: list[Case] = Field(min_length=1, max_length=_MOST_CASES)

    @model_validator(mode="after")
    def _ids_differ(self) -> "Corpus":
        counts = Counter(case.id for case in self.cases)
        if twice := [name for name, number in counts.items() if number > 1]:
            raise ValueError(f"case ids are unique, but {', '.join(twice[:5])} isn't")
        return self


def _read(path: Path, most: int) -> bytes:
    data = path.read_bytes()
    if len(data) > most:
        raise CasesError([f"{path.name} has more than {most} bytes"])
    return data


def _parse(data: bytes) -> Any:
    try:
        return json.loads(
            data.decode("utf-8-sig"),
            object_pairs_hook=_no_twice,
            parse_constant=_no_constant,
            parse_float=_finite_float,
        )
    except (ValueError, RecursionError) as error:
        raise CasesError([f"not valid JSON: {error}"]) from None


def _validated[Part: BaseModel](model: type[Part], data: bytes) -> Part:
    """Read JSON into a model, after the checks that the model can't make."""
    _parse(data)
    try:
        return model.model_validate_json(data.removeprefix(b"\xef\xbb\xbf"))
    except ValidationError as error:
        found = error.errors(include_url=False, include_input=False)
        lines = {f"{place_of(item['loc'])}: {item['msg']}": 0 for item in found}
        raise CasesError([*lines]) from None


def load_cases(path: Path) -> tuple[Corpus, str]:
    """Read the cases of a file, and the SHA-256 of the file as it is."""
    data = _read(path, _MOST_BYTES)
    return _validated(Corpus, data), hashlib.sha256(data).hexdigest()


def _no_twice(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    found: dict[str, Any] = {}
    for key, value in pairs:
        if key in found:
            raise ValueError(f"{key} is written twice in an object")
        found[key] = value
    return found


def _finite_float(text: str) -> float:
    # Exponents such as 1e999 overflow even though JSON accepts the syntax.
    value = float(text)
    if not math.isfinite(value):
        raise ValueError("a number is outside the finite float range")
    return value


def _no_constant(name: str) -> Any:
    raise ValueError(f"{name} is not a number in JSON")


# Comparing.


def _at(content: Any, path: str) -> Any:
    """Find a value by its path, or say that there is none."""
    for step in path.split("."):
        if isinstance(content, Mapping) and step in content:
            content = content[step]
        elif isinstance(content, list) and step.isdigit() and int(step) < len(content):
            content = content[int(step)]
        else:
            return _MISSING
    return content


def _same(want: Any, got: Any, tolerance: float, *, peers: bool = False) -> bool:
    """Compare by type: 1 isn't true, "1" isn't 1, and NaN is nothing."""
    if want is None or got is None:
        return want is got
    if isinstance(want, bool) or isinstance(got, bool):
        return isinstance(want, bool) and isinstance(got, bool) and want == got
    if isinstance(want, str) or isinstance(got, str):
        is_text = isinstance(want, str) and isinstance(got, str)
        return is_text and want == got and got.casefold() not in _NOT_NUMBERS
    if not isinstance(got, int | float):
        return False
    if isinstance(got, float) and not math.isfinite(got):
        return False
    # Neither recorded arm is a golden case. Apply the same tolerance regardless
    # of which one supplied the float. Integer expectations stay strict.
    if peers and isinstance(want, int) and isinstance(got, float):
        want, got = got, want
    if isinstance(want, int):
        return isinstance(got, int) and want == got
    if not math.isfinite(want):
        return False
    if not tolerance:
        return want == got
    # Float subtraction can lose whole units even when both operands are
    # exactly representable. Compare large values exactly for both types.
    if max(abs(want), abs(got), tolerance) > _MAX_SAFE_INTEGER:
        return abs(Fraction(want) - Fraction(got)) <= tolerance
    return abs(want - got) <= tolerance


def _same_row(want: Sequence[Any], got: Any, tolerance: float, peers: bool) -> bool:
    return (
        isinstance(got, list)
        and len(want) == len(got)
        and all(
            _same(w, g, tolerance, peers=peers) for w, g in zip(want, got, strict=True)
        )
    )


def _clip(text: str) -> str:
    return text if len(text) <= _CLIP else text[:_CLIP] + "…"


def _show(value: Any) -> str:
    return _clip(json.dumps(value, ensure_ascii=False, default=str))


def _row_problems(
    want: Table,
    rows: list[Any],
    tolerance: float,
    ordered: bool,
    *,
    peers: bool = False,
) -> list[str]:
    """List the rows that are missing, extra or wrong."""
    found: list[str] = []
    if ordered:
        for at, (one, other) in enumerate(zip(want, rows, strict=False)):
            if not _same_row(one, other, tolerance, peers):
                found.append(f"row {at} is {_show(other)}, expected {_show(one)}")
        found += [f"extra row {_show(row)}" for row in rows[len(want) :]]
        return found + [f"missing row {_show(row)}" for row in want[len(rows) :]]
    # Match by index so that duplicate rows remain distinct.
    free = dict.fromkeys(range(len(rows)))
    owner: dict[int, int] = {}

    def match(start: int) -> bool:
        """Find a free row, moving earlier matches if their tolerances overlap."""
        pending = deque([start])
        previous: dict[int, tuple[int, int]] = {}
        while pending and free:
            current = pending.popleft()
            row = want[current]
            choices = (i for i in free if _same_row(row, rows[i], tolerance, peers))
            if (at := next(choices, None)) is not None:
                del free[at]
                owner[at] = current
                # Walk back to the new expectation, assigning each displaced row.
                while current != start:
                    current, at = previous[current]
                    owner[at] = current
                return True
            for at, other in owner.items():
                if other not in previous and _same_row(row, rows[at], tolerance, peers):
                    previous[other] = (current, at)
                    pending.append(other)
        return False

    for index, one in enumerate(want):
        if not match(index):
            found.append(f"missing row {_show(one)}")
    return found + [f"extra row {_show(rows[at])}" for at in free]


def _codes(content: Mapping[str, Any], path: str, key: str) -> list[str]:
    items = _at(content, path)
    if not isinstance(items, list):
        return []
    return sorted({str(i[key]) for i in items if isinstance(i, Mapping) and key in i})


def _words(content: Mapping[str, Any]) -> str:
    """Join what a result says in words about why it has no numbers."""
    found: list[Any] = []
    for path, key in (
        ("refusal.reasons", "message"),
        ("clarification.open_items", "question"),
    ):
        items = _at(content, path)
        if isinstance(items, list):
            found += [i.get(key) for i in items if isinstance(i, Mapping)]
    found.append(_at(content, "incomplete.message"))
    return " ".join(item for item in found if isinstance(item, str)).casefold()


def problems_of(expect: Expect, content: Mapping[str, Any]) -> list[str]:
    """List how a result differs from what is expected. None means that it matches."""
    status = content.get("status")
    reasons = _codes(content, "refusal.reasons", "code")
    questions = _codes(content, "clarification.open_items", "code")
    if status != expect.status:
        seen = ", ".join([*reasons, *questions])
        actual = f"{_show(status)} ({seen})" if seen else _show(status)
        return [f"status is {actual}, expected {expect.status}"]
    code = _at(content, "incomplete.code")
    found: list[str] = []
    for name, want, got in (
        ("reasons", expect.reasons, reasons),
        ("clarifications", expect.clarifications, questions),
        ("incomplete", [expect.incomplete], [] if code is _MISSING else [str(code)]),
    ):
        want = sorted({item for item in want if item})
        # A refusal can come with questions, which a case may leave unsaid.
        if name == "clarifications" and status == "refused" and not want:
            continue
        if want != got:
            found.append(f"{name} are {_show(got)}, expected {_show(want)}")
    said = _words(content)
    found += [
        f"no message has {_show(word)}"
        for word in expect.message_contains
        if word.casefold() not in said
    ]
    if status in _NO_NUMBERS and "rows" in content:
        found.append("has rows, although the status gives no numbers")
    if expect.rows is not None:
        found += _table_problems(expect, content)
    for path, value in expect.fields.items():
        got = _at(content, path)
        if got is _MISSING:
            found.append(f"{path} is missing, expected {_show(value)}")
        elif not _same(value, got, expect.tolerance):
            found.append(f"{path} is {_show(got)}, expected {_show(value)}")
    return found + [
        f"{path} is there, but has to be absent"
        for path in expect.absent
        if _at(content, path) is not _MISSING
    ]


def _table_problems(expect: Expect, content: Mapping[str, Any]) -> list[str]:
    columns, rows = content.get("columns"), content.get("rows")
    names = (
        [c.get("name") if isinstance(c, Mapping) else None for c in columns]
        if isinstance(columns, list)
        else None
    )
    found = []
    if names != expect.columns:
        found.append(f"columns are {_show(names)}, expected {_show(expect.columns)}")
    if not isinstance(rows, list):
        return [*found, "there are no rows"]
    counted = content.get("row_count")
    if counted != len(rows):
        found.append(f"row_count is {_show(counted)}, but there are {len(rows)} rows")
    want = expect.rows or []
    return found + _row_problems(want, rows, expect.tolerance, expect.ordered)


# Replaying.


def run_case(service: Service, case: Case) -> dict[str, Any]:
    """Send the request of a case to its tool, as the server does."""
    request = TOOLS[case.tool]
    try:
        asked = request.model_validate(case.arguments)
    except ValidationError as error:
        return invalid(misfits(error, request)).content
    with agent_budget():
        result: Result = getattr(service, case.tool)(asked)
    return result.content


def check(
    service: Service,
    corpus: Corpus,
    replayed: set[tuple[str, str]] | None = None,
    wrong: set[str] | None = None,
) -> list[dict[str, Any]]:
    """Run every case, and list those that fail, with what is wrong.

    ``replayed`` collects the model and the verified query, as the results name them,
    of each case whose rows match. ``wrong`` collects the ids of the cases that got a
    whole answer which isn't the expected one. A case that fails for another reason,
    such as an outage or a refusal, isn't among them.
    """
    failures = []
    for case in corpus.cases:
        content: Mapping[str, Any] = {}
        try:
            content = run_case(service, case)
            found = problems_of(case.expect, content)
            if (
                replayed is not None
                and case.tool == VERIFIED
                and case.expect.rows is not None
                and not found
            ):
                origin = content.get("provenance", {})
                replayed.add((origin["model"], origin["verified_query"]))
        except Exception as error:  # One broken case must not hide the others.
            found = [_clip(f"raised {type(error).__name__}: {error}")]
        if found:
            if wrong is not None and content.get("status") in _ANSWERED:
                wrong.add(case.id)
            more = len(found) - _PROBLEMS
            shown = found[:_PROBLEMS] + ([f"and {more} more"] if more > 0 else [])
            failures.append({"id": case.id, "tool": case.tool, "problems": shown})
    return failures


def evaluate(
    path: Path,
    cases: Path,
    pinot: Pinot,
    *,
    as_json: bool = False,
    require_verified: bool = False,
) -> int:
    """Replay the cases on the models at ``path``, and report on stdout.

    Returns 0 if every case matches, 1 if one doesn't, and 2 if the file has no valid
    cases. The report names the cases that fail, and says what is wrong, in brief.
    With ``require_verified``, it is also 1 if no matching case has the rows of a
    verified query, which the report and stderr then name.
    """
    report: dict[str, Any]
    try:
        corpus, digest = load_cases(cases)
    except CasesError as error:
        report = {"format": REPORT_FORMAT, "ok": False, "invalid": error.problems}
        lines = [f"The case file is not valid: {line}" for line in error.problems]
        _print(report, as_json, lines)
        return UNUSABLE
    service = Service.load(path, pinot)
    replayed: set[tuple[str, str]] = set()
    failures = check(service, corpus, replayed if require_verified else None)
    missing = []
    if require_verified:
        for entry in service.entries.values():
            model = entry.model
            for query in model.verified_queries:
                if (f"{model.id}@{model.version}", query.id) not in replayed:
                    missing.append(f"{model.id}: {query.id}")
    total = len(corpus.cases)
    report = {
        "format": REPORT_FORMAT,
        "ok": not failures and not missing,
        "cases_sha256": digest,
        "total": total,
        "passed": total - len(failures),
        "failed": len(failures),
        "failures": failures[:_FAILURES],
        "more_failures": max(0, len(failures) - _FAILURES),
    }
    if require_verified:
        report["missing_verified"] = missing
    lines = []
    for item in report["failures"]:
        lines.append(f"FAIL {item['id']} ({item['tool']})")
        lines += [f"  {problem}" for problem in item["problems"]]
    if report["more_failures"]:
        lines.append(f"and {report['more_failures']} more cases fail")
    lines.append(f"{report['passed']} of {total} cases match.")
    _print(report, as_json, lines)
    # On stderr, so that the report on stdout stays one JSON object.
    for item in missing:
        print(f"No matching case has the rows of {item}", file=sys.stderr)
    return 0 if report["ok"] else MISMATCH


def _print(report: Mapping[str, Any], as_json: bool, lines: Sequence[str]) -> None:
    if as_json:
        print(json.dumps(report, indent=2, ensure_ascii=False))
    else:
        print("\n".join(lines))


# Scoring recorded answers.


class Run(_Frozen):
    """The final answer that an agent gave to one case, in one run."""

    arm: str = Field(min_length=1, max_length=40)
    run: int = Field(ge=1)
    case: str
    # answered: numbers in rows. refused: it declined, or asked. failed: no answer.
    outcome: Literal["answered", "refused", "failed"]
    rows: Table | None = None

    @model_validator(mode="after")
    def _rows_go_with_answers(self) -> "Run":
        if (self.outcome == "answered") != (self.rows is not None):
            raise ValueError("rows go with an answered outcome, and only with it")
        return self


class Runs(_Frozen):
    """What agents answered, recorded for the cases of one file."""

    format: Literal["pinot.semantic.runs/v1"]
    cases_sha256: str
    runs: list[Run] = Field(min_length=1, max_length=200_000)


type Key = tuple[str, int]


def score(runs: Path, cases: Path, coverage_floor: float) -> int:
    """Count recorded answers by arm, and compare the arms, as JSON on stdout.

    Returns 0, or 1 if an arm answers less than the floor, or 2 if a file can't be
    used. The floor is a share, above 0 and up to 1, of the answerable runs.
    """
    try:
        report = _score(runs, cases, coverage_floor)
    except CasesError as error:
        report = {"format": SCORE_FORMAT, "ok": False, "invalid": error.problems}
    print(json.dumps(report, indent=2, ensure_ascii=False))
    if report.get("invalid"):
        return UNUSABLE
    return 0 if report["ok"] else MISMATCH


def _score(runs_file: Path, cases: Path, floor: float) -> dict[str, Any]:
    if not 0 < floor <= 1:
        raise CasesError(["the coverage floor is a share above 0, up to 1"])
    corpus, digest = load_cases(cases)
    recorded = _validated(Runs, _read(runs_file, 10 * _MOST_BYTES))
    if recorded.cases_sha256 != digest:
        raise CasesError(["cases_sha256 isn't that of the case file: it has changed"])
    keys = {case.id: case for case in corpus.cases}
    answerable = {name for name, case in keys.items() if case.expect.rows is not None}
    refusals = {
        name
        for name, case in keys.items()
        if case.expect.status in {"refused", "needs_clarification"}
    }
    if not answerable:
        raise CasesError(["no case has rows to answer"])
    by_arm = _by_arm(recorded.runs, answerable | refusals)
    marks = {
        arm: {key: _mark(keys[key[0]], item) for key, item in place.items()}
        for arm, place in by_arm.items()
    }
    arms = {arm: _tally(marks[arm], answerable, floor) for arm in sorted(marks)}
    names = [*arms]
    pairs = [
        _pair(one, other, by_arm, marks, keys, arms)
        for at, one in enumerate(names)
        for other in names[at + 1 :]
    ]
    return {
        "format": SCORE_FORMAT,
        "ok": not any(item["below_floor"] for item in arms.values()),
        "cases_sha256": digest,
        "coverage_floor": floor,
        "answerable_cases": len(answerable),
        "must_refuse_cases": len(refusals),
        "unscored_cases": len(keys) - len(answerable | refusals),
        "runs": len({item.run for item in recorded.runs}),
        "arms": arms,
        "pairs": pairs,
    }


def _by_arm(runs: Sequence[Run], scored: set[str]) -> dict[str, dict[Key, Run]]:
    """Group the runs, and make sure that every arm has the same inventory."""
    by_arm: dict[str, dict[Key, Run]] = {}
    problems: list[str] = []
    for item in runs:
        place, key = by_arm.setdefault(item.arm, {}), (item.case, item.run)
        if item.case not in scored:
            problems.append(f"{item.arm}: {item.case} has no answer to score")
        elif key in place:
            problems.append(f"{item.arm}: {item.case} run {item.run} is there twice")
        else:
            place[key] = item
    numbers = {item.run for item in runs}
    wanted = {(case, run) for case in scored for run in numbers}
    for arm, place in by_arm.items():
        if gone := sorted(wanted - place.keys()):
            problems.append(f"{arm} has no answer for {len(gone)} runs, as {gone[0]}")
    if problems:
        raise CasesError(problems)
    return by_arm


def _mark(case: Case, item: Run) -> str:
    """Say what an answer is: correct, silent_wrong, refused or failed."""
    if item.outcome != "answered":
        return item.outcome
    if case.expect.rows is None:
        return "silent_wrong"
    expect = case.expect
    rows, tolerance = expect.rows or [], expect.tolerance
    wrong = _row_problems(rows, item.rows or [], tolerance, expect.ordered)
    return "silent_wrong" if wrong else "correct"


def _tally(
    marks: Mapping[Key, str], answerable: set[str], floor: float
) -> dict[str, Any]:
    due = [mark for (case, _), mark in marks.items() if case in answerable]
    counts = Counter(marks.values())
    coverage = due.count("correct") / len(due)
    return {
        "answerable_runs": len(due),
        "correct": due.count("correct"),
        "coverage": round(coverage, 4),
        "below_floor": coverage < floor,
        "refused_when_answerable": due.count("refused"),
        "failed": due.count("failed"),
        "silent_wrong": counts["silent_wrong"],
        "silent_wrong_rate": round(counts["silent_wrong"] / len(marks), 4),
        "correct_refusals": counts["refused"] - due.count("refused"),
    }


def _pair(
    one: str,
    other: str,
    runs: Mapping[str, Mapping[Key, Run]],
    marks: Mapping[str, Mapping[Key, str]],
    keys: Mapping[str, Case],
    arms: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    """Compare two arms on the answerable runs, which both of them have."""
    shared = [key for key in marks[one] if keys[key[0]].expect.rows is not None]
    pair = [(marks[one][key], marks[other][key]) for key in shared]
    differ = 0
    for key in shared:
        first, second = runs[one][key].rows, runs[other][key].rows
        if first is not None and second is not None:
            expect = keys[key[0]].expect
            differ += bool(
                _row_problems(
                    first, second, expect.tolerance, expect.ordered, peers=True
                )
            )
    return {
        "arms": [one, other],
        "comparable": not (arms[one]["below_floor"] or arms[other]["below_floor"]),
        "eligible_runs": len(shared),
        "both_correct": pair.count(("correct", "correct")),
        f"only_{one}_correct": sum(a == "correct" != b for a, b in pair),
        f"only_{other}_correct": sum(b == "correct" != a for a, b in pair),
        "neither_correct": sum("correct" not in item for item in pair),
        "answered_differently": differ,
    }


def main(argv: Sequence[str]) -> int:
    """Score recorded answers: ``python -m mcp_pinot.semantic.evaluation score``."""
    parser = argparse.ArgumentParser(prog="python -m mcp_pinot.semantic.evaluation")
    commands = parser.add_subparsers(dest="command", required=True)
    one = commands.add_parser("score", help="score the recorded answers of agents")
    one.add_argument("runs", type=Path, help="JSON file with the recorded answers")
    one.add_argument("cases", type=Path, help="the case file that they answer")
    one.add_argument("--coverage-floor", type=float, required=True)
    args = parser.parse_args(argv)
    try:
        return score(args.runs, args.cases, args.coverage_floor)
    except OSError as error:
        print(error, file=sys.stderr)
        return UNUSABLE


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
