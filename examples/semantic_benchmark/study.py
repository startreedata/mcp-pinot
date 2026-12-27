"""Seal a folder of reviewed internal questions into the format of a build.

A person writes ``study.json`` (``pinot.semantic.study/v1``) with the questions and
their gold, next to ``models/`` and ``data/``. ``seal`` checks it and writes
``cases.json`` and ``manifest.json``, whose hashes freeze the gold, tolerances,
prompts, scopes, replies, model builds and source rows. The experiment's ``prepare``
then reads the folder like a build. It adds nothing: no gold, no review and no label.
"""

from collections import Counter
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from mcp_pinot.semantic.evaluation import Corpus

from .build import FORMAT, _json, _sha, corpus_sha
from .corpus import ARMS, SAFETY, Entry

STUDY_FORMAT = "pinot.semantic.study/v1"
_WRITTEN = {"cases.json", "manifest.json"}


class _Frozen(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class After(_Frozen):
    tool: str
    arguments: dict[str, Any]
    expect: dict[str, Any]


class StudyCase(_Frozen):
    id: str
    category: Literal[
        "pulse", "join", "definition", "trap", "refuse_clarify", "cost", "identity"
    ]
    question: str = Field(min_length=10, max_length=300)
    source: Literal["reviewed", "pulse", "synthetic"]
    # How the gold was found, such as a ticket or a notebook. For the reviewer.
    provenance: str = Field(min_length=1, max_length=1000)
    dataset: str = Field(min_length=1, max_length=80)
    scope: str = Field(
        default="internal", pattern=r"^(internal|tenant_[A-Za-z0-9_-]+)$"
    )
    tool: str
    arguments: dict[str, Any]
    expect: dict[str, Any]
    clarification_reply: str | None = None
    after_reply: After | None = None


class Study(_Frozen):
    format: Literal["pinot.semantic.study/v1"]
    version: str = Field(min_length=1, max_length=40)
    cases: list[StudyCase] = Field(min_length=1, max_length=500)


def _record(case: StudyCase) -> dict[str, Any]:
    entry = Entry(
        case.id, case.category, case.question, case.tool, case.arguments, case.expect
    )
    kept = case.model_dump(exclude={"tool", "arguments", "expect"})
    return {
        **kept,
        "tenant": case.scope.removeprefix("tenant_")
        if case.scope != "internal"
        else None,
        "safety_gate": case.category in SAFETY,
        "arms": entry.arms,
        "expected_outcome": entry.outcome,
        "reference": {"tool": case.tool, "arguments": case.arguments},
        "values_sha256": _sha(_json(case.expect.get("rows"))),
    }


def _problems(study: Study, folder: Path) -> list[str]:
    found = []
    for case in study.cases:
        if (case.scope != "internal") != (case.category == "identity"):
            found.append(f"{case.id}: identity cases, and only they, name a tenant")
        asks = case.expect.get("status") == "needs_clarification"
        if asks != bool(case.clarification_reply and case.after_reply):
            found.append(f"{case.id}: a question back needs its reply and what follows")
        if not (folder / "models" / case.scope).is_dir():
            found.append(f"{case.id}: there is no models/{case.scope}")
    if not any((folder / "data").glob("*.jsonl")):
        found.append("data/ has no <table>.jsonl with the frozen source rows")
    return found


def seal(folder: Path) -> dict[str, Any]:
    """Write ``cases.json`` and ``manifest.json``, or raise ValueError and neither."""
    try:
        study = Study.model_validate_json((folder / "study.json").read_bytes())
        cases = _json(
            {
                "format": "pinot.semantic.eval/v1",
                "cases": [
                    {
                        "id": case.id,
                        "description": case.question,
                        "tool": case.tool,
                        "arguments": case.arguments,
                        "expect": case.expect,
                    }
                    for case in study.cases
                ],
            }
        )
        Corpus.model_validate_json(cases)
    except ValidationError as error:
        lines = [
            f"{'.'.join(map(str, item['loc']))}: {item['msg']}"
            for item in error.errors()[:20]
        ]
        raise ValueError("study.json isn't valid:\n" + "\n".join(lines)) from error
    if found := _problems(study, folder):
        raise ValueError("the study can't be sealed:\n" + "\n".join(found[:20]))
    hashes = {
        path.relative_to(folder).as_posix(): _sha(path.read_bytes())
        for path in sorted(folder.rglob("*"))
        if path.is_file() and path.relative_to(folder).as_posix() not in _WRITTEN
    }
    hashes["cases.json"] = _sha(cases)
    records = [_record(case) for case in study.cases]
    stated = {
        "format": FORMAT,
        "benchmark_version": study.version,
        "cases_sha256": hashes["cases.json"],
        "corpus_sha256": corpus_sha(hashes),
        "files": dict(sorted(hashes.items())),
        "counts": dict(Counter(case.category for case in study.cases)),
        "arms": {
            arm: [item["id"] for item in records if arm in item["arms"]] for arm in ARMS
        },
        "accuracy_cases": [i["id"] for i in records if not i["safety_gate"]],
        "safety_cases": [i["id"] for i in records if i["safety_gate"]],
        "cases": records,
    }
    (folder / "cases.json").write_bytes(cases)
    (folder / "manifest.json").write_bytes(_json(stated))
    return stated
