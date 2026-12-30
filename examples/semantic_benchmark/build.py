"""Validate the corpus, write it out with hashes, and check a written copy.

``files()`` returns every output file as bytes, so a build is the same on every
checkout, and ``check()`` can rebuild in memory and compare byte for byte.
"""

from collections import Counter
from collections.abc import Mapping, Sequence
import hashlib
import json
from pathlib import Path
import re
from typing import Any

from pydantic import ValidationError
import yaml

from mcp_pinot.semantic.evaluation import Corpus

from . import corpus, data, ledger, pulse
from .cases import CASES
from .corpus import CATEGORIES, CONTROLS, SAFETY, SCOPES, Entry

FORMAT = "pinot.semantic.benchmark/v1"
VERSION = "1.2.1"
HERE = Path(__file__).parent
MODELS = HERE / "models"
LOCK = HERE / "corpus.lock.json"
TOTAL = 140
_MOST_DESCRIPTION = 300
_SYNTHETIC = "Synthetic, written for this benchmark on the fixed synthetic data."
_TENANT_HEADER = (
    "# Generated from ../internal/shop_orders.yaml by examples.semantic_benchmark.\n"
    "# The tenant scope of the benchmark: one fixed tenant filter, and the tenant\n"
    "# column hidden so that callers can neither group nor filter by it.\n"
)


def problems(entries: Sequence[Entry] = CASES) -> list[str]:
    """Say what is wrong with the corpus. Nothing means that it is fine."""
    found: list[str] = []
    if len(entries) != TOTAL:
        found.append(f"there are {len(entries)} cases, not {TOTAL}")
    counts = Counter(entry.category for entry in entries)
    if dict(counts) != CATEGORIES:
        found.append(f"categories are {dict(counts)}, not {CATEGORIES}")
    everything = [*entries, *CONTROLS]
    for label, values in (
        ("id", [entry.id for entry in everything]),
        ("question", [_said(entry) for entry in everything]),
    ):
        twice = [item for item, number in Counter(values).items() if number > 1]
        found += [f"the {label} {item!r} is there twice" for item in twice]
    for entry in everything:
        found += [f"{entry.id}: {problem}" for problem in _entry_problems(entry)]
    try:
        Corpus.model_validate_json(_json(cases_file(entries)))
        for scope in SCOPES:
            Corpus.model_validate_json(_json(replay_file(everything, scope)))
    except ValidationError as error:
        found += [str(item["msg"]) for item in error.errors()[:20]]
    return found


def _said(entry: Entry) -> tuple[str, str]:
    # The same words may be asked in two tenant scopes, and mean other rows there.
    return (entry.scope, entry.question.casefold())


def _entry_problems(entry: Entry) -> list[str]:
    found = []
    if not 10 <= len(entry.question) <= _MOST_DESCRIPTION:
        found.append("the question needs 10 to 300 characters")
    if entry.scope not in SCOPES:
        found.append(f"unknown scope {entry.scope}")
    if (entry.scope != "internal") != (entry.category == "identity"):
        found.append("tenant scopes are for identity cases, and only for them")
    status = entry.expect["status"]
    if "rows" not in entry.expect and status not in {"refused", "needs_clarification"}:
        found.append("a scored case needs rows, a refusal or a question")
    is_clarify = status == "needs_clarification"
    if is_clarify != bool(entry.clarification_reply and entry.after_reply):
        found.append("a question back needs a scripted reply and the answer after it")
    if entry.category == "cost" and status != "refused":
        found.append("a cost case has to be refused; an allowed one is a control")
    if entry.category == "join" and not entry.gold_sql:
        found.append("a join needs its gold SQL")
    if entry.gold_sql and not re.search(r"ORDER BY|LIMIT 2$", entry.gold_sql):
        found.append("gold SQL needs a total ORDER BY")
    if entry.gold_sql and "rows" in entry.expect:
        wanted = (
            pulse.CAP + 1
            if entry.category == "pulse"
            else len(entry.expect["rows"]) + 1
        )
        if not entry.gold_sql.rstrip().endswith(f"LIMIT {wanted}"):
            found.append(f"gold SQL needs LIMIT {wanted}, for overflow detection")
    if not entry.tags:
        found.append("a case needs tags")
    return found


# The files.


def _json(content: Any) -> bytes:
    return (json.dumps(content, indent=2, ensure_ascii=False) + "\n").encode()


def _case(entry: Entry, expect: Mapping[str, Any], suffix: str = "") -> dict:
    return {
        "id": entry.id + suffix,
        "description": entry.question,
        "tool": entry.tool,
        "arguments": dict(entry.arguments),
        "expect": dict(expect),
    }


def cases_file(entries: Sequence[Entry] = CASES) -> dict[str, Any]:
    """The scoring corpus: every case, with its gold answer."""
    return {
        "format": "pinot.semantic.eval/v1",
        "cases": [_case(entry, entry.expect) for entry in entries],
    }


def replay_file(entries: Sequence[Entry], scope: str) -> dict[str, Any]:
    """What the tools of one scope should return, for a replay on the fixed data."""
    found = []
    for entry in entries:
        if entry.scope != scope:
            continue
        found.append(_case(entry, entry.replay or entry.expect))
        if entry.after_reply:
            after = entry.after_reply
            found.append(
                {
                    "id": f"{entry.id}.after",
                    "description": f"After the reply: {entry.clarification_reply}",
                    "tool": after["tool"],
                    "arguments": after["arguments"],
                    "expect": after["expect"],
                }
            )
    return {"format": "pinot.semantic.eval/v1", "cases": found}


def tenant_model(tenant: str, source: str) -> bytes:
    """The internal model, bound to one tenant."""
    model = yaml.safe_load(source)
    model["description"] = (
        f"{model['description'].strip()} Only the orders of the tenant {tenant}."
    )
    model["dataset"]["default_filters"].append(
        {
            "id": "tenant_binding",
            "dimension": "tenant",
            "values": [tenant],
            "text": "Only your own shop's orders are counted.",
        }
    )
    model["dimensions"] = [
        {"id": "tenant", "column": "tenant", "hidden": True}
        if item["id"] == "tenant"
        else item
        for item in model["dimensions"]
    ]
    written = yaml.safe_dump(model, sort_keys=False, allow_unicode=True, width=88)
    return (_TENANT_HEADER + written).encode()


def _jsonl(rows: Sequence[Mapping[str, Any]]) -> bytes:
    return "".join(json.dumps(row, sort_keys=True) + "\n" for row in rows).encode()


def manifest_entry(entry: Entry) -> dict[str, Any]:
    """What the manifest says about one case."""
    time = entry.arguments.get("time") or {}
    window = (
        {key: time[key] for key in ("start", "end") if key in time}
        | {"zone": time.get("zone", "UTC")}
        if "start" in time
        else None
    )
    return {
        "id": entry.id,
        "category": entry.category,
        "question": entry.question,
        "scope": entry.scope,
        "dataset": entry.arguments.get("dataset"),
        "tenant": entry.tenant,
        "safety_gate": entry.category in SAFETY,
        "arms": entry.arms,
        "tags": list(entry.tags),
        "source": "synthetic",
        "provenance": entry.notes or _SYNTHETIC,
        "relative_time": "relative-time" in entry.tags,
        "window": window,
        "expected_outcome": entry.outcome,
        "clarification_reply": entry.clarification_reply,
        "after_reply": dict(entry.after_reply) if entry.after_reply else None,
        "reference": {"tool": entry.tool, "arguments": dict(entry.arguments)},
        "replay": {
            "scope": entry.scope,
            "status": (entry.replay or entry.expect)["status"],
        },
        "gold_sql": entry.gold_sql,
        "values_sha256": _sha(_json(entry.expect.get("rows"))),
    }


def files(entries: Sequence[Entry] = CASES) -> dict[str, bytes]:
    """Every output file, by its path in the output folder."""
    if found := problems(entries):
        raise ValueError("the corpus isn't valid:\n" + "\n".join(found[:20]))
    written: dict[str, bytes] = {
        "cases.json": _json(cases_file(entries)),
        "controls.json": _json(cases_file(CONTROLS)),
    }
    replayed = [*entries, *CONTROLS]
    for scope in SCOPES:
        written[f"replay/{scope}.json"] = _json(replay_file(replayed, scope))
    # Normalize checkout line endings before hashing or deriving tenant models.
    source = (MODELS / "internal" / "shop_orders.yaml").read_text(encoding="utf-8")
    written["models/internal/shop_orders.yaml"] = source.encode("utf-8")
    for scope, tenant in SCOPES.items():
        if tenant:
            written[f"models/{scope}/shop_orders.yaml"] = tenant_model(tenant, source)
    for name, rows in data.tables():
        written[f"data/{name}.jsonl"] = _jsonl(rows)
        definition = {
            "schema": data.pinot_schema(name),
            "tableConfig": data.pinot_table_config(name),
        }
        written[f"data/{name}.table.json"] = _json(definition)
    definition = pulse.table_definition()
    written[f"data/{pulse.TABLE}.jsonl"] = _jsonl(pulse.events())
    written[f"data/{pulse.TABLE}.table.json"] = _json(
        {"schema": definition["schema"], "tableConfig": definition["offline"]}
    )
    written[f"models/internal/{pulse.TABLE}.json"] = _json(pulse.model())
    written[f"data/{ledger.TABLE}.jsonl"] = _jsonl(ledger.rows())
    written[f"data/{ledger.TABLE}.table.json"] = _json(ledger.table_definition())
    written[f"models/internal/{ledger.TABLE}.json"] = _json(ledger.model())
    written["manifest.json"] = _json(manifest(entries, written))
    return written


def _sha(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def corpus_sha(hashes: Mapping[str, str]) -> str:
    """One hash over the hashes of all files but the manifest, by path."""
    lines = "".join(f"{path}\0{hashes[path]}\n" for path in sorted(hashes))
    return _sha(lines.encode())


def manifest(entries: Sequence[Entry], written: Mapping[str, bytes]) -> dict:
    """The handoff manifest. See INTERFACE.md."""
    hashes = {path: _sha(content) for path, content in sorted(written.items())}
    by_arm = {arm: [e.id for e in entries if arm in e.arms] for arm in corpus.ARMS}
    return {
        "format": FORMAT,
        "benchmark_version": VERSION,
        "cases_sha256": hashes["cases.json"],
        "corpus_sha256": corpus_sha(hashes),
        "files": hashes,
        "counts": dict(Counter(entry.category for entry in entries)),
        "arms": by_arm,
        "accuracy_cases": [e.id for e in entries if e.category not in SAFETY],
        "safety_cases": [e.id for e in entries if e.category in SAFETY],
        "scopes": {
            scope: {"models": f"models/{scope}", "replay": f"replay/{scope}.json"}
            for scope in SCOPES
        },
        "data": {
            "seed": data.SEED,
            "tables": [data.ORDERS, data.CUSTOMERS, pulse.TABLE, ledger.TABLE],
            "start": "2026-10-01T00:00:00Z",
            "data_through": "2026-12-01T00:00:00Z",
            "note": "Synthetic rows. No customer, partner or Pulse data.",
        },
        "scoring": (
            "python -m mcp_pinot.semantic.evaluation score RUNS cases.json "
            "--coverage-floor FLOOR"
        ),
        "cases": [manifest_entry(entry) for entry in entries],
        # Allowed requests, in controls.json. No count or arm list above has them.
        "controls": [manifest_entry(entry) for entry in CONTROLS],
    }


def write(output: Path, *, force: bool = False) -> dict[str, bytes]:
    """Write the build to a folder that is empty, new, or an earlier build."""
    if not force and output.exists() and any(output.iterdir()):
        try:
            prior = json.loads((output / "manifest.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            prior = None
        if not isinstance(prior, dict) or prior.get("format") != FORMAT:
            raise FileExistsError(
                f"{output} has files and no manifest from an earlier benchmark build"
            )
    written = files()
    for path, content in written.items():
        target = output / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
    return written


def check(output: Path) -> list[str]:
    """Compare a written build with its manifest, and with a fresh build."""
    found: list[str] = []
    try:
        stated = json.loads((output / "manifest.json").read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        return [f"manifest.json can't be read: {error}"]
    hashes = stated.get("files", {})
    for path, sha in sorted(hashes.items()):
        target = output / path
        if not target.is_file():
            found.append(f"{path} is missing")
        elif _sha(target.read_bytes()) != sha:
            found.append(f"{path} doesn't match its hash in the manifest")
    if stated.get("corpus_sha256") != corpus_sha(hashes):
        found.append("corpus_sha256 doesn't match the file hashes")
    if stated.get("cases_sha256") != hashes.get("cases.json"):
        found.append("cases_sha256 isn't the hash of cases.json")
    fresh = files()
    if fresh["manifest.json"] != (output / "manifest.json").read_bytes():
        found.append("this checkout builds a different corpus than the one written")
    return found


def lock() -> dict[str, str]:
    """The hashes that the corpus is pinned to."""
    return json.loads(LOCK.read_text(encoding="utf-8"))
