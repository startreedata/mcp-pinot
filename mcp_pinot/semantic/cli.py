"""The commands for whoever writes models: draft, check, lock, compile and try them."""

import argparse
from collections.abc import Iterator, Mapping, Sequence
from io import TextIOWrapper
import json
import logging
from pathlib import Path
import sys
from typing import Any

from pydantic import ValidationError

from .checks import Finding, check, trouble, unfinished
from .deadlines import agent_budget
from .draft import draft, without_type
from .engine import Pinot
from .loader import Loaded, ModelError, load_models
from .locks import check_drift, lock_text, write_lock
from .model import Model
from .patterns import MAX_BYTES, read_patterns
from .request import TOOLS, misfits
from .service import QUERY, UNREACHABLE, VERIFIED, Service
from .terms import closest

logger = logging.getLogger("mcp-pinot.semantic")
_ALL = tuple(TOOLS)
# The tools that can plan a query without running it.
_PLANNED = (QUERY, VERIFIED)


def main(argv: Sequence[str], pinot: Pinot) -> int:
    """Run one command, and return its exit code."""
    args = _parser().parse_args(argv)
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        # A pipe on Windows has an encoding that lacks most characters.
        if isinstance(stream, TextIOWrapper):
            stream.reconfigure(encoding="utf-8")
    try:
        if args.command == "init":
            return _init(args.table, args.output, pinot, args.queries)
        if args.command == "validate":
            return _validate(args.path, pinot, args.offline, args.strict, args.lock)
        if args.command == "sync":
            return _sync(args.path, args.lock, pinot, args.segment_stats)
        if args.command == "drift":
            return _drift(args.path, args.lock, pinot)
        if args.command == "compile":
            return _compile(args.path, args.request, pinot, args.json)
        if args.command == "eval":
            return _eval(args.path, args.cases, pinot, args.json, args.require_verified)
        return _query(args.path, args.request, pinot, args.json)
    except UNREACHABLE as error:
        print(trouble(error), file=sys.stderr)
    except (OSError, ValueError) as error:
        print(error, file=sys.stderr)
    return 1


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mcp-pinot semantic",
        description="Draft, check and try semantic models of Pinot tables.",
        epilog="Pinot is found by the same PINOT_* settings that the server uses.",
    )
    commands = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")
    init = commands.add_parser("init", help="write a first draft for a table")
    init.add_argument("table", help="name of the table")
    init.add_argument(
        "-o", "--output", type=Path, help="new file to write, instead of printing"
    )
    init.add_argument(
        "--queries",
        type=Path,
        help="SQL file of reviewed queries, as evidence for sums; only column names "
        "are kept",
    )
    validate = commands.add_parser(
        "validate", help="check model files, and try all of their parts on Pinot"
    )
    validate.add_argument("path", type=Path, help="model file, or a folder of them")
    validate.add_argument(
        "--offline", action="store_true", help="only read the files, without Pinot"
    )
    validate.add_argument("--strict", action="store_true", help="fail on warnings, too")
    validate.add_argument(
        "--lock", type=Path, help="lock file to compare the models and tables with"
    )
    sync = commands.add_parser(
        "sync", help="write a lock file with the facts of the tables that models use"
    )
    sync.add_argument("path", type=Path, help="model file, or a folder of them")
    sync.add_argument("--lock", type=Path, required=True, help="lock file to write")
    sync.add_argument(
        "--segment-stats",
        action="store_true",
        help="also record the advisory cardinality of dimension columns per segment",
    )
    drift = commands.add_parser(
        "drift", help="tell how models and their tables differ from a lock file"
    )
    drift.add_argument("path", type=Path, help="model file, or a folder of them")
    drift.add_argument("--lock", type=Path, required=True, help="lock file to read")
    for name, text in (
        ("query", "ask a model something, also a draft"),
        ("compile", "plan a query_metrics or run_verified_query call, without it"),
    ):
        command = commands.add_parser(name, help=text)
        command.add_argument("path", type=Path, help="model file, or a folder of them")
        command.add_argument(
            "request",
            help="arguments of a tool as JSON, a file with them, or - for stdin",
        )
        command.add_argument(
            "--json", action="store_true", help="print the structured result"
        )
    evaluation = commands.add_parser(
        "eval", help="ask the models the questions of some cases, and grade them"
    )
    evaluation.add_argument("path", type=Path, help="model file, or a folder of them")
    evaluation.add_argument("cases", type=Path, help="file with the cases")
    evaluation.add_argument(
        "--json", action="store_true", help="print the structured result"
    )
    evaluation.add_argument(
        "--require-verified",
        action="store_true",
        help="also fail if a verified query has no case that checks its rows",
    )
    return parser


def _eval(
    path: Path, cases: Path, pinot: Pinot, as_json: bool, require_verified: bool
) -> int:
    # Only this command needs it.
    from .evaluation import evaluate

    code = evaluate(path, cases, pinot, as_json=as_json)
    if not require_verified:
        return code
    from .evaluation import UNUSABLE, load_cases
    from .replay import unreplayed

    if code == UNUSABLE:
        return code
    missing = unreplayed(load_models(path), load_cases(cases)[0])
    # On stderr, so that the report on stdout stays one JSON object.
    for item in missing:
        print(f"No case checks the rows of verified query {item}", file=sys.stderr)
    return max(code, int(bool(missing)))


def _init(
    table: str, output: Path | None, pinot: Pinot, queries: Path | None = None
) -> int:
    table = without_type(table)
    patterns = None
    if queries is not None:
        with queries.open("rb") as file:
            content = file.read(MAX_BYTES + 1)
        patterns = read_patterns(
            content.decode("utf-8-sig", errors="replace"), table, pinot.database
        )
    text = draft(table, pinot.get_table_definition(table) or {}, patterns)
    if output is None:
        print(text, end="")
        return 0
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("x", encoding="utf-8") as file:
        file.write(text)
    print(f"Wrote {output}. Replace every TODO in it.")
    return 0


def _validate(
    path: Path, pinot: Pinot, offline: bool, strict: bool, lock: Path | None = None
) -> int:
    loaded = load_models(path)
    errors = warnings = 0
    for name, problems in loaded.problems.items():
        print(f"{name}: can't be used")
        for problem in problems:
            print(f"  error: {problem}")
        errors += len(problems)
    for name, model in loaded.models.items():
        print(f"{name}: {model.id} {model.version}, {model.status}")
        # A service has one model for an id, and a draft can have that of another file.
        service = Service(Loaded({name: model}, {}), pinot, drafts=True)
        for finding in unfinished(model) if offline else _found(service, model):
            kind = "error" if finding.is_error else "warning"
            print(f"  {kind}: {finding.place}: {finding.text}")
            errors += finding.is_error
            warnings += not finding.is_error
    if lock is not None:
        # Offline, only the models are compared with the lock, and not their tables.
        found = check_drift(loaded, lock, None if offline else pinot)
        print(f"{lock}: {'drift' if found else 'no drift'}")
        for item in found:
            print(f"  error: {item}")
        errors += len(found)
    print(f"{_count(errors, 'error')}, {_count(warnings, 'warning')}")
    return int(errors > 0 or (strict and warnings > 0))


def _sync(path: Path, lock: Path, pinot: Pinot, segment_stats: bool = False) -> int:
    text = lock_text(path, pinot, segment_stats=segment_stats)
    if segment_stats:
        print("Segment statistics are advisory: a snapshot that nothing relies on.")
    for entry in json.loads(text)["models"]:
        table = entry["table"]
        print(
            f"{entry['id']} ({entry['status']}) {entry['version']}: "
            f"{_count(len(table['columns']), 'column')} of {table['name']}"
        )
    if write_lock(lock, text, path):
        print(f"Wrote {lock}. Review the change, and keep it with the models.")
    else:
        print(f"{lock} is up to date.")
    return 0


def _drift(path: Path, lock: Path, pinot: Pinot) -> int:
    found = check_drift(path, lock, pinot)
    for item in found:
        print(item)
    print(f"{_count(len(found), 'difference')} from {lock}")
    return int(bool(found))


def _compile(path: Path, text: str, pinot: Pinot, as_json: bool) -> int:
    """Plan a query as the server would, and show its SQL without running it."""
    loaded = load_models(path)
    if not loaded.models:
        raise ModelError(loaded.lines)
    service = Service(loaded, pinot, drafts=True)
    tool, request = _request(_read_request(text), service, _PLANNED, dry_run=True)
    with agent_budget():
        result = getattr(service, tool)(request)
    if as_json:
        print(json.dumps(result.content, indent=2, ensure_ascii=False))
    else:
        print(result.text)
    if result.content.get("status") != "planned":
        print("This request can't be planned, so it has no SQL.", file=sys.stderr)
        return 1
    return 0


def _found(service: Service, model: Model) -> Iterator[Finding]:
    """Check a model, and go on with the next one whatever happens to this one."""
    try:
        yield from check(service, model)
    except UNREACHABLE as error:
        yield Finding("dataset", trouble(error))
    except Exception as error:
        logger.warning("The check of %s broke off", model.id, exc_info=True)
        yield Finding("dataset", f"the check broke off with {error!r}")


def _count(number: int, name: str) -> str:
    return f"{number or 'no'} {name}{'' if number == 1 else 's'}"


def _query(path: Path, text: str, pinot: Pinot, as_json: bool) -> int:
    loaded = load_models(path)
    if not loaded.models:
        raise ModelError(loaded.lines)
    service = Service(loaded, pinot, drafts=True)
    tool, request = _request(_read_request(text), service)
    result = getattr(service, tool)(request)
    if as_json:
        print(json.dumps(result.content, indent=2, ensure_ascii=False))
    else:
        print(result.text)
    return 0


def _request(
    content: dict[str, Any],
    service: Service,
    tools: Sequence[str] = _ALL,
    dry_run: bool = False,
) -> tuple[str, Any]:
    """Read a request for one of some tools, and name the tool."""
    if len(service.entries) == 1:
        content.setdefault("dataset", *service.entries)
    tool = _tool_for(content, tools)
    if dry_run:
        content["dry_run"] = True
    try:
        return tool, TOOLS[tool].model_validate(content)
    except ValidationError as error:
        lines = [f"This was read as a request for {tool}."]
        raise ValueError("\n".join(lines + misfits(error, TOOLS[tool]))) from None


def _tool_for(content: Mapping[str, Any], tools: Sequence[str]) -> str:
    """Find the tool whose arguments are the most like the fields of a request."""

    def likeness(tool: str) -> tuple[int, int]:
        fields = TOOLS[tool].model_fields
        # A misspelt field still counts, but less than one that is right.
        found = [
            2 if name in fields else bool(closest(name, fields)) for name in content
        ]
        return sum(found), -len(fields)

    return max(tools, key=likeness)


def _read_request(text: str) -> dict[str, Any]:
    if text == "-":
        text = sys.stdin.read()
    elif not text.lstrip().startswith("{"):
        text = Path(text).read_text(encoding="utf-8")
    # Some editors on Windows start a file with an invisible character.
    content = json.loads(text.removeprefix("\ufeff"))
    if not isinstance(content, dict):
        raise ValueError("write the request as a JSON object")
    return content
