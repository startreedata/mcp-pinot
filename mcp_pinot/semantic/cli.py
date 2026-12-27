"""The commands for whoever writes models: draft, check, lock, compile and try them."""

import argparse
from collections.abc import Iterable, Iterator, Mapping, Sequence
from io import TextIOWrapper
from itertools import chain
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
from .request import TOOLS, TimeRange, misfits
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
            if not args.star_tree:
                if args.start or args.end:
                    raise ValueError("--start and --end go with --star-tree")
                return _validate(args.path, pinot, args.offline, args.strict, args.lock)
            return _validate(
                args.path,
                pinot,
                args.offline,
                args.strict,
                args.lock,
                (_window(args.start, args.end, args.offline),),
            )
        if args.command == "sync":
            return _sync(args.path, args.lock, pinot, args.segment_stats)
        if args.command == "drift":
            return _drift(args.path, args.lock, pinot)
        if args.command == "compile":
            return _compile(args.path, args.request, pinot, args.json)
        if args.command == "eval":
            # Only this command needs it.
            from .evaluation import evaluate

            if args.require_verified:
                return evaluate(
                    args.path,
                    args.cases,
                    pinot,
                    as_json=args.json,
                    require_verified=True,
                )
            return evaluate(args.path, args.cases, pinot, as_json=args.json)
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
    validate.add_argument(
        "--star-tree",
        action="store_true",
        help="also prove that star-trees serve every metric of cost class A",
    )
    validate.add_argument(
        "--start", help="with --star-tree: where to prove it (default: the last day)"
    )
    validate.add_argument("--end", help="with --start: the excluded end")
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
        help="also fail if a verified query has no matching case with its rows",
    )
    return parser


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


def _window(start: str | None, end: str | None, offline: bool) -> TimeRange | None:
    if offline:
        raise ValueError("--star-tree asks Pinot, so it doesn't go with --offline")
    if start is None and end is None:
        return None
    if not start or not end:
        raise ValueError("--start and --end go together")
    return TimeRange(start=start, end=end)


def _validate(
    path: Path,
    pinot: Pinot,
    offline: bool,
    strict: bool,
    lock: Path | None = None,
    star_tree: tuple[TimeRange | None] | None = None,
) -> int:
    """Check models. ``star_tree`` has the window to prove class A in, or None."""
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
        found: Iterable[Finding] = (
            unfinished(model) if offline else _found(service, model)
        )
        if star_tree is not None:
            found = chain(found, _covered(service, model, star_tree[0]))
        for finding in found:
            kind = "error" if finding.is_error else "warning"
            print(f"  {kind}: {finding.place}: {finding.text}")
            errors += finding.is_error
            warnings += not finding.is_error
    if lock is not None:
        # Offline, only the models are compared with the lock, and not their tables.
        drifted = check_drift(loaded, lock, None if offline else pinot)
        print(f"{lock}: {'drift' if drifted else 'no drift'}")
        for item in drifted:
            print(f"  error: {item}")
        errors += len(drifted)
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


def _covered(
    service: Service, model: Model, window: TimeRange | None
) -> Iterator[Finding]:
    """Print what is proven about star-trees, and find what isn't."""
    # Only this option needs it.
    from .coverage import prove

    if not service.source.pinot.is_table_visible(model.dataset.table):
        return
    proven = 0
    try:
        for proof in prove(service, model, window):
            place = f"metrics[{proof.metric}]"
            if proof.problem:
                yield Finding(
                    place, f"star-tree coverage isn't proven: {proof.problem}"
                )
            elif proof.kind == "A":
                proven += 1
                by = f", grouped by {proof.grouped_by}" if proof.grouped_by else ""
                print(
                    f"  star-tree: {place}: all {proof.segments} segments with rows to "
                    f"read used it, and the rows are the same without it{by}"
                )
            else:
                print(f"  star-tree: {place}: not claimed (class {proof.kind})")
    except UNREACHABLE as error:
        yield Finding("dataset", trouble(error))
        return
    except Exception as error:
        logger.warning("The proof for %s broke off", model.id, exc_info=True)
        yield Finding("dataset", f"the star-tree proof broke off with {error!r}")
        return
    if not proven:
        text = "no metric has a proven star-tree"
        yield Finding("dataset", text, is_error=False)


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
