"""The commands for whoever writes models: draft one, check it, and try it."""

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
from .draft import draft, without_type
from .engine import Pinot
from .loader import Loaded, ModelError, load_models
from .model import Model
from .request import TOOLS, misfits
from .service import UNREACHABLE, Service
from .terms import closest

logger = logging.getLogger("mcp-pinot.semantic")


def main(argv: Sequence[str], pinot: Pinot) -> int:
    """Run one command, and return its exit code."""
    args = _parser().parse_args(argv)
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        # A pipe on Windows has an encoding that lacks most characters.
        if isinstance(stream, TextIOWrapper):
            stream.reconfigure(encoding="utf-8")
    try:
        if args.command == "init":
            return _init(args.table, args.output, pinot)
        if args.command == "validate":
            return _validate(args.path, pinot, args.offline, args.strict)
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
    validate = commands.add_parser(
        "validate", help="check model files, and try all of their parts on Pinot"
    )
    validate.add_argument("path", type=Path, help="model file, or a folder of them")
    validate.add_argument(
        "--offline", action="store_true", help="only read the files, without Pinot"
    )
    validate.add_argument("--strict", action="store_true", help="fail on warnings, too")
    query = commands.add_parser("query", help="ask a model something, also a draft")
    query.add_argument("path", type=Path, help="model file, or a folder of them")
    query.add_argument(
        "request", help="arguments of a tool as JSON, a file with them, or - for stdin"
    )
    query.add_argument(
        "--json", action="store_true", help="print the structured result"
    )
    return parser


def _init(table: str, output: Path | None, pinot: Pinot) -> int:
    table = without_type(table)
    text = draft(table, pinot.get_table_definition(table) or {})
    if output is None:
        print(text, end="")
        return 0
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("x", encoding="utf-8") as file:
        file.write(text)
    print(f"Wrote {output}. Replace every TODO in it.")
    return 0


def _validate(path: Path, pinot: Pinot, offline: bool, strict: bool) -> int:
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
    print(f"{_count(errors, 'error')}, {_count(warnings, 'warning')}")
    return int(errors > 0 or (strict and warnings > 0))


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
    content = _read_request(text)
    if len(service.entries) == 1:
        content.setdefault("dataset", *service.entries)
    tool = _tool_for(content)
    try:
        request = TOOLS[tool].model_validate(content)
    except ValidationError as error:
        lines = [f"This was read as a request for {tool}."]
        raise ValueError("\n".join(lines + misfits(error, TOOLS[tool]))) from None
    result = getattr(service, tool)(request)
    if as_json:
        print(json.dumps(result.content, indent=2, ensure_ascii=False))
    else:
        print(result.text)
    return 0


def _tool_for(content: Mapping[str, Any]) -> str:
    """Find the tool whose arguments are the most like the fields of a request."""

    def likeness(tool: str) -> tuple[int, int]:
        fields = TOOLS[tool].model_fields
        # A misspelt field still counts, but less than one that is right.
        found = [
            2 if name in fields else bool(closest(name, fields)) for name in content
        ]
        return sum(found), -len(fields)

    return max(TOOLS, key=likeness)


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
