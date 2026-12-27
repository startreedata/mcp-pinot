"""Read-only operational checks of semantic models, for operators and scheduled CI.

All commands are opt-in and read-only:

``drift``
    Compare named models with their lock file, and, against an explicit target, with
    the tables in Pinot. Without a target, only the files are compared and the report
    says that Pinot was not asked.

``scheduled``
    ``drift`` as the deployment configures it through environment variables. This is
    what the scheduled workflow runs. Only a configuration that is entirely unset is
    skipped with 0.

``replay``
    Replay the verified cases of $SEMANTIC_VERIFIED_CASES on the configured target,
    once ``drift`` against it is clean and every approved verified query has a case
    with expected rows. It prints only a status; ``--report`` adds counts and hashes.

``distributed``
    For each case of a cases file, plan the SQL of one fixed time window with the
    semantic layer. Then ask for ``EXPLAIN PLAN FOR`` that SQL with the star-tree on
    and with the control ``useStarTree=false``, and after that run the SQL itself
    several times in each arm. It compares the rows by their column types, keeps
    Pinot's counters, and tells whether more than one server answered and which
    segment types took part, when the broker shows that. Star-tree use is only taken
    from the plans. It reports client latency p50 and p95. It is for data that the
    operator owns and that belongs to no tenant.

No command prints rows, SQL text, plan operators or Pinot's error messages, only
counts, hashes, codes and the semantic layer's own reasons. Addresses and tokens are
masked in what is printed.

Exit codes: 0 when the checks pass, 1 when drift or a mismatch is found, 2 when a
command is refused, used wrongly or configured incompletely, and 3 when the result is
inconclusive: Pinot couldn't be reached, an answer was incomplete, rows couldn't be
compared, the control didn't apply, a configured environment names no target, or
there is no approved model or verified query that a target check could cover.
"""

import argparse
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
import hashlib
import io
import json
import logging
import math
import os
from pathlib import Path
import re
import sys
import time
from typing import Any

from pinotdb import NativeQueryResult
import sqlglot
from sqlglot.errors import SqlglotError

from mcp_pinot.semantic.deadlines import agent_budget
from mcp_pinot.semantic.engine import Pinot, run
from mcp_pinot.semantic.findings import Findings
from mcp_pinot.semantic.loader import Loaded, ModelError, load_models
from mcp_pinot.semantic.locks import Drift, check_drift_with_hash
from mcp_pinot.semantic.request import TOOLS, VerifiedRequest
from mcp_pinot.semantic.service import QUERY, UNREACHABLE, VERIFIED, Service

PASSED, FOUND, REFUSED, INCONCLUSIVE = 0, 1, 2, 3
REPORT_FORMAT = "pinot.semantic.ops-report/v1"
CASES_FORMAT = "pinot.semantic.ops-cases/v1"
# The deployment names its cluster here, and a command must name the same one.
TARGET_VARIABLE = "SEMANTIC_OPS_TARGET"
# What the scheduled check reads from the deployment configuration.
PATH_VARIABLES = ("SEMANTIC_MODELS_PATH", "SEMANTIC_LOCK_PATH")
ENVIRONMENT_VARIABLE = "SEMANTIC_DRIFT_ENVIRONMENT"
APPROVED_VARIABLE = "SEMANTIC_APPROVED_ONLY"
# The cases that replay the verified queries. Unset means no replay.
CASES_VARIABLE = "SEMANTIC_VERIFIED_CASES"
# Match the operator name, never a column or value in the plan's predicate.
_TREE_MARKER = re.compile(r"^\s*(?:[A-Z0-9]+_)*STAR_?TREE(?:_|\b)", re.IGNORECASE)
# Of row comparisons: equal, different, or impossible to tell apart.
SAME, DIFFERENT, AMBIGUOUS = "same", "different", "ambiguous"
_TOLERANT = {"FLOAT", "DOUBLE"}
# A float holds every whole number up to here, and not all of those above it.
_EXACT_FLOAT = 2**53
_UNSURE = object()
# Without these in the environment itself, the client would fall back to localhost.
_CONNECTION_VARIABLES = (
    ("PINOT_CONTROLLER_URL",),
    ("PINOT_BROKER_URL", "PINOT_BROKER_HOST"),
)
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
_MOST_RUNS = 100
# The counters that Pinot returns for a query, kept as they are when they are numbers.
COUNTERS = (
    "timeUsedMs",
    "numDocsScanned",
    "totalDocs",
    "numEntriesScannedInFilter",
    "numEntriesScannedPostFilter",
    "numSegmentsQueried",
    "numSegmentsProcessed",
    "numSegmentsMatched",
    "numSegmentsPrunedByServer",
    "numSegmentsPrunedInvalid",
    "numConsumingSegmentsQueried",
    "numConsumingSegmentsProcessed",
    "numConsumingSegmentsMatched",
    "offlineThreadCpuTimeNs",
    "realtimeThreadCpuTimeNs",
    "offlineTotalCpuTimeNs",
    "realtimeTotalCpuTimeNs",
)
# How the semantic layer says that a table definition could not be read at all.
_UNREACHED = (
    "Pinot can't be reached",
    "Pinot answered with HTTP",
    "The answer isn't what Pinot's controller sends",
)
_URL = re.compile(r"\b[a-zA-Z][a-zA-Z0-9+.-]*://[^\s'\"<>]+")
_SECRET = re.compile(r"(?i)\b(bearer|basic|token|password)(\s*[=:]?\s*)\S+")

Connect = Callable[[], Pinot]


class Refusal(ValueError):
    """A command that is not run, because of how it was asked."""


def safe(text: str, most: int = 300) -> str:
    """Mask addresses and credentials, and keep a line short."""
    text = _URL.sub("<url>", text)
    text = _SECRET.sub(lambda found: f"{found[1]}{found[2]}<hidden>", text)
    text = " ".join(text.split())
    return text if len(text) <= most else text[: most - 3] + "..."


def main(
    argv: Sequence[str] | None = None,
    connect: Connect | None = None,
    now: Callable[[], int] | None = None,
) -> int:
    """Run one command and return its exit code.

    ``connect`` makes the client of the target; by default from the PINOT_* settings.
    ``now`` is the clock of the semantic layer, in milliseconds.
    """
    args = _parser().parse_args(argv)
    try:
        if args.command == "replay":
            evidence: dict[str, Any] = {}
            status, code = replay(
                os.environ, within=args.within, connect=connect, evidence=evidence
            )
            if args.report is not None:
                _write(
                    args.report,
                    {
                        "format": REPORT_FORMAT,
                        "check": "replay",
                        "status": status,
                        "exit_code": code,
                    }
                    | evidence,
                )
            print(f"replay: {status}\nexit code {code}")
            return code
        if args.command == "scheduled":
            report, target = scheduled(
                os.environ, offline=args.offline, within=args.within, connect=connect
            )
            return _emit(report, target, args)
        _inside(
            args.within,
            [
                args.models,
                getattr(args, "lock", None),
                getattr(args, "cases", None),
            ],
        )
        target = _target(args.target)
        if args.command == "drift":
            report = drift(
                args.models,
                args.lock,
                _client(target, connect),
                names=args.model,
                approved_only=args.approved_only,
            )
        else:
            if target is None:
                raise Refusal(
                    "distributed needs --target, since it runs queries on Pinot"
                )
            report = distributed(
                args.models,
                _read_cases(args.cases),
                _client(target, connect),
                names=args.model,
                runs=args.runs,
                timeout_ms=args.timeout_ms,
                require_distributed=args.require_distributed,
                now=now,
            )
    except Refusal as error:
        print(f"refused: {safe(str(error))}", file=sys.stderr)
        return REFUSED
    return _emit(report, target, args)


def _emit(report: dict[str, Any], target: str | None, args: Any) -> int:
    report = {"format": REPORT_FORMAT, "target": target, **report}
    if args.report is not None:
        _write(args.report, report)
    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        print("\n".join(_lines(report)))
    return int(report["exit_code"])


def _write(path: Path, report: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="semantic_ops",
        description="Read-only operational checks of semantic models.",
        epilog=(
            "Pinot is only asked with --target NAME, and NAME must equal "
            f"${TARGET_VARIABLE}. The PINOT_* settings of the environment name the "
            "cluster. Exit codes: 0 passed, 1 found drift or a mismatch, 2 refused, "
            "3 inconclusive."
        ),
    )
    commands = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")
    drift_ = commands.add_parser(
        "drift", help="compare models with their lock, and with Pinot for a target"
    )
    drift_.add_argument("models", type=Path, help="model file, or a folder of them")
    drift_.add_argument("--lock", type=Path, required=True, help="lock file to read")
    drift_.add_argument(
        "--approved-only",
        action="store_true",
        help="leave drafts out, as a server does",
    )
    checks = commands.add_parser(
        "distributed",
        help="compare star-tree on and off for fixed windows, with counters",
    )
    checks.add_argument("models", type=Path, help="model file, or a folder of them")
    checks.add_argument("cases", type=Path, help=f"file of the format {CASES_FORMAT}")
    checks.add_argument(
        "--runs", type=int, default=5, help="runs of each arm (default 5)"
    )
    checks.add_argument(
        "--timeout-ms", type=int, default=10_000, help="time limit of each query"
    )
    checks.add_argument(
        "--require-distributed",
        action="store_true",
        help="be inconclusive unless every complete answer came from 2+ servers",
    )
    planned = commands.add_parser(
        "scheduled",
        help="drift as the deployment configures it, for scheduled CI",
        description=(
            f"Reads {', '.join(PATH_VARIABLES)}, {ENVIRONMENT_VARIABLE}, "
            f"{TARGET_VARIABLE} and {APPROVED_VARIABLE} (default true) from the "
            "environment. Nothing configured skips with 0; incomplete paths refuse "
            "with 2; an environment without a target is inconclusive with 3."
        ),
    )
    planned.add_argument(
        "--offline",
        action="store_true",
        help="compare only the files with the lock, even if a target is configured",
    )
    replayed = commands.add_parser(
        "replay",
        help="replay verified cases on the configured target, printing only a status",
    )
    replayed.add_argument(
        "--within",
        type=Path,
        required=True,
        help="refuse models, lock or cases outside this folder",
    )
    replayed.add_argument(
        "--report", type=Path, help="write status, counts and hashes here as JSON"
    )
    for command in (drift_, checks, planned):
        command.add_argument(
            "--within",
            type=Path,
            help="refuse models, lock or cases outside this folder",
        )
        command.add_argument("--report", type=Path, help="also write the JSON here")
        command.add_argument("--json", action="store_true", help="print the JSON")
    for command in (drift_, checks):
        command.add_argument(
            "--model",
            action="append",
            default=[],
            metavar="ID",
            help="only this model, can be given more than once",
        )
        command.add_argument(
            "--target",
            help=f"name of the cluster to ask; must equal ${TARGET_VARIABLE}",
        )
    return parser


def _inside(folder: Path | None, paths: Iterable[Path | None]) -> None:
    if folder is None:
        return
    root = folder.resolve()
    for path in paths:
        if path is not None and not path.resolve().is_relative_to(root):
            raise Refusal(f"{path} is outside {folder}")


def _target(target: str | None) -> str | None:
    """Accept a target only if the deployment names the same one."""
    if target is None or target == "":
        return None
    if not _NAME.fullmatch(target):
        raise Refusal("write the target as letters, digits, '.', '_' or '-'")
    configured = os.environ.get(TARGET_VARIABLE, "")
    if configured != target:
        raise Refusal(
            f"the target {target} is not the one that ${TARGET_VARIABLE} names"
            if configured
            else f"${TARGET_VARIABLE} is not set, so no target can be asked"
        )
    return target


def _client(target: str | None, connect: Connect | None) -> Pinot | None:
    if target is None:
        return None
    if connect is not None:
        return connect()
    for names in _CONNECTION_VARIABLES:
        if not any(os.environ.get(name) for name in names):
            raise Refusal(f"{' or '.join(names)} must be set for a target")
    # Only here, so that the offline checks need nothing of the server.
    from mcp_pinot.config import load_pinot_config
    from mcp_pinot.pinot_client import PinotClient

    return PinotClient(load_pinot_config())


def _named(path: Path | Loaded, names: Sequence[str]) -> Loaded:
    """Load models, and keep only the named ones if there are names."""
    try:
        loaded = path if isinstance(path, Loaded) else load_models(path)
    except ModelError as error:
        raise Refusal(str(error)) from None
    if not names:
        return loaded
    ids = {model.id for model in loaded.models.values()}
    if missing := sorted(set(names) - ids):
        raise Refusal(f"no model has the id {', '.join(missing)}")
    kept = {name: m for name, m in loaded.models.items() if m.id in names}
    return Loaded(kept, loaded.problems)


# Drift.


def drift(
    models: Path | Loaded,
    lock: Path,
    pinot: Pinot | None,
    *,
    names: Sequence[str] = (),
    approved_only: bool = False,
) -> dict[str, Any]:
    """Compare models with their lock, and with Pinot if there is a client."""
    loaded = _named(models, names)
    found, digest = check_drift_with_hash(loaded, lock, pinot, drafts=not approved_only)
    if names:
        # The lock still has the models that were not named.
        found = [item for item in found if not _unnamed(item, names)]
    unreached = [item for item in found if item.text.startswith(_UNREACHED)]
    drifted = [item for item in found if item not in unreached]
    covered = [
        model
        for model in loaded.models.values()
        if not approved_only or model.status == "approved"
    ]
    if drifted:
        status, code = "drift", FOUND
    elif unreached:
        status, code = "unreachable", INCONCLUSIVE
    elif pinot is None:
        status, code = "no_drift_offline", PASSED
    elif not covered:
        # No table was compared, so this is not a clean target.
        status, code = "nothing_to_check", INCONCLUSIVE
    else:
        status, code = "no_drift", PASSED
    return {
        "check": "drift",
        "status": status,
        "exit_code": code,
        "pinot_checked": pinot is not None,
        "models": sorted({model.id for model in loaded.models.values()}),
        "checked_models": sorted({model.id for model in covered}),
        "verified_queries": sum(len(model.verified_queries) for model in covered),
        "lock_sha256": digest,
        "checked_at": _checked_at(),
        "differences": [_drift_line(item) for item in drifted],
        "unreachable": [_drift_line(item) for item in unreached],
        "note": (
            "No target was named, so only the model files were compared with the "
            "lock and Pinot was not asked."
            if pinot is None
            else "The tables were read from the target's controller."
        ),
    }


def _checked_at() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def scheduled(
    environ: Mapping[str, str],
    *,
    offline: bool = False,
    within: Path | None = None,
    connect: Connect | None = None,
) -> tuple[dict[str, Any], str | None]:
    """Check drift as the deployment configures it, and say plainly what was not done.

    Returns the report and the target that was asked, if any.
    """
    models, lock = (environ.get(name, "").strip() for name in PATH_VARIABLES)
    environment = environ.get(ENVIRONMENT_VARIABLE, "").strip()
    named = environ.get(TARGET_VARIABLE, "").strip()
    approved_only = environ.get(APPROVED_VARIABLE, "true").strip().lower() != "false"
    empty: dict[str, Any] = {
        "check": "drift",
        "environment": environment or None,
        "pinot_checked": False,
        "models": [],
        "differences": [],
        "unreachable": [],
    }
    if not (models or lock or environment):
        return empty | {
            "status": "skipped_unconfigured",
            "exit_code": PASSED,
            "note": (
                f"Nothing is configured: {', '.join(PATH_VARIABLES)} and "
                f"{ENVIRONMENT_VARIABLE} are all unset, so nothing was checked."
            ),
        }, None
    given = dict(zip(PATH_VARIABLES, (models, lock), strict=True))
    if missing := [name for name, value in given.items() if not value]:
        why = f" although {ENVIRONMENT_VARIABLE} is {environment}" * bool(environment)
        return empty | {
            "status": "incomplete_configuration",
            "exit_code": REFUSED,
            "note": (
                f"{' and '.join(missing)} {'is' if len(missing) == 1 else 'are'} not "
                f"set{why}, so nothing was checked."
            ),
        }, None
    _inside(within, [Path(models), Path(lock)])
    online = bool(environment) and not offline
    if online and not named:
        return empty | {
            "status": "target_not_named",
            "exit_code": INCONCLUSIVE,
            "note": (
                f"The environment {environment} is configured, but it sets no "
                f"{TARGET_VARIABLE}, so Pinot was not checked."
            ),
        }, None
    target = _target(named) if online else None
    report = drift(
        Path(models), Path(lock), _client(target, connect), approved_only=approved_only
    )
    if offline and environment:
        report["note"] += f" The target of {environment} is checked by another job."
    return report | {"environment": environment or None}, target


def replay(
    environ: Mapping[str, str],
    *,
    within: Path,
    connect: Connect | None = None,
    evidence: dict[str, Any] | None = None,
) -> tuple[str, int]:
    """Replay the verified cases on the configured target, and tell only how it went.

    The models are compared with their lock and the target's tables first, and no query
    runs if that finds anything, or if an approved verified query has no case with
    expected rows. All that the replay writes and logs is dropped, because it holds
    rows. Returns a fixed status and the exit code. ``evidence`` is filled with counts
    and hashes only.
    """
    names = (*PATH_VARIABLES, ENVIRONMENT_VARIABLE, TARGET_VARIABLE, CASES_VARIABLE)
    values = [environ.get(name, "").strip() for name in names]
    if missing := [
        name for name, value in zip(names, values, strict=True) if not value
    ]:
        raise Refusal(f"replay needs {', '.join(missing)}")
    models, lock, _, named, cases = values
    _inside(within, [Path(models), Path(lock), Path(cases)])
    if not Path(cases).is_file():
        raise Refusal(f"{CASES_VARIABLE} is not a file")
    target = _target(named)
    evidence = {} if evidence is None else evidence
    evidence |= {"target": target, "checked_at": _checked_at()}
    disabled = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            pinot = _client(target, connect)
            if pinot is None:  # Not for a named target.
                return "not_validated", INCONCLUSIVE
            return _replay(Path(models), Path(lock), Path(cases), pinot, evidence)
    except Refusal:
        raise
    except Exception:  # A message or a traceback can hold values.
        return "error", INCONCLUSIVE
    finally:
        logging.disable(disabled)


def _replay(
    models: Path, lock: Path, cases: Path, pinot: Pinot, evidence: dict[str, Any]
) -> tuple[str, int]:
    # The cases must run against the same models that passed the lock check.
    loaded = _named(models, ())
    checked = drift(loaded, lock, pinot, approved_only=True)
    evidence |= {
        "drift_status": checked["status"],
        "approved_models": len(checked["checked_models"]),
        "approved_verified_queries": checked["verified_queries"],
        # Those whose rows matched in this run, so none until the cases have run.
        "covered_verified_queries": 0,
        "lock_sha256": checked["lock_sha256"],
    }
    if checked["status"] != "no_drift":
        return "not_validated", checked["exit_code"]
    # Only here, so that the other commands don't need the evaluation.
    from mcp_pinot.semantic.evaluation import CasesError, check, load_cases

    service = Service.load(loaded, pinot)
    wanted = {
        (f"{entry.model.id}@{entry.model.version}", query.id)
        for entry in service.entries.values()
        for query in entry.model.verified_queries
    }
    if not wanted:
        return "nothing_to_replay", INCONCLUSIVE
    try:
        corpus, digest = load_cases(cases)
    except CasesError:
        return "invalid_cases", REFUSED
    evidence["cases_sha256"] = digest
    # A case that expects no rows would also match a table that lost its data.
    proving = [case for case in corpus.cases if case.expect.rows]
    others = [case for case in corpus.cases if not case.expect.rows]
    if wanted - {_asked(service, case.tool, case.arguments) for case in proving}:
        return "incomplete_coverage", FOUND
    # Filled from the provenance of the answers whose rows match.
    matched: set[tuple[str, str]] = set()
    failures = check(service, corpus.model_copy(update={"cases": proving}), matched)
    failures += check(service, corpus.model_copy(update={"cases": others}))
    total = len(corpus.cases)
    evidence |= {
        "covered_verified_queries": len(wanted & matched),
        "total": total,
        "passed": total - len(failures),
        "failed": len(failures),
    }
    if failures:
        return "failed", FOUND
    if wanted - matched:
        return "incomplete_coverage", FOUND
    return "passed", PASSED


def _asked(
    service: Service, tool: str, arguments: Mapping[str, Any]
) -> tuple[str, str] | None:
    """Name the model and the verified query that a case would run, if it runs one."""
    if tool != VERIFIED:
        return None
    try:
        request = VerifiedRequest.model_validate(arguments)
    except ValueError:
        return None
    # As the service does, so that a dataset can also be named by its table.
    entry = service._find(request.dataset, Findings())
    if entry is None or request.dry_run:
        return None
    return f"{entry.model.id}@{entry.model.version}", request.id


def _unnamed(item: Drift, names: Sequence[str]) -> bool:
    model_id = item.subject.rsplit(" (", 1)[0]
    return item.text == "is in the lock, but there is no model" and (
        model_id not in names
    )


def _drift_line(item: Drift) -> dict[str, str]:
    return {"subject": safe(item.subject), "text": safe(item.text)}


# Distributed validation.


@dataclass
class _Recorder:
    """Hand queries to Pinot, and keep the last native answer for its counters."""

    pinot: Pinot
    last: NativeQueryResult | None = None

    @property
    def database(self) -> str:
        return self.pinot.database

    def run_generated_query(
        self,
        sql: str,
        *,
        table: str,
        options: Sequence[str],
        timeout_ms: int,
        request_id: str,
    ) -> NativeQueryResult:
        self.last = None
        self.last = self.pinot.run_generated_query(
            sql,
            table=table,
            options=options,
            timeout_ms=timeout_ms,
            request_id=request_id,
        )
        return self.last

    def get_table_definition(self, table_name: str) -> dict[str, Any] | None:
        return self.pinot.get_table_definition(table_name)

    def is_table_visible(self, table_name: str) -> bool:
        return self.pinot.is_table_visible(table_name)


@dataclass
class _Call:
    """One run of one arm: what came back, without its rows."""

    status: str
    reason: str | None = None
    latency_ms: float | None = None
    servers_queried: int | None = None
    servers_responded: int | None = None
    counters: dict[str, int | float] = field(default_factory=dict)
    rows: Sequence[Sequence[Any]] | None = None
    row_count: int | None = None
    columns: Sequence[str] = ()
    types: Sequence[str] = ()

    def shown(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "reason": self.reason,
            "latency_ms": self.latency_ms,
            "servers_queried": self.servers_queried,
            "servers_responded": self.servers_responded,
            "row_count": self.row_count,
            "counters": self.counters,
        }


def _read_cases(path: Path) -> dict[str, Any]:
    try:
        content = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError) as error:
        raise Refusal(f"{path} can't be read: {error}") from None
    if not isinstance(content, dict) or content.get("format") != CASES_FORMAT:
        raise Refusal(f"{path} is not a cases file of the format {CASES_FORMAT}")
    data = content.get("data")
    if not (
        isinstance(data, dict)
        and data.get("owner") == "internal"
        and data.get("tenant") is False
    ):
        raise Refusal(
            f'{path} must say "data": {{"owner": "internal", "tenant": false}}; '
            "this check is only for data that the operator owns"
        )
    cases = content.get("cases")
    if not isinstance(cases, list) or not cases:
        raise Refusal(f"{path}: cases: write a list of at least one case")
    seen: set[str] = set()
    for index, case in enumerate(cases, 1):
        place = f"{path}: cases[{index}]"
        if not isinstance(case, dict):
            raise Refusal(f"{place}: write an object")
        name, request = case.get("id"), case.get("request")
        if not isinstance(name, str) or not _NAME.fullmatch(name) or name in seen:
            raise Refusal(f"{place}.id: write a new id of letters, digits, . _ -")
        seen.add(name)
        if not isinstance(request, dict) or not isinstance(request.get("dataset"), str):
            raise Refusal(f"{place}.request: name its dataset")
        window = request.get("time")
        if not (
            isinstance(window, dict)
            and isinstance(window.get("start"), str)
            and isinstance(window.get("end"), str)
        ):
            raise Refusal(
                f"{place}.request.time: write a fixed start and end, so that both "
                "arms ask for the same window"
            )
    return content


def distributed(
    models: Path,
    cases: Mapping[str, Any],
    pinot: Pinot | None,
    *,
    names: Sequence[str] = (),
    runs: int = 5,
    timeout_ms: int = 10_000,
    require_distributed: bool = False,
    now: Callable[[], int] | None = None,
) -> dict[str, Any]:
    """Run each case with the star-tree on and off, and compare what comes back."""
    if pinot is None:
        raise Refusal("distributed needs a target")
    if not 1 <= runs <= _MOST_RUNS:
        raise Refusal(f"--runs must be from 1 to {_MOST_RUNS}")
    if timeout_ms < 1:
        raise Refusal("--timeout-ms must be positive")
    loaded = _named(models, names)
    if not loaded.models:
        raise Refusal("there is no model to check")
    service = (
        Service(loaded, pinot, drafts=True)
        if now is None
        else Service(loaded, pinot, now, drafts=True)
    )
    recorder = _Recorder(pinot)
    results = [
        _case(service, recorder, case, runs, timeout_ms) for case in cases["cases"]
    ]
    for result in results:
        if (
            require_distributed
            and result["status"] == "match"
            and result["evidence"]["multiple_servers"] != "every_complete_answer"
        ):
            result["status"] = "not_distributed"
    statuses = {result["status"] for result in results}
    if "mismatch" in statuses:
        code = FOUND
    elif statuses - {"match"}:
        code = INCONCLUSIVE
    else:
        code = PASSED
    return {
        "check": "distributed",
        "status": {PASSED: "match", FOUND: "mismatch"}.get(code, "inconclusive"),
        "exit_code": code,
        "pinot_checked": True,
        "runs": runs,
        "cases": results,
        "note": (
            "Latency is client wall time of these runs, warm caches included. It is a "
            "measurement, not a performance claim. Servers and segment types are only "
            "what the broker reported. Star-tree use is only what the plans show; "
            "they ran before the timed runs."
        ),
    }


def _case(
    service: Service,
    recorder: _Recorder,
    case: Mapping[str, Any],
    runs: int,
    timeout_ms: int,
) -> dict[str, Any]:
    name = case["id"]
    request = dict(case["request"])
    result: dict[str, Any] = {"id": name, "dataset": request["dataset"]}
    entry = service.entries.get(request["dataset"])
    if entry is None:
        return result | {"status": "failed", "reason": "the dataset is not loaded"}
    table = entry.model.dataset.table
    try:
        sql, options = _plan(service, request)
    except UNREACHABLE as error:
        return result | {"status": "failed", "reason": _failure(error)}
    except _NotPlanned as error:
        return result | {"status": "failed", "reason": str(error)}
    result["table"] = table
    result["sql_sha256"] = hashlib.sha256(sql.encode()).hexdigest()
    result["ordered"] = ordered = _is_ordered(sql)
    arms: dict[str, list[_Call]] = {"star_tree": [], "no_star_tree": []}
    controls = {"star_tree": [], "no_star_tree": ["useStarTree=false"]}
    # The plans come first, so that none of them runs between or inside timed runs.
    plans = {
        arm: _explain(
            recorder,
            sql,
            table=table,
            options=[*options, *controls[arm]],
            timeout_ms=timeout_ms,
            request_id=f"semantic-ops-{name}-{arm}-plan",
        )
        for arm in arms
    }
    for index in range(runs):
        # The order changes from run to run, so that neither always warms the cache.
        order = list(arms) if index % 2 == 0 else list(reversed(arms))
        for arm in order:
            arms[arm].append(
                _call(
                    recorder,
                    sql,
                    table=table,
                    options=[*options, *controls[arm]],
                    timeout_ms=timeout_ms,
                    request_id=f"semantic-ops-{name}-{arm}-{index + 1}",
                )
            )
    result["status"] = _verdict(arms, ordered)
    tree = _tree(plans, arms)
    if (
        result["status"] == "match"
        and tree["finding"] == "control_plan_shows_star_tree"
    ):
        # Then the two arms were not star-tree on and off.
        result["status"] = "control_not_applied"
    result["arms"] = {
        arm: {
            "latency_ms": _latency(calls),
            "complete_runs": sum(call.status == "complete" for call in calls),
            "runs": [call.shown() for call in calls],
        }
        for arm, calls in arms.items()
    }
    result["evidence"] = _evidence(arms, recorder.pinot, table) | {"star_tree": tree}
    return result


def _is_ordered(sql: str) -> bool:
    """Tell whether the SQL promises an order. SQL that can't be read is held to one."""
    try:
        return sqlglot.parse_one(sql).args.get("order") is not None
    except SqlglotError:
        return True


def _explain(
    recorder: _Recorder,
    sql: str,
    *,
    table: str,
    options: Sequence[str],
    timeout_ms: int,
    request_id: str,
) -> dict[str, Any]:
    """Ask for the plan of one arm, and keep only whether it reads a star-tree.

    The operators can hold the values of filters, so none of them is kept.
    """

    def unavailable(reason: str) -> dict[str, Any]:
        return {
            "status": "unavailable",
            "reason": reason,
            "operators": None,
            "star_tree_operators": None,
        }

    try:
        answer = run(
            recorder,
            f"EXPLAIN PLAN FOR {sql}",
            table=table,
            timeout_ms=timeout_ms,
            request_id=request_id,
            options=options,
        )
    except UNREACHABLE as error:
        return unavailable(_failure(error))
    if answer.reason:
        return unavailable(answer.reason.code)
    names = [str(name).lower() for name in answer.columns]
    if "operator" not in names:
        return unavailable("NO_OPERATOR_COLUMN")
    steps = [str(row[names.index("operator")]) for row in answer.rows]
    if not steps or steps == ["BROKER_EVALUATE"]:
        # The broker answered alone, so no segment was planned.
        return unavailable("NO_SEGMENT_PLAN")
    return {
        "status": "available",
        "reason": None,
        "operators": len(steps),
        "star_tree_operators": sum(bool(_TREE_MARKER.search(s)) for s in steps),
    }


class _NotPlanned(Exception):
    """The semantic layer did not plan the request."""


def _plan(service: Service, request: dict[str, Any]) -> tuple[str, list[str]]:
    tool = VERIFIED if "id" in request else QUERY
    request["dry_run"] = True
    try:
        parsed = TOOLS[tool].model_validate(request)
    except ValueError as error:
        said = safe(str(error))
        raise _NotPlanned(f"the request doesn't fit {tool}: {said}") from None
    with agent_budget():
        planned = getattr(service, tool)(parsed)
    content = planned.content
    if content.get("status") != "planned":
        codes = [
            str(item.get("code"))
            for item in (content.get("refusal") or {}).get("reasons") or []
            if isinstance(item, Mapping)
        ]
        said = f": {', '.join(codes)}" if codes else ""
        raise _NotPlanned(f"the layer did not plan it ({content.get('status')}{said})")
    plan = content["plan"]
    options = [item for item in str(plan.get("options") or "").split(";") if item]
    return plan["sql"], options


def _call(
    recorder: _Recorder,
    sql: str,
    *,
    table: str,
    options: Sequence[str],
    timeout_ms: int,
    request_id: str,
) -> _Call:
    started = time.perf_counter()
    try:
        answer = run(
            recorder,
            sql,
            table=table,
            timeout_ms=timeout_ms,
            request_id=request_id,
            options=options,
        )
    except UNREACHABLE as error:
        return _Call("failed", _failure(error))
    latency = round((time.perf_counter() - started) * 1000, 3)
    native = recorder.last
    statistics = native.query_statistics if native else {}
    counters: dict[str, int | float] = {}
    for name in COUNTERS:
        value = statistics.get(name)
        if isinstance(value, int | float) and not isinstance(value, bool):
            if not math.isfinite(value):
                continue
            counters[name] = value
    metadata = native.metadata if native else None
    call = _Call(
        "complete" if answer.reason is None else "incomplete",
        answer.reason.code if answer.reason else None,
        latency,
        metadata.servers_queried if metadata else None,
        metadata.servers_responded if metadata else None,
        counters,
    )
    if answer.reason is None:
        call.rows, call.row_count = answer.rows, len(answer.rows)
        call.columns, call.types = answer.columns, answer.types
    return call


def _failure(error: BaseException) -> str:
    """Name what went wrong without its message, which can hold addresses."""
    response = getattr(error, "response", None)
    status = getattr(response, "status_code", None)
    return type(error).__name__ + (f" (HTTP {status})" if status else "")


def _verdict(arms: Mapping[str, Sequence[_Call]], ordered: bool) -> str:
    """Require all complete answers to agree, regardless of arm or run order."""
    calls = [call for calls in arms.values() for call in calls]
    complete = [call for call in calls if call.rows is not None]
    # Closeness isn't transitive. Keep distinct results, up to two arms of
    # _MOST_RUNS each, and stop at the first mismatch.
    seen: list[_Call] = []
    ambiguous = False
    for call in complete:
        for other in seen:
            result = compare(call, other, ordered)
            if result == DIFFERENT:
                return "mismatch"
            if result == AMBIGUOUS:
                ambiguous = True
            elif call.rows == other.rows:
                # An identical answer has already been compared with the rest.
                break
        else:
            seen.append(call)
    if ambiguous:
        return "ambiguous"
    if all(call.status == "failed" for call in calls):
        return "failed"
    if len(complete) < len(calls) or not all(
        any(call.rows is not None for call in arm) for arm in arms.values()
    ):
        return "incomplete"
    return "match"


def compare(one: _Call, other: _Call, ordered: bool) -> str:
    """Compare the rows of two complete answers by the types of their columns.

    Whole numbers, texts and decimals must be equal. FLOAT and DOUBLE may differ in
    their last bits, since a star-tree adds up stored partial sums. Rows are compared
    in order if the SQL promises one; if they only differ in order, that can be a tie
    or not, so it is ambiguous. Answers whose columns or types differ can't be
    compared, and neither can rows that can't be paired up.
    """
    if one.rows is None or other.rows is None:
        return AMBIGUOUS
    shapes = [(list(it.columns), list(it.types)) for it in (one, other)]
    if shapes[0] != shapes[1]:
        return AMBIGUOUS
    if len(one.types) != len(one.columns):
        return AMBIGUOUS
    kinds = [str(kind).upper() for kind in one.types]
    if not ordered:
        return _any_order(one.rows, other.rows, kinds)
    found = _in_order(one.rows, other.rows, kinds)
    if found == DIFFERENT and _any_order(one.rows, other.rows, kinds) == SAME:
        return AMBIGUOUS
    return found


def _worse(one: str, other: str) -> str:
    order = (SAME, AMBIGUOUS, DIFFERENT)
    return max(one, other, key=order.index)


def _in_order(
    left: Sequence[Sequence[Any]], right: Sequence[Sequence[Any]], kinds: list[str]
) -> str:
    if len(left) != len(right):
        return DIFFERENT
    found = SAME
    for one, other in zip(left, right, strict=True):
        if len(one) != len(kinds) or len(other) != len(kinds):
            return AMBIGUOUS
        for a, b, kind in zip(one, other, kinds, strict=True):
            found = _worse(found, _cell(a, b, kind))
    return found


def _any_order(
    left: Sequence[Sequence[Any]], right: Sequence[Sequence[Any]], kinds: list[str]
) -> str:
    if len(left) != len(right):
        return DIFFERENT
    if any(len(row) != len(kinds) for row in [*left, *right]):
        return AMBIGUOUS
    tolerant = [index for index, kind in enumerate(kinds) if kind in _TOLERANT]

    def key(row: Sequence[Any]) -> tuple[Any, ...]:
        return tuple(
            _exact(value, kinds[index])
            for index, value in enumerate(row)
            if index not in tolerant
        )

    keys, others = [key(row) for row in left], [key(row) for row in right]
    if any(value is _UNSURE for found in [*keys, *others] for value in found):
        return AMBIGUOUS
    if Counter(keys) != Counter(others):
        return DIFFERENT
    if not tolerant:
        return SAME
    if len(set(keys)) < len(keys):
        # Rows with the same exact values can't be paired by their other values.
        return AMBIGUOUS
    paired = dict(zip(others, right, strict=True))
    found = SAME
    for found_key, row in zip(keys, left, strict=True):
        for index in tolerant:
            cell = _cell(row[index], paired[found_key][index], kinds[index])
            found = _worse(found, cell)
    return found


def _cell(a: Any, b: Any, kind: str) -> str:
    if kind in _TOLERANT and _is_number(a) and _is_number(b):
        if math.isnan(a) or math.isnan(b):
            return SAME if math.isnan(a) and math.isnan(b) else DIFFERENT
        return SAME if math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-9) else DIFFERENT
    if kind in _TOLERANT:
        return SAME if a == b else DIFFERENT
    one, other = _exact(a, kind), _exact(b, kind)
    if one is _UNSURE or other is _UNSURE:
        return AMBIGUOUS
    return SAME if one == other else DIFFERENT


def _is_number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def _exact(value: Any, kind: str) -> Any:
    """Return a value as it must be equal, or _UNSURE if a float hides its digits."""
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, float):
        if math.isfinite(value) and value.is_integer() and abs(value) <= _EXACT_FLOAT:
            return ("number", int(value))
        # Outside FLOAT and DOUBLE, a fraction or a big float can't be held exactly.
        return _UNSURE
    if isinstance(value, int):
        return ("number", value)
    if kind == "BIG_DECIMAL" and isinstance(value, str):
        try:
            return ("number", Decimal(value))
        except InvalidOperation:
            return ("text", value)
    if isinstance(value, list | dict):
        return ("json", json.dumps(value, sort_keys=True))
    return (type(value).__name__, value)


def _latency(calls: Sequence[_Call]) -> dict[str, Any]:
    """Nearest-rank p50 and p95 of the complete runs, with how many there were."""
    found = sorted(
        call.latency_ms
        for call in calls
        if call.status == "complete" and call.latency_ms is not None
    )
    if not found:
        return {"samples": 0, "p50": None, "p95": None}
    return {
        "samples": len(found),
        "p50": percentile(found, 50),
        "p95": percentile(found, 95),
    }


def percentile(values: Sequence[float], share: float) -> float:
    """Return the nearest-rank percentile of sorted values."""
    rank = max(1, math.ceil(share / 100 * len(values)))
    return values[rank - 1]


def _evidence(
    arms: Mapping[str, Sequence[_Call]], pinot: Pinot, table: str
) -> dict[str, Any]:
    complete = [
        call for calls in arms.values() for call in calls if call.rows is not None
    ]
    responded = [call.servers_responded for call in complete]
    if not complete or any(value is None for value in responded):
        servers = "unknown"
    elif all(value is not None and value >= 2 for value in responded):
        servers = "every_complete_answer"
    elif any(value is not None and value >= 2 for value in responded):
        servers = "some_complete_answers"
    else:
        servers = "no"
    return {
        "multiple_servers": servers,
        "most_servers_responded": max(
            (value for value in responded if value is not None), default=None
        ),
        "segment_types": _segment_types(complete),
        "table_parts": _parts(pinot, table),
    }


def _segment_types(calls: Sequence[_Call]) -> list[str]:
    """Name the segment types that the counters show, and nothing they don't show."""
    shown = {
        "offline": ("offlineThreadCpuTimeNs", "offlineTotalCpuTimeNs"),
        "realtime": ("realtimeThreadCpuTimeNs", "realtimeTotalCpuTimeNs"),
        "consuming": ("numConsumingSegmentsQueried",),
    }
    return sorted(
        kind
        for kind, names in shown.items()
        if any(call.counters.get(name, 0) > 0 for call in calls for name in names)
    )


def _parts(pinot: Pinot, table: str) -> list[str]:
    """Name the parts of the table that its definition has, if it can be read."""
    try:
        definition = pinot.get_table_definition(table) or {}
    except UNREACHABLE:
        return []
    parts = ("offline", "realtime")
    return [part for part in parts if isinstance(definition.get(part), dict)]


def _tree(
    plans: Mapping[str, Mapping[str, Any]], arms: Mapping[str, Sequence[_Call]]
) -> dict[str, Any]:
    """Say whether the plans read a star-tree. Documents scanned are only shown.

    Fewer documents can also come from pruning or caching, so they prove nothing.
    """
    on, off = plans["star_tree"], plans["no_star_tree"]
    if off["status"] == "available" and off["star_tree_operators"]:
        finding = "control_plan_shows_star_tree"
    elif on["status"] != "available":
        finding = "unavailable"
    elif on["star_tree_operators"]:
        finding = "plan_shows_star_tree"
    else:
        finding = "plan_shows_no_star_tree"

    def docs(calls: Sequence[_Call]) -> int | float | None:
        found = sorted(
            call.counters["numDocsScanned"]
            for call in calls
            if call.rows is not None and "numDocsScanned" in call.counters
        )
        return percentile(found, 50) if found else None

    return {
        "finding": finding,
        "plans": {arm: dict(plan) for arm, plan in plans.items()},
        "median_docs_scanned": {arm: docs(calls) for arm, calls in arms.items()},
    }


# Text.


def _lines(report: Mapping[str, Any]) -> list[str]:
    target = report.get("target") or "none"
    lines = [f"{report['check']}: {report['status']} (target: {target})"]
    if report["check"] == "drift":
        for item in report["differences"]:
            lines.append(f"  drift: {item['subject']}: {item['text']}")
        for item in report["unreachable"]:
            lines.append(f"  unreachable: {item['subject']}: {item['text']}")
    else:
        for case in report["cases"]:
            lines.append(f"  {case['id']}: {case['status']}")
            if "reason" in case:
                lines.append(f"    {case['reason']}")
            if "evidence" not in case:
                continue
            evidence = case["evidence"]
            tree = evidence["star_tree"]
            lines.append(
                f"    servers: {evidence['multiple_servers']}, most responded "
                f"{evidence['most_servers_responded']}; segment types: "
                f"{', '.join(evidence['segment_types']) or 'not shown'}; star-tree "
                f"by plan: {tree['finding']}"
            )
            for arm, plan in tree["plans"].items():
                lines.append(
                    f"    {arm} plan: {plan['status']}"
                    + (
                        f", {plan['star_tree_operators']} of {plan['operators']} "
                        "operators read a star-tree"
                        if plan["status"] == "available"
                        else f" ({plan['reason']})"
                    )
                )
            for arm, facts in case["arms"].items():
                latency = facts["latency_ms"]
                lines.append(
                    f"    {arm}: {facts['complete_runs']}/{len(facts['runs'])} "
                    f"complete, p50 {latency['p50']} ms, p95 {latency['p95']} ms "
                    f"({latency['samples']} samples)"
                )
    lines.append(report["note"])
    lines.append(f"exit code {report['exit_code']}")
    return lines


if __name__ == "__main__":
    sys.exit(main())
