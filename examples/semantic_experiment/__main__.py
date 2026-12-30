"""``python -m examples.semantic_experiment prepare|plan|run|analyze|freeze|arm-a``.

Exit 0 when done. Exit 1 on failed or unproven analysis gates or missing sessions.
Exit 2 when an input can't be used.
See docs/semantic-experiment.md.
"""

import argparse
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
import hashlib
import json
from pathlib import Path
import sys
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

from sqlglot import exp

from mcp_pinot.semantic.evaluation import (
    UNUSABLE,
    CasesError,
    _parse,
    _read,
    load_cases,
)

from . import arm_a, stub_runner
from .analysis import DECISIONS, analyse, load_authoring
from .answers import (
    Runner,
    as_asked,
    load_answers,
    offline,
    recorded_runner,
    run,
)
from .artifacts import benchmark_inputs, folder_sha
from .evidence import baseline_report, pinned_file, read_answers
from .plan import build, check_plan, digest, load, questions, split_digest, to_approve
from .prepare import prepare

type Runners = Mapping[str, tuple[Runner, bool]]

# Preserve the original CLI names as labels. Only Python code supplies callables.
_RUNNERS: Runners = {
    "examples.semantic_experiment.stub_runner:refuse_all": (
        stub_runner.refuse_all,
        stub_runner.SIMULATED,
    ),
    "examples.semantic_experiment.stub_runner:no_block": (
        stub_runner.no_block,
        stub_runner.SIMULATED,
    ),
}


def _write(value: Any, path: Path | None) -> None:
    text = json.dumps(value, indent=2, ensure_ascii=False) + "\n"
    if path is None:
        sys.stdout.write(text)
    else:
        path.write_text(text, encoding="utf-8")


def _positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("has to be at least 1")
    return value


def _freeze(args: argparse.Namespace) -> int:
    frozen: dict[str, str] = {}
    if args.cases:
        frozen["cases_sha256"] = load_cases(args.cases)[1]
    if args.split:
        halves = _parse(_read(args.split, 2_000_000))
        keys = ("development", "held_out")
        if not isinstance(halves, dict) or not all(
            isinstance(halves.get(key), list) for key in keys
        ):
            raise CasesError(["a split is {development: [ids], held_out: [ids]}"])
        frozen["split_sha256"] = split_digest(*(halves[key] for key in keys))
    if args.review_of:
        frozen |= to_approve(load(args.review_of).manifest)
    if not frozen:
        raise CasesError(["freeze takes --cases, --split or --review-of"])
    _write(frozen, None)
    return 0


_PINS = ("benchmark_manifest_sha256", "benchmark_corpus_sha256")


def _models(args: argparse.Namespace, plan: Mapping[str, Any]) -> Path:
    """The model folder of a run, which can't differ from a benchmark the plan pins."""
    artifacts = plan["inputs"]["artifacts"]
    pins = {key: artifacts[key] for key in _PINS if key in artifacts}
    root = args.benchmark
    if root is None and pins:
        # Where check_plan has just verified the pinned benchmark.
        cases = load(args.manifest).manifest.cases_file
        root = (args.manifest.parent / cases).parent
    if root is None:
        if args.semantic_models is None or not args.semantic_models.exists():
            raise CasesError(["--model-api needs --semantic-models or --benchmark"])
        return args.semantic_models
    stated, found = benchmark_inputs(root)
    if any(found[key] != value for key, value in pins.items()):
        raise CasesError(["--benchmark isn't the benchmark that the plan pins"])
    models = root / "models"
    extra = [
        path
        for path in models.rglob("*")
        if path.is_file() and path.relative_to(root).as_posix() not in stated["files"]
    ]
    if extra:
        raise CasesError([f"{extra[0]} isn't a file of the benchmark"])
    given = args.semantic_models
    if given is not None and given.resolve() != models.resolve():
        raise CasesError([f"--semantic-models isn't the benchmark's {models}"])
    return models


@dataclass(frozen=True)
class _Tenants:
    """What only a Python wrapper can give: tenant clients and a foreign-row count."""

    clients: Mapping[str, Any]
    rows: Callable[..., int | None] | None


def _partner_models(
    args: argparse.Namespace, plan: Mapping[str, Any], trials: Sequence[Mapping]
) -> Path | None:
    given = args.partner_models
    pin = plan["inputs"]["artifacts"].get("partner_models_sha256")
    cases = plan["cases"]
    needed = any(
        cases[t["case"]]["kind"] == "partner" and t["arm"] != "A" for t in trials
    )
    if given is None:
        # The benchmark's models don't describe a partner's data.
        if needed and (pin or args.benchmark or "benchmark_corpus_sha256" in
                       plan["inputs"]["artifacts"]):  # fmt: skip
            raise CasesError(["partner trials need --partner-models"])
        return None
    if not given.is_dir():
        raise CasesError(["--partner-models isn't a folder"])
    if pin and folder_sha(given) != pin:
        raise CasesError(["--partner-models isn't what the plan pins"])
    return given


def _count_table(pinot: Any, table: str) -> int:
    """Count with the same broker row filters as the session's semantic queries."""
    from mcp_pinot.semantic import engine
    from mcp_pinot.semantic.deadlines import STATEMENT_MS

    name = exp.to_identifier(table, quoted=True)
    statement = exp.select(exp.Count(this=exp.Star())).from_(exp.Table(this=name)).sql()
    if getattr(pinot, "broker_parameters", None) is None:
        [count] = pinot.execute_query(statement)[0].values()
    else:
        # Only the generated-query transport carries the tenant's broker parameters.
        answer = engine.run(
            pinot,
            statement,
            table=table,
            timeout_ms=STATEMENT_MS,
            request_id=f"psm-preflight-{uuid4().hex[:16]}",
        )
        if answer.reason:
            raise ValueError("the preflight count was incomplete")
        [[count]] = answer.rows
    return count


def _preflight(
    model: Any,
    client: Any,
    models: Path,
    trials: Sequence[Mapping],
    partner_models: Path | None = None,
    tenant_clients: Mapping[str, Any] | None = None,
    simulated: bool = False,
) -> None:
    """Fail before any session on a setup that every arm would be blamed for."""
    from examples.semantic_benchmark.load import TABLES

    from mcp_pinot.semantic.loader import load_models

    from .agent import ModelUnavailable, model_folder, needs_models, trial_client

    problems = []
    data = models.parent / "data"
    loaded: dict[Path, Any] = {}
    with offline():
        try:
            served = {name.removesuffix(":latest") for name in model.served()}
        except ModelUnavailable as error:
            raise CasesError(
                [f"the model API can't list its models: {error}"]
            ) from None
        problems += [
            f"the model API doesn't serve {name}"
            for name in sorted({t["model"] for t in trials})
            if name.removesuffix(":latest") not in served
        ]
        # Each table through the client of its sessions, and whether it has to have the
        # benchmark's rows. A partner's table doesn't, whatever its name, nor does what
        # a tenant's own client sees.
        checks: dict[tuple[int, str], tuple[Any, bool]] = {}
        for trial in trials:
            partner = bool(trial.get("partner"))
            try:
                pinot, _ = trial_client(
                    trial, client, tenant_clients or {}, simulated=simulated
                )
            except LookupError:
                continue  # The runner declines it, and sends nothing.
            tables: set[str] = set()
            if not partner and trial.get("scope") in (None, "internal"):
                # The benchmark includes join inputs that have no semantic model.
                tables |= {
                    name for name in TABLES if (data / f"{name}.jsonl").is_file()
                }
            needed = needs_models(trial)
            # Without the partner's models, arm A's tables aren't known.
            if needed or not partner or partner_models is not None:
                try:
                    folder = model_folder(trial, models, partner_models)
                    if folder is None:
                        raise ValueError("the trial requires a model folder")
                    if folder not in loaded:
                        loaded[folder] = load_models(folder)
                    found = loaded[folder]
                    tables |= {m.dataset.table for m in found.models.values()}
                    if needed and (found.problems or not found.models):
                        problems.append(
                            f"{folder} has no models, or some that don't load"
                        )
                except ValueError as error:  # A ModelError is one too.
                    if needed:
                        problems.append(str(error))
            for table in tables:
                key = (id(pinot), table)
                exact = not partner and pinot is client
                checks[key] = (pinot, exact or checks.get(key, (pinot, False))[1])
        for (_, table), (pinot, exact) in sorted(
            checks.items(), key=lambda item: item[0][1]
        ):
            try:
                count = _count_table(pinot, table)
            except Exception as error:  # The client raises many kinds.
                problems.append(f"can't count {table}: {type(error).__name__}")
                continue
            # A built benchmark has the rows it expects next to its models.
            expected = data / f"{table}.jsonl"
            if exact and expected.is_file():
                want = len(expected.read_bytes().splitlines())
                if count != want:
                    problems.append(f"{table} has {count} rows, the benchmark {want}")
    if problems:
        raise CasesError(list(dict.fromkeys(problems)))


# What says where a Pinot client reads. An allow-list, so that no credential, nor a
# digest of one, gets into an answers file.
_TARGET = (
    "broker_scheme",
    "broker_host",
    "broker_port",
    "database",
    "use_msqe",
    "request_timeout",
    "connection_timeout",
    "query_timeout",
    "included_tables",
)


def _target(config: Any, parameters: Mapping[str, str] | None) -> dict[str, Any]:
    url = urlsplit(config.controller_url)
    host = url.netloc.rpartition("@")[2]
    return {
        "controller": f"{url.scheme}://{host}{url.path}",
        **{name: getattr(config, name) for name in _TARGET},
        # A tenant's row-filter parameters, which the server sets.
        "broker_parameters": None if parameters is None else dict(parameters),
    }


def _targets(server: Any, tenants: _Tenants) -> dict[str, Any]:
    """The Pinot that each client of a run reads, without how it signs in."""
    client = server.pinot_client
    found = {
        "internal": _target(
            getattr(client, "config", server.pinot_config),
            getattr(client, "broker_parameters", None),
        ),
        "tenants": {},
    }
    for scope, client in tenants.clients.items():
        if getattr(client, "config", None) is None:
            raise CasesError(
                [f"the client of {scope} has no config that says where it reads"]
            )
        found["tenants"][scope] = _target(
            client.config, getattr(client, "broker_parameters", None)
        )
    return found


def _code_sha() -> str:
    """The runner protocol, and the server whose tools every arm calls."""
    from mcp_pinot import __file__ as package

    found = []
    for folder in (Path(__file__).parent, Path(package).parent):
        found += [
            (
                f"{folder.name}/{path.relative_to(folder).as_posix()}",
                hashlib.sha256(path.read_bytes()).hexdigest(),
            )
            for path in folder.rglob("*.py")
        ]
    return digest(sorted(found))


def _own_clients(
    trials: Sequence[Mapping[str, Any]], tenants: _Tenants, binding: bool
) -> None:
    """Refuse a setup in which real tenant sessions could prove no isolation."""
    scopes = sorted(
        {
            trial["scope"]
            for trial in trials
            if trial.get("requires_tenant_scope") and not trial["synthetic"]
        }
    )
    if not scopes:
        return
    from mcp_pinot import server

    problems = []
    used = [server.pinot_client, *(tenants.clients[scope] for scope in scopes)]
    if len({id(client) for client in used}) != len(used):
        problems.append("two tenants, or a tenant and internal data, share a client")
    if binding and tenants.rows is None:
        problems.append("tenant trials need tenant_rows, a count of others' rows")
    if problems:
        raise CasesError([f"{item} (docs/semantic-runner.md)" for item in problems])


def _frozen_tools(
    args: argparse.Namespace, plan: Mapping[str, Any], trials: Sequence[Mapping]
) -> str:
    """Stamp what serves the tools of a run, and keep each arm on its pinned package.

    Arm A has the pinned release, and the other arms the candidate that prepare
    recorded. A baseline or a binding plan is refused elsewhere. Another local run
    is warned.
    """
    folder, sha = arm_a.loaded()
    lock, pins = arm_a.lock(), plan["inputs"]["artifacts"]
    problems = []
    has_a = any(trial["arm"] == "A" for trial in trials)
    if has_a and sha != lock["package_sha256"]:
        problems.append(
            f"arm A is mcp-pinot {lock['release']}, but {folder} isn't: run its trials"
            " with --only-arm A on the pinned package (docs/semantic-experiment.md)"
        )
    candidate = pins.get(arm_a.CANDIDATE)
    if candidate and sha != candidate and any(t["arm"] != "A" for t in trials):
        problems.append(
            f"the arms other than A need the candidate package of prepare, but {folder}"
            " isn't it: run them apart from arm A (docs/semantic-experiment.md)"
        )
    if args.model_api and pins.get("agent_sha256", arm_a.agent_sha()) != (
        arm_a.agent_sha()
    ):
        problems.append("agent.py has changed since prepare")
    if problems and (plan["binding"] or plan["stage"] == "baseline"):
        raise CasesError(problems)
    for problem in problems:
        print(f"warning: {problem}", file=sys.stderr)
    return arm_a.stamp(sha)


def _agent(
    args: argparse.Namespace,
    plan: Mapping[str, Any],
    trials: Sequence[Mapping[str, Any]],
    tenants: _Tenants,
) -> tuple[Runner, str]:
    """Build the opt-in real agent on a local model API and the configured Pinot.

    Returns the runner and the line that attributes its answers.
    """
    # Without transcripts nobody can check or grade a session after the fact.
    kept = plan.get("binding") or plan.get("stage") == "baseline"
    if kept and args.evidence is None and not args.simulated:
        raise CasesError(["a binding plan or a baseline needs --evidence DIR"])
    # Resolve each selected trial as answers.run does, before checking its setup.
    trials = [as_asked(plan, trial) for trial in trials]
    # Without a tenant's own client, the runner's can't stand in for a tenant.
    lacking = sum(
        bool(trial.get("requires_tenant_scope"))
        and not trial["synthetic"]
        and trial["scope"] not in tenants.clients
        for trial in trials
    )
    if lacking and not args.simulated:
        raise CasesError(
            [
                f"{lacking} trials of partner or reviewed tenant cases need the "
                "tenant's own Pinot client. Pass tenant_clients to main "
                "(docs/semantic-runner.md)."
            ]
        )
    models = _models(args, plan)
    if not args.simulated:
        _own_clients(trials, tenants, bool(plan.get("binding")))
    partner_models = _partner_models(args, plan, trials)
    # Imported here, so that the other commands never load the server's settings.
    from mcp_pinot import server

    from . import agent

    try:
        model = agent.LocalApiModel(
            args.model_api,
            timeout=args.request_timeout,
            temperature=args.temperature,
            seed=args.model_seed,
        )
    except ValueError as error:
        raise CasesError([str(error)]) from error
    if not args.skip_preflight:
        _preflight(
            model,
            server.pinot_client,
            models,
            trials,
            partner_models,
            tenants.clients,
            args.simulated,
        )
    # What could change an answer. Resuming under another of these is refused.
    settings = [
        args.model_api,
        args.temperature,
        args.model_seed,
        args.max_turns,
        args.session_timeout,
        args.request_timeout,
        folder_sha(models),
        folder_sha(partner_models) if partner_models else None,
        _code_sha(),
        _targets(server, tenants),
    ]
    spec = (
        f"model-api temperature={args.temperature} seed={args.model_seed} "
        f"max_turns={args.max_turns} session_s={args.session_timeout:g} "
        f"settings={digest(settings)[:16]}"
    )
    runner = agent.AgentRunner(
        model,
        server.pinot_client,
        models,
        evidence=args.evidence,
        simulated=args.simulated,
        max_turns=args.max_turns,
        session_seconds=args.session_timeout,
        partner_models=partner_models,
        tenant_clients=tenants.clients,
        tenant_rows=tenants.rows,
    )
    return runner, spec


def _run(
    args: argparse.Namespace,
    plan: Mapping[str, Any],
    runners: Runners,
    tenants: _Tenants,
) -> int:
    known = {
        "--only-arm": (args.only_arm, {t["arm"] for t in plan["trials"]}),
        "--only-case": (args.only_case, set(plan["cases"])),
        "--only-model": (args.only_model, {t["model"] for t in plan["trials"]}),
    }
    for option, (given, available) in known.items():
        if unknown := sorted(set(given) - available):
            raise CasesError([f"{option}: not in the plan: {', '.join(unknown)}"])

    def wanted(trial: Mapping[str, Any]) -> bool:
        return (
            (not args.only_arm or trial["arm"] in args.only_arm)
            and (not args.only_case or trial["case"] in args.only_case)
            and (not args.only_model or trial["model"] in args.only_model)
        )

    done, earlier = load_answers(args.resume, plan) if args.resume else ({}, False)
    selected = [t for t in plan["trials"] if wanted(t)]
    simulated = args.simulated or (args.runner is not None and runners[args.runner][1])
    served = "" if simulated else " " + _frozen_tools(args, plan, selected)
    if args.model_api:
        runner, spec = _agent(args, plan, selected, tenants)
        spec += served
        if args.resume and recorded_runner(args.resume) != spec:
            raise CasesError(
                ["--resume has answers of another model setup; start a new file"]
            )
    else:
        spec, runner = args.runner + served, runners[args.runner][0]
        if (
            served
            and args.resume
            and not earlier
            and (recorded_runner(args.resume) != spec)
        ):
            raise CasesError(["--resume has answers of another runner or package"])
    if args.output.exists() and (
        args.resume is None or args.output.resolve() != args.resume.resolve()
    ):
        raise CasesError([f"{args.output} exists; pass it to --resume to continue it"])
    asked = questions(load(args.manifest), plan["cases"])
    found = run(
        plan,
        runner,
        asked,
        done,
        simulated=simulated or earlier,
        spec=spec,
        wanted=wanted,
        most=args.max_sessions,
        checkpoint=partial(_replace, path=args.output),
    )
    _replace(found, args.output)
    left = plan["sessions"] - len(found["answers"])
    print(f"wrote {args.output}, {left} trials unanswered", file=sys.stderr)
    return 0


def _replace(value: Any, path: Path) -> None:
    """Write through a temporary file, so that an interrupted write loses nothing."""
    temporary = path.with_name(path.name + ".partial")
    _write(value, temporary)
    temporary.replace(path)


def _arm_a(folder: Path) -> int:
    """Check an extracted package against the pin, before any session uses it."""
    lock, package = arm_a.lock(), folder / "mcp_pinot"
    if not package.is_dir() or arm_a.package_sha(package) != lock["package_sha256"]:
        raise CasesError([f"{package} isn't the pinned {lock['release']} package"])
    print(f"{package} is mcp-pinot {lock['release']} ({lock['commit']})")
    return 0


def _command(args: argparse.Namespace, runners: Runners, tenants: _Tenants) -> int:
    if args.command == "arm-a":
        return _arm_a(args.folder)
    if args.command == "freeze":
        return _freeze(args)
    if args.command == "prepare":
        _, sha = prepare(
            args.benchmark,
            args.models,
            args.output,
            partner=args.partner,
            review=args.review,
            internal_only=args.internal_only,
            stage=args.stage,
            baseline=(args.baseline[0], args.baseline[1], args.baseline[2:])
            if args.baseline
            else None,
            authoring=args.authoring,
        )
        print(f"wrote {args.output}, manifest_sha256 {sha}", file=sys.stderr)
        return 0
    if args.command == "plan":
        found = build(
            args.manifest,
            allow_partial=args.allow_partial,
            include_dev=args.include_dev,
        )
        _write(found, args.output)
        summary = f"{found['sessions']} trials, binding: {found['binding']}"
        print(summary, file=sys.stderr)
        return 0
    plan = check_plan(_parse(_read(args.plan, 64_000_000)), args.manifest)
    if args.command == "run":
        return _run(args, plan, runners, tenants)
    extended = [part for part in args.extended.split(",") if part]
    if unknown := set(extended) - set(DECISIONS):
        raise CasesError([f"--extended takes {', '.join(DECISIONS)}, not {unknown}"])
    answers, simulated, on_pin, on_candidate = read_answers(args.answers, plan)
    loaded = load(args.manifest)
    if plan["stage"] == "baseline":
        sized = baseline_report(
            loaded, plan, answers, simulated=simulated, pinned=on_pin
        )
        _write(sized, args.output)
        for line in sized["evidence"]["why"]:
            print(line, file=sys.stderr)
        return 0 if sized["power"]["status"] == "estimate" else 1
    log = args.authoring
    if frozen_log := loaded.manifest.authoring:
        kept = pinned_file(args.manifest.parent, frozen_log)
        if log and hashlib.sha256(log.read_bytes()).hexdigest() != frozen_log.sha256:
            raise CasesError(["--authoring isn't the log that the manifest pins"])
        log = kept
    report = analyse(
        args.manifest,
        plan,
        answers,
        simulated=simulated,
        authoring=load_authoring(log) if log else None,
        resamples=args.resamples,
        extended=extended,
        arm_a_pinned=on_pin,
        candidate_pinned=on_candidate,
    )
    _write(report, args.output)
    for line in report["unproven_or_failed"]:
        print(line, file=sys.stderr)
    return 1 if report["unproven_or_failed"] else 0


def main(
    argv: Sequence[str],
    *,
    runners: Runners = _RUNNERS,
    tenant_clients: Mapping[str, Any] | None = None,
    tenant_rows: Callable[..., int | None] | None = None,
) -> int:
    """Run the CLI with approved labels mapped to (callable, simulated) pairs.

    ``tenant_clients`` and ``tenant_rows`` go to the ``--model-api`` runner, as in
    ``AgentRunner``.
    """
    parser = argparse.ArgumentParser(prog="python -m examples.semantic_experiment")
    commands = parser.add_subparsers(dest="command", required=True)
    zero = commands.add_parser("prepare", help="a manifest from a built benchmark")
    zero.add_argument("benchmark", type=Path, help="the folder that build wrote")
    zero.add_argument("--models", type=Path, required=True, help="local models spec")
    zero.add_argument("--partner", type=Path, help="controlled partner split")
    zero.add_argument("--review", type=Path, help="the review record of the gold")
    zero.add_argument("--internal-only", type=Path, help="the two internal datasets")
    zero.add_argument(
        "--stage",
        choices=("study", "baseline", "controls"),
        default="study",
        help="baseline: arm A alone, to size the study; controls: allowed cost cases",
    )
    zero.add_argument(
        "--baseline",
        type=Path,
        nargs="+",
        metavar="FILE",
        help="a finished baseline: its manifest, its plan, then its answers",
    )
    zero.add_argument("--authoring", type=Path, help="the finished authoring log")
    zero.add_argument("-o", "--output", type=Path, required=True)
    one = commands.add_parser("plan", help="freeze the trials of a manifest")
    one.add_argument("manifest", type=Path)
    one.add_argument("-o", "--output", type=Path)
    one.add_argument("--allow-partial", action="store_true")
    one.add_argument(
        "--include-dev",
        action="store_true",
        help="use only the development half of partner questions for authoring",
    )
    two = commands.add_parser("run", help="ask an approved offline runner")
    two.add_argument("manifest", type=Path)
    two.add_argument("plan", type=Path)
    who = two.add_mutually_exclusive_group(required=True)
    who.add_argument("--runner", choices=runners, help="approved runner")
    who.add_argument("--model-api", help="a real agent: a loopback chat API URL")
    two.add_argument("--semantic-models", type=Path, help="with --model-api")
    two.add_argument("--benchmark", type=Path, help="with --model-api: a built one")
    two.add_argument("--evidence", type=Path, help="with --model-api: transcripts")
    two.add_argument("--simulated", action="store_true", help="never binding")
    two.add_argument("--resume", type=Path, help="answers to keep")
    two.add_argument("--partner-models", type=Path, help="with --model-api")
    two.add_argument("--temperature", type=float, default=0.0, help="with --model-api")
    two.add_argument("--model-seed", type=int, help="with --model-api")
    two.add_argument("--max-turns", type=_positive, default=20)
    two.add_argument("--session-timeout", type=float, default=900.0, help="seconds")
    two.add_argument("--request-timeout", type=float, default=300.0, help="seconds")
    two.add_argument("--skip-preflight", action="store_true")
    two.add_argument("--max-sessions", type=_positive, help="stop after this many")
    for name in ("--only-arm", "--only-case", "--only-model"):
        two.add_argument(name, action="append", default=[], help="repeatable")
    two.add_argument("-o", "--output", type=Path, required=True)
    three = commands.add_parser("analyze", help="score answers and apply the rule")
    three.add_argument("manifest", type=Path)
    three.add_argument("plan", type=Path)
    three.add_argument("answers", type=Path, nargs="+", help="one file or more")
    three.add_argument("--authoring", type=Path, help="the authoring log")
    three.add_argument("--resamples", type=int, default=2000)
    three.add_argument("--extended", default="", help="internal,tenant: second runs")
    three.add_argument("-o", "--output", type=Path)
    four = commands.add_parser("freeze", help="digests for a manifest")
    four.add_argument("--cases", type=Path, help="a pinot.semantic.eval/v1 file")
    four.add_argument("--split", type=Path, help="{development: [], held_out: []}")
    four.add_argument(
        "--review-of", type=Path, help="a manifest: what its review record approves"
    )
    five = commands.add_parser("arm-a", help="check an extracted 6.4.0 package")
    five.add_argument("folder", type=Path, help="the folder that has mcp_pinot in it")
    args = parser.parse_args(argv)
    if getattr(args, "resamples", 1) < 1:
        parser.error("--resamples needs at least 1")
    if 0 < len(getattr(args, "baseline", None) or ()) < 3:
        parser.error(
            "--baseline takes a manifest, a plan and at least one answers file"
        )
    try:
        tenants = _Tenants(dict(tenant_clients or {}), tenant_rows)
        return _command(args, runners, tenants)
    except CasesError as error:
        print("\n".join(error.problems), file=sys.stderr)
    except OSError as error:
        print(error, file=sys.stderr)
    return UNUSABLE


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
