"""``python -m examples.semantic_experiment prepare|plan|run|analyze|freeze``.

Exit 0 when done. Exit 1 on failed or unproven analysis gates or missing sessions.
Exit 2 when an input can't be used.
See docs/semantic-experiment.md.
"""

import argparse
from collections.abc import Mapping, Sequence
import json
from pathlib import Path
import sys
from typing import Any

from mcp_pinot.semantic.evaluation import (
    UNUSABLE,
    CasesError,
    _parse,
    _read,
    load_cases,
)

from . import stub_runner
from .analysis import DECISIONS, analyse, load_authoring
from .answers import Runner, load_answers, run
from .artifacts import benchmark_inputs
from .plan import build, check_plan, load, questions, split_digest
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
    if not frozen:
        raise CasesError(["freeze takes --cases, --split or both"])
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


def _agent(args: argparse.Namespace, plan: Mapping[str, Any]) -> Runner:
    """Build the opt-in real agent on a local model API and the configured Pinot."""
    # The command line has no tenant's client, so it can't stand in for a tenant.
    tenants = sum(
        bool(trial.get("requires_tenant_scope"))
        and plan["cases"][trial["case"]].get("source") != "synthetic"
        for trial in plan["trials"]
    )
    if tenants and not args.simulated:
        raise CasesError(
            [
                f"{tenants} trials of partner or reviewed tenant cases need the "
                "tenant's own Pinot client. Register an AgentRunner with "
                "tenant_clients (docs/semantic-runner.md)."
            ]
        )
    models = _models(args, plan)
    # Imported here, so that the other commands never load the server's settings.
    from mcp_pinot import server

    from .agent import AgentRunner, LocalApiModel

    try:
        model = LocalApiModel(args.model_api)
    except ValueError as error:
        raise CasesError([str(error)]) from error
    return AgentRunner(
        model,
        server.pinot_client,
        models,
        evidence=args.evidence,
        simulated=args.simulated,
    )


def _command(args: argparse.Namespace, runners: Runners) -> int:
    if args.command == "freeze":
        return _freeze(args)
    if args.command == "prepare":
        _, sha = prepare(
            args.benchmark,
            args.models,
            args.output,
            partner=args.partner,
            review=args.review,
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
        if args.model_api:
            spec, runner, simulated = "model-api", _agent(args, plan), args.simulated
        else:
            spec, (runner, simulated) = args.runner, runners[args.runner]
            simulated = simulated or args.simulated
        done, earlier = load_answers(args.resume, plan) if args.resume else ({}, False)
        asked = questions(load(args.manifest), plan["cases"])
        found = run(
            plan, runner, asked, done, simulated=simulated or earlier, spec=spec
        )
        _write(found, args.output)
        return 0
    extended = [part for part in args.extended.split(",") if part]
    if unknown := set(extended) - set(DECISIONS):
        raise CasesError([f"--extended takes {', '.join(DECISIONS)}, not {unknown}"])
    answers, simulated = load_answers(args.answers, plan)
    report = analyse(
        args.manifest,
        plan,
        answers,
        simulated=simulated,
        authoring=load_authoring(args.authoring) if args.authoring else None,
        resamples=args.resamples,
        extended=extended,
    )
    _write(report, args.output)
    for line in report["unproven_or_failed"]:
        print(line, file=sys.stderr)
    return 1 if report["unproven_or_failed"] else 0


def main(argv: Sequence[str], *, runners: Runners = _RUNNERS) -> int:
    """Run the CLI with approved labels mapped to (callable, simulated) pairs."""
    parser = argparse.ArgumentParser(prog="python -m examples.semantic_experiment")
    commands = parser.add_subparsers(dest="command", required=True)
    zero = commands.add_parser("prepare", help="a manifest from a built benchmark")
    zero.add_argument("benchmark", type=Path, help="the folder that build wrote")
    zero.add_argument("--models", type=Path, required=True, help="local models spec")
    zero.add_argument("--partner", type=Path, help="controlled partner split")
    zero.add_argument("--review", type=Path, help="the review record of the gold")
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
    two.add_argument("-o", "--output", type=Path, required=True)
    three = commands.add_parser("analyze", help="score answers and apply the rule")
    three.add_argument("manifest", type=Path)
    three.add_argument("plan", type=Path)
    three.add_argument("answers", type=Path)
    three.add_argument("--authoring", type=Path, help="the authoring log")
    three.add_argument("--resamples", type=int, default=2000)
    three.add_argument("--extended", default="", help="internal,tenant: second runs")
    three.add_argument("-o", "--output", type=Path)
    four = commands.add_parser("freeze", help="digests for a manifest")
    four.add_argument("--cases", type=Path, help="a pinot.semantic.eval/v1 file")
    four.add_argument("--split", type=Path, help="{development: [], held_out: []}")
    args = parser.parse_args(argv)
    if getattr(args, "resamples", 1) < 1:
        parser.error("--resamples needs at least 1")
    try:
        return _command(args, runners)
    except CasesError as error:
        print("\n".join(error.problems), file=sys.stderr)
    except OSError as error:
        print(error, file=sys.stderr)
    return UNUSABLE


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
