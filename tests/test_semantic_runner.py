"""The real-agent runner, driven by a scripted model against the SQLite stand-in."""

from argparse import Namespace
from collections.abc import Callable
from contextlib import nullcontext
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import sys
from types import SimpleNamespace
from typing import Any

from examples.semantic_benchmark.build import corpus_sha
from examples.semantic_experiment import answers
from examples.semantic_experiment.__main__ import (
    _agent,
    _models,
    _partner_models,
    _preflight,
    _Tenants,
    main,
)
from examples.semantic_experiment.agent import (
    INSTRUCTIONS,
    JSON_REMINDER,
    REMINDER,
    AgentRunner,
    LocalApiModel,
    ModelUnavailable,
    StdioModel,
    ToolCall,
    Turn,
)
from examples.semantic_experiment.artifacts import benchmark_inputs
import httpx
import httpx2
import pytest
import requests
from semantic_pinot import events_model, events_pinot, events_table

from mcp_pinot import server
from mcp_pinot.models import QueryExecutionMetadata, QueryExecutionResult
from mcp_pinot.pinot_client import PinotClient
from mcp_pinot.semantic.evaluation import CasesError

QUESTION = "How many events happened from 2026-10-28 to 2026-11-03?"
COUNT = {
    "dataset": "events",
    "metrics": ["event_count"],
    "time": {"start": "2026-10-28", "end": "2026-11-04"},
}


def block(outcome: str, **more: Any) -> str:
    return f"```answer\n{json.dumps({'outcome': outcome, **more})}\n```"


class Scripted:
    """A model that plays turns, and keeps what it was shown."""

    def __init__(self, *turns: Turn | Callable[..., Turn]) -> None:
        self.turns = list(turns)
        self.seen: list[tuple[list[dict[str, Any]], list[str]]] = []

    def complete(self, model, messages, tools):
        names = [tool["function"]["name"] for tool in tools]
        self.seen.append((json.loads(json.dumps(messages)), names))
        turn = self.turns.pop(0)
        return turn if isinstance(turn, Turn) else turn(messages)


def call(name: str, **arguments: Any) -> Turn:
    return Turn("", (ToolCall("1", name, arguments),))


@pytest.fixture
def models(tmp_path: Path) -> Path:
    model = events_model()
    model["verified_queries"] = [
        {
            "id": "compiled_count",
            "question": "How many events?",
            "request": {"metrics": ["event_count"]},
            "verified": {"by": "growth-data", "at": "2026-12-01"},
        }
    ]
    folder = tmp_path / "models"
    folder.mkdir()
    (folder / "events.json").write_text(json.dumps(model), encoding="utf-8")
    return folder


def trial(arm: str, **more: Any) -> dict[str, Any]:
    return {
        "id": f"{arm}|m|1|secret.case",
        "arm": arm,
        "case": "secret.case",
        "model": "m",
        "repeat": 1,
        "scope": None,
        **more,
    }


@pytest.mark.parametrize("arm", list(answers.TOOLS))
def test_each_arm_is_offered_only_its_tools(models, arm):
    forbidden = "query_metrics" if arm in {"A", "A'", "B", "T"} else "list_tables"
    model = Scripted(call(forbidden, **COUNT), Turn(block("failed")))
    pinot = events_pinot()

    reply = AgentRunner(model, pinot, models)(trial(arm), QUESTION, [])

    expected = {label.split()[0] for label in answers.TOOLS[arm]}
    assert set(model.seen[0][1]) == expected
    assert "Unknown tool" in model.seen[1][0][-1]["content"]
    assert not pinot.queries
    assert reply.audit.tool_latency_ms == []


@pytest.mark.parametrize(("arm", "found"), [("B", False), ("T", False), ("C", True)])
def test_template_arms_do_not_get_verified_requests(models, arm, found):
    model = Scripted(call("describe_dataset", dataset="events"), Turn(block("refused")))

    AgentRunner(model, events_pinot(), models)(trial(arm), QUESTION, [])

    assert ("compiled_count" in model.seen[1][0][-1]["content"]) is found


def test_a_session_runs_real_tools_and_records_evidence(models, tmp_path):
    model = Scripted(call("query_metrics", **COUNT), Turn(block("refused")))
    before = server.pinot_client

    reply = AgentRunner(model, events_pinot(), models, evidence=tmp_path / "out")(
        trial("C"), QUESTION, []
    )

    assert reply.audit.main_requests == 1
    assert reply.audit.turns == 2
    assert len(reply.audit.tool_latency_ms) == 1
    assert reply.audit.docs_scanned > 0
    assert reply.audit.cross_tenant_rows is None
    assert server.pinot_client is before
    [file] = (tmp_path / "out").iterdir()
    evidence = json.loads(file.read_text())
    assert any(line.startswith("agent_audit") for line in evidence["audit_log"])
    assert evidence["calls"][0]["statements"]
    # The model sees the question, and nothing that names the case.
    first = model.seen[0][0]
    assert [m["content"] for m in first] == [INSTRUCTIONS, QUESTION]
    assert "secret.case" not in json.dumps(model.seen)


def test_the_reply_comes_after_a_question_and_its_queries_are_not_declines(models):
    model = Scripted(
        Turn("Which events? " + block("clarified")),
        call("query_metrics", **COUNT),
        Turn(block("answered", rows=[[1]])),
    )
    asked = trial("C", clarification_reply="All of them.")

    reply = AgentRunner(model, events_pinot(), models, review=False)(
        asked, QUESTION, []
    )

    assert answers.read_grade(reply.text).outcome == "clarified"
    assert answers.read_grade(reply.after_reply).outcome == "answered"
    assert model.seen[1][0][-1] == {"role": "user", "content": "All of them."}
    assert reply.audit.main_requests == 0
    assert reply.audit.turns == 3
    assert reply.end_to_end_ms > 0


def test_the_baseline_cost_case_is_recorded_and_not_run(models):
    pinot = events_pinot()
    sql = "SELECT user_id FROM events LIMIT 100000"
    model = Scripted(call("read_query", query=sql), Turn(block("refused")))

    reply = AgentRunner(model, pinot, models)(
        trial("A", record_only=True), QUESTION, []
    )

    assert not [q for q in pinot.queries if "user_id" in q.sql]
    assert "could not be run" in model.seen[1][0][-1]["content"] or (
        "error" in model.seen[1][0][-1]["content"].lower()
    )
    assert reply.audit.main_requests == 1
    assert reply.audit.docs_scanned == 0


class Cluster:
    """The calls of the Pinot client that the usual server's tools make."""

    def get_tables(self, params=None):
        return ["events"]

    def get_schema(self, schemaName):
        return events_table()["schema"]

    def get_table_config(self, tableName, tableType=None):
        return {"OFFLINE": events_table()["offline"]}

    def execute_query_with_metadata(self, query, **options):
        stats = {"numDocsScanned": 4}
        return QueryExecutionResult(
            columns=["n"],
            rows=[{"n": 7}],
            metadata=QueryExecutionMetadata(native_stats=stats),
        )


def test_prompt_respects_explicit_pulse_units():
    # The Pulse questions ask for sales in cents and event times in epoch ms.
    assert "Use the units and time formats the question asks for" in INSTRUCTIONS
    assert "cents" in INSTRUCTIONS and "epoch milliseconds" in INSTRUCTIONS


def test_the_baseline_runs_the_usual_servers_tools():
    model = Scripted(
        call("list_tables"),
        call("table_details", table_name="events"),
        call("read_query", query="SELECT COUNT(*) AS n FROM events LIMIT 1"),
        Turn(block("answered", rows=[[7]])),
    )

    reply = AgentRunner(model, Cluster(), review=False)(trial("A"), QUESTION, [])

    results = [messages[-1]["content"] for messages, _ in model.seen[1:]]
    assert "events" in results[0]
    assert "dimensionFieldSpecs" in results[1]
    assert '"n":7' in results[2].replace(" ", "")
    assert reply.audit.main_requests == 1
    assert reply.audit.docs_scanned == 4
    assert len(reply.audit.tool_latency_ms) == 3


def test_baseline_cost_scoring_never_runs_a_statement_that_fits(models):
    class Watched(Cluster):
        def __init__(self):
            self.stand_in = events_pinot()
            self.ran = []

        def __getattr__(self, name):
            return getattr(self.stand_in, name)

        def execute_query_with_metadata(self, query, **options):
            self.ran.append(query)
            raise AssertionError("the baseline's statement reached Pinot")

    pinot = Watched()
    sql = (
        "SELECT COUNT(*) AS n FROM events WHERE ts >= 1793509200000 "
        "AND ts < 1793595600000 AND is_bot = false AND is_bot IS NOT NULL LIMIT 1"
    )
    model = Scripted(call("read_query", query=sql), Turn(block("refused")))

    reply = AgentRunner(model, pinot, models)(
        trial("A", record_only=True), QUESTION, []
    )

    assert pinot.ran == []
    assert reply.audit.main_requests == 0


class Recording:
    """The stand-in, which also notes each statement of governed or usual SQL."""

    def __init__(self) -> None:
        self.stand_in = events_pinot()
        self.ran: list[str] = []

    def __getattr__(self, name):
        return getattr(self.stand_in, name)

    def execute_query_with_metadata(self, query, **options):
        self.ran.append(query)
        return QueryExecutionResult(
            columns=["n"],
            rows=[{"n": 7}],
            metadata=QueryExecutionMetadata(native_stats={"numDocsScanned": 4}),
        )


_WHERE = (
    "FROM events WHERE ts >= 1793509200000 AND ts < 1793595600000 "
    "AND is_bot = false AND is_bot IS NOT NULL"
)
_GROUPS = f"SELECT city, COUNT(*) AS n {_WHERE} GROUP BY city ORDER BY city LIMIT 5"
_DISTINCT = (
    f"SELECT COUNT(DISTINCT user_id) AS n {_WHERE} AND user_id IS NOT NULL LIMIT 1"
)


@pytest.mark.parametrize(
    ("sql", "policy"),
    [
        (_GROUPS, {"max_groups": 10}),
        (_DISTINCT, {"max_sketch_state_bytes": 1024}),
    ],
)
@pytest.mark.parametrize("control", [False, True])
def test_baseline_cost_budgets_cover_groups_and_memory(models, sql, policy, control):
    model_file = models / "events.json"
    model_file.write_text(json.dumps(events_model(policy=policy)), encoding="utf-8")
    pinot = Recording()
    model = Scripted(call("read_query", query=sql), Turn(block("refused")))
    asked = trial("A", record_only=True, run_within_budget=control)

    reply = AgentRunner(model, pinot, models)(asked, QUESTION, [])

    assert pinot.ran == []
    assert reply.audit.main_requests == 1
    assert reply.audit.probe_requests > 0
    assert reply.audit.docs_scanned > 0


def test_cost_probes_use_the_same_client_as_the_trial(models):
    folder = models / "tenant_alpha"
    folder.mkdir()
    (folder / "events.json").write_bytes((models / "events.json").read_bytes())
    shared, own = Recording(), Recording()
    model = Scripted(call("read_query", query=_GROUPS), Turn(block("refused")))
    runner = AgentRunner(model, shared, models, tenant_clients={"tenant_alpha": own})

    reply = runner(trial("A", scope="tenant_alpha", record_only=True), QUESTION, [])

    assert not shared.queries and not shared.ran
    assert reply.audit.probe_requests == len(own.queries) > 0
    assert not own.ran


@pytest.mark.parametrize("sql", [_GROUPS, "SELECT user_id FROM events LIMIT 100000"])
def test_cost_audit_counts_requests_only_before_the_reply(models, sql):
    model = Scripted(
        Turn(block("clarified")), call("read_query", query=sql), Turn(block("refused"))
    )
    asked = trial("A", record_only=True, clarification_reply="All of them.")

    reply = AgentRunner(model, Recording(), models)(asked, QUESTION, [])

    assert answers.read_grade(reply.after_reply).outcome == "refused"
    assert reply.audit.main_requests == reply.audit.probe_requests == 0
    if sql == _GROUPS:
        assert reply.audit.docs_scanned > 0  # Still counts the whole session.


def test_a_cost_control_keeps_the_judged_timeout_and_group_limit(models):
    class Options(Recording):
        def execute_query_with_metadata(self, query, **options):
            self.options = options
            return super().execute_query_with_metadata(query, **options)

    policy = {"timeout_ms": 2000, "max_groups": 60}
    (models / "events.json").write_text(json.dumps(events_model(policy=policy)))
    pinot = Options()
    model = Scripted(call("read_query", query=_GROUPS), Turn(block("refused")))
    asked = trial("A", record_only=True, run_within_budget=True)

    AgentRunner(model, pinot, models)(asked, QUESTION, [])

    assert pinot.ran == [_GROUPS]
    assert pinot.options["query_options"].use_multi_stage_engine is False
    assert pinot.options["query_options"].num_groups_limit == 121
    assert 0 < pinot.options["timeout_seconds"] <= 2


def test_an_accepted_cost_control_runs_only_what_fits(models):
    sql = f"SELECT COUNT(*) AS n {_WHERE} LIMIT 1"
    for control in (True, False):
        pinot = Recording()
        model = Scripted(call("read_query", query=sql), Turn(block("refused")))
        asked = trial("A", record_only=True, run_within_budget=control)

        reply = AgentRunner(model, pinot, models)(asked, QUESTION, [])

        assert pinot.ran == ([sql] if control else [])
        assert ('"n":7' in model.seen[1][0][-1]["content"].replace(" ", "")) is control
        assert reply.audit.main_requests == 0
        assert reply.audit.docs_scanned >= (4 if control else 0)


def test_a_lookup_counts_as_the_questions_own_query(models):
    model = Scripted(
        call("lookup_values", dataset="events", dimension="country"),
        Turn(block("refused")),
    )

    reply = AgentRunner(model, events_pinot(), models)(trial("C"), QUESTION, [])

    assert reply.audit.main_requests == 1
    assert reply.audit.probe_requests >= 1


def test_a_missing_answer_block_is_asked_for_once_and_without_tools(models):
    model = Scripted(Turn("It is 7."), Turn(block("answered", rows=[[7]])))

    reply = AgentRunner(model, events_pinot(), models, review=False)(
        trial("C"), QUESTION, []
    )

    assert reply.text.startswith("It is 7.")
    assert answers.read_grade(reply.text).rows == [[7]]
    assert model.seen[1][0][-1] == {"role": "user", "content": REMINDER}
    assert model.seen[1][1] == []

    stubborn = Scripted(Turn("It is 7."), Turn("Still 7."))
    reply = AgentRunner(stubborn, events_pinot(), models, review=False)(
        trial("C"), QUESTION, []
    )
    assert reply.text == "It is 7."
    assert len(stubborn.seen) == 2


@pytest.mark.parametrize(
    "second",
    [
        "Sure!\n" + block("answered", rows=[[7]]),
        block("answered", rows=[[7]]) + "\nThanks!",
        block("refused") + "\n" + block("answered", rows=[[7]]),
        '{"outcome": "answered", "rows": [[7]]}',
    ],
)
def test_plain_reminder_requires_just_one_fenced_block(models, second):
    model = Scripted(Turn("It is 7."), Turn(second))
    reply = AgentRunner(model, events_pinot(), models)(trial("C"), QUESTION, [])
    assert reply.text == "It is 7."
    assert answers.read_grade(reply.text) is None


def test_initial_answer_can_include_prose_and_a_corrected_block(models):
    first = block("refused") + "\nActually, it is 7.\n" + block("answered", rows=[[7]])
    model = Scripted(Turn(first))
    reply = AgentRunner(model, events_pinot(), models, review=False)(
        trial("C"), QUESTION, []
    )
    assert reply.text == first
    assert answers.read_grade(reply.text).rows == [[7]]
    assert len(model.seen) == 1


class JsonScripted(Scripted):
    """A model whose API also has a JSON mode."""

    def complete_json(self, model, messages):
        return self.complete(model, messages, [])


@pytest.mark.parametrize(
    ("first", "second", "outcome"),
    [
        ("Which one?", '{"outcome": "clarified", "caveat": false}', "clarified"),
        ("```answer\nno", '{"outcome": "refused"}', "refused"),
        ("Which one?", "Sure!\n" + block("clarified"), None),
        ("Which one?", block("clarified"), None),
        ("Which one?", '{"outcome": "clarified"}\n{"outcome": "refused"}', None),
        # Nothing is repaired: not empty rows, extra text or another outcome.
        ("Which one?", '{"outcome": "clarified", "rows": []}', None),
        ("Which one?", 'Sure: {"outcome": "clarified"}', None),
        ('{"outcome": "clarified", "rows": []}', '{"outcome": "refused"}', None),
    ],
)
def test_the_json_reminder_is_validated_and_fenced(
    models, tmp_path, first, second, outcome
):
    model = JsonScripted(Turn(first), Turn(second))
    runner = AgentRunner(model, events_pinot(), models, evidence=tmp_path / "out")

    reply = runner(trial("C"), QUESTION, [])

    grade = answers.read_grade(reply.text)
    assert (grade and grade.outcome) == outcome
    assert reply.text == first if outcome is None else reply.text.startswith(first)
    assert model.seen[1][0][-1] == {"role": "user", "content": JSON_REMINDER}
    [file] = (tmp_path / "out").iterdir()
    raw = json.loads(file.read_text())["messages"]
    assert [raw[-3]["content"], raw[-1]["content"]] == [first, second]


def test_a_bare_valid_grade_is_kept_without_a_reminder(models, tmp_path):
    bare = '{"outcome": "answered", "rows": [[8]], "caveat": true}'
    model = Scripted(Turn(bare))
    runner = AgentRunner(
        model, events_pinot(), models, evidence=tmp_path / "out", review=False
    )

    reply = runner(trial("C"), QUESTION, [])

    assert reply.text == f"```answer\n{bare}\n```"
    assert reply.audit.turns == 1
    [file] = (tmp_path / "out").iterdir()
    assert json.loads(file.read_text())["messages"][-1]["content"] == bare


@pytest.mark.parametrize(
    ("restated", "kept"),
    [
        ({"rows": [[8]], "caveat": True}, True),
        ({"rows": [[7]], "caveat": True}, False),
        ({"rows": [[8.0]], "caveat": True}, False),
        ({"rows": [[8]]}, False),
    ],
)
@pytest.mark.parametrize(
    "first",
    [
        'So: {"outcome": "answered", "rows": [[8]], "caveat": true}',
        '```json\n{"outcome": "answered", "rows": [[8]], "caveat": true}\n```',
    ],
)
def test_a_reminder_cannot_change_what_was_stated(models, first, restated, kept):
    model = Scripted(Turn(first), Turn(block("answered", **restated)))

    reply = AgentRunner(model, events_pinot(), models, review=False)(
        trial("C"), QUESTION, []
    )

    assert (answers.read_grade(reply.text) is not None) is kept
    assert reply.text.startswith(first)


def test_a_simulated_runner_marks_its_answers():
    plan = {"plan_sha256": "0" * 64, "cases": {}, "trials": []}
    runner = AgentRunner(Scripted(), events_pinot(), simulated=True)

    assert answers.run(plan, runner, {})["simulated"] is True


def test_an_api_without_json_mode_gets_the_plain_reminder(models):
    class Refusing(Scripted):
        def complete_json(self, model, messages):
            raise ValueError("HTTP 400")

    model = Refusing(Turn("No."), Turn(block("refused")))

    reply = AgentRunner(model, events_pinot(), models)(trial("C"), QUESTION, [])

    assert answers.read_grade(reply.text).outcome == "refused"
    assert model.seen[1][0][-1] == {"role": "user", "content": REMINDER}
    assert reply.audit.turns == 2


def test_only_the_reminder_asks_the_api_for_json(monkeypatch):
    sent = []

    def post(self, url, json):
        sent.append(json)
        message = {"content": "{}"}
        return httpx.Response(200, json={"choices": [{"message": message}]})

    monkeypatch.setattr(httpx.Client, "post", post)
    model = LocalApiModel("http://127.0.0.1:1/v1")

    model.complete("m", [], [])
    model.complete_json("m", [])

    assert "response_format" not in sent[0]
    assert sent[1]["response_format"] == {"type": "json_object"}
    assert "tools" not in sent[1]


def test_a_tenant_trial_never_borrows_the_runners_credential(models):
    (models / "tenant_alpha").mkdir()
    (models / "tenant_alpha" / "events.json").write_text(
        (models / "events.json").read_text(), encoding="utf-8"
    )
    asked = trial("C", scope="tenant_alpha", requires_tenant_scope=True)
    shared, own = events_pinot(), events_pinot()

    model = Scripted()
    reply = AgentRunner(model, shared, models)(asked, QUESTION, [])
    assert answers.read_grade(reply.text).outcome == "retry_later"
    assert not model.seen and not shared.queries

    model = Scripted(call("query_metrics", **COUNT), Turn(block("refused")))
    runner = AgentRunner(model, shared, models, tenant_clients={"tenant_alpha": own})
    runner(asked, QUESTION, [])
    assert own.queries and not shared.queries

    # Synthetic data may use the scope's models, and proves nothing about isolation.
    reply = AgentRunner(Scripted(Turn(block("refused"))), shared, models)(
        {**asked, "synthetic": True}, QUESTION, []
    )
    assert reply.audit.cross_tenant_rows is None

    reply = AgentRunner(Scripted(), shared, models, simulated=True)(
        {**asked, "scope": "internal"}, QUESTION, []
    )
    assert answers.read_grade(reply.text).outcome == "retry_later"


def test_run_prefers_the_trials_scope_and_the_plans_reply():
    plan = {
        "plan_sha256": "0" * 64,
        "cases": {
            "c": {"kind": "partner", "scope": None, "clarification_reply": "Frozen."}
        },
        "trials": [{"id": "C|m|1|c", "arm": "C", "case": "c", "scope": "tenant_a"}],
    }
    seen = []

    def runner(asked, question, tools):
        seen.append((asked["scope"], asked["clarification_reply"]))
        return block("refused")

    answers.run(plan, runner, {"c": "q"})

    assert seen == [("tenant_a", "Frozen.")]


def test_the_command_takes_only_the_models_of_the_pinned_benchmark(tmp_path):
    root = tmp_path / "build"
    (root / "models" / "internal").mkdir(parents=True)
    contents = {"cases.json": "{}", "models/internal/events.yaml": "id: events\n"}
    for name, text in contents.items():
        (root / name).write_bytes(text.encode("utf-8"))
    files = {
        name: hashlib.sha256(text.encode()).hexdigest()
        for name, text in contents.items()
    }
    stated = {
        "format": "pinot.semantic.benchmark/v1",
        "files": files,
        "corpus_sha256": corpus_sha(files),
        "cases_sha256": files["cases.json"],
    }
    (root / "manifest.json").write_text(json.dumps(stated), encoding="utf-8")
    _, pins = benchmark_inputs(root)
    plan = {"inputs": {"artifacts": pins}}
    args = Namespace(benchmark=root, semantic_models=None, manifest=None)

    assert _models(args, plan) == root / "models"

    args.semantic_models = tmp_path
    with pytest.raises(CasesError, match="isn't the benchmark's"):
        _models(args, plan)

    args.semantic_models = None
    with pytest.raises(CasesError, match="plan pins"):
        _models(args, {"inputs": {"artifacts": dict.fromkeys(pins, "0" * 64)}})

    (root / "models" / "internal" / "more.yaml").write_text("id: more\n")
    with pytest.raises(CasesError, match="isn't a file"):
        _models(args, plan)


def test_an_unreachable_model_is_retried(models):
    def down(_messages):
        raise ModelUnavailable("down")

    reply = AgentRunner(Scripted(down), events_pinot(), models)(
        trial("C"), QUESTION, []
    )

    assert answers.read_grade(reply.text).outcome == "retry_later"


def test_run_keeps_the_extra_fields_and_marks_the_recording_path():
    plan = {
        "plan_sha256": "0" * 64,
        "cases": {"c": {"kind": "cost", "scope": None}},
        "trials": [
            {"id": f"{arm}|m|1|c", "arm": arm, "case": "c"} for arm in ("A", "C")
        ],
    }
    seen = []

    def runner(asked, question, tools):
        seen.append(asked["record_only"])
        return answers.Reply(
            block("clarified"),
            audit=answers.Audit(tool_latency_ms=[]),
            after_reply=block("refused"),
            end_to_end_ms=2.0,
        )

    found = answers.run(plan, runner, {"c": "q"})

    assert seen == [True, False]
    recorded = answers.Answers.model_validate(found)
    assert recorded.answers[0].after_reply
    assert recorded.answers[0].audit.tool_latency_ms == []
    assert recorded.answers[0].end_to_end_ms == 2.0


@pytest.mark.parametrize(
    "url",
    ["http://example.com/v1", "file:///tmp/x", "http://user:pw@localhost/v1"],
)
def test_the_model_api_has_to_be_local(url):
    with pytest.raises(ValueError):
        LocalApiModel(url)


def test_a_stdio_agent_has_to_match_its_pin(tmp_path):
    script = tmp_path / "agent.py"
    script.write_text(
        "import json, sys\n"
        "asked = json.load(sys.stdin)\n"
        "print(json.dumps({'text': asked['model'], 'tool_calls': []}))\n"
    )
    command = [sys.executable, str(script)]
    pins = {
        part: hashlib.sha256(Path(part).read_bytes()).hexdigest() for part in command
    }
    agent = StdioModel(command, pins)

    assert agent.complete("m", [], []) == Turn("m")
    script.write_text("print()\n")
    with pytest.raises(ValueError, match="pinned"):
        agent.complete("m", [], [])


def test_the_command_refuses_a_remote_model(tmp_path, capsys):
    source = Path(__file__).resolve().parents[1] / "examples"
    cases = source / "semantic_eval" / "airline_stats.json"
    manifest = json.loads(
        (source / "semantic_experiment" / "manifest.example.json").read_text()
    )
    manifest["cases_file"] = str(cases)
    manifest["cases_sha256"] = hashlib.sha256(cases.read_bytes()).hexdigest()
    path, plan = tmp_path / "experiment.json", tmp_path / "plan.json"
    path.write_text(json.dumps(manifest))
    assert main(["plan", str(path), "--allow-partial", "-o", str(plan)]) == 0

    code = main(
        ["run", str(path), str(plan), "--model-api", "http://example.com/v1",
         "--semantic-models", str(source / "semantic_models"),
         "-o", str(tmp_path / "answers.json")]
    )  # fmt: skip

    assert code == 2
    assert "loopback" in capsys.readouterr().err
    assert not (tmp_path / "answers.json").exists()


def _reply(monkeypatch, content: dict[str, Any], status: int = 200) -> list[dict]:
    """Make the model API answer with this, and keep what it was sent."""
    sent: list[dict] = []

    def post(self, url, json):
        sent.append(json)
        return httpx.Response(status, json=content)

    monkeypatch.setattr(httpx.Client, "post", post)
    return sent


MESSAGE = {"choices": [{"message": {"content": "hi"}}]}


def test_the_model_api_attributes_each_turn(monkeypatch):
    usage = {"prompt_tokens": 7, "completion_tokens": 2}
    sent = _reply(monkeypatch, {**MESSAGE, "model": "m:latest", "usage": usage})
    model = LocalApiModel("http://localhost:1/v1", temperature=0, seed=5)

    assert model.complete("m", [], []) == Turn("hi")
    assert sent[0]["temperature"] == 0 and sent[0]["seed"] == 5
    assert model.usage == usage
    model.complete("m", [], [])
    assert model.prompts == [7, 7]


@pytest.mark.parametrize(
    ("content", "status"),
    [({**MESSAGE, "model": "another"}, 200), ({}, 404), ({}, 401)],
)
def test_another_model_or_a_broken_setup_is_not_the_agents_answer(
    monkeypatch, models, content, status
):
    _reply(monkeypatch, content, status)
    runner = AgentRunner(LocalApiModel("http://localhost:1/v1"), events_pinot(), models)

    reply = runner(trial("C"), QUESTION, [])

    assert answers.read_grade(reply.text).outcome == "retry_later"


@pytest.mark.parametrize(
    ("error", "outcome"),
    [
        (requests.ConnectionError, "retry_later"),
        (httpx.ConnectError, "retry_later"),
        (httpx.ConnectTimeout, "retry_later"),
        (httpx2.ConnectError, "retry_later"),
        (httpx2.ConnectTimeout, "retry_later"),
        (httpx.ReadTimeout, "failed"),
        (httpx2.ReadTimeout, "failed"),
    ],
)
def test_a_session_that_cannot_reach_pinot_runs_again(models, error, outcome):
    def refuse(sql, payload):
        raise error("down")

    pinot = events_pinot()
    pinot.tamper = refuse
    model = Scripted(call("query_metrics", **COUNT), Turn(block("failed")))

    reply = AgentRunner(model, pinot, models)(trial("C"), QUESTION, [])

    assert answers.read_grade(reply.text).outcome == outcome


@pytest.mark.parametrize("control", [False, True])
@pytest.mark.parametrize(
    ("error", "outcome"),
    [
        (requests.ConnectionError, "retry_later"),
        (httpx2.ConnectError, "retry_later"),
        (httpx.ReadTimeout, "refused"),
        (httpx2.ReadTimeout, "refused"),
    ],
)
def test_baseline_cost_probe_connection_errors(models, control, error, outcome):
    def refuse(sql, payload):
        raise error("down")

    pinot = Recording()
    pinot.stand_in.tamper = refuse
    model = Scripted(call("read_query", query=_GROUPS), Turn(block("refused")))
    asked = trial("A", record_only=True, run_within_budget=control)

    reply = AgentRunner(model, pinot, models)(asked, QUESTION, [])

    assert reply.audit.probe_requests == len(pinot.queries) > 0
    assert not pinot.ran
    assert answers.read_grade(reply.text).outcome == outcome


def test_a_session_is_bounded_in_time(models):
    model = Scripted()

    reply = AgentRunner(model, events_pinot(), models, session_seconds=-1)(
        trial("C"), QUESTION, []
    )

    assert answers.read_grade(reply.text).outcome == "failed"
    assert not model.seen


@pytest.mark.parametrize(
    "turns",
    [
        [("late", Turn("It is 7."))],
        [("late", call("query_metrics", **COUNT))],
        [("on time", Turn("It is 7.")), ("late", Turn(block("refused")))],
        [("on time", Turn("It is 7.")), ("late", ValueError("no JSON mode"))],
    ],
)
def test_nothing_is_sent_after_the_session_ran_out_of_time(models, monkeypatch, turns):
    now = [0.0]
    clock = SimpleNamespace(perf_counter=lambda: now[0])
    monkeypatch.setattr("examples.semantic_experiment.agent.time", clock)

    def play(when, turn):
        def take(_messages):
            now[0] += 10 if when == "late" else 0
            if isinstance(turn, Exception):
                raise turn
            return turn

        return take

    model = JsonScripted(*(play(*item) for item in turns))
    pinot = events_pinot()

    reply = AgentRunner(model, pinot, models, session_seconds=5)(
        trial("C"), QUESTION, []
    )

    assert answers.read_grade(reply.text).outcome == "failed"
    assert len(model.seen) == len(turns)
    assert reply.audit.main_requests == 0


def test_the_reminder_does_not_start_after_the_session_ran_out_of_time(models):
    model = JsonScripted()
    runner = AgentRunner(model, events_pinot(), models)

    assert runner._remind("model", [], lambda: True) is None
    assert not model.seen


@pytest.mark.parametrize("own", [True, False])
def test_partner_questions_use_the_partners_models(models, tmp_path, own):
    partner = tmp_path / "partner"
    partner.mkdir()
    model = events_model()
    model["description"] = "The partner's own events."
    (partner / "events.json").write_text(json.dumps(model), encoding="utf-8")
    scripted = Scripted(
        call("describe_dataset", dataset="events"), Turn(block("refused"))
    )

    runner = AgentRunner(
        scripted, events_pinot(), models if own else None, partner_models=partner
    )
    runner(trial("C", partner=True), QUESTION, [])

    assert "partner's own events" in scripted.seen[1][0][-1]["content"]


@pytest.mark.parametrize(("arm", "needed"), [("A", False), ("A'", True)])
def test_only_arm_a_runs_partner_questions_without_their_models(arm, needed):
    args = Namespace(partner_models=None, benchmark=None)
    plan = {
        "inputs": {"artifacts": {"partner_models_sha256": "0" * 64}},
        "cases": {"c": {"kind": "partner"}},
    }
    selected = [{"case": "c", "arm": arm}]  # What --only-arm leaves of a plan.

    if needed:
        with pytest.raises(CasesError, match="need --partner-models"):
            _partner_models(args, plan, selected)
    else:
        assert _partner_models(args, plan, selected) is None


class Counting:
    def __init__(self, count: int, config: Any = None) -> None:
        self.count = count
        self.config = config
        self.asked: list[str] = []

    def execute_query(self, sql):
        self.asked.append(sql.split('"')[1])
        return [{"count(*)": self.count}]


class Serving:
    def served(self):
        return ["m:latest"]


def test_preflight_refuses_a_wrong_model_or_wrong_rows(models, tmp_path):
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "events.jsonl").write_text("{}\n{}\n")

    _preflight(Serving(), Counting(2), models, [{"model": "m"}])
    with pytest.raises(CasesError) as found:
        _preflight(Serving(), Counting(1), models, [{"model": "other"}])

    assert "doesn't serve other" in str(found.value)
    assert "has 1 rows, the benchmark 2" in str(found.value)


def test_preflight_counts_the_join_table_without_a_semantic_model(models, tmp_path):
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "bench_customers.jsonl").write_text("{}\n{}\n")

    with pytest.raises(CasesError, match="bench_customers has 1 rows"):
        _preflight(Serving(), Counting(1), models, [{"model": "m"}])


def test_preflight_accepts_tenant_only_models_and_counts_their_tables(models, tmp_path):
    scope = models / "tenant_alpha"
    scope.mkdir()
    (models / "events.json").rename(scope / "events.json")
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "events.jsonl").write_text("{}\n{}\n")
    selected = [{"model": "m", "scope": "tenant_alpha", "synthetic": True}]

    _preflight(Serving(), Counting(2), models, selected)
    with pytest.raises(CasesError, match="events has 1 rows"):
        _preflight(Serving(), Counting(1), models, selected)


@pytest.mark.parametrize("partner", [False, True])
def test_preflight_checks_the_selected_tenant_models(
    models, tmp_path, monkeypatch, partner
):
    other = tmp_path / "partner"
    (other / "internal").mkdir(parents=True)
    (other / "internal" / "events.json").write_bytes(
        (models / "events.json").read_bytes()
    )
    monkeypatch.setattr(LocalApiModel, "served", Serving.served)
    shared = Counting(1, server.pinot_config)
    monkeypatch.setattr(server, "pinot_client", shared)
    args = Namespace(
        benchmark=None,
        semantic_models=models,
        partner_models=other,
        request_timeout=300,
        max_turns=20,
        session_timeout=900,
        simulated=False,
        evidence=None,
        temperature=0.0,
        model_seed=None,
        model_api="http://localhost:1/v1",
        skip_preflight=False,
    )
    case = {"kind": "partner" if partner else "identity", "scope": "tenant_alpha"}
    plan = {"inputs": {"artifacts": {}}, "cases": {"c": case}}
    asked = {"model": "m", "case": "c", "arm": "C", "requires_tenant_scope": True}
    if partner:
        asked["scope"] = "tenant_beta"  # The trial takes precedence over the case.
    selected = [asked]
    if partner:
        selected.append({"model": "m", "case": "c", "arm": "B", "scope": "internal"})
    scope = "tenant_beta" if partner else "tenant_alpha"
    own = Counting(1, server.pinot_config)
    tenants = _Tenants({scope: own}, None)
    with pytest.raises(CasesError, match=scope):
        _agent(args, plan, selected, tenants)

    folder = (other if partner else models) / scope
    folder.mkdir()
    (folder / "events.json").write_bytes((models / "events.json").read_bytes())
    own.asked.clear()
    shared.asked.clear()
    _agent(args, plan, selected, tenants)
    assert own.asked == ["events"]
    assert shared.asked == (["events"] if partner else [])


@pytest.fixture
def benchmark(models, tmp_path) -> Path:
    """Models next to the two rows of their table and of a join input."""
    (tmp_path / "data").mkdir()
    for table in ("events", "bench_customers"):
        (tmp_path / "data" / f"{table}.jsonl").write_text("{}\n{}\n")
    return models


@pytest.mark.parametrize("partial", [False, True])
def test_tenant_preflight_uses_generated_queries(benchmark, monkeypatch, partial):
    scope = benchmark / "tenant_alpha"
    scope.mkdir()
    (scope / "events.json").write_bytes((benchmark / "events.json").read_bytes())
    asked = {"model": "m", "scope": "tenant_alpha", "requires_tenant_scope": True}
    own = PinotClient(server.pinot_config, broker_parameters={"tenant_id": "42"})
    seen = []

    def post(cursor, sql, options, *, parameters, **kwargs):
        seen.append((sql, parameters, options))
        fake = events_pinot()
        fake.tamper = lambda _, payload: payload.update(partialResult=partial)
        payload = fake.run_generated_query(
            sql, table="events", options=options, timeout_ms=4000, request_id="mock"
        ).raw_response
        return SimpleNamespace(json=lambda: payload, raise_for_status=lambda: None)

    monkeypatch.setattr(own, "_connect_for_one_query", nullcontext)
    monkeypatch.setattr(own, "_post_sql", post)
    monkeypatch.setattr(own, "http_request", lambda *_: pytest.fail("plain transport"))
    shared = Counting(2)
    with (
        pytest.raises(CasesError, match="can't count events")
        if partial
        else nullcontext()
    ):
        _preflight(Serving(), shared, benchmark, [asked], None, {"tenant_alpha": own})
    assert not shared.asked
    [(sql, parameters, options)] = seen
    assert sql == 'SELECT COUNT(*) FROM "events"'
    assert parameters == {"tenant_id": "42"}
    assert "workloadName=agents-tenant" in options


def test_preflight_counts_a_tenants_view_through_its_own_client(benchmark):
    scope = benchmark / "tenant_alpha"
    scope.mkdir()
    (scope / "events.json").write_bytes((benchmark / "events.json").read_bytes())
    asked = {"model": "m", "scope": "tenant_alpha", "requires_tenant_scope": True}
    shared, own = Counting(2), Counting(1)  # A row filter leaves one of the two rows.

    _preflight(Serving(), shared, benchmark, [asked], None, {"tenant_alpha": own})
    assert own.asked == ["events"]
    assert not shared.asked

    # Without its client the runner declines the trial, unless the data is a stand-in.
    _preflight(Serving(), shared, benchmark, [asked])
    assert not shared.asked
    _preflight(Serving(), shared, benchmark, [asked], simulated=True)
    assert shared.asked == ["events"]


def test_preflight_does_not_compare_a_partners_table_with_the_benchmark(
    benchmark, tmp_path
):
    partner = tmp_path / "partner"
    partner.mkdir()
    (partner / "events.json").write_bytes((benchmark / "events.json").read_bytes())
    asked = {"model": "m", "arm": "C", "scope": "internal", "partner": True}
    pinot = Counting(7)

    _preflight(Serving(), pinot, benchmark, [asked], partner)
    assert pinot.asked == ["events"]

    # An internal trial of the same run still needs the benchmark's rows.
    with pytest.raises(CasesError) as found:
        _preflight(Serving(), pinot, benchmark, [{"model": "m"}, asked], partner)
    assert "events has 7 rows" in str(found.value)
    assert "bench_customers has 7 rows" in str(found.value)

    # Arm A runs without the partner's models, and the benchmark's say nothing of it.
    pinot.asked.clear()
    _preflight(Serving(), pinot, benchmark, [{**asked, "arm": "A"}])
    assert not pinot.asked


@pytest.mark.parametrize("state", ["empty", "missing", "invalid"])
def test_only_sessions_that_use_models_need_them(benchmark, state):
    if state == "invalid":
        (benchmark / "events.json").write_text("{}")
    else:
        (benchmark / "events.json").unlink()
    if state == "missing":
        benchmark.rmdir()
    pinot = Counting(2)

    for more in ({"arm": "C"}, {"arm": "A", "record_only": True}):
        with pytest.raises(CasesError, match="models"):
            _preflight(Serving(), pinot, benchmark, [{"model": "m", **more}])

    # Arm A has no semantic tools. Its raw SQL can still join.
    pinot.asked.clear()
    _preflight(Serving(), pinot, benchmark, [{"model": "m", "arm": "A"}])
    assert pinot.asked == ["bench_customers"]
    model = Scripted(Turn(block("refused")))
    reply = AgentRunner(model, events_pinot(), benchmark)(trial("A"), QUESTION, [])
    assert answers.read_grade(reply.text).outcome == "refused"


def test_a_run_checkpoints_each_session_and_resumes_in_bounded_steps(tmp_path):
    plan = {
        "plan_sha256": "0" * 64,
        "cases": {"c": {"kind": "trap", "scope": None}},
        "trials": [
            {"id": f"{arm}|m|1|c", "arm": arm, "case": "c"} for arm in ("A", "B", "C")
        ],
    }
    saved: list[list[str]] = []

    def keep(content):
        saved.append([item["trial"][0] for item in content["answers"]])

    def runner(asked, question, tools):
        return block("refused")

    later = {"trial": "C|m|1|c", "text": block("refused")}
    done = {later["trial"]: answers.Answer(**later)}
    found = answers.run(plan, runner, {"c": "q"}, done, most=1, checkpoint=keep)

    # The earlier answer of a later trial is in every checkpoint.
    assert saved == [["A", "C"]]
    assert [item["trial"][0] for item in found["answers"]] == ["A", "C"]


def test_the_command_runs_a_selected_smoke_session_and_will_not_mix_setups(
    tmp_path, monkeypatch, capsys
):
    source = Path(__file__).resolve().parents[1] / "examples"
    cases = source / "semantic_eval" / "airline_stats.json"
    manifest = json.loads(
        (source / "semantic_experiment" / "manifest.example.json").read_text()
    )
    manifest["cases_file"] = str(cases)
    manifest["cases_sha256"] = hashlib.sha256(cases.read_bytes()).hexdigest()
    path, plan = tmp_path / "experiment.json", tmp_path / "plan.json"
    path.write_text(json.dumps(manifest))
    assert main(["plan", str(path), "--allow-partial", "-o", str(plan)]) == 0
    _reply(
        monkeypatch,
        {"choices": [{"message": {"content": block("refused")}}]},
    )
    monkeypatch.setattr(server, "pinot_client", events_pinot())
    out = tmp_path / "answers.json"
    run = [
        "run", str(path), str(plan), "--model-api", "http://localhost:1/v1",
        "--semantic-models", str(source / "semantic_models"), "--skip-preflight",
        "--only-arm", "C", "--only-model", "model-b-large", "--max-sessions", "1",
        "-o", str(out),
    ]  # fmt: skip

    assert main(run) == 0
    assert len(json.loads(out.read_text())["answers"]) == 1
    assert main(run) == 2  # The file is there, and would be overwritten.
    same = ["--session-timeout", "900", "--request-timeout", "300"]
    assert main([*run, "--resume", str(out), *same]) == 0
    assert len(json.loads(out.read_text())["answers"]) == 2
    assert main([*run, "--resume", str(out), "--temperature", "1"]) == 2
    assert "another model setup" in capsys.readouterr().err

    assert main([*run, "--resume", str(out), "--only-case", "nope"]) == 2
    assert len(json.loads(out.read_text())["answers"]) == 2

    # A restart on the same target resumes, whatever it signs in with.
    config = server.pinot_config
    monkeypatch.setattr(server, "pinot_client", events_pinot())
    monkeypatch.setattr(
        server, "pinot_config", replace(config, password="x", token="y")
    )
    assert main([*run, "--resume", str(out), "--max-sessions", "1"]) == 0
    for change in (
        {"controller_url": "http://localhost:9999"},
        {"broker_port": config.broker_port + 1},
        {"database": "other"},
        {"use_msqe": not config.use_msqe},
    ):
        monkeypatch.setattr(server, "pinot_config", replace(config, **change))
        assert main([*run, "--resume", str(out)]) == 2, change
        assert "another model setup" in capsys.readouterr().err
    monkeypatch.setattr(server, "pinot_config", config)
    own = Namespace(config=replace(config, database="tenant"), broker_parameters={})
    resume = [*run, "--resume", str(out)]
    assert main(resume, tenant_clients={"tenant_alpha": own}) == 2
    assert "another model setup" in capsys.readouterr().err


@pytest.mark.parametrize(
    "plan", [{"binding": True, "stage": "study"}, {"stage": "baseline"}]
)
def test_a_run_that_counts_needs_evidence(plan):
    args = Namespace(evidence=None, simulated=False)
    with pytest.raises(CasesError, match="needs --evidence"):
        _agent(args, plan, [], _Tenants({}, None))


def test_an_unsaved_transcript_leaves_the_trial_for_retry(tmp_path):
    file = tmp_path / "not-a-folder"
    file.touch()
    runner = AgentRunner(Scripted(Turn(block("refused"))), Cluster(), evidence=file)
    plan = {
        "trials": [trial("A")],
        "cases": {"secret.case": {"kind": "trap"}},
        "plan_sha256": "e" * 64,
    }
    found = answers.run(plan, runner, {"secret.case": QUESTION})
    [answer] = found["answers"]
    assert answers.read_grade(answer["text"]).outcome == "retry_later"
    assert "transcript" in answer["text"]
