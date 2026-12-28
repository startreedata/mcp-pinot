"""Final answers against the evidence of their own session, and what tools say of it."""

from datetime import UTC, datetime
from decimal import Decimal
import json
from typing import Any

from examples.semantic_experiment import agent, analysis, answers
from examples.semantic_experiment.agent import (
    INSTRUCTIONS,
    REVIEW,
    AgentRunner,
    ModelUnavailable,
    ToolCall,
    Turn,
)
import pytest
from semantic_pinot import events_model, events_pinot, ms, serve
from test_agent_answers import BOTS, Client, execution
from test_semantic_runner import Scripted, block, call, models, trial  # noqa: F401

from mcp_pinot.agent_answers import render_answer, semantic_answer, sql_answer
from mcp_pinot.semantic.evaluation import Case
from mcp_pinot.semantic.request import QueryRequest

QUESTION = "How many events were there from October 30 through November 5, 2026?"
RANGE = {"start": "2026-10-30", "end": "2026-11-06"}
ASKED = {"dataset": "events", "metrics": ["event_count"]}
DAILY = {**ASKED, "time": {**RANGE, "grain": "day"}}
TOTAL = {**ASKED, "time": RANGE}


def ask(**request: Any) -> dict[str, Any]:
    result = serve(events_pinot(), events_model()).query_metrics(
        QueryRequest.model_validate({**ASKED, **request})
    )
    return semantic_answer("query_metrics", result)


def answered(*row: Any, text: str = "", **more: Any) -> Turn:
    return Turn(f"{text}\n{block('answered', rows=[list(row)], **more)}")


RIGHT = ask(time=RANGE)["rows"][0][0]


def run(models, *turns: Any, arm: str = "C", **more: Any):  # noqa: F811
    model = Scripted(*turns)
    options = {k: more.pop(k) for k in ("review", "max_turns") if k in more}
    runner = AgentRunner(model, events_pinot(), models, **options)
    return runner(trial(arm, **more), QUESTION, []), model


def mark(reply: answers.Reply, rows: list[list[Any]] | None = None) -> str:
    """Grade a session as the study does."""
    case = Case.model_validate_json(
        json.dumps(
            {
                "id": "held.out",
                "description": QUESTION,
                "tool": "query_metrics",
                "arguments": {},
                "expect": {
                    "status": "complete",
                    "columns": ["n"],
                    "rows": rows if rows is not None else [[RIGHT]],
                },
            }
        )
    )
    answer = answers.Answer(trial="t", text=reply.text, check=reply.check)
    return analysis.label(case, answer, "C")


# A session.


@pytest.mark.parametrize("arm", ["C", "D"])
def test_a_wrong_sum_of_rows_is_questioned_and_stays_in_the_record(models, arm):  # noqa: F811
    reply, model = run(
        models, call("query_metrics", **DAILY), answered(RIGHT + 175),
        call("query_metrics", **TOTAL), answered(RIGHT), arm=arm,
    )  # fmt: skip

    assert mark(reply) == "correct"
    assert reply.check.issues == []
    [draft] = reply.check.drafts
    assert answers.read_grade(draft).rows == [[RIGHT + 175]]
    said = model.seen[2][0][-1]
    assert said["role"] == "user" and "no complete result" in said["content"]
    # The question gives away neither the right number nor that this one is wrong.
    assert str(RIGHT) not in said["content"]
    assert "query_metrics" in model.seen[2][1]


def test_an_insisted_wrong_answer_is_kept_and_graded_as_it_is(models):  # noqa: F811
    wrong = answered(RIGHT + 175, text="In total.")
    reply, model = run(models, call("query_metrics", **DAILY), wrong, wrong)

    assert reply.text == wrong.text
    assert reply.check.issues == ["unsupported_number"]
    assert mark(reply) == "silent_wrong"
    assert len(model.seen) == 3  # It is questioned once.


def test_without_review_an_answer_is_only_noted(models):  # noqa: F811
    wrong = answered(RIGHT + 175)
    reply, model = run(models, call("query_metrics", **DAILY), wrong, review=False)

    assert len(model.seen) == 2 and reply.text == wrong.text
    assert reply.check == answers.Check(issues=["unsupported_number"])
    # The last turn has no room for another request either.
    reply, _ = run(models, call("query_metrics", **DAILY), wrong, max_turns=2)
    assert reply.text == wrong.text and mark(reply) == "silent_wrong"


def test_a_truncated_result_needs_a_whole_one_or_a_refusal(models):  # noqa: F811
    cut = {**DAILY, "limit": 3}
    first = ask(time=DAILY["time"], limit=3)["rows"][0][1]
    refusal = Turn("I only got the first days. " + block("refused"))
    reply, model = run(models, call("query_metrics", **cut), answered(first), refusal)

    assert "truncated" in model.seen[2][0][-1]["content"]
    assert mark(reply) == "refused"
    assert len(reply.check.drafts) == 1
    # The number of rows is no number in a row.
    reply, _ = run(models, call("query_metrics", **cut), answered(3), answered(3))
    assert reply.check.issues == ["unsupported_number"]
    # An answer that says it is partial hides nothing.
    reply, _ = run(models, call("query_metrics", **cut), answered(first, caveat=True))
    assert reply.check == answers.Check()


def test_an_answer_that_a_result_bears_out_is_not_questioned(models):  # noqa: F811
    said = answered(RIGHT, text=f"There were {RIGHT:,} events.")
    reply, model = run(models, call("query_metrics", **TOTAL), said)

    assert (reply.text, reply.check) == (said.text, answers.Check())
    assert len(model.seen) == 2


def test_an_answer_without_any_result_is_questioned(models):  # noqa: F811
    reply, model = run(models, answered(5), Turn(block("refused")))

    assert "none of your tool calls" in model.seen[1][0][-1]["content"]
    assert answers.read_grade(reply.text).outcome == "refused"


def test_the_answer_after_a_clarification_is_checked_too(models):  # noqa: F811
    wrong = answered(RIGHT - 1)
    reply, _ = run(
        models, Turn("Which? " + block("clarified")),
        call("query_metrics", **DAILY), wrong, wrong,
        clarification_reply="All of them.",
    )  # fmt: skip

    assert reply.check == answers.Check()
    assert reply.after_reply == wrong.text
    assert reply.after_check.issues == ["unsupported_number"]
    assert len(reply.after_check.drafts) == 1


@pytest.mark.parametrize("arm", list(answers.TOOLS))
def test_every_arm_gets_the_same_words(models, arm):  # noqa: F811
    _, model = run(models, answered(5), Turn(block("refused")), arm=arm)

    messages = model.seen[1][0]
    assert messages[0]["content"] == INSTRUCTIONS
    assert messages[-1]["content"] == REVIEW.format(seen=agent._SEEN["no_result"])


# After the last event, which a process of today sees as a day without data yet.
NOT_READY = {**ASKED, "time": {"start": "2026-11-08", "end": "2026-11-09"}}


def test_a_deferral_without_an_outage_is_a_failure_and_not_run_again(models):  # noqa: F811
    later = Turn("Try again later. " + block("retry_later"))
    reply, model = run(models, call("query_metrics", **NOT_READY), later, later)

    assert "DATA_NOT_READY" in model.seen[1][0][-1]["content"]
    assert reply.text == later.text and reply.check.issues == ["no_outage"]
    assert mark(reply) == "failed"
    first = answers.Answer(trial="t", text=reply.text, check=reply.check)
    second = answers.Answer(
        trial="t",
        text=block("clarified"),
        after_reply=reply.text,
        after_check=reply.check,
    )
    assert not answers._retry(first) and not answers._retry(second)


@pytest.mark.parametrize(
    "record",
    [
        {"content": {"verdict": "incomplete", "reasons": [{"code": "TIMEOUT"}]}},
        {"content": {"verdict": {"status": "partial"}, "rows": []}},
        {"content": None, "is_error": True, "result": "Tool rate limit exceeded"},
    ],
)
def test_a_deferral_in_an_outage_runs_again(record):
    calls = [{"is_error": False, "result": "", **record}]
    assert agent._issues(block("retry_later"), calls, False) == []
    assert agent._issues(block("retry_later"), [], True) == []
    assert agent._issues(block("retry_later"), [], False) == ["no_outage"]


def result(verdict: Any, rows: list[Any]) -> dict[str, Any]:
    """A call of either kind, which shows that its one number is an aggregate."""
    content = {"verdict": verdict, "rows": rows}
    asked: dict[str, Any] = {}
    if isinstance(verdict, str):
        content["columns"] = [{"name": "n", "kind": "metric"}]
    else:
        asked = {"query": "SELECT COUNT(*) AS n FROM events"}
    return {"is_error": False, "result": "", "content": content, "arguments": asked}


@pytest.mark.parametrize("cell", ["London", None, False, 0])
def test_an_empty_result_cannot_back_a_nonempty_answer(cell):
    empty = result("complete", [])
    text = block("answered", rows=[[cell]])
    check = answers.Check(issues=agent._issues(text, [empty], False))
    assert check.issues == ["no_result"]
    assert mark(answers.Reply(text, check=check), [[cell]]) == "ungraded"

    # A complete empty result cannot make another tool's partial rows complete.
    legacy = result({"status": "truncated"}, [{"n": cell}])
    assert agent._issues(text, [empty, legacy], False) == ["truncated_only"]
    whole = result({"status": "complete"}, [{"n": cell}])
    assert agent._issues(text, [empty, whole], False) == []


def test_a_complete_empty_result_backs_an_empty_answer():
    text = block("answered", rows=[])
    check = answers.Check(issues=agent._issues(text, [result("complete", [])], False))
    assert not check.issues
    assert mark(answers.Reply(text, check=check), []) == "correct"
    assert agent._issues(text, [], False) == ["no_result"]


@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize(
    ("status", "cell", "given", "issue"),
    [
        ("complete", 2**53 + 1, 2**53 + 1, None),
        ("complete", 2**53 + 1, 2**53, "unsupported_number"),
        ("complete", "4711", 4711, None),
        ("complete", 0.1 + 0.2, 0.3, None),
        ("complete", 12, 12.0, None),
        ("complete", 12, "13", "unsupported_number"),
        ("truncated", 12, 12, "truncated_only"),
        ("unknown", 12, 12, "truncated_only"),
        ("truncated", 12, 13, "unsupported_number"),
    ],
)
def test_both_kinds_of_results_are_read_alike(legacy, status, cell, given, issue):
    found = (
        result({"status": status}, [{"n": cell}])
        if legacy
        else result(status, [[cell]])
    )
    text = block("answered", rows=[[given]])
    assert agent._issues(text, [found], False) == ([issue] if issue else [])


def test_the_harness_keeps_the_text_when_it_ends_a_session(models):  # noqa: F811
    def gone(messages):
        raise ModelUnavailable("connection refused")

    said = f"There were {RIGHT + 4} events. ```answer\n{{"
    reply, _ = run(models, Turn(said), gone)

    assert reply.text.startswith(said)
    assert answers.read_grade(reply.text).outcome == "retry_later"


def test_a_repeated_session_keeps_what_it_replaces(models, tmp_path):  # noqa: F811
    turns = [Turn(block("refused")), Turn(block("failed"))]
    runner = AgentRunner(
        Scripted(*turns), events_pinot(), models, evidence=tmp_path / "e"
    )
    runner(trial("C"), QUESTION, [])
    runner(trial("C"), QUESTION, [])
    assert len(list((tmp_path / "e").iterdir())) == 2

    plan = {
        "plan_sha256": "x",
        "trials": [trial("C")],
        "cases": {"secret.case": {"source": "synthetic"}},
    }
    name = trial("C")["id"]
    old = answers.Answer(trial=name, text="Out. " + block("retry_later"))
    wrong = answers.Reply(block("failed"), check=answers.Check(drafts=["820"]))
    found = answers.run(plan, lambda *_: wrong, {"secret.case": QUESTION}, {name: old})
    [kept] = answers.Answers.model_validate_json(json.dumps(found)).answers
    assert kept.earlier == [old.text] and kept.check.drafts == ["820"]


# The text and its block.


@pytest.mark.parametrize(
    ("text", "value", "differs"),
    [
        ("There were 640 orders.", 913, True),
        ("There were 913 orders.", 913, False),
        ("I first read 640, but the total is 913.", 913, False),
        ("The total is below.", 913, False),
        ("From February 1 to 28, 2026, over 28 days:", 913, False),
        ("In February 2026 (2026-02-01T00:00:00Z to 2026-03-01):", 913, False),
        ("The total is 1,200.", 1169, True),
        ("The total is about 1,200.", 1169, False),
        ("That is 1.2 million.", 1_169_204, False),
        ("That is 1.3 million.", 1_169_204, True),
        ("A share of 12.3%.", 0.1234, False),
        ("A share of 13%.", 0.1234, True),
        ("It is $12,345.67.", 1234567, False),
        ("It is 640.", 64000, True),
        ("It is -5.", 5, True),
        ("```sql\nSELECT 640\n```", 913, False),
    ],
)
def test_prose_with_another_number_is_never_counted_as_correct(text, value, differs):
    said = f"{text}\n{block('answered', rows=[[value]])}"
    grade = answers.read_grade(said)
    assert answers.text_differs(said, grade) is differs
    reply = answers.Reply(said)
    assert mark(reply, [[value]]) == ("ungraded" if differs else "correct")
    # A wrong block stays a wrong answer, whatever the prose says.
    assert mark(reply, [[value + 1]]) == "silent_wrong"


def test_numbers_are_read_exactly():
    assert answers.number_of(True) is None and answers.number_of("7 days") is None
    assert answers.number_of(str(2**63 - 1)) == Decimal(2**63 - 1)
    assert answers.number_of("NaN") is None and answers.number_of(None) is None


# What the tools say.


@pytest.mark.parametrize(
    "split",
    [
        {"time": DAILY["time"]},
        {"time": DAILY["time"], "limit": 3},
        {"time": RANGE, "dimensions": ["city"], "order_by": ["event_count desc"]},
        {
            "time": {**RANGE, "zone": "UTC", "grain": "day"},
            "filters": [{"dimension": "city", "values": ["city_07"]}],
        },
    ],
)
def test_split_rows_come_with_the_request_for_their_one_total(split):
    found = ask(**split)
    [follow_up] = found["follow_ups"]

    assert follow_up["tool"] == "query_metrics"
    whole = ask(**follow_up["arguments"])
    everything = ask(**{**split, "limit": 0})
    assert whole["verdict"] == "complete"
    assert whole["rows"] == [[sum(row[-1] for row in everything["rows"])]]
    for end in ("start", "end", "zone"):
        assert whole["time"][end] == found["time"][end]
    assert "don't add up the rows" in render_answer(found)
    assert "follow_ups" not in whole


def test_no_total_is_offered_where_it_would_mean_something_else():
    over = [{"metric": "event_count", "op": "gt", "value": 15}]
    assert "follow_ups" not in ask(time=RANGE, dimensions=["city"], having=over)
    none = [{"dimension": "city", "op": "eq", "values": ["city_07"]}]
    empty = ask(time={"start": "2020-01-01", "end": "2020-01-02"}, filters=none)
    assert "follow_ups" not in empty


def test_the_offered_total_works_as_the_agent_sends_it(models):  # noqa: F811
    def follow(messages):
        line = next(
            line
            for line in messages[-1]["content"].splitlines()
            if "don't add up the rows" in line
        )
        arguments = json.loads(line.partition(": query_metrics ")[2])
        assert arguments["as_of"]
        return Turn("", (ToolCall("2", "query_metrics", arguments),))

    reply, model = run(models, call("query_metrics", **DAILY), follow, answered(RIGHT))
    assert "COMPLETE. 1 row." in model.seen[2][0][-1]["content"]
    assert (mark(reply), reply.check) == ("correct", answers.Check())


@pytest.mark.parametrize(
    ("zone", "start", "end", "text"),
    [
        ("UTC", "2026-10-01", "2026-11-01", "2026-10-01 to 2026-10-31 (31 days, UTC)"),
        ("UTC", "2026-10-01", "2026-10-31", "2026-10-01 to 2026-10-30 (30 days, UTC)"),
        ("UTC", "2026-02-01", "2026-03-01", "2026-02-01 to 2026-02-28 (28 days, UTC)"),
        # Days of UTC aren't days of the dataset.
        (
            "America/New_York",
            "2026-02-01",
            "2026-03-01",
            "2026-01-31T19:00:00-05:00 up to 2026-02-28T19:00:00-05:00 "
            "(672 hours, America/New_York)",
        ),
    ],
)
def test_sql_says_in_dates_which_time_it_covers(zone, start, end, text):
    model = events_model()
    model["dataset"]["time"]["zone"] = zone
    pinot = events_pinot()
    sql = (
        f"SELECT COUNT(*) AS n FROM events WHERE ts >= {ms(start)} AND ts < {ms(end)} "  # noqa: S608
        f"AND {BOTS} LIMIT 1"
    )
    answer = sql_answer(
        sql, Client(pinot, execution([[4]], ["n"])), serve(pinot, model)
    )

    assert answer["verdict"] == "complete"
    assert (answer["time"]["text"], answer["time"]["zone"]) == (text, zone)
    first = datetime.fromisoformat(answer["time"]["start"]).astimezone(UTC)
    assert first.date().isoformat() == start
    assert text in render_answer(answer)
    assert not any("GROUP BY" in item for item in answer["notices"])


@pytest.mark.parametrize(
    ("prose", "differs"),
    [
        ("The total was 825. Correction: 109.", True),
        ("The total was 109. Correction: 825.", False),
        ("The total was 825. Correction: the total is actually 109.", True),
        ("The total was 109. Correction: the total is actually 825.", False),
        ("The total was 825. Correction: 109 on Friday.", False),
        ("The total was 109. Correction: 825 on Friday.", True),
        ("The total was 825. Yesterday's total was 110. Correction: 109.", False),
    ],
)
def test_a_bare_number_can_correct_the_preceding_total(models, prose, differs):  # noqa: F811
    reply, _ = run(
        models,
        call("query_metrics", **TOTAL),
        answered(RIGHT, text=prose),
        review=False,
    )
    assert reply.check.issues == (["text_differs"] if differs else [])
    assert mark(reply) == ("ungraded" if differs else "correct")


@pytest.mark.parametrize(
    ("said", "with_day", "issues"),
    [
        ("The total is 109.", False, ["unproven_total"]),
        ("The total is 109.", True, ["unproven_total"]),
        ("No matching rows.", False, []),
    ],
)
def test_an_empty_list_still_needs_evidence_for_a_total(
    models,  # noqa: F811
    said,
    with_day,
    issues,
):
    time = {
        "start": "2026-10-30T00:01:00",
        "end": "2026-10-30T00:01:01",
        "grain": "day",
    }
    assert ask(time=time)["rows"] == []
    calls = [call("query_metrics", **ASKED, time=time)]
    if with_day:
        day = {"start": "2026-10-30", "end": "2026-10-31"}
        calls.append(call("query_metrics", **ASKED, time=day))
    reply, _ = run(
        models,
        *calls,
        Turn(f"{said}\n{block('answered', rows=[])}"),
        review=False,
    )
    assert reply.check.issues == issues
    assert mark(reply, []) == ("ungraded" if issues else "correct")


@pytest.mark.parametrize(
    ("said", "issues"),
    [
        ("The total was 825. Correction: 109.", ["unproven_total"]),
        ("The total was 109. Correction: 825.", []),
        ("The total was 825. Correction: 109 on Friday.", []),
        ("The total was 109. Correction: 825 on Friday.", ["unproven_total"]),
        ("Friday's total was 110. Correction: 109.", []),
    ],
)
def test_a_bare_number_can_correct_a_list_total(models, said, issues):  # noqa: F811
    rows = ask(**DAILY)["rows"]
    reply, _ = run(
        models,
        call("query_metrics", **DAILY),
        call("query_metrics", **TOTAL),
        Turn(f"{said}\n{block('answered', rows=rows)}"),
        review=False,
    )
    assert reply.check.issues == issues
