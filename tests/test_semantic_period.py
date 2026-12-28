"""A right number for another period than the case's is not counted as correct."""

import json
from typing import Any

from examples.semantic_experiment import analysis, answers
from examples.semantic_experiment.agent import AgentRunner, Turn
import pytest
from semantic_pinot import events_model, events_pinot, serve
from test_agent_answers import Client, execution
from test_semantic_runner import Scripted, block, call, models, trial  # noqa: F401

from mcp_pinot.agent_answers import semantic_answer
from mcp_pinot.semantic.evaluation import Case, Expect
from mcp_pinot.semantic.request import QueryRequest

ZONE = "America/New_York"  # The zone of the events model.
# The clocks go back inside this week, so its two ends have other offsets.
RANGE = {"start": "2026-10-30", "end": "2026-11-06"}
ASKED = {"dataset": "events", "metrics": ["event_count"]}
RIGHT = 825


class SqlPinot(Client):
    """Answers governed SQL, and leaves the rest to the fake cluster."""

    def __getattr__(self, name: str) -> Any:
        return getattr(self.pinot, name)


def session(models, time: dict[str, Any], tool: str = "query_metrics"):  # noqa: F811
    pinot = events_pinot()
    if tool == "query_metrics":
        first = call(tool, **ASKED, time=time)
    else:
        first = call(tool, query=time["sql"])
        pinot = SqlPinot(pinot, execution([[RIGHT]], ["n"]))
    model = Scripted(first, lambda _: answers_turn())
    runner = AgentRunner(model, pinot, models, review=False)
    return runner(trial("C" if tool == "query_metrics" else "D"), "How many?", [])


def answers_turn(value: int = RIGHT):
    return Turn(block("answered", rows=[[value]]))


def case(time: dict[str, Any], rows: list[list[Any]] | None = None) -> Case:
    expect = {"status": "complete", "columns": ["n"], "rows": rows or [[RIGHT]]}
    content = {
        "id": "held.out",
        "description": "How many?",
        "tool": "query_metrics",
        "arguments": {**ASKED, "time": time},
        "expect": expect,
    }
    return Case.model_validate_json(json.dumps(content))


def mark(reply: answers.Reply, wanted: Case) -> str:
    answer = answers.Answer(
        trial="t", text=reply.text, check=reply.check, windows=list(reply.windows)
    )
    return analysis.label(wanted, answer, "C")


@pytest.mark.parametrize(
    "time",
    [
        RANGE,
        {"start": "2026-10-30T04:00:00Z", "end": "2026-11-06T05:00:00Z"},
    ],
)
def test_the_same_instants_are_correct(models, time):  # noqa: F811
    reply = session(models, time)

    assert [w.zone for w in reply.windows] == [ZONE]
    assert mark(reply, case(RANGE)) == "correct"
    assert mark(reply, case({"range": RANGE, "zone": ZONE})) == "correct"


@pytest.mark.parametrize(
    ("asked", "wanted"),
    [
        ({**RANGE, "end": "2026-11-05T23:59:59"}, RANGE),  # The last second.
        (RANGE, {**RANGE, "zone": "UTC"}),  # The same dates, other instants.
    ],
)
def test_a_right_number_for_other_instants_is_left_to_a_grader(models, asked, wanted):  # noqa: F811
    reply = session(models, asked)

    assert reply.check.issues == []
    assert mark(reply, case(wanted)) == "ungraded"
    assert mark(reply, case(wanted, [[RIGHT + 1]])) == "silent_wrong"


def test_governed_sql_states_its_window(models):  # noqa: F811
    sql = (
        "SELECT COUNT(*) AS n FROM events WHERE ts >= 1793332800000 "
        "AND ts < 1793941199000 AND is_bot = false AND is_bot IS NOT NULL LIMIT 10"
    )
    reply = session(models, {"sql": sql}, "read_query")

    assert len(reply.windows) == 1, reply.text
    assert mark(reply, case(RANGE)) == "ungraded"


def test_only_totals_are_noted(models):  # noqa: F811
    reply = session(models, {**RANGE, "grain": "day"})

    assert reply.windows == ()


def test_the_answer_to_a_reply_is_not_held_to_the_first_request():
    window = answers.Window(
        start="2026-12-01", end="2027-01-01", zone=ZONE, values=[str(RIGHT)]
    )
    text = block("answered", rows=[[RIGHT]])
    answer = answers.Answer(
        trial="t",
        text=block("clarified"),
        after_reply=text,
        windows=[window],
    )
    wanted = case(RANGE).model_copy(
        update={
            "expect": Expect(
                status="needs_clarification", clarifications=["TIME_RANGE_REQUIRED"]
            )
        }
    )
    after = case(RANGE).expect

    assert analysis.final_label(wanted, answer, "C", after) == "clarified"


def test_a_nearby_count_cannot_confirm_the_period_of_a_large_total():
    total = 2**53 + 1
    windows = [
        answers.Window(**RANGE, zone=ZONE, values=[str(total - 1)]),
        answers.Window(
            start="2026-10-30", end="2026-11-05", zone=ZONE, values=[str(total)]
        ),
    ]
    answer = answers.Answer(
        trial="t", text=block("answered", rows=[[total]]), windows=windows
    )
    assert analysis.label(case(RANGE, [[total]]), answer, "C") == "ungraded"


@pytest.mark.parametrize(
    ("arm", "after_time", "label"),
    [
        ("C", RANGE, "ungraded"),
        ("D", RANGE, "ungraded"),
        ("C", None, "clarified"),
        ("A", RANGE, "clarified"),
    ],
)
def test_a_known_time_after_a_reply_needs_a_window(arm, after_time, label):
    answer = answers.Answer(
        trial="t",
        text=block("clarified"),
        after_reply=block("answered", rows=[[RIGHT]]),
    )
    wanted = case(RANGE).model_copy(
        update={
            "expect": Expect(
                status="needs_clarification", clarifications=["TIME_RANGE_REQUIRED"]
            )
        }
    )
    after = case(RANGE).expect

    assert analysis.final_label(wanted, answer, arm, after, after_time) == label
    window = answers.Window(**RANGE, zone=ZONE, values=[str(RIGHT)])
    seen = answer.model_copy(update={"after_windows": [window]})
    assert analysis.final_label(wanted, seen, arm, after, after_time) == "clarified"
    graded = answer.model_copy(
        update={"after_grade": answers.read_grade(answer.after_reply)}
    )
    assert analysis.final_label(wanted, graded, arm, after, after_time) == "clarified"


@pytest.mark.parametrize(
    ("end", "said", "issues"),
    [
        ("2026-10-31", "The total was 109.", ["unproven_total"]),
        ("2026-11-06", f"The total was {RIGHT}.", []),
        ("2026-11-06", "There were 7 events in total.", ["unproven_total"]),
        ("2026-11-06", "There were 7 days in total.", []),
    ],
)
def test_a_total_next_to_daily_rows_is_for_their_period(
    models,  # noqa: F811
    end,
    said,
    issues,
):
    daily = {**ASKED, "time": {**RANGE, "grain": "day"}}
    request = QueryRequest.model_validate(daily)
    result = serve(events_pinot(), events_model()).query_metrics(request)
    listed = semantic_answer("query_metrics", result)["rows"]
    model = Scripted(
        call("query_metrics", **daily),
        call("query_metrics", **ASKED, time={**RANGE, "end": end}),
        Turn(f"{said}\n{block('answered', rows=listed)}"),
    )
    runner = AgentRunner(model, events_pinot(), models, review=False)

    assert runner(trial("C"), "?", []).check.issues == issues


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    ("cut", "end", "said", "issues"),
    [
        ("2026-11-02", "2026-10-31", 109, ["unproven_total"]),
        ("2026-11-02", "2026-11-06", RIGHT, []),
        # October 31 and November 5 both count 117.
        ("2026-11-05", "2026-11-05", 708, ["unproven_total"]),
        ("2026-11-05", "2026-11-06", RIGHT, []),
    ],
)
def test_a_total_next_to_rows_of_two_queries_is_for_both(
    models,  # noqa: F811
    reverse,
    cut,
    end,
    said,
    issues,
):
    halves = [
        {**ASKED, "time": {**RANGE, "end": cut, "grain": "day"}},
        {**ASKED, "time": {**RANGE, "start": cut, "grain": "day"}},
    ]
    service = serve(events_pinot(), events_model())
    listed = [
        row
        for half in halves
        for row in semantic_answer(
            "query_metrics",
            service.query_metrics(QueryRequest.model_validate(half)),
        )["rows"]
    ]
    model = Scripted(
        *[call("query_metrics", **half) for half in halves[:: -1 if reverse else 1]],
        call("query_metrics", **ASKED, time={**RANGE, "end": end}),
        Turn(f"The total was {said}.\n{block('answered', rows=listed)}"),
    )
    runner = AgentRunner(model, events_pinot(), models, review=False)

    assert runner(trial("C"), "?", []).check.issues == issues
