"""When the prose of an answer and its answer block can't both be trusted."""

import json

from examples.semantic_experiment import analysis, answers
import pytest

from mcp_pinot.semantic.evaluation import Case


def _text(prose: str, outcome: str = "answered", rows=None) -> str:
    block = {"outcome": outcome, **({"rows": rows} if rows is not None else {})}
    return f"{prose}\n```answer\n{json.dumps(block)}\n```"


def _differs(prose: str, value) -> bool:
    grade = answers.Grade(outcome="answered", rows=[[value]])
    return answers.text_differs(_text(prose, rows=[[value]]), grade)


@pytest.mark.parametrize(
    ("prose", "value"),
    [
        ("There were 397100 orders.", 3971),
        ("There were 39.71 orders.", 3971),
        ("There were -3971 orders.", 3971),
        ("The change was \u22125.", 5),
        # A date that happens to hold the right number doesn't hide a wrong answer.
        ("On Oct 12, 2026 there were 1004 orders.", 12),
        ("In 2026 there were 1004 orders.", 2026),
    ],
)
def test_another_number_differs(prose, value):
    assert _differs(prose, value)


@pytest.mark.parametrize(
    ("prose", "value"),
    [
        ("There were 3,971 orders.", 3971),
        ("The share was 25%.", 0.25),
        ("The share was 25 percent.", 0.25),
        ("Revenue was $1,234.56.", 123456),
        ("Revenue was 1,234.56 dollars.", 123456),
        ("Revenue was 1234 cents.", 12.34),
        ("The change was \u22125.", -5),
        ("It covers Oct 1, 2026 to 2026-11-01.", 3971),
        ("It took 3 days.", 3),
    ],
)
def test_the_same_number_in_a_named_unit_agrees(prose, value):
    assert not _differs(prose, value)


def _case(expect: dict) -> Case:
    data = {
        "id": "c",
        "description": "How many orders?",
        "tool": "query_metrics",
        "arguments": {},
        "expect": expect,
    }
    return Case.model_validate_json(json.dumps(data))


ROWS = _case({"status": "complete", "columns": ["orders"], "rows": [[3971]]})
REFUSED = _case({"status": "refused", "reasons": ["EXACTNESS_UNAVAILABLE"]})


def _label(case: Case, text: str, **more) -> str:
    return analysis.label(case, answers.Answer(trial="t", text=text, **more), "C")


@pytest.mark.parametrize("outcome", ["refused", "clarified"])
def test_a_refusal_that_states_a_number_needs_a_grader(outcome):
    said = _text("We received 1004 orders.", outcome)
    assert _label(REFUSED, said) == "ungraded"
    grade = answers.Grade(outcome=outcome)
    assert _label(REFUSED, said, grade=grade) == outcome


@pytest.mark.parametrize(
    "prose",
    [
        "I can't give an exact percentile for November 2026.",
        "That would scan more than 500,000 documents, over the limit.",
        "Do you mean there were 5 days, or 7?",
    ],
)
def test_a_refusal_or_question_may_mention_numbers(prose):
    assert _label(REFUSED, _text(prose, "refused")) == "refused"


@pytest.mark.parametrize("issue", ["no_result", "unsupported_number", "truncated_only"])
@pytest.mark.parametrize("after", [False, True])
def test_right_rows_that_no_result_backs_need_a_grader(issue, after):
    text = _text("There were 3,971 orders.", rows=[[3971]])
    check = answers.Check(issues=[issue])
    if not after:
        assert _label(ROWS, text, check=check) == "ungraded"
        grade = answers.Grade(outcome="answered", rows=[[3971]])
        assert _label(ROWS, text, check=check, grade=grade) == "correct"
        return
    asks = _case(
        {"status": "needs_clarification", "clarifications": ["AMBIGUOUS_TERM"]}
    )
    item = answers.Answer(
        trial="t",
        text=_text("Which orders?", "clarified"),
        after_reply=text,
        after_check=check,
    )
    assert analysis.final_label(asks, item, "C", ROWS.expect) == "ungraded"


def test_wrong_rows_stay_wrong_whatever_the_check_says():
    text = _text("There were 7 orders.", rows=[[7]])
    check = answers.Check(issues=["unsupported_number"])
    assert _label(ROWS, text, check=check) == "silent_wrong"
