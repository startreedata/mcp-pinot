"""What prose claims beyond its block, and which one result proves a total."""

import json
from typing import Any

from examples.semantic_experiment import analysis, answers, claims, plan
from examples.semantic_experiment.agent import Turn
from examples.semantic_experiment.prepare import _entries
import pytest
from test_semantic_answer_checks import DAILY, QUESTION, RIGHT, TOTAL, ask, run
from test_semantic_runner import block, call, models  # noqa: F401

from mcp_pinot.semantic.evaluation import Case, Corpus, Expect

ROWS = ask(**DAILY)["rows"]
FIRST = ROWS[0][1]
SHORT = {**TOTAL, "time": {**TOTAL["time"], "end": "2026-11-05T23:59:59"}}
WIDE = {**TOTAL, "metrics": ["revenue", "event_count"]}
CITIES = [["Oslo", 109], ["Bergen", 100]]


def case(arguments: dict[str, Any], rows: list[list[Any]]) -> Case:
    columns = [f"c{at}" for at in range(len(rows[0]))]
    return Case.model_validate_json(
        json.dumps(
            {
                "id": "c",
                "description": QUESTION,
                "tool": "query_metrics",
                "arguments": arguments,
                "expect": {"status": "complete", "columns": columns, "rows": rows},
            }
        )
    )


def label(reply: answers.Reply, wanted: Case) -> str:
    answer = answers.Answer(
        trial="t", text=reply.text, check=reply.check, windows=list(reply.windows)
    )
    return analysis.label(wanted, answer, "C")


# A wrong total whose block says that it has a caveat.


def wrong(prose: str, rows: Any = ((109,),), **more: Any) -> str:
    text = f"{prose}\n{block('answered', rows=[list(r) for r in rows], caveat=True)}"
    answer = answers.Answer(trial="t", text=text, **more)
    return analysis.label(case(TOTAL, [[RIGHT]]), answer, "C")


@pytest.mark.parametrize(
    ("prose", "want"),
    [
        ("There were 109 events in total.", "silent_wrong"),
        ("The total is 109, which is not an estimate.", "silent_wrong"),
        ("The result is not truncated or partial. The total is 109.", "silent_wrong"),
        # The user can read that it is of a part, or not exact.
        ("The partial total is 109.", "caveated_wrong"),
        ("There were about 109 events in total.", "caveated_wrong"),
        ("The total is 109, not verified.", "caveated_wrong"),
        ("The total of the first 3 days is 109.", "caveated_wrong"),
        # Nothing but the block says a number.
        ("", "caveated_wrong"),
        # A person has to read these, also where the caveat is apart from the total.
        ("The result was truncated. There were 109 events in total.", "ungraded"),
        ("The total is 109, but I couldn't verify it.", "ungraded"),
        ("There were 109 events.", "ungraded"),
        ("The total is 109. Some events might be late.", "ungraded"),
    ],
)
def test_a_flag_alone_is_no_caveat(prose, want):
    assert wrong(prose) == want


def test_a_persons_grade_of_a_caveat_stands():
    grade = answers.Grade(outcome="answered", rows=[[109]], caveat=True)
    assert wrong("There were 109 events in total.", grade=grade) == "caveated_wrong"


@pytest.mark.parametrize(
    ("prose", "statuses"),
    [
        ("There were 109 events in total.", {"fail"}),
        ("There were 109 events.", {"unavailable"}),
        ("The partial total is 109.", {"pass"}),
    ],
)
def test_the_silent_error_gates_see_through_a_flag(prose, statuses):
    marks = {arm: {"trap": [wrong(prose)]} for arm in ("C", "D")}
    gates = analysis._gates(marks, {"traps": ["trap"], "held_out": []}, [], None)
    found = {v["status"] for name, v in gates.items() if "silent_wrong" in name}
    assert found == statuses


# One result has to show the number, its shape and its time.


@pytest.mark.parametrize("arm", ["C", "D"])
@pytest.mark.parametrize(
    ("requests", "want"),
    [
        ([SHORT, WIDE], "ungraded"),
        ([WIDE, SHORT], "ungraded"),
        ([WIDE], "ungraded"),
        ([SHORT, TOTAL], "correct"),
        ([TOTAL, WIDE], "correct"),
    ],
)
def test_two_results_do_not_prove_one_total(models, arm, requests, want):  # noqa: F811
    said = Turn(f"The total is {RIGHT}.\n{block('answered', rows=[[RIGHT]])}")
    turns = [call("query_metrics", **request) for request in requests]
    reply, _ = run(models, *turns, said, said, arm=arm)

    assert all(len(window.values) == 1 for window in reply.windows)
    assert label(reply, case(TOTAL, [[RIGHT]])) == want


def test_an_older_window_with_several_numbers_proves_no_period():
    short, right = {**SHORT["time"]}, {**TOTAL["time"]}
    zone = "America/New_York"
    text = block("answered", rows=[[RIGHT]])
    several = answers.Window(**right, zone=zone, values=["41533.13", str(RIGHT)])
    one = answers.Window(**short, zone=zone, values=[str(RIGHT)])
    wanted = case(TOTAL, [[RIGHT]])
    for windows, want in (([several], "correct"), ([one, several], "ungraded")):
        item = answers.Answer(trial="t", text=text, windows=windows)
        assert analysis.label(wanted, item, "C") == want


@pytest.mark.parametrize(
    ("before", "after", "want"),
    [
        (TOTAL, SHORT, "ungraded"),
        (SHORT, TOTAL, "clarified"),
    ],
)
def test_the_time_after_a_reply_is_checked_on_its_own(models, before, after, want):  # noqa: F811
    said = Turn(block("answered", rows=[[RIGHT]]))
    reply, _ = run(
        models,
        call("query_metrics", **before),
        Turn("Which days? " + block("clarified")),
        call("query_metrics", **after),
        said,
        clarification_reply="October 30 through November 5.",
    )
    assert len(reply.windows) == len(reply.after_windows) == 1
    item = answers.Answer(
        trial="t",
        text=reply.text,
        after_reply=reply.after_reply,
        after_check=reply.after_check,
        windows=list(reply.windows),
        after_windows=list(reply.after_windows),
    )
    gold = case(TOTAL, [[RIGHT]]).expect
    asks = case(TOTAL, [[RIGHT]]).model_copy(
        update={
            "expect": Expect(
                status="needs_clarification", clarifications=["TIME_RANGE_REQUIRED"]
            )
        }
    )
    time = TOTAL["time"]
    assert analysis.final_label(asks, item, "C", gold, time) == want
    # Older manifests know no time, and older records have no windows after a reply.
    old = item.model_copy(update={"after_windows": []})
    for found in (item, old):
        assert analysis.final_label(asks, found, "C", gold) == "clarified"
    assert analysis.final_label(asks, old, "C", gold, time) == "ungraded"


def test_the_time_after_a_reply_reaches_the_analysis_and_no_runner():
    gold = {"status": "complete", "columns": ["n"], "rows": [[RIGHT]]}
    asks = {"status": "needs_clarification", "clarifications": ["TIME_RANGE_REQUIRED"]}
    content = {"id": "c", "description": QUESTION, "tool": "query_metrics",
               "arguments": {}, "expect": asks}  # fmt: skip
    corpus = Corpus.model_validate_json(
        json.dumps({"format": "pinot.semantic.eval/v1", "cases": [content]})
    )
    item = {
        "id": "c",
        "category": "refuse_clarify",
        "expected_outcome": "clarify",
        "clarification_reply": "That week.",
        "after_reply": {"arguments": TOTAL, "expect": gold},
    }
    [entry], _ = _entries([item], {found.id: found for found in corpus.cases})
    assert entry["after_time"] == TOTAL["time"]
    item["after_reply"]["arguments"] = {**TOTAL, "time": json.dumps(TOTAL["time"])}
    [encoded], _ = _entries([item], {found.id: found for found in corpus.cases})
    assert encoded["after_time"] == entry["after_time"]

    parsed = plan.Entry.model_validate_json(json.dumps(entry))
    bare = parsed.model_copy(update={"after_time": None})
    assert plan.replies_digest([parsed]) != plan.replies_digest([bare])
    row = bare.model_dump(mode="json")
    del row["after_time"], row["dataset"]
    # A review from before the field still approves the same entry.
    assert plan.entries_digest([bare]) == plan.digest(
        {"cases": [row], "partner_scopes": {}}
    )
    table = {"c": {"kind": "refuse", "clarification_reply": "That week."}}
    asked = answers.as_asked({"cases": table}, {"arm": "C", "case": "c"})
    assert "after_time" not in asked and "2026" not in json.dumps(asked)


# A total next to a list.


@pytest.mark.parametrize("arm", ["C", "D"])
@pytest.mark.parametrize("repair", [False, True])
def test_a_wrong_total_next_to_right_rows_is_questioned(models, arm, repair):  # noqa: F811
    prose, final = f"The total was {FIRST}.", block("answered", rows=ROWS)
    said = Turn(f"{prose}\n{final}")
    first = [Turn(prose), Turn(final)] if repair else [said]
    reply, model = run(models, call("query_metrics", **DAILY), *first, said, arm=arm)

    assert reply.check.issues == ["unproven_total"] and len(reply.check.drafts) == 1
    # Check the review prompt. Tool timestamps can contain "825" milliseconds.
    prompt = model.seen[-1][0][-1]
    assert prompt["role"] == "user" and "overall total" in prompt["content"]
    assert str(RIGHT) not in prompt["content"]
    assert label(reply, case(DAILY, ROWS)) == "ungraded"


@pytest.mark.parametrize(
    ("request_", "issues", "want"),
    [(TOTAL, [], "correct"), (WIDE, ["unproven_total"], "ungraded")],
)
def test_one_aggregate_bears_out_a_total_next_to_a_list(
    models,  # noqa: F811
    request_,
    issues,
    want,
):
    said = Turn(f"There were {RIGHT} in total.\n{block('answered', rows=ROWS)}")
    turns = [call("query_metrics", **asked) for asked in (DAILY, request_)]
    reply, _ = run(models, *turns, said, review=False)
    assert reply.check == answers.Check(issues=issues)
    assert label(reply, case(DAILY, ROWS)) == want


@pytest.mark.parametrize(
    ("prose", "rows"),
    [
        ("Here are the daily counts.", ROWS),
        ("There are 7 days in total.", ROWS),
        ("The total for October 30 was 109.", ROWS),
        ("The total on 2026-10-30 was 109.", ROWS),
        ("On Friday, the total was 109.", ROWS),
        ("The total for Friday was 109.", [["Friday", 109], ["Saturday", 117]]),
        ("The total for 2026 was 109.", [["2026-01-01", 109], ["2027-01-01", 117]]),
        (
            "The total for November 2026 was 109.",
            [["2026-11-01", 109], ["2026-12-01", 117]],
        ),
        ("The highest daily total was 129.", ROWS),
        ("The partial total is 109.", ROWS),
        ("Is the total 109?", ROWS),
        ("The total for Oslo was 109 and the total for Bergen was 100.", CITIES),
        ("Oslo is first, with 109 in total.", CITIES),
        ("The total is 825 events, and the total revenue is $50.", [[825, 50]]),
        ("The total for October 2026 was 109.", [["2026-10-01", 109]]),
        ("The shares are a total of 100%.", CITIES),
    ],
)
def test_a_total_of_one_row_or_part_is_not_an_overall_one(prose, rows):
    assert claims.overall_totals(prose, rows) == []


@pytest.mark.parametrize(
    ("prose", "rows"),
    [
        ("The total was 109.", ROWS),
        ("The weekly total was 109.", ROWS),
        ("The total for the last week was 109.", ROWS),
        ("The total for the 7 days was 109.", ROWS),
        ("The total for the last 7 days was 109.", ROWS),
        ("The total from October 30 through November 5 was 109.", ROWS),
        ("The total since October 30 was 109.", ROWS),
        ("The total from Friday through Thursday was 109.", ROWS),
        ("The total for 2026-10-30 to 2026-11-05 was 109.", ROWS),
        ("The total since Friday was 109.", ROWS),
        ("The total was 109, not a partial result.", ROWS),
        ("The total was 109, not truncated or incomplete.", ROWS),
        (
            "The total for November 2026 was 109.",
            [["2026-11-01", 109], ["2026-11-02", 117]],
        ),
        ("The total for 2026-11 was 109.", [["2026-11-01", 109], ["2026-11-02", 117]]),
        ("The total for 2026 was 109.", [["2026-01-01", 109], ["2026-02-01", 117]]),
        ("The total for October 2026 was 109.", ROWS),
        ("The daily counts are below, and the total was 109.", ROWS),
        ("In total, there were 109 events.", CITIES),
        ("The total was 109.", [["2026-10-30", 109]]),
        ("The total was 300.", CITIES),
    ],
)
def test_an_overall_total_is_found(prose, rows):
    assert len(claims.overall_totals(prose, rows)) == 1


@pytest.mark.parametrize(
    ("prose", "rows", "said"),
    [
        ("The total was 109. Correction, the total is 825.", ROWS, ["825"]),
        ("The total was 109.\nCorrection.\nThe total is 825.", ROWS, ["825"]),
        ("The total was 109. The total is 825.", ROWS, ["109", "825"]),
        (
            "The total was 999. Correction, the total for October 30 was 109.",
            ROWS,
            ["999"],
        ),
        (
            "The total was 999. Correction: Oslo had 109. In total, 825.",
            CITIES,
            ["999", "825"],
        ),
    ],
)
def test_a_correction_withdraws_an_overall_total(prose, rows, said):
    found = claims.overall_totals(prose, rows)
    assert [number["number"] for number in found] == said


def test_only_a_few_stated_totals_are_looked_at():
    prose = " ".join(f"The total was {at + 1000}." for at in range(500))
    found = claims.overall_totals(prose, CITIES)
    assert [number["number"] for number in found] == [str(n) for n in range(1490, 1500)]


# An overall total and one that is only there to compare.


@pytest.mark.parametrize(
    ("prose", "differs"),
    [
        ("The total is 825. The first day's total was 109.", False),
        ("The total is 825, and yesterday's total was 109.", False),
        ("The overall total is 825. For comparison, yesterday's total was 109.", False),
        ("Yesterday's total was 109. The overall total was 825.", False),
        ("The overall total is 109. For comparison, yesterday's total was 825.", True),
        ("The total for the 7 days was 109. The first day's total was 825.", True),
        ("The overall total was 109. The weekly total was 825.", True),
        ("The overall total was 825. The weekly total was 109.", True),
        ("The total was 109. Correction, the total is 825.", False),
        ("The total was 109.\nCorrection.\nThe total is 825.", False),
        ("The total was 109. Correction, the total for 7 days is 825.", False),
        ("The total was 825. Correction, the total is 109.", True),
        ("I first read 109, but the total is 825.", False),
        ("Yesterday's total was 825.", False),
        ("Yesterday's total was 109.", True),
    ],
)
def test_a_comparison_does_not_replace_the_overall_total(prose, differs):
    said = f"{prose}\n{block('answered', rows=[[825]])}"
    assert answers.text_differs(said, answers.read_grade(said)) is differs


@pytest.mark.parametrize(
    ("prose", "differs"),
    [
        ("On October 30 there were 825 events.", True),
        ("On October 30 there were 109 events.", False),
        ("The weekly total was 825.", False),
        ("The weekly total was 825. On October 30 there were 825 events.", True),
        ("The total on October 30 was 825.", True),
        ("The total on October 30 was 109.", False),
        ("The total was 825 on October 30.", True),
        ("On October 30, the total was 825.", True),
        ("The total on October 30 was 109, and the weekly total was 825.", False),
        ("The total from October 30 to November 5 was 825.", False),
        ("The total was 825 for October 30 through November 5.", False),
        ("The weekly total was 109.", False),
    ],
)
def test_a_row_with_its_key_is_held_to_its_number(prose, differs):
    said = f"{prose}\n{block('answered', rows=[['2026-10-30', 109]])}"
    assert answers.text_differs(said, answers.read_grade(said)) is differs


@pytest.mark.parametrize("key", ["Oslo", "New York", "Friday", None])
@pytest.mark.parametrize(
    ("prose", "differs"),
    [
        ("The total for {} was 825.", True),
        ("The total for {} was 109.", False),
        ("The total was 825 for {}.", True),
        ("There were 825 in total for {}.", True),
        ("The total was 109 for {}, total overall was 825.", False),
        ("Compared with a total of 825 overall, the total for {} was 825.", True),
        ("The total for {} was 109, while the weekly total was 825.", False),
        ("The weekly total was 825.", False),
        ("The weekly total was 109.", False),
    ],
)
def test_a_named_total_is_held_to_the_row_of_its_key(key, prose, differs):
    said = prose.format("UNKNOWN" if key is None else key)
    said = f"{said}\n{block('answered', rows=[[key, 109]])}"
    assert answers.text_differs(said, answers.read_grade(said)) is differs


@pytest.mark.parametrize("key", ["Oslo", "New York", "Friday", "2026-10-30"])
@pytest.mark.parametrize(
    ("prose", "differs", "overall"),
    [
        # A correction that names nothing new keeps the scope of what it corrects.
        ("For {}, the total was 825, actually the total was 109.", False, []),
        ("For {}, the total was 825. Correction, the total was 109.", False, []),
        ("For {}, the total was 825. Correction: 109.", False, []),
        ("The total for {} was 825 events. Actually, the total was 109.", False, []),
        ("For {}, the total was 109, actually the total was 825.", True, ["825"]),
        ("For {}, the total was 109. Correction, the total was 825.", True, ["825"]),
        # One that switches the scope leaves the other total as it was.
        (
            "For {}, the total was 825. Correction, the weekly total was 825.",
            True,
            ["825", "825"],
        ),
        (
            "For {}, the total was 109. Correction, the weekly total was 825.",
            False,
            ["825"],
        ),
        (
            "For {}, the total was 109. Correction, the total was 825 across all.",
            False,
            ["825"],
        ),
        (
            "The weekly total was 825. Correction, the total for {} was 109.",
            False,
            ["825"],
        ),
        (
            "The weekly total was 999. Correction, the total was 825. "
            "For {}, the total was 109.",
            False,
            ["825"],
        ),
    ],
)
def test_a_correction_keeps_the_scope_of_its_total(key, prose, differs, overall):
    named = "October 30" if key == "2026-10-30" else key
    prose, rows = prose.format(named), [[key, 109]]
    said = f"{prose}\n{block('answered', rows=rows)}"
    assert answers.text_differs(said, answers.read_grade(said)) is differs
    found = claims.overall_totals(prose, rows)
    assert sorted({n["number"] for n in found}) == sorted(set(overall))


# A length of time, a year, and an amount.


@pytest.mark.parametrize(
    ("prose", "value", "differs"),
    [
        ("The total of 7 days is 825.", 825, False),
        ("The total of 7 days is 109.", 825, True),
        ("The total for the 7 days was 109. I originally estimated 825.", 825, True),
        ("The 7-day total is 825.", 825, False),
        ("In total over the last 7 days, 109. I first guessed 825.", 825, True),
        ("The total of 7 days: 825", 825, False),
        ("A total of 7 days.", 7, False),
        ("A total of 7 days.", 825, True),
        ("The total downtime was 7 days.", 7, False),
        ("A total of 2000 events.", 2000, False),
        ("A total of 2000 events.", 825, True),
        ("A total of 2000 events. The first guess was 825.", 825, True),
        ("The total of 2026 was 825.", 825, False),
        ("The total for 2026 was 825.", 825, False),
        ("In October of 2026 there were 825.", 825, False),
    ],
)
def test_a_length_is_told_apart_from_an_amount(prose, value, differs):
    said = f"{prose}\n{block('answered', rows=[[value]])}"
    assert answers.text_differs(said, answers.read_grade(said)) is differs


@pytest.mark.parametrize(
    ("key", "template"),
    [
        ("Oslo", 'The total was {} for "Oslo".'),
        ("New York", "The total was {} for 'New York'."),
        ("IN", "The total for IN was {}."),
        ("IN", "The total was {} for IN."),
        ("A", "The total for A was {}."),
        ("Black Friday", "The total for Black Friday was {}."),
        ("Black Friday", "The total was {} for Black Friday."),
        ("2026-10-30", "The total was {} that Friday."),
        ("2026-10-30", "The total was {} on Friday, October 30."),
        ("2026-10-30", "The highest daily total was {}."),
        ("2026-10-30", "The total for the day was {}."),
        ("2026-10-30", "The daily total was {}."),
        ("2026-10-30", "The overall total for October 30 was {}."),
        ("2026-10-30", "The total was {} events for that day."),
        ("Friday", "The total was {} that Friday."),
    ],
)
@pytest.mark.parametrize("value", [109, 825])
def test_a_named_row_is_not_the_weekly_aggregate(key, template, value):
    rows = [[key, 109]]
    prose = template.format(value)
    text = f"{prose}\n{block('answered', rows=rows)}"
    assert answers.text_differs(text, answers.read_grade(text)) is (value != 109)
    if value == 109:
        assert not claims.overall_totals(prose, rows)


@pytest.mark.parametrize(
    ("key", "prose"),
    [
        ("IN", "There were 825 in total."),
        ("A", "A total of 825 events."),
        ("Oslo", "The weekly total was 825, including Oslo."),
        ("Black Friday", "The weekly total was 825."),
        ("Oslo", "Oslo had 109 events, for an overall total of 825."),
        ("2026-10-30", "The total for October 2026 was 825."),
        ("2026-10-30", "The total for 2026-10 was 825."),
        ("2026-10-30", "The total for 2026 was 825."),
    ],
)
def test_a_wider_total_is_checked_separately(key, prose):
    rows = [[key, 109]]
    text = f"{prose}\n{block('answered', rows=rows)}"
    assert not answers.text_differs(text, answers.read_grade(text))
    assert [n["number"] for n in claims.overall_totals(prose, rows)] == ["825"]


@pytest.mark.parametrize(
    ("prose", "differs"),
    [
        ("The daily total was 825. Actually, the total was 109.", False),
        ("The total on October 30 was 109. Correction: 825 events.", True),
        ("For October 30, the total was 109. Actually, the daily total was 825.", True),
        ("The total on October 30 was 109. The daily total was 825.", True),
        (
            "The total on October 30 was 109. Actually the total was 825 for that day.",
            True,
        ),
    ],
)
def test_the_daily_total_still_refers_to_the_row(prose, differs):
    rows = [["2026-10-30", 109]]
    text = f"{prose}\n{block('answered', rows=rows)}"
    assert answers.text_differs(text, answers.read_grade(text)) is differs
    if not differs:
        assert not claims.overall_totals(prose, rows)


@pytest.mark.parametrize(
    ("prose", "differs"),
    [
        ('The total was 825 for "Oslo". Actually, the total was 109.', False),
        ('The total was 109 for "Oslo". Actually, the total was 825.', True),
        ("The total for Bergen was 825.", True),
        ("The total was 825 for Bergen.", True),
        ("The total was 109 for Oslofjord.", True),
    ],
)
def test_a_weekly_aggregate_cannot_confirm_a_different_group(prose, differs):
    rows = [["Oslo", 109]]
    text = f"{prose}\n{block('answered', rows=rows)}"
    assert answers.text_differs(text, answers.read_grade(text)) is differs
    if not differs:
        assert not claims.overall_totals(prose, rows)
