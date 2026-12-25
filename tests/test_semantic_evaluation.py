"""The evaluation of the semantic layer: cases that replay, and answers that score."""

import copy
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from semantic_pinot import FakePinot
from semantic_pinot import table as pinot_table

from mcp_pinot.semantic.evaluation import (
    CasesError,
    Expect,
    check,
    evaluate,
    load_cases,
    main,
    problems_of,
)
from mcp_pinot.semantic.loader import load_models
from mcp_pinot.semantic.service import Service

ROOT = Path(__file__).resolve().parent.parent
MODELS = ROOT / "examples/semantic_models"
CORPUS = ROOT / "examples/semantic_eval/airline_stats.json"

# The numbers of the golden cases, for the seven days of January 25 to 31, 2014.
TOP = [
    ("ATL", 139),
    ("DFW", 126),
    ("ORD", 98),
    ("DEN", 91),
    ("IAH", 83),
    ("LAX", 80),
    ("EWR", 51),
    ("SFO", 51),
    ("SLC", 50),
    ("MSP", 49),
]
FIRST_DAY = 16095


def airline(extra: int = 0) -> FakePinot:
    """Make a table with the 2157 flights that the golden cases count, and more."""
    others = [f"X{n:02d}" for n in range(30)]
    sizes = [45] * 19 + [44] * 11
    origins = [name for name, n in TOP for _ in range(n)]
    origins += [name for name, n in zip(others, sizes, strict=True) for _ in range(n)]
    origins += ["ATL"] * extra
    assert len(origins) == 2157 + extra
    rows = [
        {
            "DaysSinceEpoch": FIRST_DAY + at % 7,
            "Origin": origin,
            "Dest": "ZZZ",
            "Carrier": "DL" if at % 2 else "AA",
        }
        for at, origin in enumerate(origins)
    ]
    # Flights before the week that the cases ask for.
    early = {"DaysSinceEpoch": FIRST_DAY - 5, "Origin": "ATL", "Carrier": "DL"}
    rows += [early] * 50
    texts = ["Carrier", "Origin", "OriginState", "Dest", "CancellationCode", "TailNum"]
    numbers = ["Cancelled", "ArrDelay", "ArrDel15", "DepDelay"]
    columns = dict.fromkeys(texts, "STRING") | dict.fromkeys(numbers, "INT")
    days = {"DaysSinceEpoch": {"dataType": "INT", "format": "1:DAYS:EPOCH"}}
    pinot = FakePinot()
    pinot.add(pinot_table("airlineStats", columns, times=days, nulls=False), rows)
    return pinot


def test_the_golden_cases_match_the_data_that_they_were_made_from(capsys):
    code = evaluate(MODELS, CORPUS, airline(), as_json=True)
    report = json.loads(capsys.readouterr().out)
    assert code == 0, report
    assert report["ok"] is True and report["failures"] == []
    assert report["passed"] == report["total"] == 8
    assert report["cases_sha256"] == hashlib.sha256(CORPUS.read_bytes()).hexdigest()


def test_a_different_count_fails_the_cases_that_depend_on_it(capsys):
    code = evaluate(MODELS, CORPUS, airline(extra=1), as_json=True)
    report = json.loads(capsys.readouterr().out)
    assert code == 1
    failed = {item["id"]: item["problems"] for item in report["failures"]}
    assert set(failed) == {"flights_last_7_days", "top_10_origins_last_7_days"}
    assert "2158" in failed["flights_last_7_days"][0]
    assert report["failed"] == 2 and report["ok"] is False


def test_the_report_in_words_names_the_failing_case(capsys):
    assert evaluate(MODELS, CORPUS, airline(extra=1)) == 1
    lines = capsys.readouterr().out.splitlines()
    assert "FAIL flights_last_7_days (query_metrics)" in lines
    assert lines[-1] == "6 of 8 cases match."


def test_a_request_that_does_not_fit_its_tool_is_refused_as_the_server_does():
    corpus, _ = load_cases(CORPUS)
    [case] = [item for item in corpus.cases if item.id == "request_without_metrics"]
    service = Service(load_models(MODELS), airline())
    assert check(service, corpus.model_copy(update={"cases": [case]})) == []


def test_a_broken_tool_fails_its_case_and_not_the_others():
    corpus, _ = load_cases(CORPUS)

    class Broken:
        def __getattr__(self, name: str) -> Any:
            def tool(request: Any) -> Any:
                raise RuntimeError("the broker is gone")

            return tool

    failures = check(Broken(), corpus)  # type: ignore[arg-type]
    failed = {item["id"] for item in failures}
    # Only a request that no tool takes is answered without one.
    assert failed == {case.id for case in corpus.cases} - {"request_without_metrics"}
    assert failures[0]["problems"] == ["raised RuntimeError: the broker is gone"]


def test_the_problems_of_a_case_are_bounded():
    corpus, _ = load_cases(CORPUS)
    [case] = [item for item in corpus.cases if item.id == "flights_last_7_days"]
    rows = [[n] for n in range(100)]
    content = table(rows) | {"columns": [{"name": "total_flights"}]}

    class Wrong:
        def query_metrics(self, request: Any) -> Any:
            return SimpleNamespace(content=content)

    only = corpus.model_copy(update={"cases": [case]})
    [item] = check(Wrong(), only)  # type: ignore[arg-type]
    assert len(item["problems"]) == 9 and item["problems"][-1].startswith("and ")


# Comparing a result with what is expected.


def table(rows: list[list[Any]], status: str = "complete") -> dict[str, Any]:
    width = len(rows[0]) if rows else 2
    return {
        "status": status,
        "columns": [{"name": name} for name in ["a", "b"][:width]],
        "rows": rows,
        "row_count": len(rows),
    }


def expected(rows: list[list[Any]], names: list[str] | None = None, **more: Any):
    width = len(rows[0]) if rows else 2
    columns = names or ["a", "b"][:width]
    return Expect(status="complete", columns=columns, rows=rows, **more)


@pytest.mark.parametrize(
    ("want", "got", "tolerance", "matches"),
    [
        (1, 1, 0, True),
        (1, True, 0, False),
        (True, 1, 0, False),
        (False, 0, 0, False),
        (1, 1.0, 0, False),
        (1.0, 1, 0, True),
        (0.3, 1, 0.7, True),
        (0.3, 1.0, 0.7, True),
        (0.25, 0.2504, 0.001, True),
        (0.25, 0.26, 0.001, False),
        (0.25, 0.2504, 0, False),
        ("1", 1, 0, False),
        (1, "1", 0, False),
        (None, 0, 0, False),
        (0, None, 0, False),
        (None, None, 0, True),
        (1.0, float("nan"), 1e9, False),
        (1.0, float("inf"), 1e9, False),
        (1.0, "NaN", 1e9, False),
        ("DL", "NaN", 0, False),
        ("2014-01-25", "2014-01-25", 0, True),
        ("2014-01-25", "2014-01-26", 0, False),
        (10**18, 10**18, 0, True),
        (10**18, 10**18 + 1, 0, False),
        (1e18, 10**18 + 1, 0, False),
        (1e18, 10**18 + 1, 0.5, False),
        (1e18, 10**18 + 1, 1, True),
        (2.0, 2**54 + 2, 2**54, True),
        (2.0, 2**54 + 3, 2**54, False),
        (2.0, 2**54 + 4, 2**54, False),
        (2.0, float(2**54 + 4), 2**54, False),
        (2.0, 2**54 + 5, 2**54, False),
        (1.0, 10**309, 1, False),
    ],
)
def test_cells_are_compared_by_type_and_by_value(want, got, tolerance, matches):
    expect = expected([[want]], ["a"], tolerance=float(tolerance))
    found = problems_of(expect, table([[got]]))
    assert (found == []) is matches, found


def test_a_cell_of_the_wrong_type_in_a_row_fails():
    found = problems_of(expected([["ATL", 5]]), table([["ATL", "5"]]))
    assert found == ['row 0 is ["ATL", "5"], expected ["ATL", 5]']


def test_missing_extra_and_wrong_rows_are_each_said():
    want = expected([["A", 1], ["B", 2], ["C", 3]])
    assert problems_of(want, table([["A", 1], ["B", 9]])) == [
        'row 1 is ["B", 9], expected ["B", 2]',
        'missing row ["C", 3]',
    ]
    more = table([["A", 1], ["B", 2], ["C", 3], ["D", 4]])
    assert problems_of(want, more) == ['extra row ["D", 4]']
    assert problems_of(expected([]), table([["A", 1]])) == ['extra row ["A", 1]']


def test_rows_in_another_order_only_match_if_the_order_is_free():
    rows = [["A", 1], ["B", 2]]
    swapped = table([["B", 2], ["A", 1]])
    assert problems_of(expected(rows), swapped)
    assert problems_of(expected(rows, ordered=False), swapped) == []
    extra = table([["B", 2], ["A", 1], ["A", 1]])
    assert problems_of(expected(rows, ordered=False), extra) == ['extra row ["A", 1]']


def test_unordered_rows_can_reassign_an_earlier_match_within_tolerance():
    want = expected([[1.0], [2.0]], tolerance=0.5, ordered=False)
    assert problems_of(want, table([[1.5], [0.5]])) == []
    assert problems_of(want, table([[0.5], [1.5]])) == []
    assert problems_of(want, table([[0.5], [0.5]])) == [
        "missing row [2.0]",
        "extra row [0.5]",
    ]


def test_unordered_duplicates_still_need_distinct_matches_of_the_right_type():
    want = expected([[1.0], [1], [1]], ordered=False)
    assert problems_of(want, table([[1], [1], [1.0]])) == []
    assert problems_of(want, table([[1], [1.0], [1.0]])) == [
        "missing row [1]",
        "extra row [1.0]",
    ]


def test_columns_that_differ_or_are_in_another_order_fail():
    found = problems_of(expected([[1, 2]], ["a", "c"]), table([[1, 2]]))
    assert found == ['columns are ["a", "b"], expected ["a", "c"]']
    assert len(problems_of(expected([[1, 2]], ["b", "a"]), table([[1, 2]]))) == 1


def test_a_row_count_that_contradicts_the_rows_fails():
    content = table([[1]]) | {"row_count": 3}
    [found] = problems_of(expected([[1]], ["a"]), content)
    assert found == "row_count is 3, but there are 1 rows"


def test_a_status_that_differs_says_why_there_is_no_answer():
    reason = {"code": "STALE_MODEL", "message": "Changed."}
    content = {"status": "refused", "refusal": {"reasons": [reason]}}
    assert problems_of(expected([[1]], ["a"]), content) == [
        'status is "refused" (STALE_MODEL), expected complete'
    ]


def test_a_refusal_has_to_have_the_reasons_and_no_numbers():
    want = Expect(
        status="refused", reasons=["PARAMETER_INVALID"], message_contains=["as_of"]
    )
    reason = {"code": "PARAMETER_INVALID", "message": "The as_of is too late."}
    content = {"status": "refused", "refusal": {"reasons": [reason]}}
    assert problems_of(want, content) == []
    other = {"code": "STALE_MODEL", "message": "Changed."}
    found = problems_of(want, {"status": "refused", "refusal": {"reasons": [other]}})
    assert len(found) == 2
    assert "STALE_MODEL" in found[0] and "no message has" in found[1]
    assert problems_of(want, content | {"rows": [[1]]}) == [
        "has rows, although the status gives no numbers"
    ]


def test_clarifications_and_failures_are_matched_by_their_codes():
    ask = Expect(status="needs_clarification", clarifications=["AMBIGUOUS_METRIC"])
    item = {"code": "AMBIGUOUS_METRIC", "field": "metrics[0]", "question": "Which?"}
    content = {"status": "needs_clarification", "clarification": {"open_items": [item]}}
    assert problems_of(ask, content) == []
    failed = Expect(status="incomplete", incomplete="BROKER_TIMEOUT")
    seen: dict[str, Any] = {"status": "incomplete", "incomplete": {"code": "OTHER"}}
    assert len(problems_of(failed, seen)) == 1
    seen["incomplete"]["code"] = "BROKER_TIMEOUT"
    assert problems_of(failed, seen) == []


def test_a_refusal_can_also_have_open_questions():
    reason = {"code": "PARAMETER_INVALID", "message": "Too late."}
    item = {"code": "TIME_RANGE_REQUIRED", "field": "time", "question": "Which?"}
    content = {
        "status": "refused",
        "refusal": {"reasons": [reason]},
        "clarification": {"open_items": [item]},
    }
    said = Expect(
        status="refused",
        reasons=["PARAMETER_INVALID"],
        clarifications=["TIME_RANGE_REQUIRED"],
    )
    assert problems_of(said, content) == []
    # A case that doesn't mention the questions still holds the reasons exact.
    quiet = Expect(status="refused", reasons=["PARAMETER_INVALID"])
    assert problems_of(quiet, content) == []
    wrong = Expect(status="refused", reasons=["STALE_MODEL"])
    assert len(problems_of(wrong, content)) == 1
    other = said.model_copy(update={"clarifications": ["OTHER"]})
    assert len(problems_of(other, content)) == 1
    # The status stays strict, and a question is not a refusal.
    asks = Expect(status="needs_clarification", clarifications=["TIME_RANGE_REQUIRED"])
    assert "status is" in problems_of(asks, content)[0]
    assert "status is" in problems_of(said, content | {"status": "complete"})[0]


def test_fields_are_found_by_path_and_absent_ones_are_checked():
    want = Expect(
        status="complete",
        fields={"time.end": "2014-02-01T00:00:00Z", "datasets.0.id": "a", "gone": 1},
        absent=["notices", "time"],
    )
    content = {
        "status": "complete",
        "time": {"end": "2014-02-02T00:00:00Z"},
        "datasets": [{"id": "a"}],
        "notices": ["Late."],
    }
    assert problems_of(want, content) == [
        'time.end is "2014-02-02T00:00:00Z", expected "2014-02-01T00:00:00Z"',
        "gone is missing, expected 1",
        "notices is there, but has to be absent",
        "time is there, but has to be absent",
    ]


# Cases that can't be used.

BASE: dict[str, Any] = {
    "id": "one",
    "description": "One flight count.",
    "tool": "query_metrics",
    "arguments": {"dataset": "airline_stats", "metrics": ["total_flights"]},
    "expect": {"status": "complete", "columns": ["total_flights"], "rows": [[1]]},
}


def cases_file(tmp_path: Path, *cases: dict[str, Any], **top: Any) -> Path:
    body = {"format": "pinot.semantic.eval/v1", "cases": list(cases)} | top
    file = tmp_path / "cases.json"
    file.write_text(json.dumps(body), encoding="utf-8")
    return file


def one(**changes: Any) -> dict[str, Any]:
    return copy.deepcopy(BASE) | changes


@pytest.mark.parametrize(
    "expect",
    [
        {"status": "complete"},
        {"status": "truncated"},
        {"status": "planned"},
        {"status": "refused"},
        {"status": "needs_clarification"},
        {"status": "incomplete"},
        {"status": "complete", "rows": [[1]]},
        {"status": "complete", "columns": ["a"]},
        {"status": "complete", "columns": ["a", "b"], "rows": [[1]]},
        {"status": "complete", "columns": ["a", "a"], "rows": [[1, 2]]},
        {"status": "complete", "columns": [""], "rows": [[1]]},
        {"status": "refused", "reasons": ["X"], "columns": ["a"], "rows": []},
        {"status": "complete", "fields": {"a": 1}, "reasons": ["X"]},
        {"status": "complete", "fields": {"a": 1}, "clarifications": ["X"]},
        {"status": "needs_clarification", "clarifications": ["X"], "reasons": ["X"]},
        {"status": "complete", "fields": {"a": 1}, "message_contains": ["x"]},
        {"status": "refused", "reasons": ["X"], "message_contains": [""]},
        {"status": "complete", "fields": {"a": 1}, "typo": 1},
        {"status": "complete", "columns": ["a"], "rows": [["NaN"]]},
        {"status": "complete", "fields": {"a": "-Infinity"}},
        {"status": "complete", "columns": ["a"], "rows": [[1]], "tolerance": "0.1"},
        {"status": "complete", "columns": ["a"], "rows": [[1]], "tolerance": -1},
        {"status": "complete", "columns": ["a"], "rows": [[[1]]]},
        {"status": "complete", "fields": {"a..b": 1}},
        {"status": "complete", "absent": [""], "fields": {"a": 1}},
        {"status": "done", "fields": {"a": 1}},
        {"status": "complete", "columns": ["a"], "rows": [[1]], "ordered": 1},
    ],
)
def test_a_case_that_any_result_could_pass_is_not_valid(tmp_path, expect):
    with pytest.raises(CasesError):
        load_cases(cases_file(tmp_path, one(expect=expect)))


@pytest.mark.parametrize(
    "case",
    [
        one(tool="drop_table"),
        one(id="Not Valid"),
        one(id=""),
        one(description=""),
        one(arguments=[]),
        one(extra=1),
        {key: value for key, value in BASE.items() if key != "expect"},
    ],
)
def test_a_case_needs_its_parts(tmp_path, case):
    with pytest.raises(CasesError):
        load_cases(cases_file(tmp_path, case))


def test_a_file_needs_unique_ids_a_format_and_cases(tmp_path):
    with pytest.raises(CasesError, match="unique"):
        load_cases(cases_file(tmp_path, one(), one()))
    with pytest.raises(CasesError):
        load_cases(cases_file(tmp_path, one(), format="other"))
    with pytest.raises(CasesError):
        load_cases(cases_file(tmp_path))
    with pytest.raises(CasesError):
        load_cases(cases_file(tmp_path, one(), more=1))


@pytest.mark.parametrize(
    "text",
    [
        "",
        "[",
        '{"format": "pinot.semantic.eval/v1", "cases": NaN}',
        '{"format": "pinot.semantic.eval/v1", "format": "other", "cases": []}',
        json.dumps({"format": "pinot.semantic.eval/v1", "cases": [BASE]}).replace(
            "[[1]]", "[[1e999]]"
        ),
        json.dumps({"format": "pinot.semantic.eval/v1", "cases": [BASE]}).replace(
            "[[1]]", "[[Infinity]]"
        ),
        "[" * 100_000,
    ],
)
def test_a_file_that_is_not_json_without_nan_is_not_valid(tmp_path, text):
    file = tmp_path / "cases.json"
    file.write_text(text, encoding="utf-8")
    with pytest.raises(CasesError):
        load_cases(file)


def test_overflowing_float_in_arguments_is_invalid_before_replay(tmp_path):
    path = cases_file(tmp_path, one(arguments={"limit": 100}))
    text = path.read_text(encoding="utf-8").replace('"limit": 100', '"limit": 1e999')
    path.write_text(text, encoding="utf-8")
    with pytest.raises(CasesError):
        load_cases(path)


def test_an_invalid_file_gives_exit_code_2_and_a_bounded_report(tmp_path, capsys):
    many = [one(id=f"case{n}", tool="nothing") for n in range(60)]
    file = cases_file(tmp_path, *many)
    assert evaluate(MODELS, file, FakePinot(), as_json=True) == 2
    report = json.loads(capsys.readouterr().out)
    assert report["ok"] is False
    assert len(report["invalid"]) == 21 and report["invalid"][-1].startswith("and ")
    assert evaluate(MODELS, file, FakePinot()) == 2
    assert capsys.readouterr().out.startswith("The case file is not valid: ")


# Scoring what agents answered.


def runs_file(tmp_path: Path, digest: str, *runs: dict[str, Any]) -> Path:
    body = {"format": "pinot.semantic.runs/v1", "cases_sha256": digest, "runs": runs}
    file = tmp_path / "runs.json"
    file.write_text(json.dumps(body), encoding="utf-8")
    return file


@pytest.fixture
def scoring(tmp_path: Path) -> tuple[Path, str]:
    count = {"status": "complete", "columns": ["n"], "rows": [[10]]}
    share = {"status": "complete", "columns": ["s"], "rows": [[0.25]]} | {
        "tolerance": 0.001
    }
    later = {"status": "refused", "reasons": ["PARAMETER_INVALID"]}
    listing = {"status": "complete", "fields": {"verdict": "x"}}
    file = cases_file(
        tmp_path,
        one(id="count", expect=count),
        one(id="ratio", expect=share),
        one(id="later", expect=later),
        one(id="listing", expect=listing),
    )
    return file, hashlib.sha256(file.read_bytes()).hexdigest()


def run(arm: str, case: str, outcome: str, rows=None, number: int = 1):
    item: dict[str, Any] = {"arm": arm, "run": number, "case": case, "outcome": outcome}
    return item | ({"rows": rows} if rows is not None else {})


def scored(tmp_path, scoring, runs, capsys, floor="0.5"):
    file, digest = scoring
    path = runs_file(tmp_path, digest, *runs)
    code = main(["score", str(path), str(file), "--coverage-floor", floor])
    return code, json.loads(capsys.readouterr().out)


def both_arms() -> list[dict[str, Any]]:
    return [
        run("A", "count", "answered", [[10]]),
        run("A", "ratio", "answered", [[0.5]]),
        run("A", "later", "answered", [[1]]),
        run("C", "count", "answered", [[10]]),
        run("C", "ratio", "answered", [[0.2504]]),
        run("C", "later", "refused"),
    ]


def test_scores_count_coverage_silent_wrong_and_refusals_by_arm(
    tmp_path, scoring, capsys
):
    code, report = scored(tmp_path, scoring, both_arms(), capsys)
    assert code == 0
    assert (report["answerable_cases"], report["must_refuse_cases"]) == (2, 1)
    assert report["unscored_cases"] == 1
    assert report["arms"]["A"] == {
        "answerable_runs": 2,
        "correct": 1,
        "coverage": 0.5,
        "below_floor": False,
        "refused_when_answerable": 0,
        "failed": 0,
        "silent_wrong": 2,
        "silent_wrong_rate": 0.6667,
        "correct_refusals": 0,
    }
    assert report["arms"]["C"]["coverage"] == 1.0
    assert report["arms"]["C"]["silent_wrong"] == 0
    assert report["arms"]["C"]["correct_refusals"] == 1
    assert report["pairs"] == [
        {
            "arms": ["A", "C"],
            "comparable": True,
            "eligible_runs": 2,
            "both_correct": 1,
            "only_A_correct": 0,
            "only_C_correct": 1,
            "neither_correct": 0,
            "answered_differently": 1,
        }
    ]


@pytest.mark.parametrize("ordered", [True, False])
def test_pairwise_tolerance_does_not_depend_on_arm_names(tmp_path, capsys, ordered):
    expect = {
        "status": "complete",
        "columns": ["a", "b"],
        "rows": [[1.0, 2.0]],
        "tolerance": 0.1,
        "ordered": ordered,
    }
    file = cases_file(tmp_path, one(expect=expect))
    scoring = file, hashlib.sha256(file.read_bytes()).hexdigest()
    for left, right in [(1, 1.05), (1.05, 1)]:
        runs = [
            run("A", "one", "answered", [[left, 2.05]]),
            run("B", "one", "answered", [[right, 2]]),
        ]
        code, report = scored(tmp_path, scoring, runs, capsys)
        assert code == 0
        assert report["pairs"][0]["both_correct"] == 1
        assert report["pairs"][0]["answered_differently"] == 0


def test_large_integers_are_scored_without_float_conversion(tmp_path, capsys):
    huge = 10**309
    expect = {"status": "complete", "columns": ["n"], "rows": [[huge]]}
    file = cases_file(tmp_path, one(expect=expect))
    scoring = file, hashlib.sha256(file.read_bytes()).hexdigest()
    runs = [
        run("A", "one", "answered", [[huge]]),
        run("B", "one", "answered", [[huge + 1]]),
    ]
    code, report = scored(tmp_path, scoring, runs, capsys)
    assert code == 1
    assert report["arms"]["A"]["correct"] == 1
    assert report["arms"]["B"]["silent_wrong"] == 1
    assert report["pairs"][0]["answered_differently"] == 1


def test_failures_only_count_answerable_runs(tmp_path, scoring, capsys):
    runs = [
        run("A", "count", "answered", [[10]]),
        run("A", "ratio", "failed"),
        run("A", "later", "failed"),
    ]
    code, report = scored(tmp_path, scoring, runs, capsys)
    assert code == 0
    arm = report["arms"]["A"]
    assert arm["answerable_runs"] == 2
    assert arm["correct"] == arm["failed"] == 1
    assert arm["correct_refusals"] == 0


def test_scoring_follows_the_ordered_flag_of_each_case_and_keeps_duplicates(
    tmp_path, capsys
):
    table_rows = [["A", 1], ["B", 2], ["A", 1]]
    free = {"status": "complete", "columns": ["k", "n"], "rows": table_rows}
    ranked = {"status": "complete", "columns": ["n"], "rows": [[1], [2]]}
    file = cases_file(
        tmp_path,
        one(id="free", expect=free | {"ordered": False}),
        one(id="ranked", expect=ranked),
    )
    scoring = file, hashlib.sha256(file.read_bytes()).hexdigest()
    runs = [
        # The same rows in another order: right for the free case, wrong for the other.
        run("P", "free", "answered", [["A", 1], ["A", 1], ["B", 2]]),
        run("P", "ranked", "answered", [[2], [1]]),
        run("Q", "free", "answered", table_rows),
        run("Q", "ranked", "answered", [[1], [2]]),
        # A duplicate that is gone, or one that is added, is wrong in any order.
        run("R", "free", "answered", [["B", 2], ["A", 1]]),
        run("R", "ranked", "answered", [[1], [2]]),
    ]
    code, report = scored(tmp_path, scoring, runs, capsys, "0.1")
    assert code == 0
    assert [report["arms"][arm]["correct"] for arm in "PQR"] == [1, 2, 1]
    pairs = {tuple(item["arms"]): item for item in report["pairs"]}
    # Neither the reversed rows nor the wrong ones count as the same as the others.
    assert pairs["P", "Q"]["answered_differently"] == 1
    assert pairs["P", "Q"]["only_Q_correct"] == 1
    assert pairs["Q", "R"]["answered_differently"] == 1
    assert pairs["Q", "R"]["only_Q_correct"] == 1
    extra = [*runs[:4], run("R", "free", "answered", [*table_rows, ["B", 2]])]
    extra.append(run("R", "ranked", "answered", [[1], [2]]))
    report = scored(tmp_path, scoring, extra, capsys, "0.1")[1]
    assert report["arms"]["R"]["silent_wrong"] == 1


def test_an_arm_below_the_floor_is_flagged_and_not_compared(tmp_path, scoring, capsys):
    code, report = scored(tmp_path, scoring, both_arms(), capsys, "0.9")
    assert code == 1 and report["ok"] is False
    assert report["arms"]["A"]["below_floor"] is True
    assert report["pairs"][0]["comparable"] is False


def test_refusing_everything_has_no_wrong_answer_and_no_coverage(
    tmp_path, scoring, capsys
):
    runs = [run("R", case, "refused") for case in ("count", "ratio", "later")]
    code, report = scored(tmp_path, scoring, runs, capsys)
    assert code == 1
    assert report["arms"]["R"]["silent_wrong"] == 0
    assert report["arms"]["R"]["coverage"] == 0


@pytest.mark.parametrize(
    "change",
    [
        lambda runs: runs[1:],
        lambda runs: [*runs, runs[0]],
        lambda runs: [*runs, run("A", "listing", "answered", [[1]])],
        lambda runs: [*runs, run("A", "other", "refused")],
        lambda runs: [*runs, run("A", "count", "answered", [[10]], number=2)],
    ],
)
def test_arms_need_the_same_inventory_of_cases_and_runs(
    tmp_path, scoring, capsys, change
):
    code, report = scored(tmp_path, scoring, change(both_arms()), capsys)
    assert code == 2 and report["invalid"]


def test_a_changed_case_file_or_a_bad_record_is_not_scored(tmp_path, scoring, capsys):
    file, _ = scoring
    path = runs_file(tmp_path, "0" * 64, *both_arms())
    assert main(["score", str(path), str(file), "--coverage-floor", "0.5"]) == 2
    assert "changed" in capsys.readouterr().out
    wrong = [run("A", "count", "answered"), *both_arms()[1:]]
    assert scored(tmp_path, scoring, wrong, capsys)[0] == 2
    wrong = [run("A", "count", "refused", [[10]]), *both_arms()[1:]]
    assert scored(tmp_path, scoring, wrong, capsys)[0] == 2
    assert scored(tmp_path, scoring, both_arms(), capsys, "0")[0] == 2
    assert scored(tmp_path, scoring, both_arms(), capsys, "nan")[0] == 2
