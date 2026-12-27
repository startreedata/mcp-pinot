"""The proof that star-trees serve what is forecast as class A.

The operators of NATIVE are those that Pinot 1.6.1 returned for a synthetic table of two
segments on two servers, with an inverted index on the filtered column. ``rows`` numbers
them as Pinot did, which skips the id of the operator that joins two filters.
"""

from collections.abc import Callable, Sequence
import json
from pathlib import Path
from typing import Any

import pytest
import requests
from scripts import semantic_ops
from semantic_pinot import END, FakePinot, events, events_model, events_table

from mcp_pinot.semantic import cli
from mcp_pinot.semantic.coverage import Plan, read_plan, shortfall
from mcp_pinot.semantic.engine import Answer
from mcp_pinot.semantic.findings import Reason

INVERTED = (
    "FILTER_INVERTED_INDEX(indexLookUp:inverted_index,operator:EQ,"
    "predicate:city = 'city_01')"
)
FULL_SCAN = "FILTER_FULL_SCAN(operator:RANGE,predicate:amount > '0')"
TREE = "FILTER_STARTREE_INDEX"
GROUPS = "GROUP_BY(groupKeys:platform, aggregations:sum(amount), count(*))"
FILTERED = "GROUP_BY_FILTERED(groupKeys:platform, aggregations:sum(amount), count(*))"


def branch(*filters: str, project: str = "PROJECT(amount, platform)") -> list[str]:
    return [project, "DOC_ID_SET", *filters]


# The case, its operators below PLAN_START, and how its segments are read.
NATIVE = {
    "covered": ([GROUPS, *branch(TREE)], "star_tree", "full"),
    "covered_control": ([GROUPS, *branch(INVERTED)], "scan", "scan"),
    "doc_filter": (
        [FILTERED, *branch(INVERTED, FULL_SCAN), *branch(TREE)],
        "mixed",
        "partial",
    ),
    "filter_only_with_groups": (
        [
            "GROUP_BY_FILTERED(groupKeys:platform, aggregations:sum(amount))",
            *branch(INVERTED, FULL_SCAN),
            *branch(TREE, project="PROJECT(platform)"),
        ],
        "mixed",
        "partial",
    ),
    "filter_only_no_groups": (
        ["AGGREGATE_FILTERED", *branch(INVERTED, FULL_SCAN)],
        "scan",
        "scan",
    ),
    "mixed_no_groups": (
        [
            "AGGREGATE_FILTERED",
            *branch(INVERTED, FULL_SCAN),
            *branch(TREE, project="PROJECT(count__*)"),
        ],
        "mixed",
        "partial",
    ),
}


def rows(*plans: tuple[int, list[str]], combine: bool = True) -> list[list[Any]]:
    """Number operators as Pinot does: depth first, each below what reads from it."""
    found: list[list[Any]] = [["BROKER_REDUCE(limit:5)", 1, 0]]
    if combine:
        found.append(["COMBINE_GROUP_BY", 2, 1])
    for count, operators in plans:
        found.append([f"PLAN_START(numSegmentsForThisPlan:{count})", -1, -1])
        above = 2 if combine else 1
        root = own = above + 1
        for place, operator in enumerate(operators):
            if operator.startswith("PROJECT"):
                above = root
            found.append([operator, own, above])
            if not operator.startswith("FILTER_"):
                above = own
            own += 1
            filters = operators[place + 1 : place + 3]
            joined = len(filters) == 2 and all(it[:7] == "FILTER_" for it in filters)
            if operator == "DOC_ID_SET" and joined:
                above, own = own, own + 1
    return found


def explained(found: list[list[Any]], queried: Any = 2, pruned: Any = 0) -> Plan:
    names = ("Operator", "Operator_Id", "Parent_Id")
    answer = Answer("", "x", names, ("STRING", "INT", "INT"), found, None, {})
    statistics = {"numSegmentsQueried": queried, "numSegmentsPrunedByServer": pruned}
    return read_plan(answer, statistics)


@pytest.mark.parametrize("case", NATIVE)
def test_saved_plans_are_read_by_segment_and_subplan(case: str) -> None:
    operators, kind, finding = NATIVE[case]
    plan = explained(rows((2, operators)))
    assert (plan.reason, dict(plan.segments), plan.finding) == (
        None,
        {kind: 2},
        finding,
    )


def test_the_ids_of_a_native_plan_with_a_gap_are_read() -> None:
    found = [
        ["BROKER_REDUCE(sort:[platform ASC],limit:5)", 1, 0],
        ["COMBINE_GROUP_BY", 2, 1],
        ["PLAN_START(numSegmentsForThisPlan:2)", -1, -1],
        [FILTERED, 3, 2],
        ["PROJECT(amount, platform)", 4, 3],
        ["DOC_ID_SET", 5, 4],
        [INVERTED, 7, 6],
        [FULL_SCAN, 8, 6],
        ["PROJECT(count__*, platform)", 9, 3],
        ["DOC_ID_SET", 10, 9],
        [TREE, 11, 10],
    ]
    assert dict(explained(found).segments) == {"mixed": 2}
    assert explained(found[:8]).finding == "scan"


GAP = [
    ["BROKER_REDUCE(limit:5)", 1, 0],
    ["COMBINE_GROUP_BY", 2, 1],
    ["PLAN_START(numSegmentsForThisPlan:2)", -1, -1],
    [FILTERED, 3, 2],
    ["PROJECT(amount, platform)", 4, 3],
    ["DOC_ID_SET", 5, 4],
]


@pytest.mark.parametrize(
    "below",
    [
        # A star-tree or an unknown filter is never taken from a link that is missing.
        [[TREE, 7, 6]],
        [[TREE, 7, 6], [FULL_SCAN, 8, 6]],
        [[INVERTED, 7, 6], ["FILTER_SOMETHING_NEW", 8, 6]],
        # Only the known shape of the gap is accepted.
        [[INVERTED, 7, 6]],
        [[INVERTED, 7, 6], [FULL_SCAN, 8, 6], [FULL_SCAN, 9, 6]],
        [[INVERTED, 8, 6], [FULL_SCAN, 9, 6]],
        [[INVERTED, 8, 7], [FULL_SCAN, 9, 7]],
        [[INVERTED, 7, 6], [FULL_SCAN, 8, 6], [TREE, 9, 7]],
        [[INVERTED, 7, 6], [FULL_SCAN, 8, 6], [TREE, 9, 5]],
        [[INVERTED, 7, 6], [FULL_SCAN, 8, 6], ["FILTER_AND", 6, 5]],
    ],
)
def test_other_gaps_in_the_ids_are_no_proof(below: list[list[Any]]) -> None:
    assert explained([*GAP, *below]).reason == "PLAN_UNREADABLE"


COVERED = [GROUPS, *branch(TREE)]
SCANNED = [GROUPS, *branch(INVERTED)]
EMPTY = [GROUPS, *branch("FILTER_EMPTY")]


@pytest.mark.parametrize(
    ("plans", "finding"),
    [
        # A branch or a segment without rows counts for neither side.
        ([(1, COVERED), (1, EMPTY)], "full"),
        ([(2, [FILTERED, *branch("FILTER_EMPTY"), *branch(TREE)])], "full"),
        ([(2, EMPTY)], "nothing_read"),
        # One segment that scans is enough, such as one at the edge of the window.
        ([(1, COVERED), (1, SCANNED)], "partial"),
        ([(1, COVERED), (1, ["AGGREGATE_NO_SCAN"])], "partial"),
        ([(2, ["AGGREGATE_NO_SCAN"])], "no_scan"),
        # An operator that isn't known is no proof, next to a star-tree or not.
        ([(2, ["DISTINCT(keyColumns:city)", *branch(TREE)])], "unreadable"),
        ([(1, COVERED), (1, [GROUPS, "SOMETHING_NEW", TREE])], "unreadable"),
        # Neither is a word in a predicate.
        ([(2, [GROUPS, *branch(f"FILTER_FULL_SCAN(predicate:c = '{TREE}')")])], "scan"),
    ],
)
def test_only_segments_that_read_nothing_else_are_covered(
    plans: list[tuple[int, list[str]]], finding: str
) -> None:
    assert explained(rows(*plans)).finding == finding


@pytest.mark.parametrize(
    "filters",
    [
        [[TREE, 6, 5], [FULL_SCAN, 7, 5]],
        [["FILTER_AND", 6, 5], [TREE, 7, 6], [FULL_SCAN, 8, 6]],
        [["FILTER_SOMETHING_NEW", 6, 5]],
        [["FILTER_NOT", 6, 5], ["FILTER_SOMETHING_NEW", 7, 6]],
        [[INVERTED, 6, 5], [TREE, 7, 6]],
    ],
)
def test_unproven_filters_are_no_control(filters: list[list[Any]]) -> None:
    plan = explained(rows((2, COVERED)))
    control = explained([*GAP, *filters])
    assert shortfall(plan, control, ()) == "control_unreadable"


@pytest.mark.parametrize(
    "operators",
    [
        ["AGGREGATE_NO_SCAN", TREE],
        ["FAST_FILTERED_COUNT", TREE],
        ["FAST_FILTERED_COUNT", "FILTER_SOMETHING_NEW"],
        ["FAST_FILTERED_COUNT"],
    ],
)
def test_shortcuts_have_to_account_for_their_filters(operators: list[str]) -> None:
    assert explained(rows((2, operators))).finding == "unreadable"


def test_known_controls_with_filters_still_count() -> None:
    nested = [["FILTER_AND", 6, 5], [INVERTED, 7, 6], [FULL_SCAN, 8, 6]]
    assert explained([*GAP, *nested]).finding == "scan"
    fast = ["FAST_FILTERED_COUNT", "FILTER_SORTED_INDEX"]
    assert explained(rows((2, fast))).finding == "no_scan"
    empty = ["FAST_FILTERED_COUNT", "FILTER_EMPTY"]
    assert explained(rows((2, empty))).finding == "nothing_read"


def test_pruned_segments_have_to_add_up() -> None:
    assert explained(rows((2, COVERED)), queried=5, pruned=3).finding == "full"
    gone = rows((2, ["ALL_SEGMENTS_PRUNED_ON_SERVER"]), combine=False)
    gone[-1][1:] = [2, 1]
    assert explained(gone, pruned=2).finding == "nothing_read"
    both = rows((1, COVERED), (2, ["ALL_SEGMENTS_PRUNED_ON_SERVER"]))
    assert explained(both, queried=4, pruned=3).finding == "full"
    for queried, pruned in [(3, 0), (1, 0), (2, 1), (None, 0), (2, None)]:
        plan = explained(rows((2, COVERED)), queried, pruned)
        assert plan.finding == "unreadable", (queried, pruned)
        assert not plan.segments


@pytest.mark.parametrize(
    "found",
    [
        [],
        rows((2, COVERED))[:2],
        # Without the ids, nobody can tell which branch an operator belongs to.
        [row[:1] for row in rows((2, COVERED))],
        [*rows((2, COVERED))[:-1], [TREE, 6, 99]],
        [*rows((2, COVERED)), [TREE, 6, 5]],
        [["PLAN_START(numSegmentsForThisPlan:0)", -1, -1]],
        rows((2, COVERED), (0, SCANNED)),
        [["BROKER_EVALUATE", 0, -1]],
    ],
)
def test_a_plan_with_another_form_is_no_proof(found: list[list[Any]]) -> None:
    assert explained(found).reason == "PLAN_UNREADABLE"


def test_a_partial_explain_is_no_proof() -> None:
    reason = Reason("SERVERS_MISSING", "Only 1 of 2 servers answered.")
    plan = read_plan(Answer("", "x", (), (), (), reason, {}), {})
    assert (plan.reason, plan.finding) == ("SERVERS_MISSING", "unreadable")


def test_the_control_and_the_answers_have_to_be_about_the_same_segments() -> None:
    plan, control = explained(rows((2, COVERED))), explained(rows((2, SCANNED)))
    fine = {"numSegmentsQueried": 2, "numDocsScanned": 6}
    assert shortfall(plan, control, [fine, fine]) is None
    assert shortfall(plan, plan, [fine]) == "control_reads_star_tree"
    assert shortfall(plan, Plan("TIMEOUT"), [fine]) == "control_unreadable"
    changed = fine | {"numSegmentsQueried": 3}
    assert shortfall(plan, control, [fine, changed]) == "segments_changed"
    assert shortfall(plan, control, [{"numDocsScanned": 6}]) == "segments_changed"
    for wrong in (2.0, "2", None):
        changed = fine | {"numSegmentsQueried": wrong}
        assert shortfall(plan, control, [fine, changed]) == "segments_changed"
    for wrong in (0, -1, "0", True, None):
        nothing = fine | {"numDocsScanned": wrong}
        assert shortfall(plan, control, [fine, nothing]) == "no_rows_read"
    empty = explained(rows((2, EMPTY)))
    assert shortfall(plan, empty, [fine]) == "control_reads_nothing"


# The command, and the distributed check.

type Explain = Callable[[str, bool], list[str]]


class Cluster(FakePinot):
    """A stand-in with star-trees, whose plans ``explain`` chooses."""

    explain: Explain
    # Added to the numbers of an answer without star-trees.
    off_by = 0
    fail_control: Exception | None = None

    def run_generated_query(
        self, sql: str, *, options: Sequence[str], **more: Any
    ) -> Any:
        tree = "useStarTree=false" not in options
        if not tree and self.fail_control and not sql.startswith("EXPLAIN"):
            raise self.fail_control

        def tamper(said: str, payload: dict[str, Any]) -> None:
            payload |= {"numSegmentsQueried": 2, "numSegmentsPrunedByServer": 0}
            if said.startswith("EXPLAIN"):
                # Without this option, Pinot shows only one of its plans.
                if "explainPlanVerbose=true" in options:
                    found = rows((2, self.explain(said, tree)))
                    payload["resultTable"]["rows"] = found
            elif not tree:
                payload["resultTable"]["rows"][0][-1] += self.off_by

        self.tamper = tamper
        return super().run_generated_query(sql, options=options, **more)

    @property
    def controls(self) -> list[str]:
        return [
            query.sql
            for query in self.queries
            if "useStarTree=false" in query.options
            and not query.sql.startswith("EXPLAIN")
        ]


def covered(_: str, tree: bool) -> list[str]:
    return COVERED if tree else SCANNED


@pytest.fixture
def cluster() -> Cluster:
    tree = {
        "dimensionsSplitOrder": ["is_bot", "ts", "platform", "country"],
        "functionColumnPairs": ["COUNT__*", "SUM__amount"],
    }
    config = {"nullHandlingEnabled": False, "starTreeIndexConfigs": [tree]}
    pinot = Cluster()
    pinot.add(events_table(tableIndexConfig=config), events())
    pinot.explain = covered
    return pinot


@pytest.fixture
def models(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr("time.time_ns", lambda: END * 1_000_000)
    keep = {"event_count", "revenue", "best_score"}
    model = events_model()
    model["metrics"] = [item for item in model["metrics"] if item["id"] in keep]
    used = {"all_events", "amounts", "best"}
    model["measures"] = [item for item in model["measures"] if item["id"] in used]
    folder = tmp_path / "models"
    folder.mkdir()
    (folder / "events.json").write_text(json.dumps(model), encoding="utf-8")
    return folder


WINDOW = ("--start", "2026-11-01", "--end", "2026-11-03")


def validate(
    capsys: pytest.CaptureFixture[str], pinot: FakePinot, *words: object
) -> tuple[int, str]:
    code = cli.main(["validate", *map(str, words)], pinot)
    said = capsys.readouterr()
    return code, said.out + said.err


def test_validate_proves_every_metric_of_class_a(capsys, cluster, models):
    code, out = validate(capsys, cluster, models, "--star-tree", *WINDOW)
    assert code == 0, out
    for metric in ("event_count", "revenue"):
        assert f"star-tree: metrics[{metric}]: all 2 segments" in out
    # What no tree holds is not claimed, and costs no control.
    assert "star-tree: metrics[best_score]: not claimed (class C)" in out
    assert len(cluster.controls) == 2
    # Both of them are bounded by the window.
    assert all('"ts" >= ' in sql and '"ts" < ' in sql for sql in cluster.controls)


def test_validate_without_a_window_takes_one_short_range(capsys, cluster, models):
    code, out = validate(capsys, cluster, models, "--star-tree")
    assert code == 0, out
    assert len(cluster.controls) == 2
    assert all('"ts" >= ' in sql and '"ts" < ' in sql for sql in cluster.controls)


@pytest.mark.parametrize("name", ["doc_filter", "filter_only_no_groups"])
def test_validate_fails_and_runs_no_control_without_full_coverage(
    capsys, cluster, models, name
):
    cluster.explain = lambda _, tree: NATIVE[name][0] if tree else SCANNED
    code, out = validate(capsys, cluster, models, "--star-tree", *WINDOW)
    assert code == 1
    assert "error: metrics[revenue]: star-tree coverage isn't proven" in out
    assert "no metric has a proven star-tree" in out
    assert not cluster.controls


def test_an_unknown_control_filter_prevents_proof(capsys, cluster, models):
    cluster.explain = lambda _, tree: (
        COVERED if tree else [GROUPS, *branch("FILTER_SOMETHING_NEW")]
    )
    code, out = validate(capsys, cluster, models, "--star-tree", *WINDOW)
    assert code == 1
    assert "the plan without star-trees can't be read" in out
    assert not cluster.controls


def test_validate_fails_if_the_rows_differ(capsys, cluster, models):
    cluster.off_by = 1
    code, out = validate(capsys, cluster, models, "--star-tree", *WINDOW)
    assert code == 1
    assert "the rows without star-trees are different" in out


def test_validate_fails_if_the_control_does_not_answer(capsys, cluster, models):
    cluster.fail_control = requests.ReadTimeout("http://broker.example.test:8099")
    code, out = validate(capsys, cluster, models, "--star-tree", *WINDOW)
    assert code == 1
    assert "Pinot can't be asked (ReadTimeout)" in out
    assert "broker.example.test" not in out


def test_a_count_that_needs_no_tree_is_proven_by_groups(capsys, cluster, models):
    def explain(sql: str, tree: bool) -> list[str]:
        if "GROUP BY" in sql or "SUM(" in sql:
            return covered(sql, tree)
        return ["FAST_FILTERED_COUNT", INVERTED]

    cluster.explain = explain
    code, out = validate(capsys, cluster, models, "--star-tree", *WINDOW)
    assert code == 0, out
    [count] = [line for line in out.splitlines() if "metrics[event_count]" in line]
    assert count.endswith("grouped by platform")
    # If Pinot never reads a tree for it, it stays without a proof.
    cluster.explain = lambda _, tree: ["AGGREGATE_NO_SCAN"]
    code, out = validate(capsys, cluster, models, "--star-tree", *WINDOW)
    assert code == 1
    assert "from metadata or an index" in out


def test_a_dataset_without_a_time_is_never_scanned_for_a_proof(
    capsys, cluster, tmp_path, models
):
    model = json.loads((models / "events.json").read_text(encoding="utf-8"))
    del model["dataset"]["time"]
    (models / "events.json").write_text(json.dumps(model), encoding="utf-8")
    code, out = validate(capsys, cluster, models, "--star-tree")
    assert code == 1
    assert "no time column, so the control would scan all of it" in out
    assert not cluster.controls


@pytest.mark.parametrize(
    ("words", "said"),
    [
        (("--start", "2026-11-01"), "go with --star-tree"),
        (("--star-tree", "--start", "2026-11-01"), "go together"),
        (("--star-tree", "--offline"), "doesn't go with --offline"),
    ],
)
def test_validate_refuses_options_that_do_not_fit(capsys, cluster, models, words, said):
    code, out = validate(capsys, cluster, models, *words)
    assert code == 1
    assert said in out
    assert not cluster.queries


def compared(cluster: Cluster, models: Path, metric: str = "revenue") -> dict[str, Any]:
    case = {
        "id": "case",
        "request": {
            "dataset": "events",
            "metrics": [metric],
            "dimensions": ["platform"],
            "time": {"start": "2026-11-01", "end": "2026-11-03"},
        },
    }
    return semantic_ops.distributed(
        models, {"cases": [case]}, cluster, runs=2, now=lambda: END
    )


def test_distributed_needs_full_coverage_for_class_a(cluster, models):
    report = compared(cluster, models)
    [case] = report["cases"]
    assert (report["exit_code"], case["status"]) == (semantic_ops.PASSED, "match")
    coverage = case["evidence"]["star_tree"]["coverage"]
    assert coverage["proven"] is True
    assert coverage["segments"] == {"star_tree": 2}

    # Before, any star-tree operator in the plan was enough.
    cluster.explain = lambda _, tree: NATIVE["doc_filter"][0] if tree else SCANNED
    report = compared(cluster, models)
    [case] = report["cases"]
    assert report["exit_code"] == semantic_ops.INCONCLUSIVE
    assert case["status"] == "not_covered"
    tree = case["evidence"]["star_tree"]
    assert tree["finding"] == "plan_shows_star_tree"
    assert tree["coverage"]["lacks"] == "partial"
    assert "full coverage not proven (partial)" in "\n".join(
        semantic_ops._lines(report)
    )


def test_distributed_still_compares_what_is_not_class_a(cluster, models):
    cluster.explain = lambda _, tree: SCANNED
    report = compared(cluster, models, "best_score")
    [case] = report["cases"]
    assert (report["exit_code"], case["status"]) == (semantic_ops.PASSED, "match")
    coverage = case["evidence"]["star_tree"]["coverage"]
    assert (coverage["predicted_class"], coverage["proven"]) == ("C", False)
