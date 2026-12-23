"""The verdict tells a caller whether a page of rows is the whole answer."""

from typing import Any, get_args

import pytest

from mcp_pinot.models import (
    GroupTrimming,
    QueryExecutionLimitName,
    QueryExecutionMetadata,
    QueryExecutionResult,
    QueryResult,
    QueryVerdict,
)
from mcp_pinot.verdict import _LIMITS, judge_page


def judge(
    rows: int = 3,
    *,
    page_rows: int | None = None,
    offset: int = 0,
    single_row: bool = False,
    offset_ignored: bool = False,
    group_trimming: GroupTrimming | None = None,
    **metadata: Any,
) -> QueryVerdict:
    return judge_page(
        QueryExecutionResult(
            columns=["n"],
            rows=[{"n": n} for n in range(rows)],
            metadata=QueryExecutionMetadata(
                **{
                    "completeness": "complete",
                    "servers_queried": 2,
                    "servers_responded": 2,
                }
                | metadata
            ),
            single_row=single_row,
            offset_ignored=offset_ignored,
            group_trimming=group_trimming,
        ),
        offset=offset,
        page_rows=rows if page_rows is None else page_rows,
        max_offset=10_000,
    )


def test_finished_query_is_complete():
    verdict = judge()

    assert (verdict.status, verdict.reason) == ("complete", None)
    assert verdict.next_step is None


NO_SERVER = {
    "completeness": "unknown",
    "servers_queried": 0,
    "servers_responded": 0,
    "unknown_reasons": ["no_server_execution_attested"],
}


@pytest.mark.parametrize(
    ("rows", "arguments"),
    [
        (0, {}),
        (0, NO_SERVER),
        # A count of zero, because no segment or no row matches the filter.
        (1, NO_SERVER | {"single_row": True, "native_stats": {"numDocsScanned": 0}}),
        (1, {"single_row": True, "native_stats": {"numDocsScanned": 0}}),
    ],
)
def test_complete_answer_without_data_suggests_checking_the_filters(rows, arguments):
    verdict = judge(rows, **arguments)

    assert (verdict.status, verdict.reason) == ("complete", None)
    assert "filter values" in verdict.next_step


def test_aggregation_over_some_rows_gives_no_hint_about_the_filters():
    verdict = judge(1, single_row=True, native_stats={"numDocsScanned": 5})

    assert (verdict.status, verdict.next_step) == ("complete", None)


@pytest.mark.parametrize(
    "arguments",
    [
        {},
        {"row_limit_reached": True},
        {"group_trimming": "before_having"},
        {"group_trimming": "unordered", "row_limit_reached": True},
        {"completeness": "partial", "servers_responded": 1},
    ],
)
def test_page_after_the_last_row_names_the_rows_and_judges_the_query(arguments):
    last_page = judge(3, page_rows=1, offset=2, **arguments)

    verdict = judge(3, page_rows=0, offset=5, **arguments)

    assert (verdict.status, verdict.reason) == (last_page.status, last_page.reason)
    assert "The query returned 3" in verdict.next_step
    assert "offset below 3" in verdict.next_step
    assert verdict.next_step.endswith(last_page.next_step or "offset below 3.")


def test_no_rows_at_a_later_offset_are_an_empty_answer():
    verdict = judge(0, offset=5)

    assert (verdict.status, verdict.reason) == ("complete", None)
    assert "filter values" in verdict.next_step


def test_query_that_reads_no_table_is_complete():
    verdict = judge(1, **NO_SERVER)

    assert (verdict.status, verdict.reason) == ("complete", None)
    assert verdict.next_step is None


def test_rows_after_the_page_name_the_next_offset():
    verdict = judge(5, page_rows=2, offset=2, row_limit_reached=True)

    assert (verdict.status, verdict.reason) == ("truncated", "MORE_ROWS")
    assert "offset 4" in verdict.next_step
    assert "unique key" in verdict.next_step


def test_rows_past_the_last_offset_ask_for_a_narrower_query():
    verdict = judge(10_501, page_rows=500, offset=10_000)

    assert (verdict.status, verdict.reason) == ("truncated", "MORE_ROWS")
    assert "cannot go past 10000" in verdict.next_step


def test_last_page_of_a_query_that_filled_its_own_limit():
    verdict = judge(3, page_rows=1, offset=2, row_limit_reached=True)

    assert (verdict.status, verdict.reason) == ("truncated", "QUERY_LIMIT_REACHED")
    assert "(3)" in verdict.summary


def test_single_row_query_does_not_look_truncated_by_limit_1():
    verdict = judge(1, row_limit_reached=True, single_row=True)

    assert (verdict.status, verdict.reason) == ("complete", None)


def test_grouped_limit_zero_does_not_imply_that_servers_kept_different_groups():
    verdict = judge(0, group_trimming="unordered", row_limit_reached=True)

    assert (verdict.status, verdict.reason) == ("truncated", "QUERY_LIMIT_REACHED")


@pytest.mark.parametrize(
    ("metadata", "reason", "summary", "next_step"),
    [
        (
            {"execution_limit_flags": {"numGroupsLimitReached": True}},
            "EXECUTION_LIMIT_REACHED",
            "number of groups",
            "num_groups_limit",
        ),
        (
            {
                "execution_limit_flags": {
                    "numGroupsLimitReached": False,
                    "maxRowsInJoinReached": True,
                }
            },
            "EXECUTION_LIMIT_REACHED",
            "row limit for a join",
            "Filter more",
        ),
        (
            {"early_termination_reasons": ["DISTINCT_MAX_ROWS"]},
            "EXECUTION_LIMIT_REACHED",
            "an execution limit",
            "Filter more",
        ),
        (
            {"servers_responded": 1},
            "SERVERS_MISSING",
            "1 of 2 servers",
            "Run the query again",
        ),
        (
            {"partial_result": True},
            "PARTIAL_RESPONSE",
            "partial",
            "Run the query again",
        ),
    ],
)
def test_partial_execution_wins_over_paging(metadata, reason, summary, next_step):
    verdict = judge(5, page_rows=2, completeness="partial", **metadata)

    assert (verdict.status, verdict.reason) == ("partial", reason)
    assert summary in verdict.summary
    assert "totals can be wrong" in verdict.summary
    assert next_step in verdict.next_step


@pytest.mark.parametrize(
    "arguments",
    [
        {},
        {"page_rows": 2},
        {"row_limit_reached": True, "group_trimming": "unordered"},
        {"completeness": "partial", "servers_responded": 1},
    ],
)
def test_rows_from_the_wrong_offset_win_over_everything_else(arguments):
    verdict = judge(5, offset_ignored=True, **arguments)

    assert (verdict.status, verdict.reason) == ("partial", "OFFSET_IGNORED")
    assert "read_query's own limit and offset" in verdict.next_step


def test_without_rows_there_was_nothing_to_skip():
    assert judge(0, offset_ignored=True) == judge(0)


def test_every_limit_has_a_name():
    assert set(_LIMITS) == set(get_args(QueryExecutionLimitName))


def test_limit_is_named_before_missing_servers():
    verdict = judge(
        completeness="partial",
        servers_responded=1,
        execution_limit_flags={"numGroupsLimitReached": True},
    )

    assert verdict.reason == "EXECUTION_LIMIT_REACHED"


@pytest.mark.parametrize(
    "unknown_reasons",
    [
        [],
        ["result_table_missing"],
        ["no_server_execution_attested", "exceptions_metadata_missing"],
    ],
)
def test_missing_evidence_is_never_complete(unknown_reasons):
    verdict = judge(completeness="unknown", unknown_reasons=unknown_reasons)

    assert (verdict.status, verdict.reason) == ("unknown", "EVIDENCE_MISSING")
    assert "unknown_reasons" in verdict.next_step


MULTI_STAGE = "query_options.use_multi_stage_engine"


@pytest.mark.parametrize("trimming", ["reported", "unordered"])
def test_dropped_groups_make_the_answer_partial(trimming):
    verdict = judge(5, page_rows=2, group_trimming=trimming, row_limit_reached=True)

    assert (verdict.status, verdict.reason) == ("partial", "GROUP_TRIMMING")
    assert "totals can be wrong" in verdict.summary


def test_groups_without_order_say_how_to_order_them():
    verdict = judge(5, group_trimming="unordered", row_limit_reached=True)

    assert "first 5 groups" in verdict.summary
    assert "ORDER BY on all of the GROUP BY columns" in verdict.next_step


@pytest.mark.parametrize("trimming", ["unordered", "by_value"])
@pytest.mark.parametrize(
    "metadata",
    [
        # Nothing was dropped: there were fewer groups than the LIMIT.
        {"row_limit_reached": False},
        # A single server adds up all of its groups first.
        {"row_limit_reached": True, "servers_queried": 1, "servers_responded": 1},
    ],
)
def test_groups_that_cannot_have_been_dropped_are_no_reason(trimming, metadata):
    verdict = judge(5, group_trimming=trimming, **metadata)

    assert verdict == judge(5, **metadata)


def test_an_unknown_number_of_servers_counts_as_several():
    verdict = judge(
        group_trimming="unordered", row_limit_reached=True, servers_queried=None
    )

    assert verdict.reason == "GROUP_TRIMMING"


def test_groups_ordered_by_a_total_warn_about_many_groups():
    verdict = judge(5, page_rows=2, group_trimming="by_value", row_limit_reached=True)

    assert (verdict.status, verdict.reason) == ("truncated", "MORE_ROWS")
    assert "more than 5,000 groups" in verdict.next_step
    assert "totals can be wrong" in verdict.next_step
    assert MULTI_STAGE in verdict.next_step
    assert "or fewer, call read_query again with offset 2." in verdict.next_step


def test_a_list_of_the_largest_groups_is_the_answer_unless_groups_were_dropped():
    verdict = judge(5, group_trimming="by_value", row_limit_reached=True)

    assert (verdict.status, verdict.reason) == ("truncated", "QUERY_LIMIT_REACHED")
    assert "totals can be wrong" in verdict.next_step
    assert "or fewer, this is the answer if" in verdict.next_step


SILENT_LOSS = [
    ("before_having", "groups before HAVING", MULTI_STAGE),
    ("before_gapfill", "rows before GAPFILL", "ORDER BY on the time column"),
]


@pytest.mark.parametrize("rows", [0, 3])
@pytest.mark.parametrize(("trimming", "loss", "advice"), SILENT_LOSS)
def test_rows_that_can_be_lost_silently_are_never_complete(
    rows, trimming, loss, advice
):
    verdict = judge(rows, group_trimming=trimming, servers_queried=1)

    assert (verdict.status, verdict.reason) == ("unknown", "GROUP_TRIMMING")
    assert loss in verdict.summary
    assert advice in verdict.next_step
    assert ", this is the whole answer." in verdict.next_step
    assert ("filter values" in verdict.next_step) == (rows == 0)


@pytest.mark.parametrize(("trimming", "loss", "advice"), SILENT_LOSS)
def test_rows_that_can_be_lost_silently_still_name_the_next_page(
    trimming, loss, advice
):
    verdict = judge(5, page_rows=2, group_trimming=trimming)

    assert (verdict.status, verdict.reason) == ("truncated", "MORE_ROWS")
    assert "offset 2" in verdict.next_step
    assert advice in verdict.next_step


def test_missing_servers_matter_more_than_dropped_groups():
    verdict = judge(
        completeness="partial",
        servers_responded=1,
        group_trimming="unordered",
        row_limit_reached=True,
    )

    assert verdict.reason == "SERVERS_MISSING"


def test_unvalidated_column_type_does_not_hide_a_finished_query():
    verdict = judge(
        completeness="unknown", unknown_reasons=["column_type_not_validated"]
    )

    assert verdict.status == "complete"


def test_result_built_without_a_verdict_claims_nothing():
    result = QueryResult(
        rows=[], row_count=0, total_rows=0, offset=0, has_more=False
    ).model_dump()

    assert next(iter(result)) == "verdict"
    assert result["verdict"]["status"] == "unknown"
