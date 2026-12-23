"""Say in one place whether a page of rows is the whole answer to its query."""

from .models import (
    GroupTrimming,
    QueryExecutionLimitName,
    QueryExecutionMetadata,
    QueryExecutionResult,
    QueryVerdict,
)

_CAN_BE_WRONG = "so rows can be missing and totals can be wrong"
# A finished query can still lack these. Pinot answers without a server when no
# segment can match the filters, when the query reads no table, or when SELECT has only
# constants.
_HARMLESS_GAPS = {
    "no_server_execution_attested",
    "column_types_missing",
    "column_type_not_validated",
}
_LIMITS: dict[QueryExecutionLimitName, str] = {
    "numGroupsLimitReached": "its limit on the number of groups",
    "maxRowsInJoinReached": "its row limit for a join",
    "maxRowsInWindowReached": "its row limit for a window function",
    "mseLiteLeafStageLimitReached": "its row limit for reading a table",
    "maxRowsInDistinctReached": "its row limit for DISTINCT",
    "maxRowsWithoutChangeInDistinctReached": "its limit on rows with no new value",
    "maxExecutionTimeInDistinctReached": "its time limit for DISTINCT",
}
# By default a server keeps this many groups, or five times the LIMIT if that is more.
_MANY_GROUPS = (
    "With Pinot's default settings, the single-stage engine can silently drop groups "
    "if GROUP BY produces more than 5,000 groups. Rows can be missing and totals can "
    "be wrong. In that case, set query_options.use_multi_stage_engine to true and "
    "write x * 1.0 / y to keep the fraction when dividing whole numbers. With "
    "the default settings and 5,000 groups or fewer,"
)
# What Pinot can drop without reporting it, and how to find out. What to do if nothing
# was dropped completes the sentence.
_SILENT_LOSS: dict[GroupTrimming | None, tuple[str, str]] = {
    "by_value": ("groups before ORDER BY", _MANY_GROUPS),
    "before_having": ("groups before HAVING", _MANY_GROUPS),
    "before_gapfill": (
        "rows before GAPFILL",
        "End the query that GAPFILL reads with ORDER BY on the time column. Give it, "
        "and every subquery that calls GAPFILL, a LIMIT above its number of rows "
        "(without a LIMIT it gives 10). Compare the totals with the same query without "
        "GAPFILL. If they agree,",
    ),
}


def judge_page(
    execution: QueryExecutionResult, *, offset: int, page_rows: int, max_offset: int
) -> QueryVerdict:
    """Judge one page of a query, and say so when it starts after the last row."""
    verdict = _judge_query(execution, offset + page_rows, max_offset)
    fetched = len(execution.rows)
    if fetched and not page_rows:
        verdict.next_step = (
            f"This page starts after the last row. The query returned {fetched}, so "
            f"call read_query again with an offset below {fetched}. "
            f"{verdict.next_step or ''}"
        ).rstrip()
    return verdict


def _judge_query(
    execution: QueryExecutionResult, next_offset: int, max_offset: int
) -> QueryVerdict:
    """Judge the rows of a query. Wrong rows matter more than missing pages."""
    metadata = execution.metadata
    trimming = execution.group_trimming
    # A single server adds up its own groups before it drops any. LIMIT 0
    # returns no groups, so there are no totals to check.
    several_servers_filled_the_limit = (
        metadata.row_limit_reached
        and bool(execution.rows)
        and metadata.servers_queried != 1
    )
    if execution.offset_ignored and execution.rows:
        return QueryVerdict(
            status="partial",
            reason="OFFSET_IGNORED",
            summary=(
                "Pinot's single-stage engine ignored the OFFSET in this SQL, so these "
                "are the first rows and not the ones after it."
            ),
            next_step=(
                "Remove LIMIT and OFFSET from the SQL and use read_query's own limit "
                "and offset."
            ),
        )
    if metadata.completeness == "partial":
        return _judge_partial(metadata)
    if trimming == "reported":
        return QueryVerdict(
            status="partial",
            reason="GROUP_TRIMMING",
            summary=f"Pinot dropped groups to save memory, {_CAN_BE_WRONG}.",
            next_step=(
                "Filter more or group by fewer values. If the query ran on the "
                "single-stage engine, you can also set "
                "query_options.use_multi_stage_engine to true."
            ),
        )
    if trimming == "unordered" and several_servers_filled_the_limit:
        return QueryVerdict(
            status="partial",
            reason="GROUP_TRIMMING",
            summary=(
                "Without ORDER BY, each server keeps only the first "
                f"{len(execution.rows)} groups it finds, and not always the same ones, "
                f"{_CAN_BE_WRONG}."
            ),
            next_step=(
                "Add ORDER BY on all of the GROUP BY columns and start again at "
                "offset 0."
            ),
        )
    gaps = set(metadata.unknown_reasons)
    if metadata.completeness == "unknown" and (not gaps or gaps - _HARMLESS_GAPS):
        return QueryVerdict()

    verdict = _judge_rest(execution, next_offset, max_offset)
    if trimming not in _SILENT_LOSS or (
        trimming == "by_value" and not several_servers_filled_the_limit
    ):
        return verdict
    loss, advice = _SILENT_LOSS[trimming]
    step = verdict.next_step or ""
    if verdict.status == "complete":
        step = f"nothing is missing. {step}".rstrip()
        verdict = QueryVerdict(
            status="unknown",
            reason="GROUP_TRIMMING",
            summary=(
                f"Pinot finished the query, but it can drop {loss} and does not say "
                "whether it did."
            ),
        )
    verdict.next_step = f"{advice} {step[0].lower()}{step[1:]}"
    return verdict


def _judge_rest(
    execution: QueryExecutionResult, next_offset: int, max_offset: int
) -> QueryVerdict:
    """Judge what follows a page of a query that finished."""
    fetched = len(execution.rows)
    if next_offset < fetched:
        return QueryVerdict(
            status="truncated",
            reason="MORE_ROWS",
            summary="More rows follow this page.",
            next_step=(
                f"Call read_query again with offset {next_offset}. Each page runs the "
                "query again, so ORDER BY has to end in a unique key. If it does not, "
                "add one and start again at offset 0."
                if next_offset <= max_offset
                else f"Filter or aggregate more: offset cannot go past {max_offset}."
            ),
        )
    if execution.metadata.row_limit_reached and not execution.single_row:
        return QueryVerdict(
            status="truncated",
            reason="QUERY_LIMIT_REACHED",
            summary=(
                "The query returned as many rows as its own LIMIT allows "
                f"({fetched}), so more can exist."
            ),
            next_step=(
                "This is the answer if the question asks for the first rows only. If "
                "you need every row, raise or remove the LIMIT."
            ),
        )
    found_nothing = not fetched or (
        execution.single_row
        and execution.metadata.native_stats.get("numDocsScanned") == 0
    )
    return QueryVerdict(
        status="complete",
        reason=None,
        summary="Pinot finished the query and no rows follow this page.",
        next_step=(
            "If you expected data, check the filter values, their time units, and any "
            "OFFSET in the SQL."
            if found_nothing
            else None
        ),
    )


def _judge_partial(metadata: QueryExecutionMetadata) -> QueryVerdict:
    """Name a limit before missing servers, because a retry does not lift a limit."""
    limits = [
        text
        for name, text in _LIMITS.items()
        if metadata.execution_limit_flags.get(name)
    ]
    if limits or metadata.early_termination_reasons:
        raise_limit = metadata.execution_limit_flags.get("numGroupsLimitReached")
        return QueryVerdict(
            status="partial",
            reason="EXECUTION_LIMIT_REACHED",
            summary=(
                f"Pinot reached {' and '.join(limits) or 'an execution limit'}, "
                f"{_CAN_BE_WRONG}."
            ),
            next_step=(
                "Filter more or group by fewer values, or raise "
                "query_options.num_groups_limit."
                if raise_limit
                else "Filter more or aggregate earlier, then run the query again."
            ),
        )
    retry = (
        "Run the query again. If the result is still partial, say so in your answer."
    )
    queried, responded = metadata.servers_queried, metadata.servers_responded
    if queried is not None and responded is not None and responded < queried:
        return QueryVerdict(
            status="partial",
            reason="SERVERS_MISSING",
            summary=f"{responded} of {queried} servers answered, {_CAN_BE_WRONG}.",
            next_step=retry,
        )
    return QueryVerdict(
        status="partial",
        reason="PARTIAL_RESPONSE",
        summary=f"Pinot marked this response as partial, {_CAN_BE_WRONG}.",
        next_step=retry,
    )
