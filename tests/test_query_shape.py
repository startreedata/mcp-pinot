"""What the shape of a query says about its answer."""

import pytest

from mcp_pinot.query_shape import (
    group_trimming,
    ignores_offset,
    mixes_up_groups,
    needs_multi_stage,
    returns_one_row,
)
from mcp_pinot.sql_text import bound_rows, read_statement


def parsed(query: str):
    return bound_rows(read_statement(query), 100).select


@pytest.mark.parametrize(
    ("query", "one_row"),
    [
        ("SELECT COUNT(*) FROM t", True),
        ("SELECT SUM(a) / COUNT(*) AS mean FROM t WHERE b = 1", True),
        ("SELECT ROUND_DECIMAL(AVG(a), 2) FROM t", True),
        ("SELECT CASE WHEN MIN(a) > 1 THEN 'x' END FROM t", True),
        ("SELECT DISTINCTCOUNTHLL(a) FROM t", True),
        ("SELECT distinct_count(a) FROM t", True),
        ("SELECT PERCENTILETDIGEST(a, 95) FROM t", True),
        ("SELECT COUNT(*) FILTER (WHERE a > 1) FROM t", True),
        ("SELECT LAST_WITH_TIME(a, ts, 'STRING') FROM t", True),
        ("SELECT a, COUNT(*) FROM t GROUP BY a", False),
        ("SELECT COUNT(*) OVER () FROM t", False),
        ("SELECT (SELECT MAX(a) FROM t) FROM t", False),
        ("SELECT a FROM (SELECT COUNT(*) AS a FROM t) x", False),
        ("SELECT a FROM t WHERE a > (SELECT MIN(a) FROM t)", False),
        ("SELECT DISTINCT a FROM t", False),
        ("SELECT UPPER(a), MINUTE(ts), MINUS(a, b) FROM t", False),
        ("SELECT count FROM t", False),
    ],
)
def test_aggregation_without_group_by_has_one_row(query, one_row):
    assert returns_one_row(parsed(query)) is one_row


@pytest.mark.parametrize(
    "query",
    [
        "SELECT COUNT(a), SUM_PRECISION(a), MIN(a), MAX_STRING(a), AVG(a), MODE(a)",
        "SELECT FIRST_WITH_TIME(a, ts, 'LONG'), LAST_WITH_TIME(a, ts, 'LONG')",
        "SELECT DISTINCT_COUNT_HLL(a), SEGMENT_PARTITIONED_DISTINCT_COUNT(a)",
        "SELECT PERCENTILE_KLL(a, 99), HISTOGRAM(a, 0, 100, 10), ANY_VALUE(a)",
        "SELECT STDDEV_SAMP(a), VARIANCE(a), COVAR_POP(a, b), FOURTH_MOMENT(a)",
        "SELECT SKEWNESS(a), KURTOSIS(a), BOOL_AND(a), BOOL_OR(a)",
        "SELECT ARRAY_AGG(a, 'LONG'), LISTAGG(a, ','), ID_SET(a), ST_UNION(a)",
        "SELECT EXPR_MIN(a, b), EXPR_MAX(a, b), FREQUENT_LONGS_SKETCH(a)",
        "SELECT FUNNEL_COUNT(STEPS(a = 1), CORRELATE_BY(b)), TIME_SERIES_AGGREGATE(a)",
    ],
)
def test_every_kind_of_aggregation_is_known(query):
    for aggregation in parsed(query).expressions:
        assert returns_one_row(parsed(f"SELECT {aggregation.sql()}")), aggregation


@pytest.mark.parametrize(
    ("query", "ignored"),
    [
        ("SELECT a FROM t LIMIT 5 OFFSET 5", True),
        ("SELECT a FROM t ORDER BY a LIMIT 5 OFFSET 5", False),
        ("SELECT a FROM t ORDER BY a LIMIT 5, 5", False),
        ("SELECT a FROM t LIMIT 5, 5", True),
        ("SELECT a, COUNT(*) FROM t GROUP BY a ORDER BY a LIMIT 5 OFFSET 5", True),
        ("SELECT DISTINCT a FROM t ORDER BY a LIMIT 5 OFFSET 5", True),
        ("SELECT COUNT(*) FROM t ORDER BY COUNT(*) LIMIT 1 OFFSET 1", True),
        # There is nothing to skip here.
        ("SELECT a FROM t LIMIT 5 OFFSET 0", False),
        ("SELECT a FROM t LIMIT 0, 5", False),
        ("SELECT a FROM t", False),
    ],
)
def test_offset_that_the_single_stage_engine_ignores_is_found(query, ignored):
    assert ignores_offset(parsed(query)) is ignored


@pytest.mark.parametrize(
    ("query", "mixed_up"),
    [
        ("SELECT COUNT(*) FROM t", False),
        ("SELECT a, b, COUNT(*) FROM t GROUP BY a, b ORDER BY a, b", False),
        ("SELECT a, UPPER(b), COUNT(*) FROM t GROUP BY a, UPPER(b)", False),
        ("SELECT COUNT(*) FROM t GROUP BY MONTH(a), DAY(a)", True),
        ("SELECT MONTH(a) AS m, DAY(a), COUNT(*) FROM t GROUP BY m, 2, b", True),
        ("SELECT MONTH(a) AS m, DAY(a), COUNT(*) FROM t GROUP BY (m), ((2))", True),
        (
            "SELECT GAPFILL(d, 'x'), h, n FROM (SELECT DAY(a) AS d, HOUR(a) AS h, "
            "COUNT(*) AS n FROM t GROUP BY d, h ORDER BY d, h LIMIT 9)",
            True,
        ),
    ],
)
def test_groups_can_be_mixed_up_when_two_keys_are_expressions(query, mixed_up):
    assert mixes_up_groups(parsed(query)) is mixed_up


@pytest.mark.parametrize(
    ("query", "needed"),
    [
        ("SELECT a, SUM(b) FROM t GROUP BY a", False),
        # Only GAPFILL makes the single-stage engine read a subquery.
        ("SELECT GAP_FILL(a, 'x') FROM (SELECT a FROM t LIMIT 9)", False),
        ("SELECT a FROM (SELECT a FROM t)", True),
        ("SELECT a FROM t WHERE a IN (SELECT a FROM u)", True),
        ("SELECT t.a FROM t JOIN u ON t.a = u.a", True),
        ("SELECT t.a FROM t, u WHERE t.a = u.a", True),
        ("SELECT a, b FROM t CROSS APPLY u", True),
        ("WITH c AS (SELECT a FROM t) SELECT a FROM c", True),
        ("SELECT a, RANK() OVER (ORDER BY a) FROM t", True),
        ("SELECT a FROM t ORDER BY SUM(b) OVER (PARTITION BY a) DESC", True),
    ],
)
def test_query_for_the_multi_stage_engine_is_found(query, needed):
    assert needs_multi_stage(parsed(query)) is needed


@pytest.mark.parametrize(
    ("query", "trimming"),
    [
        ("SELECT a FROM t ORDER BY a", None),
        ("SELECT COUNT(*) FROM t", None),
        ("SELECT a, COUNT(*) FROM t GROUP BY a", "unordered"),
        # Without a total there is nothing that a dropped group could change.
        ("SELECT a FROM t GROUP BY a", None),
        ("SELECT a FROM t GROUP BY a ORDER BY SUM(b)", "by_value"),
        # Every server keeps the first groups when the keys alone decide the order.
        ("SELECT a, COUNT(*) FROM t GROUP BY a ORDER BY a", None),
        ("SELECT a, COUNT(*) FROM t GROUP BY a ORDER BY a DESC, COUNT(*)", None),
        ("SELECT a, b, COUNT(*) FROM t GROUP BY a, b ORDER BY b, a", None),
        ("SELECT a, b, COUNT(*) FROM t GROUP BY a, b ORDER BY b", "by_value"),
        ("SELECT a, COUNT(*) FROM t GROUP BY a ORDER BY COUNT(*) DESC", "by_value"),
        ("SELECT a, COUNT(*) AS n FROM t GROUP BY a ORDER BY n DESC, a", "by_value"),
        ("SELECT a, COUNT(*) FROM t GROUP BY a ORDER BY 2 DESC", "by_value"),
        ("SELECT a AS x, COUNT(*) FROM t GROUP BY 1 ORDER BY x", None),
        ("SELECT UPPER(a) AS x, COUNT(*) FROM t GROUP BY UPPER(a) ORDER BY x", None),
        ("SELECT UPPER(a) AS x, COUNT(*) FROM t GROUP BY x ORDER BY 1", None),
        ("SELECT UPPER(a) AS x, COUNT(*) FROM t GROUP BY (x) ORDER BY (1)", None),
        ('SELECT COUNT(*) FROM t GROUP BY a ORDER BY ("a")', None),
        ("SELECT UPPER(a) AS a, COUNT(*) FROM t GROUP BY t.a ORDER BY a", "by_value"),
        ("SELECT COUNT(*) FROM t GROUP BY TO_DATE(a) ORDER BY toDate(a)", None),
        ("SELECT a, COUNT(*) FROM t GROUP BY a HAVING COUNT(*) > 1", "before_having"),
        (
            "SELECT a, COUNT(*) FROM t GROUP BY a HAVING COUNT(*) > 1 ORDER BY a",
            "before_having",
        ),
        ("SELECT GAPFILL(d, 'x') FROM (SELECT d FROM t GROUP BY d)", "before_gapfill"),
        ("SELECT gap_fill(d, 'x') FROM t GROUP BY d ORDER BY d", "before_gapfill"),
        # The grouping sets are not plain keys, so nothing is promised.
        ("SELECT a, COUNT(*) FROM t GROUP BY ROLLUP (a, b) ORDER BY a, b", "by_value"),
    ],
)
def test_group_trimming_depends_on_the_order(query, trimming):
    assert group_trimming(parsed(query)) == trimming
