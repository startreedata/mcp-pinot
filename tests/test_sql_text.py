"""The statement Pinot runs is the one the caller wrote, plus a row limit."""

import pytest

from mcp_pinot.sql_text import bound_rows, read_statement, referenced_tables


def sent(query: str, max_rows: int = 100) -> str:
    return bound_rows(read_statement(query), max_rows).sql


# Easy to change by accident: function names, casts, white space, quotes, and %.
AS_WRITTEN = [
    "SELECT SUBSTRING(name, 1, 3) FROM t",
    "SELECT CAST(amount AS FLOAT) FROM t",
    # Pinot's own type name, which is still free to name a column.
    "SELECT CAST(dval AS BIG_DECIMAL) FROM p3_dialect WHERE id = 2",
    "SELECT big_decimal, cast(big_decimal as big_decimal) AS big_decimal FROM t",
    "SELECT ts FROM t WHERE ts > NOW() - 1000",
    "SELECT DATEDIFF('DAY', a, b) FROM t",
    "SELECT JSON_EXTRACT_SCALAR(j, '$.a', 'STRING', 'none') FROM t",
    "SELECT ARRAY_AGG(a, 'INT', TRUE) FROM t",
    "SELECT ANY_VALUE(a), MOD(a, 7), VAR_SAMP(a), ARRAY_LENGTH(b) FROM t",
    "SELECT DIV(a, 7), YEAR(ts, 'UTC'), ARG_MAX(a, b) FROM t",
    "SELECT a FROM t WHERE STARTSWITH(b, 'x')",
    "SELECT a FROM t WHERE b IS NOT NULL AND c != 1",
    "SELECT a FROM t WHERE ts > TIMESTAMP '2026-01-01 00:00:00'",
    "SELECT a FROM t ORDER BY a DESC NULLS LAST",
    "select  a ,b\n from   t\twhere a=1",
    "SELECT $docId, $segmentName FROM t",
    "SELECT MD5('a'), SHA256(X'6162'), TO_UTF8('a') FROM t",
    # Keywords between the arguments.
    "SELECT EXTRACT(YEAR FROM ts), TRIM(BOTH ' ' FROM a) FROM t",
    "SELECT SUBSTRING(a FROM 1 FOR 2), OVERLAY(a PLACING 'x' FROM 1 FOR 2) FROM t",
    "SELECT a FROM t WHERE b LIKE '50\\%x%%'",
    "SELECT a FROM t WHERE b = '%%x' OR b = '%(a%'",
    "SELECT 'é 中 \u2019', \"é\" FROM t",
    "SELECT 名前, straße, latency_\u00b5s FROM t",
    "SELECT a FROM t ORDER BY option",
    "SELECT REPLACE(a, 'x', 'y'), TRUNCATE (b, 2) FROM t",
]


@pytest.mark.parametrize("query", AS_WRITTEN)
def test_only_a_row_limit_is_added(query):
    assert sent(query) == f"{query} LIMIT 100"


@pytest.mark.parametrize(
    ("query", "expected", "row_limit"),
    [
        ("SELECT a FROM t LIMIT 5", "SELECT a FROM t LIMIT 5", 5),
        ("SELECT a FROM t LIMIT 100", "SELECT a FROM t LIMIT 100", 100),
        ("SELECT a FROM t LIMIT 0", "SELECT a FROM t LIMIT 0", 0),
        ("SELECT a FROM t LIMIT 101", "SELECT a FROM t LIMIT 100", 100),
        ("SELECT a FROM t limit\n 0500 ;", "SELECT a FROM t limit\n 100", 100),
        ("SELECT a FROM t LIMIT 05", "SELECT a FROM t LIMIT 05", 5),
        (
            "SELECT a FROM t LIMIT 0002 OFFSET 3",
            "SELECT a FROM t LIMIT 0002 OFFSET 3",
            2,
        ),
        (
            "select a from t limit 500 offset 7 rows",
            "select a from t limit 100 offset 7 rows",
            100,
        ),
        (
            "SELECT a FROM t LIMIT 500 OFFSET 200",
            "SELECT a FROM t LIMIT 100 OFFSET 200",
            100,
        ),
        ("SELECT a FROM t LIMIT 200, 500", "SELECT a FROM t LIMIT 200, 100", 100),
        ("SELECT a FROM t LIMIT 200, 5", "SELECT a FROM t LIMIT 200, 5", 5),
        (
            "SELECT a FROM t OFFSET 200 LIMIT 500",
            "SELECT a FROM t OFFSET 200 LIMIT 100",
            100,
        ),
        ("SELECT a FROM t OFFSET 200", "SELECT a FROM t OFFSET 200 LIMIT 100", 100),
        # Only the limit of the whole statement counts.
        (
            "SELECT a FROM (SELECT a FROM t LIMIT 500) x",
            "SELECT a FROM (SELECT a FROM t LIMIT 500) x LIMIT 100",
            100,
        ),
        (
            "SELECT a FROM t WHERE b = 'LIMIT 7' LIMIT 500",
            "SELECT a FROM t WHERE b = 'LIMIT 7' LIMIT 100",
            100,
        ),
        # A backslash does not escape the quote after it.
        (
            "SELECT a FROM t WHERE b = '\\' LIMIT 500",
            "SELECT a FROM t WHERE b = '\\' LIMIT 100",
            100,
        ),
        (
            'SELECT "limit" FROM t WHERE x.limits = 3',
            'SELECT "limit" FROM t WHERE x.limits = 3 LIMIT 100',
            100,
        ),
        (
            "WITH c AS (SELECT a FROM t LIMIT 900) SELECT a FROM c LIMIT 500",
            "WITH c AS (SELECT a FROM t LIMIT 900) SELECT a FROM c LIMIT 100",
            100,
        ),
    ],
)
def test_row_limit_is_lowered_in_place(query, expected, row_limit):
    bounded = bound_rows(read_statement(query), 100)

    assert bounded.sql == expected
    assert bounded.row_limit == row_limit


@pytest.mark.parametrize(
    "query",
    [
        "SELECT a FROM t LIMIT ALL",
        "SELECT a FROM t LIMIT 2 + 2",
        "SELECT a FROM t LIMIT 1e3",
        "SELECT a FROM t LIMIT ?",
        "SELECT a FROM t FETCH FIRST 5 ROWS ONLY",
        "SELECT a FROM t OFFSET 5 ROWS FETCH NEXT 500 ROWS ONLY",
        # Pinot does not accept this name without quotes.
        "SELECT a AS limit FROM t",
        "SELECT a AS fetch FROM t",
        "SELECT a FROM t WHERE limit > 5",
    ],
)
def test_a_limit_that_cannot_be_read_is_refused(query):
    with pytest.raises(ValueError, match="LIMIT must be a literal integer") as error:
        sent(query)

    assert "double quotes" in str(error.value)


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("SELECT a -- why\nFROM t", "SELECT a  \nFROM t LIMIT 100"),
        ("SELECT a -- why\rFROM t", "SELECT a  \rFROM t LIMIT 100"),
        ("SELECT a/* why */FROM t", "SELECT a FROM t LIMIT 100"),
        ("SELECT a /* b\n c */, d /* e */ FROM t", "SELECT a  , d   FROM t LIMIT 100"),
        ("SELECT a FROM t LIMIT 5 -- LIMIT 9", "SELECT a FROM t LIMIT 5"),
        ("SELECT /*+ hint(a='1') */ a FROM t", "SELECT   a FROM t LIMIT 100"),
        # Pinot 1.5.1 reads an option even from a comment at the end of the statement.
        ("SELECT a FROM t -- option(timeoutMs=1)", "SELECT a FROM t LIMIT 100"),
        ("SELECT '-- a' FROM t", "SELECT '-- a' FROM t LIMIT 100"),
        ("SELECT '/* a */' FROM t", "SELECT '/* a */' FROM t LIMIT 100"),
        ("SELECT 'it''s -- a' FROM t", "SELECT 'it''s -- a' FROM t LIMIT 100"),
        ('SELECT "a--b" FROM t', 'SELECT "a--b" FROM t LIMIT 100'),
    ],
)
def test_comments_go_and_quoted_text_stays(query, expected):
    assert sent(query) == expected


@pytest.mark.parametrize(
    ("query", "position"),
    [
        ("SELECT 'a FROM t", 8),
        ('SELECT "a FROM t', 8),
        ("SELECT a /* FROM t", 10),
        ("SELECT `a` FROM t", 8),
        ("SELECT a FROM t # why", 17),
        ("SELECT a FROM t // why", 17),
        ("SELECT a\u00a0FROM t", 9),
        ("SELECT a\u1680FROM t", 9),
        ("SELECT a FROM t WHERE b = \u2018x\u2019", 27),
        # Pinot reads escapes in these.
        (r"SELECT E'\'' FROM t", 8),
        (r"SELECT e'\'' FROM t", 8),
        (r"SELECT 1.5E'\'' FROM t", 10),
        (r'SELECT a FROM U&"\0074"', 15),
        (r'SELECT a FROM u&"\0074"', 15),
    ],
)
def test_text_that_cannot_be_read_is_refused(query, position):
    with pytest.raises(ValueError, match=rf"at character {position} \("):
        read_statement(query)


@pytest.mark.parametrize(
    ("query", "message"),
    [
        ("", "Only read-only SELECT"),
        ("-- SELECT a FROM t", "Only read-only SELECT"),
        ("DROP TABLE t", "Only read-only SELECT"),
        ("EXPLAIN PLAN FOR SELECT a FROM t", "Only read-only SELECT"),
        ("SELECT a FROM t UNION SELECT a FROM u", "Put UNION, INTERSECT or EXCEPT in"),
        (
            "(SELECT a FROM t LIMIT 1) UNION ALL (SELECT a FROM u LIMIT 1)",
            "Put UNION, INTERSECT or EXCEPT in",
        ),
        (
            "WITH c AS (SELECT a FROM t) (SELECT a FROM c) EXCEPT (SELECT a FROM u)",
            "Put UNION, INTERSECT or EXCEPT in",
        ),
        ("SET a = 1; SELECT a FROM t", "Only a single read-only SELECT"),
        ("SELECT a FROM t; SELECT a FROM t", "Only a single read-only SELECT"),
        ("SELECT a FROM t /* ; */ ; DROP TABLE t", "Only a single read-only SELECT"),
        ("SELECT DROP FROM t", "found prohibited keyword DROP"),
        ("SELECT DROP(a) FROM t", "found prohibited keyword DROP"),
        ("SELECT a AS replace FROM t", "REPLACE. If it is a name, put it in double"),
        ("WITH c AS (SELECT a FROM t) DELETE FROM c", "prohibited keyword DELETE"),
        ("WITH c AS (SELECT a FROM t)", "WITH queries must resolve to a SELECT"),
        ("SELECT a FROM t OPTION(timeoutMs=1)", "OPTION clauses are server-controlled"),
        ("SELECT a FROM t option (a=b);", "OPTION clauses are server-controlled"),
        ("SELECT FROM", "Only valid read-only SELECT"),
        ("SELECT a FROM t WHERE", "Only valid read-only SELECT"),
    ],
)
def test_anything_but_one_select_is_refused(query, message):
    with pytest.raises(ValueError, match=message):
        sent(query)


def test_refusal_shows_where_the_check_stopped():
    with pytest.raises(ValueError) as error:
        sent("SELECT a FROM t WHERE a = 1 AND b LIMIT 5 c")

    assert "The check stopped after: SELECT a FROM t WHERE a = 1 AND b LIMIT 5 c. " in (
        str(error.value)
    )


def test_refusal_never_quotes_a_limit_the_caller_did_not_write():
    with pytest.raises(ValueError, match="The check stopped after") as error:
        sent("SELECT a FROM t WHERE")

    assert "LIMIT" not in str(error.value)


@pytest.mark.parametrize(
    ("query", "tables"),
    [
        ("SELECT 1", set()),
        ("SELECT a FROM t", {"t"}),
        ('SELECT a FROM db."my table"', {"db.my table"}),
        ('SELECT a FROM "db.t"', {"db.t"}),
        ("SELECT a FROM t JOIN u ON t.a = u.a", {"t", "u"}),
        ("SELECT a FROM t WHERE a IN (SELECT a FROM u)", {"t", "u"}),
        ("SELECT a FROM t UNION ALL SELECT a FROM u", {"t", "u"}),
        (
            "SELECT a FROM ((SELECT a FROM t) UNION ALL (SELECT a FROM u)) x",
            {"t", "u"},
        ),
        ("SELECT a FROM t WHERE b = 'SELECT c FROM u'", {"t"}),
        ("SELECT a FROM t, LATERAL (SELECT b FROM u) x", {"t", "u"}),
        ("SELECT a FROM t CROSS APPLY u", {"t", "u"}),
        ("SELECT a FROM t OUTER APPLY db.u AS x", {"t", "db.u"}),
        ("SELECT a FROM t CROSS APPLY (SELECT a FROM u) AS x", {"t", "u"}),
        ("SELECT a FROM t CROSS JOIN UNNEST(b) AS x(c)", {"t"}),
        ("SELECT a FROM t x, (SELECT 1 AS b) x", {"t"}),
        # In an argument that sqlglot does not know.
        ("SELECT REGEXP_REPLACE(a, 'x', 'y', (SELECT 1 FROM u)) FROM t", {"t", "u"}),
        ("SELECT INITCAP(a, (SELECT MAX(b) FROM u)) FROM t", {"t", "u"}),
        ("SELECT FLOOR(a, 1, (SELECT MAX(b) FROM u)) FROM t", {"t", "u"}),
        ("SELECT * REPLACE ((SELECT MAX(b) FROM u) AS a) FROM t", {"t", "u"}),
        # A CTE hides a table only from what comes after it.
        ("WITH c AS (SELECT a FROM t) SELECT a FROM c", {"t"}),
        ("WITH t AS (SELECT a FROM t) SELECT a FROM t", {"t"}),
        ("WITH c AS (SELECT a FROM t), d AS (SELECT a FROM c) SELECT a FROM d", {"t"}),
        (
            "WITH c AS (SELECT a FROM d), d AS (SELECT a FROM t) SELECT a FROM c",
            {"d", "t"},
        ),
        ("WITH c AS (SELECT a FROM t) SELECT a FROM db.c", {"db.c", "t"}),
        (
            "SELECT a FROM c WHERE a IN (WITH c AS (SELECT 1 AS a) SELECT a FROM c)",
            {"c"},
        ),
        ("SELECT a FROM t WHERE a IN (WITH c AS (SELECT 1) (SELECT * FROM c))", {"t"}),
        (
            "SELECT * FROM (WITH c AS (SELECT a FROM t) SELECT a FROM c "
            "UNION ALL SELECT a FROM c) x",
            {"t"},
        ),
        ("WITH c(a) AS (VALUES (1), (2)) SELECT a FROM c", set()),
        ("SELECT a FROM (VALUES (1)) AS c(a) UNION ALL VALUES (2)", set()),
        # Column lists on aliases can look like function calls.
        ("SELECT a FROM (VALUES (1)) AS lookup(a)", set()),
        (
            'WITH c AS (SELECT a, b FROM t), "in_subquery"(x, y) AS '
            '(SELECT a, b FROM c) SELECT x FROM "in_subquery"',
            {"t"},
        ),
        (
            "WITH lookup(id) AS (SELECT id FROM events) "
            "SELECT lookup('users', 'name', 'id', id) FROM lookup",
            {"events", "default.users"},
        ),
    ],
)
def test_every_table_is_found(query, tables):
    assert referenced_tables(query) == tables


@pytest.mark.parametrize(
    ("expression", "tables"),
    [
        # Pinot looks for this table in its default database.
        ("LOOKUP('dim', 'name', 'id', a)", {"default.dim"}),
        ("LOOKUP('db.dim', 'name', 'id', a)", {"db.dim"}),
        # Pinot ignores case and underscores in the name of a function.
        ("look_up( 'dim', 'name', 'id', a)", {"default.dim"}),
        ("\"LookUp\"('dim', 'name', 'id', a)", {"default.dim"}),
        ("UPPER(LOOKUP('dim', 'name', 'id', (a + 1), 'day', b))", {"default.dim"}),
        ("IN_SUBQUERY(a, 'SELECT ID_SET(b) FROM u')", {"u"}),
        ("IN_SUBQUERY(a, 'SELECT ID_SET(b) FROM db.u WHERE c = ''x'';')", {"db.u"}),
        ("IN_PARTITIONED_SUBQUERY(a, 'SELECT ID_SET(b) FROM u')", {"u"}),
        (
            "IN_SUBQUERY(a, 'WITH c AS (SELECT b FROM u) SELECT ID_SET(b) FROM c')",
            {"u"},
        ),
        (
            "IN_SUBQUERY(a, 'SELECT ID_SET(LOOKUP(''dim'', ''id'', ''b'', b)) FROM u')",
            {"default.dim", "u"},
        ),
        (
            "DISTINCT_COUNT_THETA_SKETCH(a, '', 'LOOKUP(''dim'', ''name'', ''id'', b) "
            "= ''x''', 'c = 1', 'SET_UNION($1, $2)')",
            {"default.dim"},
        ),
        ("DISTINCT_COUNT_RAW_THETA_SKETCH(a, '', 'b = 1', 'c = 1', '$1')", set()),
        ("DISTINCT_COUNT_THETA_SKETCH(a, 'nominalEntries=16')", set()),
        # Neither of these reads a table.
        ("CONCAT('SELECT b FROM u', a)", set()),
        ("lookup", set()),
    ],
)
def test_every_table_in_a_text_argument_is_found(expression, tables):
    query = f"SELECT {expression} FROM t"  # noqa: S608

    assert referenced_tables(query) == {"t"} | tables


@pytest.mark.parametrize(
    "expression",
    [
        "LOOKUP()",
        "LOOKUP(b, 'name', 'id', a)",
        "LOOKUP(CONCAT('d', 'im'), 'name', 'id', a)",
        "IN_SUBQUERY(a, b)",
        "IN_SUBQUERY(a, CONCAT('SELECT ID_SET(b) ', 'FROM u'))",
        "IN_SUBQUERY(a, 'SELECT ID_SET(b) FROM u OPTION(timeoutMs=1)')",
        "IN_SUBQUERY(a, 'SELECT ID_SET(b) FROM u -- all of it')",
        "IN_SUBQUERY(a, 'SELECT ID_SET(b) FROM u; SELECT 1')",
        "IN_SUBQUERY(a, 'the ids of u')",
        "DISTINCT_COUNT_THETA_SKETCH(a, '', b, 'c = 1', 'SET_UNION($1, $2)')",
    ],
)
def test_a_text_argument_that_cannot_be_checked_is_refused(expression):
    function = expression.split("(")[0]
    query = f"SELECT {expression} FROM t"  # noqa: S608

    with pytest.raises(ValueError) as error:
        referenced_tables(query)

    assert str(error.value).startswith(
        f"Cannot validate table access for {function}(...): "
    )


@pytest.mark.parametrize(
    "query",
    [
        "SELECT a FROM (VALUES (TABLE u)) AS c(a)",
        "SELECT ROUND(a, 2 UNION ALL SELECT 1) FROM t",
    ],
)
def test_a_subquery_in_an_unknown_place_is_refused(query):
    with pytest.raises(ValueError, match="Cannot validate table access"):
        referenced_tables(query)


def test_a_malformed_set_operation_is_refused_without_help_from_sqlglot(monkeypatch):
    # Older releases of sqlglot only log it.
    monkeypatch.setattr("mcp_pinot.sql_text.traverse_scope", lambda tree: [])

    with pytest.raises(ValueError, match="Cannot validate table access"):
        referenced_tables("SELECT ROUND(a, 2 UNION ALL SELECT 1) FROM t")
