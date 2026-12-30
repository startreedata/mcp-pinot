"""Check and bound read-query SQL without rewriting it.

Pinot runs the statement its caller wrote. Printing a parsed query back as SQL can
change what it means, because Pinot shares function names with other engines but not
always their behavior. So edits here are made by position in the text, and only two
exist: comments are removed, and the outer LIMIT is added or lowered. sqlglot reads the
finished statement to check it; nothing it produces is sent.
"""

from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
import re
from typing import Any, ClassVar
import unicodedata

import sqlglot
from sqlglot import exp
from sqlglot.dialects.trino import Trino
from sqlglot.errors import ParseError, SqlglotError, TokenError
from sqlglot.optimizer.scope import traverse_scope
from sqlglot.parsers.trino import TrinoParser
from sqlglot.tokens import TokenType

_START_KEYWORDS = {"SELECT", "WITH"}
_SET_OPERATORS = {"UNION", "INTERSECT", "EXCEPT"}
_PROHIBITED_KEYWORDS = {
    "ALTER",
    "CALL",
    "COPY",
    "CREATE",
    "DELETE",
    "DESCRIBE",
    "DROP",
    "EXEC",
    "EXECUTE",
    "EXPLAIN",
    "EXPORT",
    "GRANT",
    "IMPORT",
    "INSERT",
    "INTO",
    "LOAD",
    "MERGE",
    "REFRESH",
    "REPLACE",
    "RESET",
    "REVOKE",
    "SET",
    "SHOW",
    "TRUNCATE",
    "UPDATE",
    "UPSERT",
    "USE",
}
# Pinot also has functions with these names.
_FUNCTION_KEYWORDS = {"REPLACE", "TRUNCATE"}

# Pinot's lexer decides where a string, name or comment ends, so these rules follow it:
# a quote is escaped by doubling it, never with a backslash, and only five characters
# are white space. Anything else is refused, such as E'...' (which has backslash
# escapes), U&"..." (an encoded name), // (a comment to Pinot) and a no-break space
# (part of a name to Pinot).
_NAME_CHARACTERS = (
    r"$0-9A-Z_a-z\u00a1-\u167f\u1681-\u1fff"
    r"\u3040-\u318f\u3300-\u337f\u3400-\u3d2d\u4e00-\u9fff\uf900-\ufaff"
)
_TOKEN = re.compile(
    rf"""
      (?P<space>[ \t\n\r\f]+)
    | (?P<comment>--[^\r\n]*|/\*.*?\*/)
    | (?P<string>'(?:[^']|'')*+')
    | (?P<name>"(?:[^"\r\n]|"")++")
    | (?P<word>(?![0-9Ee]*(?:[Ee]'|[Uu]&"))[{_NAME_CHARACTERS}]+)
    | (?P<symbol>/(?![/*])|[-!%&()*+,.:;<=>?@\[\]^{{|}}~])
    """,
    re.VERBOSE | re.DOTALL,
)
_LIMIT_CLAUSE = re.compile(
    r"\s+(?:[0-9]+\s*,\s*)?(?P<rows>[0-9]+)(?:\s+OFFSET\s+[0-9]+(?:\s+ROWS?)?)?",
    re.IGNORECASE,
)
# Pinot reads options from the end of a query, also when they end a longer word.
_OPTIONS = re.compile(r"option\s*\([^)]+\)[\s;]*\Z", re.IGNORECASE)

# Pinot's own name for its default database.
DEFAULT_DATABASE = "default"

# Calls with keywords between their arguments, such as CAST(x AS INT).
_KEYWORD_CALLS = {"CAST", "EXTRACT", "OVERLAY", "SUBSTRING", "TRIM"}


class _PlainCalls(Trino):
    """The Trino grammar, with other function calls read as a name and arguments.

    sqlglot's own definitions fit other engines. They drop or copy arguments of
    functions that Pinot has too.
    """

    class Parser(TrinoParser):
        FUNCTIONS: ClassVar[dict[str, Callable[..., Any]]] = {}
        FUNCTION_PARSERS: ClassVar[dict[str, Callable[..., Any]]] = {
            name: parser
            for name, parser in TrinoParser.FUNCTION_PARSERS.items()
            if name in _KEYWORD_CALLS
        }
        FUNC_TOKENS: ClassVar[set[TokenType]] = {
            *TrinoParser.FUNC_TOKENS,
            TokenType.DIV,
        }

        def _parse_types(
            self,
            check_func: bool = False,
            schema: bool = False,
            allow_identifiers: bool = True,
            with_collation: bool = False,
        ) -> exp.Expr | None:
            # Pinot's name for this type. Only the target of a CAST asks for a
            # collation, so elsewhere the word stays an ordinary name.
            if (
                with_collation
                and self._curr
                and self._curr.token_type == TokenType.VAR
                and self._curr.text.upper() == "BIG_DECIMAL"
            ):
                self._advance()
                return exp.DataType(this=exp.DType.BIGDECIMAL)
            return super()._parse_types(
                check_func, schema, allow_identifiers, with_collation
            )


@dataclass(frozen=True, slots=True)
class BoundedQuery:
    """A statement ready to send, its outer LIMIT, and its parsed form."""

    sql: str
    row_limit: int
    select: exp.Select


def read_statement(query: str) -> str:
    """Return the one SELECT statement in ``query``, as written but without comments.

    Comments go because Pinot can act on them: 1.5.1 applies an ``OPTION(...)`` that
    ends a trailing comment, and versions disagree on where some comments end.
    """
    statements: list[list[str]] = [[]]
    for token in _tokens(query):
        if token[0] == ";":
            statements.append([])
        else:
            statements[-1].append(" " if token.lastgroup == "comment" else token[0])
    texts = [text for parts in statements if (text := "".join(parts).strip())]
    if len(texts) > 1:
        raise ValueError(
            "Only a single read-only SELECT statement is allowed for read-query"
        )
    words = list(_words(texts[0])) if texts else []
    outer = [(word, end) for word, end, depth in words if depth == 0]
    # (SELECT ...) UNION (SELECT ...) has no SELECT outside of the parentheses. The
    # parser refuses it below, and says how to write it.
    if not outer or outer[0][0] not in _START_KEYWORDS | _SET_OPERATORS:
        raise ValueError("Only read-only SELECT queries are allowed for read-query")
    statement = texts[0]
    for word, end, _ in words:
        if word in _PROHIBITED_KEYWORDS and not (
            word in _FUNCTION_KEYWORDS and _is_called(statement, end)
        ):
            raise ValueError(
                "Only read-only SELECT queries are allowed for read-query; "
                f"found prohibited keyword {word}. If it is a name, put it in double "
                "quotes."
            )
    if outer[0][0] == "WITH" and not any(
        word in {"SELECT", *_SET_OPERATORS} for word, _ in outer
    ):
        raise ValueError("WITH queries must resolve to a SELECT statement")
    last_word, end = outer[-1]
    if last_word == "OPTION" and _is_called(statement, end):
        raise ValueError(
            "Pinot OPTION clauses are server-controlled; remove OPTION(...) "
            "from the query and use read_query's query_options for "
            "supported overrides."
        )
    # Before the LIMIT is added, so that an error quotes only the caller's own text.
    _parse_select(statement)
    return statement


def bound_rows(statement: str, max_rows: int) -> BoundedQuery:
    """Cap a statement from ``read_statement`` at ``max_rows`` by its outer LIMIT.

    A missing LIMIT is appended and a larger one is lowered in place. Every other
    character stays as it was.
    """
    clause_start = next(
        (
            end
            for word, end, depth in _words(statement)
            if depth == 0 and word in {"LIMIT", "FETCH"}
        ),
        None,
    )
    if clause_start is None:
        row_limit = max_rows
        sql = f"{statement} LIMIT {max_rows}"
    else:
        clause = _LIMIT_CLAUSE.fullmatch(statement, clause_start)
        if clause is None:
            raise ValueError(
                "LIMIT must be a literal integer. Write it as LIMIT n, with an "
                "optional OFFSET m. If limit or fetch is the name of a column or an "
                "alias, put it in double quotes."
            )
        row_limit = min(int(clause["rows"]), max_rows)
        sql = statement
        if int(clause["rows"]) > max_rows:
            sql = f"{sql[: clause.start('rows')]}{max_rows}{sql[clause.end('rows') :]}"
    select = _parse_select(sql)
    limit = select.args.get("limit")
    if (
        not isinstance(limit, exp.Limit)
        or not limit.expression.is_int
        or int(limit.expression.name) != row_limit
    ):
        raise ValueError("LIMIT must be a literal integer.")
    return BoundedQuery(sql, row_limit, select)


def referenced_tables(sql: str) -> set[str]:
    """Return the name of every table that ``sql`` reads, with its database if any.

    Tables that a function reads through a text argument count too. A name that refers
    to a CTE does not. The statement is refused unless all of its subqueries are in the
    parsed form too.
    """
    try:
        tree = sqlglot.parse_one(sql, read=_PlainCalls)
        # Older sqlglot releases only log malformed set operations during scope
        # traversal. Require both operands to be queries before relying on it.
        if any(
            not isinstance(side, (exp.Query, exp.Values))
            for operation in tree.find_all(exp.SetOperation)
            for side in (operation.this, operation.expression)
        ):
            raise ValueError("Cannot validate table access for invalid SQL.")
        scopes = traverse_scope(tree)
    except SqlglotError as error:
        raise ValueError("Cannot validate table access for invalid SQL.") from error
    written = sum(word in {"SELECT", "TABLE"} for word, _, _ in _words(sql))
    if written != sum(not _wraps_values(node) for node in tree.find_all(exp.Select)):
        raise ValueError(
            "Cannot validate table access for this query. Move the subqueries that are "
            "function arguments into a WITH clause."
        )
    cte_references = {
        id(table)
        for scope in scopes
        for table in scope.tables
        if not table.db and table.name in scope.cte_sources and _follows_its_cte(table)
    }
    names = {
        _full_name(table)
        for table in tree.find_all(exp.Table)
        if id(table) not in cte_references
    }
    # A table after CROSS APPLY or OUTER APPLY is not a Table node.
    names.update(
        _full_name(lateral.this)
        for lateral in tree.find_all(exp.Lateral)
        if not isinstance(lateral.this, exp.DerivedTable)
    )
    return names | _tables_in_arguments(sql, tree.find_all(exp.TableAlias))


def _tokens(sql: str) -> Iterator[re.Match[str]]:
    position = 0
    while position < len(sql):
        token = _TOKEN.match(sql, position)
        if token is None:
            name = unicodedata.name(sql[position], f"U+{ord(sql[position]):04X}")
            raise ValueError(
                f"read-query cannot read the SQL at character {position + 1} ({name}). "
                "Check for an unclosed quote or comment, backticks instead of double "
                "quotes, // instead of --, or a character that has to be inside quotes."
            )
        yield token
        position = token.end()


def _words(sql: str) -> Iterator[tuple[str, int, int]]:
    """Yield each unquoted word in upper case, its end, and its parenthesis depth."""
    depth = 0
    for token in _tokens(sql):
        if token[0] == "(":
            depth += 1
        elif token[0] == ")":
            depth -= 1
        elif token.lastgroup == "word":
            yield token[0].upper(), token.end(), depth


def _calls(
    sql: str, aliases: Iterable[exp.TableAlias]
) -> list[tuple[str, list[list[re.Match[str]]]]]:
    """List every function call: its name, and the tokens of each argument.

    Tokens inside further brackets are left out, except for the opening bracket.
    """
    # WITH lookup(a) declares a column list. Exclude that occurrence only,
    # since the same query can also call lookup(...).
    alias_starts = {
        alias.this.meta.get("start")
        for alias in aliases
        if alias.columns and isinstance(alias.this, exp.Identifier)
    }
    calls = []
    groups: list[list[list[re.Match[str]]]] = [[[]]]
    name = ""
    for token in _tokens(sql):
        if token.lastgroup in {"space", "comment"}:
            continue
        if token[0] in {")", "]", "}"} and len(groups) > 1:
            groups.pop()
        elif token[0] == ",":
            groups[-1].append([])
        else:
            groups[-1][-1].append(token)
        if token[0] in {"(", "[", "{"}:
            groups.append([[]])
            if name and token[0] == "(":
                calls.append((name, groups[-1]))
        name = (
            token[0]
            if token.lastgroup in {"word", "name"} and token.start() not in alias_starts
            else ""
        )
    return calls


def _is_called(sql: str, end: int) -> bool:
    """Tell whether a parenthesis follows the word that ends here."""
    return sql[end:].lstrip().startswith("(")


def _parse_select(sql: str) -> exp.Select:
    try:
        expression = sqlglot.parse_one(sql, read=_PlainCalls)
    except (ParseError, TokenError) as error:
        message = "Only valid read-only SELECT queries are allowed for read-query."
        for detail in getattr(error, "errors", [])[:1]:
            text = f"{detail['start_context']}{detail['highlight']}"
            message += (
                f" The check stopped after: {' '.join(text.split())[-80:]}. It does "
                "not know every form that Pinot accepts, so if this part is right, try "
                "another way to write it."
            )
        raise ValueError(message) from error
    if isinstance(expression, exp.SetOperation):
        raise ValueError(
            "Only read-only SELECT queries are allowed for read-query. Put UNION, "
            "INTERSECT or EXCEPT in a subquery, SELECT * FROM (... UNION ALL ...) x, "
            "and set query_options.use_multi_stage_engine to true."
        )
    if not isinstance(expression, exp.Select):
        raise ValueError("Only read-only SELECT queries are allowed for read-query")
    return expression


def _full_name(source: exp.Expr) -> str:
    """Return a table's name, with its database if the query has it."""
    parts: Iterable[exp.Expr] = [source]
    if isinstance(source, exp.Table):
        parts = source.parts
    elif isinstance(source, exp.Dot):
        parts = source.flatten()
    # A function in the place of a table has no name.
    return ".".join(part.name for part in parts) if source.name else ""


def _tables_in_arguments(sql: str, aliases: Iterable[exp.TableAlias] = ()) -> set[str]:
    """Return the tables that functions in ``sql`` read through text arguments."""
    names: set[str] = set()
    for function, arguments in _calls(sql, aliases):
        try:
            names |= _tables_in_call(function, arguments)
        except ValueError as error:
            raise ValueError(
                f"Cannot validate table access for {function}(...): {error}"
            ) from error
    return names


def _tables_in_call(function: str, arguments: list[list[re.Match[str]]]) -> set[str]:
    # Pinot ignores underscores and case in the name of a function. Some letters are
    # only equal in lower case after a change to upper case.
    match function.strip('"').replace("_", "").upper().lower():
        case "lookup":
            table = _plain_text(arguments[0])
            # The database of the request does not apply to this name.
            return {table if "." in table else f"{DEFAULT_DATABASE}.{table}"}
        case "insubquery" | "inpartitionedsubquery":
            queries = [_nested_sql(argument) for argument in arguments[1:]]
            return set().union(
                *(referenced_tables(read_statement(query)) for query in queries)
            )
        case "distinctcountthetasketch" | "distinctcountrawthetasketch":
            # Between the parameters and the last argument are filters.
            filters = [_nested_sql(argument) for argument in arguments[2:-1]]
            return set().union(*(_tables_in_arguments(text) for text in filters))
    return set()


def _nested_sql(argument: list[re.Match[str]]) -> str:
    """Return the SQL in a text argument, which reaches Pinot as it is."""
    text = _plain_text(argument)
    if _OPTIONS.search(text) or any(
        token.lastgroup == "comment" for token in _tokens(text)
    ):
        raise ValueError("Remove the comments and options from its text.")
    return text


def _plain_text(argument: list[re.Match[str]]) -> str:
    """Return the value of an argument that is one string and nothing else."""
    if [token.lastgroup for token in argument] != ["string"]:
        raise ValueError(
            "Write its table, query or filter as one string in single quotes."
        )
    return argument[0][0][1:-1].replace("''", "'")


def _follows_its_cte(table: exp.Table) -> bool:
    """Tell whether a WITH around this reference defines its name before it."""
    child: exp.Expr = table
    while (parent := child.parent) is not None:
        ctes: Sequence[exp.Expr] = []
        if isinstance(parent, exp.With):
            ctes = parent.expressions[: child.index]
        elif isinstance(parent, exp.Select) and not isinstance(child, exp.With):
            ctes = parent.ctes
        elif isinstance(parent, exp.Query) and child.arg_key in {"this", "expression"}:
            # The clauses after a query in parentheses are not part of that query.
            ctes = parent.ctes
        if any(cte.alias == table.name for cte in ctes):
            return True
        child = parent
    return False


def _wraps_values(select: exp.Select) -> bool:
    """Tell whether sqlglot put this SELECT around a VALUES that has none."""
    source = select.args.get("from_")
    return (
        source is not None
        and isinstance(source.this, exp.Values)
        and source.this.alias == "_values"
    )
