"""Count which columns reviewed queries use, without keeping any of their SQL.

Only column names and counts leave this module. Literals, aliases and the text of a
query never do, also not in an error.
"""

from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from .guard import is_table

MAX_BYTES = 1024 * 1024


@dataclass(frozen=True, slots=True)
class Patterns:
    """In how many queries each column, in lower case, is used in some way."""

    queries: int = 0
    summed: Counter[str] = field(default_factory=Counter)
    grouped: Counter[str] = field(default_factory=Counter)
    filtered: Counter[str] = field(default_factory=Counter)


def read_patterns(text: str, table: str, database: str = "") -> Patterns:
    """Read the SELECTs of one table from SQL that someone has reviewed.

    Statements that aren't a single SELECT of this table alone are skipped, because a
    column of a join or a subquery could be another table's. Raises ValueError if the
    text is too large or can't be parsed.
    """
    if len(text.encode()) > MAX_BYTES:
        raise ValueError(f"the file of queries is larger than {MAX_BYTES} bytes")
    try:
        # SQLGlot also quotes input in warnings for statements it skips.
        statements = sqlglot.parse(text, read="trino", error_message_context=0)
    except (SqlglotError, RecursionError):
        raise ValueError("the file of queries can't be parsed as SQL") from None
    found = Patterns()
    queries = 0
    for statement in statements:
        if not isinstance(statement, exp.Select):
            continue
        tables = list(statement.find_all(exp.Table))
        if len(list(statement.find_all(exp.Select))) != 1 or len(tables) != 1:
            continue
        name = ".".join(part.name for part in tables[0].parts)
        if not is_table(name, table, database):
            continue
        queries += 1
        # A set counts each column once for a query.
        found.summed.update(
            {
                call.this.name.lower()
                for call in statement.find_all(exp.Sum)
                if isinstance(call.this, exp.Column)
            }
        )
        found.grouped.update(set(_columns(statement.args.get("group"))))
        found.filtered.update(set(_columns(statement.args.get("where"))))
    return Patterns(queries, found.summed, found.grouped, found.filtered)


def _columns(clause: exp.Expr | None) -> Iterator[str]:
    if clause is not None:
        for column in clause.find_all(exp.Column):
            yield column.name.lower()
