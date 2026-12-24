"""Follow the rows of a table through the SELECTs of a statement."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace

from sqlglot import exp

from .syntax import View, conditions_of, own_nodes, row_conditions

type IsTable = Callable[[exp.Table], bool]

# How many parts of SQL all looks at a statement can read, and what one costs at least.
# That is enough for about a thousand looks, and takes less than a second.
_MOST, _LEAST = 50_000, 30


@dataclass(frozen=True, slots=True)
class Look:
    """A SELECT that sees rows of a table, by itself or through another SELECT.

    Each row meets the ``conditions``. ``before`` is the look at the SELECT that the
    rows come from, and ``is_last`` says that no other SELECT reads from this one.
    """

    select: exp.Select
    view: View
    conditions: Sequence[exp.Expr]
    before: "Look | None"
    is_last: bool


@dataclass(slots=True)
class _Source:
    """A table or a query after FROM.

    Its rows meet the ``conditions`` of the joins. If ``is_padded``, an outer join can
    have NULL in place of its columns. The rows met those in ``joined`` before that.
    """

    item: exp.Expr
    conditions: list[exp.Expr] = field(default_factory=list)
    is_padded: bool = False
    joined: list[exp.Expr] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class _Reader:
    """A SELECT that reads a table or a query.

    ``names`` are those that it gives the columns by their position, if it does.
    """

    select: exp.Select
    source: _Source
    names: Sequence[str] = ()


@dataclass(slots=True)
class _Query:
    """The SELECTs that give the rows of a query, and who reads these rows.

    With ``is_distinct``, a UNION leaves out the rows that are there twice.
    """

    selects: list[exp.Select] = field(default_factory=list)
    readers: list[_Reader] = field(default_factory=list)
    is_distinct: bool = False
    is_cut: bool = False


def looks_at(statement: exp.Expr, is_table: IsTable, view: View) -> list[list[Look]]:
    """Find each SELECT that reads a table, followed by those that read from it.

    ``view`` has the columns of the table. Rows can take so many ways through a
    statement that it would take too long to follow them all. Then there are no looks.
    """
    first, queries = _readers(statement, is_table)
    sizes = {
        id(select): sum(1 for _ in own_nodes(select))
        for select in statement.find_all(exp.Select)
    }
    found, spent = [], 0
    for start in first:
        looks: list[Look] = []
        waiting: list[tuple[_Reader, Look | None]] = [(start, None)]
        while waiting:
            reader, before = waiting.pop()
            select, source = reader.select, reader.source
            spent += _LEAST + sizes[id(select)]
            spent += sizes[id(before.select)] if before else 0
            if spent > _MOST:
                return []
            seen = view
            if before:
                seen = _handed_on(before, queries[id(before.select)], reader.names)
            seen = replace(seen, source=source.item.alias_or_name.lower())
            if source.joined:
                # It is as if the outer join read from a subquery with these conditions.
                before = Look(exp.Select(), seen, source.joined, before, is_last=False)
                looks.append(before)
            seen = replace(seen, is_padded=seen.is_padded or source.is_padded)
            query = queries.get(id(select))
            conditions = [*row_conditions(select), *source.conditions]
            look = Look(select, seen, conditions, before, is_last=query is None)
            looks.append(look)
            waiting += [(outer, look) for outer in query.readers] if query else []
        found.append(looks)
    return found


def _readers(
    statement: exp.Expr, is_table: IsTable
) -> tuple[list[_Reader], dict[int, _Query]]:
    """Find out who reads a table, and who reads the rows of each SELECT."""
    first: list[_Reader] = []
    queries: dict[int, _Query] = {}
    by_select: dict[int, _Query] = {}
    named = _with_queries(statement)
    for select in statement.find_all(exp.Select):
        for source in _sources(select):
            item, cte = source.item, named.get(id(source.item))
            if cte is None and isinstance(item, exp.Table):
                if is_table(item):
                    first.append(_Reader(select, source))
                continue
            inner = cte.this if cte else item
            if id(inner) not in queries:
                queries[id(inner)] = query = _query(inner)
                by_select |= {id(one): query for one in query.selects}
            names = item.alias_column_names or (cte.alias_column_names if cte else [])
            queries[id(inner)].readers.append(_Reader(select, source, names))
    return first, by_select


def _with_queries(statement: exp.Expr) -> dict[int, exp.CTE]:
    """Find the names after FROM that stand for the query of a WITH."""
    found: dict[int, exp.CTE] = {}
    waiting: list[tuple[exp.Expr, dict[str, exp.CTE]]] = [(statement, {})]
    while waiting:
        node, known = waiting.pop()
        if isinstance(node, exp.Table) and not node.db and node.name.lower() in known:
            found[id(node)] = known[node.name.lower()]
        for cte in node.ctes if isinstance(node, exp.Query) else ():
            # A query sees only those that come before it.
            waiting.append((cte.this, known))
            known = known | {cte.alias.lower(): cte}
        waiting += [
            (child, known)
            for child in node.iter_expressions()
            if not isinstance(child, exp.With)
        ]
    return found


def _query(node: exp.Expr) -> _Query:
    """Read a query: one SELECT, or each side of a UNION."""
    query, waiting = _Query(), [node]
    while waiting:
        node = waiting.pop().unnest()
        if isinstance(node, exp.SetOperation):
            waiting += [node.expression, node.this]
            query.is_distinct |= bool(node.args.get("distinct"))
            query.is_cut |= any(map(node.args.get, ("limit", "offset")))
        elif isinstance(node, exp.Select):
            query.selects.append(node)
    return query


def _sources(select: exp.Select) -> list[_Source]:
    """List the tables and queries after FROM."""
    found: list[_Source] = []
    if source := select.args.get("from_"):
        _add(source.this, found)
        _join(select, found, 0)
    return found


def _add(item: exp.Expr, found: list[_Source]) -> None:
    """Add a table or a query, or those that are joined in parentheses."""
    first = len(found)
    is_group = isinstance(item, exp.Subquery) and not item.alias
    if is_group and isinstance(item.this, exp.Table | exp.Subquery):
        _add(item.this, found)
    else:
        found.append(_Source(item))
    _join(item, found, first)


def _join(node: exp.Expr, found: list[_Source], first: int) -> None:
    """Add what is joined to the sources from ``first`` on.

    An outer join keeps the rows of a side that don't meet its condition, and pads them
    with NULL for the other side.
    """
    for join in node.args.get("joins") or []:
        middle = len(found)
        _add(join.this, found)
        side = "" if join.kind == "SEMI" else join.side
        on = conditions_of(join.args.get("on"))
        for index, source in enumerate(found[first:] if on or side else (), first):
            keeping = ("LEFT", "FULL") if index < middle else ("RIGHT", "FULL")
            is_kept = side in keeping
            if not is_kept:
                source.conditions += on
            if not source.is_padded and (side == "FULL" or (side and not is_kept)):
                source.is_padded = True
                source.joined, source.conditions = source.conditions, []


def _handed_on(look: Look, query: _Query, names: Sequence[str]) -> View:
    """See the columns of the table as they come out of a query.

    ``names`` are those that they get by their position, if there are any.
    """
    select, view, first = look.select, look.view, query.selects[0]
    if not names and select is not first and not first.is_star:
        # A UNION has the names of its first SELECT.
        names = [item.alias_or_name for item in first.expressions]
    columns: dict[str, str] = {}
    for item in select.expressions:
        if not item.is_star:
            columns[item.alias_or_name.lower()] = view.column(item.unalias())
        elif isinstance(item, exp.Star) or item.table.lower() == view.source:
            columns |= view.names
    if names:
        # It isn't known here at which position a column of a * comes.
        meanings = [view.column(item.unalias()) for item in select.expressions]
        columns = dict.fromkeys((name.lower() for name in names), "")
        if not select.is_star:
            columns |= zip(columns, meanings, strict=False)
    # Only the servers know which values are missing, and here the rows leave them. A
    # WHERE above a GROUP BY still runs there, but not one above a LIMIT or a window.
    is_cut = (
        query.is_cut
        or any(map(select.args.get, ("limit", "offset")))
        or any(isinstance(node, exp.Window) for node in own_nodes(select))
    )
    is_grouped = query.is_distinct or any(map(select.args.get, ("distinct", "group")))
    where_finds_nulls = view.where_finds_nulls and not is_cut
    return replace(
        view,
        names=columns,
        finds_nulls=where_finds_nulls and view.finds_nulls and not is_grouped,
        where_finds_nulls=where_finds_nulls,
    )
