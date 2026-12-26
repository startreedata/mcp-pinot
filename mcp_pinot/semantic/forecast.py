"""Predict from the table config how much of a table a query reads, before it runs.

This is a forecast from the controller's config, not evidence of what Pinot did. It is
deliberately cautious: anything it can't judge is class C, or B at best.

A: every part of the table has a star-tree that can answer the query.
B: every part has an index on a column that the query filters by.
C: assume a bounded scan.

An exact distinct count is always class C: no star-tree can answer it, and a filter
index does not bound the values that it has to keep.
"""

from collections.abc import Iterator, Mapping
from typing import Any

import sqlglot
from sqlglot import exp

from ..sql_text import read_statement
from .budget import call_name
from .physical import Table

# The functions that count distinct values exactly. COUNT(DISTINCT x) is one, too.
_EXACT_COUNTS = {
    "DISTINCTCOUNT",
    "DISTINCTCOUNTMV",
    "DISTINCTCOUNTBITMAP",
    "DISTINCTCOUNTBITMAPMV",
    "DISTINCTCOUNTOFFHEAP",
    "SEGMENTPARTITIONEDDISTINCTCOUNT",
}
_RANGES = (exp.GT, exp.GTE, exp.LT, exp.LTE)
_AGGREGATES: dict[type[exp.Expr], str] = {
    exp.Sum: "SUM",
    exp.Min: "MIN",
    exp.Max: "MAX",
    exp.Avg: "AVG",
}
_FILTERING = {"inverted", "range", "sorted", "bloom_filter", "json"}
_NUMBERS = {"INT", "LONG", "FLOAT", "DOUBLE", "BIG_DECIMAL", "TIMESTAMP"}
_WHOLE = {"INT", "LONG", "TIMESTAMP"}


class _Unsupported(Exception):
    """The query has a shape that the forecast doesn't trust."""


def predict(sql: str, table: Table) -> dict[str, Any]:
    """Forecast the cost class of a query, and what star-trees will do for it."""
    parts = table.parts
    try:
        select = _select(sql, table)
    except _Unsupported as error:
        return _answer("C", "none", [str(error)])
    except (ValueError, RecursionError, sqlglot.errors.SqlglotError):
        return _answer("C", "none", ["the SQL can't be read"])
    if _counts_exactly(select):
        return _answer("C", "none", ["an exact distinct count is always class C"])
    if not parts:
        return _answer("C", "none", ["the table config has no part to read"])

    filtered = _filtered_columns(select)
    reasons: list[str] = []
    fits: dict[str, bool] = {}
    inside = False
    shape: _Shape | None = None
    try:
        shape = _shape(select, table)
    except _Unsupported as error:
        reasons.append(str(error))
    for name, part in parts.items():
        found = _part_reasons(shape, part) if shape else ["the query shape"]
        # Pinot can drop a time predicate on a segment wholly within the
        # requested range. The time key must have a dictionary even then.
        time = part.get("time_column")
        if (
            found
            and shape
            and isinstance(time, str)
            and time in shape.ranges
            and "no_dictionary" not in part["indexes"].get(time, ())
            and not _part_reasons(shape, part, omit=time)
        ):
            found = []
            inside = True
        fits[name] = not found
        reasons.extend(f"{name}: {why}" for why in found if shape)

    if all(fits.values()):
        if inside:
            exclusions = ["segments crossing either time boundary may scan"]
            if "realtime" in parts:
                exclusions.append("consuming segments have no star-tree")
            return _answer("A", "segments_wholly_inside_range", exclusions)
        # A consuming segment of a realtime part has no star-tree yet.
        return _answer(
            "A",
            "completed_segments" if "realtime" in parts else "all_segments_in_range",
            [],
        )
    predicted = "mixed" if any(fits.values()) else "none"
    indexed = all(_has_filter_index(part, filtered) for part in parts.values())
    return _answer("B" if indexed else "C", predicted, list(dict.fromkeys(reasons)))


def _answer(kind: str, predicted: str, why_not: list[str]) -> dict[str, Any]:
    return {"class": kind, "star_tree": {"predicted": predicted, "why_not": why_not}}


def _select(sql: str, table: Table) -> exp.Select:
    statement = sqlglot.parse_one(read_statement(sql))
    if not isinstance(statement, exp.Select):
        raise _Unsupported("only a plain SELECT is forecast")
    if any(statement.args.get(key) for key in ("joins", "with_", "with", "laterals")):
        raise _Unsupported("joins and CTEs are not forecast")
    source = statement.args.get("from_") or statement.args.get("from")
    name = source.this if source is not None else None
    if not isinstance(name, exp.Table):
        raise _Unsupported("the query doesn't read one table")
    wanted = (_base(name.name), _base(table.name))
    if wanted[0] != wanted[1]:
        raise _Unsupported("the query reads another table")

    # Governed SQL accepts case-insensitive column references. Resolve them
    # only on this forecast's AST, leaving the submitted statement unchanged.
    names: dict[str, str | None] = {}
    for physical in table.columns:
        key = physical.lower()
        names[key] = physical if key not in names else None
    for column in statement.find_all(exp.Column):
        resolved = names.get(column.name.lower(), column.name)
        if resolved is None:
            raise _Unsupported(f"column {column.name!r} has ambiguous spelling")
        if resolved != column.name:
            column.set("this", exp.to_identifier(resolved))
    return statement


def _counts_exactly(select: exp.Select) -> bool:
    return any(
        isinstance(node.this, exp.Distinct)
        if isinstance(node, exp.Count)
        # A name such as "COUNT" or C_OUNT stays a plain call with DISTINCT in it.
        else call_name(node) in _EXACT_COUNTS
        for node in select.find_all(exp.Count, exp.Anonymous)
    )


def _base(name: str) -> str:
    lowered = name.lower()
    for suffix in ("_offline", "_realtime"):
        lowered = lowered.removesuffix(suffix)
    return lowered


def _filtered_columns(select: exp.Select) -> set[str]:
    where = select.args.get("where")
    return {column.name for column in where.find_all(exp.Column)} if where else set()


def _has_filter_index(part: Mapping[str, Any], columns: set[str]) -> bool:
    indexes = part.get("indexes") or {}
    return any(_FILTERING & set(indexes.get(column) or ()) for column in columns)


class _Shape:
    """What a query asks of a star-tree."""

    def __init__(self) -> None:
        self.dimensions: set[str] = set()
        self.pairs: set[tuple[str, str]] = set()
        self.ranges: set[str] = set()


def _shape(select: exp.Select, table: Table) -> _Shape:
    if table.is_upsert:
        raise _Unsupported("star-trees don't apply to upsert tables")
    for key in ("having", "qualify", "distinct", "windows"):
        if select.args.get(key):
            raise _Unsupported(f"{key.upper()} is not answered from a star-tree")
    shape = _Shape()
    group = select.args.get("group")
    grouped: set[str] = set()
    for key in group.expressions if group else []:
        if not isinstance(key, exp.Column):
            raise _Unsupported("GROUP BY needs plain columns")
        grouped.add(_dimension(key, table))
    shape.dimensions |= grouped
    for item in select.expressions:
        item = item.this if isinstance(item, exp.Alias) else item
        if isinstance(item, exp.Column):
            if _dimension(item, table) not in grouped:
                raise _Unsupported("a selected column is not grouped")
        else:
            shape.pairs.add(_pair(item, shape, table))
    if not shape.pairs:
        raise _Unsupported("the query has no aggregate")
    if order := select.args.get("order"):
        # ORDER BY can aggregate a column that isn't in the select list.
        aliases = {item.alias.lower() for item in select.expressions if item.alias}
        positions = {str(i) for i in range(1, len(select.expressions) + 1)}
        for term in order.expressions:
            key = term.this.unnest()
            if (
                isinstance(key, exp.Literal)
                and not key.is_string
                and key.name in positions
            ):
                continue
            if (
                isinstance(key, exp.Column)
                and not key.table
                and (key.name in grouped or key.name.lower() in aliases)
            ):
                continue
            shape.pairs.add(_pair(key, shape, table))
    where = select.args.get("where")
    bounds: dict[str, list[type[exp.Expr]]] = {}
    for leaf in _leaves(where.this) if where else ():
        name = _predicate(leaf, table)
        bounds.setdefault(name, []).append(type(leaf))
    shape.ranges = {
        name
        for name, ops in bounds.items()
        if name not in shape.dimensions
        and len(ops) == 2
        and set(ops) == {exp.GTE, exp.LT}
    }
    shape.dimensions.update(bounds)
    return shape


def _dimension(column: exp.Column, table: Table) -> str:
    spec = table.columns.get(column.name)
    if spec is None or column.table or not spec.single_value:
        raise _Unsupported(f"column {column.name!r} is not a plain known column")
    return column.name


def _pair(item: exp.Expr, shape: _Shape, table: Table) -> tuple[str, str]:
    condition = None
    if isinstance(item, exp.Filter):
        condition, item = item.expression.this, item.this
        for leaf in _leaves(condition):
            shape.dimensions.add(_predicate(leaf, table))
    if isinstance(item, exp.Count):
        if isinstance(item.this, exp.Star):
            return "COUNT", "*"
        raise _Unsupported("only COUNT(*) is a star-tree pair, not COUNT(column)")
    function = _AGGREGATES.get(type(item))
    argument = item.this
    if function is None or not isinstance(argument, exp.Column):
        raise _Unsupported("an aggregate has no star-tree pair")
    if table.columns.get(argument.name) is None or argument.table:
        raise _Unsupported(f"column {argument.name!r} is not a plain known column")
    return function, argument.name


def _leaves(node: exp.Expr) -> Iterator[exp.Expr]:
    while isinstance(node, exp.Paren):
        node = node.this
    if isinstance(node, exp.And):
        yield from _leaves(node.left)
        yield from _leaves(node.right)
    else:
        yield node


def _predicate(node: exp.Expr, table: Table) -> str:
    """Return the column of a typed equality, range or IN predicate."""
    if isinstance(node, exp.Between):
        sides = [node.args.get("low"), node.args.get("high")]
    elif isinstance(node, exp.In) and not node.args.get("query"):
        sides = list(node.expressions)
    elif isinstance(node, (exp.EQ, *_RANGES)):
        sides = [node.right]
    else:
        raise _Unsupported("only equality, range and IN predicates are supported")
    column = node.this
    if not isinstance(column, exp.Column):
        raise _Unsupported("a predicate is not on a plain column")
    name = _dimension(column, table)
    kind = table.columns[name].type
    if not sides or not all(_typed(side, kind) for side in sides):
        raise _Unsupported(f"a predicate on {name!r} doesn't use a literal of its type")
    return name


def _typed(node: object, kind: str) -> bool:
    if isinstance(node, exp.Boolean):
        return kind == "BOOLEAN"
    if isinstance(node, exp.Neg):
        node = node.this
    if not isinstance(node, exp.Literal):
        return False
    if node.is_string:
        return kind == "STRING"
    if kind in _WHOLE:
        return node.name.lstrip("-").isdigit()
    return kind in _NUMBERS


def _part_reasons(
    shape: _Shape, part: Mapping[str, Any], *, omit: str = ""
) -> list[str]:
    indexes = part.get("indexes") or {}
    raw = sorted(
        column
        for column in shape.dimensions
        if "no_dictionary" in (indexes.get(column) or ())
    )
    if raw:
        return [f"{', '.join(raw)} has no dictionary"]
    trees = part.get("star_trees") or []
    if not trees:
        return ["no star-tree is configured"]
    best: list[str] | None = None
    for tree in trees:
        have = {
            (str(item.get("function")), str(item.get("column")))
            for item in tree.get("aggregations") or []
            if isinstance(item, dict) and not item.get("parameters")
        }
        missing = sorted(shape.dimensions - {omit} - set(tree.get("dimensions") or []))
        lacking = sorted(f"{f}__{c}" for f, c in shape.pairs - have)
        found = [
            *(f"{column} is not a dimension of the star-tree" for column in missing),
            *(f"the star-tree has no {pair} pair" for pair in lacking),
        ]
        if not found:
            return []
        best = found if best is None or len(found) < len(best) else best
    return best or ["no star-tree fits"]
