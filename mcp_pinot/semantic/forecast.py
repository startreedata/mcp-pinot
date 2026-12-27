"""Predict from the table config how much of a table a query reads, before it runs.

This is a forecast from the controller's config, not evidence of what Pinot did. It is
deliberately cautious: anything it can't judge is class C, or B at best.

A: every part of the table has a star-tree that can answer the query.
B: every part has an index on a column that the query filters by.
C: assume a bounded scan.

An exact distinct count is always class C: no star-tree can answer it, and a filter
index does not bound the values that it has to keep.

Pinot chooses a star-tree for each FILTER of a query on its own, and once more for the
group keys and the aggregates without a FILTER. If that part can use a tree and an
aggregate with a FILTER can't, the query is mixed. It is class C, whatever the indexes.
"""

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
import re
from typing import Any

import sqlglot
from sqlglot import exp

from ..sql_text import read_statement
from .budget import call_arguments, call_name
from .physical import Table
from .syntax import literal_value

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
# The aggregates that SQLGlot doesn't know, or that are written with a quoted name.
_AGGREGATE = re.compile(
    r"(COUNT|SUM|MIN|MAX|AVG|MODE|MINMAXRANGE|SUMPRECISION)(MV)?"
    r"|(DISTINCT|PERCENTILE|FIRSTWITHTIME|LASTWITHTIME|EXPRM|VAR|STDDEV|COVAR|CORR"
    r"|SKEWNESS|KURTOSIS|HISTOGRAM|IDSET|ARRAYAGG|LISTAGG|FASTHLL|BOOLAND|BOOLOR).*"
)
_FILTERING = {"inverted", "range", "sorted", "bloom_filter", "json"}
_NUMBERS = {"INT", "LONG", "FLOAT", "DOUBLE", "BIG_DECIMAL", "TIMESTAMP"}
_WHOLE = {"INT", "LONG", "TIMESTAMP"}
# The sketches that need a pair with the same parameter: its name in a tree, the place
# of the argument in a query, and Pinot's default.
_SKETCHES = {
    "DISTINCTCOUNTHLL": ("log2m", 1, 8),
    "DISTINCTCOUNTHLLPLUS": ("p", 1, 14),
    "DISTINCTCOUNTULL": ("p", 1, 12),
    "PERCENTILETDIGEST": ("compressionFactor", 2, 100),
}
# What a condition on one column may consist of for Pinot to look it up in a star-tree.
_LOOKUPS = (
    exp.Column,
    exp.Paren,
    exp.And,
    exp.Or,
    exp.Not,
    exp.EQ,
    exp.NEQ,
    exp.In,
    exp.Between,
    *_RANGES,
)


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
    indexed = all(_has_filter_index(part, filtered) for part in parts.values())
    try:
        shape = _shape(select, table)
    except _Unsupported as error:
        return _answer("B" if indexed else "C", "none", [str(error)])

    reasons = list(shape.doubts)
    fits: list[bool] = []
    inside = mixed = False
    for name, part in parts.items():
        judged = [(scan, _judge(scan, shape, part)) for scan in shape.scans.values()]
        fits.append(all(found.fits for _, found in judged))
        inside |= any(found.inside for _, found in judged)
        mixed |= _is_mixed(judged)
        for scan, found in judged:
            label = f"{name}: a filtered aggregate" if scan.condition else name
            reasons.extend(f"{label}: {why}" for why in found.why_not)

    if all(fits):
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
    predicted = "mixed" if mixed or any(fits) else "none"
    # An index on the common filter doesn't make up for an aggregate that scans.
    kind = "B" if indexed and not mixed else "C"
    return _answer(kind, predicted, list(dict.fromkeys(reasons)))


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
    # A verified query may write the table or its alias in front of a column.
    own = {name.name.lower(), name.alias_or_name.lower()}
    for column in statement.find_all(exp.Column):
        if column.table.lower() in own and not column.db:
            column.set("table", None)
        key = column.name.lower()
        if key not in names:
            continue
        resolved = names[key]
        if resolved is None:
            raise _Unsupported(f"column {column.name!r} has ambiguous spelling")
        # Equal columns have to look equal, whether or not the query quotes them.
        column.set("this", exp.to_identifier(resolved, quoted=True))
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


@dataclass(frozen=True)
class _Loose:
    """An aggregate that may use a pair, although the forecast doesn't rely on it."""

    function: str
    column: str
    # The parameter that the pair must have, and its value if that can be read.
    key: str = ""
    value: int | None = None
    # Whether neither the query nor the pair may have parameters. If the query has some
    # that are not read here, this is False and ``certain`` is, too.
    plain: bool = False
    # Whether Pinot surely can't use a pair that doesn't match.
    certain: bool = True

    def can_use(self, item: Mapping[str, Any], *, guess: bool) -> bool:
        """Tell whether a pair fits. A guess lets one pass that may or may not."""
        if (item.get("function"), item.get("column")) != (self.function, self.column):
            return False
        # A broker override can make an omitted log2m match or miss any
        # tree. Count it as possible coverage, never as a guaranteed match.
        if not self.certain and (guess or self.key == "log2m"):
            return guess
        given = item.get("parameters") or {}
        if self.key:
            default = _SKETCHES[self.function][2]
            return str(given.get(self.key, default)) == str(self.value)
        return self.certain or (self.plain and not given)


@dataclass
class _Scan:
    """The aggregates that Pinot reads together, because they have the same FILTER."""

    condition: tuple[str, ...]
    dimensions: set[str] = field(default_factory=set)
    pairs: set[tuple[str, str]] = field(default_factory=set)
    loose: set[_Loose] = field(default_factory=set)
    # Why the forecast can't vouch for a tree, although Pinot may use one.
    doubts: list[str] = field(default_factory=list)
    # Why no tree can serve these aggregates.
    never: list[str] = field(default_factory=list)


@dataclass
class _Shape:
    """What a query asks of a star-tree."""

    dimensions: set[str] = field(default_factory=set)
    scans: dict[tuple[str, ...], _Scan] = field(default_factory=dict)
    doubts: list[str] = field(default_factory=list)
    # The columns with nothing but range conditions, and whether they are ">=" and "<".
    ranges: dict[str, bool] = field(default_factory=dict)

    def scan(self, condition: tuple[str, ...] = ()) -> _Scan:
        return self.scans.setdefault(condition, _Scan(condition))


@dataclass
class _Judged:
    """How one part of a table serves the aggregates of one FILTER."""

    fits: bool = False
    scans: bool = False
    # Whether Pinot may use a tree. If it isn't certain that it scans, both are true.
    usable: bool = True
    inside: bool = False
    why_not: Sequence[str] = ()


def _judge(
    scan: _Scan, shape: _Shape, part: Mapping[str, Any], *, guess: bool = False
) -> _Judged:
    if scan.never:
        return _Judged(scans=True, usable=False, why_not=scan.never)
    dimensions = shape.dimensions | scan.dimensions
    found = _part_reasons(scan, dimensions, part, guess=guess)
    doubts = list(scan.doubts)
    inside = False
    # Pinot can drop a time predicate on a segment wholly within the requested
    # range. The time key must have a dictionary even then.
    time = part.get("time_column")
    if (
        found
        and isinstance(time, str)
        and time in shape.ranges
        and time not in scan.dimensions
        and not _part_reasons(scan, dimensions, part, omit=time, guess=guess)
    ):
        found, inside = [], True
        if not shape.ranges[time]:
            doubts.append(f"the range of {time!r} is not one '>=' and one '<'")
    if found:
        usable = not guess and _judge(scan, shape, part, guess=True).usable
        return _Judged(scans=True, usable=usable, why_not=found)
    return _Judged(not doubts and not shape.doubts, inside=inside, why_not=doubts)


def _is_mixed(judged: Sequence[tuple[_Scan, _Judged]]) -> bool:
    """Tell whether only aggregates with a FILTER may keep a query from a star-tree."""
    if any(not scan.condition and not found.usable for scan, found in judged):
        return False
    usable = [scan for scan, found in judged if found.usable]
    return any(
        scan.condition and found.scans and any(other is not scan for other in usable)
        for scan, found in judged
    )


def _shape(select: exp.Select, table: Table) -> _Shape:
    if table.is_upsert:
        raise _Unsupported("star-trees don't apply to upsert tables")
    for key in ("qualify", "distinct", "windows"):
        if select.args.get(key):
            raise _Unsupported(f"{key.upper()} is not answered from a star-tree")
    shape = _Shape()
    keys = _group_keys(select, table)
    grouped: set[str] = set()
    for group_key in keys:
        if isinstance(group_key, exp.Column):
            grouped.add(_dimension(group_key, table))
        else:
            shape.doubts.append("GROUP BY needs plain columns")
            columns = group_key.find_all(exp.Column)
            shape.dimensions |= {_dimension(column, table) for column in columns}
    if keys:
        # Pinot reads the groups even if every aggregate has a FILTER.
        shape.scan()
    shape.dimensions |= grouped
    found = False
    for item in select.expressions:
        item = item.unalias().unnest()
        if isinstance(item, exp.Column):
            if item not in keys and _dimension(item, table) not in grouped:
                raise _Unsupported("a selected column is not grouped")
        elif item not in keys:
            found |= _add_aggregates(item, shape, table)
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
            if key not in keys:
                found |= _add_aggregates(key, shape, table)
    if having := select.args.get("having"):
        shape.doubts.append("HAVING is not answered from a star-tree")
        found |= _add_aggregates(having.this, shape, table)
    if not found:
        raise _Unsupported("the query has no aggregate")
    where = select.args.get("where")
    bounds: dict[str, list[type[exp.Expr]]] = {}
    for leaf in _leaves(where.this) if where else ():
        names, doubt = _condition(leaf, table)
        if doubt:
            shape.doubts.append(doubt)
        for name in names:
            bounds.setdefault(name, []).append(type(leaf))
    shape.ranges = {
        name: len(ops) == 2 and set(ops) == {exp.GTE, exp.LT}
        for name, ops in bounds.items()
        if name not in shape.dimensions
        and all(issubclass(op, (*_RANGES, exp.Between)) for op in ops)
    }
    shape.dimensions.update(bounds)
    return shape


def _group_keys(select: exp.Select, table: Table) -> list[exp.Expr]:
    """List what a query groups by, with positions and aliases resolved."""
    items = [item.unalias().unnest() for item in select.expressions]
    aliases = {
        item.alias.lower(): item.unalias().unnest()
        for item in select.expressions
        if item.alias
    }
    group = select.args.get("group")
    keys: list[exp.Expr] = []
    for key in group.expressions if group else []:
        key = key.unnest()
        if isinstance(key, exp.Literal) and key.name.isdigit():
            place = int(key.name)
            if not 0 < place <= len(items):
                raise _Unsupported("GROUP BY needs plain columns")
            key = items[place - 1]
        elif isinstance(key, exp.Column) and key.name not in table.columns:
            key = aliases.get(key.name.lower(), key)
        keys.append(key)
    return keys


def _add_aggregates(item: exp.Expr, shape: _Shape, table: Table) -> bool:
    """Add the aggregates of an expression, and tell whether it has one."""
    if _is_aggregate(item):
        _add_aggregate(item, shape, table)
        return True
    shape.doubts.append("an expression is not a plain aggregate")
    found = False
    for node in item.walk(prune=_is_aggregate):
        if _is_aggregate(node):
            _add_aggregate(node, shape, table)
            found = True
    return found


def _is_aggregate(node: exp.Expr) -> bool:
    if isinstance(node, exp.Anonymous):
        return _AGGREGATE.fullmatch(call_name(node)) is not None
    return isinstance(node, (exp.Filter, exp.AggFunc))


def _add_aggregate(item: exp.Expr, shape: _Shape, table: Table) -> None:
    if not isinstance(item, exp.Filter):
        scan = shape.scan()
    else:
        condition, item = item.expression.this.unnest(), item.this
        # Compare integer values on the forecast AST only, keeping quoted text intact.
        for value in condition.find_all(exp.Literal):
            if not value.is_string and value.name.isdigit():
                value.set("this", value.name.lstrip("0") or "0")
        # Keep the boundaries of the conjuncts: (a OR b) AND c differs from
        # a OR (b AND c), even though joining their unwrapped SQL can look alike.
        leaves = list(_leaves(condition))
        scan = shape.scan(tuple(leaf.sql(comments=False) for leaf in leaves))
        try:
            for leaf in leaves:
                names, doubt = _condition(leaf, table)
                scan.dimensions |= names
                if doubt:
                    scan.doubts.append(doubt)
        except _Unsupported as error:
            scan.never.append(str(error))
    try:
        _add_pair(item, scan, table)
    except _Unsupported as error:
        scan.never.append(str(error))


def _dimension(column: exp.Column, table: Table) -> str:
    spec = table.columns.get(column.name)
    if spec is None or column.table or not spec.single_value:
        raise _Unsupported(f"column {column.name!r} is not a plain known column")
    return column.name


def _add_pair(item: exp.Expr, scan: _Scan, table: Table) -> None:
    function = _AGGREGATES.get(type(item))
    if isinstance(item, exp.Anonymous):
        name, arguments = call_name(item), call_arguments(item)
    else:
        name, arguments = type(item).__name__.upper(), [item.this]
    argument = arguments[0].unnest() if arguments and arguments[0] is not None else None
    # Pinot counts non-null literals with the same pair as COUNT(*).
    if name == "COUNT" and (
        isinstance(argument, (exp.Star, exp.Literal, exp.Boolean))
        or (isinstance(argument, exp.Neg) and isinstance(argument.this, exp.Literal))
    ):
        scan.pairs.add(("COUNT", "*"))
        return
    if name == "COUNT" and isinstance(argument, exp.Column):
        scan.loose.add(_Loose("COUNT", "*"))
        scan.doubts.append("only COUNT(*) is a star-tree pair, not COUNT(column)")
        return
    if not isinstance(argument, exp.Column):
        raise _Unsupported("an aggregate has no star-tree pair")
    if table.columns.get(argument.name) is None or argument.table:
        raise _Unsupported(f"column {argument.name!r} is not a plain known column")
    if function:
        scan.pairs.add((function, argument.name))
        return
    scan.loose.add(_sketch(name, argument.name, arguments))
    scan.doubts.append("the forecast doesn't rely on the pair of a sketch")


def _sketch(name: str, column: str, arguments: Sequence[exp.Expr]) -> _Loose:
    """Tell which pair a sketch needs, as canUseStarTree of its function in Pinot."""
    # PERCENTILETDIGEST95 and the RAW variants use the pair of the plain function.
    stored = name.replace("RAW", "")
    function = stored.rstrip("0123456789")
    if function not in _SKETCHES:
        if function.endswith("SKETCH"):
            # The parameters of theta, tuple and CPC sketches are not read here.
            plain = len(arguments) == 1
            return _Loose(function, column, plain=plain, certain=False)
        return _Loose(function, column)
    key, place, default = _SKETCHES[function]
    if function != stored:
        # The percentile is in the name, so it is not an argument.
        place -= 1
    if len(arguments) <= place:
        # A broker can have another default for log2m.
        certain = function != "DISTINCTCOUNTHLL"
        return _Loose(function, column, key, default, certain=certain)
    value = literal_value(arguments[place])
    if isinstance(value, float) and value.is_integer():
        return _Loose(function, column, key, int(value))
    return _Loose(function, column, key, certain=False)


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


def _condition(node: exp.Expr, table: Table) -> tuple[set[str], str]:
    """Return the columns of a condition, and why the forecast can't vouch for it.

    A condition that no star-tree can look up, such as IS NOT NULL, is unsupported.
    """
    try:
        return {_predicate(node, table)}, ""
    except _Unsupported as error:
        columns = {column.name: column for column in node.find_all(exp.Column)}
        if len(columns) > 1 or not all(
            isinstance(part, _LOOKUPS)
            for part in node.walk(prune=lambda part: not part.find(exp.Column))
            if part.find(exp.Column)
        ):
            raise
        return {_dimension(column, table) for column in columns.values()}, str(error)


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
    scan: _Scan,
    dimensions: set[str],
    part: Mapping[str, Any],
    *,
    omit: str = "",
    guess: bool = False,
) -> list[str]:
    indexes = part.get("indexes") or {}
    raw = sorted(
        column
        for column in dimensions
        if "no_dictionary" in (indexes.get(column) or ())
    )
    if raw:
        return [f"{', '.join(raw)} has no dictionary"]
    trees = part.get("star_trees") or []
    if not trees:
        return ["no star-tree is configured"]
    best: list[str] | None = None
    for tree in trees:
        items = [i for i in tree.get("aggregations") or [] if isinstance(i, dict)]
        have = {
            (str(item.get("function")), str(item.get("column")))
            for item in items
            if not item.get("parameters")
        }
        missing = sorted(dimensions - {omit} - set(tree.get("dimensions") or []))
        lacking = [f"{f}__{c} pair" for f, c in scan.pairs - have]
        for need in scan.loose:
            if not any(need.can_use(item, guess=guess) for item in items):
                same = f" with the {need.key} of the query" if need.key else ""
                lacking.append(f"{need.function}__{need.column} pair{same}")
        found = [
            *(f"{column} is not a dimension of the star-tree" for column in missing),
            *(f"the star-tree has no {pair}" for pair in sorted(lacking)),
        ]
        if not found:
            return []
        best = found if best is None or len(found) < len(best) else best
    return best or ["no star-tree fits"]
