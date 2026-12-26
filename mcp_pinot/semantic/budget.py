"""Hold a question against the limits of its dataset before it runs."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
import math
import re

from sqlglot import exp

from .binding import Bound, BoundDimension, BoundMeasure
from .compiler import DEFAULT_COMPRESSION, DEFAULT_LOG2M
from .conditions import Condition
from .model import Policy
from .physical import Column
from .syntax import columns_in, function_name, literal_value
from .templates import slot_of
from .windows import Window

# What one distinct value takes in a hash set on a server.
_VALUE_BYTES = {"INT": 8, "FLOAT": 8, "LONG": 16, "DOUBLE": 16, "TIMESTAMP": 16}
_OTHER_BYTES = 80


@dataclass(frozen=True, slots=True)
class Counts:
    """What a probe found out: how many rows, and how many values in each column.

    A row that is in several groups counts for each of them, or ``rows`` is None.
    """

    rows: int | None = None
    values: Mapping[str, int] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Size:
    """How many groups a question has at least and at most, and their state."""

    at_least: int
    at_most: int
    state_per_group: int
    distinct_bytes: int

    def state(self, groups: int) -> int:
        """Return the bytes that sketches and distinct values take."""
        return groups * self.state_per_group + self.distinct_bytes


def hll_bytes(log2m: int) -> int:
    """Estimate the bytes of one retained HyperLogLog with 2 ** log2m registers.

    This is not a hard physical limit, and not the peak of the heap.
    """
    # Five bits for each register, six of them in a word, plus headers and rounding.
    return math.ceil(2**log2m / 6) * 4 + 96


def tdigest_bytes(compression: float) -> int:
    """Estimate the bytes of one retained t-digest, which merging makes larger.

    This is not a hard physical limit, and not the peak of the heap.
    """
    return math.ceil(512 * max(100.0, compression))


def state_bytes(measure: BoundMeasure) -> int:
    """Estimate the bytes of the sketch that one group retains."""
    spec = measure.spec
    if spec.aggregation == "distinct_count_hll":
        return hll_bytes(spec.log2m or DEFAULT_LOG2M)
    if spec.aggregation == "percentile_tdigest":
        return tdigest_bytes(spec.compression or DEFAULT_COMPRESSION)
    return 0


def hash_bytes(column: Column) -> int:
    """Return what one distinct value takes in a hash set on a server."""
    return _VALUE_BYTES.get(column.type, _OTHER_BYTES)


def fixed_count(
    dimension: BoundDimension, conditions: Sequence[Condition]
) -> int | None:
    """Tell how many values a dimension can have, if that needs no probe.

    The values that a model declares don't count, because no query is held to them.
    """
    if dimension.column.single_value:
        for item in conditions:
            if item.column is dimension.column and item.op in {"eq", "in"}:
                return max(1, len(item.values) + item.missing)
    return 2 if dimension.column.type == "BOOLEAN" else None


def estimate(
    bound: Bound,
    measures: Sequence[str],
    dimensions: Sequence[BoundDimension],
    window: Window | None,
    conditions: Sequence[Condition],
    counts: Counts,
) -> Size:
    """Estimate the groups of a question from the values of each of its keys."""
    sizes = []
    for dimension in dimensions:
        known = fixed_count(dimension, conditions)
        name = dimension.column.name
        sizes.append(max(1, counts.values[name] if known is None else known))
    probed = [counts.values.get(item.column.name, 1) for item in dimensions]
    at_most = math.prod(sizes) * (window.buckets if window else 1)
    if counts.rows is not None:
        at_most = min(at_most, max(1, counts.rows))
    distinct = 0
    for name in measures:
        measure = bound.measures[name]
        if measure.spec.aggregation == "distinct_count" and measure.column:
            entries = at_most * counts.values[measure.column.name]
            if counts.rows is not None:
                entries = min(entries, counts.rows)
            distinct += entries * hash_bytes(measure.column)
    return Size(
        # The probe's sketch may be off by some percent.
        at_least=min(at_most, int(max([1, *probed]) * 0.9) or 1),
        at_most=at_most,
        state_per_group=sum(state_bytes(bound.measures[name]) for name in measures),
        distinct_bytes=distinct,
    )


@dataclass(frozen=True, slots=True)
class Shape:
    """What the memory of approved SQL depends on, as far as its text tells.

    ``keys`` are the columns that it groups by, with None for a key that is computed.
    ``sketch_bytes`` is what the sketches take for one group. ``counted`` are the
    columns of exact distinct counts, and ``open`` the functions whose state has no
    size that can be told.
    """

    keys: Sequence[Column | None] = ()
    sketch_bytes: int = 0
    counted: Sequence[Column] = ()
    open: Sequence[str] = ()


_HLL = re.compile(r"DISTINCTCOUNT(RAW)?HLL(MV)?")
_TDIGEST = re.compile(r"PERCENTILE(RAW)?TDIGEST(\d*)(MV)?")
# Aggregates with variable state or their own size limits.
_OPEN = re.compile(
    r"DISTINCT\w*|PERCENTILE\w*|\w*SKETCH\w*|\w*(HLL|KLL)\w*|MODE|ARRAYAGG|LISTAGG"
    r"|IDSET|HISTOGRAM|FUNNEL\w*|SUMPRECISION"
)
# The cardinality of a column comes from a sketch with an error of a few percent.
_MARGIN = 1.2


def shape_of(select: exp.Select, table: Mapping[str, Column]) -> Shape:
    """Read the groups and the states from SQL, with the columns by lower case name."""
    items = select.expressions
    # Pinot matches an alias with its case, unlike the name of a column.
    names = {item.alias: item.this for item in items if item.alias}
    group = select.args.get("group")
    written = group.expressions if group else []
    if not group and select.args.get("distinct"):
        written = items
    keys = [_key(node, items, names, table) for node in written]
    sketch, counted, unsized = 0, [], []
    for key in keys:
        if key is not None and not key.single_value:
            # A single row can belong to multiple groups.
            unsized.append(f"GROUP BY {key.name}, which has several values")
    for node in select.find_all(exp.Anonymous):
        name, arguments = call_name(node), call_arguments(node)
        state = None
        if _HLL.fullmatch(name):
            size = _whole(arguments, 1, DEFAULT_LOG2M)
            state = hll_bytes(size) if size and 4 <= size <= 30 else None
        elif tdigest := _TDIGEST.fullmatch(name):
            # PERCENTILETDIGEST95(x, compression) has no percentile to give.
            size = _whole(arguments, 1 if tdigest[2] else 2, DEFAULT_COMPRESSION)
            state = tdigest_bytes(size) if size and size > 0 else None
        elif name == "DISTINCTCOUNT":
            # Each call, also with a FILTER of its own, is a set of its own.
            column = _stored(arguments[0], table) if arguments else None
            if column and column.single_value:
                counted.append(column)
            else:
                unsized.append(name)
            continue
        elif not _OPEN.fullmatch(name):
            continue
        if state is None:
            unsized.append(name)
        else:
            sketch += state
    return Shape(keys, sketch, counted, sorted(set(unsized)))


def call_arguments(call: exp.Anonymous) -> Sequence[exp.Expr]:
    """Return the arguments of a call, those of COUNT(DISTINCT x) being x."""
    arguments = call.expressions
    if (
        function_name(call) == "COUNT"
        and arguments
        and isinstance(arguments[0], exp.Distinct)
    ):
        return arguments[0].expressions
    return arguments


def call_name(call: exp.Expr) -> str:
    """Name a call as Pinot does, which reads COUNT(DISTINCT x) as DISTINCTCOUNT(x).

    SUM(DISTINCT x) and AVG(DISTINCT x) are DISTINCTSUM and DISTINCTAVG, which keep
    every value, too.
    """
    name = function_name(call)
    is_distinct = name in {"COUNT", "SUM", "AVG"} and call.expressions
    if is_distinct and isinstance(call.expressions[0], exp.Distinct):
        return "DISTINCTCOUNT" if name == "COUNT" else f"DISTINCT{name}"
    return name


# The exact counts that are, or may become, a sum of the counts of the segments.
_EXACT_COUNTS = {"DISTINCTCOUNT", "DISTINCTCOUNTMV", "SEGMENTPARTITIONEDDISTINCTCOUNT"}


def partitioned_counts(select: exp.Select, table: Mapping[str, Column]) -> list[str]:
    """Name the columns marked isSegmentPartitioned that SQL counts exactly.

    ``table`` has the columns by lower case name. A column inside of an expression or
    behind an alias counts, too, whether or not Pinot would see through that.
    """
    aliases = {item.alias: item.this for item in select.expressions if item.alias}
    found: dict[str, None] = {}
    for call in select.find_all(exp.Anonymous):
        if call_name(call) not in _EXACT_COUNTS:
            continue
        names = {node.name for node in columns_in(call)}
        # Pinot's AliasApplier only substitutes SELECT aliases in these clauses.
        # In a sibling SELECT expression the same name still means the column.
        if call.find_ancestor(exp.Group, exp.Having, exp.Order) is not None:
            for name in names & aliases.keys():
                names |= {node.name for node in columns_in(aliases[name])}
        for name in sorted(names):
            if (column := table.get(name.lower())) and column.segment_partitioned:
                found[column.name] = None
    return list(found)


def why_untrusted(columns: Sequence[str]) -> str:
    """Say why columns marked isSegmentPartitioned have no exact distinct count."""
    return (
        f"the table marks {', '.join(columns)} isSegmentPartitioned, so Pinot adds up "
        "the distinct counts of the segments. That is too high if a value is in two "
        "segments, and nothing here proves that none is"
    )


def _whole(arguments: Sequence[exp.Expr], place: int, default: int) -> int | None:
    """Read a whole number from an argument that may be left out."""
    if len(arguments) <= place:
        return default
    value = literal_value(arguments[place])
    if isinstance(value, float) and math.isfinite(value) and value == int(value):
        return int(value)
    return None


def _stored(node: exp.Expr, table: Mapping[str, Column]) -> Column | None:
    """Return the column that an expression is, if it is one and not a slot."""
    node = node.unnest()
    if isinstance(node, exp.Column) and not slot_of(node):
        return table.get(node.name.lower())
    return None


def _key(
    node: exp.Expr,
    items: Sequence[exp.Expr],
    names: Mapping[str, exp.Expr],
    table: Mapping[str, Column],
) -> Column | None:
    """Return the column that a group key is, or None if it is computed."""
    node = node.unnest()
    if isinstance(node, exp.Literal) and not node.is_string:
        # GROUP BY 2 is the second item.
        place = int(node.name) if node.name.isdigit() else 0
        # Only a valid place is followed, and only once. A number there stays computed.
        if 1 <= place <= len(items):
            return _stored(items[place - 1].unalias(), table)
        return None
    if isinstance(node, exp.Column) and node.name in names:
        # An alias can have the name of a column and be something else.
        return _stored(names[node.name], table)
    return _stored(node, table)


def written_size(shape: Shape, counts: Counts, groups: int | None = None) -> Size:
    """Estimate the groups and memory of approved SQL from a probe of its rows.

    A parameter or a condition of its own can only leave out rows, so what holds for
    all of them is a limit. The number of rows is exact, so it is a proven limit on
    the groups. The values of a column are a sketch's estimate, raised by a margin, so
    what is derived from them is an estimate and not a proof. ``groups`` is a count of
    the groups that a probe made, which replaces what would be derived from the values.
    """
    rows = max(1, counts.rows or 0)

    def values(column: Column) -> int:
        return min(rows, math.ceil(max(1, counts.values[column.name]) * _MARGIN))

    if groups is None:
        product = math.prod(rows if key is None else values(key) for key in shape.keys)
        groups = min(rows, product)
    distinct = sum(
        min(rows, groups * values(column)) * hash_bytes(column)
        for column in shape.counted
    )
    return Size(1, groups, shape.sketch_bytes, distinct)


def fits(size: Size, groups: int, most: int, policy: Policy) -> bool:
    """Tell whether a number of groups stays within the limits."""
    return groups <= most and size.state(groups) <= policy.max_sketch_state_bytes


def format_bytes(number: int) -> str:
    """Write a size for a person."""
    if number < 1024 * 1024:
        return f"{number / 1024:.3g} KB"
    return f"{number / 1024 / 1024:.4g} MB"


def groups_limit(policy: Policy, state_per_group: int = 0) -> int:
    """Return the number of groups at which Pinot has to give up on a segment."""
    limit = 2 * policy.max_groups
    if state_per_group:
        limit = min(limit, policy.max_sketch_state_bytes // state_per_group)
    # Pinot reports the limit as reached when there are just as many groups.
    return limit + 1
