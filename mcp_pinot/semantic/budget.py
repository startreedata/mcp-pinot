"""Hold a question against the limits of its dataset before it runs."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
import math

from .binding import Bound, BoundDimension, BoundMeasure
from .compiler import DEFAULT_COMPRESSION, DEFAULT_LOG2M
from .conditions import Condition
from .model import Policy
from .windows import Window

# What one distinct value takes in a hash set on a server.
_VALUE_BYTES = {"INT": 8, "FLOAT": 8, "LONG": 16, "DOUBLE": 16, "TIMESTAMP": 16}
_OTHER_BYTES = 80


@dataclass(frozen=True, slots=True)
class Counts:
    """What a probe found out: how many rows, and how many values in each column."""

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


def state_bytes(measure: BoundMeasure) -> int:
    """Return the bytes that a sketch takes for one group, at its largest."""
    spec = measure.spec
    if spec.aggregation == "distinct_count_hll":
        # Five bits for each register, six of them in a word, plus the headers.
        return math.ceil(2 ** (spec.log2m or DEFAULT_LOG2M) / 6) * 4 + 68
    if spec.aggregation == "percentile_tdigest":
        return round(243.6 * (spec.compression or DEFAULT_COMPRESSION))
    return 0


def fixed_count(
    dimension: BoundDimension, conditions: Sequence[Condition]
) -> int | None:
    """Tell how many values a dimension can have, if that needs no probe."""
    if dimension.column.single_value:
        for item in conditions:
            if item.column is dimension.column and item.op in {"eq", "in"}:
                return max(1, len(item.values) + item.missing)
    if dimension.values is not None:
        return len(dimension.values) + 1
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
    # A row with several values can add an entry to each group's distinct set.
    one_group_per_row = all(item.column.single_value for item in dimensions)
    row_cap = counts.rows if one_group_per_row else None
    if row_cap is not None:
        at_most = min(at_most, max(1, row_cap))
    distinct = 0
    for name in measures:
        measure = bound.measures[name]
        if measure.spec.aggregation == "distinct_count" and measure.column:
            entries = at_most * counts.values[measure.column.name]
            if row_cap is not None:
                entries = min(entries, row_cap)
            size = _VALUE_BYTES.get(measure.column.type, _OTHER_BYTES)
            distinct += entries * size
    return Size(
        # The probe's sketch may be off by some percent.
        at_least=min(at_most, int(max([1, *probed]) * 0.9) or 1),
        at_most=at_most,
        state_per_group=sum(state_bytes(bound.measures[name]) for name in measures),
        distinct_bytes=distinct,
    )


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
