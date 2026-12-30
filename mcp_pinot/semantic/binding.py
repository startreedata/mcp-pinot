"""Connect a model to the facts of its table, and find the parts that don't fit.

A part with a problem can't be used. The rest of the model keeps working, so that one
dropped column doesn't take every metric with it.
"""

from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import tzinfo
from itertools import pairwise, product
from math import floor, inf, prod
from sys import maxunicode
from typing import NamedTuple

from .aggregates import counted_defaults
from .conditions import RANGES, Condition, present, tells_missing
from .model import (
    BucketColumn,
    Dimension,
    Measure,
    Model,
    ModelFilter,
    Parameter,
    TimeColumn,
    ValueExposure,
    VerifiedQuery,
)
from .physical import (
    GROUPABLE,
    NUMBERS,
    WHOLE,
    Clock,
    Column,
    Table,
    Value,
    coerce,
    shown_value,
)
from .request import Filter, SavedRequest
from .syntax import is_least
from .templates import Template, with_slots
from .terms import MISSING, fold
from .timeline import DAY, GRAIN_MS, GRAINS, HOUR, UTC, Grain, load_zone


class Meaning(NamedTuple):
    """What a filter value stands for: stored values, or the rows without one."""

    values: tuple[Value, ...]
    missing: bool = False


@dataclass(frozen=True, slots=True)
class BoundDimension:
    """A dimension with its column, and its values in the column's type.

    ``zone`` is the one of times that are written without an offset. With
    ``default_is_label``, the owner calls the rows without a value by the same name that
    Pinot stores for them, so that this name stands for all rows that have it.
    """

    spec: Dimension
    column: Column
    values: tuple[Value, ...] | None
    aliases: Mapping[str, tuple[Value, ...]]
    zone: tzinfo = UTC
    default_is_label: bool = False
    # What the tag of the column says, or nothing for a column without one.
    exposure: ValueExposure | None = None

    @property
    def is_closed(self) -> bool:
        """Tell whether rows can be matched by it, but none of its values comes out."""
        return self.exposure == "none"

    def named(self, text: str) -> Meaning | None:
        """Look up an alias, or a name for the rows without a value."""
        name = fold(text)
        if name in self.aliases:
            return Meaning(self.aliases[name])
        label = self.spec.null_label
        if tells_missing(self.column) and (
            self.is_null(text) or (label is not None and name == fold(label))
        ):
            return Meaning((), missing=True)
        return None

    def is_null(self, text: str) -> bool:
        """Tell whether a text can only stand for the rows without a value.

        A column of texts can hold NULL as a text like any other.
        """
        return text == MISSING or (
            self.column.type != "STRING" and fold(text) == MISSING
        )


@dataclass(frozen=True, slots=True)
class BoundMeasure:
    """A measure with its column, and the conditions on its rows.

    ``matching`` is what the filters of the model ask for, and ``has_value`` leaves out
    the rows without a value. ``condition`` is both of them.
    """

    spec: Measure
    column: Column | None
    matching: str
    has_value: str

    @property
    def condition(self) -> str:
        """The condition for the rows that count."""
        rules = [self.matching] if self.matching else []
        if self.has_value and self.has_value not in self.matching.split(" AND "):
            rules.append(self.has_value)
        return " AND ".join(rules)


@dataclass(frozen=True, slots=True)
class BoundTime:
    """The time column, and the columns that hold its buckets.

    ``unit`` is what one stored value stands for, in milliseconds. A column that counts
    milliseconds can still hold only whole days. With ``has_undated``, there may be rows
    without a time. Only a look at the table can rule that out.
    """

    spec: TimeColumn
    column: Column
    clock: Clock
    unit: int
    zone: tzinfo
    batch_zone: tzinfo
    grains: tuple[Grain, ...]
    buckets: Mapping[Grain, Column]
    has_undated: bool = True

    @property
    def has_time(self) -> str:
        """The condition for rows that have a time, if nothing else tells them apart.

        Pinot can't use a star-tree index with it, so it is only there if there can be
        rows without a time, and if these have no default that a range leaves out.
        """
        if self.column.default is None and self.has_undated:
            return present(self.column)
        return ""

    @property
    def unit_name(self) -> str:
        """The unit in words."""
        return _name_of(self.unit, self.clock)


@dataclass(frozen=True, slots=True)
class Bound:
    """The usable parts of a model, and why the others aren't usable."""

    model: Model
    table: Table
    time: BoundTime | None
    dimensions: Mapping[str, BoundDimension]
    measures: Mapping[str, BoundMeasure]
    default_conditions: tuple[str, ...]
    templates: Mapping[str, Template]
    problem: str | None
    problems: Mapping[str, str]
    present_by_default: frozenset[str] = frozenset()

    @property
    def defaults(self) -> list[tuple[Column, str]]:
        """The columns, each with what leaves out the rows without a value, if any.

        The columns with the time aren't here, because a range leaves such rows out.
        """
        columns = self.table.columns
        times = {self.time.column.name} if self.time else set()
        if self.time:
            times |= {column.name for column in self.time.buckets.values()}
        rules = {
            name: present(column)
            for name, column in columns.items()
            if name not in times
        }
        measures = [item for item in self.measures.values() if item.spec.column]
        for item in measures:
            if item.spec.missing == "keep":
                rules[item.spec.column or ""] = ""
        for item in measures:
            name = item.spec.column or ""
            # With a default of 0, a sum only has it to tell whether there is any value.
            adds_nothing = item.spec.aggregation == "sum" and columns[name].default == 0
            if item.has_value and (item.spec.missing or not adds_nothing):
                rules[name] = item.has_value
        return [(columns[name], rule) for name, rule in rules.items()]

    def usable(self, kind: str, name: str) -> bool:
        """Tell whether a metric, dimension or verified query has no problem."""
        return self.problem is None and f"{kind}[{name}]" not in self.problems


def present_columns(filters: Iterable[Condition]) -> frozenset[str]:
    """Columns whose filters exclude rows without a value."""
    return frozenset(
        item.column.name
        for item in filters
        if not (item.holds(None) or item.takes_missing)
    )


def bind(model: Model, table: Table | None, templates: Mapping[str, Template]) -> Bound:
    """Check every part of a model against its table, or against no table."""
    problems: dict[str, str] = {}
    gone = None
    if table is None:
        gone = f"Pinot has no table {model.dataset.table}"
        table = Table(model.dataset.table, {}, is_upsert=False, is_realtime=False)
    elif untold := model.tags.keys() - {name.lower() for name in table.columns}:
        # A renamed column would be open under its new name. Only the owner reads the
        # problem of a column, so that callers don't learn its name.
        gone = "a column that has a tag isn't in the table, so nothing here is safe"
        for name in sorted(untold):
            problems[f"columns[{name}]"] = f"the table {table.name} has no such column"
    spoken = model.dataset.time
    zone = load_zone(spoken.zone) if spoken else UTC
    dimensions: dict[str, BoundDimension] = {}
    for spec in model.dimensions:
        try:
            tag = model.tag(spec.column)
            dimensions[spec.id] = replace(
                _dimension(spec, table, zone),
                exposure=tag.value_exposure if tag else None,
            )
        except ValueError as error:
            problems[f"dimensions[{spec.id}]"] = str(error)
    measures: dict[str, BoundMeasure] = {}
    for measure in model.measures:
        try:
            measures[measure.id] = _measure(measure, table, dimensions, problems)
        except ValueError as error:
            problems[f"measures[{measure.id}]"] = str(error)
    for metric in model.metrics:
        for name in model.measures_of(metric):
            if name not in measures:
                reason = problems[f"measures[{name}]"]
                problems[f"metrics[{metric.id}]"] = f"measure {name}: {reason}"
    filters: list[Condition] = []
    time, problem = None, None
    try:
        if model.dataset.time:
            time = _time(model.dataset.time, table, problems)
        for item in model.dataset.default_filters:
            filters.append(_model_condition(item, dimensions, problems))
    except ValueError as error:
        problem = str(error)
    bound = Bound(
        model=model,
        table=table,
        time=time,
        dimensions=dimensions,
        measures=measures,
        default_conditions=tuple(item.sql for item in filters),
        present_by_default=present_columns(filters),
        templates=templates,
        problem=gone or problem,
        problems=problems,
    )
    # Verified SQL has the default filters, too, so it can't count what they leave out.
    defaults = [
        item for item in bound.defaults if item[0].name not in bound.present_by_default
    ]
    for query in model.verified_queries:
        if (found := _query_problem(bound, query.id, defaults)) is not None:
            problems[f"verified_queries[{query.id}]"] = found
    return bound


def _column(table: Table, name: str) -> Column:
    if name in table.columns:
        return table.columns[name]
    known = table.misspelled(name)
    hint = f", but there is {known}" if known else ""
    raise ValueError(f"the table {table.name} has no column {name}{hint}")


def _dimension(spec: Dimension, table: Table, zone: tzinfo) -> BoundDimension:
    column = _column(table, spec.column)
    if column.type not in GROUPABLE:
        raise ValueError(f"a {column.type} column can't be a dimension")
    if spec.null_label and not tells_missing(column):
        raise ValueError(
            f"null_label can't work: {column.name} stores a missing value as "
            f"{shown_value(column.default)}, which can also be a real value, and keeps "
            "no null vector"
        )
    label, default = spec.null_label, column.default
    default_is_label = (
        label is not None and default is not None and fold(label) == fold(str(default))
    )
    if default_is_label:
        spec = spec.model_copy(update={"null_label": None})
    values = (
        tuple(coerce(value, column.type, zone) for value in spec.values)
        if spec.values is not None
        else None
    )
    return BoundDimension(
        spec=spec,
        column=column,
        values=values,
        aliases={
            fold(alias): tuple(coerce(target, column.type, zone) for target in targets)
            for alias, targets in spec.value_aliases.items()
        },
        zone=zone,
        default_is_label=default_is_label,
    )


def _model_condition(
    item: ModelFilter,
    dimensions: Mapping[str, BoundDimension],
    problems: Mapping[str, str],
) -> Condition:
    dimension = dimensions.get(item.dimension)
    if dimension is None:
        reason = problems[f"dimensions[{item.dimension}]"]
        raise ValueError(f"the dimension {item.dimension} can't be used: {reason}")
    try:
        return condition(dimension, item)
    except ValueError as error:
        raise ValueError(f"the filter on {item.dimension}: {error}") from error


def cant_tell(dimension: BoundDimension) -> str:
    """Say why nobody can ask for the rows without a value."""
    return (
        f"a missing {dimension.spec.id} is stored as "
        f"{shown_value(dimension.column.default)}, so rows without a value can't be "
        "told from the others"
    )


def condition(dimension: BoundDimension, item: ModelFilter | Filter) -> Condition:
    """Read a filter of the model, whose values need no lookup."""
    column = dimension.column
    if item.op in RANGES and column.type not in {*NUMBERS, "TIMESTAMP"}:
        raise ValueError(f"{item.op} needs a number or a time, not {column.type}")
    values: list[Value] = []
    missing = False
    for value in item.values:
        meaning = dimension.named(value) if isinstance(value, str) else None
        if meaning is None and isinstance(value, str) and dimension.is_null(value):
            raise ValueError(cant_tell(dimension))
        if meaning is None:
            meaning = Meaning((coerce(value, column.type, dimension.zone),))
        if meaning.missing and item.op in RANGES:
            raise ValueError(f"{item.op} needs a value, not {value}")
        values.extend(meaning.values)
        missing = missing or meaning.missing
    if item.op in RANGES and len(values) != 1:
        raise ValueError(f"{item.op} takes one value")
    return Condition(column, item.op, tuple(dict.fromkeys(values)), missing)


def _measure(
    spec: Measure,
    table: Table,
    dimensions: Mapping[str, BoundDimension],
    problems: Mapping[str, str],
) -> BoundMeasure:
    rules = [_model_condition(item, dimensions, problems).sql for item in spec.filters]
    column, has_value = None, ""
    if spec.column is not None:
        column = _column(table, spec.column)
        if not column.single_value:
            raise ValueError(f"{column.name} holds several values per row")
        counts_values = spec.aggregation in {"distinct_count", "distinct_count_hll"}
        if column.type not in (GROUPABLE if counts_values else NUMBERS) or (
            spec.aggregation == "distinct_count" and column.type == "BIG_DECIMAL"
        ):
            raise ValueError(f"{spec.aggregation} can't use a {column.type} column")
        has_value = _missing_rule(spec, column)
    return BoundMeasure(spec, column, " AND ".join(dict.fromkeys(rules)), has_value)


def _missing_rule(spec: Measure, column: Column) -> str:
    """Write the condition that leaves out the rows without a value."""
    default = column.default
    if column.marks_missing:
        if spec.missing == "keep":
            raise ValueError(
                f"missing: keep would count {shown_value(default)}, which only marks "
                "a missing value"
            )
        return present(column)
    if spec.missing == "keep":
        return ""
    # A missing value that is stored as 0 adds nothing to a sum.
    adds_nothing = spec.aggregation == "sum" and default == 0
    if column.stores_nulls:
        # So this only makes a sum null if no row has a value. If that is to be 0, Pinot
        # can use a star-tree index without it.
        return "" if adds_nothing and spec.on_empty == "zero" else present(column)
    if adds_nothing and spec.missing is None:
        return ""
    if default is None:
        raise ValueError(
            f"nothing can be compared with the default of {column.name}, so nobody can "
            "tell which rows have a value. Say missing: keep to count all"
        )
    if spec.missing == "skip":
        return Condition(column, "ne", (default,)).sql
    raise ValueError(
        f"{column.name} stores a missing value as {shown_value(default)}, which may "
        "also be a real value. Say missing: skip to leave these rows out, or keep to "
        "count them"
    )


def _time(spec: TimeColumn, table: Table, problems: dict[str, str]) -> BoundTime:
    column = _column(table, spec.column)
    clock = _clock(column)
    unit = max(clock.milliseconds, GRAIN_MS[spec.resolution] if spec.resolution else 0)
    zone = load_zone(spec.zone)
    if unit >= DAY and zone is not UTC:
        raise ValueError(
            f"{column.name} holds whole days, which are taken as days of UTC, so zone "
            "has to be UTC"
        )
    if spec.batch_grain and table.is_realtime:
        raise ValueError("batch_grain is for tables without a REALTIME part")
    if spec.batch_grain and GRAIN_MS[spec.batch_grain] < unit:
        raise ValueError(
            f"{column.name} holds whole {_name_of(unit, clock)}, so batch_grain can't "
            f"be {spec.batch_grain}"
        )
    usual = spec.default_range
    if usual and GRAIN_MS[usual.unit] < unit:
        problems["dataset.time.default_range"] = (
            f"{column.name} holds whole {_name_of(unit, clock)}, so a range can't have "
            f"{usual.unit}s"
        )
        spec = spec.model_copy(update={"default_range": None})
    buckets: dict[Grain, Column] = {}
    for item in spec.bucket_columns:
        # These only make queries faster, so all of them work without one.
        try:
            buckets[item.grain] = _bucket(item, table)
        except ValueError as error:
            problems["dataset.time.bucket_columns"] = str(error)
    return BoundTime(
        spec=spec,
        column=column,
        clock=clock,
        unit=unit,
        zone=zone,
        batch_zone=load_zone(spec.batch_zone),
        grains=tuple(grain for grain in GRAINS if GRAIN_MS[grain] >= unit),
        buckets=buckets,
    )


def _name_of(unit: int, clock: Clock) -> str:
    return {DAY: "days", HOUR: "hours"}.get(unit, clock.unit.lower())


def _bucket(item: BucketColumn, table: Table) -> Column:
    bucket = _column(table, item.column)
    if _clock(bucket).milliseconds > GRAIN_MS[item.grain]:
        raise ValueError(f"{bucket.name} can't hold the start of each {item.grain}")
    return bucket


def _clock(column: Column) -> Clock:
    if column.clock is None or not column.single_value:
        raise ValueError(
            f"{column.name} is not a date-time column that counts one unit since 1970, "
            "such as 1:MILLISECONDS:EPOCH, or a TIMESTAMP"
        )
    return column.clock


def _query_problem(
    bound: Bound, name: str, defaults: Iterable[tuple[Column, str]]
) -> str | None:
    query = bound.model.verified_query[name]
    used = [item.dimension for item in query.parameters if item.dimension]
    if query.request is not None:
        request = query.request
        used += [*request.dimensions, *(item.dimension for item in request.filters)]
        for metric in request.metrics:
            if f"metrics[{metric}]" in bound.problems:
                return f"the metric {metric} can't be used"
    for dimension in used:
        if f"dimensions[{dimension}]" in bound.problems:
            return f"the dimension {dimension} can't be used"
    if query.request and (reason := _request_problem(bound, query.request)):
        return reason
    template = bound.templates.get(name)
    if template is None:
        return None
    known = {column.lower() for column in bound.table.columns}
    missing = sorted(
        column
        for column in template.sources
        if column.lower() not in known and not column.startswith("$")
    )
    if missing:
        return f"the table {bound.table.name} has no column {', '.join(missing)}"
    found: dict[str, None] = {}
    for values, columns in _rounds(query, bound, template, defaults):
        found |= dict.fromkeys(counted_defaults(template.filled(values), columns))
    return with_slots(" ".join(found)) or None


def _rounds(
    query: VerifiedQuery,
    bound: Bound,
    template: Template,
    defaults: Iterable[tuple[Column, str]],
) -> Iterator[tuple[Mapping[str, Value], Sequence[tuple[Column, str]]]]:
    """Choose values for the parameters that can show a mistake in the SQL.

    Only the parameters near a column decide about its rows without a value. So the
    columns that have the same ones are judged with these. The others have no value
    then, so a comparison with them can be true or false. To combine all parameters
    would take far more rounds.
    """
    limits = {item.name: item.limits for item in query.parameters if item.type}
    ends = {
        item.name: values
        for item in query.parameters
        if (values := _ends(item, bound, template, limits))
    }
    near = template.near()
    groups: dict[frozenset[str], list[tuple[Column, str]]] = {frozenset(): []}
    for column, rule in defaults:
        names = frozenset(ends.keys() & near.get(column.name.lower(), set()))
        groups.setdefault(names, []).append((column, rule))
    for names, columns in groups.items():
        some = {name: values for name, values in ends.items() if name in names}
        if prod(map(len, some.values())) > 1024:
            # These would take seconds. The two ends of ten parameters are no more.
            some = {name: (values[0], values[-1]) for name, values in some.items()}
        for chosen in product(*some.values()):
            yield dict(zip(some, chosen, strict=True)), columns


def _ends(
    parameter: Parameter,
    bound: Bound,
    template: Template,
    limits: Mapping[str, tuple[float, float]],
) -> Sequence[Value]:
    """List the least and the largest value that a caller can give for a parameter.

    A range that is right with both is right with those in between. But {{x}} <> 2 can
    hold for both and not for 2, and a range from {{x}} to {{x}} + 5 can leave out the
    default of its column for both. So the list also has the values at which a
    comparison turns around, and one between each two of them. The values of a dimension
    have no limits, but none is less than a default that only marks a missing one. Next
    to =, a caller can also mean the missing ones, so that isn't judged.
    """
    defaults = {
        name.lower(): column.default
        for name, column in bound.table.columns.items()
        if not is_least(column)
    }
    turns = template.turns(parameter.name, defaults, limits)
    if parameter.dimension is None:
        return _between(turns, *parameter.limits, is_whole=parameter.type == "integer")
    if not template.is_end(parameter.name):
        return ()
    dimension = bound.dimensions[parameter.dimension]
    if dimension.column.type not in NUMBERS:
        # For a text or a time, such a number means nothing.
        turns = set()
    if dimension.values:
        values = sorted(dimension.values)  # type: ignore[type-var]
        # Without a turn, nothing changes between the first and the last one.
        return values if turns else (values[0], values[-1])
    if dimension.column.type == "STRING":
        return "", chr(maxunicode)
    # This is before each turn, and still a value and not the default.
    low = min(turns, default=inf) - 1 if is_least(dimension.column) else -inf
    return _between(turns, low, inf, is_whole=dimension.column.type in WHOLE)


def _between(
    turns: Iterable[float], low: float, high: float, *, is_whole: bool
) -> list[float]:
    """List two limits, the turns between them, and one value between each two turns."""
    inside = sorted(turn for turn in turns if low <= turn <= high)
    if is_whole:
        inside = [floor(turn) + step for turn in inside for step in (0, 1)]
    else:
        inside += [(one + other) / 2 for one, other in pairwise(inside)]
    return sorted({low, high, *(value for value in inside if low <= value <= high)})


def _request_problem(bound: Bound, request: SavedRequest) -> str | None:
    """Find what no caller of a saved request could put right."""
    grain = request.time.grain
    if grain != "total" and bound.time and grain not in bound.time.grains:
        return (
            f"the time column has whole {bound.time.unit_name}, and it asks for {grain}"
        )
    for item in request.filters:
        try:
            condition(bound.dimensions[item.dimension], item)
        except ValueError as error:
            return f"the filter on {item.dimension}: {error}"
    return None
