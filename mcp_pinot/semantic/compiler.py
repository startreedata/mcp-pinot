"""Write the SQL for a question whose names, values and time are settled.

The SQL is for the single-stage engine. Everything in it that a caller chose is a typed
literal. Averages, ratios and anything else that is computed from several aggregates is
left to the layer, which knows what to do without rows.
"""

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC

from .binding import Bound, BoundDimension, BoundMeasure, BoundTime
from .conditions import present
from .loader import TIME_BUCKET
from .physical import Clock, Column, literal, quote
from .timeline import DAY, GRAIN_MS, HOUR, bucket_start, format_offset, zone_offsets
from .windows import Coverage, Window

# The parts of a measure: a number, how many rows it comes from, and how many rows
# match the filters of the measure, with or without a value.
VALUE, ROWS, MATCHING = "value", "rows", "matching"
# Stands for a count of all rows in place of a measure. No id has a capital letter.
ALL = "ALL"
_FUNCTIONS = {
    "sum": "SUM",
    "avg": "SUM",
    "min": "MIN",
    "max": "MAX",
    "distinct_count": "DISTINCTCOUNT",
}
_MINUTES = {"5m": 5, "15m": 15}
_MILLISECONDS = Clock("MILLISECONDS", 1, 1)
DEFAULT_LOG2M, DEFAULT_COMPRESSION = 12, 100


@dataclass(frozen=True, slots=True)
class Key:
    """A column to group by: the start of a time bucket, or a dimension.

    ``holds`` is the column that holds the starts of the buckets, if one does.
    """

    name: str
    sql: str
    alias: str
    dimension: BoundDimension | None = None
    clock: Clock | None = None
    holds: str = ""


@dataclass(frozen=True, slots=True)
class Statement:
    """SQL, and where to find each key and each part of a measure in its rows."""

    sql: str
    columns: tuple[str, ...]
    keys: tuple[Key, ...]
    parts: Mapping[tuple[str, str], int]
    limit: int
    # Internal counts of missing values in groups that must keep them apart.
    missing: tuple[tuple[BoundDimension, int], ...] = ()


def missing_count(item: BoundDimension, required: frozenset[str]) -> str:
    """Count missing rows only where they could merge with a real group."""
    if (
        item.column.stores_nulls
        and not item.column.marks_missing
        and not (item.column.single_value and item.column.name in required)
        and not item.default_is_label
        and item.spec.missing != "keep"
    ):
        return f"COUNT(*) FILTER (WHERE {quote(item.column.name)} IS NULL)"
    return ""


def select(
    bound: Bound,
    measures: Sequence[str],
    dimensions: Sequence[BoundDimension],
    window: Window | None,
    conditions: Sequence[str],
    limit: int,
    order: Sequence[tuple[str, bool]] = (),
    count_rows: bool = False,
    required: frozenset[str] = frozenset(),
) -> Statement:
    """Write one aggregation over the rows of a window.

    ``order`` names the keys to sort by first, and whether to sort them down. All other
    keys follow. With every key in the order, the groups that Pinot trims are never
    among those that the LIMIT asks for. ``count_rows`` adds a count of all rows.
    ``required`` names columns that the request filters require to have a value.
    """
    taken = {column.lower() for column in bound.table.columns}
    keys: list[Key] = []
    if window and window.grain and bound.time:
        keys.append(_bucket(bound.time, window, _pick(TIME_BUCKET, taken)))
    for dimension in dimensions:
        # An alias may be the name of its own column, but not of another one.
        others = taken - {dimension.column.name.lower()}
        alias = _pick(dimension.spec.id, others)
        taken.add(alias.lower())
        sql = quote(dimension.column.name)
        keys.append(Key(dimension.spec.id, sql, alias, dimension))
    names = [key.alias for key in keys]
    items = [f"{key.sql} AS {quote(key.alias)}" for key in keys]
    parts: dict[tuple[str, str], int] = {}
    seen: dict[str, int] = {}
    wanted = [
        (name, part, sql)
        for name in measures
        for part, sql in _aggregates(bound.measures[name])
    ]
    if count_rows:
        wanted.append((ALL, ROWS, "COUNT(*)"))

    def aggregate(sql: str, alias: str) -> int:
        if sql not in seen:
            seen[sql] = len(items)
            names.append(_pick(alias, taken))
            items.append(f"{sql} AS {quote(names[-1])}")
        return seen[sql]

    for name, part, sql in wanted:
        parts[name, part] = aggregate(sql, name if part == VALUE else f"{name}_{part}")
    # A group-count probe has no measures and never returns groups to the caller.
    # A redundant FILTER can turn a star-tree query into a mixed scan.
    required = required | bound.present_by_default
    missing = tuple(
        (item, aggregate(check, f"{item.spec.id}_missing"))
        for item in dimensions
        if measures and (check := missing_count(item, required))
    )
    lines = [
        "SELECT " + ",\n       ".join(items),
        f"FROM {quote(bound.table.name)}",
        where([*window_conditions(bound.time, window), *conditions]),
    ]
    if keys:
        by_name = {key.name: key for key in keys}
        ranks = dict(order)
        ranks |= {key.name: False for key in keys if key.name not in ranks}
        lines += [
            f"GROUP BY {', '.join(key.sql for key in keys)}",
            "ORDER BY "
            + ", ".join(
                by_name[name].sql + (" DESC" if down else "")
                for name, down in ranks.items()
            ),
        ]
    lines.append(f"LIMIT {limit}")
    sql = "\n".join(filter(None, lines))
    return Statement(sql, tuple(names), tuple(keys), parts, limit, missing)


def where(conditions: Sequence[str]) -> str:
    """Join conditions into a WHERE clause, or return nothing without any."""
    unique = dict.fromkeys(filter(None, conditions))
    return "WHERE " + "\n  AND ".join(unique) if unique else ""


def time_conditions(
    time: BoundTime | None, coverage: Coverage | None, window: Window | None
) -> list[str]:
    """Bound the time by a window, or else by the end of the data to go back to."""
    if window is None and time and coverage and coverage.is_held:
        return [_before(time, coverage.through)]
    return window_conditions(time, window)


def _before(time: BoundTime, end: int) -> str:
    """Write the condition for rows before a time, or without a time."""
    column, edge = time.column, time.clock.edge(end)
    name = quote(column.name)
    text = f"{name} < {edge}"
    is_late = isinstance(column.default, int) and column.default >= edge
    if not (time.has_time or is_late):
        return text
    # The default can be the time of other rows, too.
    is_missing = "IS NULL" if column.stores_nulls else f"= {column.default}"
    return f"({text} OR {name} {is_missing})"


def window_conditions(time: BoundTime | None, window: Window | None) -> list[str]:
    """Bound the time by literals in the unit that the column stores."""
    if time is None or window is None:
        return []
    column, clock = time.column, time.clock
    for grain in ("day", "hour"):
        held = time.buckets.get(grain)
        ends = (window.start, window.end)
        if held and held.clock and all(end % GRAIN_MS[grain] == 0 for end in ends):
            column, clock = held, held.clock
            break
    name = quote(column.name)
    first, last = clock.edge(window.start), clock.edge(window.end)
    rules = [f"{name} >= {first}", f"{name} < {last}"]
    if isinstance(column.default, int) and first <= column.default < last:
        rules.append(present(column))
    if time.has_time:
        rules.append(time.has_time)
    return rules


def _bucket(time: BoundTime, window: Window, alias: str) -> Key:
    """Write the start of a row's bucket, and tell in which unit it comes back."""
    grain = window.grain
    if grain is None:
        raise ValueError("a window without a grain has no buckets")
    first = bucket_start(window.start, grain, window.zone)
    # The clock may change in the very moment in which the first bucket starts, for a
    # day without a midnight. A fixed offset would get that day wrong.
    offsets = zone_offsets(first - 1, window.end, window.zone)
    # The coarsest column that still tells the buckets apart has the fewest values.
    held = [(DAY, time.buckets.get("day")), (HOUR, time.buckets.get("hour"))]
    held.append((time.unit, time.column))
    for size, column in held:
        if (
            column is not None
            and GRAIN_MS[grain] >= size
            and all(offset % size == 0 for offset in offsets)
        ):
            break
    else:
        raise ValueError("the time column can't be split like this")
    clock = column.clock or time.clock
    if GRAIN_MS[grain] == size and grain in {"hour", "day"}:
        # The column holds the starts of the buckets already.
        name = quote(column.name)
        sql = f"CAST({name} AS LONG)" if clock.is_timestamp else name
        return Key(TIME_BUCKET, sql, alias, clock=clock, holds=column.name)
    whole_hours = all(offset % HOUR == 0 for offset in offsets)
    if window.zone is UTC or (grain == "hour" and whole_hours):
        zone = "UTC"
    elif len(offsets) == 1:
        # Pinot may have older rules for a zone, but it can't get an offset wrong.
        zone = format_offset(*offsets)
    else:
        zone = window.zone_name
    sql = _truncate(quote(column.name), clock, grain, zone)
    return Key(TIME_BUCKET, sql, alias, clock=_MILLISECONDS)


def _truncate(name: str, clock: Clock, grain: str, zone: str) -> str:
    if grain in _MINUTES:
        return (
            f"DATETIMECONVERT({name}, '1:{clock.unit}:EPOCH', '1:MILLISECONDS:EPOCH', "
            f"'{_MINUTES[grain]}:MINUTES')"
        )
    unit = grain.upper()
    if zone != "UTC" or clock.unit != "MILLISECONDS":
        return (
            f"DATETRUNC('{unit}', {name}, '{clock.unit}', {literal(zone, 'STRING')}, "
            "'MILLISECONDS')"
        )
    # Pinot returns a TIMESTAMP as text in the zone of its server. A column that counts
    # milliseconds turns into one, too, if it has a timestamp index.
    return f"CAST(DATETRUNC('{unit}', {name}) AS LONG)"


def _aggregates(measure: BoundMeasure) -> Iterator[tuple[str, str]]:
    """List the aggregates that a measure needs."""
    spec, rows = measure.spec, _filter(measure.condition)
    if measure.column is None:
        yield ROWS, f"COUNT(*){rows}"
        return
    name = quote(measure.column.name)
    if spec.aggregation == "distinct_count_hll":
        name = sketched(measure.column)
        yield VALUE, f"DISTINCTCOUNTHLL({name}, {spec.log2m or DEFAULT_LOG2M}){rows}"
    elif spec.aggregation == "percentile_tdigest":
        compression = spec.compression or DEFAULT_COMPRESSION
        yield (
            VALUE,
            f"PERCENTILETDIGEST({name}, {spec.percentile:.15g}, {compression}){rows}",
        )
    else:
        yield VALUE, f"{_FUNCTIONS[spec.aggregation]}({name}){rows}"
    if not spec.aggregation.startswith("distinct"):
        yield ROWS, f"COUNT(*){rows}"
    if spec.aggregation == "sum":
        yield MATCHING, f"COUNT(*){_filter(measure.matching)}"


def sketched(column: Column) -> str:
    """Write the values of a column for a sketch, which takes no decimals."""
    name = quote(column.name)
    return f"CAST({name} AS STRING)" if column.type == "BIG_DECIMAL" else name


def _filter(condition: str) -> str:
    return f" FILTER (WHERE {condition})" if condition else ""


def _pick(name: str, taken: set[str]) -> str:
    """Choose an alias that isn't the name of a column or of another alias."""
    alias, number = name, 1
    while alias.lower() in taken:
        number += 1
        alias = f"{name}_{number}"
    taken.add(alias.lower())
    return alias


def times(time: BoundTime, now: int) -> str:
    """Write the condition for the rows whose time is known and not in the future."""
    column, name = time.column, quote(time.column.name)
    rules = [f"{name} < {time.clock.edge(now + 1)}"]
    if column.default is not None:
        # Without null vectors, nobody can tell a real time from the same default.
        default = literal(column.default, column.type)
        rules.append(present(column) or f"{name} <> {default}")
    if time.has_time:
        rules.append(time.has_time)
    return " AND ".join(rules)
