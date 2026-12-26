"""Write the first draft of a model from what Pinot knows about a table."""

from collections import Counter
from collections.abc import Iterator, Mapping
import json
import re
from typing import Any

from .loader import TIME_BUCKET
from .patterns import Patterns
from .physical import (
    GROUPABLE,
    NUMBERS,
    Clock,
    Column,
    Table,
    read_table,
    star_trees,
)
from .timeline import GRAIN_MS, Grain

_HEAD = """\
# A draft of a semantic model for the table {table}.
#
# Replace every TODO, and remove what nobody should ask for. Add the names that people
# use for a metric or a dimension as synonyms. Then check the file with
#   mcp-pinot semantic validate FILE
# and set the status to approved. Drafts are not served.
format: pinot.semantic/v0
id: {id}
version: 0.1.0
status: draft
owner: TODO
description: "TODO: what one row stands for."
dataset:
  table: {table}
"""
_TIME = """\
  time:
    column: {column}
    zone: {zone}
"""
_RESOLUTION = """\
    # The schema says that this column only holds the start of each {unit}.
    resolution: {unit}
"""
_BATCH = """\
    # Only for a table that is loaded in whole days, because the newest one counts as
    # complete then. It can also be hour, week or month.
    # batch_grain: day
"""
_LAG = """\
    # How late rows can arrive.
    # completeness_lag: PT15M
"""
_NO_TIME = """\
  # {reason}
"""
_PLAIN = re.compile(r"[A-Za-z_][A-Za-z0-9_.$-]*")
_RESERVED = {"true", "false", "null"}
# The granularities with which a schema says that.
_STARTS: Mapping[str, Grain] = {
    "1:DAYS": "day",
    "DAYS|1": "day",
    "DAYS": "day",
    "1:HOURS": "hour",
    "HOURS|1": "hour",
    "HOURS": "hour",
}


def draft(
    name: str, definition: Mapping[str, Any], patterns: Patterns | None = None
) -> str:
    """Write a model file for a table, from its schema and configs.

    A sum is only proposed where something shows that the column adds up: a star-tree
    or a rollup at ingestion that sums it, or ``patterns`` of reviewed queries.
    """
    name = without_type(name)
    table = read_table(name, definition)
    if table is None:
        raise ValueError(f"Pinot has no table {name}")
    lines = [
        _HEAD.format(id=_id(name, set()), table=_text(name)),
        _time(table, definition),
    ]
    # Dimensions and metrics share their ids, and row_count is one of a metric.
    taken = {"row_count"}
    lines += _dimensions(table, taken)
    patterns = patterns or Patterns()
    lines += _numbers(table, taken, _evidence(table, definition, patterns))
    lines += _usage(table, patterns)
    return "".join(lines)


def without_type(name: str) -> str:
    """Return the name of a table without the _OFFLINE or _REALTIME of one half."""
    return name.removesuffix("_OFFLINE").removesuffix("_REALTIME")


def _time(table: Table, definition: Mapping[str, Any]) -> str:
    named = [
        (config.get("segmentsConfig") or {}).get("timeColumnName")
        for key in ("offline", "realtime")
        if isinstance(config := definition.get(key), dict)
    ]
    column = table.columns.get(next(filter(None, named), ""))
    if column is None:
        return _NO_TIME.format(reason="The table has no time column.")
    if column.clock is None:
        return _NO_TIME.format(
            reason=f"The time column {column.name} doesn't count one unit since 1970, "
            "so it can't be used here."
        )
    unit = _resolution(column.name, column.clock, definition["schema"])
    whole_days = unit == "day" or column.clock.unit == "DAYS"
    zone = "UTC" if whole_days else "UTC  # The zone in which a day begins and ends."
    text = _TIME.format(column=_text(column.name), zone=zone)
    text += _RESOLUTION.format(unit=unit) if unit else ""
    return text + (_LAG if table.is_realtime else _BATCH)


def _resolution(name: str, clock: Clock, schema: Mapping[str, Any]) -> Grain | None:
    """Find out from the schema whether a column only holds starts of days or hours."""
    for spec in schema.get("dateTimeFieldSpecs") or []:
        unit = _STARTS.get(str(spec.get("granularity")))
        if spec["name"] == name and unit and GRAIN_MS[unit] > clock.milliseconds:
            return unit
    return None


def _dimensions(table: Table, taken: set[str]) -> Iterator[str]:
    columns = [
        column
        for column in table.columns.values()
        if not column.is_metric and not column.clock and column.type in GROUPABLE
    ]
    if not columns:
        return
    yield (
        "# Columns to group and filter by. Add lookup: true where callers may list\n"
        "# the values, so that a misspelt value also gets suggestions. Leave it out\n"
        "# for personal data, such as names and email addresses.\n"
        "dimensions:\n"
    )
    for column in columns:
        name = _id(column.name, taken)
        yield f"  - {{id: {name}, column: {_text(column.name)}}}\n"


def _evidence(
    table: Table, definition: Mapping[str, Any], patterns: Patterns
) -> dict[str, list[str]]:
    """Say for each column what shows that its values are added up."""
    found: dict[str, dict[str, None]] = {}

    def note(column: str, why: str) -> None:
        found.setdefault(column.lower(), {})[why] = None

    for part in ("offline", "realtime"):
        config = definition.get(part)
        if not isinstance(config, dict):
            continue
        for tree in star_trees(config, set(table.columns)):
            for pair in tree["aggregations"]:
                if pair["function"] == "SUM":
                    note(pair["column"], "a star-tree")
        ingestion = config.get("ingestionConfig") or {}
        for item in ingestion.get("aggregationConfigs") or []:
            function = str(item.get("aggregationFunction", "")).strip().upper()
            if function.startswith("SUM("):
                note(str(item.get("columnName", "")), "the rollup at ingestion")
        indexing = config.get("tableIndexConfig") or {}
        # Pinot only rolls up the rows of a stream this way, and sums every metric.
        if part == "realtime" and indexing.get("aggregateMetrics") is True:
            for column in table.columns.values():
                if column.is_metric:
                    note(column.name, "the rollup at ingestion")
    for name, count in patterns.summed.items():
        note(name, f"{count} of {patterns.queries} reviewed queries")
    return {name: list(reasons) for name, reasons in found.items()}


def _usage(table: Table, patterns: Patterns) -> Iterator[str]:
    """Suggest what to describe first, from how reviewed queries use the columns."""
    if not patterns.queries:
        return
    names = {name.lower(): name for name in table.columns}
    yield (
        f"# From {patterns.queries} reviewed queries. Give what people use most good\n"
        "# descriptions and synonyms, and consider them for verified_queries.\n"
    )
    uses: tuple[tuple[str, Counter[str]], ...] = (
        ("Grouped by", patterns.grouped),
        ("Filtered by", patterns.filtered),
    )
    for label, counts in uses:
        common = [
            f"{_one_line(names[name])} ({count})"
            for name, count in sorted(counts.items(), key=lambda it: (-it[1], it[0]))
            if name in names
        ][:5]
        if common:
            yield f"#   {label}: {', '.join(common)}\n"


def _one_line(name: str) -> str:
    """Write a column name so that it can't end a comment."""
    return name if _PLAIN.fullmatch(name) else json.dumps(name)


def _numbers(
    table: Table, taken: set[str], evidence: Mapping[str, list[str]]
) -> Iterator[str]:
    """Count the rows, and sum the columns that evidence shows to add up."""
    numbers = [
        column
        for column in table.columns.values()
        if column.type in NUMBERS and column.single_value and not column.clock
    ]
    summed = [column for column in numbers if column.name.lower() in evidence]
    unproven = [
        _one_line(column.name)
        for column in numbers
        if column.is_metric and column.name.lower() not in evidence
    ]
    taken.add("rows")
    named = [(column, _id(f"total_{column.name}", taken)) for column in summed]
    yield (
        "# What Pinot computes. Others are avg, min, max, distinct_count,\n"
        "# distinct_count_hll and percentile_tdigest, and each can have filters.\n"
    )
    if any(column.stores_nulls for column in summed):
        yield (
            "# A sum without any value is null. Add on_empty: zero where that means\n"
            "# 0, such as for refunds.\n"
        )
    if unproven:
        yield (
            "# No sum is proposed for these metric columns, because nothing shows\n"
            "# that they add up. Balances, prices and ratios usually don't:\n"
            f"#   {', '.join(unproven)}\n"
        )
    yield "measures:\n  - {id: rows, aggregation: count}\n"
    for column, name in named:
        yield f"  # Summed by {', '.join(evidence[column.name.lower()])}.\n"
        yield (
            f"  - {{id: {name}_sum, aggregation: sum, column: {_text(column.name)}"
            f"{_missing(column)}}}\n"
        )
    yield (
        "# What people ask for: a measure, a numerator with a denominator, or an\n"
        "# expression of measures and metrics.\n"
        "metrics:\n"
        "  - id: row_count\n"
        '    description: "TODO: what is counted."\n'
        "    measure: rows\n"
    )
    for _, name in named:
        yield (
            f"  - id: {name}\n"
            '    description: "TODO: what this is, and which rows it leaves out."\n'
            f"    measure: {name}_sum\n"
        )


def _missing(column: Column) -> str:
    """Leave out the rows without a value where their default isn't harmless."""
    harmless = column.marks_missing or column.default == 0 or column.stores_nulls
    return "" if harmless else ", missing: skip"


def _id(name: str, taken: set[str]) -> str:
    """Make an id from a name that isn't taken, such as arr_delay from ArrDelay."""
    spaced = re.sub(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", "_", name)
    flat = re.sub(r"[^a-z0-9]+", "_", spaced.lower()).strip("_")[:56]
    is_usable = flat[:1].isalpha() and flat not in {TIME_BUCKET, *_RESERVED}
    base = flat if is_usable else f"c_{flat}"
    chosen, number = base, 1
    while chosen in taken:
        number += 1
        chosen = f"{base}_{number}"
    taken.add(chosen)
    return chosen


def _text(value: str) -> str:
    """Write a name in YAML, in quotes if it could be read as something else."""
    if _PLAIN.fullmatch(value) and value.lower() not in _RESERVED:
        return value
    return "'" + value.replace("'", "''") + "'"
