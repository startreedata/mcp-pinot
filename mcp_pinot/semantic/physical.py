"""What Pinot says about a table: columns, types and how a missing value is stored."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import tzinfo
from decimal import Decimal, InvalidOperation
import json
import math
import re
import sys
from typing import Any

from .timeline import DAY, HOUR, MINUTE, SECOND, UTC, parse_instant

type Value = bool | int | float | Decimal | str

WHOLE = {"INT": 32, "LONG": 64}
_FRACTIONS = {"FLOAT", "DOUBLE", "BIG_DECIMAL"}
NUMBERS = {*WHOLE, *_FRACTIONS}
GROUPABLE = {*NUMBERS, "BOOLEAN", "TIMESTAMP", "STRING"}

# How many milliseconds one unit of an epoch column has, or how many of its units
# one millisecond has.
_UNITS: dict[str, tuple[int, int]] = {
    "NANOSECONDS": (1, 1_000_000),
    "MICROSECONDS": (1, 1_000),
    "MILLISECONDS": (1, 1),
    "SECONDS": (SECOND, 1),
    "MINUTES": (MINUTE, 1),
    "HOURS": (HOUR, 1),
    "DAYS": (DAY, 1),
}
# The years in which Pinot takes the default of a table's time column for a time.
_FIRST_KEPT, _LAST_KEPT = (parse_instant(f"{year}-01-01", UTC) for year in (1971, 2071))
# JSON has no number for these, so Pinot writes them as text.
_NOT_FINITE = {"inf": "Infinity", "-inf": "-Infinity", "nan": "NaN"}
_WHOLE_NUMBER = re.compile(r"[-+]?\d{1,20}")
_LARGEST = {"FLOAT": 3.4028234663852886e38, "DOUBLE": sys.float_info.max}


@dataclass(frozen=True, slots=True)
class Clock:
    """How a date-time column stores an instant: as a number of units since 1970."""

    unit: str
    milliseconds: int
    per_millisecond: int
    is_timestamp: bool = False

    def edge(self, instant: int) -> int:
        """Return the first stored unit that doesn't start before an instant."""
        return -(-instant * self.per_millisecond // self.milliseconds)

    def instant(self, value: float) -> int:
        """Return the instant at which a stored unit starts."""
        return int(value * self.milliseconds // self.per_millisecond)


@dataclass(frozen=True, slots=True)
class Column:
    """One column as the schema and the table config describe it.

    With ``hides_default``, a missing value is stored as a default that can't be read
    from the schema, so any value may be it. With ``segment_partitioned``, a part of
    the table claims that no value is in two segments. Pinot doesn't check that, and
    adds up the distinct counts of the segments.
    """

    name: str
    type: str
    single_value: bool
    default: Value | None
    is_metric: bool
    stores_nulls: bool
    clock: Clock | None = None
    hides_default: bool = False
    segment_partitioned: bool = False

    @property
    def marks_missing(self) -> bool:
        """Tell whether the stored default can only mean that a value is missing."""
        return (
            (self.type in WHOLE and self.default == -(2 ** (WHOLE[self.type] - 1)))
            or (self.type in {"FLOAT", "DOUBLE"} and self.default == -math.inf)
            or (self.type == "STRING" and self.default == "null")
            or (self.type == "TIMESTAMP" and self.default == 0)
        )


@dataclass(frozen=True, slots=True)
class Table:
    """The facts about one table that a model relies on."""

    name: str
    columns: Mapping[str, Column]
    is_upsert: bool
    is_realtime: bool
    # Per part ("offline", "realtime"): the indexes of each column and the star-trees,
    # as read_table sanitized them. See forecast.py.
    parts: Mapping[str, Mapping[str, Any]] = field(
        default_factory=dict, repr=False, compare=False
    )

    def misspelled(self, name: str) -> str | None:
        """Find the column that differs from a name only in case."""
        return next(
            (column for column in self.columns if column.lower() == name.lower()), None
        )


_KINDS_OF_COLUMNS = (
    "dimensionFieldSpecs",
    "metricFieldSpecs",
    "dateTimeFieldSpecs",
    "complexFieldSpecs",
)


def read_table(name: str, payload: Mapping[str, Any] | None) -> Table | None:
    """Read a controller's answer to /tableConfigs/{table}."""
    payload = payload or {}
    configs = [
        config
        for key in ("offline", "realtime")
        if isinstance(config := payload.get(key), dict)
    ]
    schema = payload.get("schema")
    if not configs or not isinstance(schema, dict):
        return None
    by_column = schema.get("enableColumnBasedNullHandling") is True
    table_nulls = all(
        _truthy((config.get("tableIndexConfig") or {}).get("nullHandlingEnabled"))
        for config in configs
    )
    partitioned = _segment_partitioned(configs)
    columns: dict[str, Column] = {}
    times = [*(schema.get("dateTimeFieldSpecs") or []), *_older_time(schema)]
    schema = {**schema, "dateTimeFieldSpecs": times}
    for kind in _KINDS_OF_COLUMNS:
        for spec in schema.get(kind) or []:
            data_type = str(spec.get("dataType", "")).upper()
            is_metric = kind == "metricFieldSpecs"
            written = spec.get("defaultNullValue")
            default = _default(data_type, is_metric, written)
            columns[spec["name"]] = Column(
                name=spec["name"],
                type=data_type,
                single_value=spec.get("singleValueField", True) is not False,
                default=default,
                is_metric=is_metric,
                stores_nulls=(
                    not _truthy(spec.get("notNull")) if by_column else table_nulls
                ),
                clock=(
                    _clock(data_type, str(spec.get("format", "")))
                    if kind == "dateTimeFieldSpecs"
                    else None
                ),
                hides_default=written is not None and default is None,
                segment_partitioned=spec["name"] in partitioned,
            )
    for config in configs:
        own = (config.get("segmentsConfig") or {}).get("timeColumnName")
        if own in columns:
            columns[own] = _own_time(columns[own])
    return Table(
        name=name,
        columns=columns,
        is_upsert=any(
            str((config.get("upsertConfig") or {}).get("mode", "NONE")).upper()
            != "NONE"
            for config in configs
        ),
        is_realtime=isinstance(payload.get("realtime"), dict),
        parts=_parts(payload, columns),
    )


def _segment_partitioned(configs: Sequence[Mapping[str, Any]]) -> set[str]:
    """Name the columns that any part of the table marks isSegmentPartitioned."""
    return {
        spec["name"]
        for config in configs
        for spec in _listed(config.get("fieldConfigList"))
        if isinstance(spec, dict)
        and isinstance(spec.get("name"), str)
        and isinstance(properties := spec.get("properties"), dict)
        and _truthy(properties.get("isSegmentPartitioned"))
    }


# Each index's column list and optional per-column settings in tableIndexConfig.
_INDEX_COLUMNS = (
    ("inverted", "invertedIndexColumns", None),
    ("range", "rangeIndexColumns", None),
    ("bloom_filter", "bloomFilterColumns", "bloomFilterConfigs"),
    ("json", "jsonIndexColumns", "jsonIndexConfigs"),
    ("no_dictionary", "noDictionaryColumns", "noDictionaryConfig"),
    ("sorted", "sortedColumn", None),
)


def column_indexes(config: Mapping[str, Any]) -> dict[str, set[str]]:
    """Find the indexes on each column in one part of the table."""
    found: dict[str, set[str]] = {}

    def add(column: object, index: str) -> None:
        if isinstance(column, str) and index:
            found.setdefault(column, set()).add(index.lower())

    indexing = config.get("tableIndexConfig") or {}
    for index, key, config_key in _INDEX_COLUMNS:
        # Pinot uses the list as a fallback for columns without their own settings.
        configured = indexing.get(config_key) if config_key else None
        by_column = configured if isinstance(configured, dict) else {}
        for column in _listed(indexing.get(key)):
            if isinstance(column, str) and column not in by_column:
                add(column, index)
        for column, settings in by_column.items():
            # noDictionaryConfig maps raw columns to compression codecs.
            if index == "no_dictionary" or (
                isinstance(settings, dict) and settings.get("disabled") is not True
            ):
                add(column, index)
    for spec in _listed(config.get("fieldConfigList")):
        if not isinstance(spec, dict):
            continue
        name = spec.get("name")
        if str(spec.get("encodingType", "")).upper() == "RAW":
            add(name, "no_dictionary")
        for kind in [spec.get("indexType"), *_listed(spec.get("indexTypes"))]:
            add(name, str(kind or ""))
        named = spec.get("indexes")
        for index, settings in (named if isinstance(named, dict) else {}).items():
            if not (isinstance(settings, dict) and settings.get("disabled") is True):
                add(name, str(index))
    return found


def star_trees(config: Mapping[str, Any], used: set[str]) -> list[dict[str, Any]]:
    """Describe the star-trees of one part that hold a column the model uses.

    A tree is its dimensions in split order, and its aggregations: a function, a
    column and the parameters of the function. How it is stored is left out.
    """
    indexing = config.get("tableIndexConfig") or {}
    trees: list[dict[str, Any]] = []
    for tree in _listed(indexing.get("starTreeIndexConfigs")):
        if not isinstance(tree, dict):
            continue
        dimensions = [str(name) for name in _listed(tree.get("dimensionsSplitOrder"))]
        aggregations: dict[tuple[str, str], dict[str, Any]] = {}
        for pair in _listed(tree.get("functionColumnPairs")):
            function, _, column = str(pair).partition("__")
            aggregations[function.upper(), column] = {}
        for item in _listed(tree.get("aggregationConfigs")):
            if isinstance(item, dict):
                function = str(item.get("aggregationFunction", "")).upper()
                column = str(item.get("columnName", ""))
                aggregations[function, column] = _parameters(
                    item.get("functionParameters")
                )
        if used.isdisjoint({*dimensions, *(column for _, column in aggregations)}):
            continue
        trees.append(
            {
                "dimensions": dimensions,
                "aggregations": [
                    {"function": function, "column": column, "parameters": given}
                    for (function, column), given in sorted(aggregations.items())
                ],
            }
        )
    return sorted(trees, key=lambda tree: json.dumps(tree, sort_keys=True))


def _parameters(value: object) -> dict[str, Any]:
    if not isinstance(value, dict):
        return {}
    return {
        str(key): value[key]
        for key in sorted(value, key=str)
        if isinstance(value[key], str | int | float | bool)
    }


def _listed(value: object) -> list[Any]:
    if isinstance(value, list):
        return value
    return [] if value is None else [value]


def _parts(
    payload: Mapping[str, Any], columns: Mapping[str, Column]
) -> dict[str, dict[str, Any]]:
    """Keep only the indexes and star-trees of each part, never the config itself."""
    parts: dict[str, dict[str, Any]] = {}
    for key in ("offline", "realtime"):
        config = payload.get(key)
        if not isinstance(config, dict):
            continue
        try:
            parts[key] = {
                "indexes": {
                    column: sorted(kinds)
                    for column, kinds in column_indexes(config).items()
                },
                "star_trees": star_trees(config, {*columns, "*"}),
                "time_column": (config.get("segmentsConfig") or {}).get(
                    "timeColumnName"
                ),
            }
        except (AttributeError, TypeError, ValueError):
            parts[key] = {"indexes": {}, "star_trees": []}
    return parts


def _own_time(column: Column) -> Column:
    """Read the time column by which Pinot manages the segments of a table.

    It needs a time in every row. If the default isn't one, Pinot stores the time at
    which it began to load the segment (NullValueTransformerUtils.getDefaultTimeValue),
    so a missing time has no value of its own.
    """
    default, clock = column.default, column.clock
    if (
        clock is not None
        and isinstance(default, int)
        and _FIRST_KEPT <= clock.instant(default) <= _LAST_KEPT
    ):
        return column
    return replace(column, default=None)


def _older_time(schema: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Read the time column of a schema from before there were date-time columns."""
    older = schema.get("timeFieldSpec") or {}
    spec = older.get("outgoingGranularitySpec") or older.get("incomingGranularitySpec")
    if not spec:
        return []
    size, unit = spec.get("timeUnitSize", 1), spec.get("timeType", "")
    written = f"{size}:{unit}:{spec.get('timeFormat', 'EPOCH')}"
    default = older.get("defaultNullValue")
    return [{**spec, "format": written, "defaultNullValue": default}]


def _truthy(value: object) -> bool:
    return value is True or (isinstance(value, str) and value.lower() == "true")


def _default(data_type: str, is_metric: bool, written: object) -> Value | None:
    """Return what Pinot stores for a missing value (FieldSpec.getDefaultNullValue).

    Returns None if the schema doesn't tell.
    """
    if written is not None:
        if data_type == "TIMESTAMP":
            # The controller writes it in its own time zone, and doesn't say in which.
            return None
        try:
            return coerce(written, data_type)
        except ValueError:
            return None
    if data_type in WHOLE:
        return 0 if is_metric else -(2 ** (WHOLE[data_type] - 1))
    if data_type in {"FLOAT", "DOUBLE"}:
        return 0.0 if is_metric else -math.inf
    others: dict[str, Value] = {
        "BIG_DECIMAL": Decimal(0),
        "BOOLEAN": False,
        "TIMESTAMP": 0,
        "STRING": "null",
        "JSON": "null",
    }
    return others.get(data_type)


def _clock(data_type: str, written: str) -> Clock | None:
    """Read a date-time format such as 1:DAYS:EPOCH, EPOCH|SECONDS|1 or TIMESTAMP."""
    if data_type == "TIMESTAMP":
        return Clock("MILLISECONDS", 1, 1, is_timestamp=True)
    if data_type not in WHOLE:
        return None
    if "|" in written or written in {"EPOCH", "TIMESTAMP"}:
        kind, unit, size = (*written.split("|"), "", "")[:3]
    else:
        size, unit, kind = (*written.split(":"), "", "", "")[:3]
    if kind == "TIMESTAMP":
        # Pinot counts milliseconds then, whatever unit is written there.
        return Clock("MILLISECONDS", 1, 1)
    if kind != "EPOCH" or (size or "1") != "1":
        return None
    scale = _UNITS.get((unit or "MILLISECONDS").upper())
    return Clock((unit or "MILLISECONDS").upper(), *scale) if scale else None


def coerce(value: object, data_type: str, zone: tzinfo = UTC) -> Value:
    """Bring a value to a column's type, or say why that isn't possible.

    A time without an offset is one in ``zone``.
    """
    if data_type == "STRING" and isinstance(value, str):
        return value
    if data_type == "STRING" and type(value) is int:
        return str(value)
    if data_type == "BOOLEAN":
        if isinstance(value, bool):
            return value
        if str(value).lower() in {"true", "false", "1", "0"}:
            return str(value).lower() in {"true", "1"}
    if data_type in WHOLE and not isinstance(value, bool):
        text = str(value).removesuffix(".0")
        if _WHOLE_NUMBER.fullmatch(text):
            number = int(text)
            if -(2 ** (WHOLE[data_type] - 1)) <= number < 2 ** (WHOLE[data_type] - 1):
                return number
    if data_type in _FRACTIONS and not isinstance(value, bool):
        try:
            decimal = Decimal(str(value))
        except InvalidOperation:
            decimal = Decimal("NaN")
        if data_type == "BIG_DECIMAL":
            if is_writable(decimal):
                return decimal
        elif decimal.is_infinite() or (
            decimal.is_finite() and abs(float(decimal)) <= _LARGEST[data_type]
        ):
            return float(decimal)
    if data_type == "TIMESTAMP":
        if type(value) is int:
            return value
        if isinstance(value, str):
            return parse_instant(value, zone)
    if data_type == "STRING":
        # In a model file, 1.10 without quotes is the number 1.1.
        written = shown_value(value)  # type: ignore[arg-type]
        raise ValueError(f"{written} is not a text. Put it in quotes, as it is stored")
    article = "an" if data_type.startswith("I") else "a"
    hint = "; write true or false" if data_type == "BOOLEAN" else ""
    raise ValueError(f"{_shown(value)} is not {article} {data_type} value{hint}")


def is_writable(number: Decimal) -> bool:
    """Tell whether a number has at most some 50 digits when they are written out."""
    exponent = number.as_tuple().exponent
    return isinstance(exponent, int) and exponent > -50 and number.adjusted() < 50


def literal(value: Value, data_type: str) -> str:
    """Write a value as a literal of Pinot SQL."""
    if data_type == "STRING":
        # In a literal, two quotes stand for one. By default, Pinot applies that twice,
        # so a text with two quotes in a row is joined from parts without such a pair.
        return _joined(re.split(r"(?<=')(?=')", str(value)))
    if data_type == "BOOLEAN":
        return "true" if value else "false"
    if isinstance(value, float) and math.isinf(value):
        return f"'{shown_value(value)}'"
    if isinstance(value, Decimal):
        # Pinot reads a plain number as a LONG or a DOUBLE, and a text as it is.
        is_long = value == value.to_integral_value() and abs(value) < 2**63
        return str(int(value)) if is_long else f"'{value:f}'"
    return repr(value)


def _joined(parts: Sequence[str]) -> str:
    """Write a text that Pinot joins from its parts before a query runs."""
    if len(parts) == 1:
        return "'" + parts[0].replace("'", "''") + "'"
    half = len(parts) // 2
    return f"CONCAT({_joined(parts[:half])}, {_joined(parts[half:])}, '')"


def shown_value(value: Value | None) -> str:
    """Write a stored value for a person, the way Pinot does.

    None stands for a default that isn't known.
    """
    if value is None:
        return "a value that isn't known here"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        return _NOT_FINITE.get(str(value), str(value))
    return _shown(value) if isinstance(value, str) else str(value)


def as_json(value: Value | None) -> Value | None:
    """Write a value the way Pinot returns it, with text for what isn't in JSON."""
    if isinstance(value, float) and not math.isfinite(value):
        return shown_value(value)
    return f"{value:f}" if isinstance(value, Decimal) else value


def quote(name: str) -> str:
    """Write a column or an alias as an identifier of Pinot SQL."""
    return '"' + name.replace('"', '""') + '"'


def _shown(value: object) -> str:
    text = str(value)
    return repr(text if len(text) <= 60 else text[:59] + "…")
