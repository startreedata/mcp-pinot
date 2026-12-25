"""A stand-in for Pinot that runs the SQL of the semantic layer on SQLite.

Tests with it compare numbers with numbers, not SQL with SQL. Where the two databases
differ, it does what Pinot does: a missing value is stored as the default of its column,
an aggregate of no rows returns what Pinot returns, a query without a LIMIT returns ten
rows, a CASE has no NULL, LIKE has its own rules, times are truncated in a zone, a
decimal keeps all of its digits, and two quotes in a text stand for one twice.

It can't do all of it. It has no columns with several values per row, and times come
back in UTC.
"""

from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta, timezone, tzinfo
from decimal import Decimal
from fractions import Fraction
import json
import math
from pathlib import Path
import random
import re
import sqlite3
from tempfile import TemporaryDirectory
from threading import Lock
from typing import Any
from weakref import finalize
from zoneinfo import ZoneInfo

from pinotdb import DataError, NativeQueryResult
from pinotdb.native import decode_query_response
import sqlglot
from sqlglot import exp

from mcp_pinot.pinot_client import MalformedAnswerError
from mcp_pinot.semantic.loader import load_models
from mcp_pinot.semantic.service import Service

type Row = Mapping[str, Any]

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MINUTE, HOUR, DAY = 60_000, 3_600_000, 86_400_000
_UNITS = {
    "NANOSECONDS": Fraction(1, 1_000_000),
    "MICROSECONDS": Fraction(1, 1000),
    "MILLISECONDS": 1,
    "SECONDS": 1000,
    "MINUTES": MINUTE,
    "HOURS": HOUR,
    "DAYS": DAY,
}
_SMALLEST = {"INT": -(2**31), "LONG": -(2**63), "DOUBLE": -math.inf, "FLOAT": -math.inf}
# The zone in which the controller writes a default that is a time, without saying so.
_HOME = timezone(timedelta(hours=-7))
# What Pinot returns for an aggregate of no rows, and its type.
_AGGREGATES: dict[str, tuple[str, Any]] = {
    "COUNT": ("LONG", 0),
    "SUM": ("DOUBLE", 0.0),
    "MIN": ("DOUBLE", "Infinity"),
    "MAX": ("DOUBLE", "-Infinity"),
    "AVG": ("DOUBLE", "-Infinity"),
    "DISTINCTCOUNT": ("INT", 0),
    "DISTINCTCOUNTHLL": ("LONG", 0),
    "PERCENTILETDIGEST": ("DOUBLE", "NaN"),
}


def ms(text: str) -> int:
    """Read an ISO time, in UTC unless it says otherwise, as milliseconds since 1970."""
    at = datetime.fromisoformat(text)
    at = at if at.tzinfo else at.replace(tzinfo=UTC)
    return (at - EPOCH) // timedelta(milliseconds=1)


def table(
    name: str,
    dimensions: Mapping[str, Any] | None = None,
    metrics: Mapping[str, Any] | None = None,
    times: Mapping[str, Any] | None = None,
    *,
    nulls: bool = True,
    parts: Sequence[str] = ("offline",),
    **config: Any,
) -> dict[str, Any]:
    """Write what the controller says about a table.

    A column is given by its type, or by a field spec. ``nulls`` keeps null vectors, and
    ``config`` is more of the table config, such as ``upsertConfig``.
    """

    def specs(columns: Mapping[str, Any] | None, **more: Any) -> list[dict[str, Any]]:
        return [
            {"name": column, **more}
            | (_written(spec) if isinstance(spec, dict) else {"dataType": spec})
            for column, spec in (columns or {}).items()
        ]

    schema = {
        "schemaName": name,
        "dimensionFieldSpecs": specs(dimensions),
        "metricFieldSpecs": specs(metrics),
        "dateTimeFieldSpecs": specs(times, granularity="1:MILLISECONDS"),
    }
    half = {
        "segmentsConfig": {"timeColumnName": next(iter(times or {}), None)},
        "tableIndexConfig": {"nullHandlingEnabled": nulls},
        **config,
    }
    return {
        "tableName": name,
        "schema": schema,
        **{part: {"tableName": f"{name}_{part.upper()}", **half} for part in parts},
    }


def _written(spec: Row) -> Row:
    """Write a field spec as the controller does, with a time as a text."""
    default = spec.get("defaultNullValue")
    if spec["dataType"] != "TIMESTAMP" or default is None:
        return spec
    if default == 0:
        # Every column of this type has that default, so the controller leaves it out.
        return {key: spec[key] for key in spec if key != "defaultNullValue"}
    return {**spec, "defaultNullValue": _time_text(default, _HOME)}


@dataclass(frozen=True)
class Query:
    """A statement that the layer sent."""

    sql: str
    table: str
    options: Sequence[str]
    timeout_ms: int
    request_id: str


@dataclass
class FakePinot:
    """The ``Pinot`` protocol of the layer, on tables in memory."""

    # A definition can be an exception, for a controller that doesn't answer.
    definitions: dict[str, Any] = field(default_factory=dict)
    hidden: set[str] = field(default_factory=set)
    queries: list[Query] = field(default_factory=list)
    # Changes the payload of an answer, or raises what the HTTP client would.
    tamper: Callable[[str, dict[str, Any]], None] = lambda sql, payload: None
    lowers_limit_to: int | None = None
    fresh: int | None = None
    database: str = ""
    # When Pinot loads the rows. A row that has no time gets this one, if it is the time
    # by which Pinot manages the segments.
    loaded: int = field(default_factory=lambda: END)

    def __post_init__(self) -> None:
        self._lock = Lock()
        self._types: dict[str, dict[str, str]] = {}
        # The tables for which the broker has nobody to ask.
        self._empty: set[str] = set()
        self._db = sqlite3.connect(":memory:", check_same_thread=False)
        finalize(self, self._db.close)
        # Without this, SQLite takes an unknown column in quotes for a text.
        self._db.setconfig(sqlite3.SQLITE_DBCONFIG_DQS_DML, False)
        self._db.create_function("DATETRUNC", -1, _truncate, deterministic=True)
        self._db.create_function("DATETIMECONVERT", 4, _convert, deterministic=True)
        self._db.create_function("TODATETIME", -1, _write_date, deterministic=True)
        self._db.create_function("LIKE", 2, _like, deterministic=True)
        self._db.create_function("ARRAYLENGTH", 1, lambda value: 1, deterministic=True)
        for name, choose in {"GREATEST": max, "LEAST": min}.items():
            self._db.create_function(name, -1, choose, deterministic=True)
        self._db.create_function("CONCAT", 3, _concat, deterministic=True)
        self._db.create_collation("BIG_DECIMAL", _compare)
        self._db.create_aggregate("SUM", 1, _Sum)
        self._db.create_aggregate("DISTINCTCOUNT", 1, _Distinct)
        self._db.create_aggregate("DISTINCTCOUNTHLL", 2, _Distinct)
        self._db.create_aggregate("PERCENTILETDIGEST", 3, _Percentile)

    def add(
        self,
        definition: dict[str, Any],
        rows: Iterable[Row],
        realtime: Iterable[Row] = (),
        replaced: Iterable[Row] = (),
    ) -> None:
        """Create a table. A column that a row doesn't have, or has as None, is missing.

        ``realtime`` are the rows of the second half of a hybrid table. ``replaced`` are
        those of a table with upserts that only the option skipUpsert still shows.
        """
        name, schema = definition["tableName"], definition["schema"]
        self.definitions[name] = definition
        config = definition.get("offline") or definition["realtime"]
        nulls = config["tableIndexConfig"]["nullHandlingEnabled"]
        own_time = config["segmentsConfig"]["timeColumnName"]
        columns: dict[str, tuple[str, Any]] = {}
        for kind in ("dimension", "metric", "dateTime"):
            for spec in schema[f"{kind}FieldSpecs"]:
                default = spec.get("defaultNullValue", _default(spec, kind))
                if isinstance(default, str) and spec["dataType"] == "TIMESTAMP":
                    at = datetime.fromisoformat(default).replace(tzinfo=_HOME)
                    default = (at - EPOCH) // timedelta(milliseconds=1)
                if spec["name"] == own_time:
                    default = _own_default(spec, default, self.loaded)
                columns[spec["name"]] = spec["dataType"], default

        def cells(row: Row) -> Iterable[Any]:
            """Write each value, followed by whether it is marked as missing."""
            for column, (data_type, default) in columns.items():
                missing = row.get(column) is None
                value = default if missing else row[column]
                yield _exact(value) if data_type == "BIG_DECIMAL" else value
                yield missing and nulls

        # A decimal is a text that is compared as a number.
        forms = {"BIG_DECIMAL": "TEXT COLLATE BIG_DECIMAL"}
        written = ", ".join(
            f'"{column}" {forms.get(data_type, "")}, "{column}?"'
            for column, (data_type, _) in columns.items()
        )
        marks = ", ".join("?" * 2 * len(columns))
        offline, streamed = f"{name}_OFFLINE", f"{name}_REALTIME"
        halves = [(offline, rows), (streamed, realtime), (f"{name}_REPLACED", replaced)]
        for part, content in halves:
            self._db.execute(f'CREATE TABLE "{part}" ({written})')
            self._db.executemany(
                f'INSERT INTO "{part}" VALUES ({marks})',  # noqa: S608
                [[*cells(row)] for row in content],
            )
        first, second = f'"{offline}"', f'"{streamed}"'
        if definition.get("offline") and definition.get("realtime"):
            [spec] = [
                spec
                for spec in schema["dateTimeFieldSpecs"]
                if spec["name"] == own_time
            ]
            last = self._time_boundary(offline, spec)
            first += f' WHERE "{own_time}" <= {last}'
            second += f' WHERE "{own_time}" > {last}'
        self._db.execute(
            f'CREATE VIEW "{name}" AS SELECT * FROM {first} '  # noqa: S608
            f"UNION ALL SELECT * FROM {second}"
        )
        self._db.execute(
            f'CREATE VIEW "{name}_ALL" AS SELECT * FROM "{name}" '  # noqa: S608
            f'UNION ALL SELECT * FROM "{name}_REPLACED"'
        )
        types = {column: kind for column, (kind, _) in columns.items()}
        self._types |= dict.fromkeys((name, offline, streamed), types)
        [[count]] = self._db.execute(f'SELECT COUNT(*) FROM "{name}"')  # noqa: S608
        if not count and not definition.get("realtime"):
            self._empty.add(name)

    def _time_boundary(self, offline: str, spec: Mapping[str, Any]) -> int:
        """Tell up to when a hybrid table is read from its batches, and then its stream.

        That is a day before their newest row. Without batches, all is from the stream.
        """
        [[newest]] = self._db.execute(
            f'SELECT MAX("{spec["name"]}") FROM "{offline}"'  # noqa: S608
        )
        unit = _unit(spec)
        return -(2**63) if newest is None else math.floor(newest - Fraction(DAY) / unit)

    # The protocol.

    def get_table_definition(self, table_name: str) -> dict[str, Any] | None:
        found = self.definitions.get(table_name)
        if isinstance(found, Exception):
            raise found
        return found

    def is_table_visible(self, table_name: str) -> bool:
        return table_name not in self.hidden

    def run_generated_query(
        self,
        sql: str,
        *,
        table: str,
        options: Sequence[str],
        timeout_ms: int,
        request_id: str,
    ) -> NativeQueryResult:
        self.queries.append(Query(sql, table, options, timeout_ms, request_id))
        payload = self._answer(sql, dict(option.split("=", 1) for option in options))
        self.tamper(sql, payload)
        try:
            return decode_query_response(json.loads(json.dumps(payload)), sql=sql)
        except DataError as error:
            raise MalformedAnswerError(str(error)) from error

    def _answer(self, sql: str, options: Mapping[str, str]) -> dict[str, Any]:
        plan, sql = "EXPLAIN PLAN FOR" in sql, sql.removeprefix("EXPLAIN PLAN FOR ")
        select = sqlglot.parse_one(sql)
        name = select.find(exp.Table).name
        written = select.args.get("limit")
        limit = int(written.expression.name) if written else 10
        limit = min(limit, self.lowers_limit_to or limit)
        fresh = None if name.endswith("_OFFLINE") else self.fresh
        payload: dict[str, Any] = {
            "exceptions": [],
            "numServersQueried": 1,
            "numServersResponded": 1,
            "numGroupsLimitReached": False,
            "partialResult": False,
            "groupsTrimmed": False,
            "numDocsScanned": 10,
            "numSegmentsProcessed": 1,
            "timeUsedMs": 1,
            "numConsumingSegmentsQueried": int(fresh is not None),
            "minConsumingFreshnessTimeMs": fresh or 0,
        }
        types = self._types.get(name, {})
        if plan:
            unknown = {item.name for item in select.find_all(exp.Column)} - types.keys()
            if types and unknown:
                payload["exceptions"] = [{"errorCode": 710, "message": str(unknown)}]
                return payload
            listed = ", ".join(item.unalias().sql() for item in select.expressions)
            steps = [f"BROKER_REDUCE(limit:{limit})", f"GROUP_BY({listed})"]
            names = ["Operator", "Operator_Id", "Parent_Id"]
            rows = [[step, index + 1, index] for index, step in enumerate(steps)]
            if name in self._empty:
                rows = [["BROKER_EVALUATE", 0, -1]]
            return payload | _result(names, ["STRING", "INT", "INT"], rows)
        sketched = re.findall(r'DISTINCTCOUNTHLL\("([^"]+)"', sql)
        if any(types.get(column) == "BIG_DECIMAL" for column in sketched):
            # That is so for a column without a dictionary.
            text = "Illegal data type for DISTINCT_COUNT_HLL: BIG_DECIMAL"
            payload["exceptions"] = [{"errorCode": 200, "message": text}]
            return payload
        if options.get("skipUpsert") == "true":
            sql = sql.replace(f'FROM "{name}"', f'FROM "{name}_ALL"')
        try:
            with self._lock:
                found = self._db.execute(_for_sqlite(select, sql, types)).fetchall()
        except sqlite3.OperationalError as error:
            text = str(error)
            codes = {"no such table": 190, "function": 700, "syntax error": 150}
            code = next((codes[words] for words in codes if words in text), 710)
            payload["exceptions"] = [{"errorCode": code, "message": text}]
            return payload
        columns = zip(*found, strict=True) if found else [()] * len(select.expressions)
        items = [
            _kind(item, types, values)
            for item, values in zip(select.expressions, columns, strict=True)
        ]
        if select.args.get("group"):
            most = int(options.get("numGroupsLimit", 100_000))
            payload["numGroupsLimitReached"] = len(found) >= most
        rows = [
            [
                _cell(value, kind, empty)
                for value, (kind, empty) in zip(row, items, strict=True)
            ]
            for row in found[:limit]
        ]
        names = [_name(item, types) for item in select.expressions]
        return payload | _result(names, [kind for kind, _ in items], rows)


def _result(names: Sequence[str], types: Sequence[str], rows: list) -> dict[str, Any]:
    schema = {"columnNames": list(names), "columnDataTypes": list(types)}
    return {"resultTable": {"dataSchema": schema, "rows": rows}}


def _default(spec: Mapping[str, Any], kind: str) -> Any:
    data_type = spec["dataType"]
    if kind == "metric":
        return 0
    others = {"STRING": "null", "BOOLEAN": False, "TIMESTAMP": 0, "BIG_DECIMAL": 0}
    return _SMALLEST[data_type] if data_type in _SMALLEST else others[data_type]


def _unit(spec: Mapping[str, Any]) -> Fraction:
    """Return how many milliseconds one unit of a date-time column has."""
    names = re.split(r"[:|]", spec.get("format", ""))
    return Fraction(next((_UNITS[name] for name in names if name in _UNITS), 1))


def _own_default(spec: Mapping[str, Any], default: Any, loaded: int) -> Any:
    """Return what the table's own time column holds for a missing time.

    Pinot only takes the default if it is a time in the years 1971 to 2070. Otherwise it
    stores the moment of the load.
    """
    if spec["dataType"] not in {"INT", "LONG", "TIMESTAMP"}:
        return default
    unit = _unit(spec)
    is_kept = ms("1971-01-01") <= default * unit <= ms("2071-01-01")
    return default if is_kept else math.floor(loaded / unit)


def _for_sqlite(select: exp.Expr, sql: str, types: Mapping[str, str]) -> str:
    """Write a statement so that SQLite reads it as Pinot does, without its LIMIT."""
    if select.find(exp.Case, exp.Filter):
        sql = _in_one_stage(select, types)
    texts, number = r"""("[^"]*")|'((?:[^']|'')*)'""", r"(?<![\w.])(-?\d{19,})(?![\w.])"
    sql = re.sub(f"{texts}|{number}", _read_again, sql)
    sql = re.sub(r'"([^"]+)" IS NOT NULL', r'"\1?" = 0', sql)
    sql = re.sub(r'"([^"]+)" IS NULL', r'"\1?" = 1', sql)
    sql = sql.replace(" AS STRING)", " AS TEXT)")

    def endless(found: re.Match[str]) -> str:
        """Pinot reads the text as a number, if it is compared with a fraction."""
        is_number = types.get(found[2]) in {"FLOAT", "DOUBLE"}
        return f"{found[1]}{found[3]}9e999" if is_number else found[0]

    # From the end, since a list can have both of them.
    for _ in range(2):
        sql = re.sub(r"""("([^"]+)"[^"]*)'(-?)Infinity'""", endless, sql)
    return re.sub(r"\s+LIMIT \d+$", "", sql)


def _read_again(found: re.Match[str]) -> str:
    """Write a literal as what Pinot takes it for.

    Unless it is told not to, it takes two quotes for one a second time. Of a whole
    number, it keeps the last 64 bits.
    """
    name, text, number = found.groups()
    if number:
        return f" {(int(number) + 2**63) % 2**64 - 2**63}"
    if name:
        return name
    text = text.replace("''", "'").replace("''", "'")
    return "'" + text.replace("'", "''") + "'"


def _in_one_stage(select: exp.Expr, types: Mapping[str, str]) -> str:
    """Write what the single-stage engine makes of a CASE and of a FILTER.

    Where a CASE has no value, it takes a 0 or an empty text, and it can't read Infinity
    as a number there. It leaves out each FILTER after the first clause, unless there is
    one in there.
    """
    select = select.copy()
    for case in select.find_all(exp.Case):
        texts = [text for text in case.find_all(exp.Literal) if text.is_string]
        if any(
            text.name.endswith("Infinity") and not isinstance(text.parent, exp.Cast)
            for text in texts
        ):
            raise sqlite3.OperationalError("a function can't read Character I")
        if isinstance(case.args.get("default"), exp.Null | None):
            value = case.args["ifs"][0].args["true"]
            is_text = value.is_string or types.get(value.name) == "STRING"
            empty = exp.Literal(this="" if is_text else "0", is_string=is_text)
            case.set("default", empty)
    if not any(item.find(exp.Filter) for item in select.expressions):
        for ignored in [*select.find_all(exp.Filter)]:
            ignored.replace(ignored.this)
    return select.sql()


def _name(item: exp.Expr, types: Mapping[str, str]) -> str:
    """Name an output column. Pinot knows a column in any case, and names the others."""
    if isinstance(item, exp.Column):
        names = {name.lower(): name for name in types}
        return names.get(item.name.lower(), item.name)
    return item.alias or item.sql().lower()


def _kind(
    item: exp.Expr, types: Mapping[str, str], values: Sequence[Any]
) -> tuple[str, Any]:
    """Tell the type of an output column, and its value for no rows."""
    node = item.unalias().unnest()
    if isinstance(node, exp.Column):
        return types.get(_name(node, types), "STRING"), None
    name, is_call, _ = node.sql().upper().partition("(")
    if is_call and name in _AGGREGATES:
        return _AGGREGATES[name]
    if isinstance(node, exp.Cast | exp.Case | exp.Coalesce) and node.find(exp.AggFunc):
        # Pinot doesn't know what these make of an aggregate.
        return "OBJECT", None
    if isinstance(node, exp.Add | exp.Sub | exp.Mul | exp.Div):
        return "DOUBLE", None
    kinds = {str: "STRING", float: "DOUBLE"}
    return next((kinds[kind] for kind in map(type, values) if kind in kinds), "LONG"), 0


def _cell(value: Any, kind: str, empty: Any) -> Any:
    if value is None:
        return empty
    if kind == "BOOLEAN":
        return bool(value)
    if kind == "TIMESTAMP":
        return _time_text(value, UTC)
    if kind in {"FLOAT", "DOUBLE"}:
        value = float(value)
        return value if math.isfinite(value) else str(value).replace("inf", "Infinity")
    return value


def _time_text(instant: int, zone: tzinfo) -> str:
    """Write a time as Java does, which leaves out the zone."""
    at = (EPOCH + timedelta(milliseconds=instant)).astimezone(zone)
    return f"{at:%Y-%m-%d %H:%M:%S}.{f'{instant % 1000:03}'.rstrip('0') or '0'}"


def _exact(value: float | str) -> str:
    """Write a decimal as Pinot stores it, without zeros at its end."""
    text = f"{Decimal(str(value)):f}"
    return text.rstrip("0").rstrip(".") if "." in text else text


def _compare(one: str, other: str) -> int:
    """Compare two decimals by their value."""
    left, right = Decimal(one), Decimal(other)
    return (left > right) - (left < right)


def _concat(one: str, other: str, between: str) -> str:
    """CONCAT, which has the separator at the end."""
    return f"{one}{between}{other}"


def _truncate(
    unit: str,
    value: int,
    stored: str = "MILLISECONDS",
    zone: str = "UTC",
    wanted: str = "MILLISECONDS",
) -> int:
    """DATETRUNC, which returns milliseconds here."""
    if wanted != "MILLISECONDS":
        raise ValueError(wanted)
    return floor(math.floor(value * _UNITS[stored]), unit.lower(), zone)


def floor(instant: int, unit: str, zone: str = "UTC") -> int:
    """Return the start of the hour, day, week or month that an instant is in."""
    if re.fullmatch(r"[-+]\d\d:\d\d", zone):
        hours, minutes = int(zone[1:3]), int(zone[4:])
        shift = timedelta(hours=hours, minutes=minutes) * (-1 if zone[0] == "-" else 1)
        place: Any = timezone(shift)
    else:
        place = ZoneInfo(zone)
    local = (EPOCH + timedelta(milliseconds=instant)).astimezone(place)
    if unit == "hour":
        past = timedelta(
            minutes=local.minute, seconds=local.second, microseconds=local.microsecond
        )
        return instant - past // timedelta(milliseconds=1)
    day = local.replace(hour=0, minute=0, second=0, microsecond=0, fold=0)
    if unit == "week":
        day -= timedelta(days=day.weekday())
    if unit == "month":
        day = day.replace(day=1)
    again = day.replace(fold=1)
    if day.utcoffset() > again.utcoffset() == local.utcoffset():
        # Midnight can happen twice, and then Pinot goes by the clock of the instant.
        day = again
    return (day.astimezone(UTC) - EPOCH) // timedelta(milliseconds=1)


def _convert(value: int, stored: str, _: str, size: str) -> int:
    """DATETIMECONVERT from an epoch to milliseconds, in steps of some minutes.

    Before 1970, Pinot rounds up.
    """
    count, unit = size.split(":")
    if unit != "MINUTES":
        raise ValueError(size)
    step = int(count) * MINUTE
    return int(value * _UNITS[stored.split(":")[1]] / Fraction(step)) * step


def _write_date(value: int, pattern: str, zone: str = "UTC") -> str:
    """TODATETIME with a pattern for the date alone."""
    if pattern != "yyyy-MM-dd":
        raise ValueError(pattern)
    moment = EPOCH + timedelta(milliseconds=value)
    return moment.astimezone(ZoneInfo(zone)).date().isoformat()


def _like(pattern: str, value: str) -> bool:
    """LIKE as Pinot reads it, which ignores case.

    A backslash is only special before a % or _, and a % at the end always is.
    """
    parts = re.findall(r"\\[%_]|.", pattern.rstrip("%"), re.DOTALL)
    wild = {"%": ".*", "_": "."}
    regex = "".join(wild.get(part) or re.escape(part[-1]) for part in parts)
    regex += ".*" if pattern.endswith("%") else ""
    return bool(re.fullmatch(regex, str(value), re.DOTALL | re.IGNORECASE))


class _Sum:
    """SUM, which adds DOUBLEs."""

    def __init__(self) -> None:
        self.total = 0.0

    def step(self, value: float | str) -> None:
        self.total += float(value)

    def finalize(self) -> float:
        return self.total


class _Distinct:
    """DISTINCTCOUNT, and an estimate that is always right."""

    def __init__(self) -> None:
        self.values: set[Any] = set()

    def step(self, value: Any, *_: Any) -> None:
        self.values.add(value)

    def finalize(self) -> int:
        return len(self.values)


class _Percentile:
    """PERCENTILETDIGEST, without its error."""

    def __init__(self) -> None:
        self.values: list[float] = []
        self.share = 0.0

    def step(self, value: float | str, percentile: float, _: int) -> None:
        self.values.append(float(value))
        self.share = percentile / 100

    def finalize(self) -> float:
        rank = max(1, math.ceil(self.share * len(self.values)))
        return float(sorted(self.values)[rank - 1])


# Data to ask about: two weeks around the end of daylight saving time in New York.

START, END = ms("2026-10-25T00:00:00"), ms("2026-11-08T00:00:00")


def events(count: int = 2000) -> list[dict[str, Any]]:
    """Make up events, the same ones each time. None stands for a missing value."""
    chance = random.Random(11)  # noqa: S311
    rows = []
    for index in range(count):
        at = START + (END - START) * index // count + chance.randrange(10 * MINUTE)
        rows.append(
            {
                "ts": at,
                "ts_hour": at // HOUR * HOUR,
                "seconds": at // 1000,
                "stamp": at,
                "day": at // DAY,
                "platform": chance.choice(["web", "web", "ios", "android", None]),
                "country": chance.choice(["US", "US", "us", "DE", "FR", "GB", None]),
                "city": f"city_{chance.randrange(60):02d}",
                "user_id": chance.choice([None, *range(1, 200)]),
                "level": chance.choice([None, *range(-3, 4)]),
                "score": chance.choice([None, *(n / 4 for n in range(-8, 9))]),
                "duration_ms": chance.choice([None, None, *range(0, 5000, 7)]),
                "amount": chance.randrange(10_000),
                "is_bot": chance.random() < 0.2,
            }
        )
    return rows


def events_table(name: str = "events", **more: Any) -> dict[str, Any]:
    """Describe the table of these events."""
    return table(
        name,
        dimensions={
            "platform": "STRING",
            "country": "STRING",
            "city": "STRING",
            "user_id": "LONG",
            "level": "INT",
            "score": "DOUBLE",
            "is_bot": "BOOLEAN",
        },
        metrics={"duration_ms": "INT", "amount": "LONG"},
        times={
            "ts": {"dataType": "LONG", "format": "1:MILLISECONDS:EPOCH"},
            "ts_hour": {"dataType": "LONG", "format": "1:MILLISECONDS:EPOCH"},
            "seconds": {"dataType": "LONG", "format": "1:SECONDS:EPOCH"},
            "stamp": {"dataType": "TIMESTAMP", "format": "TIMESTAMP"},
            "day": {"dataType": "INT", "format": "1:DAYS:EPOCH"},
        },
        **more,
    )


def events_model(**changes: Any) -> dict[str, Any]:
    """Write a model of this table, with some of its top-level keys replaced."""
    return {
        "format": "pinot.semantic/v0",
        "id": "events",
        "version": "1.0.0",
        "status": "approved",
        "owner": "growth-data",
        "description": "One row for each event that a user caused.",
        "dataset": {
            "table": "events",
            "time": {"column": "ts", "zone": "America/New_York"},
            "default_filters": [
                {
                    "id": "no_bots",
                    "dimension": "is_bot",
                    "values": [False],
                    "text": "Bots are left out.",
                }
            ],
        },
        "dimensions": [
            {"id": "is_bot", "column": "is_bot", "hidden": True},
            {
                "id": "platform",
                "column": "platform",
                "description": "Where the event comes from.",
                "values": ["web", "ios", "android"],
                "value_aliases": {"mobile": ["ios", "android"]},
                "null_label": "unknown",
            },
            {
                "id": "country",
                "column": "country",
                "synonyms": ["nation"],
                "value_aliases": {"England": "GB"},
                "lookup": True,
            },
            {"id": "city", "column": "city"},
            {"id": "level", "column": "level"},
        ],
        "measures": [
            {"id": "all_events", "aggregation": "count"},
            {
                "id": "web_events",
                "aggregation": "count",
                "filters": [{"dimension": "platform", "values": ["web"]}],
            },
            {"id": "amounts", "aggregation": "sum", "column": "amount"},
            {"id": "durations", "aggregation": "avg", "column": "duration_ms"},
            {
                "id": "durations_p95",
                "aggregation": "percentile_tdigest",
                "percentile": 95,
                "column": "duration_ms",
            },
            {"id": "users", "aggregation": "distinct_count_hll", "column": "user_id"},
            {"id": "users_exact", "aggregation": "distinct_count", "column": "user_id"},
            {"id": "best", "aggregation": "max", "column": "score"},
        ],
        "metrics": [
            {
                "id": "event_count",
                "measure": "all_events",
                "description": "Number of events.",
                "synonyms": ["events"],
            },
            {
                "id": "revenue",
                "measure": "amounts",
                "description": "Revenue in US dollars.",
                "synonyms": ["sales"],
                "anti_synonyms": ["profit"],
                "scale": 0.01,
                "unit": "USD",
            },
            {
                "id": "avg_duration",
                "measure": "durations",
                "description": "Average duration of an event.",
                "synonyms": ["duration"],
                "unit": "ms",
            },
            {
                "id": "p95_duration",
                "measure": "durations_p95",
                "description": "95th percentile of the duration.",
                "synonyms": ["duration"],
                "unit": "ms",
            },
            {
                "id": "active_users",
                "measure": "users",
                "exact_measure": "users_exact",
                "description": "Different users with an event.",
                "synonyms": ["users"],
            },
            {
                "id": "web_share",
                "numerator": "web_events",
                "denominator": "all_events",
                "description": "Share of the events from the web.",
                "unit": "ratio",
            },
            {
                "id": "revenue_per_user",
                "expression": "revenue / active_users",
                "description": "Revenue for each active user.",
                "unit": "USD",
            },
            {"id": "best_score", "measure": "best", "description": "Highest score."},
        ],
        **changes,
    }


def events_pinot(**more: Any) -> FakePinot:
    """Start a stand-in that has the events."""
    pinot = FakePinot()
    pinot.add(events_table(**more), events())
    return pinot


def serve(pinot: FakePinot, *models: Mapping[str, Any], now: int = END) -> Service:
    """Start the layer with some models that it can load, at a fixed time."""
    with TemporaryDirectory() as folder:
        for model in models or [events_model()]:
            file = Path(folder, f"{model['id']}.json")
            file.write_text(json.dumps(model), encoding="utf-8")
        loaded = load_models(Path(folder))
    assert not loaded.problems, loaded.problems
    return Service(loaded, pinot, now=lambda: now)
