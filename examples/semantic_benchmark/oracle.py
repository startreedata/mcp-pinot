"""Expected answers, computed in plain Python from the fixed rows.

This is the benchmark's own reading of each question. It shares no code with the
semantic layer: the business definitions below are written from the metric
descriptions, not from the model's measures or the compiler's SQL, and time windows,
zones and buckets are computed with ``zoneinfo``. When the layer and this module
disagree, one of them is wrong, and the replay test says so.
"""

from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from . import data

Row = Mapping[str, Any]
Rows = Sequence[Row]
# Data is complete up to the end of the last batch day.
THROUGH = data.END


def _kept(row: Row) -> bool:
    return row["status"] != "cancelled"


def _cents(rows: Rows, column: str) -> int:
    return sum(row[column] for row in rows if _kept(row))


def _share(top: float, bottom: float) -> float | None:
    return top / bottom if bottom else None


def _mean(values: Iterable[float | None]) -> float | None:
    found = [value for value in values if value is not None]
    return sum(found) / len(found) if found else None


def _net(rows: Rows) -> int:
    return (
        _cents(rows, "amount_cents")
        - _cents(rows, "discount_cents")
        - _cents(rows, "refund_cents")
    )


def _usd(cents: int) -> float:
    return cents / 100


def _largest(rows: Rows) -> float | None:
    return _usd(max(row["amount_cents"] for row in rows)) if rows else None


def _smallest(rows: Rows) -> float | None:
    return _usd(min(row["amount_cents"] for row in rows)) if rows else None


def _count(rows: Rows, *statuses: str) -> int:
    return sum(row["status"] in statuses for row in rows)


def _aov(rows: Rows) -> float | None:
    kept = sum(_kept(row) for row in rows)
    return _usd(_net(rows)) / kept if kept else None


# What each metric means, from its description.
METRICS: dict[str, Callable[[Rows], Any]] = {
    "orders": len,
    "fulfilled_orders": lambda rows: sum(_kept(row) for row in rows),
    "cancelled_orders": lambda rows: _count(rows, "cancelled"),
    "returned_orders": lambda rows: _count(rows, "returned"),
    "gross_revenue": lambda rows: _usd(_cents(rows, "amount_cents")),
    "net_revenue": lambda rows: _usd(_net(rows)),
    "discounts": lambda rows: _usd(_cents(rows, "discount_cents")),
    "refunds": lambda rows: _usd(_cents(rows, "refund_cents")),
    "avg_order_value": _aov,
    "cancellation_rate": lambda rows: _share(_count(rows, "cancelled"), len(rows)),
    "return_rate": lambda rows: _share(
        _count(rows, "returned"), _count(rows, "delivered", "returned")
    ),
    "discount_rate": lambda rows: _share(
        _cents(rows, "discount_cents"), _cents(rows, "amount_cents")
    ),
    "items_per_order": lambda rows: _share(
        _cents(rows, "items"), sum(_kept(row) for row in rows)
    ),
    "avg_delivery_days": lambda rows: _mean(row["delivery_days"] for row in rows),
    "avg_rating": lambda rows: _mean(row["rating"] for row in rows),
    "largest_order": _largest,
    "smallest_order": _smallest,
    "buyers": lambda rows: len({row["customer_id"] for row in rows}),
}
# Metrics whose value is money, and so needs cents, not more.
MONEY = {
    "gross_revenue",
    "net_revenue",
    "discounts",
    "refunds",
    "avg_order_value",
    "largest_order",
    "smallest_order",
}
WHOLE = {"orders", "fulfilled_orders", "cancelled_orders", "returned_orders", "buyers"}

# Other names of stored values, as a user would write them.
ALIASES: dict[str, dict[str, list[Any]]] = {
    "channel": {
        "mobile": ["ios", "android"],
        "app": ["ios", "android"],
        "website": ["web"],
        "unknown": [None],
        "null": [None],
    },
    "country": {
        "germany": ["DE"],
        "india": ["IN"],
        "brazil": ["BR"],
        "united kingdom": ["GB"],
        "uk": ["GB"],
    },
    "category": {"clothing": ["apparel"]},
    "status": {"canceled": ["cancelled"]},
}
NULL_LABELS = {"channel": "unknown"}
NUMBERS = {"customer_id"}


def stored(dimension: str, text: str) -> list[Any]:
    """The stored values that a filter value stands for."""
    if dimension in NUMBERS:
        return [int(text)]
    found = ALIASES.get(dimension, {}).get(text.casefold())
    return found if found is not None else [text]


@dataclass(frozen=True)
class Window:
    """A half-open time range, and how to split it."""

    start: datetime
    end: datetime
    zone: str = "UTC"
    grain: str = "total"

    def holds(self, row: Row) -> bool:
        return data.ms(self.start) <= row["order_ts"] < data.ms(self.end)

    def bucket(self, row: Row) -> str:
        """The label of the time bucket of a row, as the tools write it."""
        place = ZoneInfo(self.zone)
        local = datetime.fromtimestamp(row["order_ts"] / 1000, UTC).astimezone(place)
        if self.grain in {"day", "week", "month"}:
            day = local.date()
            if self.grain == "week":
                day -= timedelta(days=day.weekday())
            if self.grain == "month":
                day = day.replace(day=1)
            return day.isoformat()
        minutes = {"5m": 5, "15m": 15, "hour": 60}[self.grain]
        moment = row["order_ts"] // 60_000 // minutes * minutes * 60_000
        local = datetime.fromtimestamp(moment / 1000, UTC).astimezone(place)
        if self.zone == "UTC":
            return local.strftime("%Y-%m-%dT%H:%M:%SZ")
        return local.isoformat(timespec="seconds")


def _moment(text: str, zone: str) -> datetime:
    found = datetime.fromisoformat(text)
    return found if found.tzinfo else found.replace(tzinfo=ZoneInfo(zone))


def window(spec: Mapping[str, Any], zone: str = "UTC") -> Window:
    """Read the ``time`` of a request, in the zone of the request or of the data."""
    zone = spec.get("zone") or zone
    grain = spec.get("grain", "total")
    if "last" in spec:
        end = THROUGH.astimezone(ZoneInfo(zone))
        unit, count = spec["unit"], spec["last"]
        if unit == "day":
            end = end.replace(hour=0, minute=0, second=0, microsecond=0)
            start = end - timedelta(days=count)
        elif unit == "week":
            end = end.replace(hour=0, minute=0, second=0, microsecond=0)
            end -= timedelta(days=end.weekday())
            start = end - timedelta(weeks=count)
        else:
            end = end.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
            start = end
            for _ in range(count):
                start = (start - timedelta(days=1)).replace(day=1)
        return Window(start, end, zone, grain)
    start, end = _moment(spec["start"], zone), _moment(spec["end"], zone)
    return Window(start, min(end, THROUGH), zone, grain)


@dataclass(frozen=True)
class Ask:
    """A question for numbers, in the terms of the request it is asked with."""

    metrics: Sequence[str]
    window: Window
    dimensions: Sequence[str] = ()
    filters: Sequence[Mapping[str, Any]] = ()
    order_by: Sequence[Mapping[str, Any]] = ()
    having: Sequence[Mapping[str, Any]] = ()
    limit: int = 0
    tenant: str | None = None
    where: Callable[[Row], bool] | None = field(default=None, compare=False)


def _passes(row: Row, rule: Mapping[str, Any]) -> bool:
    dimension, op = rule["dimension"], rule.get("op", "in")
    values = [item for text in rule["values"] for item in stored(dimension, text)]
    value = row[dimension]
    if op in {"in", "eq"}:
        return value in values
    if op in {"not_in", "ne"}:
        return value not in values
    if value is None:
        return False
    limit = values[0]
    if dimension not in NUMBERS:
        raise ValueError(f"{dimension} can't be compared with {op}")
    return {
        "gt": value > limit,
        "gte": value >= limit,
        "lt": value < limit,
        "lte": value <= limit,
    }[op]


def chosen(rows: Rows, ask: Ask) -> list[Row]:
    """The rows that a question is about: no test orders, and in its tenant, time and
    filters."""
    return [
        row
        for row in rows
        if not row["is_test"]
        and (ask.tenant is None or row["tenant"] == ask.tenant)
        and ask.window.holds(row)
        and all(_passes(row, rule) for rule in ask.filters)
        and (ask.where is None or ask.where(row))
    ]


def _label(dimension: str, value: Any) -> Any:
    return NULL_LABELS.get(dimension) if value is None else value


@dataclass(frozen=True)
class Answer:
    """What a correct answer has: its columns, all of its rows, and whether it's all."""

    columns: list[str]
    rows: list[list[Any]]
    truncated: bool = False


def answer(rows: Rows, ask: Ask) -> Answer:
    """Group, compute, keep, sort and cut, as the question says."""
    timed = ask.window.grain != "total"
    groups: dict[tuple[Any, ...], list[Row]] = {}
    for row in chosen(rows, ask):
        key = tuple(_label(name, row[name]) for name in ask.dimensions)
        if timed:
            key = (ask.window.bucket(row), *key)
        groups.setdefault(key, []).append(row)
    names = [*(["time_bucket"] if timed else []), *ask.dimensions]
    if not names:
        groups = {(): groups.get((), [])}
    table = [
        [*key, *(METRICS[metric](members) for metric in ask.metrics)]
        for key, members in groups.items()
    ]
    columns = [*names, *ask.metrics]
    for rule in ask.having:
        at = columns.index(rule["metric"])
        table = [line for line in table if _holds(line[at], rule)]
    # Default order: time, then the dimensions. A stable sort applies the keys last
    # to first.
    table.sort(key=lambda line: [_ordered(cell, False) for cell in line[: len(names)]])
    for key in reversed(ask.order_by):
        name = key.get("metric") or key["dimension"]
        direction = key.get("direction", "desc" if key.get("metric") else "asc")
        table.sort(key=_by(columns.index(name), direction == "desc"))
    most = ask.limit or (len(table) if timed and not ask.dimensions else 200)
    return Answer(columns, table[:most], truncated=len(table) > most)


def _by(at: int, descending: bool) -> Callable[[list[Any]], tuple[int, Any]]:
    return lambda line: _ordered(line[at], descending)


def _ordered(value: Any, descending: bool) -> tuple[int, Any]:
    """Sort a value one way, with no value last, whichever way that is."""
    if value is None:
        return (1, 0)
    if isinstance(value, str):
        # Only metrics sort descending here, and they are numbers.
        return (0, value)
    return (0, -value if descending else value)


def _holds(value: Any, rule: Mapping[str, Any]) -> bool:
    if value is None:
        return False
    limit = rule["value"]
    return {
        "eq": value == limit,
        "ne": value != limit,
        "gt": value > limit,
        "gte": value >= limit,
        "lt": value < limit,
        "lte": value <= limit,
    }[rule["op"]]


def from_request(arguments: Mapping[str, Any], tenant: str | None = None) -> Ask:
    """Read the arguments of ``query_metrics`` as a question."""
    time = arguments.get("time", {})
    return Ask(
        metrics=list(arguments["metrics"]),
        window=window(time),
        dimensions=list(arguments.get("dimensions", ())),
        filters=list(arguments.get("filters", ())),
        order_by=list(arguments.get("order_by", ())),
        having=list(arguments.get("having", ())),
        limit=arguments.get("limit", 0),
        tenant=tenant,
    )


# The verified queries, as their questions read.
def verified(arguments: Mapping[str, Any], tenant: str | None = None) -> Answer:
    """Answer ``run_verified_query`` from its id, parameters and time."""
    given = {
        item["name"]: [str(value) for value in item["values"]]
        for item in _parameters(arguments.get("parameters", {}))
    }
    span = window(arguments["time"])
    name = arguments["id"]
    if name == "revenue_by_channel":
        ask = Ask(
            ["net_revenue", "fulfilled_orders"],
            span,
            ["channel"],
            order_by=[{"dimension": "channel"}],
            tenant=tenant,
        )
        return answer(data_orders(), ask)
    if name == "daily_orders":
        ask = Ask(
            ["orders"],
            Window(span.start, span.end, span.zone, "day"),
            filters=_optional_filter("category", given),
            tenant=tenant,
        )
        return answer(data_orders(), ask)
    if name == "category_scorecard":
        ask = Ask(
            ["gross_revenue", "net_revenue", "return_rate", "avg_order_value"],
            span,
            ["category"],
            filters=_optional_filter("country", given),
            order_by=[{"dimension": "category"}],
            tenant=tenant,
        )
        return answer(data_orders(), ask)
    if name == "large_orders_by_category":
        floor = int(given["min_usd"][0]) * 100
        ask = Ask(
            ["orders"],
            span,
            ["category"],
            tenant=tenant,
            where=lambda row: row["amount_cents"] >= floor,
        )
        return answer(data_orders(), ask)
    raise KeyError(name)


def _optional_filter(
    dimension: str, given: Mapping[str, list[str]]
) -> list[dict[str, Any]]:
    """The filter of an optional parameter, if the caller gave it."""
    if dimension not in given:
        return []
    return [{"dimension": dimension, "values": given[dimension]}]


def _parameters(given: Any) -> list[dict[str, Any]]:
    if isinstance(given, Mapping):
        return [
            {"name": key, "values": value if isinstance(value, list) else [value]}
            for key, value in given.items()
        ]
    return [
        {"name": item["name"], "values": item.get("values", [item.get("value")])}
        for item in given
    ]


_CACHE: dict[str, list[dict[str, Any]]] = {}


def data_orders() -> list[dict[str, Any]]:
    """The orders, made once."""
    if "orders" not in _CACHE:
        _CACHE["orders"] = data.orders()
    return _CACHE["orders"]


def data_customers() -> list[dict[str, Any]]:
    """The customers, made once."""
    if "customers" not in _CACHE:
        _CACHE["customers"] = data.customers()
    return _CACHE["customers"]


def day(text: str) -> date:
    """A date from its ISO text."""
    return date.fromisoformat(text)
