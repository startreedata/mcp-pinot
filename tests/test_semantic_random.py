"""Random questions, answered twice: by the layer, and from the rows by plain Python.

The expected side knows the rows and what the user guide says, and shares no code with
the layer. Every seed takes another mix of time columns, zones, clocks and tables.
"""

from collections import defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import timedelta
import math
import random
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from semantic_pinot import (
    DAY,
    END,
    EPOCH,
    HOUR,
    MINUTE,
    START,
    FakePinot,
    events,
    events_model,
    events_table,
    floor,
    serve,
)

from mcp_pinot.semantic.request import QueryRequest

# Some cities have no amount at all.
ROWS = [row | ({"amount": None} if row["city"] < "city_08" else {}) for row in events()]
ZONES = ["UTC", "America/New_York", "Asia/Kolkata", "Europe/Berlin"]
# How many milliseconds one stored time stands for.
UNITS = {"ts": 1, "stamp": 1, "seconds": 1000, "day": DAY}
LONGEST = {"5m": 12 * HOUR, "15m": 3 * DAY, "hour": 14 * DAY}
METRICS = [
    "event_count",
    "revenue",
    "avg_duration",
    "p95_duration",
    "active_users",
    "web_share",
    "revenue_per_user",
    "best_score",
]


@dataclass(frozen=True)
class World:
    """A table with a model, at some time."""

    column: str
    buckets: bool
    zone: str
    lag: int
    no_bots: bool
    nulls: bool
    now: int

    def at(self, row: dict[str, Any]) -> int:
        """Return the time that the table holds for a row."""
        return row["ts"] // UNITS[self.column] * UNITS[self.column]

    @property
    def through(self) -> int:
        """The end of the complete data, by the newest row and the lag."""
        unit = UNITS[self.column]
        newest = max(at for row in ROWS if (at := self.at(row)) <= self.now) + unit
        if unit == DAY:
            through = min(self.now - self.lag, newest)
            # With a lag, a day counts as a whole, once the lag after its end is over.
            return through - through % DAY if self.lag else through
        return min(self.now, newest) - self.lag

    def service(self, pinot: Any, table: str = "events", exact: bool = False) -> Any:
        """Start the layer. ``exact`` leaves nothing to estimate, as Pinot would."""
        model = events_model(policy={"max_sketch_state_bytes": 2**28})
        time = {"column": self.column, "zone": self.zone}
        time["completeness_lag"] = f"PT{self.lag // MINUTE}M"
        if self.buckets:
            hours = {"column": "ts_hour", "grain": "hour"}
            time["bucket_columns"] = [hours, {"column": "day", "grain": "day"}]
        dataset = model["dataset"] | {"table": table, "time": time}
        if not self.no_bots:
            dataset["default_filters"] = []
        for measure in model["measures"]:
            # Without null vectors, the model has to say that a duration of 0 counts.
            if measure.get("column") == "duration_ms" and not self.nulls:
                measure["missing"] = "keep"
            if exact and measure["aggregation"] == "distinct_count_hll":
                measure["aggregation"] = "distinct_count"
        return serve(pinot, model | {"dataset": dataset}, now=self.now)


def a_world(chance: random.Random) -> World:
    column = chance.choice(list(UNITS))
    return World(
        column=column,
        buckets=column == "ts" and chance.random() < 0.5,
        zone="UTC" if column == "day" else chance.choice(ZONES),
        lag=chance.choice([0, 15, 90]) * MINUTE,
        no_bots=chance.random() < 0.5,
        nulls=chance.random() < 0.6,
        now=chance.choice([END + 40 * DAY, chance.randrange(START + 3 * DAY, END)]),
    )


# The calendar.


def local(instant: int, zone: str):
    return (EPOCH + timedelta(milliseconds=instant)).astimezone(ZoneInfo(zone))


def shift(start: int, count: int, unit: str, zone: str) -> int:
    """Go some units from the start of one to the start of another."""
    if unit == "hour":
        return start + count * HOUR
    day = local(start, zone).replace(tzinfo=None)
    if unit == "month":
        months = day.year * 12 + day.month - 1 + count
        day = day.replace(year=months // 12, month=months % 12 + 1)
    else:
        day += timedelta(days=count * (7 if unit == "week" else 1))
    return (day.replace(tzinfo=ZoneInfo(zone)) - EPOCH) // timedelta(milliseconds=1)


def bucket(instant: int, grain: str, zone: str) -> int:
    if grain in {"5m", "15m"}:
        return instant - instant % (int(grain[:-1]) * MINUTE)
    return floor(instant, grain, zone)


def shown(instant: int, grain: str, zone: str) -> str:
    at = local(instant, zone)
    if grain in {"day", "week", "month"}:
        return at.date().isoformat()
    return at.isoformat(timespec="seconds").replace("+00:00", "Z")


# The numbers.


def metric(name: str, rows: list[dict[str, Any]], world: World) -> float | None:
    """Compute a metric as its description says it."""

    def held(column: str) -> list[Any]:
        return [row[column] for row in rows if row[column] is not None]

    durations = held("duration_ms")
    if not world.nulls:
        durations = [row["duration_ms"] or 0 for row in rows]
    users = len(set(held("user_id")))
    amounts = held("amount")
    revenue = sum(amounts) * 0.01
    # Without null vectors, a missing amount is a 0 that counts.
    if not rows or (not amounts and world.nulls):
        revenue = None
    web = sum(row["platform"] == "web" for row in rows)
    rank = max(1, math.ceil(0.95 * len(durations)))
    return {
        "event_count": lambda: len(rows),
        "revenue": lambda: revenue,
        "avg_duration": lambda: sum(durations) / len(durations) if durations else None,
        "p95_duration": lambda: sorted(durations)[rank - 1] if durations else None,
        "active_users": lambda: users,
        "web_share": lambda: web / len(rows) if rows else None,
        "revenue_per_user": lambda: (
            revenue / users if users and revenue is not None else None
        ),
        "best_score": lambda: max(held("score"), default=None),
    }[name]()


# The questions.


def a_range(
    chance: random.Random, world: World, zone: str, longest: int
) -> tuple[dict[str, Any], int, int] | None:
    """Choose a range, as a caller writes it and as two instants."""
    units = ["day", "week"] if world.column == "day" else ["hour", "day", "week"]
    form = chance.choice(["last", "to_date", "between"])
    through = world.through
    if form == "last":
        unit, count = chance.choice(units), chance.randrange(1, 9)
        end = floor(through, unit, zone)
        found = {"last": count, "unit": unit}, shift(end, -count, unit, zone), end
    elif form == "to_date":
        unit = chance.choice(["day", "week", "month"])
        found = {"to_date": unit}, floor(world.now, unit, zone), through
    else:
        step = DAY if world.column == "day" else 15 * MINUTE
        most = max(2, min(longest, 13 * DAY) // step)
        start = START + chance.randrange(13 * DAY // step) * step
        end = start + chance.randrange(1, most) * step
        written = {
            "start": local(start, zone).isoformat(),
            "end": local(end, zone).isoformat(),
        }
        found = written, start, min(end, through)
    # Refusals have tests of their own.
    _, start, end = found
    return found if start < end and end - start <= longest else None


def a_filter(
    chance: random.Random,
) -> tuple[dict[str, Any], Callable[[dict[str, Any]], bool]]:
    """Choose a condition, as a caller writes it and as a test of a row."""
    dimension = chance.choice(["country", "platform", "level", "city"])
    if dimension == "level":
        op, number = chance.choice(["lt", "gte", "eq"]), chance.randrange(-3, 4)
        tests: dict[str, Callable[[int], bool]] = {
            "lt": lambda level: level < number,
            "gte": lambda level: level >= number,
            "eq": lambda level: level == number,
        }
        written = {"dimension": "level", "op": op, "values": [str(number)]}
        return written, lambda row: row["level"] is not None and tests[op](row["level"])
    meanings: dict[str, set[str | None]] = {
        "country": {
            "US": {"US"},
            "us": {"us"},
            "de": {"DE"},
            "England": {"GB"},
            "null": {None},
        },
        "platform": {
            "web": {"web"},
            "IOS": {"ios"},
            "mobile": {"ios", "android"},
            "unknown": {None},
        },
        "city": {f"City_{number:02d}": {f"city_{number:02d}"} for number in range(60)},
    }[dimension]
    said = chance.sample(sorted(meanings), chance.choice([1, 2, 3]))
    wanted = set().union(*(meanings[text] for text in said))
    inside = chance.random() < 0.7
    written = {
        "dimension": dimension,
        "op": "in" if inside else "not_in",
        "values": said,
    }
    return written, lambda row: (row[dimension] in wanted) == inside


def check(
    chance: random.Random, world: World, service: Any, known: Sequence[str] = METRICS
) -> bool:
    """Ask one question, and compare the whole answer. Returns False for no question."""
    grains = ["day", "week", "month", "total"]
    if world.column != "day":
        grains += ["5m", "15m", "hour"]
    grain, zone = chance.choice(grains), world.zone
    if world.column != "day" and chance.random() < 0.4:
        zone = chance.choice(ZONES)
    chosen = a_range(chance, world, zone, LONGEST.get(grain, 92 * DAY))
    if chosen is None:
        return False
    written, start, end = chosen
    metrics = chance.sample(known, chance.randrange(1, 4))
    dimensions = chance.sample(
        ["platform", "country", "city", "level"], chance.choice([0, 0, 1, 1, 2])
    )
    filters = [a_filter(chance) for _ in range(chance.choice([0, 0, 1, 2]))]
    limit = chance.choice([1, 5, 50])
    question: dict[str, Any] = {
        "dataset": "events",
        "metrics": metrics,
        "dimensions": dimensions,
        "filters": [item for item, _ in filters],
        "time": {"range": written, "grain": grain, "zone": zone},
        "limit": limit,
    }
    order = None
    if chance.random() < 0.5:
        order = chance.choice(metrics), chance.choice(["asc", "desc"])
        question["order_by"] = [{"metric": order[0], "direction": order[1]}]
    least = None
    if "event_count" in metrics and chance.random() < 0.3:
        least = chance.randrange(1, 20)
        having = {"metric": "event_count", "op": ">=", "value": least}
        question["having"] = [having]

    groups: dict[tuple, list[dict[str, Any]]] = defaultdict(list)
    if grain == "total" and not dimensions:
        groups[()] = []
    for row in ROWS:
        at = world.at(row)
        if (
            start <= at < end
            and at <= world.now
            and not (world.no_bots and row["is_bot"])
            and all(test(row) for _, test in filters)
        ):
            keys = [] if grain == "total" else [bucket(at, grain, zone)]
            groups[*keys, *(row[name] for name in dimensions)].append(row)
    table = [
        (key, [metric(name, rows, world) for name in metrics])
        for key, rows in groups.items()
        if least is None or len(rows) >= least
    ]
    # Pinot sorts a missing value by the default that it stores.
    columns = [*(["time"] if grain != "total" else []), *dimensions]
    defaults = ["null" if name in {"platform", "country"} else -9 for name in columns]
    table.sort(
        key=lambda line: [
            default if part is None else part
            for part, default in zip(line[0], defaults, strict=True)
        ]
    )
    if order:
        place, sign = metrics.index(order[0]), -1 if order[1] == "desc" else 1
        table.sort(
            key=lambda line: (
                (1, 0) if line[1][place] is None else (0, sign * line[1][place])
            )
        )
    wanted = []
    for key, numbers in table:
        cells = [*key]
        if grain != "total":
            cells[0] = shown(cells[0], grain, zone)
        for index, name in enumerate(dimensions, len(key) - len(dimensions)):
            if name == "platform" and cells[index] is None:
                cells[index] = "unknown"
        wanted.append([*cells, *numbers])

    content = service.query_metrics(QueryRequest.model_validate(question)).content
    about = f"{question} in {world}: {content.get('provenance', {}).get('sql')}"
    assert content["status"] == ("truncated" if len(wanted) > limit else "complete"), (
        about
    )
    assert len(content["rows"]) == min(limit, len(wanted)), about
    for row, expected in zip(content["rows"], wanted, strict=False):
        assert len(row) == len(expected), about
        for cell, value in zip(row, expected, strict=True):
            if isinstance(value, float):
                assert cell == pytest.approx(value, rel=1e-9, abs=1e-9), about
            else:
                assert cell == value, about
    if wanted:
        assert content.get("total_rows", len(wanted)) == len(wanted), about
    return True


@pytest.mark.parametrize("seed", range(20))
def test_the_layer_and_plain_python_agree(seed):
    chance = random.Random(seed)  # noqa: S311
    world = a_world(chance)
    pinot = FakePinot()
    pinot.add(events_table(nulls=world.nulls), ROWS)
    service = world.service(pinot)
    asked = sum(check(chance, world, service) for _ in range(40))
    assert asked > 10
