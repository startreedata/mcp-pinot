"""Time in the semantic layer, compared with a calendar in plain Python."""

from collections import Counter
from contextlib import nullcontext
from datetime import date, timedelta
from functools import cache
from itertools import product
import random
import re
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
from semantic_pinot import DAY, EPOCH, HOUR, MINUTE, FakePinot, ms, serve, table

from mcp_pinot.semantic.deadlines import agent_budget
from mcp_pinot.semantic.request import (
    DescribeRequest,
    LookupRequest,
    QueryRequest,
    VerifiedRequest,
)
from mcp_pinot.semantic.timeline import (
    format_duration,
    format_instant,
    load_zone,
    odd_days,
    parse_duration,
    parse_instant,
)

# One table stores each time in eight ways. The last three hold only the starts of hours
# and days, although they could tell milliseconds apart.
FORMATS = {
    "ts": "1:MILLISECONDS:EPOCH",
    "stamp": "TIMESTAMP",
    "seconds": "1:SECONDS:EPOCH",
    "hours": "1:HOURS:EPOCH",
    "days": "1:DAYS:EPOCH",
    "hour_ms": "1:MILLISECONDS:EPOCH",
    "hour_stamp": "TIMESTAMP",
    "day_ms": "1:MILLISECONDS:EPOCH",
}
HELD = {"hour_ms": "hour", "hour_stamp": "hour", "day_ms": "day"}
UNITS = {"seconds": 1000, "hours": HOUR, "days": DAY, "hour_ms": HOUR, "day_ms": DAY}
# A Wednesday, and rows up to the day before.
NOW = ms("2026-06-10T12:00:00")
NEWEST = ms("2026-06-09T10:20:30.500")
STEADY = [NEWEST - n * 7 * HOUR for n in range(100)]
# When Pinot loads these rows. It stores this for a time that is missing in ``ts``, by
# which it manages the segments. The other columns hold their default then.
LOADED = NOW - HOUR
# The first instant of the year 10000, which Python can't write.
TOO_LATE = 253_402_300_800_000


def cells(at):
    if at is None:
        return {}
    return {
        "ts": at,
        "stamp": at,
        "seconds": at // 1000,
        "hours": at // HOUR,
        "days": at // DAY,
        "hour_ms": at // HOUR * HOUR,
        "hour_stamp": at // HOUR * HOUR,
        "day_ms": at // DAY * DAY,
    }


def hits(times, streamed=(), fresh=None, parts=("offline",), replaced=(), **config):
    """Start a stand-in with one table that has a row at each time."""
    columns = {
        column: {"dataType": "LONG" if form[0] == "1" else form, "format": form}
        for column, form in FORMATS.items()
    }
    pinot = FakePinot(fresh=fresh, loaded=LOADED)
    definition = table("hits", {"site": "STRING"}, None, columns, parts=parts, **config)
    pinot.add(definition, *(map(cells, rows) for rows in (times, streamed, replaced)))
    return pinot


def stream(times, fresh, **config):
    """Start one whose table reads a stream, and has read it up to some time."""
    return hits((), times, fresh, ("realtime",), **config)


def model(policy=None, column="ts", **time):
    """Write a model that counts the rows."""
    time = {"column": column, "resolution": HELD.get(column)} | time
    return {
        "format": "pinot.semantic/v0",
        "id": "hits",
        "version": "1.0.0",
        "status": "approved",
        "owner": "web-data",
        "description": "One row for each hit.",
        "dataset": {"table": "hits", "time": time if column else None},
        "dimensions": [{"id": "site", "column": "site", "lookup": True}],
        "measures": [{"id": "all_hits", "aggregation": "count"}],
        "metrics": [{"id": "hits", "measure": "all_hits", "description": "Hits."}],
        "policy": policy or {},
    }


def steady(policy=None, **time):
    """Serve the table that is a day old."""
    return serve(hits(STEADY), model(policy, **time), now=NOW)


def send(service, arguments):
    return service.query_metrics(QueryRequest.model_validate(arguments)).content


def ask(service, chosen=None, as_of="", **time):
    """Count the hits of a range."""
    time["range"] = chosen or {}
    request = {"dataset": "hits", "metrics": ["hits"], "as_of": as_of, "time": time}
    return send(service, request)


def last(number, unit):
    return {"last": number, "unit": unit}


def between(start, end=None):
    return {"start": start} | ({"end": end} if end else {})


def notes(content):
    return " ".join([*content.get("notices", []), *content.get("assumptions", [])])


def reasons(content):
    return {item["code"]: item for item in content["refusal"]["reasons"]}


def described(service):
    """Return what the description says about the time, and its notices."""
    asked = service.describe_dataset(DescribeRequest(dataset="hits")).content
    return asked["dataset"]["time"], notes(asked)


# The calendar.


def local(at, zone):
    return (EPOCH + timedelta(milliseconds=at)).astimezone(ZoneInfo(zone))


def shown(at, zone="UTC"):
    """Write an instant with the offset that its zone has then."""
    text = local(at, zone).isoformat(
        timespec="milliseconds" if at % 1000 else "seconds"
    )
    return text.replace("+00:00", "Z") if zone == "UTC" else text


def name(at, unit, zone="UTC"):
    """Name the unit of time that an instant is in, by the clock on the wall."""
    here = local(at, zone)
    if unit in {"5m", "15m", "hour"}:
        minutes = here.minute % {"5m": 5, "15m": 15, "hour": 60}[unit]
        past = timedelta(0, here.second, here.microsecond, minutes=minutes)
        return shown(at - past // timedelta(milliseconds=1), zone)
    day = here.date()
    if unit == "week":
        day -= timedelta(days=day.weekday())
    return str(day.replace(day=1) if unit == "month" else day)


def count(times, unit, zone="UTC"):
    """Count the rows of each unit, like the rows of an answer."""
    counted = Counter(name(at, unit, zone) for at in sorted(times))
    return [[each, rows] for each, rows in counted.items()]


def opens(day, zone="UTC"):
    """Find the first instant of a local day, which isn't midnight everywhere."""
    noon = ms(f"{day}T12:00:00")
    quarters = range(noon - 27 * HOUR, noon + DAY, 15 * MINUTE)
    return next(at for at in quarters if str(local(at, zone).date()) == day)


def days_from(day, number):
    return str(date.fromisoformat(day) + timedelta(days=number))


def whole_units_before(end, number, unit, zone):
    """Name the last units that end by an instant, the oldest first."""
    span, step = (DAY, 15 * MINUTE) if unit == "hour" else (100 * DAY, 6 * HOUR)
    past = (name(at, unit, zone) for at in range(end - 1, end - span, -step))
    found = [each for each in dict.fromkeys(past) if each != name(end, unit, zone)]
    return found[:number][::-1]


# Durations, instants and zones.


@pytest.mark.parametrize(
    ("text", "length"),
    [
        ("PT15M", 15 * MINUTE),
        ("P7D", 7 * DAY),
        ("P2W", 14 * DAY),
        ("P1DT12H", 36 * HOUR),
        ("PT1H30M5S", 90 * MINUTE + 5000),
        ("PT0S", 0),
    ],
)
def test_reads_a_duration(text, length):
    assert parse_duration(text) == length


NO_LENGTH = ["", "P", "PT", "P1DT", "P1M", "P1Y", "PT1.5H", "-P1D", "P1W1D", "p7d"]


@pytest.mark.parametrize("text", [*NO_LENGTH, "P7D\n", "7D"])
def test_refuses_a_duration_without_a_fixed_length(text):
    with pytest.raises(ValueError, match="not a duration"):
        parse_duration(text)


@pytest.mark.parametrize(
    ("length", "words"),
    [
        (0, "0 seconds"),
        (1000, "1 second"),
        (DAY, "1 day"),
        (92 * DAY, "92 days"),
        (2 * DAY + HOUR + 30 * MINUTE + 9000, "2 days 1 hour 30 minutes 9 seconds"),
    ],
)
def test_writes_a_duration_in_words(length, words):
    assert format_duration(length) == words


@pytest.mark.parametrize(
    ("text", "zone", "instant"),
    [
        ("2026-01-31", "UTC", "2026-01-31T00:00:00Z"),
        ("2026-01-31", "America/New_York", "2026-01-31T05:00:00Z"),
        ("2026-07-01", "Europe/Berlin", "2026-06-30T22:00:00Z"),
        ("2024-02-29T09:00", "Asia/Kolkata", "2024-02-29T03:30:00Z"),
        ("2026-01-31 09:00:00", "Asia/Kathmandu", "2026-01-31T03:15:00Z"),
        # An offset wins over the zone.
        ("2026-01-31T09:00:00Z", "America/New_York", "2026-01-31T09:00:00Z"),
        ("2026-01-31T09:00:00.250+05:45", "UTC", "2026-01-31T03:15:00.250Z"),
        # The first of two hours, and the first instant after a gap at midnight.
        ("2026-11-01T01:30", "America/New_York", "2026-11-01T05:30:00Z"),
        ("2025-04-25", "Africa/Cairo", "2025-04-24T22:00:00Z"),
    ],
)
def test_reads_a_time_in_its_zone(text, zone, instant):
    assert parse_instant(text, load_zone(zone)) == ms(instant)


@pytest.mark.parametrize(
    "text",
    [
        "tomorrow",
        "20260131",
        "2026-1-31",
        "2026-02-29",
        "2026-13-01",
        "2026-01-31T25:00",
        " 2026-01-31",
        "1769846400000",
        "0000-01-01",
    ],
)
def test_refuses_a_range_with_something_that_is_no_time(text):
    service = steady()
    for chosen in (between(text), between("2026-06-01", text)):
        content = ask(service, chosen)
        assert content["status"] == "refused"
        assert text in reasons(content)["PARAMETER_INVALID"]["message"]


@pytest.mark.parametrize(
    ("instant", "zone", "text"),
    [
        ("2026-01-31T09:00:00Z", "UTC", "2026-01-31T09:00:00Z"),
        ("2026-01-31T09:00:00.007Z", "UTC", "2026-01-31T09:00:00.007Z"),
        ("2026-01-31T03:00:00Z", "America/New_York", "2026-01-30T22:00:00-05:00"),
        ("2026-07-31T03:00:00Z", "America/St_Johns", "2026-07-31T00:30:00-02:30"),
        ("2026-01-31T18:15:00Z", "Asia/Kathmandu", "2026-02-01T00:00:00+05:45"),
    ],
)
def test_writes_an_instant_with_the_offset_of_its_zone(instant, zone, text):
    assert format_instant(ms(instant), load_zone(zone)) == text


@pytest.mark.parametrize(
    "zone", ["Mars/Phobos", "EST", "PST", "+02:00", "GMT+2", "../UTC"]
)
def test_refuses_a_zone_that_is_no_iana_name(zone):
    reason = reasons(ask(steady(), last(1, "day"), zone=zone))["PARAMETER_INVALID"]
    assert "time.zone" in reason["message"] and zone in reason["message"]
    for key in ("zone", "batch_zone"):
        with pytest.raises(AssertionError, match="not a time zone"):
            steady(**{key: zone})


# Buckets, compared with the calendar and with the rows.

# The clocks change on most of these days, in Chile and Egypt at midnight.
DAYS = [
    ("America/New_York", "2026-03-08"),
    ("America/New_York", "2026-11-01"),
    ("Europe/Berlin", "2026-03-29"),
    ("Europe/Berlin", "2026-10-25"),
    ("America/Santiago", "2025-09-07"),
    ("America/Santiago", "2025-04-05"),
    ("Africa/Cairo", "2025-04-25"),
    ("Africa/Cairo", "2025-10-30"),
    ("Australia/Lord_Howe", "2025-10-05"),
    ("Australia/Lord_Howe", "2026-04-05"),
    ("Pacific/Chatham", "2025-04-06"),
    ("Asia/Kathmandu", "2025-12-31"),
    ("Asia/Kolkata", "2026-02-28"),
    ("UTC", "2024-02-29"),
]
# The days around it that are asked for, with weeks and months that are cut off.
SPANS = {
    "5m": (0, 1),
    "15m": (-1, 2),
    "hour": (-3, 4),
    "day": (-5, 5),
    "week": (-20, 16),
    "month": (-45, 40),
}


@cache
def around(day, zone):
    """Make up hits before and after a day, also at the very edges of its hours."""
    chance = random.Random(f"{day} {zone}")  # noqa: S311
    noon = ms(f"{day}T12:00:00")
    times = [noon + chance.randrange(-50 * DAY, 45 * DAY) for _ in range(800)]
    times += [noon + chance.randrange(-2 * DAY, 2 * DAY) for _ in range(400)]
    for number in range(-1, 3):
        start = opens(days_from(day, number), zone)
        times += [start - 1, start, start + HOUR - 1, start + HOUR, start + 3 * HOUR]
    return hits(times), sorted(times)


@pytest.mark.parametrize("grain", SPANS)
@pytest.mark.parametrize(("zone", "day"), DAYS)
def test_every_bucket_holds_the_rows_of_its_time(zone, day, grain):
    pinot, times = around(day, zone)
    first, end = (days_from(day, number) for number in SPANS[grain])
    service = serve(pinot, model(zone=zone), now=times[-1] + DAY)
    content = ask(service, between(first, end), grain=grain)
    inside = [at for at in times if first <= name(at, "day", zone) < end]
    assert content["rows"] == count(inside, grain, zone)
    covered = content["time"]["start"], content["time"]["end"]
    assert covered == (shown(opens(first, zone), zone), shown(opens(end, zone), zone))


# When the complete data ends: at the edge of a unit, just before it, or in the middle.
ENDS = [
    ("UTC", "2024-03-01T00:00:00Z"),
    ("UTC", "2024-02-29T23:59:59.999Z"),
    ("America/New_York", "2026-03-09T03:59:00Z"),
    ("America/New_York", "2026-11-02T05:00:00Z"),
    ("Europe/Berlin", "2026-10-26T12:30:00Z"),
    ("Asia/Kolkata", "2026-03-31T18:30:00Z"),
    ("Africa/Cairo", "2025-04-27T11:00:00Z"),
    ("Pacific/Kiritimati", "2025-12-31T10:00:00Z"),
    ("Pacific/Pago_Pago", "2026-01-01T10:59:00Z"),
]


@cache
def streamed_until(text, zone):
    """Serve a stream that was read up to a time, two hours ago, with rows after it."""
    end = ms(text)
    times = [end + n * 100 * MINUTE + n % 60 for n in range(-1100, 20)]
    for number in range(-40, 2):
        start = opens(days_from(str(local(end, zone).date()), number), zone)
        times += [start - 1, start]
    service = serve(stream(times, end), model(zone=zone), now=end + 2 * HOUR)
    return service, [at for at in times if at < end]


@pytest.mark.parametrize("unit", ["hour", "day", "week", "month"])
@pytest.mark.parametrize(("zone", "end"), ENDS)
def test_last_covers_whole_units_of_the_zone(zone, end, unit):
    service, times = streamed_until(end, zone)
    number = {"hour": 5, "day": 3, "week": 2, "month": 2}[unit]
    units = whole_units_before(ms(end), number, unit, zone)
    counted = [row for row in count(times, unit, zone) if row[0] in units]
    assert ask(service, last(number, unit), grain=unit)["rows"] == counted
    assert ask(service, last(number, unit))["rows"] == [
        [sum(row[1] for row in counted)]
    ]


@pytest.mark.parametrize("unit", ["day", "week", "month"])
@pytest.mark.parametrize(("zone", "end"), ENDS)
def test_to_date_covers_the_current_unit_up_to_the_end_of_the_data(zone, end, unit):
    service, times = streamed_until(end, zone)
    content = ask(service, {"to_date": unit}, grain="day")
    # The clock runs two hours ahead of the data, maybe in the next unit already.
    current = name(ms(end) + 2 * HOUR, unit, zone)
    if ms(end) <= opens(current, zone):
        assert "no complete data yet" in reasons(content)["DATA_NOT_READY"]["message"]
        return
    inside = [at for at in times if name(at, unit, zone) == current]
    assert content["rows"] == count(inside, "day", zone)
    assert content["time"]["end"] == shown(ms(end), zone)


@pytest.mark.parametrize("unit", ["hour", "day", "week", "month"])
@pytest.mark.parametrize(("zone", "end"), ENDS)
def test_include_partial_takes_the_current_unit_as_the_last_one(zone, end, unit):
    service, times = streamed_until(end, zone)
    content = ask(service, last(2, unit), grain=unit, include_partial=True)
    current = name(ms(end), unit, zone)
    units = [*whole_units_before(ms(end), 1, unit, zone), current]
    if name(ms(end) - 1, unit, zone) != current:
        # The current unit has only just begun, so there is nothing of it yet.
        units = whole_units_before(ms(end), 2, unit, zone)
        assert f"only complete {unit}s are counted" in notes(content)
    counted = [row for row in count(times, unit, zone) if row[0] in units]
    assert content["rows"] == counted


def test_an_hour_that_happens_twice_has_two_rows():
    times = [ms(f"2026-11-01T0{hour}:30:00Z") for hour in (4, 5, 6, 6, 7, 7, 7)]
    service = serve(hits(times), model(zone="America/New_York"), now=ms("2026-11-02"))
    content = ask(service, between("2026-11-01", "2026-11-01T03:00"), grain="hour")
    assert content["rows"] == [
        ["2026-11-01T00:00:00-04:00", 1],
        ["2026-11-01T01:00:00-04:00", 1],
        ["2026-11-01T01:00:00-05:00", 2],
        ["2026-11-01T02:00:00-05:00", 3],
    ]


def test_a_range_can_end_in_the_hour_that_happens_twice():
    # By the clock on the wall, it ends a quarter of an hour before it starts.
    chosen = between("2026-11-01T01:30:00-04:00", "2026-11-01T01:15:00-05:00")
    times = range(ms(chosen["start"]), ms("2026-11-01T07:00:00Z"), MINUTE)
    service = serve(hits(times), model(zone="America/New_York"), now=ms("2026-11-02"))
    content = ask(service, chosen)
    assert content["rows"] == [[45]] and "notices" not in content
    assert "(45 minutes, America/New_York)" in content["time"]["text"]


@pytest.mark.parametrize("grain", ["day", "week", "month"])
def test_a_range_can_start_in_a_bucket_from_before_a_clock_change(grain):
    # The day, week and month of this start began in winter time.
    pinot, times = around("2026-03-08", "America/New_York")
    service = serve(pinot, model(zone="America/New_York"), now=times[-1] + DAY)
    content = ask(service, between("2026-03-08T12:00", "2026-04-10"), grain=grain)
    ends = ms("2026-03-08T16:00:00Z"), ms("2026-04-10T04:00:00Z")
    inside = [at for at in times if ends[0] <= at < ends[1]]
    assert content["rows"] == count(inside, grain, "America/New_York")


@pytest.mark.parametrize(
    ("zone", "start", "end", "grain"),
    [
        ("Europe/Berlin", "2026-03-26", "2026-03-29", "day"),
        ("Europe/Berlin", "2026-03-26", "2026-03-31", "hour"),
        # The time of London in winter is that of UTC.
        ("Europe/London", "2026-01-30", "2026-02-02", "month"),
    ],
)
def test_needs_no_zone_from_pinot_if_an_offset_will_do(zone, start, end, grain):
    """Pinot can have older rules for a zone than this server, or not know its name."""

    def unknown(sql, payload):
        if zone in sql:
            payload["exceptions"] = [{"errorCode": 200, "message": "unknown zone"}]

    times = range(opens(start, zone), opens(end, zone), 25 * MINUTE)
    pinot = hits([*times, times[-1] + DAY])
    pinot.tamper = unknown
    service = serve(pinot, model(zone=zone), now=NOW)
    content = ask(service, between(start, end), grain=grain)
    assert content["rows"] == count(times, grain, zone)


@pytest.mark.parametrize(
    ("zone", "start", "end", "said"),
    [
        ("America/New_York", "2026-03-06", "2026-03-10", "2026-03-08 has 23 hours"),
        ("America/New_York", "2026-10-26", "2026-11-02", "2026-11-01 has 25 hours"),
        ("America/Santiago", "2025-09-05", "2025-09-08", "2025-09-07 has 23 hours"),
        ("Africa/Cairo", "2025-10-30", "2025-10-31", "2025-10-30 has 25 hours"),
        (
            "Australia/Lord_Howe",
            "2025-10-04",
            "2025-10-06",
            "2025-10-05 has 23.5 hours",
        ),
        ("America/New_York", "2026-03-09", "2026-03-12", None),
        ("UTC", "2026-03-06", "2026-03-10", None),
    ],
)
def test_says_which_days_are_longer_or_shorter(zone, start, end, said):
    times = range(opens(start, zone), opens(end, zone) + DAY, HOUR)
    service = serve(hits(times), model(zone=zone), now=times[-1] + HOUR)
    for grain in ("day", "week", "month"):
        found = notes(ask(service, between(start, end), grain=grain))
        # The row of a month is named after its first day, so this has to say "day".
        expected = [f"The day {said}"] if said else []
        assert re.findall(r"The day \S+ has \S+ hours", found) == expected
    for grain in ("total", "hour"):
        assert "notices" not in ask(service, between(start, end), grain=grain)


@pytest.mark.parametrize(
    ("chosen", "grain", "cut"),
    [
        (between("2026-06-01T06:00", "2026-06-04"), "day", ["2026-06-01"]),
        (between("2026-06-01", "2026-06-03T18:00"), "day", ["2026-06-03"]),
        (between("2026-05-20", "2026-06-03"), "week", ["2026-05-18", "2026-06-01"]),
        (between("2026-05-15", "2026-06-01"), "month", ["2026-05-01"]),
        (
            between("2026-06-08T09:50", "2026-06-08T10:10"),
            "15m",
            ["2026-06-08T09:45:00Z", "2026-06-08T10:00:00Z"],
        ),
        # The first row is from noon, and the newest from ten on the 9th.
        (between("2026-05-10", "2026-05-14"), "day", ["2026-05-11"]),
        (between("2026-05-11T06:00", "2026-05-11T18:00"), "hour", []),
        ({"to_date": "week"}, "day", ["2026-06-09"]),
        (between("2026-06-01", "2026-06-04"), "day", []),
    ],
)
def test_names_each_bucket_that_is_only_partly_covered(chosen, grain, cut):
    times = [*range(ms("2026-05-11T12:00:00"), NEWEST, HOUR), NEWEST]
    content = ask(serve(hits(times), model(), now=NOW), chosen, grain=grain)
    found = re.findall(rf"The {grain} (\S+) is incomplete, because", notes(content))
    assert found == cut


def test_quiet_minutes_before_the_first_row_are_no_gap():
    times = range(ms("2026-06-01T00:20:00"), NEWEST, HOUR)
    service = serve(hits(times), model(), now=NOW)
    content = ask(service, between("2026-06-01", "2026-06-04"), grain="day")
    assert len(content["rows"]) == 3 and "notices" not in content


def test_leaves_out_buckets_without_rows_and_says_so():
    times = [ms(f"2026-06-{day:02}T12:00:00") for day in (1, 4, 4, 9)]
    service = serve(hits(times), model(), now=NOW)
    content = ask(service, between("2026-06-01", "2026-06-06"), grain="day")
    assert content["rows"] == [["2026-06-01", 1], ["2026-06-04", 2]]
    assert "3 of 5 buckets have no rows" in notes(content)
    assert "2026-06-02, 2026-06-03, 2026-06-05" in notes(content)


# Ranges that start or end in odd places.


@pytest.mark.parametrize(
    ("chosen", "code", "words"),
    [
        (between("2026-06-02", "2026-06-02"), "PARAMETER_INVALID", "before end"),
        (between("2026-06-02", "2026-06-01"), "PARAMETER_INVALID", "before end"),
        # The clocks skip this hour.
        (
            between("2026-03-08T02:00", "2026-03-08T03:00"),
            "PARAMETER_INVALID",
            "before",
        ),
        (between("2026-06-11", "2026-06-12"), "PARAMETER_INVALID", "future"),
        (between("2026-06-11"), "PARAMETER_INVALID", "future"),
        (last(10_000, "month"), "TIME_RANGE_TOO_LARGE", "longer"),
        ({"last": 3}, "PARAMETER_INVALID", "last and unit"),
        ({"unit": "day"}, "PARAMETER_INVALID", "last and unit"),
        ({"end": "2026-06-01"}, "PARAMETER_INVALID", "start"),
        (last(1, "day") | {"to_date": "day"}, "PARAMETER_INVALID", "one of"),
        (last(1, "day") | between("2026-06-01"), "PARAMETER_INVALID", "one of"),
        # There may be rows for these, but not yet all of them.
        (between(shown(NEWEST + 1), "2026-06-10"), "DATA_NOT_READY", "complete up to"),
        (between("2026-06-10T07:00"), "DATA_NOT_READY", "complete up to"),
        ({"to_date": "day"}, "DATA_NOT_READY", "complete up to"),
    ],
)
def test_refuses_a_range_that_can_have_no_numbers(chosen, code, words):
    content = ask(steady(zone="America/New_York"), chosen)
    assert content["status"] == "refused" and "rows" not in content
    assert words in reasons(content)[code]["message"]
    waits = code == "DATA_NOT_READY"
    assert content["refusal"]["retry"] == ("retry_later" if waits else "fix_request")


@pytest.mark.parametrize(("grain", "rows"), [("total", [[0]]), ("day", [])])
def test_a_range_before_the_data_says_when_the_data_starts(grain, rows):
    content = ask(steady(), between("2026-04-01", "2026-04-09"), grain=grain)
    assert (content["status"], content["rows"]) == ("complete", rows)
    [notice] = content["notices"]
    assert notice.startswith("The table has nothing from this time")
    assert f"data starts at {shown(min(STEADY))}, after the end" in notice


@pytest.mark.parametrize("column", ["ts", "hours", "days"])
def test_a_range_with_the_first_row_is_not_before_the_data(column):
    service, unit = steady(column=column), UNITS.get(column, 1)
    first = min(STEADY) // unit * unit
    for end in (first, first + unit):
        content = ask(service, between("2026-05-10", shown(end)))
        assert content["rows"] == [[sum(at < end for at in STEADY)]]
        assert ("nothing from this time" in notes(content)) == (end == first)


@pytest.mark.parametrize("end", [None, "2026-06-10T09:00", "2027-01-01"])
def test_a_range_ends_where_the_complete_data_ends(end):
    content = ask(steady(), between("2026-06-08", end))
    assert content["rows"] == [[sum(at >= ms("2026-06-08") for at in STEADY)]]
    assert content["time"]["end"] == shown(NEWEST + 1)
    # The caller is told that the end was moved, or chosen here.
    assert shown(NEWEST + 1) in notes(content)


def test_an_offset_in_a_range_wins_over_the_zone():
    chosen = between("2026-06-01T00:00:00+02:00", "2026-06-02T00:00:00+02:00")
    content = ask(steady(zone="America/New_York"), chosen)
    first = ms("2026-05-31T22:00:00Z")
    assert content["rows"] == [[sum(first <= at < first + DAY for at in STEADY)]]
    assert content["time"]["start"] == "2026-05-31T18:00:00-04:00"


@pytest.mark.parametrize(
    ("chosen", "zone", "text"),
    [
        (last(1, "day"), "UTC", "2026-06-08 (1 day, UTC)"),
        (last(1, "week"), "UTC", "2026-06-01 to 2026-06-07 (7 days, UTC)"),
        # An hour less, but three days all the same.
        (
            between("2026-03-07", "2026-03-10"),
            "America/New_York",
            "2026-03-07 to 2026-03-09 (3 days, America/New_York)",
        ),
        (
            between("2026-06-01T06:00", "2026-06-01T18:30"),
            "UTC",
            "2026-06-01T06:00:00Z up to 2026-06-01T18:30:00Z (12.5 hours, UTC)",
        ),
    ],
)
def test_says_which_days_or_hours_the_numbers_cover(chosen, zone, text):
    assert ask(steady(zone=zone), chosen)["time"]["text"] == text


# Up to when the data is complete.


# Batches of a zone in which a day starts at five o'clock of UTC.
LIMA = {"batch_grain": "day", "batch_zone": "America/Lima", "completeness_lag": "PT9H"}


@pytest.mark.parametrize(
    ("time", "through"),
    [
        # Without a batch grain, the data ends right after the newest row, which for a
        # column of seconds, hours or days is the end of its last one.
        ({}, "2026-06-09T10:20:30.501Z"),
        ({"column": "stamp"}, "2026-06-09T10:20:30.501Z"),
        ({"column": "seconds"}, "2026-06-09T10:20:31Z"),
        ({"column": "hours"}, "2026-06-09T11:00:00Z"),
        ({"column": "days"}, "2026-06-10T00:00:00Z"),
        ({"column": "hour_ms"}, "2026-06-09T11:00:00Z"),
        ({"column": "day_ms"}, "2026-06-10T00:00:00Z"),
        # With one, it ends with the newest batch, but never after now.
        ({"batch_grain": "hour"}, "2026-06-09T11:00:00Z"),
        ({"batch_grain": "day"}, "2026-06-10T00:00:00Z"),
        ({"batch_grain": "day", "batch_zone": "America/Lima"}, "2026-06-10T05:00:00Z"),
        ({"batch_grain": "day", "batch_zone": "Asia/Kolkata"}, "2026-06-09T18:30:00Z"),
        ({"batch_grain": "week"}, "2026-06-10T12:00:00Z"),
        ({"batch_grain": "month"}, "2026-06-10T12:00:00Z"),
        # A day can still get rows until the lag after its end is over.
        ({"completeness_lag": "PT15M"}, "2026-06-09T10:05:30.501Z"),
        ({"column": "hours", "completeness_lag": "PT25H30M"}, "2026-06-09T10:00:00Z"),
        ({"column": "days", "completeness_lag": "PT36H"}, "2026-06-09T00:00:00Z"),
        ({"column": "days", "completeness_lag": "PT15H"}, "2026-06-09T00:00:00Z"),
        ({"batch_grain": "day", "completeness_lag": "PT15H"}, "2026-06-09T00:00:00Z"),
        ({"batch_grain": "day", "completeness_lag": "PT9H"}, "2026-06-10T00:00:00Z"),
        (LIMA, "2026-06-09T05:00:00Z"),
        # A column of whole days can't tell which rows are from before five o'clock.
        (LIMA | {"column": "days"}, "2026-06-09T00:00:00Z"),
        ({"complete_through": "clock"}, "2026-06-10T12:00:00Z"),
        (
            {"complete_through": "clock", "completeness_lag": "P1D"},
            "2026-06-09T12:00:00Z",
        ),
    ],
)
def test_a_loaded_table_is_complete_up_to(time, through):
    service = steady(**time)
    assert described(service)[0]["data_through"] == through
    content = ask(service, {"to_date": "month"})
    covered = content["time"]["end"], content["time"]["data_through"], content["as_of"]
    assert covered == (through, through, through)
    inside = [at for at in STEADY if ms("2026-06-01") <= at < ms(through)]
    assert content["rows"] == [[len(inside)]]


@pytest.mark.parametrize(
    ("time", "newest", "through"),
    [
        # The newest row says nothing about a partition that is behind or has no rows.
        ({}, "11:58", "11:50"),
        ({}, "03:00", "11:50"),
        ({"completeness_lag": "PT15M"}, "11:58", "11:35"),
        ({"complete_through": "latest_event"}, "11:20", "11:20:00.001"),
        (
            {"complete_through": "latest_event", "completeness_lag": "PT15M"},
            "11:20",
            "11:05:00.001",
        ),
    ],
)
def test_a_stream_is_complete_up_to(time, newest, through):
    times = [ms(f"2026-06-10T{newest}") - n * HOUR // 4 for n in range(200)]
    service = serve(stream(times, ms("2026-06-10T11:50")), model(**time), now=NOW)
    end = ms(f"2026-06-10T{through}")
    assert described(service)[0]["data_through"] == shown(end)
    content = ask(service, between("2026-06-09"))
    assert content["rows"] == [[sum(ms("2026-06-09") <= at < end for at in times)]]


@pytest.mark.parametrize(
    ("time", "through"),
    [
        ({}, "2026-06-10T11:50:00Z"),
        # The newest row is in the stream.
        ({"complete_through": "latest_event"}, "2026-06-10T05:00:00.001Z"),
    ],
)
@pytest.mark.parametrize("undated", [[], [None]])
def test_a_hybrid_table_starts_and_ends_with_its_halves(time, through, undated):
    old = range(ms("2026-06-01T03:00:00"), ms("2026-06-05T06:00:00"), HOUR)
    new = range(ms("2026-06-03T06:00:00"), ms("2026-06-10T06:00:00"), HOUR)
    streamed, fresh = [*new, *undated], ms("2026-06-10T11:50")
    pinot = hits(old, streamed, fresh, ("offline", "realtime"))
    service = serve(pinot, model(**time), now=NOW)
    found, _ = described(service)
    assert (found["data_from"], found["data_through"]) == (shown(old[0]), through)
    assert ask(service, between("2026-06-04", "2026-06-07"))["rows"] == [[3 * 24]]


@pytest.mark.parametrize(
    ("old", "new", "rows", "said"),
    [
        # One batch goes on, so nothing of the stream is there.
        (
            [*range(ms("2026-06-01"), ms("2026-06-05"), HOUR), ms("2050-01-01")],
            range(ms("2026-06-03"), NOW, HOUR),
            2 * 24,
            "newest row is from 2026-06-04T23:00:00Z",
        ),
        # The batches start later than the stream.
        (
            range(ms("2026-06-06"), ms("2026-06-09"), HOUR),
            range(ms("2026-06-01"), NOW, HOUR),
            4 * 24,
            "data starts at 2026-06-06T00:00:00Z",
        ),
    ],
)
def test_rows_that_a_hybrid_table_hides_are_not_its_data(old, new, rows, said):
    # The broker reads the stream only from a day before the newest row of the batches.
    service = serve(hits(old, new, NOW, ("offline", "realtime")), model(), now=NOW)
    content = ask(service, between("2026-06-03", "2026-06-10"))
    assert content["rows"] == [[rows]] and said in notes(content)


@pytest.mark.parametrize("batches", [None, "day"])
@pytest.mark.parametrize("column", ["ts", "stamp", "days"])
@pytest.mark.parametrize(
    "odd", [[None], [ms("0001-01-01")], [NOW + DAY, ms("2099-01-01"), TOO_LATE]]
)
def test_rows_from_the_future_or_without_a_time_dont_count(odd, column, batches):
    time = {"column": column, "batch_grain": batches}
    service = serve(hits([*STEADY, *odd]), model(**time), now=NOW)
    clean = steady(**time)
    assert described(service) == described(clean)
    for chosen in (last(7, "day"), {"to_date": "month"}, between("2026-05-01")):
        found, expected = ask(service, chosen), ask(clean, chosen)
        assert (found["rows"], notes(found)) == (expected["rows"], notes(expected))


@pytest.mark.parametrize("column", ["stamp", "days", "hour_ms"])
def test_a_stored_default_hides_no_start_without_null_vectors(column):
    service = serve(hits([*STEADY, None], nulls=False), model(column=column), now=NOW)
    assert described(service) == described(steady(column=column))


def test_a_condition_for_rows_without_a_time_is_only_there_if_it_is_needed():
    # Pinot can't use a star-tree index with it.
    for times, is_there in ((STEADY, False), ([*STEADY, None], True)):
        content = ask(serve(hits(times), model(), now=NOW), last(7, "day"))
        assert ('"ts" IS NOT NULL' in content["provenance"]["sql"]) == is_there


def test_rows_without_a_time_are_left_out_until_a_look_finds_none():
    session = serve(hits(STEADY), model(), now=NOW).session("hits")
    assert session.bound.time.has_time == '"ts" IS NOT NULL'
    session.seen()
    assert session.bound.time.has_time == ""


MONTH = {"to_date": "month"}


def run(service, query):
    asked = VerifiedRequest(dataset="hits", id=query, time=MONTH)
    return service.run_verified_query(asked).content


def look_up(service, **more):
    asked = LookupRequest(dataset="hits", dimension="site", time=MONTH, **more)
    return service.lookup_values(asked).content


@pytest.mark.parametrize(
    "asked",
    [
        lambda service: ask(service, MONTH),
        lambda service: ask(service, MONTH, as_of=shown(NOW)),
        lambda service: run(service, "written"),
        lambda service: run(service, "saved"),
        lambda service: look_up(service),
        lambda service: look_up(service, values=["null"]),
    ],
    ids=["query", "as_of", "SQL", "saved request", "list of values", "values"],
)
def test_no_tool_counts_a_row_without_a_time_in_a_range(asked):
    # Pinot stores the time of the load for these rows, and the range covers it.
    known = {
        "question": "How many hits were there?",
        "verified": {"by": "web-data", "at": "2026-06-01"},
    }
    count = 'SELECT COUNT(*) AS "hits" FROM "hits"'
    sql = f"{count} WHERE {{{{time_range}}}} LIMIT {{{{limit}}}}"
    queries = [
        known | {"id": "written", "sql": sql},
        known | {"id": "saved", "request": {"metrics": ["hits"]}},
    ]
    written = model(complete_through="clock") | {"verified_queries": queries}
    service = serve(hits([*STEADY, None, None]), written, now=NOW)
    counted = asked(service)["rows"][0][-1]
    assert counted == sum(at >= ms("2026-06-01") for at in STEADY)


@pytest.mark.parametrize("column", ["ts", "stamp"])
def test_the_check_of_sql_has_nothing_against_the_queries_of_this_server(column):
    pinot = hits([*STEADY, None, NOW + DAY])
    service = serve(pinot, model({"read_query": "check"}, column=column), now=NOW)
    ask(service, MONTH)
    assert len(pinot.queries) > 4
    for query in pinot.queries:
        assert service.objections(query.sql) == [], query.sql


def test_a_row_without_a_time_counts_when_it_was_loaded_if_nothing_marks_it():
    service = serve(hits([*STEADY, None], nulls=False), model(), now=NOW)
    assert described(service)[0]["data_through"] == shown(LOADED + 1)
    assert ask(service, between("2026-06-10"))["rows"] == [[1]]


@pytest.mark.parametrize(
    ("nulls", "missing", "rows"),
    [
        (True, None, [[NEWEST]]),
        # Nobody can tell these rows then, so the model has to say that they count.
        (False, None, None),
        (False, "keep", [[LOADED]]),
    ],
)
def test_the_time_of_a_load_is_not_the_newest_one_without_a_word(nulls, missing, rows):
    seen = {"id": "seen", "aggregation": "max", "column": "ts", "missing": missing}
    newest = {"id": "newest", "measure": "seen", "description": "The newest hit."}
    written = model(complete_through="clock")
    written["measures"].append(seen)
    written["metrics"].append(newest)
    service = serve(hits([*STEADY, None], nulls=nulls), written, now=NOW)
    time = {"range": between("2026-06-01")}
    content = send(service, {"dataset": "hits", "metrics": ["newest"], "time": time})
    assert content.get("rows") == rows
    assert ("Say missing: keep" in str(content.get("refusal"))) == (rows is None)


@pytest.mark.parametrize(
    ("column", "times"),
    [
        ("ts", []),
        ("ts", [None]),
        ("stamp", [None]),
        ("ts", [ms("2099-01-01")]),
        ("ts", [TOO_LATE]),
    ],
)
def test_a_table_without_rows_says_so(column, times):
    service = serve(hits(times), model(column=column), now=NOW)
    content = ask(service, last(7, "day"))
    assert (content["status"], content["rows"]) == ("complete", [[0]])
    assert "no rows with a time up to now" in notes(content)
    assert ask(service, last(7, "day"), grain="day")["rows"] == []
    # Nobody can say up to when the rows are there, if there are none.
    assert "data_through" not in content["time"] | described(service)[0]


@pytest.mark.parametrize(
    ("chosen", "as_of"),
    [
        ({}, ""),
        ({"to_date": "day"}, ""),
        (last(1, "day"), ""),
        (last(1, "day"), "2026-06-10T07:00"),
        (between("2026-06-09"), ""),
        (between("2026-06-09", "2026-07-01"), ""),
        (between("2026-06-10T07:00"), ""),
    ],
)
def test_no_rows_are_not_called_complete_data(chosen, as_of):
    service = serve(hits([]), model(completeness_lag="PT13H"), now=NOW)
    said = str(ask(service, chosen, as_of))
    assert "The table has no rows with a time up to now." in said
    assert not re.search("complete (up to|now|day)|data ends", said)


def test_last_waits_for_the_end_of_a_day_unless_it_was_loaded_whole():
    for time, day in (({}, "2026-06-08"), ({"batch_grain": "day"}, "2026-06-09")):
        content = ask(steady(**time), last(1, "day"))
        assert content["time"]["start"] == f"{day}T00:00:00Z"
        assert content["rows"] == [[sum(name(at, "day") == day for at in STEADY)]]
        assert ("data ends before now" in notes(content)) == (day == "2026-06-08")


@pytest.mark.parametrize(
    ("chosen", "said"),
    [
        (last(1, "day"), True),
        (between("2026-06-05"), True),
        (between("2026-06-05", "2026-06-09T11:00"), False),
    ],
)
def test_says_if_the_newest_row_is_long_before_the_end(chosen, said):
    content = ask(steady(complete_through="clock"), chosen)
    assert ("newest row is from 2026-06-09T10:20" in notes(content)) == said


@pytest.mark.parametrize("column", ["ts", "hours", "days"])
@pytest.mark.parametrize(
    ("newest", "said"),
    [
        ("2026-06-08T23:50", True),
        # The rows of a day can all have the time of its start.
        ("2026-06-09T00:00", False),
        ("2026-06-09T18:00", False),
    ],
)
def test_says_if_the_last_day_of_a_longer_range_is_missing(newest, said, column):
    times = [*range(ms("2026-06-01"), ms("2026-06-09"), 10 * MINUTE), ms(newest)]
    clock = model(column=column, complete_through="clock")
    for days in (2, 7):
        content = ask(serve(hits(times), clock, now=NOW), last(days, "day"))
        assert ("newest row is from" in notes(content)) == said


def loaded(*sizes, extra=(), **time):
    """Serve a table whose last days have these numbers of rows, from 3 o'clock on.

    The last one is June 9. In New York, the rows of each day are from two days.
    """
    first = ms("2026-06-10T03:00:00") - len(sizes) * DAY
    times = [
        first + day * DAY + n * MINUTE
        for day, size in enumerate(sizes)
        for n in range(size)
    ]
    return serve(hits([*times, *extra]), model(batch_grain="day", **time), now=NOW)


@pytest.mark.parametrize(
    ("sizes", "chosen", "more", "warned"),
    [
        ((100, 100, 5), last(1, "day"), {}, True),
        ((100, 100, 5), {"to_date": "week"}, {}, True),
        # Rows from the future don't make the newest day any larger.
        ((100, 100, 5), last(1, "day"), {"extra": [NOW + DAY] * 100}, True),
        # A batch is still a day of UTC.
        ((100, 100, 5), last(1, "day"), {"zone": "America/New_York"}, True),
        ((100, 100, 60), last(1, "day"), {}, False),
        ((100, 5, 100), last(3, "day"), {}, False),
        # The thin day isn't in this range.
        ((100, 100, 5), between("2026-06-07", "2026-06-09"), {}, False),
    ],
)
def test_warns_of_a_thin_newest_batch(sizes, chosen, more, warned):
    said = notes(ask(loaded(*sizes, **more), chosen))
    assert ("may still be loading" in said) == warned
    assert ("2026-06-09, has 5 rows and the one before has 100" in said) == warned


def test_batches_are_for_tables_that_are_loaded():
    service = serve(stream(STEADY, NOW), model(batch_grain="day"), now=NOW)
    message = reasons(ask(service, last(1, "day")))["STALE_MODEL"]["message"]
    assert "batch_grain is for tables without a REALTIME part" in message


def test_a_batch_can_be_a_week_or_a_month():
    # Of June there are three rows, the last two in the week of the 8th.
    times = [*range(ms("2026-05-04"), ms("2026-06-01"), HOUR)]
    times += [ms(day) for day in ("2026-06-01", "2026-06-08", "2026-06-09")]
    for grain, thin in (("month", "2026-06-01, has 3 rows"), ("week", None)):
        service = serve(hits(times), model(batch_grain=grain), now=NOW)
        said = notes(ask(service, {"to_date": "month"}))
        assert (thin in said) if thin else ("may still be loading" not in said)


# A question with the as_of of an earlier one.

SO_FAR = [{"to_date": "month"}, {"to_date": "day"}, between("2026-06-10T03:30")]


def later(column, chosen, streams=True, **time):
    """Ask, let rows arrive for 20 minutes, and ask again with and without as_of."""
    first, second = NOW + 7 * MINUTE, NOW + 27 * MINUTE
    contents = []
    for now, holds in ((first, False), (second, True), (second, False)):
        times = range(NOW - 10 * HOUR, now, 3 * MINUTE)
        pinot = stream(times, now) if streams else hits(times)
        as_of = contents[0]["as_of"] if holds else ""
        service = serve(pinot, model(column=column, **time), now=now)
        contents.append(ask(service, chosen, as_of))
    return contents


@pytest.mark.parametrize("streams", [True, False])
@pytest.mark.parametrize("column", ["ts", "stamp", "seconds"])
@pytest.mark.parametrize("chosen", SO_FAR)
def test_as_of_covers_the_same_data_again(chosen, column, streams):
    before, again, after = later(column, chosen, streams)
    assert again["rows"] == before["rows"] and again["as_of"] == before["as_of"]
    assert again["time"]["end"] == before["time"]["end"]
    assert after["rows"][0][0] > before["rows"][0][0]


@pytest.mark.parametrize(
    "chosen", [last(2, "hour"), last(2, "day"), {"to_date": "day"}]
)
def test_as_of_counts_from_the_day_of_the_earlier_question(chosen):
    first, second = (
        serve(hits(range(NOW - 4 * DAY, now, 7 * MINUTE)), model(), now=now)
        for now in (NOW, NOW + DAY)
    )
    before = ask(first, chosen, grain="hour")
    again = ask(second, chosen, before["as_of"], grain="hour")
    assert again["rows"] == before["rows"]
    assert ask(second, chosen, grain="hour")["rows"][0] != before["rows"][0]


@pytest.mark.parametrize(
    ("own", "asked"),
    [
        ("America/New_York", ""),
        ("UTC", "America/New_York"),
        ("America/New_York", "Asia/Kolkata"),
    ],
)
def test_an_as_of_without_an_offset_is_in_the_zone_of_the_request(own, asked):
    content = ask(steady(zone=own), last(2, "day"), "2026-06-01", zone=asked)
    start, end = (opens(day, asked or own) for day in ("2026-05-30", "2026-06-01"))
    assert content["time"]["start"] == shown(start, asked or own)
    assert content["as_of"] == content["time"]["end"] == shown(end, asked or own)
    assert content["rows"] == [[sum(start <= at < end for at in STEADY)]]


def test_an_unknown_zone_is_the_only_problem_of_an_as_of():
    content = ask(steady(), last(2, "day"), "2026-06-01", zone="America/Nowhere")
    [reason] = content["refusal"]["reasons"]
    assert reason["message"].startswith("time.zone")


@pytest.mark.parametrize("as_of", ["yesterday", "2026-06-31", "2026-06-10T12:00:01Z"])
def test_refuses_an_as_of_that_no_result_can_have(as_of):
    content = ask(steady(), last(1, "day"), as_of)
    assert "as_of" in reasons(content)["PARAMETER_INVALID"]["message"]


def test_refuses_a_range_that_starts_before_the_calendar():
    content = ask(steady(), last(7, "day"), "0001-01-03")
    assert [*reasons(content)] == ["PARAMETER_INVALID"]


@pytest.mark.parametrize(
    ("column", "end"), [("hours", "2026-06-08T10:00:00"), ("days", "2026-06-08")]
)
def test_an_as_of_within_a_stored_hour_or_day_goes_back_to_its_start(column, end):
    asked = {"to_date": "month"}, "2026-06-08T10:20:00Z"
    content = ask(steady(column=column), *asked)
    held = range(ms("2026-06-01"), ms(end))
    assert content["rows"] == [[sum(at in held for at in STEADY)]]
    assert f"as_of was read as {shown(ms(end))}" in notes(content)


@pytest.mark.parametrize("chosen", [last(1, "day"), between("2026-06-08"), None])
@pytest.mark.parametrize("held", ["2026-06-10T01:00:00Z", shown(NEWEST + 2)])
def test_an_as_of_after_the_complete_data_is_refused(chosen, held):
    # Nothing tells which rows the time after the complete data will have yet.
    content = ask(steady(range_required=chosen is not None), chosen, held)
    [reason] = content["refusal"]["reasons"]
    assert reason["code"] == "PARAMETER_INVALID"
    assert reason["limit"] == shown(NEWEST + 1)
    assert reason["requested"] == shown(ms(held))
    assert reason["message"].startswith("as_of: the data is complete only up to")
    assert not {"rows", "time", "as_of"} & content.keys()


@pytest.mark.parametrize("chosen", [last(1, "day"), None])
def test_an_as_of_at_the_end_of_the_complete_data_is_kept(chosen):
    service = steady(range_required=chosen is not None)
    before = ask(service, chosen)
    held = ask(service, chosen, shown(NEWEST + 1))
    assert held["status"] == "complete" and held["rows"] == before["rows"]
    assert held["time"]["data_through"] == shown(NEWEST + 1)


def test_an_as_of_within_the_lag_is_refused():
    service = steady(completeness_lag="PT2H")
    content = ask(service, last(1, "hour"), shown(NEWEST - HOUR))
    reason = reasons(content)["PARAMETER_INVALID"]
    assert reason["limit"] == shown(NEWEST + 1 - 2 * HOUR)


def test_all_rows_after_the_complete_data_have_no_as_of():
    # They count, but an as_of that took them in would be refused.
    service = steady(completeness_lag="PT2H", range_required=False)
    content = ask(service)
    assert content["rows"] == [[len(STEADY)]] and "as_of" not in content


def test_an_as_of_before_the_data_finds_nothing_and_says_why():
    content = ask(steady(), last(7, "day"), "2020-01-01T00:00:00Z")
    assert content["time"]["start"] == "2019-12-25T00:00:00Z"
    assert content["rows"] == [[0]] and "data starts at" in notes(content)


# Columns that hold seconds, hours or days.


FINER = ["stamp", "seconds", "hours", "hour_ms", "hour_stamp"]


@pytest.mark.parametrize(
    ("column", "zone"),
    [
        *product(FINER, ["UTC", "America/New_York"]),
        ("days", "UTC"),
        ("day_ms", "UTC"),
    ],
)
def test_every_kind_of_column_gives_the_same_numbers(column, zone):
    pinot, times = around("2026-03-08", "America/New_York")
    service = serve(pinot, model(column=column, zone=zone), now=times[-1] + DAY)
    first, end = "2026-02-26", "2026-03-11"
    inside = [at for at in times if first <= name(at, "day", zone) < end]
    for grain in ("hour",) * (column in FINER) + ("day", "week", "month"):
        content = ask(service, between(first, end), grain=grain)
        assert content["rows"] == count(inside, grain, zone)


@pytest.mark.parametrize("column", UNITS)
@pytest.mark.parametrize(
    "chosen",
    [{"to_date": "month"}, between("2026-06-08"), between("2026-06-08", "2026-07-01")],
)
def test_a_range_can_end_in_an_hour_or_day_that_is_under_way(column, chosen):
    now = NOW + 7 * MINUTE + 300
    times = [now - 1 - n * 7 * MINUTE for n in range(900)]
    service = serve(stream(times, now), model(column=column), now=now)
    content = ask(service, chosen)
    # More rows can still get the second that is under way.
    second = "00" if column == "seconds" else "00.300"
    assert content["time"]["end"] == f"2026-06-10T12:07:{second}Z"
    start, end = (ms(content["time"][key]) for key in ("start", "end"))
    assert content["rows"] == [[sum(start <= at < end for at in times)]]


@pytest.mark.parametrize("lag", ["PT15M", "P1D"])
@pytest.mark.parametrize("column", ["ts", *UNITS])
def test_a_lag_leaves_out_an_hour_or_day_that_can_still_get_rows(column, lag):
    times = range(ms("2026-05-20"), NOW, 10 * MINUTE)
    service = serve(
        stream(times, NOW), model(column=column, completeness_lag=lag), now=NOW
    )
    content = ask(service, {"to_date": "month"})
    unit = UNITS.get(column, 1)
    end = (NOW - parse_duration(lag)) // unit * unit
    assert content["time"]["end"] == content["as_of"] == shown(end)
    assert content["rows"] == [[sum(ms("2026-06-01") <= at < end for at in times)]]
    assert ask(service, last(1, "day"))["time"]["end"] <= shown(end)


@pytest.mark.parametrize("column", ["ts", "stamp", "hour_stamp"])
def test_asks_for_the_start_of_a_bucket_as_a_number(column):
    # A TIMESTAMP comes back as text in the zone of Pinot's server. With an index for
    # it, so does DATETRUNC.
    content = ask(steady(column=column), last(1, "day"), grain="hour")
    bucket, _ = content["provenance"]["sql"].split(' AS "time_bucket"')
    assert re.fullmatch(r"SELECT CAST\(.+ AS LONG\)", bucket)


@pytest.mark.parametrize(
    ("column", "chosen", "time", "words"),
    [
        ("days", last(2, "day"), {"zone": "America/New_York"}, "days of UTC"),
        ("day_ms", last(2, "day"), {"zone": "Asia/Kolkata"}, "days of UTC"),
        ("hours", last(2, "day"), {"zone": "Asia/Kolkata"}, "hours of UTC"),
        ("hour_ms", last(2, "day"), {"zone": "Asia/Kathmandu"}, "hours of UTC"),
        ("days", last(2, "day"), {"grain": "hour"}, "day is the finest grain"),
        ("hours", last(2, "day"), {"grain": "15m"}, "hour is the finest grain"),
        ("days", between("2026-06-01T06:00", "2026-06-03"), {}, "whole days"),
        ("days", between("2026-06-01", "2026-06-02T06:00"), {}, "whole days"),
        ("days", last(12, "hour"), {}, "whole days"),
        ("hours", between("2026-06-01T06:30", "2026-06-03"), {}, "whole hours"),
        ("seconds", between("2026-06-01T06:00:00.5Z"), {}, "whole seconds"),
    ],
)
def test_refuses_to_split_what_the_column_holds_whole(column, chosen, time, words):
    content = ask(steady(column=column), chosen, **time)
    assert words in reasons(content)["PARAMETER_INVALID"]["message"]


def test_a_column_of_days_cant_have_days_of_another_zone():
    content = ask(steady(column="days", zone="Europe/Berlin"), last(1, "day"))
    message = reasons(content)["STALE_MODEL"]["message"]
    assert "whole days" in message and "UTC" in message


BUCKETS = [{"column": "hours", "grain": "hour"}, {"column": "day_ms", "grain": "day"}]


@pytest.mark.parametrize(
    ("zone", "grain", "bounded_by", "grouped_by"),
    [
        ("UTC", "day", "day_ms", ["day_ms"]),
        ("UTC", "week", "day_ms", ["day_ms"]),
        ("UTC", "total", "day_ms", []),
        ("UTC", "hour", "day_ms", ["hours"]),
        ("UTC", "15m", "day_ms", ["ts"]),
        # A day of New York starts with an hour of UTC, but not with a day.
        ("America/New_York", "day", "hours", ["hours"]),
        ("America/New_York", "hour", "hours", ["hours"]),
        ("Asia/Kolkata", "day", "ts", ["ts"]),
        ("Asia/Kolkata", "hour", "ts", ["ts"]),
    ],
)
def test_bucket_columns_are_used_where_they_give_the_same_numbers(
    zone, grain, bounded_by, grouped_by
):
    pinot, times = around("2026-03-08", "America/New_York")
    chosen, now = between("2026-03-07", "2026-03-10"), times[-1] + DAY
    plain = ask(serve(pinot, model(zone=zone), now=now), chosen, grain=grain)
    service = serve(pinot, model(zone=zone, bucket_columns=BUCKETS), now=now)
    content = ask(service, chosen, grain=grain)
    assert content["rows"] == plain["rows"] and content["time"] == plain["time"]
    select, bounds = content["provenance"]["sql"].split("WHERE")
    assert re.findall(r'"(\w+)" (?:>=|<) ', bounds) == [bounded_by, bounded_by]
    assert sorted(set(re.findall(r'"(\w+)"', select)) & {*FORMATS}) == grouped_by


def test_bucket_columns_dont_count_the_rest_of_a_day():
    pinot, times = around("2026-03-08", "America/New_York")
    now = ms("2026-03-09T17:30:00Z")
    service = serve(pinot, model(bucket_columns=BUCKETS), now=now)
    content = ask(service, {"to_date": "week"}, grain="day")
    ends = ms("2026-03-09"), ms(content["time"]["end"])
    counted = sum(ends[0] <= at < ends[1] for at in times)
    assert content["rows"] == [["2026-03-09", counted]]


@pytest.mark.parametrize("unit", ["day", "hour"])
def test_a_column_with_finer_times_than_its_model_says_is_not_used(unit):
    content = ask(steady(resolution=unit), last(2, "day"), grain=unit)
    assert content["status"] == "refused" and "rows" not in content
    assert f"start of each {unit}" in reasons(content)["STALE_MODEL"]["message"]


@pytest.mark.parametrize(
    ("column", "grain"), [("ts", "day"), ("stamp", "hour"), ("days", "hour")]
)
def test_a_bucket_column_that_doesnt_hold_the_starts_is_not_needed(column, grain):
    plain = ask(steady(), last(2, "day"), grain=grain)
    odd = steady(bucket_columns=[{"column": column, "grain": grain}])
    content = ask(odd, last(2, "day"), grain=grain)
    assert (content["status"], content["rows"]) == ("complete", plain["rows"])
    assert content["provenance"]["sql"] == plain["provenance"]["sql"]


def test_a_bucket_that_pinot_starts_at_another_time_is_not_shown():
    def an_hour_late(sql, payload):
        if "DATETRUNC" in sql:
            payload["resultTable"]["rows"][0][0] += HOUR

    pinot = hits(STEADY)
    pinot.tamper = an_hour_late
    service = serve(pinot, model(zone="Europe/Berlin"), now=NOW)
    content = ask(service, last(2, "day"), grain="day")
    assert content["status"] == "refused" and "rows" not in content
    [message] = [reason["message"] for reason in reasons(content).values()]
    assert "Europe/Berlin" in message and "Use UTC" in message
    # Without a zone, there is nothing that the caller could change.
    content = ask(service, last(2, "day"), grain="day", zone="UTC")
    assert content["status"] == "incomplete" and "rows" not in content
    assert content["incomplete"]["code"] == "UNVERIFIABLE_RESPONSE"


@pytest.mark.parametrize(
    ("day", "refused"),
    [
        ("2025-11-02", ["day"]),
        # A month can start with such a day, too.
        ("2020-11-01", ["day", "month"]),
    ],
)
def test_a_day_with_two_midnights_cant_be_split_by_day(day, refused):
    zone, first, end = "America/Havana", days_from(day, -3), days_from(day, 3)
    times = range(opens(first, zone), opens(end, zone), HOUR)
    service = serve(hits([*times, times[-1] + DAY]), model(zone=zone), now=NOW)
    for grain in ("total", "hour", "day", "week", "month"):
        content = ask(service, between(first, end), grain=grain)
        if grain in refused:
            assert "Use UTC" in reasons(content)["PARAMETER_INVALID"]["message"]
        else:
            assert sum(row[-1] for row in content["rows"]) == len(times)


# Limits, defaults, and what is offered instead.


def test_asks_for_a_range_if_there_is_none():
    content = ask(steady(zone="America/New_York"))
    assert content["status"] == "needs_clarification" and "rows" not in content
    [item] = content["clarification"]["open_items"]
    assert item["code"] == "TIME_RANGE_REQUIRED"
    assert shown(NEWEST + 1, "America/New_York") in item["question"]


@pytest.mark.parametrize(
    ("first", "usual"),
    [
        ("2026-05-20", [last(7, "day"), last(4, "week"), last(1, "month")]),
        ("2026-06-03", [last(7, "day"), last(4, "week")]),
        ("2026-06-08", [last(7, "day")]),
        ("2026-06-10", []),
    ],
)
def test_asks_for_a_range_without_offering_one_from_before_the_data(first, usual):
    service = serve(stream(range(ms(first), NOW, HOUR), NOW), model(), now=NOW)
    content = ask(service)
    [item] = content["clarification"]["open_items"]
    assert [choice["value"] for choice in item.get("choices", [])] == usual
    calls = [call["arguments"] for call in content.get("follow_ups", [])]
    assert [call["time"]["range"] for call in calls] == usual
    assert all(send(service, call)["rows"][0][0] for call in calls)


def test_asks_for_a_range_if_no_usual_one_is_short_enough():
    content = ask(steady({"max_time_range": "PT12H"}, column="days"))
    [item] = content["clarification"]["open_items"]
    assert item["code"] == "TIME_RANGE_REQUIRED" and "choices" not in item


@pytest.mark.parametrize(
    ("column", "zone"),
    [
        ("days", "America/New_York"),
        ("days", "Europe/London"),
        ("hours", "Asia/Kolkata"),
    ],
)
def test_asks_for_no_range_if_the_zone_allows_none(column, zone):
    content = ask(steady(column=column), zone=zone)
    [reason] = content["refusal"]["reasons"]
    assert reason["message"].endswith(f"split into days of {zone}. Use UTC.")
    assert "clarification" not in content


@pytest.mark.parametrize(
    ("first", "usual"), [("2026-09-01", [last(7, "day")]), ("2026-11-10", [])]
)
def test_asks_for_a_range_if_the_zone_allows_a_recent_one(first, usual):
    # The time of London is that of UTC again since October 25.
    now = ms("2026-11-10T12:00")
    pinot = stream(range(ms(first), now, HOUR), now)
    service = serve(pinot, model(column="days"), now=now)
    content = ask(service, zone="Europe/London")
    [item] = content["clarification"]["open_items"]
    assert item["code"] == "TIME_RANGE_REQUIRED"
    calls = [call["arguments"] for call in content.get("follow_ups", [])]
    assert [call["time"]["range"] for call in calls] == usual
    assert all(send(service, call)["status"] == "complete" for call in calls)


def test_covers_all_rows_if_no_range_is_required():
    times = [*STEADY, ms("2020-01-01")]
    service = serve(hits(times), model(range_required=False), now=NOW)
    content = ask(service)
    assert content["rows"] == [[len(times)]]
    assert "rows from any time count" in notes(content)
    # A split by time still needs a range.
    assert ask(service, grain="day")["status"] == "needs_clarification"


def test_a_default_range_that_the_column_cant_have_is_not_used():
    service = steady(column="days", default_range=last(6, "hour"))
    [item] = ask(service)["clarification"]["open_items"]
    assert item["code"] == "TIME_RANGE_REQUIRED"
    assert "default_range" not in described(service)[0]
    assert ask(service, last(1, "day"))["status"] == "complete"


def test_batches_are_not_finer_than_the_column():
    content = ask(steady(column="days", batch_grain="hour"), last(1, "day"))
    message = reasons(content)["STALE_MODEL"]["message"]
    assert "days holds whole days, so batch_grain can't be hour" in message


def test_uses_the_default_range_and_says_so():
    service = steady(default_range=last(2, "week"))
    content = ask(service)
    weeks = {"2026-05-25", "2026-06-01"}
    assert content["rows"] == [[sum(name(at, "week") in weeks for at in STEADY)]]
    assert "last 2 complete weeks" in notes(content)
    # With the current week, one of them isn't complete.
    assert "covers the last 2 weeks" in notes(ask(service, include_partial=True))
    assert "default" not in notes(ask(service, last(1, "day")))


@pytest.mark.parametrize(
    ("policy", "grain", "start", "longest", "code"),
    [
        ({}, "total", "2026-03-01", "92 days", "TIME_RANGE_TOO_LARGE"),
        (
            {"max_time_range": "P3D"},
            "day",
            "2026-05-29",
            "3 days",
            "TIME_RANGE_TOO_LARGE",
        ),
        ({}, "hour", "2026-05-18", "14 days", "GRAIN_WINDOW_EXCEEDED"),
        ({}, "15m", "2026-05-29", "3 days", "GRAIN_WINDOW_EXCEEDED"),
        ({}, "5m", "2026-05-31", "1 day", "GRAIN_WINDOW_EXCEEDED"),
        (
            {"grain_limits": {"week": "P28D"}},
            "week",
            "2026-05-04",
            "28 days",
            "GRAIN_WINDOW_EXCEEDED",
        ),
    ],
)
def test_the_longest_range_is_allowed_and_nothing_longer(
    policy, grain, start, longest, code
):
    service = steady(policy)
    content = ask(service, between(start, "2026-06-01"), grain=grain)
    assert content["status"] == "complete"
    refused = ask(service, between(start, "2026-06-01T00:01"), grain=grain)
    reason = reasons(refused)[code]
    assert (reason["limit"], reason["requested"]) == (longest, f"{longest} 1 minute")


@pytest.mark.parametrize(
    ("chosen", "grain"),
    [
        (between("2026-08-09", "2026-11-09"), "total"),
        (between("2026-11-01", "2026-11-02"), "5m"),
        (between("2026-10-26", "2026-11-09"), "hour"),
        # 24 hours by a stopwatch are 25 on the wall here.
        (between("2026-03-07T12:00", "2026-03-08T13:00"), "5m"),
    ],
)
def test_a_clock_change_makes_no_range_too_long(chosen, grain):
    pinot, now = hits([*STEADY, ms("2026-11-30")]), ms("2026-12-01")
    service = serve(pinot, model(zone="America/New_York"), now=now)
    assert ask(service, chosen, grain=grain)["status"] == "complete"


SHORT = {"max_time_range": "P3D"}
MIXED = {"max_time_range": "P31D", "grain_limits": {"day": "P7D"}}


@pytest.mark.parametrize(
    ("policy", "days"),
    [
        ({}, {"5m": 1, "hour": 14, "day": 92, "total": 92}),
        (SHORT, {"5m": 1, "hour": 3, "day": 3, "total": 3}),
        (MIXED, {"5m": 1, "hour": 14, "day": 7, "total": 31}),
    ],
)
@pytest.mark.parametrize("zone", ["UTC", "America/New_York", "Asia/Kathmandu"])
@pytest.mark.parametrize("end", ["", "2026-06-05T07:21:00Z"])
def test_offers_the_longest_range_that_runs(end, zone, policy, days):
    service = steady(policy, zone=zone)
    asked = ms(end) if end else NEWEST + 1
    for grain, longest in days.items():
        refused = ask(service, between("2026-02-01", end), grain=grain)
        [item] = refused["follow_ups"]
        content = send(service, item["arguments"])
        assert (refused["status"], content["status"]) == ("refused", "complete")
        # The length by the clock on the wall, so without the offsets.
        first, past = (ms(content["time"][key][:19]) for key in ("start", "end"))
        assert past - first == longest * DAY
        # Whole days and hours may end a little earlier.
        assert 0 <= asked - ms(content["time"]["end"]) < DAY


def test_a_range_that_is_a_little_too_long_gets_a_shorter_one():
    service = steady()
    chosen = between("2026-05-20T06:30", "2026-06-03T06:40")
    item = ask(service, chosen, grain="hour")["follow_ups"][-1]
    time = send(service, item["arguments"])["time"]
    assert (time["grain"], time["end"]) == ("hour", "2026-06-03T06:00:00Z")
    assert "2026-05-20T06:30" < time["start"] < "2026-05-22"


@pytest.mark.parametrize("column", ["ts", "seconds", "days"])
def test_a_range_that_only_its_last_month_makes_too_long_gets_the_others(column):
    service = steady(column=column)
    [item] = ask(service, between("2026-03-01"), grain="month")["follow_ups"]
    whole = "Only 2026-03-01 to 2026-05-31 (92 days, UTC) instead of 10"
    assert item["why"].startswith(whole)
    assert send(service, item["arguments"])["status"] == "complete"


@pytest.mark.parametrize(
    ("grain", "start", "coarser"),
    [
        ("5m", "2026-06-01", "hour"),
        ("15m", "2026-05-20", "day"),
        ("hour", "2026-05-20", "day"),
    ],
)
def test_offers_the_same_range_with_a_coarser_grain(grain, start, coarser):
    service = steady()
    item = ask(service, between(start), grain=grain)["follow_ups"][0]
    expected = ask(service, between(start), grain=coarser)
    content = send(service, item["arguments"])
    assert (content["rows"], content["time"]) == (expected["rows"], expected["time"])


@pytest.mark.parametrize(
    ("grain", "policy"),
    [
        ("total", {}),
        ("day", {}),
        ("month", {}),
        ("5m", {}),
        ("hour", {}),
        ("total", SHORT),
    ],
)
def test_every_choice_of_a_range_runs(grain, policy):
    service = steady(policy)
    follow_ups = ask(service, grain=grain)["follow_ups"]
    assert follow_ups
    for item in follow_ups:
        assert send(service, item["arguments"])["status"] == "complete", item


@pytest.mark.parametrize(
    ("policy", "chosen", "grain"),
    [
        ({}, between("2025-01-01", "2026-01-01"), "total"),
        ({}, between("2026-03-01", "2026-05-01"), "hour"),
        # The first row is from noon on the last day, which a shorter range leaves out.
        (SHORT, between("2026-04-01", "2026-05-11T20:00"), "total"),
    ],
)
def test_offers_no_range_from_before_the_data(policy, chosen, grain):
    content = ask(steady(policy), chosen, grain=grain)
    assert content["status"] == "refused" and "follow_ups" not in content
    has_rows = ms(chosen["end"]) > min(STEADY)
    assert ("nothing from this time" in notes(content)) == (not has_rows)


def late(policy=None, first="2026-03-20"):
    """Serve a table whose newest row is from the month before."""
    times = range(ms(first), ms("2026-05-30"), 7 * HOUR)
    return serve(hits(times), model(policy), now=NOW)


@pytest.mark.parametrize(
    ("policy", "first"),
    [
        ({"max_time_range": "P29D"}, "2026-03-20"),
        # April has no rows, and May isn't over.
        ({}, "2026-05-02"),
    ],
)
def test_offers_no_month_that_the_model_or_the_data_doesnt_allow(policy, first):
    content = ask(late(policy, first), {"to_date": "month"})
    assert [*reasons(content)] == ["DATA_NOT_READY"] and "follow_ups" not in content


@pytest.mark.parametrize(
    ("grain", "change"),
    [("total", ""), ("day", ""), ("hour", " with one row per day")],
)
def test_offers_the_last_complete_month_if_the_current_one_has_no_data(grain, change):
    service = late()
    [item] = ask(service, {"to_date": "month"}, grain=grain)["follow_ups"]
    assert item["why"] == f"The last complete month{change}"
    content = send(service, item["arguments"])
    assert content["status"] == "complete"
    assert content["time"]["text"].startswith("2026-04-01 to 2026-04-30")


# The first and the last time of the table.


def looks(pinot):
    return sum('AS "last"' in query.sql for query in pinot.queries)


def test_the_first_and_last_time_are_read_once_a_minute(monkeypatch):
    seconds = [1000.0]
    timer = SimpleNamespace(monotonic=lambda: seconds[0])
    monkeypatch.setattr("mcp_pinot.semantic.engine.time", timer)
    pinot = hits(STEADY)
    service = serve(pinot, model(), now=NOW)
    for passed, expected in ((0, 1), (0, 1), (59, 1), (2, 2), (58, 2)):
        seconds[0] += passed
        ask(service, last(1, "day"))
        assert looks(pinot) == expected


def test_an_upsert_table_looks_at_its_newest_days_first():
    # Rows that were replaced can only make its start earlier, and so never hide a gap.
    for age, statements in ((0, 2), (3 * DAY, 3), (30 * DAY, 4)):
        times = [NOW - age - n * HOUR for n in range(5)]
        replaced = [times[-1] - DAY, NOW - 1]
        upserts = {"replaced": replaced, "upsertConfig": {"mode": "FULL"}}
        pinot = stream(times, NOW, **upserts)
        service = serve(pinot, model(complete_through="latest_event"), now=NOW)
        end = shown(min(NOW, max(times) + 1))
        found, _ = described(service)
        assert (found["data_from"], found["data_through"]) == (shown(replaced[0]), end)
        assert looks(pinot) == statements
        counted = sum(at < NOW for at in times)
        assert ask(service, between("2026-05-01"))["rows"] == [[counted]]


@pytest.mark.parametrize("statement", ['AS "last"', 'AS "both"'])
@pytest.mark.parametrize(
    ("change", "code"),
    [
        ({"exceptions": [{"errorCode": 250, "message": "late"}]}, "CHECK_TIMEOUT"),
        ({"partialResult": True}, "PARTIAL_RESULT"),
        ({"numServersResponded": 0}, "SERVERS_MISSING"),
        ({"resultTable": None}, "UNVERIFIABLE_RESPONSE"),
    ],
)
def test_no_numbers_while_the_end_of_the_data_is_unknown(statement, change, code):
    def fail(sql, payload):
        if statement in sql:
            payload |= change

    pinot = hits(STEADY)
    pinot.tamper = fail
    service = serve(pinot, model(batch_grain="day"), now=NOW)
    content = ask(service, last(1, "day"))
    assert (content["status"], content["incomplete"]["code"]) == ("incomplete", code)
    assert "rows" not in content
    # The definitions are still there, and the next question tries again.
    found, said = described(service)
    assert "data_through" not in found and "isn't known now" in said
    pinot.tamper = lambda sql, payload: None
    assert ask(service, last(1, "day"))["status"] == "complete"


# Unusual tables, and unusual times.

NONSENSE = [[], [[None, None, 5]], [["NaN", "NaN", 5]], [["Infinity", "-Infinity", 5]]]


@pytest.mark.parametrize("rows", NONSENSE)
def test_a_nonsense_first_and_last_time_is_reported(rows):
    def nonsense(sql, payload):
        if 'AS "last"' in sql:
            payload["resultTable"]["rows"] = rows

    pinot = hits(STEADY)
    pinot.tamper = nonsense
    content = ask(serve(pinot, model(), now=NOW), last(1, "day"))
    assert content["incomplete"]["code"] == "UNVERIFIABLE_RESPONSE"


@pytest.mark.parametrize(
    ("column", "streams"),
    [("hours", True), ("days", True), ("hour_ms", True), ("days", False)],
)
def test_there_is_no_as_of_within_a_whole_hour_or_day(column, streams):
    # The column can't tell which rows of the current day are new, so nobody could ask
    # for the same rows again.
    now = NOW + 7 * MINUTE
    times = range(NOW - 10 * HOUR, now, 3 * MINUTE)
    pinot = stream(times, now) if streams else hits(times)
    service = serve(pinot, model(column=column), now=now)
    assert "as_of" not in ask(service, {"to_date": "month"})
    assert "as_of" in ask(service, last(1, "day"))


@pytest.mark.parametrize("agent", [True, False])
def test_all_rows_rechecks_coverage_before_offering_an_anchor(agent):
    service = steady(range_required=False)
    budget = agent_budget if agent else nullcontext
    with budget():
        first = ask(service)
    service.source.pinot = hits([*STEADY, NEWEST + HOUR])
    with budget():
        second = ask(service)
    assert second["rows"] == [[len(STEADY) + 1]]
    with budget():
        replay = ask(service, as_of=second["as_of"])
    assert replay["rows"] == second["rows"]
    assert second["as_of"] != first["as_of"]
    service.source.pinot = hits([*STEADY, NOW + DAY])
    with budget():
        future = ask(service)
    assert "as_of" not in future


def test_as_of_covers_the_same_data_without_a_range():
    before, again, after = later("ts", None, range_required=False)
    # One row every three minutes, for ten hours and seven minutes.
    assert again["rows"] == before["rows"] == [[203]]
    assert again["as_of"] == before["as_of"] and after["rows"] == [[209]]


@pytest.mark.parametrize(
    ("odd", "is_repeatable"),
    [
        ([None, None], True),
        # These count in an answer about all rows, but no as_of can take them in.
        ([NOW + DAY, ms("2099-01-01")], False),
    ],
)
@pytest.mark.parametrize("streams", [True, False])
def test_as_of_is_only_there_if_it_gives_the_same_numbers(odd, is_repeatable, streams):
    times = [*STEADY, *odd]
    pinot = stream(times, NOW) if streams else hits(times)
    service = serve(pinot, model(range_required=False), now=NOW)
    content = ask(service)
    assert content["rows"] == [[len(times)]]
    assert ("as_of" in content) == is_repeatable
    if is_repeatable:
        assert ask(service, as_of=content["as_of"])["rows"] == content["rows"]
    # A range leaves out rows from the future, so its as_of is not affected.
    assert "as_of" in ask(service, last(1, "day"))


@pytest.mark.parametrize("chosen", [between("2026-06-08", "2026-06-09T03:03"), None])
def test_warns_of_a_thin_batch_that_the_range_doesnt_end_with(chosen):
    service = loaded(100, 100, 5, range_required=chosen is not None)
    assert "may still be loading" in notes(ask(service, chosen))


@pytest.mark.parametrize(
    ("chosen", "as_of"),
    [
        (between("0001-01-01T00:00:00Z", "2026-06-01"), ""),
        (last(7, "day"), "0001-01-01"),
    ],
)
def test_refuses_a_time_at_the_start_of_the_calendar(chosen, as_of):
    service = steady(zone="America/New_York")
    assert ask(service, chosen, as_of)["status"] == "refused"


@pytest.mark.parametrize(
    ("zone", "start", "grain"),
    [
        ("Africa/Cairo", "2025-04-25", "day"),
        ("America/Santiago", "2025-09-07", "day"),
        ("Asia/Beirut", "2025-03-30", "day"),
        ("America/Asuncion", "2023-10-01", "month"),
    ],
)
def test_a_range_can_start_on_a_day_without_a_midnight(zone, start, grain):
    end = days_from(start, 2)
    times = range(opens(start, zone), opens(end, zone), HOUR)
    service = serve(hits(times), model(zone=zone), now=NOW)
    content = ask(service, between(start, end), grain=grain)
    assert content["rows"] == count(times, grain, zone)


def test_says_that_a_day_is_shorter_if_the_range_starts_with_it():
    ends = (opens(day, "Africa/Cairo") for day in ("2025-04-25", "2025-04-28"))
    assert odd_days(*ends, ZoneInfo("Africa/Cairo")) == [("2025-04-25", 23)]


def test_what_is_offered_for_a_month_without_data_runs_by_hour():
    service = late()
    [item] = ask(service, {"to_date": "month"}, grain="hour")["follow_ups"]
    content = send(service, item["arguments"])
    assert content["status"] == "complete" and len(content["rows"]) == 30


@pytest.mark.parametrize("column", ["seconds", "hours"])
def test_an_alternative_still_runs_a_minute_later(column):
    first, second = (
        serve(stream(STEADY, read), model(column=column), now=read)
        for read in (NOW + 7, NOW + MINUTE + 9)
    )
    refused = ask(first, between("2026-05-20"), grain="hour")
    assert refused["follow_ups"]
    for item in refused["follow_ups"]:
        assert send(second, item["arguments"])["status"] == "complete", item


def test_names_the_day_of_the_newest_row():
    times = [ms(f"2026-06-0{day}") for day in range(1, 6)]
    service = serve(hits(times), model(None, "days", complete_through="clock"), now=NOW)
    assert "newest row is from 2026-06-05" in notes(ask(service, last(7, "day")))


def test_a_stream_can_go_by_the_clock():
    pinot = stream(STEADY, NOW - 3 * HOUR)
    service = serve(pinot, model(complete_through="clock"), now=NOW)
    assert described(service)[0]["data_through"] == shown(NOW)


def test_a_range_after_as_of_is_not_in_the_future():
    content = ask(steady(), between("2026-06-08"), "2026-06-07T00:00:00Z")
    [reason] = content["refusal"]["reasons"]
    assert "future" not in reason["message"]


def test_refuses_an_as_of_that_cant_be_kept():
    assert ask(steady(column=None), as_of="nonsense")["status"] == "refused"


def test_rows_from_before_a_bucket_column_are_not_lost_silently():
    # In these rows, a column that was added later holds its default.
    added, number = ms("2026-06-05"), {"dataType": "LONG", "format": FORMATS["ts"]}
    rows = [{"ts": at, "day": at // DAY * DAY if at > added else None} for at in STEADY]
    pinot = FakePinot()
    pinot.add(
        table("hits", {"site": "STRING"}, times={"ts": number, "day": number}), rows
    )
    days = [{"column": "day", "grain": "day"}]
    service = serve(pinot, model(bucket_columns=days), now=NOW)
    inside = [at for at in STEADY if ms("2026-06-03") <= at < ms("2026-06-07")]
    content = ask(service, between("2026-06-03", "2026-06-07"))
    assert content["rows"] == [[len(inside)]] == [[14]]


@pytest.mark.parametrize(
    ("date", "seconds"),
    [
        ("2026-06-09", 10),
        # No look at the newest batches shows older rows, so they take up to a minute.
        ("2026-06-07", 60),
    ],
)
def test_new_rows_without_a_bucket_column_are_not_left_out(monkeypatch, date, seconds):
    clock, number = [0.0], {"dataType": "LONG", "format": FORMATS["ts"]}
    monkeypatch.setattr("time.monotonic", lambda: clock[0])
    times = range(ms("2026-06-01"), ms("2026-06-10"), HOUR)
    rows = [{"ts": at, "day": at // DAY * DAY} for at in times]
    old = [row for row in rows if row["day"] != ms(date)]
    new = [{"ts": row["ts"]} for row in rows if row["day"] == ms(date)]
    definition = table("hits", {"site": "STRING"}, times={"ts": number, "day": number})
    before, after = FakePinot(), FakePinot()
    before.add(definition, old)
    after.add(definition, [*old, *new])
    buckets = [{"column": "day", "grain": "day"}]
    written = model(batch_grain="day", bucket_columns=buckets)
    service = serve(before, written, now=NOW)
    # The look for the newest row is older than the one at the bucket column.
    described(service)
    clock[0] += 50
    days = [[f"2026-06-0{day}", 24] for day in (7, 8, 9)]
    content = ask(service, between("2026-06-07"), grain="day")
    assert [row for row in content["rows"] if row[1]] == [
        row for row in days if row[0] != date
    ]
    clock[0] += seconds
    service.source.pinot = after
    assert ask(service, between("2026-06-07"), grain="day")["rows"] == days


def timeless(default, nulls=True, like="ts", known=(NEWEST,), **time):
    """Serve some known times, and two rows that have none, which is stored as this."""
    kind = "TIMESTAMP" if like == "stamp" else "LONG"
    at = {"dataType": kind, "format": FORMATS[like], "defaultNullValue": default}
    pinot = FakePinot(loaded=LOADED)
    rows = [{"at": at} for at in (*known, None, None)]
    pinot.add(table("hits", {"site": "STRING"}, times={"at": at}, nulls=nulls), rows)
    return serve(pinot, model(column="at", **time), now=NOW)


@pytest.mark.parametrize("default", [0, ms("2026-06-05")])
@pytest.mark.parametrize("like", ["ts", "stamp"])
def test_a_row_without_a_time_is_in_no_range(default, like):
    day = name(default, "day")
    chosen = between(day, days_from(day, 1))
    assert ask(timeless(default, like=like), chosen)["rows"] == [[0]]


def test_a_missing_time_that_cant_be_told_from_a_real_one_is_named():
    service, said = timeless(ms("2026-06-05"), nulls=False), "stores a missing time as"
    content = ask(service, between("2026-06-01"))
    assert content["rows"] == [[3]]
    assert f"at {said} 2026-06-05T00:00:00Z" in notes(content)
    content = ask(service, between("2026-06-06"))
    assert content["rows"] == [[1]] and said not in notes(content)


def test_a_missing_time_that_may_be_in_the_range_is_named():
    # The controller writes the default of a TIMESTAMP without its time zone.
    service = timeless(ms("2026-06-05"), nulls=False, like="stamp")
    content = ask(service, between("2026-06-01"))
    said = "a value that isn't known here, so rows without a time may count, too"
    assert content["rows"] == [[3]] and said in notes(content)


@pytest.mark.parametrize("default", [0, ms("2030-01-01")])
@pytest.mark.parametrize("as_of", ["", shown(NEWEST + 1)])
@pytest.mark.parametrize("like", ["ts", "stamp"])
def test_a_row_without_a_time_is_one_of_all_rows(default, as_of, like):
    service = timeless(default, like=like, range_required=False)
    assert ask(service, as_of=as_of)["rows"] == [[3]]


@pytest.mark.parametrize("default", ["2026-06-01", "2026-06-08"])
@pytest.mark.parametrize("like", ["ts", "stamp"])
def test_a_time_that_also_stands_for_a_missing_one_is_a_time(default, like):
    known = [ms("2026-06-01"), ms("2026-06-01"), ms("2026-06-08")]
    service = timeless(ms(default), like=like, known=known, range_required=False)
    time, _ = described(service)
    ends = "2026-06-01T00:00:00Z", "2026-06-08T00:00:00.001Z"
    assert (time["data_from"], time["data_through"]) == ends
    assert ask(service, MONTH)["rows"] == [[3]]
    content = ask(service, between("2026-06-01", "2026-06-02"))
    assert content["rows"] == [[2]] and "nothing from this time" not in notes(content)
    # Without a range, the rows without a time count, too.
    assert ask(service, as_of="2026-06-05T00:00:00Z")["rows"] == [[4]]


def test_times_before_1970_are_split_by_hour_and_not_by_minutes():
    # Pinot would round the start of these minutes up instead of down.
    times = [ms(f"1969-12-31T12:0{minute}:00") for minute in (1, 2, 7)]
    pinot = hits([*times, ms("1969-12-31T18:00:00")])
    service = serve(pinot, model(), now=ms("1970-01-01"))
    chosen = between("1969-12-31T12:00", "1969-12-31T13:00")
    message = reasons(ask(service, chosen, grain="5m"))["PARAMETER_INVALID"]["message"]
    assert message.endswith("Use hour.")
    assert ask(service, chosen, grain="hour")["rows"] == count(times, "hour")


def test_a_column_of_nanoseconds_keeps_its_newest_row():
    newest = ms("2026-06-09T10:00:00.037") * 10**6
    times = {"at": {"dataType": "LONG", "format": "1:NANOSECONDS:EPOCH"}}
    pinot = FakePinot()
    pinot.add(table("hits", {"site": "STRING"}, times=times), [{"at": newest}])
    content = ask(serve(pinot, model(column="at"), now=NOW), between("2026-06-09"))
    assert content["rows"] == [[1]]


def test_a_lookup_without_a_range_fits_a_short_policy():
    service = steady({"max_time_range": "PT12H"})
    asked = LookupRequest(dataset="hits", dimension="site")
    assert service.lookup_values(asked).content["status"] == "complete"


def test_a_range_that_is_barely_too_long_reads_longer_than_the_limit():
    content = ask(steady(SHORT), between(shown(NEWEST - 3 * DAY)))
    reason = reasons(content)["TIME_RANGE_TOO_LARGE"]
    assert reason["limit"] != reason["requested"]


@pytest.mark.parametrize(
    ("chosen", "odd"),
    [(between("2024-01-01", "2026-06-01T06:00"), "e+"), (last(1, "hour"), "(1 hours")],
)
def test_writes_the_length_of_a_range_in_plain_words(chosen, odd):
    content = ask(steady({"max_time_range": "P1000D"}), chosen)
    assert odd not in content["time"]["text"]
