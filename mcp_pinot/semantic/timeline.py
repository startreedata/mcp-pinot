"""Zones, windows and buckets for semantic queries.

Instants are whole milliseconds since 1970. Windows and buckets include their start and
exclude their end. Buckets begin where Pinot's DATETRUNC lets them begin, so that the
layer can tell which of them a window or the data covers only in part.
"""

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta, tzinfo
import re
from typing import Literal, get_args
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

Grain = Literal["5m", "15m", "hour", "day", "week", "month"]
GRAINS: tuple[Grain, ...] = get_args(Grain)

SECOND = 1000
MINUTE = 60 * SECOND
HOUR = 60 * MINUTE
DAY = 24 * HOUR

# The nominal length of each grain, to compare one with another.
GRAIN_MS: dict[Grain, int] = {
    "5m": 5 * MINUTE,
    "15m": 15 * MINUTE,
    "hour": HOUR,
    "day": DAY,
    "week": 7 * DAY,
    "month": 28 * DAY,
}
_LENGTHS = {
    "day": DAY,
    "hour": HOUR,
    "minute": MINUTE,
    "second": SECOND,
    "millisecond": 1,
}
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_UTC_NAMES = ("UTC", "Etc/UTC", "Z")
# Years 1000 to 9999. Anything else is a marker for a missing time, not a time.
FIRST_MS, _LAST_MS = -30_610_224_000_000, 253_402_300_799_999
_DURATION = re.compile(
    r"P(?:(\d{1,4})W|(?:(\d{1,5})D)?(?:T(?:(\d{1,5})H)?(?:(\d{1,6})M)?(?:(\d{1,7})S)?)?)"
)


def parse_duration(text: str) -> int:
    """Read an ISO-8601 duration such as P7D, PT15M or P1DT12H, in milliseconds."""
    match = _DURATION.fullmatch(text)
    if match is None or not any(match.groups()) or text.endswith("T"):
        raise ValueError(
            f"{text!r} is not a duration; write one like P7D, PT12H or PT15M "
            "(months and years have no fixed length)"
        )
    weeks, days, hours, minutes, seconds = (int(part or 0) for part in match.groups())
    return (weeks * 7 + days) * DAY + hours * HOUR + minutes * MINUTE + seconds * SECOND


def format_duration(milliseconds: int) -> str:
    """Write a duration in words, such as 92 days or 1 day 12 hours."""
    said, rest = [], milliseconds
    for unit, length in _LENGTHS.items():
        number, rest = divmod(rest, length)
        if number:
            said.append(f"{number} {unit}{'s' * (number > 1)}")
    return " ".join(said) or "0 seconds"


def same_zone(one: object, other: object) -> bool:
    """Tell whether two names are one zone, where UTC has several names.

    Other zones are only the same by name, whatever offsets they share.
    """
    return one == other or (one in _UTC_NAMES and other in _UTC_NAMES)


def load_zone(name: str) -> tzinfo:
    """Look up an IANA time zone."""
    if name in _UTC_NAMES:
        return UTC
    try:
        # Pinot reads abbreviations such as EST or PST in its own way.
        if "/" not in name:
            raise ZoneInfoNotFoundError(name)
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, OSError) as exc:
        raise ValueError(
            f"{name!r} is not a time zone; use an IANA name such as Europe/Berlin, "
            "or UTC"
        ) from exc


def to_datetime(instant: int, zone: tzinfo) -> datetime:
    """Convert an instant to local time."""
    return (_EPOCH + timedelta(milliseconds=instant)).astimezone(zone)


def to_instant(moment: datetime) -> int:
    """Convert an aware date and time to an instant."""
    return (moment.astimezone(UTC) - _EPOCH) // timedelta(milliseconds=1)


def is_instant(value: float) -> bool:
    """Tell whether a number of milliseconds can be a time rather than a marker."""
    return FIRST_MS <= value <= _LAST_MS


def format_instant(instant: int, zone: tzinfo = UTC) -> str:
    """Write an instant as ISO 8601, with Z for UTC and the offset for other zones.

    A marker outside of the calendar, such as the largest LONG, stays a number.
    """
    try:
        moment = to_datetime(instant, zone)
    except OverflowError:
        # East of UTC, the last hours of 9999 are in a year that has no dates here.
        return str(instant) if zone is UTC else format_instant(instant)
    text = moment.isoformat(timespec="milliseconds" if instant % SECOND else "seconds")
    return text.removesuffix("+00:00") + "Z" if zone is UTC else text


def parse_instant(text: str, zone: tzinfo) -> int:
    """Read an ISO-8601 date or date and time. Without an offset it is local time."""
    try:
        if len(text) == 10:
            moment = datetime.combine(date.fromisoformat(text), datetime.min.time())
        elif "T" in text or " " in text:
            moment = datetime.fromisoformat(text)
        else:
            raise ValueError(text)
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=zone)
        instant = to_instant(moment)
        if not is_instant(instant):
            raise ValueError(text)
        return instant
    except (ValueError, OverflowError) as exc:
        raise ValueError(
            f"{text!r} is not a time; write a date like 2026-01-31 or a time like "
            "2026-01-31T09:00:00Z"
        ) from exc


def _offset(instant: int, zone: tzinfo) -> int:
    offset = to_datetime(instant, zone).utcoffset()
    return 0 if offset is None else offset // timedelta(milliseconds=1)


def _midnight(day: date, zone: tzinfo) -> int:
    """Return when a day starts: its first instant, also if its midnight is skipped."""
    return to_instant(datetime(day.year, day.month, day.day, tzinfo=zone))


def _first_day(day: date, grain: Grain) -> date:
    if grain == "week":
        return day - timedelta(days=day.weekday())
    return day.replace(day=1) if grain == "month" else day


def bucket_start(instant: int, grain: Grain, zone: tzinfo) -> int:
    """Return the start of the bucket that holds an instant."""
    if grain in {"5m", "15m"}:
        # Every zone in use is a multiple of 15 minutes away from UTC.
        return instant - instant % GRAIN_MS[grain]
    if grain == "hour":
        return instant - (instant + _offset(instant, zone)) % HOUR
    return _midnight(_first_day(to_datetime(instant, zone).date(), grain), zone)


def shift(start: int, count: int, grain: Grain, zone: tzinfo) -> int:
    """Return the start of the bucket that is a number of buckets away from another."""
    if grain in {"5m", "15m", "hour"}:
        return bucket_start(start + count * GRAIN_MS[grain], grain, zone)
    day = to_datetime(start, zone).date()
    if grain == "month":
        months = day.year * 12 + day.month - 1 + count
        return _midnight(date(months // 12, months % 12 + 1, 1), zone)
    return _midnight(day + timedelta(days=count * (7 if grain == "week" else 1)), zone)


def longest(count: int, grain: Grain) -> int:
    """Return the most time that a number of whole units in a row can take."""
    if grain != "month":
        return count * GRAIN_MS[grain]
    # Four years have every order of long and short months.
    starts = [date(1972 + month // 12, month % 12 + 1, 1) for month in range(48)]
    return max(
        shift(start, count, grain, UTC) - start
        for start in (_midnight(day, UTC) for day in starts)
    )


def bucket_starts(start: int, end: int, grain: Grain, zone: tzinfo) -> Iterator[int]:
    """List the starts of the buckets that a window touches."""
    current = bucket_start(start, grain, zone)
    while current < end:
        yield current
        following = shift(current, 1, grain, zone)
        # A clock change of half an hour can move an hour back onto itself.
        current = following if following > current else current + GRAIN_MS[grain]


def count_buckets(start: int, end: int, grain: Grain, zone: tzinfo) -> int:
    """Count the buckets that a window touches."""
    if end <= start:
        return 0
    if grain in {"5m", "15m", "hour"}:
        size = GRAIN_MS[grain]
        return -(-(end - bucket_start(start, grain, zone)) // size)
    return sum(1 for _ in bucket_starts(start, end, grain, zone))


def zone_offsets(start: int, end: int, zone: tzinfo) -> set[int]:
    """List the offsets from UTC that a zone has in a window, in milliseconds."""
    if zone is UTC:
        return {0}
    steps = range(start, max(end, start + 1), DAY)
    return {_offset(instant, zone) for instant in (*steps, max(start, end - 1))}


def format_offset(offset: int) -> str:
    """Write an offset from UTC as a zone that Pinot knows, such as -07:00."""
    if not offset:
        return "UTC"
    hours, minutes = divmod(abs(offset) // MINUTE, 60)
    return f"{'-' if offset < 0 else '+'}{hours:02}:{minutes:02}"


def format_bucket(start: int, grain: Grain | None, zone: tzinfo) -> str:
    """Write the start of a bucket: a local date, or for short ones also the time."""
    if grain in {"day", "week", "month"}:
        return to_datetime(start, zone).date().isoformat()
    return format_instant(start, zone)


def odd_days(start: int, end: int, zone: tzinfo) -> list[tuple[str, float]]:
    """List the local days in a window that don't have 24 hours, with their hours."""
    # A window can start in the very moment in which the clock changes.
    if len(zone_offsets(start - 1, end, zone)) == 1:
        return []
    days = [*bucket_starts(start, end, "day", zone)]
    lengths = ((day, shift(day, 1, "day", zone) - day) for day in days)
    return [
        (format_bucket(day, "day", zone), length / HOUR)
        for day, length in lengths
        if length != DAY
    ]
