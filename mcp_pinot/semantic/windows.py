"""Turn the time of a request into one window, and say what to know about it."""

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import tzinfo

from .binding import BoundTime
from .findings import Choice, Findings, Path
from .model import DefaultRange, Policy, RangeUnit, TimeColumn
from .request import TimeRange, TimeSpec, place_of
from .timeline import (
    DAY,
    GRAIN_MS,
    HOUR,
    Grain,
    bucket_start,
    bucket_starts,
    count_buckets,
    format_bucket,
    format_duration,
    format_instant,
    load_zone,
    odd_days,
    parse_instant,
    shift,
    zone_offsets,
)

# Ranges that people often ask for, with the most time that each can have.
_USUAL: Sequence[tuple[int, RangeUnit, int]] = (
    (1, "hour", HOUR),
    (6, "hour", 6 * HOUR),
    (1, "day", DAY),
    (7, "day", 7 * DAY),
    (4, "week", 28 * DAY),
    (1, "month", 31 * DAY),
    (3, "month", 92 * DAY),
    (6, "month", 184 * DAY),
    (12, "month", 366 * DAY),
)
_WEEK = 7
_NO_ROWS = "The table has no rows with a time up to now."


@dataclass(frozen=True, slots=True)
class Coverage:
    """The time that a table has data for.

    ``through`` is the end of the complete data. ``now`` is the time that "to date"
    refers to. ``earliest`` and ``latest`` are the times of the first and of the newest
    row, as far as they are known. ``end`` is where the newest row ends, which for whole
    days is the end of its day. With ``is_held``, a caller has gone back to the time of
    an earlier answer, so ``now`` and ``through`` are both the end of that, which is
    never after the end of the complete data, as far as that is known. Without
    ``is_known``, there are no rows that would tell how far the data goes. With
    ``has_future``, some rows seem to have a time after now.
    """

    now: int
    through: int
    earliest: int | None
    latest: int | None
    end: int | None
    is_held: bool = False
    is_known: bool = True
    has_future: bool = False


@dataclass(frozen=True, slots=True)
class Window:
    """A half-open range of time, and how to split it."""

    start: int
    end: int
    grain: Grain | None
    zone: tzinfo
    zone_name: str

    @property
    def buckets(self) -> int:
        """Count the buckets, with 1 for a window that isn't split."""
        if self.grain is None:
            return 1
        return count_buckets(self.start, self.end, self.grain, self.zone)

    @property
    def length(self) -> int:
        """The length by a stopwatch or by the clock on the wall, if that is shorter.

        So a clock change never makes 92 days longer than 92 days, nor 24 hours longer
        than 24 hours.
        """
        elapsed = self.end - self.start
        ends = (self.start, self.end)
        first, last = (max(zone_offsets(at, at + 1, self.zone)) for at in ends)
        return min(elapsed, elapsed + last - first)

    @property
    def duration(self) -> str:
        """The length in words.

        For less than a day, it is the one by a stopwatch. By the clock on the wall, a
        short window can end before it starts.
        """
        elapsed = self.end - self.start
        return format_duration(elapsed if elapsed < DAY else self.length)

    @property
    def label(self) -> str:
        """The window in words, with its last day included."""
        starts = [bucket_start(at, "day", self.zone) for at in (self.start, self.end)]
        if starts == [self.start, self.end]:
            days = count_buckets(self.start, self.end, "day", self.zone)
            first = format_bucket(self.start, "day", self.zone)
            last = format_bucket(
                shift(self.end, -1, "day", self.zone), "day", self.zone
            )
            if days == 1:
                return f"{first} (1 day, {self.zone_name})"
            return f"{first} to {last} ({days} days, {self.zone_name})"
        hours = (self.end - self.start) / HOUR
        length = f"{hours:.0f}" if hours >= 1000 else f"{hours:.4g}"
        text = f"{length} hour{'' if hours == 1 else 's'}"
        text = text if hours >= 1 else self.duration
        return (
            f"{self.show(self.start)} up to {self.show(self.end)} "
            f"({text}, {self.zone_name})"
        )

    def show(self, instant: int) -> str:
        """Write an instant in the zone of the window."""
        return format_instant(instant, self.zone)


def cover(
    time: BoundTime,
    earliest: int | None,
    latest: int | None,
    now: int,
    fresh: int | None,
) -> Coverage:
    """Tell up to when the data is complete.

    ``fresh`` is the time up to which every stream partition has been read. The newest
    row alone would hide that one of them is behind.
    """
    rule, lag = time.spec.complete_through, time.spec.completeness_lag
    grain, zone = time.spec.batch_grain, time.batch_zone
    read = min(now, fresh or now)
    end = None if latest is None else latest + time.unit
    if latest is not None and grain:
        end = shift(bucket_start(latest, grain, zone), 1, grain, zone)
    if rule == "clock":
        through = now - lag
    elif end is None or (rule is None and fresh is not None):
        through = read - lag
    elif time.unit >= HOUR or grain:
        through = min(read - lag, end)
    else:
        through = min(read, end) - lag
    # The second that is under way can still get rows. So can a batch, an hour or a day
    # that counts as a whole, until the lag after its end is over.
    if lag and grain:
        through = bucket_start(through, grain, zone)
    if time.unit < HOUR or lag:
        through -= through % time.unit
    is_known = rule == "clock" or latest is not None or fresh is not None
    return Coverage(now, through, earliest, latest, end, is_known=is_known)


def read_zone(spec: TimeSpec, findings: Findings) -> tzinfo | None:
    """Look up the zone that a request names, if it names one."""
    try:
        return load_zone(spec.zone) if spec.zone else None
    except ValueError as error:
        findings.refuse("PARAMETER_INVALID", f"time.zone: {error}.")
        return None


def hold(
    time: BoundTime, coverage: Coverage, as_of: str, zone: tzinfo, findings: Findings
) -> Coverage:
    """Go back to the time that an earlier answer covered."""
    try:
        instant = parse_instant(as_of, zone)
    except ValueError as error:
        findings.refuse("PARAMETER_INVALID", f"as_of: {error}.")
        return coverage
    if instant > coverage.now:
        findings.refuse("PARAMETER_INVALID", "as_of: this time is in the future.")
        return coverage
    if over := instant % time.unit:
        # Which rows of an hour were there after half of it can't be told any more.
        instant -= over
        findings.notice(
            f"as_of was read as {format_instant(instant)}, because the time column has "
            f"whole {time.unit_name}."
        )
    if instant > coverage.through and coverage.is_known:
        # The rows between the complete data and as_of can still change, so no answer
        # could be had again, and none may say that its data goes that far.
        through = format_instant(coverage.through, zone)
        findings.refuse(
            "PARAMETER_INVALID",
            f"as_of: the data is complete only up to {through}, so nothing can be "
            "complete as of a later time yet. Pass an as_of up to then, or leave it "
            "out.",
            limit=through,
            requested=format_instant(instant, zone),
        )
        return coverage
    # Only up to the end of the complete data, which the caller goes back to.
    return replace(coverage, now=instant, through=instant, is_held=True)


def same_again(
    time: BoundTime | None, coverage: Coverage | None, window: Window | None
) -> str:
    """Write the ``as_of`` that covers the same time again, or nothing if none can."""
    if time is None or coverage is None or not coverage.is_known:
        return ""
    end = coverage.through - coverage.through % time.unit
    if window is not None:
        return window.show(end) if window.end <= end else ""
    # Without a range, rows after the end of the complete data count, too. So do those
    # from the future. No ``as_of`` can take them in, because one after the complete
    # data is refused.
    if not coverage.is_held and (coverage.has_future or (coverage.end or 0) > end):
        return ""
    return format_instant(end) if end <= coverage.now else ""


def spoken(range_: DefaultRange, kind: str = "") -> str:
    """Write a range in words, such as last 7 days, or last day."""
    if range_.last == 1:
        return f"last {kind}{range_.unit}"
    return f"last {range_.last} {kind}{range_.unit}s"


def usual_ranges(policy: Policy, grain: Grain | None, unit: int) -> list[DefaultRange]:
    """List a few ranges that a request can cover at a grain, from short to long.

    ``unit`` is what one stored value of the time column stands for.
    """
    longest = policy.longest_range(grain)
    is_coarse = grain in {"week", "month"}
    least = {"week": 7 * DAY, "month": 31 * DAY}.get(grain or "", 0)
    return [
        DefaultRange(last=count, unit=name)
        for count, name, length in _USUAL
        if least <= length <= longest
        and GRAIN_MS[name] >= max(unit, GRAIN_MS[grain or "5m"] if not is_coarse else 1)
        and (is_coarse or length <= 31 * DAY)
    ][-3:]


def usual_range(time: TimeColumn, policy: Policy) -> DefaultRange:
    """Return the range for a request that needs one, but has none."""
    if time.default_range:
        return time.default_range
    if policy.max_time_range >= DAY:
        days = min(_WEEK, policy.max_time_range // DAY)
        return DefaultRange(last=days, unit="day")
    return DefaultRange(last=max(1, policy.max_time_range // HOUR), unit="hour")


def resolve(
    time: BoundTime,
    spec: TimeSpec,
    coverage: Coverage,
    zone: tzinfo,
    policy: Policy,
    findings: Findings,
    place: Path,
) -> Window | None:
    """Work out the window of a request, or say what is wrong with it.

    There is no window either if the dataset needs no range and the request has none. If
    there is no data yet, it is the last one that has some, to offer it instead.
    """
    name = spec.zone or time.spec.zone
    name = "UTC" if zone_offsets(0, 1, zone) == {0} and "/" not in name else name
    grain = None if spec.grain == "total" else spec.grain
    if not is_set(spec.range) and not time.spec.range_required and grain is None:
        until = f" before {format_instant(coverage.through, zone)}"
        findings.assume(
            "No range was given, so rows from any time"
            f"{until if coverage.is_held else ''} count."
        )
        return None
    if grain and grain not in time.grains:
        finest = time.grains[0]
        findings.refuse(
            "PARAMETER_INVALID",
            f"time.grain: the time column has whole {finest}s, so {finest} is the "
            "finest grain.",
            limit=finest,
            requested=grain,
        )
        return None
    try:
        ends = _ends(time, spec, coverage, zone, policy, findings, place)
    except ValueError as error:
        findings.refuse("PARAMETER_INVALID", f"{place_of(place)}: {error}.")
        return None
    if ends is None:
        return None
    if grain in {"5m", "15m"} and ends[0] < 0:
        findings.refuse(
            "PARAMETER_INVALID",
            f"time.grain: Pinot can't split times before 1970 by {grain}. Use hour.",
        )
        return None
    window = Window(*ends, grain, zone, name)
    if problem := _coarse(time, window, coverage.through):
        findings.refuse("PARAMETER_INVALID", problem)
        return None
    if all(reason.code != "DATA_NOT_READY" for reason in findings.reasons):
        check_length(window, policy, findings)
    elif why_empty(window, coverage):
        return None
    return window


def is_set(chosen: TimeRange) -> bool:
    """Tell whether a range names any time."""
    return any(value is not None for _, value in chosen)


def check_length(window: Window, policy: Policy, findings: Findings) -> None:
    """Hold a window against the longest range of the policy and of its grain."""
    length, longest = window.length, policy.longest_range(None)
    if length > longest:
        findings.refuse(
            "TIME_RANGE_TOO_LARGE",
            "The range is longer than one query may cover.",
            limit=format_duration(longest),
            requested=format_duration(length),
        )
    allowed = policy.longest_range(window.grain)
    if length > allowed and allowed < longest:
        findings.refuse(
            "GRAIN_WINDOW_EXCEEDED",
            f"The range is too long for the grain {window.grain}.",
            limit=format_duration(allowed),
            requested=format_duration(length),
        )


def _ends(
    time: BoundTime,
    spec: TimeSpec,
    coverage: Coverage,
    zone: tzinfo,
    policy: Policy,
    findings: Findings,
    place: Path,
) -> tuple[int, int] | None:
    chosen, through = spec.range, coverage.through
    forms = [
        chosen.last is not None or chosen.unit is not None,
        chosen.to_date is not None,
        bool(chosen.start or chosen.end),
    ]
    if sum(forms) > 1:
        raise ValueError("use one of last with unit, to_date, or start with end")
    if not any(forms):
        default = time.spec.default_range
        if default is None:
            _ask(time, spec, coverage, zone, policy, findings, place)
            return None
        chosen = chosen.model_copy(update={"last": default.last, "unit": default.unit})
        kind = "" if spec.include_partial else "complete "
        findings.assume(
            f"No range was given, so this covers the {spoken(default, kind)}, the "
            "default of this dataset."
        )
    if chosen.start or chosen.end:
        return _between(chosen.start, chosen.end, coverage, zone, findings)
    if chosen.to_date is not None:
        unit: Grain = chosen.to_date
        start = bucket_start(coverage.now, unit, zone)
        if start >= through:
            _not_ready(
                f"The current {unit} has no complete data yet. "
                f"{_until(coverage, zone)}",
                findings,
            )
            end = bucket_start(through, unit, zone)
            return shift(end, -1, unit, zone), end
        return start, through
    if chosen.last is None or chosen.unit is None:
        raise ValueError("last and unit go together, such as last 7, unit day")
    return _last(chosen.last, chosen.unit, spec, coverage, zone, findings)


def _ask(
    time: BoundTime,
    spec: TimeSpec,
    coverage: Coverage,
    zone: tzinfo,
    policy: Policy,
    findings: Findings,
    place: Path,
) -> None:
    """Ask for the range, and offer the usual ones that work and can have rows."""
    grain = None if spec.grain == "total" else spec.grain
    usual = usual_ranges(policy, grain, time.unit)
    choices, refused = [], []
    for item in usual:
        chosen = TimeRange(last=item.last, unit=item.unit)
        asked, tried = spec.model_copy(update={"range": chosen}), Findings()
        window = resolve(time, asked, coverage, zone, policy, tried, place)
        if tried.reasons:
            refused.append(tried.reasons[0])
        elif window and not why_empty(window, coverage):
            choices.append(Choice({"last": item.last, "unit": item.unit}))
    if refused and len(refused) == len(usual):
        # The reason helps more than the question does, such as that the time column
        # can't be split into days of this zone.
        findings.reasons.append(refused[0])
        return
    findings.ask(
        "TIME_RANGE_REQUIRED",
        place,
        f"Which time should the numbers cover? {_until(coverage, zone)}",
        choices,
    )


def _last(
    count: int,
    unit: Grain,
    spec: TimeSpec,
    coverage: Coverage,
    zone: tzinfo,
    findings: Findings,
) -> tuple[int, int]:
    through = coverage.through
    end = bucket_start(through, unit, zone)
    start = shift(end, -count, unit, zone)
    newest = format_bucket(shift(end, -1, unit, zone), unit, zone)
    if coverage.is_known and end < bucket_start(coverage.now, unit, zone):
        starts = "is" if unit in {"hour", "day"} else "starts on"
        findings.notice(
            f"The data ends before now: its last complete {unit} {starts} {newest}."
        )
    if spec.include_partial and end == through:
        findings.notice(
            f"There is no data yet for the {unit} after {newest}, so only complete "
            f"{unit}s are counted."
        )
    elif spec.include_partial:
        return shift(start, 1, unit, zone), through
    return start, end


def _until(coverage: Coverage, zone: tzinfo) -> str:
    """Say up to when the data is complete, or that there is none."""
    if not coverage.is_known:
        return _NO_ROWS
    return f"The data is complete up to {format_instant(coverage.through, zone)}."


def _not_ready(message: str, findings: Findings) -> None:
    findings.refuse("DATA_NOT_READY", message)


def _between(
    first: str | None,
    last: str | None,
    coverage: Coverage,
    zone: tzinfo,
    findings: Findings,
) -> tuple[int, int] | None:
    if not first:
        raise ValueError("end needs a start")
    through = coverage.through
    start = parse_instant(first, zone)
    end = parse_instant(last, zone) if last else through
    if start >= end and last:
        raise ValueError("start has to be before end, and end is excluded")
    if coverage.is_held and start >= through:
        raise ValueError(f"the range starts after as_of, {_shown(through, zone)}")
    if start > coverage.now:
        raise ValueError("the range starts in the future")
    if start >= through:
        _not_ready(
            f"The range has no complete data yet. {_until(coverage, zone)}", findings
        )
        return None
    if not last:
        # Nobody knows that of a table without rows.
        why = ", where the complete data ends" if coverage.is_known else ""
        findings.assume(
            f"No end was given, so the range ends at {_shown(through, zone)}{why}."
        )
    elif end > through:
        end = through
        if coverage.is_held:
            findings.notice(
                f"The range ends at {_shown(through, zone)}, as as_of asks for."
            )
        elif coverage.is_known:
            findings.notice(
                f"The data is complete up to {_shown(through, zone)}, so the range "
                "ends there."
            )
    return start, end


def _shown(instant: int, zone: tzinfo) -> str:
    return format_instant(instant, zone)


def _coarse(time: BoundTime, window: Window, through: int) -> str | None:
    """Tell whether the units of the time column can't be split as asked."""
    unit = time.unit
    if unit <= 1:
        return None
    name = time.unit_name
    offsets = zone_offsets(window.start, window.end, window.zone)
    if any(offset % unit for offset in offsets):
        return (
            f"time.zone: the time column has whole {name} of UTC, which can't be "
            f"split into days of {window.zone_name}. Use UTC."
        )
    # An end that comes from the data itself needs no rounding.
    if window.start % unit or (window.end % unit and window.end != through):
        return f"time.range: the time column has whole {name}, so use whole {name}."
    return None


def cut_buckets(window: Window, coverage: Coverage) -> list[tuple[int, str]]:
    """List the buckets that hold only a part of their time, with the reason."""
    if window.grain is None:
        return []
    grain, zone = window.grain, window.zone
    cut: dict[int, str] = {}
    first = bucket_start(window.start, grain, zone)
    if first < window.start:
        cut[first] = f"the range starts at {window.show(window.start)}"
    last = bucket_start(window.end - 1, grain, zone)
    if window.end < shift(last, 1, grain, zone):
        cut[last] = f"the range ends at {window.show(window.end)}"
    earliest = coverage.earliest
    if earliest is not None and window.start < earliest < window.end:
        bucket = bucket_start(earliest, grain, zone)
        # Quiet minutes at the start of a day are no reason to doubt the day.
        if (earliest - bucket) * 20 > GRAIN_MS[grain]:
            cut.setdefault(bucket, f"the data starts at {window.show(earliest)}")
    return sorted(cut.items())


def why_empty(window: Window, coverage: Coverage) -> str:
    """Say why no row can be in a window, or return nothing if there may be some."""
    if coverage.latest is None:
        return _NO_ROWS
    first = coverage.earliest
    if first is None or first < window.end:
        return ""
    return (
        "The table has nothing from this time, because its data starts at "
        f"{window.show(first)}, after the end of the range."
    )


def describe(window: Window, coverage: Coverage, findings: Findings) -> None:
    """Add what a reader has to know about the time of the numbers."""
    earliest, latest, end = coverage.earliest, coverage.latest, coverage.end
    quiet = min((window.end - window.start) // 20, HOUR)
    if reason := why_empty(window, coverage):
        findings.notice(reason)
    elif latest is not None and end is not None:
        if earliest is not None and earliest - window.start > quiet:
            findings.notice(
                f"The data starts at {window.show(earliest)}, after the start of the "
                "range."
            )
        gap = window.end - end
        # At the end of a longer range, a quiet evening is no gap, and neither is a day
        # whose rows all have the time of its start.
        if gap > quiet and (gap >= DAY or window.length <= DAY):
            findings.notice(
                f"The newest row is from {window.show(latest)}, before the end of the "
                "range."
            )
    if window.grain in {"day", "week", "month"}:
        for day, hours in odd_days(window.start, window.end, window.zone):
            findings.notice(f"The day {day} has {hours:g} hours in {window.zone_name}.")


def expected_buckets(window: Window) -> list[int]:
    """List the starts of all buckets of a window."""
    if window.grain is None:
        return []
    return list(bucket_starts(window.start, window.end, window.grain, window.zone))


def with_grain(window: Window, grain: Grain | None) -> Window:
    """Split the same window differently."""
    return replace(window, grain=grain)
