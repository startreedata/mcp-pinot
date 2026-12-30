"""Answer a question for one total from what the host knows that the user wants.

A number in a result is no proof of a total. It can be one day of a daily series, one
group, a cut result or another filter. So the host says what is wanted, as a
``TotalIntent`` that it builds from input that it trusts, such as a report screen, a
form or a parser of its own, and never from a model's text or tool arguments. The
number and the words about it then come from the service alone.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, tzinfo
from types import MappingProxyType
from typing import Any, Literal

from pydantic import ValidationError

from .agent_answers import (
    _conditions_text,
    _total_flaws,
    _total_text,
    semantic_answer,
)
from .semantic.deadlines import agent_budget, cost_scope
from .semantic.request import QueryRequest, TimeRange, misfits
from .semantic.service import QUERY, UNREACHABLE, Service
from .semantic.source import TRANSPORT_TIMEOUTS, CheckFailedError
from .semantic.timeline import HOUR, bucket_start, load_zone, shift

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_WHICH = "Which metric, filters and time should the one total cover?"
_NONE = "I can't give a complete total for that."
_EMPTY = f"{_NONE} The period is empty so far, so there is no data for it yet."
_UNAVAILABLE = f"{_NONE} The data can't be reached now, so try again later."


@dataclass(frozen=True)
class TotalIntent:
    """One total that the user wants.

    ``start`` is included, ``end`` is excluded and both have a time zone. They can be
    the same instant, such as for the day so far at midnight. ``total_reply`` declines
    such an empty period without a query. ``filters``
    are all the conditions that the user asked for, such as
    ``{"dimension": "platform", "values": ["ios"]}``, with stored values. The model's
    own default filters are not among them. ``zone`` is the zone for the days, or empty
    for the dataset's own. ``max_lag`` is only for a period that runs up to now, such
    as the month so far: how much before ``end`` the data may end. It only applies to
    the query that ``total_reply`` sends itself.
    """

    dataset: str
    metric: str
    start: datetime
    end: datetime
    filters: tuple[Mapping[str, Any], ...] = ()
    zone: str = ""
    max_lag: timedelta = timedelta(0)

    def __post_init__(self) -> None:
        if self.start.utcoffset() is None or self.end.utcoffset() is None:
            raise ValueError("start and end need a time zone")
        if self.start.astimezone(UTC) > self.end.astimezone(UTC):
            raise ValueError("start can't be after end")
        if self.max_lag < timedelta(0):
            raise ValueError("max_lag can't be negative")


@dataclass(frozen=True)
class TotalReply:
    """What to tell the user, and what it rests on.

    Only ``answered`` has a number. ``text`` is written here, so it is what the host
    shows, in place of anything that a model wrote. ``answer`` is the envelope that was
    used or that didn't prove the total, and ``queried`` says that this call asked for
    it. If evidence was given and none of it fits, ``differs`` says how the newest one
    differs from the intent, as ``scope_differences`` does. It is for the host's log.
    """

    status: Literal["answered", "clarify", "declined"]
    text: str
    answer: Mapping[str, Any] | None = None
    queried: bool = False
    differs: tuple[str, ...] = ()


def scope_differences(
    intent: TotalIntent,
    answer: Mapping[str, Any],
    types: Mapping[str, tuple[str, tzinfo]] = MappingProxyType({}),
) -> tuple[str, ...]:
    """Say in what an envelope is not the total of an intent. Empty if it is.

    It names ``dataset``, ``metric``, ``filters``, ``period`` and ``zone`` where the
    answer is for something else, ``coverage`` if the data ends before the answer's own
    period does, and ``shape`` if it isn't one number on its own, such as a daily
    series. ``answer`` alone means that it isn't a complete ``query_metrics`` answer,
    and ``unclear`` that it doesn't say what it covers. So SQL and verified queries
    never fit, whether or not their number is right.

    ``types`` is what ``Service.filter_types`` returns. Without it, filter values have
    to be written as the answer writes them. Nothing is queried.
    """
    return _total_flaws(answer, **_wanted(intent), types=types)


def confirm_text(intent: TotalIntent) -> str:
    """Write an intent for the user to confirm, before anything is queried.

    A model may fill in a form, but its choice is only trusted once the user has read
    these words and agreed. Show them as they are, not a summary by the model.
    """
    start, end = (at.isoformat(sep=" ") for at in (intent.start, intent.end))
    lines = [
        f"One total of {intent.metric} in {intent.dataset}, from {start} up to but not "
        f"including {end}.",
        *(_conditions_text(intent.filters) or ["No filters of your own."]),
    ]
    if intent.max_lag:
        lines.append(
            "If the data ends before that end, the total may stop where the data does, "
            f"at most {intent.max_lag} early."
        )
    if intent.zone:
        lines.append(f"Time zone: {intent.zone}.")
    return "\n".join(lines)


def _wanted(intent: TotalIntent) -> dict[str, Any]:
    return {
        "dataset": intent.dataset,
        "metric": intent.metric,
        "start": intent.start,
        "end": intent.end,
        "filters": intent.filters,
        "zone": intent.zone,
    }


def days(first: date, last: date, zone: str) -> tuple[datetime, datetime]:
    """Turn the first and last day of a form, both included, into a start and an end."""
    if last < first:
        raise ValueError("the last day can't be before the first")
    place = load_zone(zone)
    after = last + timedelta(days=1)
    return (
        datetime.combine(first, time.min, tzinfo=place),
        datetime.combine(after, time.min, tzinfo=place),
    )


def period(
    *,
    now: datetime,
    zone: str,
    last: int | None = None,
    unit: str | None = None,
    to_date: str | None = None,
) -> tuple[datetime, datetime]:
    """Resolve a relative period from an anchor that the host trusts, and a zone.

    ``last`` with ``unit`` is that many whole units before the one that holds ``now``.
    ``to_date`` is the day, week or month that holds ``now``, up to ``now``. In the
    instant in which that begins, it is empty, and ``start`` equals ``end``. ``now`` is
    the host's clock, or the ``data_through`` of the dataset if the user means the last
    units that the data has. With the clock, the data can end before the period does;
    then a whole period gets no total, and a period to date only gets one within the
    intent's ``max_lag``.

    ``unit`` is hour, day, week or month, and ``to_date`` is day, week or month. They
    are read as ``query_metrics`` reads them, so ``months`` and ``Month`` are a month.
    Any other unit and a mix of the two forms raise ValueError. So does a clock
    change that makes the resolved hours differ from the elapsed hours requested.
    """
    if now.utcoffset() is None:
        raise ValueError("now needs a time zone")
    try:
        asked = TimeRange.model_validate(
            {"last": last, "unit": unit, "to_date": to_date}
        )
    except ValidationError as error:
        raise ValueError("; ".join(misfits(error, TimeRange))) from None
    given = (asked.last is not None, asked.unit is not None, asked.to_date is not None)
    if given not in ((True, True, False), (False, False, True)):
        raise ValueError("give last with unit, or to_date")
    place = load_zone(zone)
    instant = (now.astimezone(UTC) - _EPOCH) // timedelta(milliseconds=1)

    def at(value: int) -> datetime:
        return (_EPOCH + timedelta(milliseconds=value)).astimezone(place)

    if asked.to_date is not None:
        return at(bucket_start(instant, asked.to_date, place)), at(instant)
    end = bucket_start(instant, asked.unit, place)
    start = shift(end, -asked.last, asked.unit, place)
    if asked.unit == "hour" and end - start != asked.last * HOUR:
        raise ValueError("a clock change prevents resolving whole hours in this zone")
    return at(start), at(end)


@agent_budget()
def total_reply(
    intent: TotalIntent | None,
    service: Service,
    evidence: Sequence[Mapping[str, Any]] = (),
) -> TotalReply:
    """Write one total for the intent, ask back, or decline.

    ``service`` has to be one that shows only what this caller may see, such as
    ``AgentProfile.scoped`` returns. The query then also keeps to the cost classes of
    that grant, and to those of a ``cost_scope`` around this call, if there is one.
    This is for internal callers, not for tenants.

    ``evidence`` holds ``query_metrics`` envelopes that the host's own service returned
    for this turn, newest last. One is used if it proves the intent. Otherwise one query
    without a split is sent. Leave ``evidence`` out to always query, which is right if
    the data may have changed since. Pass None for the intent if the host can't tell
    what the user wants. After the user answers a question, build a new intent, so that
    evidence for the old one no longer fits.

    A filtered intent reads the schema to compare values in their column types.
    This check and the query share one time budget.
    """
    if intent is None:
        return TotalReply("clarify", _WHICH)
    if intent.start.astimezone(UTC) == intent.end.astimezone(UTC):
        return TotalReply("declined", _EMPTY)
    want = _wanted(intent)
    types = {}
    if intent.filters:
        try:
            types = service.filter_types(intent.dataset)
        except (TimeoutError, CheckFailedError, *TRANSPORT_TIMEOUTS, *UNREACHABLE):
            pass  # Without the types, values only match as written.
    for answer in reversed(evidence):
        if text := _total_text(answer, **want, types=types):
            return TotalReply("answered", text, answer)
    differs = scope_differences(intent, evidence[-1], types) if evidence else ()
    asked = {"start": intent.start.isoformat(), "end": intent.end.isoformat()}
    if intent.zone:
        asked["zone"] = intent.zone
    request = QueryRequest.model_validate(
        {
            "dataset": intent.dataset,
            "metrics": [intent.metric],
            "filters": [dict(item) for item in intent.filters],
            "time": asked,
        }
    )
    try:
        with cost_scope(service.cost_classes):
            answer = semantic_answer(QUERY, service.query_metrics(request))
    except (TimeoutError, CheckFailedError, *TRANSPORT_TIMEOUTS, *UNREACHABLE):
        # The words of the error can name servers and tables, so none are passed on.
        return TotalReply("declined", _UNAVAILABLE, queried=True, differs=differs)
    if text := _total_text(answer, **want, max_lag=intent.max_lag, types=types):
        return TotalReply("answered", text, answer, True, differs)
    if answer["verdict"] == "needs_clarification":
        questions = answer.get("questions", [])
        text = " ".join(str(item.get("question", "")) for item in questions)
        return TotalReply("clarify", text or _WHICH, answer, True, differs)
    return TotalReply("declined", _NONE, answer, True, differs)
