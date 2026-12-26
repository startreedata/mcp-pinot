"""Check the values of a dimension, or find them."""

from collections.abc import Sequence
import re
from typing import Any, NamedTuple

from . import resolver
from .answers import stored_value
from .binding import BoundDimension
from .budget import groups_limit
from .compiler import Key, Statement, where
from .conditions import Condition
from .engine import EVERY_GROUP, UNREADABLE
from .findings import Findings
from .physical import Value, as_json, coerce, quote, shown_value
from .question import (
    Outcome,
    covered,
    describe_batch,
    last_complete,
    settle_time,
    time_content,
)
from .request import MOST_VALUES, LookupRequest, TimeRange, TimeSpec
from .source import PREFIX, CheckFailedError, Session, starts_with
from .terms import fold
from .windows import describe, is_set, usual_range

# How many unknown values get candidates in one lookup.
_COMPARED = 10


class _Line(NamedTuple):
    """What a text was found to be. Without a value, it stands for missing ones."""

    text: str
    how: str
    value: Value | None = None
    missing: bool = False


def look_up(session: Session, request: LookupRequest, findings: Findings) -> Outcome:
    """Answer a lookup with a table of values and their numbers of rows."""
    bound = session.bound
    chosen = resolver.dimension(bound, request.dimension, ("dimension",), findings)
    range_ = request.time
    if bound.time and bound.time.spec.range_required and not is_set(range_):
        usual = usual_range(bound.time.spec, bound.model.policy)
        range_ = TimeRange(last=usual.last, unit=usual.unit)
    coverage, window = settle_time(
        session, TimeSpec(range=range_), "", findings, ("time",)
    )
    if chosen is not None:
        _check(chosen, request, findings)
    if chosen is None or findings.stop:
        unit = range_.to_date
        return Outcome(alternatives=last_complete(session, unit, window, findings))
    if request.values:
        outcome = _compare(session, chosen, request, findings)
    else:
        outcome = _list(session, chosen, request, findings)
    if outcome.content is not None:
        if window and coverage:
            describe(window, coverage, findings)
            first, last = coverage.earliest, coverage.latest
            may_be_older = last is not None and (first is None or first < window.start)
            has_others = may_be_older or (last is not None and last >= window.end)
            if has_others and not request.values and not is_set(request.time):
                more = " Set time to look further back." if may_be_older else ""
                findings.notice(f"Values without rows in this time are left out.{more}")
        describe_batch(session, coverage, window, findings)
        time = time_content(session, coverage, window)
        outcome.content["time"] = time.get("time")
        outcome.content["summary"] = (
            f"Values of {chosen.spec.id} with their rows, {covered(coverage, window)}."
        )
    return outcome


def _check(chosen: BoundDimension, request: LookupRequest, findings: Findings) -> None:
    name = chosen.spec.id
    if request.values and request.search:
        findings.refuse("PARAMETER_INVALID", "Use values or search, not both.")
    elif chosen.column.type == "TIMESTAMP":
        findings.refuse("PARAMETER_INVALID", f"{name} holds times. Use a filter.")
    elif not request.values and not resolver.lists_values(chosen):
        findings.refuse(
            "VALUE_EXPOSURE_DISABLED",
            f"The values of {name} aren't listed here. Ask the user for a value, and "
            "check it with values.",
        )
    elif request.search and chosen.column.type != "STRING":
        findings.refuse(
            "PARAMETER_INVALID",
            f"{name} holds {resolver.kind(chosen)}. Use values instead of search.",
        )
    elif request.search and len(request.search.strip()) < PREFIX:
        findings.refuse(
            "PARAMETER_INVALID", f"search: write at least {PREFIX} characters."
        )


def _list(
    session: Session,
    chosen: BoundDimension,
    request: LookupRequest,
    findings: Findings,
) -> Outcome:
    """List the most common values, or those that start with a text."""
    search, column = request.search.strip(), chosen.column
    label = fold(chosen.spec.null_label or "")
    with_missing = column.marks_missing and label.startswith(fold(search))
    most = session.broker_rules().rows
    max_rows = session.bound.model.policy.max_rows
    take = min(request.limit, max_rows)
    # The search of Pinot finds other values, too, so ask for more than the limit.
    limit = most if search else min(take + 1, most)
    rules = [starts_with(column, search)] if search else []
    if rules and label and with_missing:
        rules.append(Condition(column, "in", (), missing=True).sql)
    try:
        rows = _count(session, chosen, rules, limit)
        found = [
            row
            for row in _listed(chosen, rows)
            if fold(str(row[0])).startswith(fold(search))
            or (label and with_missing and stored_value(column, row[0]) is None)
        ]
        found, are_counted = _recount(session, chosen, search, found, limit)
    except CheckFailedError as error:
        if error.reason.code != "NUM_GROUPS_LIMIT_REACHED":
            raise
        way = "a longer search" if search else "search"
        if column.type != "STRING":
            way = "values to check some of them"
        shorter = ", or a shorter time" if session.bound.time else ""
        findings.refuse(
            "GROUP_BUDGET_EXCEEDED",
            f"{chosen.spec.id} has too many values to count them all. Use {way}"
            f"{shorter}.",
        )
        return Outcome()
    others = [
        f"{resolver.shown(alias)} stands for {resolver.listed(map(str, targets))}"
        for alias, targets in chosen.spec.value_aliases.items()
        if search and fold(alias).startswith(fold(search))
    ]
    for text in others:
        findings.assume(f"{text}.")
    values = [stored_value(column, value) for value, _ in found[:take]]
    shown = resolver.label(chosen, values, findings)
    resolver.mind_default(chosen, values, findings)
    name = chosen.spec.id
    resolver.say_names([(name, chosen, values)], findings)
    content = {
        "columns": [{"name": name, "kind": "dimension"}, _ROWS],
        "rows": [
            [shown if value is None else as_json(value), row[1]]
            for value, row in zip(values, found, strict=False)
        ],
        "next_row": found[take] if len(found) > take else None,
        "sorted_by": "rows desc",
    }
    if len(found) <= take and len(rows) < limit and are_counted:
        if others and not found:
            does = "another name does" if len(others) == 1 else "other names do"
            content["verdict"] = (
                f"COMPLETE. No value here starts with {resolver.shown(search)}, but "
                f"{does}: {resolver.listed(others)}."
            )
        return Outcome("complete", content)
    highest = min(MOST_VALUES, most - 1, max_rows)
    more = f"raise limit to up to {highest}, " if len(values) < highest else ""
    other = "use a longer search" if search else "use search"
    if column.type != "STRING":
        other = "ask for them in values"
    content["next_step"] = f"For the other values, {more}{more and 'or '}{other}."
    return Outcome("truncated", content)


_ROWS = {"name": "rows", "kind": "metric"}


def _count(
    session: Session, chosen: BoundDimension, wanted: Sequence[str], limit: int
) -> Sequence[Sequence[Any]]:
    """Count the rows of each value that is wanted, the most common first."""
    bound = session.bound
    name = quote(chosen.column.name)
    rules = [*session.near, *bound.default_conditions]
    if wanted:
        rules.append(f"({' OR '.join(wanted)})")
    if (listed := _approved(chosen)) is not None:
        rules.append(listed.sql)
    lines = [
        # No column can have a space in its name, so GROUP BY takes it for no other one.
        f'SELECT {name}, COUNT(*) AS "row count"',
        f"FROM {quote(bound.table.name)}",
        where(rules),
        f"GROUP BY {name}",
        f"ORDER BY COUNT(*) DESC, {name}",
        f"LIMIT {limit}",
    ]
    options = [*EVERY_GROUP, f"numGroupsLimit={groups_limit(bound.model.policy)}"]
    sql = "\n".join(filter(None, lines))
    column = chosen.column.name
    key = Key(chosen.spec.id, name, column, chosen)
    statement = Statement(sql, (column, "row count"), (key,), {}, limit)
    answer = session.select(statement, options)
    if answer.reason:
        raise CheckFailedError(answer.reason)
    if any(type(count) is not int for _, count in answer.rows):
        raise CheckFailedError(UNREADABLE)
    return answer.rows


def _approved(chosen: BoundDimension) -> Condition | None:
    """Keep to the values in the model if the owner has approved only these."""
    if chosen.exposure != "enumerated":
        return None
    missing = chosen.column.marks_missing
    return Condition(chosen.column, "in", chosen.values or (), missing=missing)


def _listed(
    chosen: BoundDimension, rows: Sequence[Sequence[Any]]
) -> Sequence[Sequence[Any]]:
    """Leave out what a row with several values has next to an approved one."""
    if chosen.exposure != "enumerated":
        return rows
    # Compare in the column's type. Pinot writes decimals without trailing
    # zeros and infinity as text, unlike the bound values of the model.
    known = set(chosen.values or ())
    found = []
    for row in rows:
        try:
            value = stored_value(chosen.column, row[0])
            if value is None or coerce(value, chosen.column.type) in known:
                found.append(row)
        except ValueError:
            raise CheckFailedError(UNREADABLE) from None
    return found


def _recount(
    session: Session,
    chosen: BoundDimension,
    search: str,
    found: list[Sequence[Any]],
    limit: int,
) -> tuple[list[Sequence[Any]], bool]:
    """Count the values again that only came along, and tell whether that is all.

    Pinot finds a row by one of its values, and counts it for the others, too. Those
    that are written in another way than the search can have more rows.
    """
    column = chosen.column
    alike = re.compile(re.escape(search), re.ASCII | re.IGNORECASE)
    others = [value for value, _ in found if not alike.match(str(value))]
    if column.single_value or not others:
        return found, True
    wanted = Condition(column, "in", tuple(others), missing=column.default in others)
    again = _count(session, chosen, [wanted.sql], limit)
    rows = [row for row in found if row[0] not in others]
    rows += [row for row in again if row[0] in others]
    return sorted(rows, key=lambda row: (-row[1], row[0])), len(again) < limit


def _compare(
    session: Session,
    chosen: BoundDimension,
    request: LookupRequest,
    findings: Findings,
) -> Outcome:
    """Say for each text whether it is stored, and what else could be meant."""
    texts = list(dict.fromkeys(request.values))
    lines, unknown = _read(session, chosen, request.values, findings)
    if findings.stop:
        return Outcome()
    counts = _tally(session, chosen, lines)
    idle = [line for line in lines if not counts[line]]
    # A label that is also the default stands for that text and for missing values.
    waiting = [*(line.value for line in idle), *(None for line in idle if line.missing)]
    stored = session.stored(chosen, list(dict.fromkeys(waiting))) if idle else {}
    found, exist, unchecked = [], set(), set()
    for line in lines:
        how, value = line.how, line.value
        # A value without rows in this time may have some at another. None: not known.
        is_stored = counts[line] > 0 or stored.get(value)
        if line.missing and not is_stored:
            is_stored = stored.get(None)
        is_known = how == "other name" or value in (chosen.values or ())
        if is_stored:
            exist.add(line.text)
            how = "exact" if how == "unchecked" else how
        elif is_stored is None:
            unchecked.add(line.text)
            how = "unchecked" if how == "exact" and not is_known else how
            if value is None:
                here = f"Every row in this range has a value for {chosen.spec.id}"
                others = "have none"
            else:
                here = f"No row in this range has {shown_value(value)}"
                others = "have it"
            findings.notice(
                f"{here}. It could not be checked whether other rows {others}."
            )
        elif value is None:
            findings.notice(f"Every row has a value for {chosen.spec.id}.")
        elif is_known:
            findings.notice(f"No row has {shown_value(value)}.")
        elif how == "other spelling" and value == chosen.column.default:
            # Only the rows without a value are stored like that.
            continue
        else:
            unknown.append(line.text)
            continue
        found.append([line.text, how, as_json(value), counts[line]])
    exist -= set(unknown)
    unchecked -= exist
    similar = _similar(session, chosen, unknown, findings)
    counts = _tally(session, chosen, similar)
    found += [
        [line.text, line.how, as_json(line.value), counts.get(line)] for line in similar
    ]
    # One alias or spelling can produce several rows.
    rows = found[: session.bound.model.policy.max_rows]
    codes = [value for _, how, value, _ in rows if how != "other name"]
    resolver.say_names([(chosen.spec.id, chosen, codes)], findings)
    names = ["asked for", "match", chosen.spec.id, "rows"]
    content: dict[str, Any] = {
        "columns": [{"name": name, "kind": "text"} for name in names],
        "rows": rows,
    }
    if len(rows) < len(found):
        content["total_rows"] = len(found)
        content["next_step"] = (
            "Check fewer values at a time, or give the stored values of an alias."
        )
        return Outcome("truncated", content)
    verdict = f"COMPLETE. {len(exist)} of {len(texts)} values exist."
    if unchecked:
        verdict += f" {len(unchecked)} could not be checked."
    content["verdict"] = verdict
    return Outcome("complete", content)


def _read(
    session: Session,
    chosen: BoundDimension,
    texts: Sequence[str],
    findings: Findings,
) -> tuple[list[_Line], list[str]]:
    """Find out what each text stands for, and which ones are unknown."""
    stored = resolver.spellings(chosen, texts, session)
    lines: list[_Line] = []
    unknown: list[str] = []
    for index, text in enumerate(texts):
        if text in texts[:index]:
            continue
        try:
            reading = resolver.read(chosen, text, stored)
        except ValueError as error:
            findings.refuse("PARAMETER_INVALID", f"values[{index}]: {error}.")
            continue
        if reading.how == "unknown":
            unknown.append(text)
        elif reading.how == "no value":
            lines.append(_Line(text, reading.how, missing=True))
        lines += [
            _Line(text, reading.how, value, reading.missing) for value in reading.values
        ]
        lines += [_Line(text, "other spelling", value) for value in reading.others]
        if reading.takes_missing(chosen.column):
            resolver.mind_missing(chosen, findings)
    return lines, unknown


def _similar(
    session: Session, chosen: BoundDimension, unknown: Sequence[str], findings: Findings
) -> list[_Line]:
    """List the unknown texts, each with the stored values that look like it."""
    near = resolver.similar(chosen, unknown[:_COMPARED], session)
    if left := [resolver.shown(text) for text in unknown if text not in near]:
        findings.notice(
            f"Not all stored values were compared with {resolver.listed(left)}, so "
            "similar ones may be missing."
        )
    lines = []
    for text in unknown:
        lines.append(_Line(text, "not found"))
        names = [value for value in near.get(text, ()) if chosen.named(value)]
        lines += [
            _Line(text, "similar", value)
            for value in near.get(text, ())
            if value not in names
        ]
        for name in names:
            meaning = chosen.named(name)
            values = map(str, meaning.values) if meaning else ()
            findings.notice(
                f"{resolver.shown(text)} looks like {name}, which stands for "
                f"{resolver.listed(values)}."
            )
    return lines


def _tally(
    session: Session, chosen: BoundDimension, lines: Sequence[_Line]
) -> dict[_Line, int]:
    """Count the rows that a filter on each line would find."""
    items = {
        line: Condition(
            chosen.column,
            "eq",
            () if line.value is None else (line.value,),
            line.missing,
        )
        for line in lines
        if line.value is not None or line.missing
    }
    rules = [*session.near, *session.bound.default_conditions]
    different = list(dict.fromkeys(items.values()))
    counts = dict(zip(different, session.tally(different, rules), strict=True))
    return {line: counts[item] for line, item in items.items()}
