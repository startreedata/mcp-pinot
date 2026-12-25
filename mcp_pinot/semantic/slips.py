"""Find slips in verified SQL, which runs all the same and then misleads its reader."""

from collections.abc import Iterator
from itertools import product

from sqlglot import exp

from .binding import Bound, BoundTime
from .model import VerifiedQuery
from .physical import Column
from .resolver import listed
from .syntax import CALENDAR, columns_in, function_name, is_call, literal_value
from .templates import slot_of
from .timeline import DAY, GRAIN_MS, HOUR, MINUTE, SECOND, is_instant, zone_offsets

_EQUALS = (exp.EQ, exp.NEQ, exp.In)
_COMPARISONS = (*_EQUALS, exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Between)
# No comparison reaches beyond one of these.
_ENDS = (exp.And, exp.Or, exp.If, exp.Where, exp.Select)
# How many arguments the functions that split a time have if they name no zone.
# TIMECONVERT and TOEPOCHDAYS can't name one.
_WITHOUT_ZONE = {
    **dict.fromkeys([*CALENDAR, "TOEPOCHDAYS"], 1),
    "TODATETIME": 2,
    "DATETRUNC": 3,
    "TIMECONVERT": 3,
    "DATETIMECONVERT": 4,
}
# Which argument has the unit. The other functions go by days.
_UNIT_AT = {"DATETRUNC": 0, "TIMECONVERT": 2, "DATETIMECONVERT": 3}
_UNITS = {"HOUR": HOUR, "MINUTE": MINUTE, "SECOND": SECOND}


def compared_texts(select: exp.Select) -> Iterator[tuple[str, str]]:
    """List the texts that a SELECT compares with columns, each with a column's name."""
    for node in _spelled_out(select).find_all(*_EQUALS):
        sides = _sides(node)
        names = [side.name for side in sides if isinstance(side, exp.Column)]
        texts = [text for text in map(literal_value, sides) if isinstance(text, str)]
        yield from product(names, texts)


def slips(bound: Bound, query: VerifiedQuery, now: int) -> Iterator[str]:
    """Say where the SQL of a verified query goes against the rest of its model."""
    template = bound.templates[query.id]
    select = _spelled_out(template.select)
    for parameter in query.parameters:
        if dimension := bound.dimensions.get(parameter.dimension or ""):
            column = dimension.column.name
            others = sorted({*_compared_with(select, parameter.name)})
            if column not in map(bound.table.misspelled, others):
                yield (
                    f"{parameter.name} takes values of {column}, but the SQL compares "
                    f"it with {listed(others) if others else 'no column'}"
                )
    yield from _roundings(select)
    if template.select.find(exp.Filter) and template.has_not():
        yield (
            "WHERE has a NOT, and next to a FILTER, Pinot can also count some of the "
            "rows that it leaves out. Write (...) = false in place of NOT (...), such "
            "as (x LIKE 'A%') = false"
        )
    if bound.time:
        yield from _fixed_times(select, bound.time)
        yield from _other_days(select, bound.time, now)


def _spelled_out(select: exp.Select) -> exp.Select:
    """Write a SELECT without short forms, so that every name is that of a column.

    After WHERE, Pinot puts an output in for its name. CASE x WHEN y compares x with y.
    """
    outputs = {item.alias: item.unalias() for item in select.expressions if item.alias}

    def spelled_out(node: exp.Expr) -> exp.Expr:
        if isinstance(node, exp.Case) and (value := node.args.get("this")):
            node.set("this", None)
            for branch in node.args["ifs"]:
                branch.set("this", exp.EQ(this=value.copy(), expression=branch.this))
        elif (
            isinstance(node, exp.Column)
            and node.name in outputs
            and node.find_ancestor(exp.Group, exp.Having, exp.Order)
        ):
            return outputs[node.name].copy()
        return node

    return select.transform(spelled_out)  # type: ignore[return-value]


def _sides(node: exp.Expr) -> list[exp.Expr]:
    """List what a comparison compares."""
    sides = [node.args.get(key) for key in ("this", "expression", "low", "high")]
    return [side.unnest() for side in [*sides, *node.expressions] if side]


def _compared_with(select: exp.Select, slot: str) -> Iterator[str]:
    """Name the columns that a SELECT compares with a slot."""
    for column in columns_in(select):
        node = column.parent if slot_of(column) == slot else None
        while node and not isinstance(node, _ENDS):
            if names := [item.name for item in columns_in(node) if not slot_of(item)]:
                yield from names
                break
            node = node.parent


def _roundings(select: exp.Select) -> Iterator[str]:
    """Find a ROUND that is likely meant to set the number of decimals."""
    rounds = [
        call.expressions
        for call in select.find_all(exp.Anonymous)
        if is_call(call, "ROUND") and len(call.expressions) == 2
    ]
    for places in range(5):
        if any(literal_value(to) == places for _, to in rounds):
            does = f"gives a multiple of {places}" if places else "divides by 0"
            yield (
                f"ROUND(x, {places}) {does}. To set the number of decimals, write "
                f"ROUND_DECIMAL(x, {places})"
            )


def _fixed_times(select: exp.Select, time: BoundTime) -> Iterator[str]:
    """Find a time in the SQL itself, such as one that an old report left there."""

    def is_marker(node: exp.Expr, column: Column) -> bool:
        """Tell whether a number can only mean the rows without a time."""
        value = literal_value(node)
        if not isinstance(value, float) or column.clock is None:
            return False
        is_time = is_instant(column.clock.instant(value))
        return value in {0, column.default} or not is_time

    for column in (time.column, *time.buckets.values()):
        for node in select.find_all(*_COMPARISONS):
            sides = _sides(node)
            others = [side for side in sides if not _is(side, column.name)]
            if (
                len(others) < len(sides)
                and not any(map(columns_in, others))
                and not all(is_marker(side, column) for side in others)
            ):
                yield (
                    f"the SQL compares {column.name} with a time of its own, so an "
                    "answer can lack a part of the range that it names"
                )
                break


def _other_days(select: exp.Select, time: BoundTime, now: int) -> Iterator[str]:
    """Find what splits a time by days of UTC, if the dataset has those of a zone."""
    offsets = zone_offsets(now - 365 * DAY, now, time.zone)
    found: dict[str, None] = {}
    for grain, column in time.buckets.items():
        shown = any(
            _is(used, column.name)
            for item in select.expressions
            for used in columns_in(item)
        )
        if shown and any(offset % GRAIN_MS[grain] for offset in offsets):
            found[f"{column.name} holds the {grain}s of UTC"] = None
    names = [time.column.name, *(column.name for column in time.buckets.values())]
    for call in select.find_all(exp.Anonymous, exp.Extract):
        function = function_name(call)
        if (
            len(call.expressions) <= _WITHOUT_ZONE.get(function, -1)
            and any(_is(used, name) for used in columns_in(call) for name in names)
            and "tz(" not in call.sql().lower()
            and any(offset % _unit(call) for offset in offsets)
        ):
            found[f"{function} without a zone goes by UTC"] = None
    for text in found:
        yield (
            f"{text}, but the days of this dataset are those of {time.spec.zone}. Use "
            "a function with the zone, such as TODATETIME(..., 'yyyy-MM-dd', "
            f"'{time.spec.zone}')"
        )


def _unit(call: exp.Expr) -> int:
    """Return the unit into which a function splits a time, a day at the most."""
    arguments = call.expressions
    place = _UNIT_AT.get(function_name(call), len(arguments))
    text = arguments[place].name.upper() if place < len(arguments) else ""
    return next((size for name, size in _UNITS.items() if name in text), DAY)


def _is(node: exp.Expr, name: str) -> bool:
    return isinstance(node, exp.Column) and node.name.lower() == name.lower()
