"""Find mistakes in hand-written SQL that give a wrong number without an error.

This is help for whoever writes the SQL, not access control. It knows an aggregate that
takes the stored default for a value, a query without a range of time, and one without a
condition that the dataset always has. SQL that it can't judge passes.
"""

from collections.abc import Callable, Iterator, Mapping, Sequence
from collections.abc import Set as AnySet
from dataclasses import replace

from sqlglot import exp

from ..sql_text import (
    DEFAULT_DATABASE,
    bound_rows,
    read_statement,
    referenced_tables,
)
from .aggregates import computed_defaults
from .binding import Bound
from .looks import Look, looks_at
from .physical import Clock, quote
from .syntax import (
    View,
    by_name,
    calls,
    columns_in,
    conditions_of,
    function_name,
    judge_query,
    literal_value,
    own_columns,
    truth,
)
from .timeline import UTC, format_bucket

# A time outside of 1980 to 2100 is a number in the wrong unit.
_FIRST, _LAST = 315_532_800_000, 4_102_444_800_000
_MILLISECONDS = {"AGO", "NOW", "FROMDATETIME"}

type _Clocks = Mapping[str, tuple[str, Clock]]


def parse(sql: str) -> tuple[exp.Select, AnySet[str]] | None:
    """Parse SQL, and list the tables that it reads, also through functions.

    There is nothing to look at if read_query or Pinot is going to refuse it anyway.
    """
    try:
        statement = read_statement(sql)
        tables = referenced_tables(statement)
        return bound_rows(statement, 1_000_000).select, tables
    except (ValueError, RecursionError):
        return None


def is_table(name: str, table: str, database: str) -> bool:
    """Tell whether a name in SQL is a table, or one half of a hybrid one.

    A server reads one database, so its name in front of a table changes nothing.
    """
    prefix = f"{database or DEFAULT_DATABASE}.".lower()
    name, wanted = (text.lower().removeprefix(prefix) for text in (name, table))
    return name in {wanted, f"{wanted}_offline", f"{wanted}_realtime"}


def mistakes(
    statement: exp.Expr, bound: Bound, database: str, is_multi_stage: bool
) -> list[str]:
    """List what is wrong with SQL that reads the table of a dataset."""
    view = View(
        {name.lower(): name.lower() for name in bound.table.columns},
        by_name(bound.defaults),
        is_multi_stage=is_multi_stage,
    )
    found: list[str] = []
    for looks in looks_at(
        statement,
        lambda source: is_table(
            ".".join(part.name for part in source.parts), bound.table.name, database
        ),
        view,
    ):
        found += _taken_defaults(looks)
        found += _without_range(looks, bound)
        found += _without_filters(looks, bound)
    return list(dict.fromkeys(found))


def _taken_defaults(looks: Sequence[Look]) -> Iterator[str]:
    """Find where the rows without a value count, on their way from SELECT to SELECT.

    A condition that lets them in is only wrong if none after it leaves them out.
    """
    passed: dict[int, tuple[AnySet[str], Mapping[str, str]]] = {}
    for look in looks:
        gone, admitted = passed.get(id(look.before), (frozenset(), {}))
        view = replace(look.view, finds_nulls=look.view.where_finds_nulls)
        judged = judge_query(look.select, look.conditions, view, gone)
        yield from judged.lost.values()
        admitted = {**judged.admitted, **admitted}
        yield from computed_defaults(look.select, look.view, judged.gone)
        if look.is_last:
            yield from (
                text for name, text in admitted.items() if name not in judged.gone
            )
        passed[id(look)] = judged.gone, admitted


def _without_range(looks: Sequence[Look], bound: Bound) -> list[str]:
    time = bound.time
    if time is None or not time.spec.range_required:
        return []
    clocks = {time.column.name.lower(): (time.column.name, time.clock)}
    for column in time.buckets.values():
        if column.clock:
            clocks[column.name.lower()] = column.name, column.clock
    wrong: list[str] = []
    is_open: dict[int, bool] = {}
    for look in looks:
        is_open[id(look)] = is_open.get(id(look.before), True) and all(
            _lets_old_in(item, look.view, clocks, wrong) for item in look.conditions
        )
        if look.is_last and not is_open[id(look)]:
            return []
    if wrong:
        return wrong[:1]
    if _is_sample(looks) or _reads_ends(looks[0].select, clocks):
        return []
    example = ", such as ago('P7D')" if time.clock.unit == "MILLISECONDS" else ""
    return [
        f"There is no start of the time range. Add {quote(time.column.name)} >= a "
        f"number of {time.clock.unit.lower()} since 1970{example}."
    ]


def _lets_old_in(
    item: exp.Expr, view: View, clocks: _Clocks, wrong: list[str]
) -> bool | None:
    """Tell whether a condition holds for rows from long ago, or None if unknown."""
    return truth(item, lambda part: _compares_old(part, view, clocks, wrong))


def _compares_old(
    item: exp.Expr, view: View, clocks: _Clocks, wrong: list[str]
) -> bool | None:
    """Tell the same for a comparison.

    A start in the wrong unit lets them in. What is wrong with it goes to ``wrong``.
    """

    def is_time(node: exp.Expr) -> bool:
        return view.column(node) in clocks

    named = own_columns(item)
    if not any(map(is_time, named)):
        # What a name stands for that is computed inside of a subquery isn't known.
        return None if any(view.meaning(node) == "" for node in named) else True
    least = _least(item, is_time)
    if least is None:
        return isinstance(item, exp.NEQ) or None
    left, first = least
    if not is_time(left):
        # The time is on the other side, or inside of a function.
        return is_time(first) or None
    if first.find(exp.Query):
        return None
    if others := columns_in(first):
        # Nobody knows here what is in another table, such as a calendar.
        return any(map(view.column, others)) or None
    name, clock = clocks[view.column(left)]
    value = literal_value(first)
    if isinstance(value, float):
        instant = clock.instant(value)
        if _FIRST <= instant < _LAST:
            return False
        wrong.append(_wrong_unit(name, clock, instant))
        return True
    if function_name(first) in _MILLISECONDS and clock.unit != "MILLISECONDS":
        wrong.append(
            f"{first.name} gives milliseconds, and {name} counts {clock.unit.lower()} "
            "since 1970."
        )
        return True
    return False


def _least(
    item: exp.Expr, is_time: Callable[[exp.Expr], bool]
) -> tuple[exp.Expr, exp.Expr] | None:
    """Read a comparison as something that has to be at least something else."""
    if isinstance(item, exp.GT | exp.GTE):
        sides = item.this, item.expression
    elif isinstance(item, exp.LT | exp.LTE):
        sides = item.expression, item.this
    elif isinstance(item, exp.Between):
        sides = item.this, item.args["low"]
    elif isinstance(item, exp.In) and item.expressions:
        sides = item.this, item.expressions[0]
    elif isinstance(item, exp.EQ):
        sides = item.this, item.expression
        sides = sides[::-1] if is_time(item.expression) else sides
    elif isinstance(item, exp.Is):
        # Rows from long ago have a time, so IS NULL leaves them out.
        sides = item.this, item.expression
    else:
        return None
    return sides[0].unnest(), sides[1].unnest()


def _wrong_unit(name: str, clock: Clock, instant: int) -> str:
    try:
        day = format_bucket(instant, "day", UTC)
    except OverflowError:
        day = "outside of the calendar"
    return (
        f"The start of the time range is {day}. {name} counts {clock.unit.lower()} "
        "since 1970."
    )


def _is_sample(looks: Sequence[Look]) -> bool:
    """Tell whether a query only looks at some rows."""
    shaped = any(
        any(look.select.args.get(key) for key in ("group", "order", "distinct"))
        or any(calls(look.select))
        for look in looks
    )
    return any(look.select.args.get("limit") for look in looks) and not shaped


def _reads_ends(select: exp.Select, clocks: Mapping[str, object]) -> bool:
    """Tell whether a query only asks for the first or last time, or for all rows.

    The first or last time may have any condition on the time. A count may only leave
    out the rows with or without one, since any other count is a number like the others.
    """

    def is_end(call: exp.Expr, item: exp.Expr) -> bool:
        # COUNT(1) is a count of all rows, but COUNT(DISTINCT ...) isn't.
        is_plain = isinstance(item, exp.Star | exp.Literal | exp.Column)
        return _is_about_time(item, clocks) and (
            is_plain or function_name(call) != "COUNT"
        )

    called = list(calls(select))
    counts = any(function_name(call) == "COUNT" for call in called)
    return (
        bool(called)
        and not select.find(exp.Join)
        and not select.args.get("group")
        and all(
            function_name(call) in {"COUNT", "MIN", "MAX"}
            and not isinstance(call.parent, exp.Filter)
            and all(is_end(call, item) for item in call.expressions)
            for call in called
        )
        and all(
            _is_about_time(item, clocks) and (_is_about_null(item) or not counts)
            for item in conditions_of(select.args.get("where"))
        )
    )


def _is_about_time(item: exp.Expr, clocks: Mapping[str, object]) -> bool:
    return item.find(exp.Query) is None and all(
        column.name.lower() in clocks for column in columns_in(item)
    )


def _is_about_null(item: exp.Expr) -> bool:
    """Tell whether a condition is IS NULL or IS NOT NULL."""
    item = item.this.unnest() if isinstance(item, exp.Not) else item
    return isinstance(item, exp.Is) and isinstance(item.expression, exp.Null)


def _without_filters(looks: Sequence[Look], bound: Bound) -> list[str]:
    filters = bound.model.dataset.default_filters
    clocks = {bound.time.column.name.lower(): None} if bound.time else {}
    is_number = any(any(calls(look.select)) for look in looks)
    if not filters or not is_number or _reads_ends(looks[0].select, clocks):
        return []
    used = {look.view.column(column) for look in looks for column in _used(look)}
    if looks[-1].select.is_star:
        # It shows what the steps before it list by name. A * in them says nothing.
        listed = {
            look.view.column(item.unalias())
            for look in looks
            for item in look.select.expressions
        }
        used |= listed & {*looks[-1].view.names.values()}
    return [
        f"This dataset always applies: {item.text} Add the condition {condition}."
        for item, condition in zip(filters, bound.default_conditions, strict=True)
        if bound.dimensions[item.dimension].column.name.lower() not in used
    ]


def _used(look: Look) -> list[exp.Column]:
    """List the columns with which a SELECT does more than hand them on to the next."""
    columns = own_columns(look.select)
    if look.is_last or look.select.args.get("group"):
        return columns
    listed = {id(item.unalias()) for item in look.select.expressions}
    return [column for column in columns if id(column) not in listed]
