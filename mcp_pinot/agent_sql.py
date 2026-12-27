"""Governed SQL: one plain SELECT on one approved table, checked before it runs.

This is a narrower road than ``read_query``, for callers that are not given all of Pinot
SQL. The statement has to be exactly what the check below lists, and nothing else is
accepted. A time range and model defaults must be provable from the predicates.

The SQL that runs is the SQL that was checked, as written but without comments. It is
never printed back from a parsed form.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Protocol

from sqlglot import exp

from .models import QueryExecutionResult, ReadQueryOptions
from .query_shape import group_trimming, returns_one_row
from .semantic.binding import Bound, condition
from .semantic.budget import call_name, partitioned_counts, why_untrusted
from .semantic.findings import Reason
from .semantic.governance import CALLER_AGGREGATES, revealed
from .semantic.guard import mistakes
from .semantic.model import Model
from .semantic.physical import Clock, Column
from .semantic.service import Service
from .semantic.source import CheckFailedError, Session
from .semantic.syntax import columns_in, conditions_of, function_name
from .semantic.timeline import DAY
from .sql_text import DEFAULT_DATABASE, bound_rows, read_statement, referenced_tables

MAX_CHARS = 4_000
MAX_ROWS = 1_000
_MOST_PROBLEMS = 5
# The only parts of a SELECT. HAVING is left out on purpose: Pinot can drop groups
# before it, and does not always say so.
_CLAUSES = {
    "expressions",
    "from",
    "from_",
    "where",
    "group",
    "order",
    "limit",
    "distinct",
}
_NODES = (
    exp.Select,
    exp.From,
    exp.Table,
    exp.Identifier,
    exp.Column,
    exp.Alias,
    exp.Star,
    exp.Literal,
    exp.Boolean,
    exp.Null,
    exp.Paren,
    exp.Neg,
    exp.Not,
    exp.And,
    exp.Or,
    exp.EQ,
    exp.NEQ,
    exp.GT,
    exp.GTE,
    exp.LT,
    exp.LTE,
    exp.Is,
    exp.In,
    exp.Between,
    exp.Like,
    exp.ILike,
    exp.Add,
    exp.Sub,
    exp.Mul,
    exp.Div,
    exp.Mod,
    exp.Case,
    exp.If,
    exp.Anonymous,
    exp.Filter,
    exp.Distinct,
    exp.Where,
    exp.Group,
    exp.Order,
    exp.Ordered,
    exp.Limit,
)
# Pinot compares names of functions without underscores and case. None of these reads
# another table.
_FUNCTIONS = frozenset(
    {
        "COUNT",
        "SUM",
        "MIN",
        "MAX",
        "AVG",
        "DISTINCTCOUNT",
        "DATETRUNC",
        "AGO",
        "NOW",
        "FROMDATETIME",
        "TODATETIME",
        "ABS",
        "ROUNDDECIMAL",
    }
)
_FIX = "Change the SQL as the reasons say, then send it again."
# A time outside of 1980 to 2100 is a number in the wrong unit.
_FIRST, _LAST = 315_532_800_000, 4_102_444_800_000


class SqlClient(Protocol):
    """What governed SQL needs from the Pinot client. ``PinotClient`` has all of it."""

    @property
    def database(self) -> str:
        """Name the database that the server reads, or nothing for the default one."""

    def is_table_visible(self, table_name: str) -> bool:
        """Tell whether the table filter lets this server show a table."""

    def execute_query_with_metadata(
        self,
        query: str,
        max_rows: int = 501,
        *,
        timeout_seconds: float | None = None,
        request_id: str | None = None,
        application_name: str | None = None,
        query_options: ReadQueryOptions | None = None,
    ) -> QueryExecutionResult:
        """Run bounded read-only SQL once, and keep what Pinot says about it."""


class Refusal(Exception):
    """SQL that must not run, with the reasons and what to do about them."""

    def __init__(self, reasons: Sequence[Reason], next_step: str) -> None:
        """Keep the reasons for the answer. The message is the first one."""
        super().__init__(reasons[0].message)
        self.reasons = tuple(reasons)
        self.next_step = next_step


@dataclass(frozen=True, slots=True)
class Checked:
    """SQL that may run: the text to send, its LIMIT, and the names of its columns."""

    model: Model
    session: Session
    single: bool
    distinct: bool
    statement: str
    row_limit: int
    columns: tuple[str, ...]
    select: exp.Select
    table: Mapping[str, Column]


def _refuse(
    code: str,
    message: str,
    limit: int | None = None,
    requested: int | None = None,
    next_step: str = _FIX,
) -> Refusal:
    return Refusal([Reason(code, message, limit, requested)], next_step)


def check(query: str, pinot: SqlClient, service: Service) -> Checked:
    """Accept SQL for one approved dataset, or raise why not.

    Controller errors from reading the definition of the table are not caught here.
    """
    if not isinstance(query, str) or not query.strip():
        raise _refuse("INVALID_REQUEST", "Send one SELECT statement as text.")
    if len(query) > MAX_CHARS:
        raise _refuse(
            "INVALID_REQUEST",
            f"The SQL has {len(query)} characters, and {MAX_CHARS} are the most.",
            MAX_CHARS,
            len(query),
        )
    try:
        statement = read_statement(query)
        tables = referenced_tables(statement)
        bounded = bound_rows(statement, MAX_ROWS)
    except ValueError as error:
        raise _refuse("INVALID_REQUEST", str(error)) from error
    except RecursionError as error:
        raise _refuse(
            "INVALID_REQUEST", "The SQL is nested too deeply to check."
        ) from error
    # A missing LIMIT is added, and a higher one lowered. Neither is what was asked.
    if bounded.sql != statement or bounded.row_limit < 1:
        raise _refuse(
            "INVALID_REQUEST",
            f"End the SQL with LIMIT n, a whole number from 1 to {MAX_ROWS}.",
            MAX_ROWS,
        )
    model = _model_of(tables, pinot, service)
    table, policy = model.dataset.table, model.policy
    if policy.read_query == "refuse":
        raise _refuse(
            "NOT_FOUND_OR_NOT_PERMITTED",
            f"{table} isn't open to SQL here.",
            next_step=(
                f"Use find_metrics, and then query_metrics with dataset {model.id}. If "
                "no metric fits, tell the user that it isn't defined here."
            ),
        )
    if bounded.row_limit > policy.max_rows:
        raise _refuse(
            "RESOURCE_LIMIT_REACHED",
            f"The model of {model.id} allows no more than {policy.max_rows} rows in an "
            "answer.",
            policy.max_rows,
            bounded.row_limit,
            "Lower the LIMIT, or add a filter.",
        )
    select = bounded.select
    problems = _problems(select)
    if problems:
        raise Refusal([Reason("INVALID_REQUEST", item) for item in problems], _FIX)
    session = service.session(model.id)
    bound = session.bound
    if bound.problem:
        raise _refuse(
            "STALE_MODEL",
            f"The model of {model.id} doesn't fit its table: {bound.problem}.",
            next_step="Don't send this again. Tell the user why there is no answer.",
        )
    if (closed := _closed_columns(select, bound)) is not None:
        raise closed
    if unknown := _unknown_columns(select, bound):
        raise Refusal([Reason("INVALID_REQUEST", item) for item in unknown], _FIX)
    # What the model always applies has to be proven in the WHERE, not just mentioned.
    unproven = [
        *_unproven_filters(select, bound),
        *_unbounded_time(select, bound, model),
    ]
    if unproven:
        raise Refusal(unproven[:_MOST_PROBLEMS], _FIX)
    # The other rules of the model, such as leaving out the rows without a value.
    if wrong := mistakes(select, bound, pinot.database, False):
        raise Refusal(
            [Reason("INVALID_REQUEST", item) for item in wrong[:_MOST_PROBLEMS]],
            f"{_FIX} Or use query_metrics with dataset {model.id}.",
        )
    distinct = any(
        call_name(call) == "DISTINCTCOUNT" for call in select.find_all(exp.Anonymous)
    )
    try:
        columns = session.exact_columns() if distinct else bound.table.columns
    except CheckFailedError as error:
        if error.reason.code == "TIMEOUT":
            raise TimeoutError from error
        raise Refusal([error.reason], _FIX) from error
    table_columns = {name.lower(): it for name, it in columns.items()}
    if untrusted := partitioned_counts(select, table_columns):
        raise _refuse(
            "EXACTNESS_UNAVAILABLE",
            f"The SQL needs an exact distinct count, but {why_untrusted(untrusted)}.",
            next_step=(
                f"Use query_metrics with dataset {model.id} and a metric with an "
                "approximate distinct count, if there is one."
            ),
        )
    if denied := session.plan_cost(statement):
        raise Refusal([denied], _FIX)
    return Checked(
        model,
        session,
        returns_one_row(select),
        distinct,
        statement,
        bounded.row_limit,
        _output_names(select),
        select,
        table_columns,
    )


def _model_of(tables: set[str], pinot: SqlClient, service: Service) -> Model:
    """Find the one approved model whose visible table is the only one that is read."""
    if len(tables) != 1:
        raise _refuse("INVALID_REQUEST", "Read exactly one table.")
    prefix = f"{pinot.database or DEFAULT_DATABASE}.".lower()
    [name] = tables
    wanted = name.lower().removeprefix(prefix)
    models = [
        entry.model
        for entry in service.entries.values()
        if entry.model.status == "approved"
        and pinot.is_table_visible(entry.model.dataset.table)
    ]
    # A name with _OFFLINE or _REALTIME reads one half of a table, so it is no match.
    found = [
        model
        for model in models
        if model.dataset.table.lower().removeprefix(prefix) == wanted
    ]
    if len(found) == 1:
        return found[0]
    if found:
        raise _refuse(
            "INVALID_REQUEST",
            "More than one model has this table, so governed SQL can't tell which "
            "one applies.",
        )
    known = ", ".join(sorted(model.id for model in models)[:10])
    raise _refuse(
        "NOT_FOUND_OR_NOT_PERMITTED",
        "No approved dataset has this table here."
        + (f" The datasets are: {known}." if known else ""),
        next_step="Use find_metrics to see which datasets there are.",
    )


def _problems(select: exp.Select) -> list[str]:
    """List what in a SELECT is outside of the plain form, as far as it is known."""
    found: dict[str, None] = {}

    def add(text: str) -> None:
        found.setdefault(text)

    for key, value in select.args.items():
        if key not in _CLAUSES and _has(value):
            add(f"The SQL has {key.strip('_')}, which governed SQL doesn't take.")
    if len(list(select.find_all(exp.Select))) > 1:
        add("Subqueries aren't allowed.")
    if len(list(select.find_all(exp.Table))) != 1:
        add("Read exactly one table.")
    for node in select.find_all(exp.Expr):
        if not isinstance(node, _NODES):
            add(f"{type(node).__name__} isn't allowed in governed SQL.")
    for table in select.find_all(exp.Table):
        if table.alias:
            add("Don't give the table an alias.")
    for call in select.find_all(exp.Anonymous):
        if function_name(call) not in _FUNCTIONS:
            add(
                f"The function {call.name[:40]} isn't allowed. These are: "
                f"{', '.join(sorted(_FUNCTIONS))}."
            )
    for star in select.find_all(exp.Star):
        if not isinstance(star.parent, exp.Anonymous):
            add("Name the columns instead of using *.")
    for column in select.find_all(exp.Column):
        if column.table:
            add("Write columns without the name of the table in front.")
    limit = select.args.get("limit")
    if isinstance(limit, exp.Limit) and _has(limit.args.get("offset")):
        add("OFFSET isn't allowed.")
    names: dict[str, None] = {}
    for item in select.expressions:
        name = _output(item)
        if name is None:
            add("Give each column that is not a plain column a name with AS.")
        elif name.lower() in names:
            add(f"Two columns are called {name}. Give each one its own name.")
        else:
            names[name.lower()] = None
    if not returns_one_row(select) and not select.args.get("order"):
        add("Add ORDER BY, so that the rows come in a fixed order.")
    elif group_trimming(select) is not None:
        add(
            "Start ORDER BY with every GROUP BY column. Otherwise Pinot can drop "
            "groups before it adds up their totals, and rows can be missing or too "
            "small."
        )
    return list(found)[:_MOST_PROBLEMS]


def _has(value: object) -> bool:
    return value is not None and value is not False and value != []


def _output(item: exp.Expr) -> str | None:
    """Name a column of the answer: a plain column, or something with AS."""
    if isinstance(item, exp.Alias):
        return str(item.alias) or None
    if isinstance(item, exp.Column) and isinstance(item.this, exp.Identifier):
        return str(item.name)
    return None


def _output_names(select: exp.Select) -> tuple[str, ...]:
    return tuple(str(_output(item)) for item in select.expressions)


type _Literal = tuple[str, str | Decimal]


def _plain(node: exp.Expr) -> _Literal | None:
    """Keep type and precision when comparing literal filter values."""
    if isinstance(node, exp.Boolean):
        return "bool", str(node.this)
    sign = ""
    if isinstance(node, exp.Neg):
        node, sign = node.this, "-"
    if not isinstance(node, exp.Literal):
        return None
    if node.is_string:
        return None if sign else ("text", node.name)
    try:
        number = Decimal(sign + node.name)
    except InvalidOperation:
        return None
    return ("number", number) if number.is_finite() else None


def _expected(value: object) -> _Literal:
    if isinstance(value, bool):
        return "bool", str(value)
    if isinstance(value, str):
        return "text", value
    return "number", Decimal(str(value))


def _pinned(item: exp.Expr) -> tuple[str, set[_Literal]] | None:
    """Read ``column = value`` or ``column IN (values)``, with plain values."""
    if isinstance(item, exp.EQ):
        column, values = item.this, [item.expression]
        if not isinstance(column, exp.Column):
            column, values = item.expression, [item.this]
    elif isinstance(item, exp.In):
        column, values = item.this, item.expressions
    else:
        return None
    plain = [_plain(value) for value in values]
    if not isinstance(column, exp.Column) or column.table or not plain:
        return None
    if any(value is None for value in plain):
        return None
    return column.name.lower(), {value for value in plain if value is not None}


def _not_null(item: exp.Expr) -> str | None:
    """Name the bare column in a top-level IS NOT NULL condition."""
    if not isinstance(item, exp.Not):
        return None
    test = item.this.unnest()
    if not isinstance(test, exp.Is) or not isinstance(test.expression, exp.Null):
        return None
    column = test.this.unnest()
    if isinstance(column, exp.Column) and not column.table:
        return column.name.lower()
    return None


def _unproven_filters(select: exp.Select, bound: Bound) -> list[Reason]:
    """Find the conditions that the model always applies, and the SQL doesn't prove.

    A condition is proven by a top-level AND condition on its column that allows
    nothing but its values. Only = and IN with plain values are understood, so any
    other default condition can't be met here.
    """
    items = conditions_of(select.args.get("where"))
    pins = [pin for item in items if (pin := _pinned(item)) is not None]
    present = {_not_null(item) for item in items}
    found: list[Reason] = []
    for rule in bound.model.dataset.default_filters:
        want = condition(bound.dimensions[rule.dimension], rule)
        allowed = {_expected(v) for v in want.values}
        field = want.column
        name = field.name.lower()
        # Match Condition.sql: equality on a stored default also matches missing
        # rows. A narrower IN list that excludes the default needs no null check.
        if field.stores_nulls and not field.marks_missing and name not in present:
            if field.default is None:
                allowed.clear()
            else:
                allowed.discard(_expected(field.default))
        is_proven = (
            want.op in {"eq", "in"}
            and not want.missing
            and any(column == name and values <= allowed for column, values in pins)
        )
        if not is_proven:
            found.append(
                Reason(
                    "INVALID_REQUEST",
                    f"This dataset always applies: {rule.text} Write {want.sql} as a "
                    "condition that is joined to the others by AND, with plain values, "
                    "or use query_metrics.",
                )
            )
    return found


def _end(item: exp.Expr, name: str, clock: Clock) -> tuple[str, int, int] | None:
    """Read ``column >= start`` or ``column < end``.

    Give the end it is, its instant in milliseconds and the number as written.
    """
    kinds: dict[type[exp.Expr], str] = {exp.GTE: "low", exp.LT: "high"}
    kind = kinds.get(type(item))
    column = item.this
    if kind is None or not isinstance(column, exp.Column) or column.table:
        return None
    value = _plain(item.expression)
    if column.name.lower() != name or value is None or value[0] != "number":
        return None
    number = value[1]
    if (
        not isinstance(number, Decimal)
        or number.adjusted() > 18
        or number != number.to_integral_value()
    ):
        return None
    return kind, clock.instant(int(number)), int(number)


def _unbounded_time(select: exp.Select, bound: Bound, model: Model) -> list[Reason]:
    """Require one half-open range ``start <= time < end``, no longer than allowed."""
    time = bound.time
    if time is None:
        return []
    name, unit = time.column.name.lower(), time.clock.unit.lower()
    how = (
        f"Write it as {time.column.name} >= start AND {time.column.name} < end, with "
        f"numbers of {unit} since 1970, and nothing else about {time.column.name}."
    )
    ends: dict[str, list[int]] = {"low": [], "high": []}
    for item in conditions_of(select.args.get("where")):
        if not any(column.name.lower() == name for column in columns_in(item)):
            continue
        found = _end(item, name, time.clock)
        if found is None:
            said = f"The time range isn't a plain one. {how}"
            return [Reason("INVALID_REQUEST", said)]
        kind, instant, stored = found
        # Instants are whole milliseconds. A finer number between two of them would
        # be reported as covering time that the SQL leaves out, or the reverse.
        if time.clock.edge(instant) != stored:
            said = (
                f"{time.column.name} is compared with {stored}, which is inside a "
                "millisecond. Start and end on whole milliseconds, which are "
                f"multiples of {time.clock.per_millisecond} {unit}."
            )
            return [Reason("INVALID_REQUEST", said)]
        ends[kind].append(instant)
    if len(ends["low"]) != 1 or len(ends["high"]) != 1:
        return [Reason("INVALID_REQUEST", f"There is no closed time range. {how}")]
    [start], [end] = ends["low"], ends["high"]
    if not (_FIRST <= start < _LAST and _FIRST < end <= _LAST):
        said = (
            "The time range is outside of 1980 to 2100, so its numbers are not "
            f"{unit} since 1970."
        )
        return [Reason("INVALID_REQUEST", said)]
    if end <= start:
        return [Reason("INVALID_REQUEST", "The time range ends before it starts.")]
    longest = model.policy.longest_range(None)
    if end - start > longest:
        message = (
            f"The time range is {(end - start) / DAY:g} days, and the model allows "
            f"{longest / DAY:g}."
        )
        return [Reason("TIME_RANGE_TOO_LARGE", message, longest, end - start)]
    return []


def _closed_columns(select: exp.Select, bound: Bound) -> Refusal | None:
    """Refuse what the tags of the model close, wherever the SQL names it.

    In a model with tags, a column that isn't there gets the same answer as one that
    the caller may not use.
    """
    model = bound.model
    if not model.tags:
        return None
    closed = {name for name, tag in model.tags.items() if not tag.is_usable}
    never = "Don't send this again. Tell the user that SQL can't use this column here."
    always = {
        bound.dimensions[rule.dimension].column.name.lower()
        for rule in model.dataset.default_filters
    }
    if closed & always:
        # The SQL would have to repeat a condition on a column that it can't name.
        return _refuse(
            "COLUMN_NOT_PERMITTED",
            "SQL can't read this dataset here, because it always applies a condition "
            "on something that isn't open to SQL.",
            next_step=f"Use query_metrics with dataset {model.id}.",
        )
    known = {name.lower() for name in bound.table.columns} - closed
    outputs = {name.lower() for name in _output_names(select)} - closed
    named = {column.name.lower(): column.name for column in select.find_all(exp.Column)}
    if refused := [text for name, text in named.items() if name not in known | outputs]:
        return Refusal(
            [
                Reason(
                    "COLUMN_NOT_PERMITTED",
                    f"There is no column {name[:60]} here that SQL can use.",
                )
                for name in refused[:_MOST_PROBLEMS]
            ],
            never,
        )
    # The model always asks for a range of the time, so that isn't a way to find it out.
    time = {bound.time.column.name.lower()} if bound.time else set()
    shown = revealed(select, CALLER_AGGREGATES, lambda _: True)
    in_range = revealed(select, CALLER_AGGREGATES, lambda _: False)
    hidden = {name for name, tag in model.tags.items() if tag.is_closed}
    if wrong := sorted(hidden & ((shown - time) | in_range)):
        return Refusal(
            [
                Reason(
                    "VALUE_EXPOSURE_DISABLED",
                    f"The values of {named[name][:60]} aren't shown here. SQL can only "
                    "use it in COUNT and DISTINCTCOUNT, or compare it with whole "
                    "values by =, <>, IN or IS NULL.",
                )
                for name in wrong[:_MOST_PROBLEMS]
            ],
            f"{_FIX} Or use query_metrics with dataset {model.id}.",
        )
    return None


def _unknown_columns(select: exp.Select, bound: Bound) -> list[str]:
    """Name the columns that the table has not, and that no AS in the SQL names."""
    known = {name.lower() for name in bound.table.columns}
    known |= {name.lower() for name in _output_names(select)}
    wrong = {
        column.name[:60]: None
        for column in select.find_all(exp.Column)
        if column.name.lower() not in known
    }
    return [f"The table has no column {name}." for name in list(wrong)[:_MOST_PROBLEMS]]
