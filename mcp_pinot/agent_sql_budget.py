"""Hold governed SQL against the group and memory limits of its model.

Both are checked with bounded probes before the SQL of the caller is sent. A probe
reads the rows of the time range, of the default filters of the model, and of the plain
``=`` and ``IN`` conditions of the SQL. Other conditions only leave out rows, so they
are not applied, and a query that they narrow can still be refused.
"""

from collections.abc import Mapping

from sqlglot import exp

from .query_shape import selects_aggregation
from .semantic.binding import Bound
from .semantic.budget import format_bytes, groups_limit, shape_of, written_size
from .semantic.engine import EVERY_GROUP
from .semantic.findings import Reason
from .semantic.physical import Column, literal, quote
from .semantic.source import CheckFailedError, Session
from .semantic.syntax import columns_in, conditions_of

_COMPARISONS: Mapping[type[exp.Expr], str] = {
    exp.EQ: "=",
    exp.GTE: ">=",
    exp.LT: "<",
}


def budget_refusal(
    select: exp.Select,
    table: Mapping[str, Column],
    session: Session,
    broker_rows: int | None,
) -> Reason | None:
    """Tell why the groups or the memory of checked SQL don't fit, or return None.

    ``table`` has the columns by lower case name. ``broker_rows`` is the largest LIMIT
    that the broker keeps, which is needed for SQL that has groups. A probe that fails
    raises ``CheckFailedError``.
    """
    policy, name = session.bound.model.policy, session.bound.table.name
    shape = shape_of(select, table)
    keys = _group_keys(select)
    if select.args.get("distinct") and any(map(_aggregated, select.expressions)):
        return Reason(
            "INVALID_REQUEST",
            "Pinot doesn't take SELECT DISTINCT with an aggregate. Leave DISTINCT out "
            "before the columns.",
        )
    if any(map(_aggregated, keys)):
        return Reason("INVALID_REQUEST", "GROUP BY can't take an aggregate.")
    several = [
        column.name
        for key in keys
        for column in columns_in(key)
        if (found := table.get(column.name.lower())) and not found.single_value
    ]
    if shape.open or several:
        what = [*shape.open, *(f"GROUP BY {item}" for item in several)]
        return _over(
            session,
            "SKETCH_STATE_EXCEEDED",
            f"The memory of {', '.join(dict.fromkeys(what))} can't be bounded here.",
        )
    if not (keys or shape.counted):
        return None
    rules = _rules(select, table, session.bound)
    where = f"\nWHERE {' AND '.join(rules)}" if rules else ""
    groups = 1
    if keys:
        if broker_rows is None:
            raise ValueError("grouped SQL needs the row limit of the broker")
        most = min(policy.max_groups, broker_rows - 1)
        # The keys are printed for the probe only. The SQL of the caller stays as is.
        written = ", ".join(key.sql() for key in keys)
        # Only the rows are counted, so nothing gets an alias. One could have the
        # name of a column, and Pinot would then group by what it stands for.
        answer = session.run(
            f"SELECT {written}, COUNT(*)\nFROM {quote(name)}{where}\n"
            f"GROUP BY {written}\nORDER BY {written}\nLIMIT {most + 1}",
            [*EVERY_GROUP, f"numGroupsLimit={groups_limit(policy)}"],
        )
        too_many = answer.reason and answer.reason.code == "NUM_GROUPS_LIMIT_REACHED"
        if answer.reason and not too_many:
            raise CheckFailedError(answer.reason)
        if too_many or len(answer.rows) > most:
            return _over(
                session,
                "GROUP_BUDGET_EXCEEDED",
                "The SQL has too many groups. Use fewer GROUP BY columns or a shorter "
                "time range.",
                most,
                f"at least {most + 1}",
            )
        groups = max(1, len(answer.rows))
    if not shape.counted:
        return None
    columns = list({column.name: column for column in shape.counted}.values())
    size = written_size(shape, session.counts(columns, rules), groups)
    state = size.state(groups)
    if state <= policy.max_sketch_state_bytes:
        return None
    return _over(
        session,
        "SKETCH_STATE_EXCEEDED",
        "The exact distinct counts would need too much memory. Use a shorter time "
        "range or fewer groups.",
        format_bytes(policy.max_sketch_state_bytes),
        f"up to {format_bytes(state)}",
    )


def _over(
    session: Session,
    code: str,
    message: str,
    limit: int | str | None = None,
    requested: str | None = None,
) -> Reason:
    session.forecast = {"class": "D", "limit": code}
    return Reason(code, message, limit, requested)


def _aggregated(node: exp.Expr) -> bool:
    return selects_aggregation(exp.Select(expressions=[node.copy()]))


def _group_keys(select: exp.Select) -> list[exp.Expr]:
    """List what SQL groups by, with each alias or position followed to its item.

    A constant makes no groups.
    """
    items = [item.unalias() for item in select.expressions]
    group = select.args.get("group")
    if not group:
        if not select.args.get("distinct"):
            return []
        return [item for item in items if not _is_constant(item)]
    # Pinot matches aliases with their case, so CITY doesn't stand in for city.
    names = {item.alias: item.this for item in select.expressions if item.alias}
    keys = []
    for node in group.expressions:
        key = node.unnest()
        if isinstance(key, exp.Literal) and not key.is_string and key.name.isdigit():
            if 1 <= int(key.name) <= len(items):
                key = items[int(key.name) - 1]
        elif isinstance(key, exp.Column):
            key = names.get(key.name, key)
        keys.append(key)
    return [key for key in keys if not _is_constant(key)]


def _is_constant(node: exp.Expr) -> bool:
    literals = exp.Literal | exp.Boolean | exp.Null | exp.Neg
    return isinstance(node.unnest(), literals) and not columns_in(node)


def _rules(select: exp.Select, table: Mapping[str, Column], bound: Bound) -> list[str]:
    """Write the conditions of the probes, which all rows of the SQL pass."""
    time = bound.time.column.name.lower() if bound.time else None
    rules = list(bound.default_conditions)
    for item in conditions_of(select.args.get("where")):
        if isinstance(item, exp.In) and not item.args.get("query"):
            values = list(item.expressions)
        elif type(item) in _COMPARISONS:
            values = [item.expression]
        else:
            continue
        column = item.this
        if isinstance(item, exp.EQ) and isinstance(item.expression, exp.Column):
            column, values = item.expression, [column]
        if not isinstance(column, exp.Column):
            continue
        found = table.get(column.name.lower())
        # A range is only taken for the time, which is checked to be a plain one.
        if found is None or (
            isinstance(item, exp.GTE | exp.LT) and found.name.lower() != time
        ):
            continue
        written = [_written(value) for value in values]
        if not written or None in written:
            continue
        said = ", ".join(value for value in written if value is not None)
        sign = _COMPARISONS.get(type(item))
        rules.append(
            f"{quote(found.name)} {sign} {said}"
            if sign
            else f"{quote(found.name)} IN ({said})"
        )
    return rules


def _written(node: exp.Expr) -> str | None:
    """Write a literal as it was, or return None if that isn't certain to work."""
    if isinstance(node, exp.Boolean):
        return "true" if node.this else "false"
    sign = ""
    if isinstance(node, exp.Neg):
        node, sign = node.this, "-"
    if not isinstance(node, exp.Literal):
        return None
    if not node.is_string:
        return sign + node.name
    # Pinot reads quotes in a literal its own way, so leave such a condition out.
    return None if sign or "'" in node.name else literal(node.name, "STRING")
