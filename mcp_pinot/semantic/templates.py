"""SQL that a model's owner wrote, with slots that only the server fills in.

The text is checked once, when the model loads. After that, only its slots change, and
each slot takes literals that the server wrote.
"""

from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from itertools import chain, product
from math import isfinite, nan
import re

from sqlglot import exp

from ..query_shape import needs_multi_stage
from ..sql_text import _tokens, _words, bound_rows, read_statement
from .physical import Value
from .syntax import (
    GIVEN,
    RANGES,
    function_name,
    group_conditions,
    literal_value,
    plain,
    replaced,
    row_conditions,
    takes_values,
)

TIME_RANGE, DEFAULT_FILTERS, LIMIT = "time_range", "default_filters", "limit"
RESERVED = (TIME_RANGE, DEFAULT_FILTERS, LIMIT)

_SLOT = re.compile(r"\{\{\s*([A-Za-z_][A-Za-z0-9_]*)\s*\}\}")
# The LIMIT has to be a number for the check. No one writes this one by chance.
_LIMIT_NUMBER = "918273645"
_NOT_ONE_TABLE = {"lookup", "insubquery", "inpartitionedsubquery"}
_SIGNS: Mapping[type[exp.Expr], str] = {
    exp.Add: "+",
    exp.Sub: "-",
    exp.Mul: "*",
    exp.Div: "/",
}
# Pinot has no NULL here, so each of these is 0 if its first argument is.
_ZERO_OF_ZERO = {"ABS", "COALESCE", "NULLIF", "ROUND"}
_STAND_IN = re.compile(rf"\bSLOT__([A-Za-z0-9_]+?)__END\b|\b{_LIMIT_NUMBER}\b")


@dataclass(frozen=True, slots=True)
class Template:
    """Checked SQL.

    ``columns`` are the names of its output columns. ``sources`` are all columns of the
    table that it reads, and ``lists`` the parameters that take several values.
    """

    text: str
    select: exp.Select
    columns: Sequence[str]
    sources: frozenset[str]
    lists: frozenset[str]

    def render(self, slots: Mapping[str, str], extra: Sequence[str] = ()) -> str:
        """Put the literals in, in one pass, so that no literal is read as a slot."""

        def written(match: re.Match[str]) -> str:
            text = slots[match[1] or LIMIT]
            # In 5000-{{x}}, a negative number would start a comment.
            return f" {text}" if text.startswith("-") else text

        text = self.text
        if extra:
            # Preserve the owner's SQL, including dialect-specific functions, and
            # append columns so that positional GROUP BY and ORDER BY still work.
            end = next(
                end for word, end, depth in _words(text) if word == "FROM" and not depth
            )
            at = end - len("FROM")
            text = f"{text[:at].rstrip()}, {', '.join(extra)} {text[at:]}"
        return _STAND_IN.sub(written, text)

    def aggregate_sql(self, call: exp.Anonymous) -> tuple[str, str]:
        """Copy an aggregate and its FILTER verbatim, including any parameter slots."""
        # Only single-table SQL without subqueries is accepted. The first pair
        # of parentheses encloses the arguments, the second the FILTER.
        text = self.text[call.meta["start"] :]
        depth, after = 0, 0
        for token in _tokens(text):
            depth += (token[0] == "(") - (token[0] == ")")
            if token[0] != ")" or depth:
                continue
            if after:
                return text[:after], " " + text[after : token.end()].strip()
            after = token.end()
            if not isinstance(call.parent, exp.Filter):
                return text[:after], ""
        raise ValueError("Cannot read an aggregate")

    def total_sql(self, node: exp.Expr) -> str:
        """Write what is 0 if this is, or nothing for what is not made of aggregates."""
        node = node.unnest()
        if isinstance(node, exp.Literal):
            return "" if node.is_string else node.name
        if isinstance(node, exp.Cast):
            return self.total_sql(node.this)
        if isinstance(node, exp.Anonymous) and function_name(node) in _ZERO_OF_ZERO:
            return self.total_sql(node.expressions[0])
        if sign := _SIGNS.get(type(node)):
            sides = self.total_sql(node.this), self.total_sql(node.expression)
            return f"({f' {sign} '.join(sides)})" if all(sides) else ""
        call = node.this if isinstance(node, exp.Filter) else node
        if isinstance(call, exp.Anonymous) and takes_values(call):
            return "".join(self.aggregate_sql(call))
        return ""

    def filled(self, values: Mapping[str, Value]) -> exp.Select:
        """Copy the SELECT for a check that reads a value in some of the slots."""
        select = self.select.copy()
        for column in select.find_all(exp.Column):
            column.meta[GIVEN] = plain(values.get(slot_of(column) or ""))
        return select

    def partners(self, parameter: str) -> set[str]:
        """List the columns that a parameter is compared with, and "" for other uses."""
        return set(map(_partner, self._places(parameter)))

    def near(self) -> Mapping[str, set[str | None]]:
        """List for each column the slots in the same condition or output.

        A condition without a column holds for all rows or none, so it is near each one.
        """
        select = self.select
        parts = [*select.expressions, *row_conditions(select)]
        parts += [*group_conditions(select), *map(select.args.get, ("group", "order"))]
        found: dict[str, set[str | None]] = {
            name.lower(): set() for name in self.sources
        }
        for part in filter(None, parts):
            columns = list(part.find_all(exp.Column))
            names = found.keys() & {column.name.lower() for column in columns}
            for name in names or found:
                found[name].update(map(slot_of, columns))
        return found

    def is_end(self, parameter: str) -> bool:
        """Tell whether a parameter is only the end of a range, such as in x < {{x}}."""
        return all(
            isinstance(column.find_ancestor(exp.Predicate), RANGES)
            for column in self._places(parameter)
        )

    def turns(self, parameter: str, defaults: Mapping[str, Value | None]) -> set[float]:
        """List where a comparison with a parameter turns around, as 2 in {{x}} <> 2.

        A column counts with its default there, and each other parameter as 1. The sides
        of a comparison are lines, so two points tell where they meet.
        """
        gaps: list[list[float]] = []
        for point in (0, 1):
            select = self.select.copy()
            for column in select.find_all(exp.Column):
                slot = slot_of(column)
                given = defaults.get(column.name.lower()) if slot is None else 1
                column.meta[GIVEN] = plain(point if slot == parameter else given)
            tests = select.find_all(exp.Predicate, exp.Case)
            gaps.append([gap for test in tests for gap in _gaps(test)])
        pairs = zip(*gaps, strict=True)
        found = [one / (one - other) for one, other in pairs if one != other]
        # With decimals, a 4 can come out as 4.000000000000001.
        return {round(turn, 9) for turn in found if isfinite(turn)}

    def _places(self, parameter: str) -> list[exp.Column]:
        columns = self.select.find_all(exp.Column)
        return [column for column in columns if slot_of(column) == parameter]


def prepare(
    sql: str, table: str, parameters: Iterable[str], required: Iterable[str]
) -> Template:
    """Check the SQL of a verified query for one table.

    ``required`` are the reserved slots that this dataset needs. The others are refused.
    """
    known = {*parameters, *required}
    found = _SLOT.findall(sql)
    if unknown := sorted(set(found) - known):
        raise ValueError(
            f"{_slots(unknown)} is not a parameter or a slot of this dataset"
        )
    if missing := sorted(known - set(found)):
        raise ValueError(f"{_slots(missing)} is missing from the SQL")
    if (
        "SLOT__" in sql
        or _LIMIT_NUMBER in sql
        or "{{{" in sql
        or "{{" in _SLOT.sub("", sql)
    ):
        raise ValueError("write slots as {{name}}")
    filled = _SLOT.sub(
        lambda match: _LIMIT_NUMBER if match[1] == LIMIT else f"SLOT__{match[1]}__END",
        sql,
    )
    statement, select = _read(filled)
    columns = [
        node for node in select.find_all(exp.Column) if _STAND_IN.fullmatch(node.name)
    ]
    # A slot in quotes, in a comment or as a name isn't a column of its own.
    if len(columns) != len([name for name in found if name != LIMIT]) or any(
        column.table or column.this.quoted for column in columns
    ):
        raise ValueError("put slots where a value or a condition goes, without quotes")
    if any(column.arg_key == "field" for column in columns):
        raise ValueError("put slots after IN in parentheses, such as IN ({{name}})")
    if found.count(LIMIT) != 1 or _limit(select) != _LIMIT_NUMBER:
        raise ValueError(_END)
    _check_shape(select, table)
    lists: dict[str, bool] = {}
    for column in columns:
        name = _STAND_IN.fullmatch(column.name)[1]  # type: ignore[index]
        if name in RESERVED:
            if not _is_top_level_condition(column, select):
                raise ValueError(
                    f"{_slots([name])} goes in WHERE, joined to the rest with AND"
                )
        else:
            in_list = isinstance(column.parent, exp.In) and column.arg_key != "this"
            lists[name] = lists.get(name, True) and in_list
    return Template(
        text=statement,
        select=select,
        columns=[item.alias_or_name for item in select.expressions],
        sources=_sources(select),
        lists=frozenset(name for name, several in lists.items() if several),
    )


def slot_of(column: exp.Column) -> str | None:
    """Return the name of the slot that a name in checked SQL stands for, if any."""
    found = _STAND_IN.fullmatch(column.name)
    return found[1] if found else None


def with_slots(text: str) -> str:
    """Write the slots in a text about checked SQL as its owner did."""
    return _STAND_IN.sub(lambda match: f"{{{{{match[1] or LIMIT}}}}}", text)


_END = "end the SQL with LIMIT {{limit}}, and use that slot once"


def _read(sql: str) -> tuple[str, exp.Select]:
    """Read one SELECT that ends with the LIMIT of the server."""
    try:
        statement = read_statement(sql)
        bounded = bound_rows(statement, int(_LIMIT_NUMBER))
    except ValueError as error:
        # These errors speak to the callers of another tool. Some quote the SQL.
        said = with_slots(str(error))
        if said.startswith("Only a single"):
            raise ValueError("write a single statement") from None
        if said.startswith("Pinot OPTION"):
            raise ValueError("leave out OPTION(...); the server sets those") from None
        if said.startswith("LIMIT"):
            raise ValueError(_END) from None
        _, prohibited, rest = said.partition("found prohibited keyword ")
        if prohibited:
            raise ValueError(f"the SQL can't use the keyword {rest}") from None
        _, stopped, rest = said.partition("The check stopped after: ")
        if stopped:
            place = rest.partition(". It")[0]
            raise ValueError(f"the SQL can't be read after: {place}") from None
        if "cannot read the SQL" in said:
            reason = said.replace("read-query cannot read", "can't read")
            raise ValueError(reason[0].lower() + reason[1:]) from None
        raise ValueError("write one SELECT from the table, without UNION") from None
    if bounded.sql != statement:
        raise ValueError(_END)
    return statement, bounded.select


def _check_shape(select: exp.Select, table: str) -> None:
    if (
        needs_multi_stage(select)
        or any(query is not select for query in select.find_all(exp.Query, exp.With))
        or any(
            call.name.replace("_", "").lower() in _NOT_ONE_TABLE
            for call in select.find_all(exp.Anonymous)
        )
    ):
        raise ValueError("use one table, without joins, subqueries or window functions")
    tables = {
        ".".join(part.name for part in source.parts)
        for source in select.find_all(exp.Table)
    }
    if tables != {table}:
        raise ValueError(
            f"read only the table {table}, not {', '.join(sorted(tables))}"
        )
    if _is_special(select):
        raise ValueError(
            "use a plain GROUP BY and a plain DISTINCT, without TABLESAMPLE"
        )
    if select.args.get("offset"):
        raise ValueError("OFFSET is not supported")
    if not select.expressions or any(
        isinstance(item, exp.Star)
        or not (isinstance(item, exp.Column) or item.alias)
        or (isinstance(item, exp.Column) and isinstance(item.this, exp.Star))
        for item in select.expressions
    ):
        raise ValueError('name every output column: SELECT ... AS "name", never *')
    if len(set(select.named_selects)) != len(select.named_selects):
        raise ValueError("give every output column a name of its own")
    if (select.args.get("group") or select.args.get("distinct")) and not (
        select.args.get("order")
    ):
        raise ValueError("add an ORDER BY; without one, LIMIT keeps any of the groups")


def _sources(select: exp.Select) -> frozenset[str]:
    """List the columns of the table that a SELECT reads.

    After the select list, a name is the output column with that name, if there is one.
    """
    listed = {
        id(column)
        for item in select.expressions
        for column in item.find_all(exp.Column)
    }
    aliases = {item.alias for item in select.expressions if isinstance(item, exp.Alias)}
    return frozenset(
        column.name
        for column in select.find_all(exp.Column)
        if not _STAND_IN.fullmatch(column.name)
        and (id(column) in listed or column.name not in aliases)
    )


def _is_special(select: exp.Select) -> bool:
    """Tell whether a SELECT has a form that only Pinot's other engine knows."""
    group, distinct = select.args.get("group"), select.args.get("distinct")
    return (
        select.find(exp.Rollup, exp.Cube, exp.GroupingSets, exp.TableSample) is not None
        or bool(group and group.args.get("all"))
        or bool(distinct and distinct.args.get("on"))
    )


def _partner(slot: exp.Column) -> str:
    """Return the one column that a slot is compared with, or else nothing."""
    node = slot.parent
    while isinstance(node, exp.Paren):
        node = node.parent
    if not isinstance(node, exp.Predicate):
        return ""
    sides = [side.unnest() for side in node.iter_expressions()]
    names = {side.name for side in sides if isinstance(side, exp.Column)}
    others = [name for name in names if not _STAND_IN.fullmatch(name)]
    return others[0] if len(others) == 1 else ""


def _gaps(test: exp.Expr) -> Iterator[float]:
    """Tell how far the first side of a comparison or a CASE is from each other one."""
    sides = list(test.iter_expressions())
    if isinstance(test, exp.Case):
        sides = [test.this or exp.Null(), *(branch.this for branch in test.args["ifs"])]
    first, *others = [
        [literal_value(part) for part in replaced(side) if part] for side in sides
    ]
    for one, other in product(first, chain(*others)):
        if isinstance(one, float) and isinstance(other, float):
            yield one - other
        else:
            yield nan


def _is_top_level_condition(column: exp.Column, select: exp.Select) -> bool:
    node: exp.Expr | None = column.parent
    while isinstance(node, exp.And | exp.Paren):
        node = node.parent
    return isinstance(node, exp.Where) and node.parent is select


def _limit(select: exp.Select) -> str:
    limit = select.args.get("limit")
    return limit.expression.name if isinstance(limit, exp.Limit) else ""


def _slots(names: Iterable[str]) -> str:
    return ", ".join(f"{{{{{name}}}}}" for name in names)
