"""SQL that a model's owner wrote, with slots that only the server fills in.

The text is checked once, when the model loads. After that, only its slots change, and
each slot takes literals that the server wrote.
"""

from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from itertools import chain, pairwise, product
from math import copysign, inf, isfinite, nan, nextafter, sqrt
import re

from sqlglot import exp

from ..query_shape import _AGGREGATION, _aggregates, needs_multi_stage
from ..sql_text import _tokens, _words, bound_rows, read_statement
from .physical import Value
from .syntax import (
    GIVEN,
    RANGES,
    columns_in,
    function_name,
    group_conditions,
    is_call,
    literal_value,
    plain,
    replaced,
    row_conditions,
)

TIME_RANGE, DEFAULT_FILTERS, LIMIT = "time_range", "default_filters", "limit"
RESERVED = (TIME_RANGE, DEFAULT_FILTERS, LIMIT)

_SLOT = re.compile(r"\{\{\s*([A-Za-z_][A-Za-z0-9_]*)\s*\}\}")
# The LIMIT has to be a number for the check. No one writes this one by chance.
_LIMIT_NUMBER = "918273645"
_NOT_ONE_TABLE = {"lookup", "insubquery", "inpartitionedsubquery"}
_CASE_WORDS = {"CASE", "WHEN", "THEN", "ELSE", "END"}
_CLAUSES = {"WHERE", "GROUP", "HAVING", "ORDER", "LIMIT"}
_WITH_NOT = re.compile(r"\s*(IN|NULL|TRUE|FALSE|DISTINCT)\b", re.IGNORECASE)
_SIGNS: Mapping[type[exp.Expr], str] = {
    exp.Add: "+",
    exp.Sub: "-",
    exp.Mul: "*",
    exp.Div: "/",
}
# What can be around a name in HAVING or ORDER BY that isn't a part of an expression.
_KEEPS_DIRECT = (exp.Paren, exp.Ordered, exp.Predicate, exp.Connector, exp.Not)
_STAND_IN = re.compile(rf"\bSLOT__([A-Za-z0-9_]+?)__END\b|\b{_LIMIT_NUMBER}\b")


@dataclass(frozen=True, slots=True)
class Partner:
    """The column compared with a slot and whether the SQL negates the slot."""

    column: str
    negated: bool = False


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

    def render(
        self,
        slots: Mapping[str, str],
        extra: Sequence[str] = (),
        *,
        before_having: bool = False,
        comparisons: Mapping[tuple[str, Partner], str] | None = None,
    ) -> str:
        """Put the literals in, in one pass, so that no literal is read as a slot."""

        def written(match: re.Match[str]) -> str:
            text = overrides.get(match.start(), slots[match[1] or LIMIT])
            # In 5000-{{x}}, a negative number would start a comment.
            return f" {text}" if text.startswith("-") else text

        text = self.text
        if before_having:
            # Keep positional GROUP BY and the original Pinot expressions. The
            # probe needs only the number of groups, so it can drop ORDER BY too.
            end = next(
                end
                for word, end, depth in _words(text)
                if word == "HAVING" and not depth
            )
            text = f"{text[: end - len('HAVING')]}LIMIT {_LIMIT_NUMBER}"
        if extra:
            # Preserve the owner's SQL, including dialect-specific functions, and
            # append columns so that positional GROUP BY and ORDER BY still work.
            end = next(
                end for word, end, depth in _words(text) if word == "FROM" and not depth
            )
            at = end - len("FROM")
            text = f"{text[:at].rstrip()}, {', '.join(extra)} {text[at:]}"
        overrides: dict[int, str] = {}
        if comparisons:
            # A repeated slot can need different literals. Evidence copied into
            # the SELECT list can contain more occurrences and shift positions.
            select = _read(text)[1] if extra else self.select
            for column in select.find_all(exp.Column):
                name = slot_of(column)
                if name is None:
                    continue
                key = (name, _partner(column))
                if key in comparisons:
                    overrides[column.this.meta["start"]] = comparisons[key]
        return _STAND_IN.sub(written, text)

    def call_sql(self, call: exp.Anonymous) -> tuple[str, str]:
        """Copy a call and its FILTER verbatim, including any parameter slots."""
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
        raise ValueError("Cannot read a function call")

    def total_sql(self, node: exp.Expr) -> str:
        """Copy what the SQL divides by, or nothing if it can't be copied.

        A function stays as it is, because it can make 0 of another number, and another
        number of 0.
        """
        node = node.unnest()
        if isinstance(node, exp.Column):
            # A slot looks like one, and gets the same value here.
            return node.name if slot_of(node) else ""
        if isinstance(node, exp.Literal):
            return "" if node.is_string else node.name
        call = node.this if isinstance(node, exp.Filter) else node
        if isinstance(call, exp.Anonymous):
            # This can make NULL of a number, but no other number.
            is_same = is_call(call, "NULLIF") and call.expressions
            same = self.total_sql(call.expressions[0]) if is_same else ""
            return same or "".join(self.call_sql(call))
        if sign := _SIGNS.get(type(node)):
            sides = self.total_sql(node.this), self.total_sql(node.expression)
            return f"({f' {sign} '.join(sides)})" if all(sides) else ""
        if isinstance(node, exp.Neg):
            value = self.total_sql(node.this)
            # Two minus signs in a row would start a comment.
            minus = "- " if value.startswith("-") else "-"
            return value and minus + value
        if isinstance(node, exp.Cast):
            value, to = self.total_sql(node.this), node.to.sql()
            is_rounded = value and to in {"INT", "BIGINT"}
            return f"CAST({value} AS {to})" if is_rounded else value
        return ""

    def when_selected(self, call: exp.Anonymous, child: exp.Expr, proof: str) -> str:
        """Require a proof only when the fallback function picks its argument.

        With null handling off even an empty MAX returns a non-null marker. An
        explicit NULL, NULLIF or CASE can still select a later argument.
        """
        if is_call(call, "IFNOTFINITE"):
            if child.index == 1:
                first = self.argument_sql(call, 0)
                return f"CASE WHEN ISFINITE({first}) = 0 THEN {proof} ELSE 1 END"
            return proof
        conditions = []
        for index, arg in enumerate(call.expressions):
            if isinstance(arg.unnest(), exp.Null):
                if arg is child:
                    return ""
                continue
            nullable = arg.find(exp.Null, exp.Case) or any(
                is_call(part, "NULLIF") for part in arg.find_all(exp.Anonymous)
            )
            if nullable and index < len(call.expressions) - 1:
                text = self.argument_sql(call, index)
                test = "IS NOT NULL" if arg is child else "IS NULL"
                conditions.append(f"({text}) {test}")
            if arg is child:
                break
            if not nullable:
                return ""
        if not conditions:
            return proof
        return f"CASE WHEN {' AND '.join(conditions)} THEN {proof} ELSE 1 END"

    def distinct_value(self, item: exp.Expr) -> str:
        """Copy a DISTINCT expression verbatim, up to its output alias."""
        text = self.text[: item.args["alias"].meta["start"]]
        start = depth = 0
        for token in _tokens(text):
            word = token[0].upper()
            if not depth and word in ("DISTINCT", ","):
                start = token.end()
            depth += (word in ("(", "[")) - (word in (")", "]"))
        return re.sub(r"(?i)\bAS\s*$", "", text[start:]).strip()

    def choice_sql(self, case: exp.Case, places: Sequence[int]) -> str:
        """Copy a CASE that gives 1 for any of these results, and 0 for others."""
        level = 0
        while outer := case.find_ancestor(exp.Case):
            case, level = outer, level + 1
        opened: list[list[tuple[int, str, int]]] = []
        for word, end, _ in _words(self.text):
            if word == "CASE":
                opened.append([])
            if opened and word in _CASE_WORDS:
                opened[-1].append((end - len(word), word, end))
            if opened and word == "END":
                found = opened.pop()
                if len(opened) == level and found[0][0] < places[0] < end:
                    break
        else:
            raise ValueError("Cannot read a CASE")
        copied = [self.text[found[0][0] : found[0][2]]]
        for (_, word, after), (until, _, end) in pairwise(found):
            text = self.text[after:until]
            if word in ("THEN", "ELSE"):
                selected = any(after <= place < until for place in places)
                text = f" {int(selected)} "
            copied += [text, self.text[until:end]]
        return "".join(copied)

    def argument_sql(self, call: exp.Anonymous, index: int) -> str:
        """Keep the owner's literal types, casts and parameter slots verbatim."""
        text, _ = self.call_sql(call)
        args = text.partition("(")[2]
        depth = start = 0
        for token in _tokens(args):
            word = token[0]
            if not depth and word in (",", ")"):
                if not index:
                    return args[start : token.start()].strip()
                index -= 1
                start = token.end()
            depth += (word in ("(", "[")) - (word in (")", "]"))
        raise ValueError("Cannot read a function argument")

    def has_not(self) -> bool:
        """Tell whether WHERE has a NOT that Pinot applies to a condition.

        In x NOT IN (1, 2) and x IS NOT NULL, it is a part of the comparison.
        """
        is_where = False
        for word, end, depth in _words(self.text):
            if not depth and word in _CLAUSES:
                is_where = word == "WHERE"
            if is_where and word == "NOT" and not _WITH_NOT.match(self.text, end):
                return True
        return False

    def filled(self, values: Mapping[str, Value]) -> exp.Select:
        """Copy the SELECT for a check that reads a value in some of the slots."""
        select = self.select.copy()
        for column in select.find_all(exp.Column):
            column.meta[GIVEN] = plain(values.get(slot_of(column) or ""))
        return select

    def partners(self, parameter: str) -> set[Partner]:
        """List the comparisons of a parameter, with an empty name for other uses."""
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

    def turns(
        self,
        parameter: str,
        defaults: Mapping[str, Value | None],
        limits: Mapping[str, tuple[float, float]],
    ) -> set[float]:
        """List where a comparison with a parameter turns around, as 2 in {{x}} <> 2.

        A column counts with its default. Try the other parameters as 1 and at
        their two limits, even inside arithmetic, as in {{x}} > {{y}} + 1.
        """
        tests: dict[int, exp.Expr] = {}
        for place in self._places(parameter):
            if test := place.find_ancestor(exp.Predicate, exp.Case):
                tests[id(test)] = test
        turns: set[float] = set()
        for comparison in tests.values():
            turns.update(
                _crossings(comparison.copy(), parameter, defaults, limits or {})
            )
        return turns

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

    After the select list, a name can stand for the output column with that name. If
    that isn't sure, it counts as a column of the table, so that the lock has it.
    """
    listed = {id(column) for item in select.expressions for column in columns_in(item)}
    outputs = {
        item.alias: item.this
        for item in select.expressions
        if isinstance(item, exp.Alias)
    }
    return frozenset(
        column.name
        for column in columns_in(select)
        if not _STAND_IN.fullmatch(column.name)
        and (
            id(column) in listed
            or column.table
            or column.name not in outputs
            or _may_read_table(column, _aggregates([outputs[column.name]]))
        )
    )


def _may_read_table(column: exp.Column, is_total: bool) -> bool:
    """Tell whether a name after the select list can be a column despite an output.

    ``is_total`` says that the output with that name is computed from many rows. No
    aggregate or GROUP BY can use such an output, and outside of them, a column that
    isn't grouped can't be read.
    """
    is_direct = True
    node = column.parent
    while node and not isinstance(node, exp.Group | exp.Having | exp.Order):
        # A WHERE, also that of a FILTER, chooses rows before there is any output.
        if isinstance(node, exp.Where) or (
            isinstance(node, exp.Anonymous) and _AGGREGATION.match(function_name(node))
        ):
            return True
        is_direct &= isinstance(node, _KEEPS_DIRECT)
        node = node.parent
    if is_total:
        return isinstance(node, exp.Group)
    return not is_direct


def _is_special(select: exp.Select) -> bool:
    """Tell whether a SELECT has a form that only Pinot's other engine knows."""
    group, distinct = select.args.get("group"), select.args.get("distinct")
    return (
        select.find(exp.Rollup, exp.Cube, exp.GroupingSets, exp.TableSample) is not None
        or bool(group and group.args.get("all"))
        or bool(distinct and distinct.args.get("on"))
    )


def _partner(slot: exp.Column) -> Partner:
    """Return the one column that a slot is compared with, or else nothing."""
    node = slot.parent
    negated = False
    while isinstance(node, exp.Paren | exp.Neg):
        negated |= isinstance(node, exp.Neg)
        node = node.parent
    if not isinstance(node, exp.Predicate):
        return Partner("")
    sides = [side.unnest() for side in node.iter_expressions()]
    names = {side.name for side in sides if isinstance(side, exp.Column)}
    others = [name for name in names if not _STAND_IN.fullmatch(name)]
    return Partner(others[0].lower(), negated) if len(others) == 1 else Partner("")


def _sides(test: exp.Expr) -> list[exp.Expr]:
    if isinstance(test, exp.Case):
        return [test.this or exp.Null(), *(branch.this for branch in test.args["ifs"])]
    return list(test.iter_expressions())


def _crossings(
    test: exp.Expr,
    parameter: str,
    defaults: Mapping[str, Value | None],
    limits: Mapping[str, tuple[float, float]],
) -> Iterator[float]:
    """Find where the sides of a comparison meet, using a copy of the comparison."""
    places: list[exp.Column] = []
    others: list[tuple[exp.Column, tuple[float, float]]] = []
    for column in test.find_all(exp.Column):
        slot = slot_of(column)
        if slot == parameter:
            places.append(column)
        elif slot is None:
            column.meta[GIVEN] = plain(defaults.get(column.name.lower()))
        elif slot in limits:
            others.append((column, limits[slot]))
        else:
            column.meta[GIVEN] = 1.0

    def gaps(point: float) -> list[float]:
        for place in places:
            place.meta[GIVEN] = point
        return list(_gaps(test))

    sides = _sides(test)
    direct = len(places) == 1 and any(side.unnest() is places[0] for side in sides)
    # Move all other slots together to avoid trying every combination.
    for end in (None, 0, 1) if others else (None,):
        for column, bounds in others:
            column.meta[GIVEN] = 1.0 if end is None else plain(bounds[end])
        # Keep the exact comparison values too. Rounding can lose digits, and
        # for a large literal the two gaps can even be identical.
        for place in places:
            place.meta[GIVEN] = None
        for side in sides:
            for part in replaced(side):
                value = literal_value(part) if part else None
                if isinstance(value, float) and isfinite(value):
                    yield value
        # A direct comparison already gave its exact crossing. Adding a rounded
        # copy can push a group of parameters over the sampling limit.
        if direct:
            continue
        if len(places) == 1:
            # With decimals, a 4 can come out as 4.000000000000001.
            for zero, one in zip(gaps(0.0), gaps(1.0), strict=True):
                if zero != one and isfinite(turn := zero / (zero - one)):
                    yield turn
                    yield round(turn, 9)
            continue

        # A slot can occur on both sides of a multiplication. A third
        # evaluation distinguishes x * x from x, even for negative x.
        for left, zero, right in zip(gaps(-1.0), gaps(0.0), gaps(1.0), strict=True):
            for turn in _roots((left + right) / 2 - zero, (right - left) / 2, zero):
                if isfinite(turn):
                    yield turn
                    yield round(turn, 9)
        if len(places) > 2:
            # Higher powers need not follow the fitted curve. Keep samples
            # immediately on both sides of nonzero constants, as before.
            for part in test.find_all(exp.Literal):
                value = literal_value(part)
                if isinstance(value, float) and value:
                    for point in (value, -value):
                        yield point
                        for direction in (-inf, inf):
                            if isfinite(near := nextafter(point, direction)):
                                yield near


def _roots(a: float, b: float, c: float) -> Iterator[float]:
    """Find where a quadratic or linear gap a*x*x + b*x + c is zero."""
    if not a:
        if b:
            yield -c / b
        return
    discriminant = b * b - 4 * a * c
    if discriminant >= 0:
        # Avoid subtracting nearly equal values for the smaller root.
        q = -0.5 * (b + copysign(sqrt(discriminant), b))
        yield q / a
        if q:
            yield c / q


def _gaps(test: exp.Expr) -> Iterator[float]:
    """Tell how far the first side of a comparison or a CASE is from each other one."""
    first, *others = [
        [literal_value(part) for part in replaced(side) if part]
        for side in _sides(test)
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
