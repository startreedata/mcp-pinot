"""Find what the aggregates of hand-written SQL take for a value although it is none."""

from collections.abc import Collection, Iterable, Iterator, Sequence
from collections.abc import Set as AnySet
from dataclasses import dataclass
import re

from sqlglot import exp

from .looks import Look
from .physical import Column, Value
from .syntax import (
    CALENDAR,
    KEEPS_LEAST,
    QUERIES,
    Judged,
    View,
    Words,
    about_coalesce,
    by_name,
    calls,
    columns_in,
    conditions_of,
    function_name,
    handles_nonfinite,
    is_call,
    is_least,
    judge,
    judge_query,
    literal_value,
    made_by,
    one_of,
    plain,
    replaced,
    row_conditions,
    rules_out_marker,
    table_view,
    takes_values,
    value_like,
)

# These show single values. A default is seen as what it is there, but a 0 isn't.
_SHOWS_VALUES = re.compile(r"ANYVALUE|ARRAYAGG|LISTAGG")
_COUNTS = re.compile(r"COUNT|DISTINCTCOUNT|SEGMENTPARTITIONED")
_SUMS = re.compile(r"(DISTINCT)?SUM")
# A default that is less than any value is never the largest one, nor in a histogram.
_IGNORES_LEAST = re.compile(r"EXPRMAX|HISTOGRAM|MAX")
# The types to which a CAST changes the least value of a column, by its type.
_LOST_IN = {
    "INT": {"FLOAT", "BOOLEAN"},
    "LONG": {"INT", "FLOAT", "BOOLEAN"},
    "FLOAT": {"INT", "BIGINT", "TIMESTAMP", "BOOLEAN"},
    "DOUBLE": {"INT", "BIGINT", "TIMESTAMP", "BOOLEAN"},
}
_DIFFERENCES = {"DATEDIFF", "TIMESTAMPDIFF"}
# Next to a number as large as this, what other columns have makes no difference. The
# default of an INT is still that large if 86400 divides it.
_FAR = 10_000
# With one of these functions around it, a stored default still looks like a value.
# Nobody knows here what others make of it.
_LOOKS_LIKE_A_VALUE = {
    *CALENDAR,
    *_DIFFERENCES,
    *("ABS", "CEIL", "CEILING", "DIV", "DIVIDE", "EXP", "FLOOR", "GREATEST"),
    *("INTDIV", "LEAST", "MOD", "POW", "POWER", "ROUND", "ROUNDDECIMAL", "SIGN"),
    *("SQRT", "TRUNCATE"),
    *("CONCAT", "LENGTH", "LOWER", "LTRIM", "REPLACE", "REVERSE", "RTRIM"),
    *("SUBSTR", "SUBSTRING", "UPPER"),
    *("DATETIMECONVERT", "DATETRUNC", "TODATETIME"),
}
# Which arguments of an aggregate are values, if it isn't only the first one.
_VALUES = {
    "COVARPOP": slice(2),
    "COVARSAMP": slice(2),
    "EXPRMAX": slice(1, None),
    "EXPRMIN": slice(1, None),
    "FIRSTWITHTIME": slice(2),
    "LASTWITHTIME": slice(2),
}


def counted_defaults(
    select: exp.Select, defaults: Iterable[tuple[Column, str]]
) -> list[str]:
    """Find where a query of one table takes the default of a column for a value.

    ``defaults`` are the columns of the table, each with the condition that leaves out
    the rows without a value, or nothing if there is none.
    """
    view = table_view(select, by_name(defaults))
    look = Look(select, view, row_conditions(select), None, is_last=True)
    judged = judge_query(select, look.conditions, view)
    return [
        *computed_defaults(look, judged.gone),
        *judged.admitted.values(),
        *judged.lost.values(),
        *_shown_defaults(select, view, judged.gone),
    ]


def computed_defaults(look: Look, gone: AnySet[str]) -> Iterator[str]:
    """Find what takes a default for a value: aggregates, FILTER, CASE and COALESCE.

    ``gone`` are the columns for which no row without a value gets there.
    """
    select, view = look.select, look.view
    named = [
        # A CASE or a COALESCE can count the rows that another number has to leave out.
        set() if _has_choice(call) else set(map(view.column, columns_in(call)))
        for call in calls(select)
    ]
    waiting: list[tuple[exp.Expr, AnySet[str]]] = [(select, gone)]
    while waiting:
        node, held = waiting.pop()
        parts = list(node.iter_expressions(reverse=True))
        guarded: list[tuple[exp.Expr, Judged]] = []
        if isinstance(node, exp.Filter):
            judged = judge(conditions_of(node.expression), view, held)
            guarded, parts = [(node.this, judged)], [node.expression]
        elif isinstance(node, exp.Case):
            guarded = list(_branches(node, view, held))
            parts = [node.this, *(branch.this for branch in node.args["ifs"])]
        elif isinstance(node, exp.Anonymous):
            yield from _Aggregate(node, look, named).mistakes(held)
            yield from _shown_coalesce(node, view, held)
        elif isinstance(node, QUERIES) and node is not select:
            continue
        for part, judged in guarded:
            yield from [*judged.admitted.values(), *judged.lost.values()]
            waiting.append((part, judged.gone))
        waiting += [(part, held) for part in parts if part is not None]
    if not view.is_multi_stage:
        yield from _unheeded_filters(select)


def _when(operand: exp.Expr | None, when: exp.Expr) -> exp.Expr | None:
    """Read a simple CASE on a column as a series of equality tests."""
    if operand is None:
        return when
    # Anything longer than a column would be copied too often.
    if isinstance(operand.unnest(), exp.Column):
        return exp.EQ(this=operand.copy(), expression=when.copy())
    return None


def _branches(
    node: exp.Expr, view: View, gone: AnySet[str]
) -> Iterator[tuple[exp.Expr, Judged]]:
    """List what a CASE or a NULLIF can give, each with its conditions judged.

    ``gone`` are the columns for which no row without a value gets there. A later WHEN
    is only for the rows that the ones before it don't take.
    """
    operand: exp.Expr | None
    if isinstance(node, exp.Case):
        operand, rest = node.this, node.args.get("default")
        cases = [(branch.this, branch.args["true"]) for branch in node.args["ifs"]]
    elif is_call(node, "NULLIF") and len(node.expressions) == 2:
        operand = rest = node.expressions[0]
        cases = [(node.expressions[1], exp.Null())]
    else:
        return
    for when, value in cases:
        conditions = conditions_of(_when(operand, when))
        judged = judge(conditions, view, gone)
        yield value, judged
        gone = gone | judged.kept
    yield rest or exp.Null(), judge([], view, gone)


def _has_choice(call: exp.Expr) -> bool:
    return any(
        isinstance(node, exp.Case) or is_call(node, "COALESCE") for node in call.walk()
    )


def _unheeded_filters(select: exp.Select) -> Iterator[str]:
    """Find a FILTER that the single-stage engine leaves out without a word.

    It applies none in HAVING or ORDER BY, unless there is one among the outputs.
    """
    clauses = [select.args.get("having"), select.args.get("order")]
    if any(clause and clause.find(exp.Filter) for clause in clauses) and not any(
        item.find(exp.Filter) for item in select.expressions
    ):
        yield (
            "Pinot ignores a FILTER in HAVING or ORDER BY if no output has one. Add "
            "it to the outputs, too."
        )


@dataclass(frozen=True, slots=True)
class _Part:
    """A part of what an aggregate computes with.

    ``gone`` are the columns for which no row without a value gets here. In a part that
    ``is_neutral``, the least value changes nothing, because it is never the largest.
    """

    node: exp.Expr
    gone: AnySet[str]
    is_neutral: bool


@dataclass(frozen=True, slots=True)
class _Greatest:
    """Arguments judged together, a literal floor and parts to check separately."""

    nodes: list[exp.Expr]
    floor: float | None
    others: list[exp.Expr]


class _Aggregate:
    """A call of an aggregate, and what it takes for a value although it is none."""

    def __init__(
        self, call: exp.Expr, look: Look, named: Collection[AnySet[str]]
    ) -> None:
        """Look at a call. ``named`` has the columns of each one in its SELECT."""
        self.call, self.look, self.named = call, look, named
        self.view = look.view
        self.name = function_name(call)
        self.is_sum = _SUMS.match(self.name) is not None

    def mistakes(self, gone: AnySet[str]) -> Iterator[str]:
        """Follow the values from the arguments into each CASE."""
        if _SHOWS_VALUES.match(self.name):
            gone = self.view.defaults.keys()
        elif not takes_values(self.call):
            return
        arguments = list(enumerate(self.call.expressions))
        for place, argument in arguments[_VALUES.get(self.name, slice(1))]:
            # A row without a time is the first one, but never the last.
            is_last = self.name == "LASTWITHTIME" and place == 1
            is_largest = bool(_IGNORES_LEAST.match(self.name)) and not self._is_hidden()
            waiting = [_Part(argument, gone, is_largest or is_last)]
            while waiting:
                part = waiting.pop()
                if group := self._greatest(part.node.unnest()):
                    if group.nodes:
                        yield from self._default(part, group)
                    waiting += [
                        _Part(it, part.gone, False) for it in reversed(group.others)
                    ]
                    continue
                yield from self._default(part)
                yield from self._null(part)
                waiting += reversed(self._split(part))

    def _is_hidden(self) -> bool:
        """Tell whether the SQL calculates with the largest value.

        If no row has a value, the default is the largest one. As it is, it shows as a
        missing value, but not divided by 60, nor as a day.
        """
        if not self.name.startswith("MAX"):
            return False
        node, around = self.call, self.call.parent
        while isinstance(
            around, exp.Filter | exp.Paren | exp.If | exp.Case | exp.Cast
        ) or (
            isinstance(around, exp.Anonymous) and function_name(around) in KEEPS_LEAST
        ):
            if isinstance(around, exp.Cast) and self._loses_least(around):
                return True
            node, around = around, around.parent
        if isinstance(around, exp.Predicate):
            # In a CASE and a HAVING, MAX(x) < 5 is judged as a condition.
            is_judged = any(map(self.view.column, around.iter_expressions()))
            return not (is_judged and around.find_ancestor(exp.Case, exp.Having))
        if self._is_infinite() and handles_nonfinite(node):
            # The SQL itself tells this from a value.
            return False
        return isinstance(around, exp.Binary | exp.Neg | exp.Anonymous)

    def _is_infinite(self) -> bool:
        """Tell whether the largest value is -Infinity if no row has a value.

        The marker of an integer is finite, also as the DOUBLE that comes back.
        """
        found = self.view.defaults.get(self.view.column(self.call.expressions[0]))
        return (
            self.name == "MAX"
            and found is not None
            and is_least(found[0])
            and found[0].type in {"FLOAT", "DOUBLE"}
        )

    def _loses_least(self, cast: exp.Cast) -> bool:
        """Tell whether the least value of a column is another one in a type."""
        names = set(map(self.view.column, columns_in(self.call)))
        return any(
            cast.to.this.value in _LOST_IN.get(column.type, ())
            for name, (column, _) in self.view.defaults.items()
            if name in names
        )

    def _split(self, part: _Part) -> list[_Part]:
        """List what a part is computed from, with what still holds for each."""
        node, gone = part.node.unnest(), part.gone
        if isinstance(node, exp.If | exp.Query) or is_call(node, "COALESCE"):
            # Pinot has no IF, and COALESCE is judged as a whole.
            return []
        if branches := list(_branches(node, self.view, gone)):
            # What a WHEN gets wrong is named there. The values are right after that.
            named = {name for _, it in branches for name in (*it.admitted, *it.lost)}
            return [
                _Part(value, judged.gone | named, part.is_neutral)
                for value, judged in branches
            ]
        name = function_name(node) if isinstance(node, exp.Anonymous) else ""
        if name and name not in _LOOKS_LIKE_A_VALUE:
            gone = self.view.defaults.keys()
        is_neutral = part.is_neutral and (
            isinstance(node, exp.Distinct)
            or (isinstance(node, exp.Cast) and not self._loses_least(node))
            or name in KEEPS_LEAST
            or (name == "LEAST" and self._has_one_default(node))
        )
        return [_Part(child, gone, is_neutral) for child in node.iter_expressions()]

    def _columns(self, nodes: Iterable[exp.Expr]) -> list[Column]:
        """List the columns with a default among some expressions."""
        names = map(self.view.column, nodes)
        return [self.view.defaults[it][0] for it in names if it in self.view.defaults]

    def _has_one_default(self, node: exp.Expr) -> bool:
        """Tell whether all columns in an expression have the same default."""
        columns = self._columns(columns_in(node))
        return len({column.default for column in columns}) == 1

    def _greatest(self, node: exp.Expr) -> _Greatest | None:
        """Collect adjacent GREATEST arguments in order, stopping at other calls."""
        if not is_call(node, "GREATEST"):
            return None
        nodes, others, floors = [], [], []
        pending = list(reversed(node.expressions))
        plain = True
        while pending:
            item = pending.pop().unnest()
            if is_call(item, "GREATEST"):
                plain = False
                pending.extend(reversed(item.expressions))
            elif (value := literal_value(item)) is not None:
                if isinstance(value, float):
                    floors.append(value)
            elif found := self.view.defaults.get(self.view.column(item)):
                if is_least(found[0]):
                    nodes.append(item)
                else:
                    others.append(item)
            else:
                plain = False
                others.append(item)

        # In a plain call with a non-minimum default, such as a metric's 0,
        # keep the individual checks for those columns.
        if plain and nodes and others:
            return _Greatest([], None, others)
        if len(nodes) < 2:
            return None
        # Only combine nested calls and expressions for mixed markers.
        if not plain and len({col.default for col in self._columns(nodes)}) == 1:
            return None
        return _Greatest(nodes, max(floors, default=None), others)

    def _markers(self, node: exp.Expr, group: _Greatest) -> list[exp.Expr]:
        """Find which missing columns can change the result of GREATEST."""
        nodes = group.nodes
        markers = [column.default for column in self._columns(nodes)]
        highest = max(m for m in markers if isinstance(m, int | float))
        if len(set(markers)) == 1 or (
            group.floor is not None and group.floor >= highest
        ):
            return nodes
        # A LONG can be present yet smaller than the INT marker. Check the
        # actual bounds here and before any renames in a subquery.
        names = set(map(self.view.column, nodes))
        for condition, view, skipped in self._conditions(node):
            if rules_out_marker(condition, view, names, highest, skipped=skipped):
                return []
        if self.is_sum and self._always_zero(node, highest):
            return []
        return [it for it, m in zip(nodes, markers, strict=True) if m == highest]

    def _always_zero(self, node: exp.Expr, highest: int | float) -> bool:
        """Does a SUM add zero for the marker and every value it can displace?"""
        while isinstance(node.parent, exp.Paren):
            node = node.parent
        whole = node.parent
        # The first operation must collapse the entire range to a constant.
        # Merely evaluating the marker misses e.g. MOD(x, 2) for odd LONGs.
        if isinstance(whole, exp.Mul):
            other = whole.expression if whole.this is node else whole.this
            return literal_value(other) == 0 and self._adds(whole, 0.0) == 0
        if whole is not None and is_call(whole, "SIGN") and highest < 0:
            return self._adds(whole, -1.0) == 0
        return False

    def _conditions(self, node: exp.Expr) -> Iterator[tuple[exp.Expr, View, bool]]:
        """Give each condition, its scope and whether it is a skipped WHEN."""
        while node is not self.call and node.parent is not None:
            parent = node.parent
            if isinstance(parent, exp.Case):
                # Reaching THEN skips only the earlier arms. ELSE skips them all.
                for branch in parent.args["ifs"]:
                    if condition := _when(parent.this, branch.this):
                        yield condition, self.view, branch is not node
                    if branch is node:
                        break
            node = parent
        if isinstance(self.call.parent, exp.Filter):
            yield self.call.parent.expression.this, self.view, False
        look: Look | None = self.look
        while look:
            for condition in look.conditions:
                yield condition, look.view, False
            look = look.before

    def _default(self, part: _Part, group: _Greatest | None = None) -> Iterator[str]:
        """Find a column whose default is taken, also one inside of COALESCE."""
        node, replacement = replaced(part.node)
        nodes = group.nodes if group else [node]
        checked = self._markers(node.unnest(), group) if group else nodes
        floor = group.floor if group else None
        names = set(map(self.view.column, checked))
        # A tied marker can beat a real value of a different type, even in
        # MAX or when the marker itself would add zero to a SUM.
        if (
            not checked
            or not names <= self.view.defaults.keys()
            or part.gone & {*names, one_of(names)}
            or (
                len(checked) == len(nodes) and self._changes_nothing(part, nodes, floor)
            )
        ):
            return
        words = (
            self.view.words(checked[0])
            if len(checked) == 1
            else self._both(node, checked)
        )
        if replacement is None:
            yield words.say(
                f"{self.name}({words.name}) would also take {words.rows}",
                self._how(names, words),
            )
        elif not _COUNTS.match(self.name) and _differs(self.view, node, replacement):
            yield about_coalesce(words)

    def _both(self, node: exp.Expr, columns: Iterable[exp.Expr]) -> Words:
        """Say how to write about the rows without a value in any of the columns."""
        each = list(map(self.view.words, columns))
        return Words(
            name=node.sql(),
            rows=f"rows without any value of {' and '.join(it.name for it in each)}",
            default=" or ".join(dict.fromkeys(it.default for it in each)),
            quoted=node.sql(),
            present=f"({' OR '.join(it.present for it in each)})",
            missing=f"({' AND '.join(it.missing for it in each)})",
            hint="".join(dict.fromkeys(it.hint for it in each)),
        )

    def _changes_nothing(
        self, part: _Part, nodes: Sequence[exp.Expr], floor: float | None
    ) -> bool:
        """Tell whether rows without a value make no difference in a sum or a MAX."""
        _, replacement = replaced(part.node)
        columns = self._columns(nodes)
        values = [plain(column.default) for column in columns]
        value = values[0]
        if len(nodes) > 1:
            # GREATEST can also have a number next to its columns.
            values.append(floor)
            value = max(number for number in values if isinstance(number, float))
        if self.is_sum:
            adds = self._adds(part.node, value)
            if replacement is None:
                return adds == 0
            meant = self._adds(part.node, value_like(0.0, replacement))
            return adds is not None and adds == meant
        is_shown = all(
            is_least(column) and plain(column.default) == value for column in columns
        )
        return part.is_neutral and is_shown and replacement is None

    def _adds(self, node: exp.Expr, value: Value | None) -> Value | None:
        """Compute what a row adds to the sum if a part of its argument is this value.

        There is nothing if that also depends on another column, or if nobody knows.
        """
        whole = node.parent
        while value is not None and whole is not None and whole is not self.call:
            value = self._made(whole, node, value)
            node, whole = whole, whole.parent
        return value

    def _made(self, whole: exp.Expr, part: exp.Expr, value: Value) -> Value | None:
        """Compute what a value in a sum becomes, without what other columns add."""
        is_choice = isinstance(whole, exp.Case | exp.If) or is_call(whole, "NULLIF")
        if is_choice or isinstance(whole, exp.Distinct):
            # This is about the rows for which the SQL chooses this part.
            return value
        made = made_by(whole, part, value, self.view)
        if made is not None or not isinstance(value, float):
            return made
        others = [item for item in whole.iter_expressions() if item is not part]
        if choose := {"GREATEST": max, "LEAST": min}.get(function_name(whole)):
            numbers = [it for it in map(literal_value, others) if isinstance(it, float)]
            value = choose([value, *numbers])
        if isinstance(whole, exp.Add | exp.Sub) and others[0].find(exp.Column):
            # The other side is a sum of its own.
            is_far = abs(value) > _FAR and not self.view.is_multi_stage
            is_taken_off = isinstance(whole, exp.Sub) and part is not whole.this
            sign = -1 if is_taken_off else 1
            return sign * value if value == 0 or is_far else None
        keeps_0 = (
            isinstance(whole, exp.Mul | exp.Cast)
            or (isinstance(whole, exp.Div) and part is whole.this)
            or (
                isinstance(whole, exp.Anonymous)
                and function_name(whole) not in _DIFFERENCES
            )
        )
        return value if value == 0 and keeps_0 else None

    def _how(self, names: AnySet[str], words: Words) -> str:
        """Say where a condition belongs, so that nothing else loses rows."""
        if isinstance(self.call.parent, exp.Filter):
            return f"Add the condition {words.present} to its FILTER."
        is_alone = all(names <= columns for columns in self.named)
        if is_alone and not self.view.is_padded:
            return f"Add the condition {words.present}."
        if self._is_window():
            return (
                f"Add the condition {words.present}, and compute the other numbers in "
                "a SELECT of their own, because they would lose these rows, too."
            )
        return f"Add FILTER (WHERE {words.present}) to it."

    def _is_window(self) -> bool:
        """Tell whether this is a window function, which can't have a FILTER."""
        return isinstance(self.call.find_ancestor(exp.Window, exp.Select), exp.Window)

    def _null(self, part: _Part) -> Iterator[str]:
        """Find a CASE or a NULLIF whose NULL can count as 0 or as an empty text."""
        node, null = part.node.unnest(), exp.Null()
        values = {value for value, _ in _branches(node, self.view, part.gone)}
        if (
            null in values
            and not (self.is_sum and self._adds(node, 0.0) == 0)
            and self._can_lose_null(node)
        ):
            yield (
                "Pinot can make 0 or an empty text of the NULL that "
                f"{'CASE' if isinstance(node, exp.Case) else 'NULLIF'} gives here, and "
                f"{self.name} takes it for a value. Write "
                f"{self._filtered(node, values - {null})} instead."
            )

    def _can_lose_null(self, node: exp.Expr) -> bool:
        """Tell whether the aggregate can get 0 or an empty text in place of NULL.

        A server has no NULL. In the single-stage engine it computes every CASE, and in
        the other one, it can compute those that only need its table. There is nothing
        simple to advise for a window.
        """
        if self.view.is_padded or self._is_window():
            return False
        return not self.view.is_multi_stage or all(
            map(self.view.column, columns_in(node))
        )

    def _filtered(self, node: exp.Expr, values: Collection[exp.Expr]) -> str:
        """Show how to write a CASE as a FILTER."""
        first, *others = self.call.expressions
        is_distinct = isinstance(first, exp.Distinct)
        whole = first.expressions[0] if is_distinct else first
        shown = "…"
        if whole.unnest() is node and len(values) == 1:
            [value] = values
            if isinstance(value.unnest(), exp.Column):
                shown = value.sql()
            elif self.name == "COUNT" and not is_distinct:
                shown = "*"
        return (
            f"{self.call.name}({'DISTINCT ' if is_distinct else ''}{shown}"
            f"{', …' if others else ''}) FILTER (WHERE …)"
        )


def _differs(view: View, node: exp.Expr, replacement: exp.Expr) -> bool:
    """Tell whether a default is left where COALESCE should put something else."""
    column = view.defaults[view.column(node)][0]
    default = plain(column.default)
    return not (
        view.is_padded
        or view.coalesces(column)
        or value_like(default, replacement) == default
    )


def _shown_coalesce(call: exp.Expr, view: View, gone: AnySet[str]) -> Iterator[str]:
    """Find a COALESCE that leaves a default in an output or in the key of a group.

    Those in an aggregate or a condition are judged with it.
    """
    node, replacement = replaced(call)
    name = view.column(node)
    if (
        replacement
        and isinstance(node.unnest(), exp.Column)
        and name in view.defaults
        and name not in gone
        and _differs(view, node, replacement)
        and not _is_taken(call)
    ):
        yield about_coalesce(view.words(node))


def _is_taken(call: exp.Expr) -> bool:
    """Tell whether an aggregate or a condition takes what a function gives."""
    node = call.parent
    while node and not isinstance(node, exp.Select):
        if isinstance(node, exp.Predicate | exp.Where | exp.Having) or (
            isinstance(node, exp.Anonymous) and takes_values(node)
        ):
            return True
        node = node.parent
    return False


def _shown_defaults(select: exp.Select, view: View, gone: AnySet[str]) -> Iterator[str]:
    """Find the outputs that are computed from a default that can't be a value.

    As it is, such a default shows as a missing value. ABS or a sum hides it.
    """
    for item in select.expressions:
        computed = item.unalias()
        if (
            isinstance(computed, exp.Column)
            or computed.find(exp.Case, exp.Predicate)
            or any(map(takes_values, computed.find_all(exp.Anonymous)))
        ):
            continue
        for used in columns_in(computed):
            name = view.column(used)
            column = view.defaults[name][0] if name in view.defaults else None
            if column and name not in gone and is_least(column):
                words = view.words(used)
                yield words.say(
                    f"{item.alias_or_name} would also be computed for rows without a "
                    f"value of {column.name}",
                    f"Add the condition {words.present}.",
                )
