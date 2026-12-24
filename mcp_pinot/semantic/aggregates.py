"""Find what the aggregates of hand-written SQL take for a value although it is none."""

from collections.abc import Collection, Iterable, Iterator
from collections.abc import Set as AnySet
from dataclasses import dataclass
import re

from sqlglot import exp

from .physical import Column
from .syntax import (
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
    plain,
    replaced,
    row_conditions,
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
# With one of these functions around it, a stored default still looks like a value.
# Nobody knows here what others make of it.
_LOOKS_LIKE_A_VALUE = _DIFFERENCES | {
    *("ABS", "CEIL", "CEILING", "FLOOR", "GREATEST", "LEAST", "MOD", "ROUND"),
    *("ROUNDDECIMAL", "SIGN", "SQRT", "TRUNCATE"),
    *("LENGTH", "LOWER", "LTRIM", "REVERSE", "RTRIM", "SUBSTR", "SUBSTRING", "UPPER"),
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
    judged = judge_query(select, row_conditions(select), view)
    return [
        *computed_defaults(select, view, judged.gone),
        *judged.admitted.values(),
        *judged.lost.values(),
        *_shown_defaults(select, view, judged.gone),
    ]


def computed_defaults(
    select: exp.Select, view: View, gone: AnySet[str]
) -> Iterator[str]:
    """Find what takes a default for a value: aggregates, FILTER, CASE and COALESCE.

    ``gone`` are the columns for which no row without a value gets there.
    """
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
            yield from _Aggregate(node, view, named).mistakes(held)
            yield from _shown_coalesce(node, view, held)
        elif isinstance(node, QUERIES) and node is not select:
            continue
        for part, judged in guarded:
            yield from [*judged.admitted.values(), *judged.lost.values()]
            waiting.append((part, judged.gone))
        waiting += [(part, held) for part in parts if part is not None]
    if not view.is_multi_stage:
        yield from _unheeded_filters(select)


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
        conditions = conditions_of(when)
        if operand is not None:
            # Anything longer than a column would be copied too often.
            is_short = isinstance(operand.unnest(), exp.Column)
            same = exp.EQ(this=operand.copy(), expression=when.copy())
            conditions = [same] if is_short else []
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
    ``is_neutral``, a 0 changes nothing in a sum, nor the least value in a maximum.
    """

    node: exp.Expr
    gone: AnySet[str]
    is_neutral: bool


class _Aggregate:
    """A call of an aggregate, and what it takes for a value although it is none."""

    def __init__(
        self, call: exp.Expr, view: View, named: Collection[AnySet[str]]
    ) -> None:
        """Look at a call. ``named`` has the columns of each one in its SELECT."""
        self.call, self.view, self.named = call, view, named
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
            is_neutral = self.is_sum or is_largest or is_last
            waiting = [_Part(argument, gone, is_neutral)]
            while waiting:
                part = waiting.pop()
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
        node = self.call.parent
        whole = node if isinstance(node, exp.Filter) else self.call
        if self.name == "MAX" and handles_nonfinite(whole):
            # Only a floating column with a -Infinity marker is safe here.
            # An integer marker, even in a DOUBLE result, is still finite.
            name = self.view.column(self.call.expressions[0])
            if name in self.view.defaults:
                column = self.view.defaults[name][0]
                if column.marks_missing and column.type in {"FLOAT", "DOUBLE"}:
                    return False
        while isinstance(node, exp.Filter | exp.Paren | exp.Cast) or (
            isinstance(node, exp.Anonymous) and function_name(node) in KEEPS_LEAST
        ):
            if isinstance(node, exp.Cast) and self._loses_least(node):
                return True
            node = node.parent
        if isinstance(node, exp.Predicate):
            # Those of a CASE and a HAVING are judged as conditions.
            return node.find_ancestor(exp.Case, exp.Having) is None
        return isinstance(node, exp.Binary | exp.Neg | exp.Anonymous)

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
            # Pinot has no IF, and a COALESCE is judged as a whole.
            return []
        if branches := list(_branches(node, self.view, gone)):
            # What a WHEN gets wrong is named there. The values are right after that.
            named = {name for _, it in branches for name in (*it.admitted, *it.lost)}
            return [
                _Part(value, judged.gone | named, part.is_neutral)
                for value, judged in branches
            ]
        children = list(node.iter_expressions())
        if isinstance(node, exp.Anonymous) and not self._is_known(node):
            gone = self.view.defaults.keys()
        elif isinstance(node, exp.Mul):
            children = list(node.flatten())
            if part.is_neutral and self.is_sum:
                # The whole product is 0 if one factor is.
                names = map(self.view.column, children)
                gone = gone | set(filter(self._is_harmless, names))
        return [
            _Part(child, gone, part.is_neutral and self._stays(node, child))
            for child in children
        ]

    def _stays(self, node: exp.Expr, child: exp.Expr) -> bool:
        """Tell whether what changes nothing in a part changes nothing in the whole."""
        if isinstance(node, exp.Add | exp.Sub):
            # What is added to a 0 is a sum of its own, but a constant counts the row.
            sides = node.expression, node.this
            return self.is_sum and all(side.find(exp.Column) for side in sides)
        if isinstance(node, exp.Div):
            return self.is_sum and child is node.this
        if isinstance(node, exp.Mul | exp.Neg):
            return self.is_sum
        if isinstance(node, exp.Anonymous):
            name = function_name(node)
            return name not in _DIFFERENCES if self.is_sum else name in KEEPS_LEAST
        return isinstance(node, exp.Cast | exp.Distinct)

    def _is_known(self, call: exp.Anonymous) -> bool:
        """Tell whether a function takes a default for a value, too."""
        name = function_name(call)
        # GREATEST(x, 0) adds nothing to a sum, but it is one more value in an average.
        return name in _LOOKS_LIKE_A_VALUE and not (self.is_sum and name == "GREATEST")

    def _is_harmless(self, name: str) -> bool:
        """Tell whether a default can change nothing: 0 in a sum, or the least value."""
        if name not in self.view.defaults:
            return False
        column = self.view.defaults[name][0]
        return column.default == 0 if self.is_sum else is_least(column)

    def _default(self, part: _Part) -> Iterator[str]:
        """Find a column whose default is taken, also one inside of COALESCE."""
        node, replacement = replaced(part.node)
        name = self.view.column(node)
        is_neutral = part.is_neutral and replacement is None
        if (
            name not in self.view.defaults
            or name in part.gone
            or (is_neutral and self._is_harmless(name))
        ):
            return
        words = self.view.words(node)
        if replacement is None:
            yield words.say(
                f"{self.name}({words.name}) would also take {words.rows}",
                self._how(name, words),
            )
        elif not _COUNTS.match(self.name) and _differs(self.view, name, replacement):
            yield about_coalesce(words)

    def _how(self, name: str, words: Words) -> str:
        """Say where a condition belongs, so that nothing else loses rows."""
        if isinstance(self.call.parent, exp.Filter):
            return f"Add the condition {words.present} to its FILTER."
        is_alone = all(name in columns for columns in self.named)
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
            and not (self.is_sum and part.is_neutral)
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


def _differs(view: View, name: str, replacement: exp.Expr) -> bool:
    """Tell whether a default is left where COALESCE should put something else."""
    column = view.defaults[name][0]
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
        and _differs(view, name, replacement)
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
