"""Read what conditions of hand-written SQL do with the stored defaults of a table."""

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from collections.abc import Set as AnySet
from dataclasses import dataclass, replace
from fnmatch import translate
from functools import reduce
import math
import operator
import re
from typing import TypeGuard

from sqlglot import exp

from .physical import WHOLE, Column, Value, quote, shown_value

# The aggregates that give something else if a row has the default for a value.
_TAKES_VALUES = re.compile(
    r"AVG|BOOLAND|COUNT|COVAR|DISTINCT|EXPRMAX|EXPRMIN|FIRSTWITHTIME|FOURTHMOMENT"
    r"|HISTOGRAM|KURTOSIS|LASTWITHTIME|MAX(?!BY)|MIN(?!US|UTE|BY)|MODE$|PERCENTILE"
    r"|SEGMENTPARTITIONED|SKEWNESS|STDDEV|SUM|VARPOP|VARSAMP"
)
# The functions that give the least value of a type back as it is, and NaN and Infinity.
KEEPS_LEAST = {"COALESCE", "ROUNDDECIMAL", "FLOOR", "CEIL", "CEILING"}
_HANDLES_NONFINITE = {"IFNOTFINITE", "ISFINITE", "ISINFINITE", "ISNAN"}
# These give NaN or Infinity again if a part of them is one of the two.
_KEEPS_NAN = (exp.Add, exp.Sub, exp.Mul, exp.Div, exp.Neg, exp.Paren)
# These return a part of a time, such as its year.
CALENDAR = {
    *("YEAR", "YEAROFWEEK", "YOW", "QUARTER", "MONTH", "MONTHOFYEAR", "WEEK"),
    *("WEEKOFYEAR", "DAY", "DAYOFYEAR", "DOY", "DAYOFMONTH", "DAYOFWEEK", "DOW"),
    "HOUR",
}
# The functions that take a unit first, such as DAY, and without quotes.
_TAKES_UNIT = re.compile(r"(DATE|TIMESTAMP)(ADD|DIFF|TRUNC)")
QUERIES = (exp.Select, exp.SetOperation)
RANGES = (exp.GT, exp.GTE, exp.LT, exp.LTE, exp.Between)
_COMPARE: Mapping[type[exp.Expr], Callable[[Value, Value], bool]] = {
    exp.EQ: operator.eq,
    exp.NEQ: operator.ne,
    exp.GT: operator.gt,  # type: ignore[dict-item]
    exp.GTE: operator.ge,  # type: ignore[dict-item]
    exp.LT: operator.lt,  # type: ignore[dict-item]
    exp.LTE: operator.le,  # type: ignore[dict-item]
}
_LIKES = (exp.Like, exp.ILike)
# What stands in the pattern of a file name for these signs in that of a LIKE.
_WILD = {"%": "*", "_": "?", r"\%": "%", r"\_": "_"}
_WILD |= {"*": "[*]", "?": "[?]", "[": "[[]"}
_COMPARISONS = (*_COMPARE, *_LIKES, exp.Between, exp.In)
_COMPUTE: Mapping[type[exp.Expr], Callable[[float, float], float]] = {
    exp.Add: operator.add,
    exp.Sub: operator.sub,
    exp.Mul: operator.mul,
}


def _to_whole(rounded: Callable[[float], int]) -> Callable[[float], float]:
    return lambda value: value if math.isinf(value) else float(rounded(value))


def _to_quotient(value: float, by: float) -> float:
    return value if math.isinf(value) else value // by


def _to_multiple(value: float, step: float) -> float:
    return value if math.isinf(value) else step * math.floor(value / step + 0.5)


def _to_places(value: float, places: float = 0) -> float:
    return value if math.isinf(value) else math.trunc(value * 10**places) / 10**places


# What Pinot makes of a number or a text, also if that is a stored default. Those in
# _ALIKE give the same for many values.
_OPERATORS: Mapping[type[exp.Expr], Callable[..., Value]] = {
    **_COMPUTE,
    exp.Div: operator.truediv,
    exp.Mod: math.fmod,
    exp.Neg: operator.neg,
}
_ALIKE: Mapping[str, Callable[..., Value]] = {
    "CEIL": _to_whole(math.ceil),
    "CEILING": _to_whole(math.ceil),
    "FLOOR": _to_whole(math.floor),
    "GREATEST": max,
    "INTDIV": _to_quotient,
    "LEAST": min,
    "LENGTH": lambda text: float(len(text)),
    "MOD": math.fmod,
    "ROUND": _to_multiple,
    "ROUNDDECIMAL": lambda value, places=0: round(value, int(places)),
    "SIGN": lambda value: float((value > 0) - (value < 0)),
    "TRUNCATE": _to_places,
}
_FUNCTIONS: Mapping[str, Callable[..., Value]] = {
    "ABS": abs,
    "DIV": operator.truediv,
    "DIVIDE": operator.truediv,
    "EXP": math.exp,
    "LOWER": str.lower,
    "POW": math.pow,
    "POWER": math.pow,
    "UPPER": str.upper,
    **_ALIKE,
}
# What can have a condition of its own, next to the WHERE of a SELECT.
_CLAUSES = (exp.Filter, exp.Having, exp.Join)
# How many parts an output can have if HAVING is to be judged by its name.
_LONGEST_OUTPUT = 40
# Under this key, the slot of a parameter has a value that a caller could give.
GIVEN = "given"

# What a condition makes of a row without a value: first in Pinot, which compares the
# stored default, and then as it is meant. 1 is true, 0 is false, and a half is unknown.
type _Answer = tuple[float, float]
# All that is possible for a row without a value in a column, by the column.
type _Answers = Mapping[str, frozenset[_Answer]]
_EITHER: frozenset[_Answer] = frozenset({(1.0, 1.0), (0.0, 0.0)})


@dataclass(frozen=True, slots=True)
class Words:
    """How to write about a column that can have a new name.

    ``rows`` are those without a value. ``present`` is the condition for the others, and
    ``missing`` the one for them. If the SQL has to compute that first, ``hint`` says
    how.
    """

    name: str
    rows: str
    default: str
    quoted: str
    present: str
    missing: str
    hint: str

    def say(self, mistake: str, advice: str) -> str:
        """Say what goes wrong for these rows, and what to write."""
        return f"{mistake}, which Pinot stores as {self.default}. {advice}{self.hint}"


@dataclass(frozen=True, slots=True)
class View:
    """The columns of a table, as one SELECT sees them.

    ``names`` has the column for each name, or nothing for a name that stands for
    something computed. ``defaults`` has the columns with a stored default that isn't a
    value, each with the condition for the rows that have one. ``source`` is what the
    rows are called in FROM. With ``is_padded``, an outer join can add rows, and their
    NULL is real. With ``finds_nulls``, IS NULL is true for the missing values, and with
    ``where_finds_nulls``, it is at least in WHERE.
    """

    names: Mapping[str, str]
    defaults: Mapping[str, tuple[Column, str]]
    source: str = ""
    is_multi_stage: bool = False
    is_padded: bool = False
    finds_nulls: bool = True
    where_finds_nulls: bool = True

    def column(self, node: exp.Expr) -> str:
        """Name the column of the table that an expression is, or return nothing.

        The largest value of a column has a name, too, such as max(level), and the
        largest one of several of them has the same. So does the test for a missing
        value, such as "level is null".
        """
        return self.meaning(node) or ""

    def meaning(self, node: exp.Expr) -> str | None:
        """Look a name up, and return None if it isn't one of these rows."""
        node = node.unnest()
        if isinstance(node, exp.Column):
            is_here = not node.table or node.table.lower() == self.source
            is_named = is_here and _is_column(node)
            return self.names.get(node.name.lower()) if is_named else None
        if is_call(node, "MAX") and len(node.expressions) == 1:
            name = self.column(node.expressions[0])
            name = name if name.startswith("max(") else f"max({name})"
            return name if name in self.defaults else None
        test = node.this.unnest() if isinstance(node, exp.Not) else node
        if isinstance(test, exp.Is) and isinstance(test.expression, exp.Null):
            name = self.column(test.this)
            if name in self.defaults and self.tells_missing(name):
                return f"{name} is {'null' if test is node else 'not null'}"
        return None

    def tells_missing(self, name: str) -> bool:
        """Tell whether IS NULL finds the missing values of a column here."""
        finds_nulls = self.finds_nulls and not self.is_padded
        return finds_nulls and self.defaults[name][0].stores_nulls

    def coalesces(self, column: Column) -> bool:
        """Tell whether COALESCE finds the missing values of a column."""
        return column.stores_nulls and not self.is_multi_stage

    def words(self, node: exp.Expr) -> Words:
        """Say how to write about a column that has a default, or about its MAX."""
        node = node.unnest()
        found = self.column(node)
        column, rule = self.defaults[found]
        rule = rule.removeprefix(quote(column.name))
        if column.default == -math.inf:
            # In a CASE, Pinot can't compare a number with a text such as '-Infinity'.
            rule = " <> CAST('-Infinity' AS DOUBLE)"
        turned = rule.replace(" <> ", " = ", 1).replace(" IS NOT ", " IS ", 1)
        name = quoted = node.sql()
        rows, prefix, hint = f"groups without a value of {column.name}", "", ""
        if isinstance(node, exp.Column):
            is_same = node.name.lower() == column.name.lower()
            name = column.name if is_same else node.name
            prefix = f"{node.args['table'].sql()}." if node.table else ""
            quoted = prefix + quote(name)
            rows = "rows without a value" + ("" if is_same else f" of {column.name}")
        present, missing = quoted + rule, quoted + turned
        if " IS NOT " in rule and not self.tells_missing(found):
            mark = quote(f"has_{column.name}")
            present, missing = prefix + mark, f"NOT {prefix}{mark}"
            hint = (
                f" Compute {quote(column.name)}{rule} AS {mark} in a subquery that "
                "reads the table, because Pinot can't tell these rows apart here."
            )
        default = shown_value(column.default)
        return Words(name, rows, default, quoted, present, missing, hint)


@dataclass(frozen=True, slots=True)
class Judged:
    """What conditions do with the rows that have no value in a column.

    For the columns in ``gone``, none of these rows passes, and for those in ``kept``
    each one does. ``admitted`` pass although they aren't meant to, and ``lost`` don't
    pass although they are. Both have what to say about it.
    """

    gone: AnySet[str]
    kept: AnySet[str]
    admitted: Mapping[str, str]
    lost: Mapping[str, str]


def judge(
    conditions: Sequence[exp.Expr], view: View, gone: AnySet[str] = frozenset()
) -> Judged:
    """Find out which rows without a value meet conditions that all have to hold.

    ``gone`` are the columns for which something else leaves these rows out already.
    """
    found = _joined([_answers(item, view) for item in conditions], min)
    said = {name: {now for now, _ in answers} for name, answers in found.items()}
    texts = _misread(conditions, view) if found else {}

    def explain(is_wrong: Callable[[_Answer], bool]) -> dict[str, str]:
        return {
            name: texts[name]
            for name, answers in found.items()
            if name not in gone and any(map(is_wrong, answers))
        }

    return Judged(
        gone | {name for name, answers in said.items() if answers == {0}},
        {name for name, answers in said.items() if answers == {1}},
        admitted=explain(lambda answer: answer[0] > answer[1]),
        lost=explain(lambda answer: answer == (0, 1)),
    )


def judge_query(
    select: exp.Select,
    conditions: Sequence[exp.Expr],
    view: View,
    gone: AnySet[str] = frozenset(),
) -> Judged:
    """Judge the conditions on the rows of a SELECT, and then those on its groups."""
    rows = judge(conditions, view, gone)
    # A group has a largest value if each of its rows has one.
    largest = {f"max({name})" for name in rows.gone} & view.defaults.keys()
    groups = judge(group_conditions(select), view, rows.gone | largest)
    return Judged(
        groups.gone,
        rows.kept,
        admitted={**rows.admitted, **groups.admitted},
        lost={**rows.lost, **groups.lost},
    )


def one_of(names: Iterable[str]) -> str:
    """Name what a row has if it has a value in one of these columns."""
    return " or ".join(sorted(names))


def _either(parts: Sequence[_Answers]) -> _Answers:
    """Find the columns of which a row needs one, as in x > 0 OR y > 0."""
    needs = [
        {name for name, answers in part.items() if {now for now, _ in answers} == {0}}
        for part in parts
    ]
    names = set[str]().union(*needs)
    if not all(needs) or len(names) < 2:
        return {}
    return {one_of(names): frozenset({(0.0, 0.0)})}


def _joined(parts: Sequence[_Answers], pick: Callable[..., float]) -> _Answers:
    """Judge conditions that are joined with AND, or with OR if ``pick`` is max."""
    found: dict[str, list[frozenset[_Answer]]] = {}
    for part in parts:
        for name, answers in part.items():
            found.setdefault(name, []).append(answers)
    for several in found.values():
        if len(several) < len(parts):
            several.append(_EITHER)

    def join(left: frozenset[_Answer], right: frozenset[_Answer]) -> frozenset[_Answer]:
        return frozenset(
            (pick(one[0], other[0]), pick(one[1], other[1]))
            for one in left
            for other in right
        )

    return {name: reduce(join, several) for name, several in found.items()}


def _answers(item: exp.Expr, view: View) -> _Answers:
    """Judge a condition for each column in it, for a row without a value there.

    What it says about anything else can be true or false.
    """
    item = item.unnest()
    if inner := _tested(item):
        test, is_true = inner
        found_there = _answers(test, view)
        if is_true:
            return found_there
        return {
            name: frozenset((1 - now, 1 - meant) for now, meant in answers)
            for name, answers in found_there.items()
        }
    if isinstance(item, exp.And | exp.Or):
        parts = [_answers(part, view) for part in item.flatten()]
        if isinstance(item, exp.And):
            return _joined(parts, min)
        return {**_joined(parts, max), **_either(parts)}
    if found := _compared(item, view):
        name, _, answer = found
        return {name: frozenset({answer})}
    holds = _holds(item, literal_value) if isinstance(item, _COMPARISONS) else None
    if holds is None:
        return {}
    # It is the same for each row, such as {{x}} = 0 where 0 stands for no limit.
    return dict.fromkeys(view.defaults, frozenset({(float(holds), float(holds))}))


def _tested(item: exp.Expr) -> tuple[exp.Expr, bool] | None:
    """Split NOT x > 5 and (x > 5) = false into x > 5 and what it has to be."""
    if isinstance(item, exp.Not):
        return item.this, False
    if isinstance(item, exp.EQ | exp.NEQ) and isinstance(item.expression, exp.Boolean):
        test = item.this.unnest()
        if isinstance(test, exp.Predicate | exp.Connector | exp.Not):
            return test, item.expression.this != isinstance(item, exp.NEQ)
    return None


def _compared(item: exp.Expr, view: View) -> tuple[str, exp.Expr, _Answer] | None:
    """Judge a comparison of a column with literals or NULL.

    This returns the name of the column, and what stands for it. Whoever compares with
    the default itself, or with NULL, means the rows without a value, and in "not 5",
    they are among the others. A range doesn't mean them. But if the default is the
    least value of all, "x > least" only tells whether there is a value.
    """
    test, is_true = item, True
    if isinstance(item, exp.EQ | exp.NEQ | exp.Is):
        other = item.expression
        if isinstance(other, exp.Boolean):
            test, is_true = item.this, other.this != isinstance(item, exp.NEQ)
    name, _, state = view.column(test).rpartition(" is ")
    if state in {"null", "not null"}:
        # This can also be the name that a subquery gives to such a test.
        same = float((state == "null") == is_true)
        return name, test, (same, same)
    if not isinstance(item, (*_COMPARISONS, exp.Is)):
        return None
    for side in filter(None, (item.this, item.args.get("expression"))):
        node, replacement = replaced(side)
        if (name := view.column(node)) in view.defaults:
            break
    else:
        return _computed(item, view)
    column = view.defaults[name][0]
    if view.is_padded and (replacement or isinstance(item, exp.Is)):
        return None
    if isinstance(item, exp.Is):
        is_null = isinstance(item.expression, exp.Null) and not replacement
        return (name, node, (0.0, 1.0)) if is_null else None
    default = plain(column.default)

    def holds(value: Value | None) -> bool | None:
        """Compare with a value in place of the column."""

        def read(side: exp.Expr) -> Value | None:
            is_it = view.column(replaced(side)[0]) == name
            return value if is_it else value_like(default, side)

        return _holds(item, read)

    now = holds(default)
    limits = [
        value_like(default, it) for it in item.iter_expressions() if it is not side
    ]
    is_test = is_least(column) and limits == [default] and holds(math.inf) != now
    meant = 0.5 if _is_range(item, now, default) and not is_test else now
    if replacement:
        meant = holds(value_like(default, replacement))
        now = meant if view.coalesces(column) else now
    if now is None or meant is None:
        return None
    return name, node, (float(now), float(meant))


def rules_out_marker(
    item: exp.Expr,
    view: View,
    names: AnySet[str],
    marker: int | float,
    *,
    skipped: bool,
) -> bool:
    """Does a condition rule out a missing marker winning GREATEST?

    Try a row with all the highest markers missing and every other argument
    strictly below them. A preceding WHEN rules the row out if it must hold.
    A required condition rules the row out if it cannot hold.
    """

    def holds(test: exp.Expr) -> bool | None:
        found = _compared(test, view)
        if not found:
            return None
        name, node, (now, _) = found
        if name not in names:
            return None
        column = view.defaults[name][0]
        if column.default == marker:
            return bool(now)
        # On a lower column, the answer for its default holds for *every*
        # value below the marker if no comparison changes there. Require a
        # direct comparison with literals, not e.g. ABS(user_id) > 0.
        if not isinstance(test, (*_COMPARE, exp.Between, exp.In)) or (
            node is not test.this and node is not test.args.get("expression")
        ):
            return None
        for side in test.iter_expressions():
            if side is node:
                continue
            value = value_like(0.0, side)
            if not isinstance(value, float):
                return None
            if column.type in WHOLE and math.isfinite(value):
                # x > 3 (or x <= 3) changes at 4 for a whole number.
                strict = (exp.GT, exp.LTE) if node is test.this else (exp.LT, exp.GTE)
                value = (
                    math.floor(value) + 1
                    if isinstance(test, strict)
                    else math.ceil(value)
                )
            if value < marker:
                return None
        return bool(now)

    return truth(item, holds) is skipped


def _computed(item: exp.Expr, view: View) -> tuple[str, exp.Expr, _Answer] | None:
    """Judge a comparison of what is computed from a column, such as ABS(x) > 60."""
    columns = [node for node in columns_in(item) if view.column(node) in view.defaults]
    if len(columns) != 1 or isinstance(item, exp.Is):
        return None
    [column] = columns
    side: exp.Expr = column
    name, is_alike = view.column(column), False
    stored = view.defaults[name][0]
    made = plain(stored.default)
    while made is not None and side.parent is not item:
        whole, before = side.parent or item, made
        made = made_by(whole, side, made, view)
        is_whole = side is column and stored.type in {"INT", "LONG"} and made == before
        is_alike = (
            is_alike
            or function_name(whole) in _ALIKE
            # As an INT, 0.5 is 0, too.
            or (_cast_type(whole) in {"INT", "BIGINT"} and not is_whole)
        )
        side = whole
    now = _holds(item, lambda it: made if it is side else value_like(made, it))
    if now is None:
        return None
    # LENGTH(x) = 4 isn't about the rows without a value, although they have that, too.
    is_by_chance = is_alike and now and not isinstance(item, exp.NEQ)
    meant = 0.5 if _is_range(item, now, made) or is_by_chance else now
    return name, column, (float(now), float(meant))


def _is_range(item: exp.Expr, now: bool | None, default: Value | None) -> bool:
    """Tell whether a comparison isn't about the default, even if it is true for it."""
    if isinstance(item, _LIKES):
        # LIKE '%null%' means the rows without a value, but LIKE 'N%' doesn't.
        pattern = str(literal_value(item.expression)).lower()
        is_met = now is not bool(item.args.get("negate"))
        return is_met and str(default).lower() not in pattern
    return isinstance(item, RANGES)


def made_by(whole: exp.Expr, part: exp.Expr, value: Value, view: View) -> Value | None:
    """Compute what an operator or a function makes of a value and of literals.

    There is nothing if something else is in it, or if nobody knows here what it does.
    """
    if isinstance(whole, exp.Paren):
        return value
    if to := _cast_type(whole):
        is_long = value == -(2**63) and view.column(part) in view.defaults
        if to == "INT" and is_long:
            # An INT gets the last 32 bits of a LONG that comes from the table.
            return 0.0
        return _cast(value, to, type(part.unnest()) in _OPERATORS)
    compute = _OPERATORS.get(type(whole))
    if isinstance(whole, exp.Anonymous):
        compute = _FUNCTIONS.get(function_name(whole))
    items = list(whole.iter_expressions())
    values = [value if item is part else literal_value(item) for item in items]
    # After a join, the multi-stage engine goes on from the least INT with the largest.
    is_open = view.is_multi_stage and type(whole) in _OPERATORS and value != 0
    if compute is None or None in values or is_open:
        return None
    try:
        return compute(*values)
    except (ArithmeticError, TypeError, ValueError):
        # Such as a division by 0, or a text in place of a number.
        return None


def _cast_type(node: exp.Expr) -> str:
    """Name the type of a CAST, or return nothing for anything else."""
    return node.to.this.value if isinstance(node, exp.Cast) else ""


def _cast(value: Value, to: str, is_computed: bool) -> Value | None:
    """Compute what a CAST makes of a number, as far as that is known.

    What ``is_computed`` with + - * / is a DOUBLE, so an INT gets the nearest number.
    """
    if not isinstance(value, float) or math.isnan(value):
        return None
    if to in {"FLOAT", "DOUBLE"} or math.isinf(value):
        return value if to in {"INT", "BIGINT", "FLOAT", "DOUBLE"} else None
    if to == "INT" and is_computed:
        value = max(-(2.0**31), min(value, 2.0**31 - 1))
    fits = to == "BIGINT" or (to == "INT" and abs(value) <= 2**31)
    return float(math.trunc(value)) if fits else None


def _holds(item: exp.Expr, read: Callable[[exp.Expr], Value | None]) -> bool | None:
    """Tell whether a comparison is true, or None if a part of it can't be read."""
    left = read(item.this)
    if isinstance(item, exp.Between):
        low = _is_true(exp.GTE, left, read(item.args["low"]))
        high = _is_true(exp.LTE, left, read(item.args["high"]))
        return None if None in (low, high) else bool(low and high)
    if isinstance(item, exp.In):
        found = [_is_true(exp.EQ, left, read(value)) for value in item.expressions]
        return None if None in found or not found else any(found)
    right = read(item.expression)
    if isinstance(item, _LIKES):
        if not isinstance(left, str) or not isinstance(right, str):
            return None
        # The parser has no NOT of its own for x NOT LIKE 'A%'.
        return _is_like(left, right) is not bool(item.args.get("negate"))
    return _is_true(type(item), left, right)


def _is_like(text: str, pattern: str) -> bool:
    """Compare as LIKE does, for which Pinot ignores upper and lower case."""
    names = re.sub(r"\\?[%_]|[*?[]", lambda sign: _WILD[sign[0]], pattern)
    return re.match(translate(names), text, re.IGNORECASE) is not None


def _is_true(
    kind: type[exp.Expr], left: Value | None, right: Value | None
) -> bool | None:
    if left is None or right is None or type(left) is not type(right):
        return None
    return _COMPARE[kind](left, right)


def replaced(node: exp.Expr) -> tuple[exp.Expr, exp.Expr | None]:
    """Split COALESCE(x, 0) into x and 0, and leave all else as it is."""
    call = node.unnest()
    if is_call(call, "COALESCE") and len(call.expressions) > 1:
        return call.expressions[0], call.expressions[1]
    return node, None


def _misread(conditions: Sequence[exp.Expr], view: View) -> dict[str, str]:
    """Say for each column how a comparison misreads a missing value.

    What NULL doesn't do here says more than that a range lets these rows in.
    """
    ranges: dict[str, str] = {}
    others: dict[str, str] = {}
    parts = [part for item in conditions for part in _comparisons(item, view)]
    for item, is_turned, is_choice, right in parts:
        name, node, (now, meant) = _compared(item, view) or ("", item, (0, 0))
        if now == meant or name in right:
            continue
        words = view.words(node)
        if meant == 0.5:
            # A condition for all rows also settles those that are only a choice.
            if bool(now) != is_turned and not (is_choice and name in ranges):
                ranges[name] = words.say(
                    f"The condition on {words.name} would also let {words.rows} in",
                    _place(item, words, is_turned=is_turned, is_choice=is_choice),
                )
        elif not isinstance(item, exp.Is):
            others.setdefault(name, about_coalesce(words))
        elif isinstance(item.parent, exp.Not):
            others[name] = words.say(
                f"{words.name} IS NOT NULL would also be true for {words.rows}",
                f"Write {words.present} instead.",
            )
        else:
            others[name] = words.say(
                f"{words.name} IS NULL would not be true for {words.rows}",
                f"Write {words.missing} instead.",
            )
    return ranges | others


def _comparisons(
    item: exp.Expr,
    view: View,
    is_turned: bool = False,
    is_choice: bool = False,
    right: AnySet[str] = frozenset(),
) -> Iterator[tuple[exp.Expr, bool, bool, AnySet[str]]]:
    """List the parts of a condition that AND, OR and NOT join.

    With each one comes whether NOT turns it around, whether the condition can hold
    without it, as on one side of an OR, and the columns that something around it
    already gets right.
    """
    item = item.unnest()
    if inner := _tested(item):
        test, is_true = inner
        is_turned = is_turned if is_true else not is_turned
        yield from _comparisons(test, view, is_turned, is_choice, right)
    elif isinstance(item, exp.And | exp.Or):
        sign = -1 if is_turned else 1
        right = right | {
            name
            for name, answers in _answers(item, view).items()
            if all(0 <= sign * (meant - now) < 1 for now, meant in answers)
        }
        is_either = is_choice or isinstance(item, exp.And) == is_turned
        for part in item.flatten():
            yield from _comparisons(part, view, is_turned, is_either, right)
    else:
        yield item, is_turned, is_choice, right


def _place(item: exp.Expr, words: Words, *, is_turned: bool, is_choice: bool) -> str:
    """Say what a range needs next to it, and where, so that nothing else loses rows."""
    if is_choice:
        more = f"OR {words.missing}" if is_turned else f"AND {words.present}"
        return f"Write ({item.sql()} {more}) in its place."
    around = item.find_ancestor(exp.If, *_CLAUSES, exp.Select)
    if isinstance(around, exp.If):
        return f"Put WHEN {words.missing} THEN … in front of that WHEN."
    clause = f" to that {around.key.upper()}" if isinstance(around, _CLAUSES) else ""
    if isinstance(around, exp.Having) and not item.find(exp.Anonymous):
        # This is about the key of a group, and IS NOT NULL may not work in HAVING.
        clause = " to WHERE"
    return f"Add the condition {words.present}{clause}."


def about_coalesce(words: Words) -> str:
    """Say that COALESCE finds no missing value, and what does."""
    return words.say(
        f"COALESCE would change nothing in {words.rows}",
        f"Write CASE WHEN {words.missing} THEN … ELSE {words.quoted} END instead.",
    )


def leaves_out(select: exp.Select, column: Column) -> bool:
    """Tell whether a WHERE leaves out the rows that have the default of a column."""
    name = column.name.lower()
    view = table_view(select, {name: (column, "")})
    return name in judge(conditions_of(select.args.get("where")), view).gone


def by_name(defaults: Iterable[tuple[Column, str]]) -> dict[str, tuple[Column, str]]:
    """Look up the columns with a default that isn't a value.

    If that is less than any value, it is also what MAX gives for a group without any.
    Nothing but the default marks such a group.
    """
    found = {column.name.lower(): (column, rule) for column, rule in defaults if rule}
    return found | {
        f"max({name})": (replace(column, stores_nulls=False), rule)
        for name, (column, rule) in found.items()
        if is_least(column)
    }


def is_least(column: Column) -> bool:
    """Tell whether the default of a column is less than any value."""
    return column.marks_missing and column.type != "STRING"


def table_view(select: exp.Select, defaults: Mapping[str, tuple[Column, str]]) -> View:
    """See the columns with a default in the one table that a query reads."""
    source = select.args["from_"].this.alias_or_name.lower()
    return View({name: name for name in defaults}, defaults, source)


def row_conditions(select: exp.Select) -> list[exp.Expr]:
    """List the conditions that each row meets, also those on the keys of its group."""
    return conditions_of(select.args.get("where")) + [
        item for item in _having(select) if not item.find(exp.Anonymous)
    ]


def group_conditions(select: exp.Select) -> list[exp.Expr]:
    """List the conditions on what is computed for a group, such as its MAX."""
    return [item for item in _having(select) if item.find(exp.Anonymous)]


def _having(select: exp.Select) -> list[exp.Expr]:
    """List the conditions of HAVING, with each output in place of its name.

    A long one would take time, since HAVING can name it many times. NULL stands for it,
    which says nothing.
    """
    having = select.args.get("having")
    if having is None:
        return []
    outputs = {
        item.alias.lower(): item.unalias() if _is_short(item) else exp.Null()
        for item in select.expressions
        if item.alias
    }

    def written(node: exp.Expr) -> exp.Expr:
        if isinstance(node, exp.Anonymous) and takes_values(node):
            # A name in an aggregate is a column's. A copy isn't looked into.
            return node.copy()
        is_name = isinstance(node, exp.Column) and not node.table
        return outputs.get(node.name.lower(), node).copy() if is_name else node

    return conditions_of(having.transform(written).this)


def _is_short(output: exp.Expr) -> bool:
    return sum(1 for _ in output.walk()) <= _LONGEST_OUTPUT


def conditions_of(node: exp.Expr | None) -> list[exp.Expr]:
    """List the conditions that all have to hold."""
    if node is None:
        return []
    node = (node.this if isinstance(node, exp.Where) else node).unnest()
    if isinstance(node, exp.And):
        return [item for part in node.flatten() for item in conditions_of(part)]
    return [node]


def truth(item: exp.Expr, judge: Callable[[exp.Expr], bool | None]) -> bool | None:
    """Tell whether a condition holds, given what holds for its parts.

    None stands for what can't be told.
    """
    item = item.unnest()
    if inner := _tested(item):
        test, is_true = inner
        holds = truth(test, judge)
        return None if holds is None else holds is is_true
    if isinstance(item, exp.And | exp.Or):
        sides = {truth(part, judge) for part in item.flatten()}
        settles = isinstance(item, exp.Or)
        if settles in sides:
            return settles
        return None if None in sides else not settles
    return judge(item)


# The parts of a statement.


def own_nodes(node: exp.Expr) -> Iterator[exp.Expr]:
    """Walk over a SELECT or a part of one, but not into its subqueries."""
    return node.walk(  # type: ignore[return-value]
        prune=lambda part: part is not node and isinstance(part, QUERIES)
    )


def calls(select: exp.Select) -> Iterator[exp.Expr]:
    """List the aggregates over values that a SELECT calls."""
    for node in own_nodes(select):
        if isinstance(node, exp.Anonymous) and takes_values(node):
            yield node


def takes_values(call: exp.Expr) -> bool:
    """Tell whether a function gives something else if a row has a default."""
    return _TAKES_VALUES.match(function_name(call)) is not None


def function_name(call: exp.Expr) -> str:
    """Return the name of a function in the form in which Pinot compares it."""
    return call.name.upper().replace("_", "")


def is_call(node: exp.Expr, name: str) -> bool:
    """Tell whether an expression calls a function."""
    return isinstance(node, exp.Anonymous) and function_name(node) == name


def handles_nonfinite(node: exp.Expr, shown: exp.Expr | None = None) -> bool:
    """Does a NaN or Infinity reach an explicit test or the given output?

    Follow only operations that keep a nonfinite input nonfinite.
    """
    while (parent := node.parent) is not None:
        if isinstance(parent, _KEEPS_NAN):
            # A number divided by Infinity is 0.
            if isinstance(parent, exp.Div) and node.arg_key == "expression":
                break
        elif isinstance(parent, exp.Cast):
            if parent.to.this not in {
                exp.DataType.Type.FLOAT,
                exp.DataType.Type.DOUBLE,
            }:
                break
        elif isinstance(parent, exp.Anonymous):
            name = function_name(parent)
            if name in {"DIV", "DIVIDE"}:
                if len(parent.expressions) != 2 or node.index != 0:
                    break
            elif name not in KEEPS_LEAST and name not in {"ABS", "SQRT"}:
                break
        else:
            break
        node = parent
    if node is shown:
        return True
    parent = node.parent
    return (
        isinstance(parent, exp.Anonymous)
        and function_name(parent) in _HANDLES_NONFINITE
        and parent.expressions[0] is node
    )


def own_columns(node: exp.Expr) -> list[exp.Column]:
    """List the columns that a SELECT or a condition names outside of subqueries."""
    return [part for part in own_nodes(node) if _is_column(part)]


def columns_in(node: exp.Expr) -> list[exp.Column]:
    """List the columns that an expression names."""
    return [column for column in node.find_all(exp.Column) if _is_column(column)]


def _is_column(node: exp.Expr) -> TypeGuard[exp.Column]:
    """Tell a column from the unit of a function, as in TIMESTAMPADD(DAY, 1, x)."""
    call = node.parent
    return isinstance(node, exp.Column) and not (
        isinstance(call, exp.Anonymous)
        and _TAKES_UNIT.fullmatch(function_name(call))
        and call.expressions[0] is node
    )


def value_like(default: Value | None, node: exp.Expr) -> Value | None:
    """Read a literal, as a number if the default is one, even if it is in quotes."""
    value = literal_value(node)
    if isinstance(default, float) and isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    return value


def plain(value: Value | None) -> Value | None:
    """Bring a stored default to the form in which literals are read here."""
    if value is None or isinstance(value, str):
        return value
    return float(value)


def literal_value(node: exp.Expr) -> Value | None:
    """Read a literal as a number or a text, or nothing if it is something else.

    A number can also be computed from others, such as 5 * 60 * 1000.
    """
    node = node.unnest()
    if compute := _COMPUTE.get(type(node)):
        left, right = literal_value(node.this), literal_value(node.expression)
        if isinstance(left, float) and isinstance(right, float):
            return compute(left, right)
        return None
    if isinstance(node, exp.Neg):
        value = literal_value(node.this)
        return -value if isinstance(value, float) else None
    if isinstance(node, exp.Cast):
        return value_like(0.0, node.this)
    if isinstance(node, exp.Column):
        return node.meta.get(GIVEN)
    if isinstance(node, exp.Boolean):
        return float(bool(node.this))
    if isinstance(node, exp.Literal) and node.is_string:
        return node.name
    if isinstance(node, exp.Literal) and math.isfinite(float(node.name)):
        return float(node.name)
    if isinstance(node, exp.Anonymous) and function_name(node) == "CONCAT":
        # This is how the server writes a text with two quotes in a row.
        texts = [literal_value(part) for part in node.expressions]
        if len(texts) == 3 and all(isinstance(text, str) for text in texts):
            return f"{texts[0]}{texts[2]}{texts[1]}"
    return None
