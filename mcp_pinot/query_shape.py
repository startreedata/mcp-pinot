"""What the shape of a query says about its answer when Pinot itself does not.

To save memory, Pinot's single-stage engine drops groups before it adds up their
totals. It also ignores some OFFSETs. Checked on Pinot 1.5.1.
"""

from collections.abc import Iterable, Iterator
from itertools import takewhile
import re

from sqlglot import exp

from .models import GroupTrimming

# How each aggregation in Pinot starts, without underscores. MINUS and MINUTE are not
# aggregations.
_AGGREGATION = re.compile(
    "COUNT|SUM|MIN(?!US|UTE)|MAX|AVG|MODE|DISTINCT|PERCENTILE|FIRSTWITHTIME"
    "|LASTWITHTIME|STDDEV|VAR|COVAR|SKEW|KURT|ANYVALUE|ARRAYAGG|LISTAGG|BOOLAND"
    "|BOOLOR|HISTOGRAM|FUNNEL|FREQUENT|IDSET|SEGMENTPARTITIONED|FOURTHMOMENT|STUNION"
    "|EXPRMIN|EXPRMAX|TIMESERIESAGGREGATE"
)


def returns_one_row(select: exp.Select) -> bool:
    """Tell whether this is an aggregation without GROUP BY, which has one row."""
    return not select.args.get("group") and selects_aggregation(select)


def selects_aggregation(select: exp.Select) -> bool:
    """Tell whether SELECT calls an aggregation."""
    return _aggregates(select.expressions)


def needs_multi_stage(select: exp.Select) -> bool:
    """Tell whether only the multi-stage engine can run this query.

    The other engine reads one table, and has subqueries only for GAPFILL.
    """
    return select.find(exp.Join, exp.Window) is not None or (
        len(list(select.find_all(exp.Select))) > 1 and not _fills_gaps(select)
    )


def ignores_offset(select: exp.Select) -> bool:
    """Tell whether the single-stage engine starts at the first row despite OFFSET."""
    offset = select.args.get("offset")
    return bool(
        offset
        and offset.expression.name.strip("0")
        and (
            not select.args.get("order")
            or select.args.get("group")
            or select.args.get("distinct")
            or returns_one_row(select)
        )
    )


def mixes_up_groups(select: exp.Select) -> bool:
    """Tell whether Pinot 1.5 and 1.6 can add values to the wrong group.

    They can when two or more keys are expressions and ORDER BY repeats all keys, also
    in a query that GAPFILL reads. Only the keys are checked, because the query option
    that avoids it changes nothing without that ORDER BY.
    https://github.com/apache/pinot/pull/19663 fixes it.
    """
    return any(
        sum(not isinstance(key, exp.Column) for key in _group_keys(part)) > 1
        for part in select.find_all(exp.Select)
    )


def group_trimming(select: exp.Select) -> GroupTrimming | None:
    """Tell how the single-stage engine can change this answer by dropping groups.

    Each server drops groups before the broker adds up their totals. The answer is safe
    without totals, and when ORDER BY starts with all of the GROUP BY columns, because
    then every server keeps the groups that come first.
    """
    # GAPFILL works on rows that a LIMIT has already cut, often that of a subquery.
    if _fills_gaps(select):
        return "before_gapfill"
    if not select.args.get("group"):
        return None
    if select.args.get("having"):
        return "before_having"
    order = select.args.get("order")
    if not _aggregates([*select.expressions, *([order] if order else [])]):
        return None
    if not order:
        return "unordered"
    keys = _group_keys(select)
    terms = _selected(select, (term.this for term in order.expressions))
    if keys and keys == set(takewhile(keys.__contains__, terms)):
        return None
    return "by_value"


def _fills_gaps(select: exp.Select) -> bool:
    return any(
        _function_name(call) == "GAPFILL" for call in select.find_all(exp.Anonymous)
    )


def _aggregates(items: Iterable[exp.Expression]) -> bool:
    """Tell whether one of these expressions calls an aggregation."""
    return any(
        isinstance(node, exp.Anonymous) and _AGGREGATION.match(_function_name(node))
        for item in items
        for node in item.walk(prune=lambda n: isinstance(n, (exp.Window, exp.Query)))
    )


def _group_keys(select: exp.Select) -> set[exp.Expression]:
    group = select.args.get("group")
    return set(_selected(select, group.expressions)) if group else set()


def _selected(
    select: exp.Select, nodes: Iterable[exp.Expression]
) -> Iterator[exp.Expression]:
    """Follow each alias or position in GROUP BY or ORDER BY to its SELECT item."""
    positions = {str(n): item for n, item in enumerate(select.expressions, start=1)}
    aliases = {item.alias: item for item in select.expressions}
    for node in nodes:
        bare = node.unnest()  # without parentheses
        if isinstance(bare, exp.Literal) and bare.is_int:
            node = positions.get(bare.name, node)
        elif isinstance(bare, exp.Column) and not bare.table:
            node = aliases.get(bare.name, node)
        yield _plain(node)


def _plain(node: exp.Expression) -> exp.Expression:
    """Copy an expression without the spelling that Pinot ignores when it compares two.

    That is an alias, parentheses, quotes, and underscores and case in function names.
    """
    copy = exp.Tuple(expressions=[node.unalias().copy()])
    for part in list(copy.walk()):
        if isinstance(part, exp.Paren):
            part.replace(part.this)
        elif isinstance(part, exp.Identifier):
            part.set("quoted", False)
        elif isinstance(part, exp.Anonymous):
            part.set("this", _function_name(part))
    return copy.expressions[0]


def _function_name(function: exp.Expr) -> str:
    """Write a function name as Pinot compares it: without case and underscores."""
    return function.name.upper().replace("_", "")
