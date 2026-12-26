"""What the column tags of a model allow, in the model itself, in SQL and per caller.

A tag closes a column in one of three ways. One that isn't usable can't be read by
anything. One above the ceiling of a caller only counts in what the owner has defined.
And with ``value_exposure: none``, rows can be counted and matched by it, but none of
its stored values comes out. docs/column-governance.md has the rules.
"""

from collections.abc import Callable, Iterator, Mapping
from functools import cached_property
import re

from sqlglot import exp

from .model import ColumnTag, Measure, Model, Sensitivity, VerifiedQuery
from .syntax import columns_in, function_name
from .templates import RESERVED, Template, slot_of

# The aggregates that return none of the values that they read. An owner can use all of
# these. A caller who writes SQL can leave a single row, and then a sum is its value.
OWNER_AGGREGATES = re.compile(
    r"(COUNT|DISTINCTCOUNT(HLL|HLLPLUS|ULL|BITMAP)?|SUM|SUMPRECISION|AVG)(MV)?"
)
CALLER_AGGREGATES = re.compile("COUNT|DISTINCTCOUNT")
# The measures that return a stored value, or one close to it.
_REVEALING = {"min", "max", "percentile_tdigest"}
_MATCHES = (exp.EQ, exp.NEQ, exp.In, exp.Is)


def read_columns(select: exp.Select) -> set[str]:
    """List the columns that SQL names, in small letters.

    An output with the name of a column counts as that column, since WHERE reads it so.
    """
    return {
        column.name.lower() for column in columns_in(select) if slot_of(column) is None
    }


def revealed(
    select: exp.Select,
    safe: re.Pattern[str],
    is_chosen: Callable[[exp.Expr], bool],
    *,
    may_match: bool = True,
) -> set[str]:
    """List the columns of which SQL shows stored values, in small letters.

    A column is not shown inside of a ``safe`` aggregate or in a condition. But whoever
    chooses the other side of a condition can find a value out, step by step.
    ``is_chosen`` tells which conditions a caller has a say in. With ``may_match``,
    these can still compare the bare column with whole values.
    """
    return {
        column.name.lower()
        for column in columns_in(select)
        if slot_of(column) is None and _shows(column, safe, is_chosen, may_match)
    }


def _shows(
    column: exp.Column,
    safe: re.Pattern[str],
    is_chosen: Callable[[exp.Expr], bool],
    may_match: bool,
) -> bool:
    node: exp.Expr = column
    is_tested = False
    while (parent := node.parent) is not None:
        is_bare = node.unnest() is column
        if isinstance(parent, exp.Predicate):
            is_match = may_match and is_bare and isinstance(parent, _MATCHES)
            if is_chosen(parent) and not is_match:
                return True
            is_tested = True
        elif isinstance(parent, exp.Where | exp.Connector | exp.Not):
            # A function can be a condition, too, such as REGEXP_LIKE(x, 'a.*').
            if not is_tested and is_chosen(node) and not (may_match and is_bare):
                return True
            is_tested = True
        if isinstance(parent, exp.Where):
            return False
        if isinstance(parent, exp.Anonymous) and safe.fullmatch(function_name(parent)):
            return False
        node = parent
    return True


def takes_parameter(node: exp.Expr) -> bool:
    """Tell whether a part of a verified query has a value that its caller gives."""
    slots = map(slot_of, node.find_all(exp.Column))
    return any(slot and slot not in RESERVED for slot in slots)


def misuses(model: Model) -> Iterator[str]:
    """List where a model goes against its own tags, except for its SQL."""
    seen: set[str] = set()
    for name in model.columns:
        if name.lower() in seen:
            yield f"columns: {name} is there twice, in another case"
        seen.add(name.lower())
    if time := model.dataset.time:
        yield from _unusable(model, time.column, "dataset.time.column")
        for bucket in time.bucket_columns:
            yield from _unusable(model, bucket.column, "dataset.time.bucket_columns")
    for item in model.dimensions:
        place = f"dimensions[{item.id}]"
        yield from _unusable(model, item.column, place)
        tag = model.tag(item.column)
        if tag is None or not tag.is_usable:
            continue
        exposure = tag.value_exposure
        if item.lookup and exposure != "live_lookup":
            yield f"{place}.lookup: the tag of {item.column} has to say live_lookup"
        if item.values is not None and exposure != "enumerated":
            yield f"{place}.values: the tag of {item.column} has to say enumerated"
        if item.value_aliases and tag.is_closed:
            yield f"{place}.value_aliases: {item.column} has value_exposure: none"
    for measure in model.measures:
        if measure.column is None:
            continue
        place = f"measures[{measure.id}]"
        yield from _unusable(model, measure.column, place)
        tag = model.tag(measure.column)
        if tag and tag.is_usable and tag.is_closed and _is_revealing(measure):
            yield (
                f"{place}: {measure.aggregation} returns a stored value, and "
                f"{measure.column} has value_exposure: none"
            )
    for query in model.verified_queries:
        for name in query.request.dimensions if query.request else ():
            dimension = model.dimension.get(name)
            tag = model.tag(dimension.column) if dimension else None
            if tag and tag.is_closed:
                yield (
                    f"verified_queries[{query.id}].request: it can't split by {name}, "
                    "which has value_exposure: none"
                )


def sql_misuses(model: Model, template: Template) -> Iterator[str]:
    """List where the SQL of a verified query goes against the tags of its model."""
    if not model.columns:
        return
    for name in sorted(read_columns(template.select)):
        yield from _unusable(model, name, "it")
    shown = revealed(template.select, OWNER_AGGREGATES, takes_parameter)
    for name in sorted(shown):
        tag = model.tag(name)
        if tag and tag.is_usable and tag.is_closed:
            yield f"it shows values of {name}, which has value_exposure: none"


def _unusable(model: Model, column: str, place: str) -> Iterator[str]:
    tag = model.tag(column)
    if tag and not tag.is_usable:
        yield f"{place}: the tag of {column} says that nothing can use it"


def _is_revealing(measure: Measure) -> bool:
    return measure.aggregation in _REVEALING


def conflicts(model: Model, other: Model) -> list[str]:
    """List the columns that another model of the table tags in another way."""
    if model.dataset.table.lower() != other.dataset.table.lower():
        return []
    return [
        name
        for name, tag in other.columns.items()
        if (own := model.tag(name)) is None or _effect(own) != _effect(tag)
    ]


def _effect(tag: ColumnTag) -> tuple[object, ...]:
    """Say what a tag means, however it is written: defaults and order don't matter."""
    return tag.is_usable, tag.sensitivity, tag.value_exposure, frozenset(tag.classes)


def within(
    model: Model, templates: Mapping[str, Template], ceiling: Sensitivity
) -> Model | None:
    """Return what a caller may see of a model, or nothing if its time is above that.

    What is above the ceiling looks like something that the model doesn't have. The
    definitions of the owner can still filter by such a column, and count or add it up.
    In the result, its tag says that it isn't usable, so SQL can't name it.
    """
    above = {
        name
        for name, tag in model.tags.items()
        if tag.is_usable and not tag.is_within(ceiling)
    }
    if not above:
        return model
    if time := model.dataset.time:
        times = {time.column, *(item.column for item in time.bucket_columns)}
        if above & {name.lower() for name in times}:
            return None
    hidden = {item.id for item in model.dimensions if item.column.lower() in above}
    lost = {
        metric.id
        for metric in model.metrics
        for name in model.measures_of(metric)
        if _is_revealing(measure := model.measure[name])
        and (measure.column or "").lower() in above
    }
    queries = [
        query
        for query in model.verified_queries
        if not _is_beyond(query, templates.get(query.id), above, hidden, lost)
    ]
    rules = []
    for rule in model.rules:
        about = [name for name in rule.applies_to if name not in hidden | lost]
        # Without a name, a rule would be about everything.
        if about or not rule.applies_to:
            rules.append(rule.model_copy(update={"applies_to": about}))
    found = model.model_copy(
        update={
            "columns": {
                name: tag.model_copy(update={"usable": False})
                if name.lower() in above
                else tag
                for name, tag in model.columns.items()
            },
            "dimensions": [
                item.model_copy(update={"hidden": True}) if item.id in hidden else item
                for item in model.dimensions
            ],
            "metrics": [item for item in model.metrics if item.id not in lost],
            "verified_queries": queries,
            "rules": rules,
        }
    )
    # The copy also has what was computed from the parts that are gone.
    for name, value in vars(Model).items():
        if isinstance(value, cached_property):
            vars(found).pop(name, None)
    # An answer still names the model file that it comes from.
    vars(found)["hash"] = model.hash
    return found


def _is_beyond(
    query: VerifiedQuery,
    template: Template | None,
    above: set[str],
    hidden: set[str],
    lost: set[str],
) -> bool:
    """Tell whether a verified query shows what is above a ceiling, or asks for it."""
    names = {item.dimension for item in query.parameters}
    if query.request is not None:
        names |= {*query.request.dimensions, *query.request.metrics}
    if names & (hidden | lost):
        return True
    return template is not None and bool(
        above
        & revealed(template.select, OWNER_AGGREGATES, takes_parameter, may_match=False)
    )
