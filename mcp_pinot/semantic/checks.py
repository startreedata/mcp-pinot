"""Try a model on its table, to find the mistakes that only the data shows."""

from collections.abc import (
    Callable,
    Collection,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from dataclasses import dataclass
from functools import partial

import requests

from .answers import number
from .binding import Bound, BoundDimension, BoundTime, condition
from .conditions import Condition, present, tells_missing
from .expressions import Name, Operation
from .findings import Findings
from .model import Metric, Model, ModelFilter, Parameter, VerifiedQuery
from .physical import Column, Value, coerce, literal, quote, shown_value
from .question import settle_time
from .request import (
    LONGEST_TEXT,
    Filter,
    ParameterValue,
    QueryRequest,
    TimeRange,
    TimeSpec,
    VerifiedRequest,
)
from .resolver import listed
from .results import Result, build
from .service import UNREACHABLE, Service
from .slips import compared_texts, slips
from .source import CheckFailedError, Session, alike
from .terms import MISSING, fold
from .timeline import (
    DAY,
    GRAIN_MS,
    HOUR,
    UTC,
    Grain,
    bucket_start,
    format_instant,
    parse_instant,
    shift,
)

# What a draft from ``init`` has where its owner should write something.
TODO = "TODO"
_PERCENT = {"%", "pct", "percent", "percentage"}
_TOO_MANY = {"GROUP_BUDGET_EXCEEDED", "SKETCH_STATE_EXCEEDED"}
# How many values one query compares, and how many a search for an example looks at.
_COMPARED, _EXAMPLES = 1000, 20
# A number of seconds that is read as milliseconds lies in these first weeks of 1970.
_FIRST_WEEKS = 60 * DAY
# With fewer rows, all of their times can be at the start of an hour by chance.
_ENOUGH = 20
_MOST_UNITS = 10_000


@dataclass(frozen=True, slots=True)
class Finding:
    """Something to look at in a model. An error gives wrong numbers, or none."""

    place: str
    text: str
    is_error: bool = True


def check(service: Service, model: Model) -> Iterator[Finding]:
    """Try every part of a model on its table."""
    yield from unfinished(model)
    table = model.dataset.table
    if not service.source.pinot.is_table_visible(table):
        text = f"the table filter leaves out {table}, so the server doesn't show it"
        yield Finding("dataset", text)
        return
    bound = service.session(model.id).bound
    if bound.problem:
        yield Finding("dataset", bound.problem)
    if bound.table.columns:
        for place, problem in bound.problems.items():
            yield Finding(place, problem)
    if bound.problem:
        return
    yield from _takes_missing(bound)
    yield from _hides_missing(bound)
    try:
        found, has_rows = _first_look(service.session(model.id))
    except CheckFailedError as error:
        found, has_rows = [_stopped(error)], False
    yield from found
    if not has_rows:
        return
    told: set[Finding] = set()
    steps: list[Callable[[Session], Iterator[Finding]]] = [
        _time,
        *(partial(_values, name=name) for name in bound.dimensions),
        *(
            partial(_texts, name=name, named=named)
            for name, named in _written(bound).items()
        ),
        _measures,
        _verified_sql,
        partial(_requests, service=service),
    ]
    for step in steps:
        # What goes wrong in one step hides nothing that another one finds.
        try:
            for finding in step(service.session(model.id)):
                if finding not in told:
                    yield finding
                told.add(finding)
        except CheckFailedError as error:
            if (finding := _stopped(error)) not in told:
                yield finding
            told.add(finding)


def _stopped(error: CheckFailedError) -> Finding:
    return Finding("dataset", f"a check could not run: {error.reason.message}")


def trouble(error: Exception) -> str:
    """Say why nothing came from Pinot that a command can use."""
    if isinstance(error, requests.exceptions.InvalidJSONError):
        return (
            "The answer isn't what Pinot's controller sends. Check the address in "
            "PINOT_CONTROLLER_URL."
        )
    response = getattr(error, "response", None)
    if response is None:
        return f"Pinot can't be reached: {error}"
    text = f"Pinot answered with HTTP {response.status_code} at {response.url}."
    if response.status_code in {401, 403}:
        text += " The PINOT_* settings have no credentials with the right to read that."
    elif response.status_code == 404:
        asked = "BROKER" if str(response.url).endswith("/query/sql") else "CONTROLLER"
        text += f" Check the address in PINOT_{asked}_URL."
    return text


def unfinished(model: Model) -> Iterator[Finding]:
    """List the texts that the owner of a draft still has to write."""
    texts = {"owner": model.owner, "description": model.description}
    texts |= {f"metrics[{item.id}]": item.description for item in model.metrics}
    texts |= {f"dimensions[{item.id}]": item.description for item in model.dimensions}
    for place, text in texts.items():
        if text.strip().startswith(TODO):
            is_error = model.status == "approved"
            yield Finding(place, f"still says {TODO}", is_error)


def _conditions(bound: Bound) -> Iterator[tuple[str, BoundDimension, Condition]]:
    """Read the filters that the owner wrote. The others are problems already."""
    filters: list[tuple[str, ModelFilter | Filter]] = [
        (f"dataset.default_filters[{item.id}]", item)
        for item in bound.model.dataset.default_filters
    ]
    for measure in bound.model.measures:
        filters += [
            (f"measures[{measure.id}].filters", item) for item in measure.filters
        ]
    for query in bound.model.verified_queries:
        saved = query.request.filters if query.request else []
        filters += [(f"verified_queries[{query.id}].request", item) for item in saved]
    for place, item in filters:
        dimension = bound.dimensions.get(item.dimension)
        if dimension is None:
            continue
        try:
            yield place, dimension, condition(dimension, item)
        except ValueError:
            continue


def _takes_missing(bound: Bound) -> Iterator[Finding]:
    for place, dimension, found in _conditions(bound):
        if found.takes_missing:
            column = dimension.column
            yield Finding(
                place,
                f"rows without a value pass, too, because {column.name} stores them "
                f"as {shown_value(column.default)}",
                is_error=False,
            )


def _hides_missing(bound: Bound) -> Iterator[Finding]:
    """List the columns that don't show which rows have no value."""
    dimensions = {f"dimensions[{name}]": it for name, it in bound.dimensions.items()}
    places = {item.column: place for place, item in dimensions.items()}
    if bound.time:
        places[bound.time.column] = "dataset.time"
    for column, place in places.items():
        if column.hides_default and not column.stores_nulls:
            yield Finding(
                place,
                f"nobody can tell which rows have no value, because {column.name} "
                f"stores them as {shown_value(column.default)}, and keeps no null "
                "vector",
                is_error=False,
            )
    for place, item in dimensions.items():
        if item.spec.null_label and not item.column.marks_missing:
            yield Finding(
                f"{place}.null_label",
                "only filters know it. Results don't show it, because "
                f"{item.column.name} stores a missing value as "
                f"{shown_value(item.column.default)}, which can also be a real value",
                is_error=False,
            )


def _first_look(session: Session) -> tuple[list[Finding], bool]:
    """Find the rows that no question counts, and tell whether there are others."""
    bound, time = session.bound, session.bound.time
    odd = _odd_times(time, session.now) if time else {}
    rules = [*odd.values()]
    if bound.default_conditions:
        rules.append(" AND ".join(bound.default_conditions))
    items = [f"COUNT(*) FILTER (WHERE {rule})" for rule in rules]
    total, *counts = session.count(["COUNT(*)", *items], ())
    if not total:
        text = "the table has no rows, so nothing can be tried"
        return [Finding("dataset", text)], False
    seen = session.seen()
    if time and (seen is None or seen.latest is None):
        text = f"none of its {total} rows has a time up to now, so nothing can be tried"
        return [Finding("dataset", text)], False
    found = [
        Finding("dataset.time", f"{count} of {total} rows have {what}", is_error=False)
        for what, count in zip(odd, counts, strict=False)
        if count
    ]
    if bound.default_conditions and not counts[-1]:
        text = "no row passes all of them, so every number would be empty"
        return [*found, Finding("dataset.default_filters", text)], False
    return found, True


def _odd_times(time: BoundTime, now: int) -> dict[str, str]:
    """Write a condition for each kind of time that can't be right."""
    column, edge = time.column, time.clock.edge
    name, has_time = quote(column.name), present(column)
    early = [f"{name} >= 0", f"{name} < {edge(_FIRST_WEEKS)}", has_time]
    rules = {
        "a time after now, so no range has them yet": f"{name} >= {edge(now + DAY)}",
        f"a time in the first weeks of 1970. Check that {column.name} counts "
        f"{time.clock.unit.lower()}": " AND ".join(filter(None, early)),
    }
    if has_time:
        rules["no time, so no range has them"] = f"NOT ({has_time})"
    return rules


def _time(session: Session) -> Iterator[Finding]:
    """Check what the model says about the time column."""
    seen, bound = session.seen(), session.bound
    time = bound.time
    if time is None or seen is None or seen.latest is None:
        return
    spec = time.spec
    if time.unit >= HOUR and not (
        bound.table.is_realtime
        or spec.batch_grain
        or spec.completeness_lag
        or spec.complete_through == "clock"
    ):
        unit = time.grains[0]
        yield Finding(
            "dataset.time",
            f"the newest {unit} counts as complete as soon as it has one row. If the "
            "table is loaded in whole batches, say so with batch_grain, such as "
            f"{unit}. If not, say with completeness_lag how late rows can arrive",
            is_error=False,
        )
    name, edge = quote(time.column.name), time.clock.edge
    if spec.resolution:
        start = bucket_start(seen.latest, spec.resolution, UTC)
        rules = [
            f"{name} > {edge(start)}",
            f"{name} < {edge(start + GRAIN_MS[spec.resolution])}",
            time.has_time,
        ]
        [between] = session.count(["COUNT(*)"], rules)
        if between:
            yield Finding(
                "dataset.time.resolution",
                f"{time.column.name} has finer times than one per {spec.resolution}",
            )
    elif time.unit < HOUR:
        yield from _only_starts(session, time, seen.latest)
    yield from _buckets(session, time, seen.latest)


def _only_starts(session: Session, time: BoundTime, latest: int) -> Iterator[Finding]:
    """Find a column that can hold any time, but has only the starts of days or hours.

    Its newest day never counts as complete, and other zones split it into wrong days.
    """
    name, edge = quote(time.column.name), time.clock.edge
    end = bucket_start(latest, "day", UTC) + DAY
    first = end - 7 * DAY
    items = ["COUNT(*)"]
    units: tuple[Grain, ...] = ("day", "hour")
    for unit in units:
        starts = [str(edge(start)) for start in range(first, end, GRAIN_MS[unit])]
        items.append(f"COUNT(*) FILTER (WHERE {name} IN ({', '.join(starts)}))")
    week = [f"{name} >= {edge(first)}", f"{name} < {edge(end)}", time.has_time]
    total, *counts = session.count(items, week)
    for unit, count in zip(units, counts, strict=True):
        if count == total >= _ENOUGH:
            yield Finding(
                "dataset.time",
                f"{time.column.name} only holds starts of UTC {unit}s, so say "
                f"resolution: {unit}",
                is_error=False,
            )
            return


def _buckets(session: Session, time: BoundTime, latest: int) -> Iterator[Finding]:
    """Hold the columns with buckets against the time, in the newest bucket and in all.

    Queries leave a column out if its first or last value is wrong, so that is only a
    warning. They can't know of a wrong one in between.
    """
    place = "dataset.time.bucket_columns"
    name, edge = quote(time.column.name), time.clock.edge
    fitting = session.fitting_buckets(time) if time.buckets else ()
    for grain, column in time.buckets.items():
        if column.clock is None:
            continue
        start = bucket_start(latest, grain, UTC)
        end = shift(start, 1, grain, UTC)
        inside = f"({name} >= {edge(start)} AND {name} < {edge(end)})"
        held = f"{quote(column.name)} = {column.clock.edge(start)}"
        times, buckets, both = session.count(
            [
                f"COUNT(*) FILTER (WHERE {inside})",
                f"COUNT(*) FILTER (WHERE {held})",
                f"COUNT(*) FILTER (WHERE {inside} AND {held})",
            ],
            [f"({inside} OR {held})", time.has_time],
        )
        if not times == buckets == both:
            yield Finding(
                place,
                f"{column.name} does not hold the start of the UTC {grain} of "
                f"{time.column.name}: in the {grain} from {format_instant(start)}, "
                f"{both} of {max(times, buckets)} rows agree",
            )
        elif session.bound.table.is_upsert:
            text = f"{column.name} isn't used, because the table has upserts"
            yield Finding(place, text, is_error=False)
        elif grain not in fitting:
            yield Finding(
                place,
                f"{column.name} isn't used, because its first or its last value isn't "
                f"the {grain} of the first or last {time.column.name}. Fill it in "
                "older rows, too",
                is_error=False,
            )


def _values(session: Session, name: str) -> Iterator[Finding]:
    """Compare the values that the model has for a dimension with the stored ones."""
    bound = session.bound
    dimension = bound.dimensions[name]
    column = dimension.column
    if column.type == "TIMESTAMP":
        return
    named: dict[str, Collection[Value]] = {}
    filters: dict[str, str] = {}
    for place, other, found in _conditions(bound):
        if other is dimension and found.op in {"eq", "ne", "in", "not_in"}:
            named[place] = [*named.get(place, ()), *found.values]
            filters[place] = found.sql
    for alias in dimension.spec.value_aliases:
        place = f"dimensions[{name}].value_aliases[{alias}]"
        named[place] = dimension.aliases[fold(alias)]
    place = f"dimensions[{name}].values"
    every = named | {place: dimension.values or ()}
    yield from _unknown(session, column, every)
    yield from _like_null(session, column, every)
    yield from _uncovered(session, column, named, filters)
    if dimension.values:
        yield from _unlisted(session, dimension)
    yield from _shadowed(session, dimension)


def _texts(
    session: Session, name: str, named: Mapping[str, Collection[Value]]
) -> Iterator[Finding]:
    """Compare the texts that verified SQL has for a column with the stored ones."""
    column = session.bound.table.columns[name]
    yield from _unknown(session, column, named)
    yield from _uncovered(session, column, named, {})


def _written(bound: Bound) -> dict[str, dict[str, list[Value]]]:
    """Collect the texts that verified SQL compares with each column, by their place."""
    found: dict[str, dict[str, list[Value]]] = {}
    for query, template in bound.templates.items():
        for name, text in compared_texts(template.select):
            column = bound.table.columns.get(bound.table.misspelled(name) or "")
            # Whoever writes the default, or an empty text, means rows without a value.
            if column and column.type == "STRING" and text not in {"", column.default}:
                places = found.setdefault(column.name, {})
                places.setdefault(f"verified_queries[{query}]", []).append(text)
    return found


def _unknown(
    session: Session, column: Column, named: Mapping[str, Collection[Value]]
) -> Iterator[Finding]:
    """List the values that no row has. ``named`` has the values of each place."""
    values = list(dict.fromkeys(value for some in named.values() for value in some))
    known: set[Value] = set()
    most = session.broker_rules().rows
    for first in range(0, len(values), _COMPARED):
        part = tuple(values[first : first + _COMPARED])
        rule = Condition(column, "in", part).sql
        # A row can have several values, and then the others come back, too.
        found, is_all = session.distinct(column, [rule], most, keep=False)
        known |= {coerce(value, column.type) for value in found}
        if not is_all:
            return
    for place, some in named.items():
        # One line is enough for a value that has several places.
        if missing := dict.fromkeys(value for value in some if value not in known):
            text = f"no row of {column.name} has {listed(map(_quoted, missing))}"
            yield Finding(place, text, is_error=False)
            known.update(missing)


def _uncovered(
    session: Session,
    column: Column,
    named: Mapping[str, Collection[Value]],
    filters: Mapping[str, str],
) -> Iterator[Finding]:
    """List the stored values that are other spellings of a named one.

    Pinot takes them for other values, so what the model says about one of them doesn't
    hold for their rows. ``filters`` has the condition of each place that is a filter.
    """
    if column.type != "STRING":
        return
    texts = list({str(value): None for some in named.values() for value in some})
    stored: dict[str, None] = {}
    for first in range(0, len(texts), _EXAMPLES):
        rule = alike(column, texts[first : first + _EXAMPLES])
        found, _ = session.distinct(column, [rule], _COMPARED, keep=False)
        stored |= dict.fromkeys(map(str, found))
    defaults = session.bound.default_conditions
    for place, some in named.items():
        # What a default filter leaves out only matters to that filter itself.
        rules = [rule for rule in defaults if rule != filters.get(place)]
        for key, value in {fold(str(value)): value for value in some}.items():
            others = sorted({text for text in stored if fold(text) == key} - {*some})
            if not others:
                continue
            rule = Condition(column, "in", tuple(others)).sql
            if session.count(["COUNT(*)"], [*rules, rule]) != [0]:
                text = (
                    f"{column.name} has rows with {listed(map(repr, others))}, which "
                    f"{value!r} doesn't cover"
                )
                yield Finding(place, text, is_error=False)


def _like_null(
    session: Session, column: Column, named: Mapping[str, Collection[Value]]
) -> Iterator[Finding]:
    """List the texts such as NULL, if the owner can also mean rows without a value."""
    texts = [
        (place, value)
        for place, values in named.items()
        for value in dict.fromkeys(values)
        if fold(str(value)) == MISSING and value != column.default
    ]
    if not texts or not tells_missing(column):
        return
    [count] = session.tally([Condition(column, "in", (), missing=True)], ())
    for place, text in texts if count else ():
        yield Finding(
            place,
            f"{text!r} is a text like any other here. There are also {count} rows "
            f"without a value, which a filter calls {MISSING}",
            is_error=False,
        )


def _unlisted(session: Session, dimension: BoundDimension) -> Iterator[Finding]:
    """List what the list in the model lacks of the values in rows that count."""
    column = dimension.column
    others = Condition(column, "not_in", tuple(dimension.values or ()), missing=True)
    rules = [others.sql, *session.bound.default_conditions]
    found, is_all = session.distinct(column, rules, _COMPARED, keep=False)
    if found:
        more = "" if is_all else ", and there are more"
        yield Finding(
            f"dimensions[{dimension.spec.id}].values",
            f"{column.name} also has {listed(map(_quoted, found))}{more}",
            is_error=False,
        )


def _shadowed(session: Session, dimension: BoundDimension) -> Iterator[Finding]:
    """List the names for values, or for no value, that are stored values, too."""
    if dimension.column.type != "STRING":
        return
    names = dict(dimension.aliases)
    if dimension.spec.null_label:
        names[fold(dimension.spec.null_label)] = ()
    if not names:
        return
    for name, spellings in session.spellings(dimension, names).found.items():
        others = [value for value in spellings if value not in names[name]]
        if others:
            place = f"dimensions[{dimension.spec.id}]"
            yield Finding(
                place,
                f"{name!r} stands for something else, but it is also stored, as "
                f"{listed(map(repr, others))}. Those rows can't be asked for",
            )


def _quoted(value: object) -> str:
    return repr(value) if isinstance(value, str) else shown_value(value)  # type: ignore[arg-type]


def _measures(session: Session) -> Iterator[Finding]:
    """List the measures that count nothing at all, or not what they seem to."""
    bound = session.bound
    rules: list[tuple[str, str, str]] = []
    for item in bound.measures.values():
        place = f"measures[{item.spec.id}]"
        if (percentile := item.spec.percentile or 100) < 1:
            text = (
                f"percentile {percentile:g} is almost the smallest value. The number "
                f"goes up to 100, such as {100 * percentile:g}"
            )
            yield Finding(place, text, is_error=False)
        if item.matching:
            rules.append((place, item.matching, "no row matches its filters"))
        if item.column is None:
            continue
        text = f"no row has a value of {item.column.name}"
        has_value = item.has_value or present(item.column)
        if not has_value and item.column.default is not None:
            default = literal(item.column.default, item.column.type)
            has_value = f"{quote(item.column.name)} <> {default}"
            text += f" other than {default}, which Pinot stores for a missing one"
        rule = " AND ".join(filter(None, (item.matching, has_value)))
        if rule:
            rules.append((place, rule, text))
    empty: set[str] = set()
    for first in range(0, len(rules), _EXAMPLES):
        some = rules[first : first + _EXAMPLES]
        items = [f"COUNT(*) FILTER (WHERE {rule})" for _, rule, _ in some]
        counts = session.count(items, bound.default_conditions)
        for (place, _, text), count in zip(some, counts, strict=True):
            if not count and place not in empty:
                empty.add(place)
                yield Finding(place, text, is_error=False)


def _verified_sql(session: Session) -> Iterator[Finding]:
    """List where verified SQL goes against the rest of its model."""
    bound = session.bound
    for query in bound.model.verified_queries:
        if query.id in bound.templates:
            for text in slips(bound, query, session.now):
                yield Finding(f"verified_queries[{query.id}]", text, is_error=False)


def _requests(session: Session, service: Service) -> Iterator[Finding]:
    """Ask for every metric, dimension, grain and verified query once."""
    bound, model = session.bound, session.bound.model
    metrics = [item for item in model.metrics if bound.usable("metrics", item.id)]
    if not metrics:
        return
    whole, *_ = _ranges(session, None)
    first = [metrics[0].id]
    for item in metrics:
        place, result = f"metrics[{item.id}]", _ask(service, model, [item.id], whole)
        yield from _judged(place, result)
        [[value]] = result.content.get("rows") or [[None]]
        if value is not None and (reason := _misread(item, value)):
            yield Finding(place, f"is {value:.4g}, and {reason}", is_error=False)
    for name, dimension in bound.dimensions.items():
        # A time is only for filters, and one with many values can still be a filter.
        is_shown = not (dimension.spec.hidden or dimension.is_closed)
        if is_shown and dimension.column.type != "TIMESTAMP":
            result = _ask(service, model, first, whole, [name])
            yield from _judged(f"dimensions[{name}]", result, _TOO_MANY)
    for grain in bound.time.grains if bound.time else ():
        for time in _ranges(session, grain)[:1]:
            result = _ask(service, model, first, time)
            yield from _judged(f"dataset.time, by {grain}", result)
    for query in model.verified_queries:
        if bound.usable("verified_queries", query.id):
            yield from _run(service, query, model)


def _misread(metric: Metric, value: float) -> str:
    """Say why the value of a ratio would be read wrongly, or nothing if it wouldn't."""
    if metric.unit == "ratio" and value > 1:
        return "the share of a part in its whole is at most 1"
    tree = metric.tree
    is_share = (
        isinstance(tree, Operation)
        and tree.sign == "/"
        and isinstance(tree.left, Name)
        and isinstance(tree.right, Name)
        and metric.scale == 1
        and value <= 1
    )
    if is_share and metric.unit.lower() in _PERCENT:
        return f"a ratio is a share of 1. For {metric.unit}, add scale: 100"
    return ""


def _ranges(session: Session, grain: Grain | None) -> list[TimeSpec]:
    """Choose a short range that the policy allows for a grain, and the longest one.

    There is none if the policy allows less than the grain itself. If the table has no
    whole day yet, the longest one starts with its first row.
    """
    time, policy = session.bound.time, session.bound.model.policy
    if time is None:
        return [TimeSpec()]
    longest = policy.longest_range(grain)
    lengths = GRAIN_MS | {"month": 31 * DAY}
    least = max(lengths[grain] if grain else 0, time.unit)
    names: tuple[Grain, ...] = ("hour", "day", "week", "month")
    units = [name for name in names if least <= lengths[name] <= longest]
    coverage = session.coverage()
    ranges: list[dict[str, object]] = []
    if units:
        short = "day" if grain is None and "day" in units else units[0]
        unit: Grain = "day" if longest >= DAY else "hour"
        count = min(longest // GRAIN_MS[unit], _MOST_UNITS)
        ranges = [{"last": 1, "unit": short}, {"last": count, "unit": unit}]
        if coverage and coverage.earliest is not None:
            began = coverage.earliest - coverage.earliest % time.unit
            whole = bucket_start(coverage.through, unit, time.zone)
            if whole <= began < coverage.through:
                ranges[1] = {"start": format_instant(began)}
    elif (grain is None or least <= longest) and coverage:
        # The policy allows less than an hour.
        ends = coverage.through - longest, coverage.through
        first, last = (format_instant(end - end % time.unit) for end in ends)
        ranges = [{"start": first, "end": last}]
    return [
        TimeSpec(range=TimeRange.model_validate(chosen), grain=grain or "total")
        for chosen in ranges
    ]


def _ask(
    service: Service,
    model: Model,
    metrics: Sequence[str],
    time: TimeSpec,
    dimensions: Sequence[str] = (),
) -> Result:
    request = QueryRequest(
        dataset=model.id,
        metrics=metrics,
        dimensions=dimensions,
        time=time,
        limit=1,
    )
    return _answered(partial(service.query_metrics, request))


def _answered(ask: Callable[[], Result]) -> Result:
    """Ask something, and take an HTTP error for an answer without numbers.

    Pinot sends one for some SQL that it can't run.
    """
    try:
        return ask()
    except UNREACHABLE as error:
        if getattr(error, "response", None) is None:
            raise
        findings = Findings()
        findings.refuse("BROKER_EXCEPTION", trouble(error))
        return build("refused", findings)


def _run(service: Service, query: VerifiedQuery, model: Model) -> Iterator[Finding]:
    """Run a verified query with values that it could get."""
    place = f"verified_queries[{query.id}]"
    session = service.session(model.id)
    grain = query.request.time.grain if query.request else "total"
    ranges = _ranges(session, None if grain == "total" else grain)
    if not ranges:
        text = (
            f"it splits by {grain}, and the policy allows less than a whole one, so it "
            "isn't tried"
        )
        yield Finding(place, text, is_error=False)
        return
    needed = [item for item in query.parameters if item.required]
    values = []
    for parameter in needed:
        value = _example(session, parameter, ranges[-1])
        if value is None:
            text = f"parameter {parameter.name}: there is no value to try it with"
            yield Finding(place, text, is_error=False)
            return
        values.append(ParameterValue(name=parameter.name, values=[value]))
    results = []
    for time in ranges:
        request = VerifiedRequest(
            dataset=model.id,
            id=query.id,
            parameters=values,
            time=time.range,
            limit=1,
        )
        results.append(_answered(partial(service.run_verified_query, request)))
        if not _is_empty(results[-1]):
            break
    yield from _judged(place, results[0])
    # A few values that don't go together may well find nothing.
    if len(needed) > 1 or any(item.type for item in needed):
        return
    if all(map(_is_empty, results)) and _has_complete_rows(session):
        time_text = results[-1].content.get("time", {}).get("text", "")
        where = f" in {time_text}" if time_text else ""
        yield Finding(place, f"it finds nothing{where}", is_error=False)


def _has_complete_rows(session: Session) -> bool:
    """Tell whether a query can find a row, which none does before its time counts."""
    coverage = session.coverage()
    first = coverage.earliest if coverage else None
    return coverage is None or first is None or first < coverage.through


def _is_empty(result: Result) -> bool:
    """Tell whether an answer has no rows, or a single one that has only zeros."""
    content = result.content
    return content["status"] == "complete" and not any(
        cell if isinstance(cell, str) else number(cell) or cell is True
        for row in content["rows"]
        for cell in row
    )


def _example(session: Session, parameter: Parameter, time: TimeSpec) -> str | None:
    """Pick a value for a parameter: the smallest number, or a value that exists.

    That one has others below and above it, if there are any, because the SQL can ask
    for the rows on either side.
    """
    if parameter.dimension is None:
        return str(parameter.limits[0])
    column = session.bound.dimensions[parameter.dimension].column
    settle_time(session, TimeSpec(range=time.range), "", Findings(), ("time",))
    rules = [*session.near, *session.bound.default_conditions, present(column)]
    kept = [rule for rule in rules if rule]
    if column.type == "TIMESTAMP":
        return _middle_time(session, column, kept)
    values, _ = session.distinct(column, kept, _EXAMPLES, keep=False)
    texts = [
        text
        for text in map(str, values)
        if len(text) <= LONGEST_TEXT and fold(text) not in {"", MISSING}
    ]
    return texts[len(texts) // 2] if texts else None


def _middle_time(session: Session, column: Column, rules: Sequence[str]) -> str | None:
    """Pick the first time that a row has in the later half of all times of a column.

    Pinot writes a time in the zone of its server, so this reads them as numbers.
    """
    name = quote(column.name)
    # From there on, a time only says that something has no end.
    kept = [*rules, f"{name} < {parse_instant('9999-12-31', UTC)}"]
    [total] = session.count(["COUNT(*)"], kept)
    if not total:
        return None
    first, last = session.count([f"MIN({name})", f"MAX({name})"], kept)
    middle = (first + last + 1) // 2
    [found] = session.count([f"MIN({name})"], [*kept, f"{name} >= {middle}"])
    return format_instant(found)


def _judged(
    place: str, result: Result, fine: Collection[str] = ()
) -> Iterator[Finding]:
    """Turn an answer without numbers into an error, except for some reasons."""
    content = result.content
    reasons = content.get("refusal", {}).get("reasons", [])
    if content["status"] in {"complete", "truncated"} or (
        reasons and all(reason["code"] in fine for reason in reasons)
    ):
        return
    messages: Iterable[str] = [reason["message"] for reason in reasons]
    if "incomplete" in content:
        messages = [content["incomplete"]["message"]]
    if "clarification" in content:
        items = content["clarification"]["open_items"]
        messages = [*messages, *(item["question"] for item in items)]
    yield Finding(place, f"a small query gives no numbers: {' '.join(messages)}")
