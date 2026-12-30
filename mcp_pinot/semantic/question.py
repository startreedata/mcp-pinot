"""Answer a structured question: settle it, hold it against the limits, and run it."""

from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, replace
from decimal import Decimal
from functools import partial
import operator
from typing import Any

from . import deadlines, resolver
from .answers import (
    EXACT_UP_TO,
    is_total,
    measure_values,
    metric_values,
    number,
    stored_value,
)
from .binding import Bound, BoundDimension, BoundMeasure, BoundTime, present_columns
from .budget import (
    Counts,
    Size,
    estimate,
    fits,
    fixed_count,
    format_bytes,
    groups_limit,
    why_untrusted,
)
from .compiler import (
    ALL,
    DEFAULT_LOG2M,
    MATCHING,
    ROWS,
    VALUE,
    Key,
    Statement,
    missing_count,
    select,
    time_conditions,
)
from .conditions import RANGES, SIGNS, Condition, tells_missing
from .engine import UNREADABLE
from .findings import Findings, Path, Reason
from .loader import TIME_BUCKET
from .model import Dimension, Metric
from .physical import WHOLE, Column, as_json, quote, shown_value
from .request import Filter, QueryRequest, TimeSpec
from .results import fitting
from .source import BrokerRules, CheckFailedError, Session
from .timeline import (
    DAY,
    GRAIN_MS,
    GRAINS,
    HOUR,
    UTC,
    Grain,
    bucket_start,
    format_bucket,
    format_instant,
    shift,
)
from .windows import (
    Coverage,
    Window,
    cut_buckets,
    describe,
    expected_buckets,
    hold,
    is_set,
    read_zone,
    resolve,
    same_again,
    why_empty,
    with_grain,
)

DEFAULT_ROWS = 200
_TOO_LONG = {"TIME_RANGE_TOO_LARGE", "GRAIN_WINDOW_EXCEEDED"}
_COMPARE: dict[str, Callable[[float, float], bool]] = {
    "eq": operator.eq,
    "ne": operator.ne,
    "gt": operator.gt,
    "gte": operator.ge,
    "lt": operator.lt,
    "lte": operator.le,
}
_NAMED = 5
_SEVERAL_VALUES = "MV_SEMANTICS_REQUIRED"

type Cells = list[Any]
type Sizes = Callable[[Window | None], Size]


@dataclass(frozen=True, slots=True)
class Alternative:
    """A smaller question that would fit the limits."""

    why: str
    grain: Grain | None
    start: str
    end: str


@dataclass(frozen=True, slots=True)
class Outcome:
    """What came of a question. Without a status, the findings say why it can't run.

    ``most`` is the largest limit that the same question can have.
    """

    status: str = ""
    content: dict[str, Any] | None = None
    alternatives: Sequence[Alternative] = ()
    most: int = 0


class Question:
    """One question on one dataset, from its names to its numbers."""

    def __init__(
        self,
        session: Session,
        request: QueryRequest,
        findings: Findings,
        filters: Sequence[tuple[Path, Filter]] | None = None,
        time_path: Path = ("time", "range"),
    ) -> None:
        """Take a request, and optionally filters with their place in another one."""
        self.session, self.request, self.findings = session, request, findings
        self.policy = session.bound.model.policy
        self.rules = BrokerRules(self.policy.max_groups + 1)
        # The caller can only change the parameters of a verified query.
        self.is_saved = filters is not None
        if filters is None:
            numbered = enumerate(request.filters)
            filters = [(("filters", index), item) for index, item in numbered]
        self.filters = filters
        self.time_path = time_path
        self.metrics: list[Metric] = []
        self.dimensions: list[BoundDimension] = []
        self.order: list[tuple[str, bool]] = []
        self.having: list[tuple[str, str, float]] = []
        self.conditions: list[Condition] = []
        # The same in words, for the summary.
        self.kept: list[str] = []
        # The filters with the id of their dimension and with stored values.
        self.read: dict[Path, Filter] = {}
        # The ids of all dimensions that the question names, also in its filters.
        self.used: set[str] = set()
        # The metrics that lack a part in some rows, so that those don't add up.
        self.gaps: set[str] = set()
        self.coverage: Coverage | None = None
        self.window: Window | None = None

    @property
    def bound(self) -> Bound:
        """The model and the facts of its table, as far as they are checked."""
        return self.session.bound

    # Settle: names first, then the time, then values, which are looked up in that time.

    def answer(self) -> Outcome:
        """Run the question, or find out why it can't run."""
        self._name()
        if any(item.code == _SEVERAL_VALUES for item in self.findings.reasons):
            return Outcome()
        self.rules = self.session.broker_rules()
        self.metrics = [self._exactness(item) for item in self.metrics]
        self.coverage, self.window = settle_time(
            self.session,
            self.request.time,
            self.request.as_of,
            self.findings,
            self.time_path,
        )
        # The dates of a request are all in one zone.
        zone = read_zone(self.request.time, self.findings)
        for path, item in self.filters:
            chosen = resolver.dimension(
                self.bound, item.dimension, (*path, "dimension"), self.findings
            )
            if chosen is not None:
                self.used.add(chosen.spec.id)
                chosen = replace(chosen, zone=zone or chosen.zone)
                found = resolver.condition(
                    chosen, item, path, self.session, self.findings
                )
                if found is not None:
                    self.conditions.append(found)
                    self.kept.append(resolver.in_words(chosen, found))
                    self.read[path] = resolver.written(chosen, found, item)
        codes = {reason.code for reason in self.findings.reasons}
        if self.findings.open_items or codes - _TOO_LONG:
            unit = self.request.time.range.to_date
            instead = last_complete(
                self.session,
                unit,
                self.window,
                self.findings,
                lambda window: self._fits(window, self._sizes(window)),
            )
            return Outcome(alternatives=instead)
        size = self._size()
        if self.findings.stop:
            return Outcome(alternatives=self._alternatives(size))
        self._refuse_merged_groups()
        if self.findings.stop:
            return Outcome()
        return self._run(size)

    def _name(self) -> None:
        request, findings = self.request, self.findings
        # What the request calls its metrics and its dimensions.
        called: tuple[dict[str, str], dict[str, str]] = {}, {}
        for index, text in enumerate(request.metrics):
            metric = resolver.metric(self.bound, text, ("metrics", index), findings)
            if metric is None:
                continue
            called[0][text] = metric.id
            if metric not in self.metrics:
                self.metrics.append(metric)
        for index, text in enumerate(request.dimensions):
            if text == TIME_BUCKET and request.time.grain != "total":
                continue
            path: Path = ("dimensions", index)
            dimension = resolver.dimension(self.bound, text, path, findings)
            if dimension is None:
                continue
            called[1][text] = dimension.spec.id
            if dimension.column.type == "TIMESTAMP":
                findings.refuse(
                    "PARAMETER_INVALID",
                    f"dimensions[{index}]: {dimension.spec.id} holds times, so it is "
                    "only for filters.",
                )
            elif not dimension.column.single_value and deadlines.is_agent():
                findings.refuse(
                    _SEVERAL_VALUES,
                    f"dimensions[{index}]: a row can have several values of "
                    f"{dimension.spec.id}, so its groups would count rows more than "
                    "once. It is only for filters.",
                )
            elif dimension not in self.dimensions:
                self.dimensions.append(dimension)
                self.used.add(dimension.spec.id)
        metrics = [item.id for item in self.metrics]
        keys = [item.spec.id for item in self.dimensions]
        if request.time.grain != "total":
            keys.insert(0, TIME_BUCKET)
        if findings.stop:
            return

        items: tuple[Sequence[Metric | Dimension], Sequence[Metric | Dimension]] = (
            self.metrics,
            [item.spec for item in self.dimensions],
        )

        def asked(text: str, kinds: Sequence[int]) -> str:
            """Find something that the request asks for by any of its names."""
            for kind in kinds:
                if text in {item.id for item in items[kind]}:
                    return text
            for kind in kinds:
                if text in called[kind]:
                    return called[kind][text]
            for kind in kinds:
                alike = resolver.with_name(text, items[kind])
                if len(alike) == 1:
                    return alike[0]
            return text

        for index, key in enumerate(request.order_by):
            # A word for both is the one that the field of the request says.
            name = asked(key.name, (0, 1) if key.metric else (1, 0))
            if name not in {*metrics, *keys}:
                findings.refuse(
                    "PARAMETER_INVALID",
                    f"order_by[{index}]: sort by something that the request asks for: "
                    f"{', '.join([*metrics, *keys])}. The direction is asc or desc.",
                )
            elif name not in dict(self.order):
                down = key.direction == "desc" if key.direction else name in metrics
                self.order.append((name, down))
        for index, item in enumerate(request.having):
            name = asked(item.metric, (0,))
            if name in metrics:
                self.having.append((name, item.op, item.value))
                self._mind_percent(self.bound.model.metric[name], item.value)
            else:
                findings.refuse(
                    "PARAMETER_INVALID",
                    f"having[{index}]: use one of the metrics that the request asks "
                    f"for: {', '.join(metrics)}.",
                )

    def _mind_percent(self, metric: Metric, value: float) -> None:
        """Say what a number stands for that may be meant as a percentage."""
        if metric.unit == "ratio" and abs(value) > 1:
            self.findings.notice(
                f"{metric.id} is a ratio, so {value:.15g} means {value * 100:.15g} %. "
                f"For {value:.15g} %, write {value / 100:.15g}."
            )

    def _exactness(self, metric: Metric) -> Metric:
        """Use the exact variant of a metric if the caller insists on one.

        An exact count that Pinot may get wrong is refused, whoever asks for it.
        """
        measures = map(self.bound.measures.get, self.bound.model.measures_of(metric))
        if columns := _partitioned(measures, self.session):
            self.findings.refuse(
                "EXACTNESS_UNAVAILABLE",
                f"{metric.id} needs an exact distinct count, but "
                f"{why_untrusted(columns)}. Use a metric with an approximate distinct "
                "count, if there is one. If the table's segments don't really split "
                f"{', '.join(columns)}, its owner can remove isSegmentPartitioned from "
                "the table config and sync the lock.",
            )
            return metric
        if self.request.exactness != "exact" or not self._estimated(metric):
            return metric
        name = metric.exact_measure or ""
        exact = self.bound.measures.get(name)
        columns = _partitioned([exact], self.session)
        if exact and not columns and not how_estimated(exact, self.rules):
            return metric.model_copy(update={"measure": name, "exact_measure": None})
        why = "has no exact variant here"
        if columns:
            why = f"its exact variant can't be trusted: {why_untrusted(columns)}"
        elif reason := self.bound.problems.get(f"measures[{name}]"):
            why = f"its exact variant can't be computed: {reason}"
        self.findings.refuse(
            "EXACTNESS_UNAVAILABLE",
            f"{metric.id} is an estimate, and {why}. Leave out exactness to use the "
            "estimate.",
        )
        return metric

    def _estimated(self, metric: Metric) -> list[BoundMeasure]:
        measures = [
            self.bound.measures[name] for name in self.bound.model.measures_of(metric)
        ]
        return [item for item in measures if how_estimated(item, self.rules)]

    # Hold the question against the limits of the dataset and of the broker.

    @property
    def _most(self) -> int:
        return min(self.policy.max_groups, self.rules.rows - 1)

    @property
    def _measures(self) -> list[str]:
        model = self.bound.model
        names = [name for item in self.metrics for name in model.measures_of(item)]
        return list(dict.fromkeys(names))

    def _where(self, window: Window | None) -> list[str]:
        return [
            *time_conditions(self.bound.time, self.coverage, window),
            *self.bound.default_conditions,
            *(condition.sql for condition in self.conditions),
        ]

    def _probe_columns(self) -> list[Column]:
        columns = [
            item.column
            for item in self.dimensions
            if fixed_count(item, self.conditions) is None
        ]
        for name in self._measures:
            measure = self.bound.measures[name]
            if measure.spec.aggregation == "distinct_count" and measure.column:
                columns.append(measure.column)
        return columns

    def _sizes(self, window: Window | None) -> Sizes:
        """Count the values of the keys in a window, to estimate the groups in any."""
        rules = self._where(window)
        counts = self.session.counts(self._probe_columns(), rules)

        def sizes(counts: Counts) -> Sizes:
            return lambda other: estimate(
                self.bound,
                self._measures,
                self.dimensions,
                other,
                self.conditions,
                counts,
            )

        lengths = [
            f"ARRAYLENGTH({quote(item.column.name)})"
            for item in self.dimensions
            if not item.column.single_value
        ]
        if not lengths:
            return sizes(counts)
        # Counting memberships reads every row. Only do that if the distinct
        # sets could fit alongside the sketches, but might be too large.
        most = sizes(replace(counts, rows=None))
        low, high = sizes(counts)(window), most(window)
        limit = self.policy.max_sketch_state_bytes
        if (
            low.distinct_bytes == high.distinct_bytes
            or not fits(low, high.at_least, self._most, self.policy)
            or high.state(min(high.at_most, self._most)) <= limit
        ):
            return most
        [rows] = self.session.count([f"SUM({' * '.join(lengths)})"], rules)
        return sizes(replace(counts, rows=rows))

    def _size(self) -> Sizes | None:
        """Refuse what has too many groups. Return how to estimate other windows.

        Nothing is counted in a range that is longer than a query may cover.
        """
        if any(item.code == "TIME_RANGE_TOO_LARGE" for item in self.findings.reasons):
            return None
        size_of = self._sizes(self.window)
        size, most = size_of(self.window), self._most
        if self.findings.stop:
            self._refuse(size, size.at_most, "up to")
        elif not fits(size, size.at_most, most, self.policy):
            groups = size.at_least
            if fits(size, groups, most, self.policy) and size.state(1):
                statement = select(
                    self.bound,
                    [],
                    self.dimensions,
                    self.window,
                    self._where(self.window),
                    most + 1,
                    count_rows=True,
                )
                counted = self.session.groups(statement, self._options(size))
                groups = self._groups_limit(size) if counted is None else counted
            self._refuse_groups(size, groups)
        return size_of

    def _refuse_merged_groups(self) -> None:
        """Refuse a group that would mix a real value with rows that have none.

        Pinot groups a marked row by its stored default. Where that default can be a
        real value, too, only a count over the null vector tells whether any such row
        is part of this question.
        """
        required = self.bound.present_by_default | present_columns(self.conditions)
        checks = [
            (item, check)
            for item in self.dimensions
            if (check := missing_count(item, required))
        ]
        if not checks:
            return
        counts = self.session.count(
            [check for _, check in checks], self._where(self.window)
        )
        for (item, _), missing in zip(checks, counts, strict=True):
            if missing:
                self._refuse_merged_group(item, missing)

    def _refuse_merged_group(self, item: BoundDimension, missing: int) -> None:
        name, default = item.spec.id, shown_value(item.column.default)
        way = (
            "Choose parameters that leave these rows out."
            if self.is_saved
            else f'Filter {name} with op ne and value "null" to leave these rows '
            "out, or don't group by it."
        )
        self.findings.refuse(
            "PARAMETER_INVALID",
            f"dimensions: {name} stores a missing value as {default}, which can "
            f"also be a real value, and {missing} rows here have none. Their group "
            f"would mix both. {way} The model's owner can set missing: keep on "
            "the dimension to count them together.",
        )

    def _refuse_groups(self, size: Size, groups: int) -> None:
        """Refuse a number of groups that is at least this large."""
        # Counting stops with the first group too many.
        self._refuse(size, min(groups, self._most + 1), "at least")

    def _refuse(self, size: Size, groups: int, about: str) -> None:
        """Refuse a size over the limits, and say what the caller can change.

        ``about`` says how exact the number of groups is, such as "up to".
        """
        ways = ["fewer dimensions"] if self.dimensions else []
        if self.window and self.window.grain:
            ways.append("a coarser grain")
        last = "a filter"
        if self.is_saved:
            ways, last = [], "other parameters if there are any"
        if self.bound.time:
            ways.append("a shorter time range")
        way = ", ".join([*ways, f"or {last}"]) if ways else last
        if groups > self._most:
            self.findings.refuse(
                "GROUP_BUDGET_EXCEEDED",
                f"The question has too many groups. Use {way}.",
                limit=self._most,
                requested=f"{about} {groups}",
            )
        state, most = size.state(groups), self.policy.max_sketch_state_bytes
        if state > most:
            text = (
                "Percentiles and distinct counts would need too much memory for this "
                f"many {'groups' if size.at_most > 1 else 'different values'}. Use "
                f"{way}."
            )
            # An exact variant takes the place of a metric that is an estimate.
            own = [self.bound.model.metric[item.id] for item in self.metrics]
            if not self.is_saved and own != self.metrics:
                text += (
                    " Or leave out exactness to get an estimate, which usually needs "
                    "less memory."
                )
            # Nobody knows how many of the distinct values each group has.
            about = "up to" if size.distinct_bytes else about
            self.findings.refuse(
                "SKETCH_STATE_EXCEEDED",
                text,
                limit=format_bytes(most),
                requested=f"{about} {format_bytes(state)}",
            )

    def _groups_limit(self, size: Size) -> int:
        return groups_limit(self.policy, size.state_per_group)

    def _options(self, size: Size) -> list[str]:
        return [f"numGroupsLimit={self._groups_limit(size)}"]

    def _alternatives(self, size_of: Sizes | None) -> list[Alternative]:
        """Find questions that fit: with a coarser grain, or for a shorter range."""
        window, time, coverage = self.window, self.bound.time, self.coverage
        if window is None or time is None or coverage is None:
            return []
        if reason := why_empty(window, coverage):
            self.findings.notice(reason)
            return []
        found = []
        if window.grain:
            later = GRAINS[GRAINS.index(window.grain) + 1 :]
            coarser = [grain for grain in later if grain in time.grains]
            for grain in (*coarser, None):
                other = with_grain(window, grain)
                if self._fits(other, size_of):
                    why = f"The same range with {_split(grain)}"
                    found.append(alternative(self.session, why, other))
                    break
        part = self._shorter(window, coverage, size_of)
        if part:
            why = f"Only {part.label} instead of {window.duration}"
            found.append(alternative(self.session, why, part))
        names = [item.id for item in self.metrics if not self._adds_up(item)]
        if names and (part or size_of is None):
            # The next idea would be to ask for several parts of the range.
            self.findings.notice(
                f"Don't add up or average {', '.join(names)} over several ranges."
            )
        return found

    def _shorter(
        self, window: Window, coverage: Coverage, size_of: Sizes | None
    ) -> Window | None:
        """Find a shorter range that fits and can have rows."""
        part = self._longest(window, size_of)
        if part and size_of is None:
            # An overlong request should not trigger a cardinality probe just
            # to offer a different window. Only suggest what we can size here.
            if self._probe_columns():
                return None
            part = self._longest(part, self._sizes(part))
        if part is None or (part.start, part.end) == (window.start, window.end):
            return None
        return None if why_empty(part, coverage) else part

    def _fits(self, window: Window, size_of: Sizes | None) -> bool:
        if window.length > self.policy.longest_range(window.grain):
            return False
        if size_of is None:
            return True
        size = size_of(window)
        return fits(size, size.at_most, self._most, self.policy)

    def _longest(self, window: Window, size_of: Sizes | None) -> Window | None:
        """Find the longest range at the end of a window that fits."""
        zone, step = window.zone, window.grain or "day"
        end = bucket_start(window.end, step, zone)
        nominal = GRAIN_MS[step]

        def last(count: int) -> Window:
            start = shift(end, -count, step, zone)
            return Window(start, end, window.grain, zone, window.zone_name)

        # A range in which the clocks go forward has one unit more than its length says.
        low, high = 0, max(0, (end - window.start) // nominal + 1)
        while low < high:
            middle = (low + high + 1) // 2
            part = last(middle)
            if part.start >= window.start and self._fits(part, size_of):
                low = middle
            else:
                high = middle - 1
        # Whole days or hours read better, and may be all that the column can tell.
        for unit in (DAY, HOUR):
            if low >= unit // nominal > 1:
                low -= low % (unit // nominal)
                break
        return last(low) if low else None

    # Run it, and turn the groups into rows.

    def _run(self, size_of: Sizes | None) -> Outcome:
        if size_of is None:
            raise AssertionError("a question that can run has a size")
        size, limit = size_of(self.window), self._limit()
        keys = self._keys()
        by_metric = any(name not in keys for name, _ in self.order)
        wanted = self._wanted()
        # Pinot can sort by keys. For anything else, all groups have to be here.
        everything = by_metric or bool(self.having) or bool(wanted)
        statement = select(
            self.bound,
            self._measures,
            self.dimensions,
            self.window,
            self._where(self.window),
            (self._most if everything else limit) + 1,
            order=() if everything else self.order,
            count_rows=not keys,
            required=present_columns(self.conditions),
        )
        options = self._options(size)
        if denied := self.session.plan_cost(statement.sql):
            self.findings.reasons.append(denied)
            return Outcome()
        if self.request.dry_run:
            return Outcome("planned", self._plan(statement, size, options))
        answer = self.session.select(statement, options)
        # Even a single page can exceed the model budget. Reaching a lower
        # broker limit only means the page may be truncated.
        over = len(answer.rows) > self.policy.max_groups
        groups = len(answer.rows) if everything or over else 0
        if answer.reason and answer.reason.code == "NUM_GROUPS_LIMIT_REACHED":
            groups = self._groups_limit(size)
        elif answer.reason:
            raise CheckFailedError(answer.reason)
        self._refuse_groups(size, groups)
        if self.findings.stop:
            return Outcome(alternatives=self._alternatives(size_of))
        # Ingestion can change the groups after the preflight count. Check the
        # same rows as the metrics before sorting, trimming or returning any of them.
        for item, at in statement.missing:
            for row in answer.rows:
                count = row[at]
                if type(count) is not int or count < 0:
                    raise CheckFailedError(UNREADABLE)
                if count:
                    self._refuse_merged_group(item, count)
                    return Outcome()
        records = self._records(statement, answer.rows)
        self.gaps = {
            item.id
            for at, item in enumerate(self.metrics, len(keys))
            if len(set(self.bound.model.measures_of(item))) > 1
            and any(record[at] is None for record in records)
        }
        cut = len(records) > limit and not everything
        self._describe(statement, answer.rows, records, cut)
        for index, is_wanted in wanted.items():
            records = [record for record in records if is_wanted(record[index])]
        names = [*keys, *(item.id for item in self.metrics)]
        for name, sign, value in self.having:
            at = names.index(name)
            self._describe_unknown(records, at, name, "are left out")
            records = [
                record
                for record in records
                if record[at] is not None and _COMPARE[sign](record[at], value)
            ]
        if everything:
            for name, down in reversed(self.order):
                records = self._sorted(records, names.index(name), down)
        total = None if cut else len(records)
        self._describe_totals(statement, records[:limit])
        self._repeat_rules()
        rows, columns = self._shown(records[:limit]), self._columns()
        for name, _ in self.order[:1]:
            # The limit can cut them off, and so can the size of the table.
            if name not in keys and len(records) > len(fitting(columns, rows)):
                self._describe_unknown(records, names.index(name), name, "come last")
        content = {
            "summary": self._summary(),
            "columns": columns,
            "rows": rows,
            "next_row": records[limit] if len(records) > limit else None,
            "total_rows": total,
            "sorted_by": self._sorted_by(keys),
            "approximation": self._approximation(),
            **self._time(),
        }
        status = "truncated" if cut or len(records) > limit else "complete"
        return Outcome(status, content, most=self._most_rows)

    def _keys(self) -> list[str]:
        keys = [item.spec.id for item in self.dimensions]
        has_buckets = self.window is not None and self.window.grain is not None
        return [TIME_BUCKET, *keys] if has_buckets else keys

    @property
    def _most_rows(self) -> int:
        return min(self.policy.max_rows, self._most)

    def _limit(self) -> int:
        most = self._most_rows
        wanted = self.request.limit or DEFAULT_ROWS
        if not self.request.limit and not self.dimensions and self.window:
            wanted = max(wanted, self.window.buckets)
        if self.request.limit > most:
            self.findings.notice(f"The limit was lowered to {most}, the most allowed.")
        return min(wanted, most)

    def _wanted(self) -> dict[int, Callable[[Any], bool]]:
        """Tell which groups of a key were asked for, if there can be others.

        A row with several tags comes back in the group of each of them, not only in
        that of the tag in the filter.
        """
        found: dict[int, Callable[[Any], bool]] = {}
        start = len(self._keys()) - len(self.dimensions)
        for index, dimension in enumerate(self.dimensions, start):
            own = [
                item
                for item in self.conditions
                if item.column is dimension.column and item.op not in {"ne", "not_in"}
            ]
            if own and not dimension.column.single_value:
                found[index] = partial(_is_named, own)
        return found

    def _sorted(self, records: Sequence[Cells], at: int, down: bool) -> list[Cells]:
        """Sort by one column, with metrics that have no value last.

        A dimension without a value goes where Pinot puts it, which is by the default
        that it stores. A result doesn't always have all groups to sort it elsewhere.
        """
        first = len(self._keys()) - len(self.dimensions)
        if not first <= at < first + len(self.dimensions):
            present = [record for record in records if record[at] is not None]
            missing = [record for record in records if record[at] is None]
            present.sort(key=lambda record: record[at], reverse=down)
            return [*present, *missing]
        column = self.dimensions[at - first].column

        def stored(record: Cells) -> Any:
            value = column.default if record[at] is None else record[at]
            # Pinot returns this type as text, but sorts it by number.
            return Decimal(str(value)) if column.type == "BIG_DECIMAL" else value

        return sorted(records, key=stored, reverse=down)

    def _records(
        self, statement: Statement, rows: Sequence[Sequence[Any]]
    ) -> list[Cells]:
        """Read keys and metrics from the rows of the statement."""
        window = self.window
        known = set(expected_buckets(window)) if window else set()
        records = []
        for row in rows:
            keys = [_key(key, row[at]) for at, key in enumerate(statement.keys)]
            if window and window.grain and keys[0] not in known:
                raise CheckFailedError(_odd_bucket(statement.keys[0], window))
            values = measure_values(self.bound, statement, row)
            records.append(
                [*keys, *metric_values(self.bound.model, self.metrics, values)]
            )
        return records

    def _shown(self, records: Sequence[Cells]) -> list[Cells]:
        """Write times as text, and rows without a value under their label."""
        labels: dict[int, str | None] = {}
        held = []
        start = len(self._keys()) - len(self.dimensions)
        for index, dimension in enumerate(self.dimensions, start):
            values = [record[index] for record in records]
            labels[index] = resolver.label(dimension, values, self.findings)
            held.append((dimension.spec.id, dimension, values))
        resolver.say_names(held, self.findings)
        window = self.window
        rows = []
        for record in records:
            cells: Cells = [
                labels.get(index) if cell is None and index in labels else as_json(cell)
                for index, cell in enumerate(record)
            ]
            if window and window.grain:
                cells[0] = format_bucket(cells[0], window.grain, window.zone)
            rows.append(cells)
        return rows

    # Say what the reader of the numbers has to know.

    def _describe(
        self,
        statement: Statement,
        rows: Sequence[Sequence[Any]],
        records: Sequence[Cells],
        cut: bool,
    ) -> None:
        """Add notices about time, missing values, and sums that can't be trusted."""
        findings, window, coverage = self.findings, self.window, self.coverage
        if window and coverage:
            describe(window, coverage, findings)
            self._describe_buckets(window, coverage, records, cut)
        describe_batch(self.session, coverage, window, findings)
        if not statement.keys and not number(rows[0][statement.parts[ALL, ROWS]]):
            self._describe_nothing()
        start = len(statement.keys) - len(self.dimensions)
        for index, dimension in enumerate(self.dimensions, start):
            values = [record[index] for record in records]
            resolver.mind_default(dimension, values, findings)
            if not dimension.column.single_value:
                findings.notice(
                    f"A row can have several values of {dimension.spec.id} and counts "
                    "in the group of each, and twice for a value that it has twice. So "
                    "the groups don't add up to a total."
                )
        self._describe_bounds()
        self._describe_numbers(statement, rows, cut)

    def _describe_nothing(self) -> None:
        """Say that there were no rows to count, unless their time has said why."""
        window, coverage = self.window, self.coverage
        if window and coverage and why_empty(window, coverage):
            return
        is_filtered = self.conditions or self.bound.default_conditions
        text = "No row matches the filters" if is_filtered else "There are no rows"
        self.findings.notice(f"{text} in this range." if window else f"{text}.")

    def _describe_buckets(
        self, window: Window, coverage: Coverage, records: Sequence[Cells], cut: bool
    ) -> None:
        if window.grain is None or not records:
            return
        present = {record[0] for record in records}
        for start, reason in cut_buckets(window, coverage):
            if start in present or not cut:
                bucket = format_bucket(start, window.grain, window.zone)
                self.findings.notice(
                    f"The {window.grain} {bucket} is incomplete, because {reason}."
                )
        if cut:
            return
        buckets = expected_buckets(window)
        empty = [bucket for bucket in buckets if bucket not in present]
        if empty:
            names = resolver.listed(
                (format_bucket(at, window.grain, window.zone) for at in empty), _NAMED
            )
            self.findings.notice(
                f"{len(empty)} of {len(buckets)} buckets have no rows and are left "
                f"out: {names}."
            )

    def _describe_bounds(self) -> None:
        """Say that two values of one row can meet two bounds."""
        split_by = [item.column for item in self.dimensions]
        for name in sorted(self.used):
            column = self.bound.dimensions[name].column
            # Of the groups of a column, only those between the bounds are left.
            if column.single_value or column in split_by:
                continue
            ops = {item.op for item in self.conditions if item.column is column}
            if ops & {"gt", "gte"} and ops & {"lt", "lte"}:
                self.findings.notice(
                    f"A row can have several values of {name}, and each bound can be "
                    "met by another one. So rows without a value in between may "
                    "count, too."
                )

    def _describe_numbers(
        self, statement: Statement, rows: Sequence[Sequence[Any]], cut: bool
    ) -> None:
        """Warn of sums over an empty column, and of numbers that Pinot rounds."""
        for item in self.metrics:
            empty: dict[str, None] = {}
            # The columns that have a sum other than 0.
            filled: set[str] = set()
            for name in self.bound.model.measures_of(item):
                measure = self.bound.measures[name]
                kind, column = measure.spec.aggregation, measure.column
                if column is None or kind not in {"sum", "avg", "min", "max"}:
                    continue
                values = [number(row[statement.parts[name, VALUE]]) for row in rows]
                # With a condition for its values, a sum without any is null. And with
                # on_empty, the owner has said that 0 is right.
                is_unclear = not measure.has_value and not measure.spec.on_empty
                if kind == "sum" and any(value != 0 for value in values):
                    filled.add(column.name)
                elif (
                    kind == "sum"
                    and column.default == 0
                    and is_unclear
                    and any(row[statement.parts[name, MATCHING]] for row in rows)
                ):
                    empty[column.name] = None
                if column.type in {*WHOLE, "BIG_DECIMAL"} and any(
                    value is not None and abs(value) >= EXACT_UP_TO for value in values
                ):
                    self.findings.notice(
                        f"Some numbers behind {item.id} are too large for Pinot to "
                        "compute exactly. Their last digits may be wrong."
                    )
            if empty and not cut:
                # The sum of a part can be 0 next to the sum of the whole.
                which = "At least one" if filled & empty.keys() else "Every"
                self.findings.notice(
                    f"{which} sum of {' and '.join(empty)} behind {item.id} is 0 "
                    "although there are rows. Pinot stores a missing value as 0 here, "
                    "so there may be no values."
                )

    def _adds_up(self, metric: Metric) -> bool:
        return metric.id not in self.gaps and is_total(self.bound.model, metric)

    def _describe_unknown(
        self, records: Sequence[Cells], at: int, name: str, end: str
    ) -> None:
        """Say how many rows have no value of a metric, because nobody sees them."""
        unknown = sum(record[at] is None for record in records)
        if unknown:
            self.findings.notice(
                f"{unknown} of {len(records)} rows have no value of {name} and {end}."
            )

    def _describe_totals(self, statement: Statement, records: Sequence[Cells]) -> None:
        """Warn of metrics whose rows give no total when they are added up."""
        names = [item.id for item in self.metrics if not self._adds_up(item)]
        if len(records) < 2 or not names:
            return
        keys = [
            "time.grain" if key.name == TIME_BUCKET else key.name
            for key in statement.keys
        ]
        self.findings.notice(
            f"Don't add up or average the rows of {', '.join(names)}. For a total, ask "
            f"again without {' or '.join(keys)}."
        )

    def _repeat_rules(self) -> None:
        """Repeat the rules of the model for what the question uses."""
        model, used = self.bound.model, set(self.used)
        for metric in self.metrics:
            used |= {item.id for item in model.metrics_of(metric)}
        for rule in model.rules:
            if not rule.applies_to or used & set(rule.applies_to):
                self.findings.notice(rule.text)

    def _summary(self) -> str:
        names = ", ".join(item.id for item in self.metrics)
        keys = ", ".join(self._keys())
        text = f"{names} by {keys}" if keys else names
        text += f", {covered(self.coverage, self.window)}"
        if self.kept:
            kept = ", and ".join(dict.fromkeys(self.kept))
            text += f"{',' if self.window else ''} where {kept}"
        if self.having:
            limits = " and ".join(
                f"{name} {SIGNS[op]} {value:.15g}" for name, op, value in self.having
            )
            text += f", with {limits}"
        return f"{text}."

    def _columns(self) -> list[dict[str, Any]]:
        columns: list[dict[str, Any]] = []
        window = self.window
        if window and window.grain:
            columns.append(
                {
                    "name": TIME_BUCKET,
                    "kind": "time",
                    "grain": window.grain,
                    "zone": window.zone_name,
                }
            )
        columns += [
            {"name": item.spec.id, "kind": "dimension"} for item in self.dimensions
        ]
        # A row with several values is in the group of each, and would count twice.
        once = all(item.column.single_value for item in self.dimensions)
        return columns + [
            {
                "name": item.id,
                "kind": "metric",
                **({"unit": item.unit} if item.unit else {}),
                "description": item.description,
                "adds_up": once and self._adds_up(item),
            }
            for item in self.metrics
        ]

    def _sorted_by(self, keys: Sequence[str]) -> str:
        order = [name + (" desc" if down else "") for name, down in self.order]
        rest = [key for key in keys if key not in {name for name, _ in self.order}]
        return ", ".join([*order, *rest])

    def _approximation(self) -> list[dict[str, str]]:
        found = []
        for item in self.metrics:
            ways = [how_estimated(m, self.rules) for m in self._estimated(item)]
            if ways:
                how = ", ".join(dict.fromkeys(ways))
                found.append({"metric": item.id, "method": how})
        return found

    def _time(self) -> dict[str, Any]:
        """Describe the time that the numbers cover, and how to cover it again."""
        return time_content(self.session, self.coverage, self.window)

    def _plan(
        self, statement: Statement, size: Size, options: Sequence[str]
    ) -> dict[str, Any]:
        return {
            "summary": self._summary(),
            "columns": self._columns(),
            "approximation": self._approximation(),
            **self._time(),
            "plan": {
                "sql": statement.sql,
                "options": ";".join(options),
                "groups": f"up to {size.at_most} of {self._most} allowed",
                "memory": f"up to {format_bytes(size.state(size.at_most))} of "
                f"{format_bytes(self.policy.max_sketch_state_bytes)} allowed",
            },
        }

    def canonical(self, instead: Alternative | None = None) -> dict[str, Any]:
        """Write the request with ids, stored values and fixed ends.

        ``instead`` is a time to use in place of that of the request.
        """
        request, window = self.request, self.window
        time: dict[str, Any] = {}
        order = self.order
        if window:
            chosen = instead or alternative(self.session, "", window)
            time = {
                "range": {"start": chosen.start, "end": chosen.end},
                "grain": chosen.grain or "total",
                "zone": window.zone_name,
            }
            if not chosen.grain:
                order = [item for item in order if item[0] != TIME_BUCKET]
        content = {
            "dataset": self.bound.model.id,
            "metrics": [item.id for item in self.metrics],
            "dimensions": [item.spec.id for item in self.dimensions],
            "filters": [
                self.read.get(path, item).model_dump() for path, item in self.filters
            ],
            "time": time,
            "order_by": [
                {
                    "dimension" if name in self._keys() else "metric": name,
                    "direction": "desc" if down else "asc",
                }
                for name, down in order
            ],
            "having": [
                {"metric": name, "op": sign, "value": value}
                for name, sign, value in self.having
            ],
            "limit": request.limit,
            "exactness": request.exactness if request.exactness == "exact" else "",
        }
        return {key: value for key, value in content.items() if value}


def settle_time(
    session: Session,
    spec: TimeSpec,
    as_of: str,
    findings: Findings,
    path: Path,
) -> tuple[Coverage | None, Window | None]:
    """Find out which data there is, and which of it a request covers."""
    time = session.bound.time
    if (
        time is not None
        and not time.spec.range_required
        and not is_set(spec.range)
        and spec.grain == "total"
        and not as_of
    ):
        # All rows include new arrivals beyond a cached end. Refresh the bounds
        # before offering a replay, and let that replay see the same coverage.
        session.source.times.expire(session.bound.model.id)
    coverage = session.coverage()
    # The look at the data may have changed what the conditions on the time have to say.
    time = session.bound.time
    if time is None or coverage is None:
        if is_set(spec.range) or spec.grain != "total":
            findings.refuse(
                "PARAMETER_INVALID",
                "time: this dataset has no time column, so leave the time out.",
            )
        if as_of:
            findings.refuse(
                "PARAMETER_INVALID",
                "as_of: this dataset has no time column, so nothing tells which of its "
                "rows are new. Leave it out.",
            )
        return None, None
    zone = read_zone(spec, findings)
    if as_of:
        coverage = hold(time, coverage, as_of, zone or time.zone, findings)
    if spec.zone and zone is None:
        return coverage, None
    policy = session.bound.model.policy
    window = resolve(time, spec, coverage, zone or time.zone, policy, findings, path)
    if window:
        time = session.with_fitting_buckets(time)
        _mind_missing_times(time, window, findings)
    session.near = time_conditions(time, coverage, window)
    return coverage, window


def _mind_missing_times(time: BoundTime, window: Window, findings: Findings) -> None:
    """Say if rows without a time seem to have one in the window."""
    column, default = time.column, time.column.default
    if tells_missing(column):
        return
    if column.hides_default:
        findings.notice(
            f"{column.name} stores a missing time as {shown_value(default)}, so rows "
            "without a time may count, too."
        )
    if isinstance(default, int):
        instant = time.clock.instant(default)
        if window.start <= instant < window.end:
            findings.notice(
                f"{column.name} stores a missing time as {window.show(instant)}, so "
                "rows without a time count there."
            )


def alternative(session: Session, why: str, window: Window) -> Alternative:
    """Write the time of a window for a request."""
    # The data may end within a day of a column that holds whole days.
    unit = session.bound.time.unit if session.bound.time else 1
    end = -(-window.end // unit) * unit
    return Alternative(why, window.grain, window.show(window.start), window.show(end))


def last_complete(
    session: Session,
    unit: str | None,
    window: Window | None,
    findings: Findings,
    fits: Callable[[Window], bool] = lambda window: True,
) -> list[Alternative]:
    """Offer the last complete day, week or month if this one has no data yet.

    ``fits`` tells whether the question stays within its limits in a window. Without it,
    only the length of the window counts.
    """
    codes = [reason.code for reason in findings.reasons]
    if window is None or findings.open_items or codes != ["DATA_NOT_READY"]:
        return []
    policy = session.bound.model.policy
    finer = GRAINS.index(window.grain) if window.grain else len(GRAINS)
    for grain in (*GRAINS[finer:], None):
        other = with_grain(window, grain)
        if window.length <= policy.longest_range(grain) and fits(other):
            change = "" if grain == window.grain else f" with {_split(grain)}"
            return [alternative(session, f"The last complete {unit}{change}", other)]
    return []


def _split(grain: Grain | None) -> str:
    """Write in words how a grain splits a range."""
    return f"one row per {grain}" if grain else "one total"


def describe_batch(
    session: Session,
    coverage: Coverage | None,
    window: Window | None,
    findings: Findings,
) -> None:
    """Warn of a newest batch that is much smaller than the one before."""
    time, seen = session.bound.time, session.seen()
    if (
        time is None
        or time.spec.batch_grain is None
        or coverage is None
        or seen is None
        or seen.latest is None
        or seen.batches is None
    ):
        return
    grain, zone = time.spec.batch_grain, time.batch_zone
    newest, before = seen.batches
    batch = bucket_start(seen.latest, grain, zone)
    end = window.end if window else coverage.through if coverage.is_held else None
    if newest * 10 < before and (end is None or end > batch):
        findings.notice(
            f"The newest {grain}, {format_bucket(batch, grain, zone)}, has {newest} "
            f"rows and the one before has {before}, so it may still be loading."
        )


def covered(coverage: Coverage | None, window: Window | None) -> str:
    """Write in words which time the numbers cover."""
    if window:
        return window.label
    if coverage and coverage.is_held:
        return f"all rows before {format_instant(coverage.through)}"
    return "all rows"


def time_content(
    session: Session, coverage: Coverage | None, window: Window | None
) -> dict[str, Any]:
    """Describe the time that numbers cover, and how to cover the same time again."""
    if coverage is None:
        return {}
    show = window.show if window else format_instant
    time = {"text": covered(coverage, window)}
    if coverage.is_known:
        time["data_through"] = show(coverage.through)
    time["now"] = show(session.now)
    if window:
        time = {
            "start": show(window.start),
            "end": show(window.end),
            "grain": window.grain or "total",
            "zone": window.zone_name,
        } | time
    return {"time": time, "as_of": same_again(session.bound.time, coverage, window)}


def how_estimated(measure: BoundMeasure, rules: BrokerRules) -> str:
    """Say how a measure is estimated, or nothing if it is exact."""
    spec = measure.spec
    if spec.aggregation == "distinct_count_hll":
        error = 104 / 2 ** ((spec.log2m or DEFAULT_LOG2M) / 2)
        return f"HyperLogLog, typically within {error:.1f} %"
    if spec.aggregation == "percentile_tdigest":
        return "a t-digest, which estimates percentiles"
    if spec.aggregation == "distinct_count" and not rules.exact_distinct:
        return "a sketch that Pinot uses for distinct counts"
    return ""


def _partitioned(
    measures: Iterable[BoundMeasure | None], session: Session
) -> list[str]:
    """Name the columns marked isSegmentPartitioned that measures count exactly."""
    names = [
        item.column.name
        for item in measures
        if item
        and item.spec.aggregation == "distinct_count"
        and item.column
        and session.exact_columns()[item.column.name].segment_partitioned
    ]
    return list(dict.fromkeys(names))


def _odd_bucket(key: Key, window: Window) -> Reason:
    """Say why a bucket can start where none should."""
    if key.holds:
        return Reason(
            "STALE_MODEL",
            f"{key.holds} does not hold the start of each {window.grain}, as the model "
            "says.",
        )
    if window.zone is UTC:
        return UNREADABLE
    return Reason(
        "PARAMETER_INVALID",
        f"time.zone: Pinot and this server split {window.zone_name} into "
        f"{window.grain}s in different ways. Use UTC.",
    )


def _is_named(conditions: Sequence[Condition], value: Any) -> bool:
    """Tell whether conditions on a column with several values per row name a value.

    Each of them is about any of the values of a row, so a row can be both red and blue.
    """
    ranges = [item.holds(value) for item in conditions if item.op in RANGES]
    names = [item.holds(value) for item in conditions if item.op not in RANGES]
    return all(ranges) and (any(names) or not names)


def _key(key: Key, value: Any) -> Any:
    """Read a group key: an instant, a stored value, or None for a missing one."""
    if key.clock is not None:
        instant = number(value)
        return None if instant is None else key.clock.instant(instant)
    return stored_value(key.dimension.column, value) if key.dimension else value
