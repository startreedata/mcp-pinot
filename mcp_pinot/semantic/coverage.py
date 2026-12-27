"""Prove that a star-tree serves a query that is forecast as class A.

The forecast reads the table config. This asks Pinot: the verbose single-stage EXPLAIN
has one plan for each group of segments that are read in the same way, and a plan has
one subplan for each FILTER of the query. A segment is only covered if every subplan of
it that reads something reads a star-tree. The same SQL then has to return the same rows
with ``useStarTree=false``. Whatever can't be read or accounted for is no proof.
"""

from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
import re
from typing import Any
from uuid import uuid4

from pinotdb import NativeQueryResult
import sqlglot
from sqlglot.errors import SqlglotError

from .binding import Bound
from .checks import _ranges
from .engine import Answer, Pinot, run
from .forecast import predict
from .model import Model
from .request import QueryRequest, TimeRange, TimeSpec
from .rows import SAME, compare
from .service import UNREACHABLE, Service

VERBOSE = "explainPlanVerbose=true"
NO_TREE = "useStarTree=false"

# How a segment is read. The last four are no proof.
TREE, EMPTY, PRUNED = "star_tree", "empty", "pruned"
MIXED, SCAN, NO_SCAN, UNKNOWN = "mixed", "scan", "no_scan", "unknown"
# What a plan shows as a whole.
FULL, PARTIAL = "full", "partial"
NOTHING_READ, UNREADABLE = "nothing_read", "unreadable"

_NAME = re.compile(r"([A-Z][A-Z0-9_]*)(?:\(|\Z)")
_START = re.compile(r"PLAN_START\(numSegmentsForThisPlan:([1-9]\d*)\)")
_ALL_PRUNED = "ALL_SEGMENTS_PRUNED_ON_SERVER"
_AGGREGATES = {"AGGREGATE", "AGGREGATE_FILTERED", "GROUP_BY", "GROUP_BY_FILTERED"}
# The only filters that may hang from an operator that Pinot doesn't list.
_UNLINKED = {"FILTER_FULL_SCAN", "FILTER_INVERTED_INDEX"}
# Pinot 1.6.1 filters that read no star-tree. A new operator needs checking first.
_SCAN_LEAVES = {
    *_UNLINKED,
    "FILTER_BITMAP",
    "FILTER_EXPRESSION",
    "FILTER_H3_INDEX",
    "FILTER_JSON_INDEX",
    "FILTER_MAP",
    "FILTER_MATCH_ENTIRE_SEGMENT",
    "FILTER_RANGE_INDEX",
    "FILTER_SORTED_INDEX",
    "FILTER_TEXT_INDEX",
    "INCLUSION_FILTER_H3_INDEX",
}


@dataclass(frozen=True)
class _Step:
    """One operator, and those that it reads from."""

    name: str
    children: list["_Step"] = field(default_factory=list)


class _Unreadable(ValueError):
    """The plan doesn't have the form that Pinot documents."""


@dataclass(frozen=True)
class Plan:
    """What an EXPLAIN shows, without its operators, which can hold filter values.

    ``reason`` says why there is no plan. ``segments`` counts the segments by how they
    are read, and ``queried`` is how many the broker asked for.
    """

    reason: str | None = None
    segments: Mapping[str, int] = field(default_factory=dict)
    queried: int | None = None

    @property
    def finding(self) -> str:
        """Say in one word what the plan shows about star-trees."""
        kinds = {kind for kind, count in self.segments.items() if count}
        if self.reason or UNKNOWN in kinds:
            return UNREADABLE
        read = kinds - {EMPTY, PRUNED}
        if not read:
            return NOTHING_READ
        if read == {TREE}:
            return FULL
        if read & {TREE, MIXED}:
            return PARTIAL
        return SCAN if SCAN in read else NO_SCAN


def read_plan(answer: Answer, statistics: Mapping[str, Any]) -> Plan:
    """Read the answer to a verbose single-stage EXPLAIN, segment by segment."""
    if answer.reason:
        return Plan(answer.reason.code)
    try:
        segments = _segments(answer)
    except _Unreadable:
        return Plan("PLAN_UNREADABLE")
    queried, pruned = (
        statistics.get(name)
        for name in ("numSegmentsQueried", "numSegmentsPrunedByServer")
    )
    if type(queried) is not int or type(pruned) is not int:
        return Plan("SEGMENTS_NOT_REPORTED")
    planned = sum(count for kind, count in segments.items() if kind != PRUNED)
    # A server that prunes only some of its segments doesn't list these.
    if planned + pruned != queried or segments.get(PRUNED, 0) > pruned:
        return Plan("SEGMENTS_UNACCOUNTED")
    return Plan(None, segments | ({PRUNED: pruned} if pruned else {}), queried)


def _segments(answer: Answer) -> dict[str, int]:
    names = [str(name).lower() for name in answer.columns]
    try:
        places = [names.index(it) for it in ("operator", "operator_id", "parent_id")]
        rows = [tuple(row[place] for place in places) for row in answer.rows]
    except (ValueError, IndexError):
        raise _Unreadable from None
    head: list[tuple[str, Any]] = []
    plans: list[tuple[int, list[tuple[Any, ...]]]] = []
    for row in rows:
        if start := _START.fullmatch(str(row[0])):
            plans.append((int(start[1]), []))
        elif plans:
            plans[-1][1].append(row)
        else:
            head.append((_name(row[0]), row[1]))
    if not plans or [name for name, _ in head[:1]] != ["BROKER_REDUCE"]:
        raise _Unreadable
    if len(head) > 2 or any(not name.startswith("COMBINE_") for name, _ in head[1:]):
        raise _Unreadable
    found: Counter[str] = Counter()
    for count, steps in plans:
        root = _root(steps, head[-1][1])
        kind = _kind(root)
        if kind != PRUNED and len(head) < 2:
            raise _Unreadable
        found[kind] += count
    return dict(found)


def _name(operator: object) -> str:
    """Return the name of an operator, never a word from its predicate."""
    found = _NAME.match(str(operator))
    if found is None:
        raise _Unreadable
    return found[1]


def _root(rows: Sequence[tuple[Any, ...]], above: Any) -> _Step:
    """Link the operators of one plan by their ids. ``above`` is that of the combine.

    Pinot 1.6.1 skips the id of the operator that joins two filters. Below a
    DOC_ID_SET, such a gap is only accepted with two filters that read no star-tree.
    """
    steps: dict[int, _Step] = {}
    # By the id that is missing: what reads from it, and the filters that name it.
    gaps: dict[int, tuple[_Step, list[int]]] = {}
    for operator, own, parent in rows:
        if type(own) is not int or type(parent) is not int or own in steps:
            raise _Unreadable
        step = _Step(_name(operator))
        if not steps:
            if parent != above:
                raise _Unreadable
        elif parent in steps:
            steps[parent].children.append(step)
        elif (reader := steps.get(parent - 1)) and reader.name == "DOC_ID_SET":
            if parent not in gaps:
                gaps[parent] = (reader, [])
            gaps[parent][1].append(own)
            reader.children.append(step)
        else:
            raise _Unreadable
        steps[own] = step
    if not steps:
        raise _Unreadable
    for missing, (reader, found) in gaps.items():
        if (
            missing in steps
            or found != [missing + 1, missing + 2]
            or len(reader.children) != 2
            or any(it.name not in _UNLINKED or it.children for it in reader.children)
        ):
            raise _Unreadable
    return next(iter(steps.values()))


def _kind(root: _Step) -> str:
    """Tell how the segments of one plan are read."""
    names = [child.name for child in root.children]
    if root.name == _ALL_PRUNED and not names:
        return PRUNED
    if root.name == "AGGREGATE_NO_SCAN":
        return UNKNOWN if names else NO_SCAN
    if root.name == "FAST_FILTERED_COUNT":
        if len(names) != 1:
            return UNKNOWN
        if names == ["FILTER_EMPTY"] and not root.children[0].children:
            return EMPTY
        return NO_SCAN if _scan_filter(root.children[0]) else UNKNOWN
    if root.name not in _AGGREGATES or not names:
        return UNKNOWN
    kinds = {_subplan(child) for child in root.children}
    if UNKNOWN in kinds:
        return UNKNOWN
    # A FILTER that no row of the segment can pass reads nothing.
    read = kinds - {EMPTY}
    if not read:
        return EMPTY
    return next(iter(read)) if len(read) == 1 else MIXED


def _subplan(step: _Step) -> str:
    """Tell what the aggregates of one FILTER read."""
    while step.name in {"TRANSFORM", "PROJECT"} and len(step.children) == 1:
        step = step.children[0]
    if step.name != "DOC_ID_SET" or not step.children:
        return UNKNOWN
    # The main filter and that of an aggregate can stand next to each other here.
    if len(step.children) == 1 and not step.children[0].children:
        if step.children[0].name == "FILTER_STARTREE_INDEX":
            return TREE
        if step.children[0].name == "FILTER_EMPTY":
            return EMPTY
    return SCAN if all(_scan_filter(child) for child in step.children) else UNKNOWN


def _scan_filter(step: _Step) -> bool:
    """Check every link. A control must not hide a star-tree below another filter."""
    pending = [step]
    while pending:
        item = pending.pop()
        if item.name in _SCAN_LEAVES:
            if item.children:
                return False
        elif item.name == "FILTER_NOT":
            if len(item.children) != 1:
                return False
        elif item.name in {"FILTER_AND", "FILTER_OR"}:
            if len(item.children) < 2:
                return False
        elif item.name in {"FILTER_COMBINED", "FILTER_ROW_LEVEL_SECURITY"}:
            if len(item.children) != 2:
                return False
        else:
            return False
        pending.extend(item.children)
    return True


def shortfall(
    plan: Plan, control: Plan, statistics: Sequence[Mapping[str, Any]]
) -> str | None:
    """Say what a proof lacks apart from equal rows, or None if nothing does.

    ``control`` is the plan without star-trees. ``statistics`` are those of every
    complete answer of both arms.
    """
    if plan.finding != FULL:
        return plan.finding
    if control.finding == UNREADABLE:
        return "control_unreadable"
    if control.segments.get(TREE) or control.segments.get(MIXED):
        return "control_reads_star_tree"
    if control.finding == NOTHING_READ:
        return "control_reads_nothing"
    asked = [control.queried, *(it.get("numSegmentsQueried") for it in statistics)]
    if any(type(number) is not int or number != plan.queried for number in asked):
        return "segments_changed"
    scanned = (it.get("numDocsScanned") for it in statistics)
    if any(type(number) is not int or number <= 0 for number in scanned):
        return "no_rows_read"
    return None


@dataclass
class Recorder:
    """Hand queries to Pinot, and keep the last native answer for its counters."""

    pinot: Pinot
    last: NativeQueryResult | None = None

    @property
    def database(self) -> str:
        """Name the database."""
        return self.pinot.database

    @property
    def statistics(self) -> Mapping[str, Any]:
        """Return the counters of the last answer."""
        return self.last.query_statistics if self.last else {}

    def run_generated_query(
        self,
        sql: str,
        *,
        table: str,
        options: Sequence[str],
        timeout_ms: int,
        request_id: str,
    ) -> NativeQueryResult:
        """Run one statement, and keep all that Pinot says."""
        self.last = None
        self.last = self.pinot.run_generated_query(
            sql,
            table=table,
            options=options,
            timeout_ms=timeout_ms,
            request_id=request_id,
        )
        return self.last

    def get_table_definition(self, table_name: str) -> dict[str, Any] | None:
        """Return a table's schema and configs."""
        return self.pinot.get_table_definition(table_name)

    def is_table_visible(self, table_name: str) -> bool:
        """Tell whether the table filter shows a table."""
        return self.pinot.is_table_visible(table_name)


def is_ordered(sql: str) -> bool:
    """Tell whether the SQL promises an order. SQL that can't be read is held to one."""
    try:
        return sqlglot.parse_one(sql).args.get("order") is not None
    except SqlglotError:
        return True


# The proof for the metrics of a model.


@dataclass(frozen=True)
class Proof:
    """What was found about one metric.

    ``kind`` is its forecast class, or None if it couldn't be planned. ``problem`` says
    why a metric of class A isn't proven.
    """

    metric: str
    kind: str | None
    problem: str | None = None
    grouped_by: str | None = None
    segments: int = 0


_PROBLEMS = {
    PARTIAL: "some segments or subplans read no star-tree",
    SCAN: "the plan reads no star-tree",
    NO_SCAN: "Pinot answers it from metadata or an index, so no star-tree was seen",
    NOTHING_READ: "no segment had anything to read in this window",
    "control_unreadable": "the plan without star-trees can't be read",
    "control_reads_star_tree": "the control still reads a star-tree",
    "control_reads_nothing": "the plan without star-trees reads nothing",
    "segments_changed": "the plans and the answers are not about the same segments",
    "no_rows_read": "no row was read, so equal answers show nothing",
}


def prove(service: Service, model: Model, window: TimeRange | None) -> Iterator[Proof]:
    """Prove the star-tree coverage of every metric that is forecast as class A.

    Each is asked for ``window``, or for the last complete day. The policy of the model
    limits that range, and the control only runs once the plan shows full coverage.
    """
    session = service.session(model.id)
    bound = session.bound
    if bound.time is None:
        time = TimeSpec()
    elif window is not None:
        time = TimeSpec(range=window)
    elif ranges := _ranges(session, None):
        time = ranges[0]
    else:
        raise ValueError("the policy allows no range to prove the metrics in")
    for metric in model.metrics:
        try:
            yield _metric(service, bound, metric.id, time)
        except UNREACHABLE as error:
            # Its message can hold addresses.
            problem = f"Pinot can't be asked ({type(error).__name__})"
            yield Proof(metric.id, None, problem)


def _metric(service: Service, bound: Bound, metric: str, time: TimeSpec) -> Proof:
    sql, options, problem = _planned(service, bound, metric, time)
    if problem == "COST_CLASS_NOT_ALLOWED":
        # The policy keeps the query from running, so nobody is promised a star-tree.
        return Proof(metric, "not allowed")
    if problem:
        return Proof(metric, None, f"it can't be planned ({problem})")
    kind = predict(sql, bound.table)["class"]
    if kind != "A":
        return Proof(metric, kind)
    if bound.time is None:
        text = "the dataset has no time column, so the control would scan all of it"
        return Proof(metric, kind, text)
    finding, segments = _try(service, bound, sql, options)
    if finding != NO_SCAN:
        return Proof(metric, kind, _said(finding), None, segments)
    # Pinot can count without reading a row or a star-tree. Groups make it read one.
    for name in _groupings(bound):
        sql, options, problem = _planned(service, bound, metric, time, name)
        if problem or predict(sql, bound.table)["class"] != "A":
            continue
        finding, segments = _try(service, bound, sql, options)
        if finding != NO_SCAN:
            return Proof(metric, kind, _said(finding), name, segments)
    return Proof(metric, kind, _said(finding))


def _said(finding: str | None) -> str | None:
    if finding is None:
        return None
    return _PROBLEMS.get(finding, finding)


def _groupings(bound: Bound) -> list[str]:
    """List the dimensions that every part has in a star-tree, short lists first."""
    parts = [
        {name for tree in part.get("star_trees") or () for name in tree["dimensions"]}
        for part in bound.table.parts.values()
    ]
    held = set.intersection(*parts) if parts else set()
    found = [
        name
        for name, item in bound.dimensions.items()
        if item.column.name in held
        and item.column.single_value
        and item.column.type != "TIMESTAMP"
        and not (item.spec.hidden or item.is_closed)
    ]
    return sorted(found, key=lambda name: bound.dimensions[name].values is None)


def _planned(
    service: Service, bound: Bound, metric: str, time: TimeSpec, by: str | None = None
) -> tuple[str, list[str], str | None]:
    """Plan a metric as the server does. The last item says why there is no plan."""
    model = bound.model
    request = QueryRequest(
        dataset=model.id,
        metrics=[metric],
        dimensions=[by] if by else [],
        time=time,
        limit=model.policy.max_rows if by else 1,
        dry_run=True,
    )
    content = service.query_metrics(request).content
    if content["status"] != "planned":
        reasons = (content.get("refusal") or {}).get("reasons") or []
        if "incomplete" in content:
            reasons = [content["incomplete"]]
        codes = dict.fromkeys(str(item.get("code")) for item in reasons)
        return "", [], ", ".join(codes) or content["status"]
    plan = content["plan"]
    return plan["sql"], [it for it in plan["options"].split(";") if it], None


def _try(
    service: Service, bound: Bound, sql: str, options: Sequence[str]
) -> tuple[str | None, int]:
    """Say what one query lacks for a proof, and how many segments it read."""
    recorder = Recorder(service.source.pinot)
    call = f"semantic-coverage-{uuid4().hex}"

    def ask(text: str, step: str, *more: str) -> tuple[Answer, Mapping[str, Any]]:
        answer = run(
            recorder,
            text,
            table=bound.table.name,
            timeout_ms=bound.model.policy.timeout_ms,
            request_id=f"{call}-{step}",
            options=[*options, *more],
        )
        return answer, recorder.statistics

    explain = f"EXPLAIN PLAN FOR {sql}"
    plan = read_plan(*ask(explain, "plan", VERBOSE))
    if plan.reason:
        return f"the plan can't be used ({plan.reason})", 0
    if plan.finding != FULL:
        return plan.finding, 0
    control = read_plan(*ask(explain, "control-plan", VERBOSE, NO_TREE))
    if found := shortfall(plan, control, ()):
        return found, 0
    # Only now, since the control can scan the whole window.
    answers = [ask(sql, "tree"), ask(sql, "control", NO_TREE)]
    for answer, _ in answers:
        if answer.reason:
            return f"an answer is incomplete ({answer.reason.code})", 0
    if found := shortfall(plan, control, [statistics for _, statistics in answers]):
        return found, 0
    compared = compare(answers[0][0], answers[1][0], is_ordered(sql))
    if compared != SAME:
        return f"the rows without star-trees are {compared}", 0
    return None, plan.segments[TREE]
