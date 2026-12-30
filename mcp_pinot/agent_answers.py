"""The one answer that an agent gets, whichever tool made it: ``psm.result/v1``.

Context, compiled and verified answers come from the semantic layer, and governed SQL
from ``agent_sql``. All of them leave here as the same envelope, with one verdict:

* ``complete``: the rows, or the context, are the whole answer.
* ``truncated``: the rows are only the first ones. They are never a total.
* ``incomplete``: the answer can't be shown as whole. No rows.
* ``refused``: the request can't run as it is. No rows.
* ``needs_clarification``: only the user can say what is meant. No rows.

A dry run has the verdict ``incomplete`` and ``planned: true``, so
that nobody takes it for an answer. ``answered`` says whether the verdict comes with
the answer. Rows are only ever sent with ``complete`` and ``truncated``, and only if the
evidence for them is there.
"""

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta, tzinfo
from decimal import Decimal, InvalidOperation
import hashlib
import json
import re
from time import monotonic
from types import MappingProxyType
from typing import Any, Literal, get_args
from uuid import uuid4

from .agent_sql import Checked, Refusal, SqlClient, _end, check
from .agent_sql_budget import budget_refusal
from .models import (
    QueryExecutionResult,
    QueryResult,
    QueryVerdict,
    ReadQueryOptions,
)
from .observability import query_request_id
from .pinot_client import PinotBrokerQueryError
from .semantic import deadlines
from .semantic.budget import groups_limit
from .semantic.findings import RETRY, Reason
from .semantic.physical import coerce, shown_value
from .semantic.request import Filter
from .semantic.results import CONTRACT as LEGACY_CONTRACT
from .semantic.results import (
    Result,
    Status,
    clean,
    compact,
    fitting,
    reason_content,
    render,
    table,
)
from .semantic.service import DESCRIBE, LOOKUP, QUERY, UNREACHABLE, VERIFIED, Service
from .semantic.source import BEFORE_DISPATCH, TRANSPORT_TIMEOUTS, CheckFailedError
from .semantic.syntax import conditions_of
from .semantic.timeline import format_instant, load_zone, same_zone
from .semantic.windows import Window
from .verdict import judge_page

CONTRACT = "psm.result/v1"
# A call has this long for its checks and its query, and the query gets part of it.
TOTAL_MS, SQL_MS = 4_500, 4_000
APPLICATION = "mcp-pinot-agent"
# What is kept back for reading the answer, and the least time that a query is worth.
_SPARE_MS, _LEAST_MS = 250, 200

type Tier = Literal["context", "compiled", "verified", "governed_sql", "legacy_sql"]
TOOL = "read_query"
TIER: Tier = "governed_sql"
_TIERS: Mapping[str, Tier] = {
    "find_metrics": "context",
    DESCRIBE: "context",
    LOOKUP: "context",
    QUERY: "compiled",
    VERIFIED: "verified",
}
VERDICTS = ("complete", "truncated", "incomplete", "refused", "needs_clarification")
_DELIVERS = ("complete", "truncated")
_STATUSES = get_args(Status)
# What the semantic layer says in its own way, and what is made of it here.
_LEGACY = {
    "contract",
    "status",
    "verdict",
    "refusal",
    "incomplete",
    "clarification",
    "next_row",
}
_ROWS = ("columns", "rows", "row_count", "total_rows", "sorted_by")
# The fields in the order in which they are sent. Others that a tool adds follow them.
_ORDER = (
    "contract",
    "status",
    "tool",
    "tier",
    "verdict",
    "answered",
    "executed",
    "planned",
    "summary",
    "reasons",
    "questions",
    "next_step",
    "follow_ups",
    "datasets",
    "other_datasets",
    "more_datasets",
    "dataset",
    "columns",
    "rows",
    "row_count",
    "total_rows",
    "sorted_by",
    "always_applied",
    "assumptions",
    "approximation",
    "notices",
    "time",
    "as_of",
    "plan",
    "provenance",
    "cost",
    "request",
)
_CATALOG = ("datasets", "dataset", "other_datasets", "more_datasets")
# Never left out, although they are false or empty.
_KEEP = ("answered", "executed", "rows")
_AFTER: Mapping[str, str] = {
    "fix_request": "Change the request as the reasons say, then send it again.",
    "retry_later": "Tell the user why there is no answer yet, and try again later.",
    "do_not_retry": "Don't send this again. Tell the user why there is no answer.",
}
_WORST = ("do_not_retry", "retry_later", "fix_request")
_PLANNED = "To run it, send the same request again without dry_run."
_TOO_LONG = (
    "The rows are too long to show them all. Ask for fewer at a time, or add a filter."
)
_OWN_SQL = (
    "This is SQL that the caller wrote. Its numbers are not metrics that the model "
    "defines, so tell the user that the definition is the caller's own."
)
_ONE_TOTAL = (
    "If the question wants one number for this whole time, don't add up the rows. Send "
    "this"
)
_SQL_TOTAL = (
    "If the question wants one number for the whole time, don't add up these rows. "
    "Send the aggregate again without GROUP BY."
)
_MAX_TEXT = 2000
# What Pinot's error codes mean for a caller of governed SQL (see engine.judge).
_BROKER: Mapping[int, str] = {
    150: "INVALID_REQUEST",
    700: "INVALID_REQUEST",
    710: "INVALID_REQUEST",
    180: "ACCESS_DENIED",
    191: "TABLE_DISABLED",
    235: "SERVERS_MISSING",
    305: "SERVERS_MISSING",
    240: "TIMEOUT",
    250: "TIMEOUT",
    400: "TIMEOUT",
    427: "TIMEOUT",
    245: "RESOURCE_LIMIT_REACHED",
    246: "RESOURCE_LIMIT_REACHED",
}
_WHY: Mapping[str, str] = {
    "INVALID_REQUEST": (
        "Pinot rejected the SQL. Check the names of columns and functions, and the "
        "syntax."
    ),
    "ACCESS_DENIED": "Pinot doesn't let this server read the table.",
    "TABLE_DISABLED": "The table, or a part of it, is disabled in Pinot.",
    "SERVERS_MISSING": "Some segments of the table are not available right now.",
    "TIMEOUT": "Pinot did not finish within the time limit.",
    "RESOURCE_LIMIT_REACHED": "The query needed more resources than Pinot allows.",
    "BROKER_EXCEPTION": "Pinot reported an error.",
}
# What the verdict of a query that ran says, as a code of the layer.
_FROM_QUERY: Mapping[str, str] = {
    "EXECUTION_LIMIT_REACHED": "RESOURCE_LIMIT_REACHED",
    "SERVERS_MISSING": "SERVERS_MISSING",
    "PARTIAL_RESPONSE": "PARTIAL_RESULT",
    "OFFSET_IGNORED": "INVALID_REQUEST",
    "GROUP_TRIMMING": "NUM_GROUPS_LIMIT_REACHED",
}
_REFUSED = {"INVALID_REQUEST", "ACCESS_DENIED", "TABLE_DISABLED"}
_SAFE_ID = re.compile(r"[A-Za-z0-9._:-]{1,128}")


# The envelope.


def _reason(reason: Reason) -> dict[str, Any]:
    """Write a reason, with what the caller can do about it."""
    return reason_content(reason) | {"retry": RETRY.get(reason.code, "do_not_retry")}


def _after(reasons: Sequence[Mapping[str, Any]]) -> str:
    """Say what to do next, as the reason that is hardest to get past says."""
    retries = {item.get("retry", "do_not_retry") for item in reasons}
    return _AFTER[min(retries or {"do_not_retry"}, key=_WORST.index)]


def _finish(fields: Mapping[str, Any]) -> dict[str, Any]:
    """Put the fields in order, and leave out what is empty."""
    kept = compact(fields) | {name: fields[name] for name in _KEEP if name in fields}
    if "verdict" in kept:
        # Clients that read ``status`` get the same word as those that read the verdict.
        kept["status"] = kept["verdict"]
    first = [name for name in _ORDER if name in kept]
    rest = [name for name in kept if name not in _ORDER]
    return {"contract": CONTRACT} | {name: kept[name] for name in (*first, *rest)}


def _stopped(
    tool: str,
    tier: Tier,
    verdict: str,
    reasons: Sequence[Reason],
    next_step: str = "",
    executed: bool = False,
) -> dict[str, Any]:
    """Say that there is no answer, and why. No row can be in it."""
    items = [_reason(reason) for reason in reasons]
    return _finish(
        {
            "tool": tool,
            "tier": tier,
            "verdict": verdict,
            "answered": False,
            "executed": executed,
            "reasons": items,
            "next_step": next_step or _after(items),
        }
    )


# From the semantic layer.


def semantic_answer(tool: str, result: Result) -> dict[str, Any]:
    """Write the result of a tool of the semantic layer as a ``psm.result/v1`` answer.

    ``tool`` is one of ``find_metrics``, ``describe_dataset``, ``lookup_values``,
    ``query_metrics`` and ``run_verified_query``. What the result has is kept, but rows
    are only sent for ``complete`` and ``truncated``. Rows that don't fit their columns,
    or a query that doesn't show which query Pinot ran, make it ``incomplete``.
    ``executed`` is true if any query was sent to Pinot for the result, the checks and
    the probes of a dry run included. Its ``cost`` says how many.
    """
    tier = _TIERS.get(tool)
    if tier is None:
        raise ValueError(f"There is no semantic tool {tool!r}.")
    content = result.content
    status = content.get("status")
    if status not in _STATUSES or content.get("contract") != LEGACY_CONTRACT:
        said = "The result of the tool is not in the form that it documents."
        reason = Reason("UNVERIFIABLE_RESPONSE", said)
        return _stopped(tool, tier, "incomplete", [reason])
    planned = status == "planned"
    verdict = "incomplete" if planned else str(status)
    reasons = _reasons_of(content)
    step = content.get("next_step")
    flaw = _flaw(tier, content) if verdict in _DELIVERS else ""
    if flaw:
        verdict, step = "incomplete", _AFTER["do_not_retry"]
        said = f"The rows can't be shown as an answer, because {flaw}."
        reasons.append(_reason(Reason("UNVERIFIABLE_RESPONSE", said)))
    elif verdict == "complete" and _is_cut(content):
        verdict, step = "truncated", step or _TOO_LONG
    answered = verdict in _DELIVERS
    fields = {name: value for name, value in content.items() if name not in _LEGACY}
    if not answered:
        for name in _ROWS:
            fields.pop(name, None)
    sentence = str(content.get("verdict", ""))
    if verdict == "complete" and "rows" not in content and ". " in sentence:
        # What a tool says of a list that has no rows, such as how many datasets.
        fields.setdefault("summary", sentence.partition(". ")[2])
    fields |= {
        "tool": tool,
        "tier": tier,
        "verdict": verdict,
        "answered": answered,
        "executed": _asked(content),
        "reasons": reasons,
        "questions": content.get("clarification", {}).get("open_items", []),
        "next_step": step or (_PLANNED if planned else ""),
    }
    if planned:
        fields["planned"] = True
    if answered and tool == QUERY and (request := _whole(content)):
        fields["follow_ups"] = [
            *content.get("follow_ups", []),
            {"why": _ONE_TOTAL, "tool": QUERY, "arguments": request},
        ]
    return _finish(fields)


def _whole(content: Mapping[str, Any]) -> dict[str, Any] | None:
    """Write the request for one total over the time and filters of split rows.

    There is none for rows that aren't split, and none with ``having``, which has no
    meaning for a total: it would count groups that the rows leave out.
    """
    request = content.get("request")
    if not isinstance(request, Mapping) or request.get("having"):
        return None
    time = request.get("time") or {}
    is_split = request.get("dimensions") or time.get("grain", "total") != "total"
    if not is_split or (content.get("status") == "complete" and not content["rows"]):
        return None
    left_out = {"dimensions", "order_by", "limit", "time"}
    whole = {name: value for name, value in request.items() if name not in left_out}
    if time:
        whole["time"] = {**time, "grain": "total"}
    if as_of := content.get("as_of"):
        whole["as_of"] = as_of
    return whole


def _asked(content: Mapping[str, Any]) -> bool:
    """Tell whether the result says that it sent queries to Pinot."""
    cost = content.get("cost")
    return isinstance(cost, Mapping) and bool(cost.get("queries"))


def _reasons_of(content: Mapping[str, Any]) -> list[dict[str, Any]]:
    """List why there is no answer: the reasons of a refusal or of an incomplete one."""
    found = [
        {**item, "retry": RETRY.get(item["code"], "do_not_retry")}
        for item in content.get("refusal", {}).get("reasons", [])
    ]
    if item := content.get("incomplete"):
        found.append({**item, "retry": item.get("retry", "do_not_retry")})
    return found


def _flaw(tier: Tier, content: Mapping[str, Any]) -> str:
    """Say what is missing from rows that are to be shown as an answer, or nothing."""
    rows, columns = content.get("rows"), content.get("columns")
    if rows is not None or tier != "context":
        if not isinstance(rows, list) or not isinstance(columns, list):
            return "it has no rows or no columns"
        if any(not _fits(row, len(columns)) for row in rows):
            return "a row doesn't fit the columns"
        if content.get("row_count", len(rows)) != len(rows):
            return "the number of rows is not the one that it says"
        total = content.get("total_rows")
        if isinstance(total, int) and total < len(rows):
            return "it says there are fewer rows than it shows"
    if tier in {"compiled", "verified"}:
        cost, source = content.get("cost"), content.get("provenance")
        if (
            not isinstance(cost, Mapping)
            or not cost.get("queries")
            or not isinstance(source, Mapping)
            or not source.get("request_id")
        ):
            return "it doesn't show which query Pinot ran"
    return ""


def _fits(row: object, width: int) -> bool:
    return isinstance(row, list | tuple) and len(row) == width


def _is_cut(content: Mapping[str, Any]) -> bool:
    """Tell whether a result says that there are more rows than it has."""
    total = content.get("total_rows")
    return isinstance(total, int) and total > len(content.get("rows", ()))


# One total for a host that knows what it asked for.


def single_total(
    answer: Mapping[str, Any],
    *,
    dataset: str,
    metric: str,
    start: datetime,
    end: datetime,
    filters: Sequence[Mapping[str, Any]] = (),
    zone: str = "",
) -> str | None:
    """Write one total from a ``query_metrics`` answer, or nothing.

    ``answer`` is what ``semantic_answer`` or ``tenant_view`` returned to the host,
    never text or JSON from a model. The other arguments are what the host knows that
    the user wants, with ``start`` included, ``end`` excluded and both with a time
    zone. ``filters`` are all the conditions that the user asked for, with stored
    values, and the answer has to have exactly those. ``zone``, if given, has to be
    the zone of the answer. ``Z``, ``UTC`` and ``Etc/UTC`` are one zone.

    ``None`` means that the answer doesn't prove this total: it isn't complete, it is
    for something else, it is split, its filters differ, its time isn't all covered by
    the data, or it has no number. Then query again, or say that there is no total.
    """
    return _total_text(
        answer,
        dataset=dataset,
        metric=metric,
        start=start,
        end=end,
        filters=filters,
        zone=zone,
    )


def _total_text(
    answer: Mapping[str, Any],
    *,
    dataset: str,
    metric: str,
    start: datetime,
    end: datetime,
    filters: Sequence[Mapping[str, Any]],
    zone: str,
    max_lag: timedelta = timedelta(0),
    types: Mapping[str, tuple[str, tzinfo]] = MappingProxyType({}),
) -> str | None:
    """Do the work of ``single_total``.

    ``types`` lets us compare filters in their column types, including TIMESTAMP
    values by instant. Without a schema, all values must match as written.

    ``max_lag`` is only for ``total_reply``, on the answer to a query that it has just
    sent for ``start`` and ``end``, without an ``as_of``. Such an answer may end where
    the data ends, if that is at most ``max_lag`` before ``end``. An envelope from
    elsewhere could have been asked for any shorter time.
    """
    conditions = _conditions_text(filters)
    if _total_flaws(
        answer,
        dataset=dataset,
        metric=metric,
        start=start,
        end=end,
        filters=filters,
        zone=zone,
        max_lag=max_lag,
        types=types,
    ):
        return None
    [column], [[value]] = answer["columns"], answer["rows"]
    unit = f" {column['unit']}" if column.get("unit") else ""
    lines = [f"{metric}: {value}{unit}, {answer['time']['text']}.", *conditions]
    return "\n".join([*lines, *_caveats(answer), _source(answer["provenance"])])


def _conditions_text(filters: Sequence[Mapping[str, Any]]) -> list[str]:
    """Write the conditions that the user asked for, one sentence each."""
    return [
        f"Only where {name} {op.replace('_', ' ')} "
        f"{', '.join(map(_condition_value, values))}."
        for name, op, values in _conditions_asked(filters)
    ]


def _condition_value(value: str) -> str:
    """Quote a value as JSON if, as it is, it could be read as something else."""
    printable = value.isprintable()
    if (
        value
        and printable
        and value == value.strip()
        and set(value).isdisjoint(",\"'\\")
    ):
        return value
    # Characters that don't print, such as line separators, are written as escapes.
    return json.dumps(value, ensure_ascii=not printable)


def _total_flaws(
    answer: Mapping[str, Any],
    *,
    dataset: str,
    metric: str,
    start: datetime,
    end: datetime,
    filters: Sequence[Mapping[str, Any]],
    zone: str,
    max_lag: timedelta = timedelta(0),
    types: Mapping[str, tuple[str, tzinfo]] = MappingProxyType({}),
) -> tuple[str, ...]:
    """Name what keeps an answer from being this total. Nothing means that it is.

    ``answer`` is for one that isn't a complete ``query_metrics`` answer, and
    ``unclear`` for one that doesn't say what it covers. The others are what
    ``scope_differences`` of ``agent_totals`` documents.
    """
    if (
        answer.get("contract") != CONTRACT
        or answer.get("tool") != QUERY
        or answer.get("verdict") != "complete"
        or answer.get("answered") is not True
    ):
        return ("answer",)
    try:
        request, time, source = answer["request"], answer["time"], answer["provenance"]
        columns, rows = answer["columns"], answer["rows"]
        named = [column.get("name") for column in columns]
        covered = [
            datetime.fromisoformat(time[name])
            for name in ("start", "end", "data_through")
        ]
        if any(t.utcoffset() is None for t in (start, end, *covered)):
            return ("unclear",)
        # A local clock reading can name two different instants at a DST fold.
        start, end = start.astimezone(UTC), end.astimezone(UTC)
        covered = [t.astimezone(UTC) for t in covered]
        # A time without an offset is one in the zone of its request.
        asked = _conditions_asked(
            request.get("filters", ()),
            types,
            load_zone(time["zone"]) if types else None,
        )
        expected = _conditions_asked(
            filters, types, load_zone(zone) if types and zone else None
        )
    except (KeyError, TypeError, ValueError, OverflowError):
        return ("unclear",)
    model = str(source.get("model", "")).partition("@")[0]
    flaws = {
        "dataset": request.get("dataset") != dataset or model != dataset,
        "metric": request.get("metrics") != [metric] or metric not in named,
        "filters": asked != expected,
        "period": covered[0] != start
        or not start < covered[1] <= end
        # Short of the end only where the data ends, and not by more than allowed.
        or (
            covered[1] < end
            and (covered[1] != covered[2] or end - covered[1] > max_lag)
        ),
        "zone": bool(zone) and not same_zone(time.get("zone"), zone),
        "coverage": covered[2] < covered[1],
        "shape": any(request.get(name) for name in ("dimensions", "having"))
        or time.get("grain") != "total"
        or not _is_one_number(columns, rows),
    }
    return tuple(name for name, is_flaw in flaws.items() if is_flaw)


def _is_one_number(columns: Any, rows: Any) -> bool:
    """Tell whether a result is one number of one metric, and nothing else."""
    try:
        [column] = columns
        [[value]] = rows
        number = Decimal(str(value))
    except (TypeError, ValueError, InvalidOperation):
        return False
    return (
        column.get("kind") == "metric"
        and not isinstance(value, bool)
        and number.is_finite()
    )


def _conditions_asked(
    filters: Sequence[Mapping[str, Any]],
    types: Mapping[str, tuple[str, tzinfo]] = MappingProxyType({}),
    zone: tzinfo | None = None,
) -> list[tuple[str, str, list[str]]]:
    """Write filters so that two ways of writing the same condition compare equal."""
    same = {"eq": "in", "ne": "not_in"}
    found = []
    for item in filters:
        read = Filter.model_validate(item)
        op = same.get(read.op, read.op)
        values = read.values
        if read.dimension in types:
            kind, local = types[read.dimension]
            values = [_filter_text(value, kind, zone or local) for value in values]
        found.append((read.dimension, op, sorted(set(values))))
    return sorted(found)


def _filter_text(text: str, kind: str, zone: tzinfo) -> str:
    """Use the same conversion as the query, keeping markers such as null."""
    try:
        value = coerce(text, kind, zone)
    except ValueError:
        return text
    if kind == "TIMESTAMP" and isinstance(value, int):
        return format_instant(value)
    if isinstance(value, Decimal):
        digits = f"{value:f}"
        return digits.rstrip("0").rstrip(".") if "." in digits else digits
    return shown_value(value)


# What a tenant may see.

# The fields of an answer that a tenant gets. Anything else is left out, so that a new
# field reaches tenants only when someone adds it here.
_TENANT_FIELDS = frozenset(
    {
        *_ORDER,
        "identity",
        "access",
        "permissions",
        "tools",
        "budget",
        "freshness",
        "tenant_binding",
    }
) - {"plan", "provenance", "cost"}
_TENANT_PROVENANCE = ("model", "hash", "owner", "verified_query", "verified_by")
# Physical scan counts can change when other tenants write to a shared segment.
_TENANT_COST = ("queries", "time_ms", "answer_query_sent")
# Reasons whose own words can describe the shared cluster, such as server counts.
_CLUSTER_WORDS: Mapping[str, str] = {
    "SERVERS_MISSING": "Pinot couldn't read all of the data right now.",
    "PARTIAL_RESULT": "Pinot couldn't read all of the data right now.",
    "BROKER_UNAVAILABLE": "Pinot can't take the query right now.",
    "BROKER_EXCEPTION": "Pinot reported an error.",
    "INTERNAL_ERROR": "Pinot refused the query.",
    "STALE_MODEL": "The dataset isn't available as the model describes it.",
}


def tenant_view(answer: Mapping[str, Any]) -> dict[str, Any]:
    """Keep only what a tenant may see of an answer.

    SQL shows only as a hash, the physical table and the cost model's estimates are
    left out, the cost keeps the counts of the tenant's own statements, and reasons
    that could describe the shared cluster get plain words.
    """
    kept = {name: value for name, value in answer.items() if name in _TENANT_FIELDS}
    source = answer.get("provenance")
    if isinstance(source, Mapping):
        shown = {name: source[name] for name in _TENANT_PROVENANCE if name in source}
        if sql := source.get("sql"):
            shown["sql_sha256"] = _sha256(str(sql))
        if request_id := source.get("request_id"):
            shown["request_id"] = request_id
        kept["provenance"] = shown
    cost = answer.get("cost")
    if isinstance(cost, Mapping):
        kept["cost"] = {name: cost[name] for name in _TENANT_COST if name in cost}
    plan = answer.get("plan")
    if isinstance(plan, Mapping) and plan.get("sql"):
        kept["plan"] = {"sql_sha256": _sha256(str(plan["sql"]))}
    dataset = answer.get("dataset")
    if isinstance(dataset, Mapping):
        kept["dataset"] = {name: v for name, v in dataset.items() if name != "table"}
    if reasons := answer.get("reasons"):
        kept["reasons"] = [_tenant_reason(item) for item in reasons]
    return kept


def _tenant_reason(reason: Mapping[str, Any]) -> dict[str, Any]:
    code = str(reason.get("code", ""))
    if code not in _CLUSTER_WORDS:
        return dict(reason)
    shown = {"code": code, "message": _CLUSTER_WORDS[code]}
    if "retry" in reason:
        shown["retry"] = reason["retry"]
    return shown


def _sha256(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode()).hexdigest()


# From governed SQL.


@deadlines.agent_budget()
def sql_answer(
    query: str,
    pinot: SqlClient,
    service: Service,
    *,
    remaining_ms: Callable[[], float | None] | None = None,
) -> dict[str, Any]:
    """Check some SQL against the models, run it if it passes, and answer.

    A call has ``TOTAL_MS`` for the checks and the query together, and the query gets
    at most ``SQL_MS`` of it, or the ``timeout_ms`` of the model if that is less. The
    budget of ``semantic.deadlines``, if the call has one, and ``remaining_ms``, which
    says how much time the caller has left, can lower these. Rows that arrive after the
    time are not used. Probes and the answer share the same deadline.
    """
    started, budget = monotonic(), deadlines.current()

    def room() -> float:
        left = [TOTAL_MS - (monotonic() - started) * 1000]
        if remaining_ms and (outside := remaining_ms()) is not None:
            left.append(outside)
        if budget is not None:
            left.append(budget.left_ms())
        return min(left)

    try:
        checked = check(query, pinot, service)
    except Refusal as refusal:
        return _stopped(TOOL, TIER, "refused", refusal.reasons, refusal.next_step)
    except (*TRANSPORT_TIMEOUTS, TimeoutError):
        return _stopped(TOOL, TIER, "incomplete", [Reason("TIMEOUT", _WHY["TIMEOUT"])])
    except UNREACHABLE:
        said = "The definition of the table can't be read now."
        reason = Reason("BROKER_UNAVAILABLE", said)
        return _stopped(TOOL, TIER, "incomplete", [reason])
    # Probes end early enough to leave time for reading the answer.
    session = checked.session
    session.deadline = min(session.deadline, monotonic() + (room() - _SPARE_MS) / 1000)
    try:
        answer = _submit(checked, pinot, room)
    except CheckFailedError as error:
        answer = _stopped(TOOL, TIER, "incomplete", [error.reason])
    except (*TRANSPORT_TIMEOUTS, TimeoutError):
        answer = _stopped(
            TOOL, TIER, "incomplete", [Reason("TIMEOUT", _WHY["TIMEOUT"])]
        )
    except UNREACHABLE:
        reason = Reason(
            "BROKER_UNAVAILABLE", "Pinot could not verify the query limits."
        )
        answer = _stopped(TOOL, TIER, "incomplete", [reason])
    if answer["executed"]:
        # Even if no result arrived, a dispatched statement counts.
        answer.setdefault("cost", {"queries": 1})
    if probes := checked.session.ran:
        cost = answer.setdefault("cost", {})
        cost["answer_query_sent"] = answer["executed"]
        cost["queries"] = len(probes) + int(answer["executed"])
        for name in ("docs_scanned", "time_ms"):
            cost[name] = cost.get(name, 0) + sum(p.cost.get(name, 0) for p in probes)
        if session.forecast:
            cost["prediction"] = session.forecast
        answer["executed"] = True
    elif session.forecast.get("class") == "D":
        # Over a budget, which was seen without sending anything to Pinot.
        answer["cost"] = {
            "queries": 0,
            "answer_query_sent": False,
            "prediction": session.forecast,
        }
    return answer


def _submit(
    checked: Checked, pinot: SqlClient, room: Callable[[], float]
) -> dict[str, Any]:
    # A successful page shorter than the written LIMIT may still be capped.
    rules = None
    if not checked.single or checked.distinct:
        rules = checked.session.broker_rules(check_distinct=checked.distinct)
        if not rules.is_known:
            reason = Reason(
                "UNVERIFIABLE_RESPONSE", "Pinot did not report its effective limits."
            )
            return _stopped(TOOL, TIER, "incomplete", [reason])
        if not checked.single and checked.row_limit > rules.rows:
            reason = Reason(
                "RESOURCE_LIMIT_REACHED",
                f"The broker allows at most {rules.rows} rows.",
                rules.rows,
                checked.row_limit,
            )
            return _stopped(
                TOOL, TIER, "refused", [reason], "Lower LIMIT or narrow the query."
            )
        if checked.distinct and not rules.exact_distinct:
            reason = Reason(
                "EXACTNESS_UNAVAILABLE",
                "The broker rewrites distinct counts to estimates.",
            )
            return _stopped(
                TOOL,
                TIER,
                "refused",
                [reason],
                "Use a metric with explicit approximation.",
            )
    if over := budget_refusal(
        checked.select, checked.table, checked.session, rules.rows if rules else None
    ):
        return _stopped(TOOL, TIER, "refused", [over], "Narrow the query.")
    grouped = not checked.single and (
        checked.select.args.get("group") or checked.select.args.get("distinct")
    )
    budget = deadlines.current()
    cap = min(SQL_MS, checked.model.policy.timeout_ms)
    if budget is not None:
        cap = min(cap, budget.statement_ms)
    spare = room() - _SPARE_MS
    if spare < min(_LEAST_MS, cap):
        said = "The checks used up the time of the call, so the query was not sent."
        reason = Reason("CHECK_TIMEOUT", said)
        return _stopped(TOOL, TIER, "incomplete", [reason])
    timeout_ms = min(cap, spare)
    request_id, sent = _request_id(), monotonic()
    try:
        execution = pinot.execute_query_with_metadata(
            checked.statement,
            max_rows=checked.row_limit,
            timeout_seconds=timeout_ms / 1000,
            request_id=request_id,
            application_name=APPLICATION,
            # The checks of the model are the ones of this engine.
            query_options=ReadQueryOptions(
                use_multi_stage_engine=False,
                # A backstop for rows that arrive after the probe.
                num_groups_limit=(
                    groups_limit(checked.model.policy) if grouped else None
                ),
            ),
        )
    except PinotBrokerQueryError as error:
        reason = _broker_reason(error)
        verdict = "refused" if reason.code in _REFUSED else "incomplete"
        return _stopped(TOOL, TIER, verdict, [reason], executed=True)
    except BEFORE_DISPATCH as error:
        if isinstance(error, TRANSPORT_TIMEOUTS):
            reason = Reason("TIMEOUT", "The call expired before SQL submission.")
        else:
            reason = Reason("BROKER_UNAVAILABLE", "Pinot is unavailable.")
        return _stopped(TOOL, TIER, "incomplete", [reason])
    except TRANSPORT_TIMEOUTS:
        reason = Reason("TIMEOUT", _WHY["TIMEOUT"])
        return _stopped(TOOL, TIER, "incomplete", [reason], executed=True)
    except UNREACHABLE:
        reason = Reason("BROKER_UNAVAILABLE", "Pinot can't take the query right now.")
        return _stopped(TOOL, TIER, "incomplete", [reason], executed=True)
    except ValueError:
        # Pinot's answer was not readable. What it says is not passed on.
        said = "Pinot's answer is not in the form that it documents."
        reason = Reason("UNVERIFIABLE_RESPONSE", said)
        return _stopped(TOOL, TIER, "incomplete", [reason], executed=True)
    if (monotonic() - sent) * 1000 > timeout_ms or room() <= 0:
        # A broker can ignore its time limit, and the answer is too late to be used.
        said = "The answer came after the time limit, so its rows are not used."
        reason = Reason("TIMEOUT", said)
        return _stopped(TOOL, TIER, "incomplete", [reason], executed=True)
    return _from_execution(checked, execution, request_id)


def _request_id() -> str:
    call = query_request_id()
    named = f"{call}-sql" if call else ""
    return named if _SAFE_ID.fullmatch(named) else uuid4().hex


def _broker_reason(error: PinotBrokerQueryError) -> Reason:
    """Say what Pinot rejected, by its numbers. Its own text is not passed on."""
    if error.needs_multi_stage_engine:
        return Reason(
            "INVALID_REQUEST",
            "Pinot says that this SQL needs the multi-stage engine, which governed "
            "SQL does not use.",
        )
    codes = error.broker_error_codes
    code = next((_BROKER[number] for number in codes if number in _BROKER), "")
    code = code or "BROKER_EXCEPTION"
    if error.response_size_capped:
        code = "RESOURCE_LIMIT_REACHED"
    numbers = f" (error {', '.join(map(str, codes))})" if codes else ""
    return Reason(code, f"{_WHY[code].removesuffix('.')}{numbers}.")


def _from_execution(
    checked: Checked, execution: QueryExecutionResult, request_id: str
) -> dict[str, Any]:
    """Judge what Pinot answered, and show rows only if they are the answer."""
    metadata, names = execution.metadata, tuple(execution.columns)
    page = len(execution.rows)
    judged = judge_page(execution, offset=0, page_rows=page, max_offset=0)
    verdict = {"complete": "complete", "truncated": "truncated"}.get(
        judged.status, "incomplete"
    )
    if verdict != "incomplete":
        # Rows only count if Pinot says that it covers all its data. Even a verdict of
        # truncated can hide groups that Pinot dropped, so those are not shown either.
        if metadata.completeness != "complete":
            verdict, judged = "incomplete", QueryVerdict()
        elif execution.group_trimming is not None:
            verdict = "incomplete"
            judged = QueryVerdict(
                status="partial",
                reason="GROUP_TRIMMING",
                summary="Pinot can drop groups for this query, so rows can be missing.",
                next_step="Start ORDER BY with every GROUP BY column.",
            )
        elif checked.single and page != 1:
            verdict = "incomplete"
            judged = QueryVerdict(
                summary="Expected one row for an ungrouped aggregate."
            )
        elif not _as_written(checked, execution):
            verdict = "incomplete"
            summary = "Pinot's columns are not the ones of the SQL."
            judged = QueryVerdict(summary=summary)
    model, stats = checked.model, metadata.native_stats
    fields: dict[str, Any] = {
        "tool": TOOL,
        "tier": TIER,
        "executed": True,
        "always_applied": [item.text for item in model.dataset.default_filters],
        "time": _sql_time(checked),
        "provenance": {
            "model": f"{model.id}@{model.version}",
            "hash": model.hash,
            "owner": model.owner,
            "table": model.dataset.table,
            "sql": checked.statement,
            # The model only admits the SQL. It does not define its numbers.
            "author": "caller",
            "request_id": request_id,
        },
        "cost": {
            "queries": 1,
            "docs_scanned": int(stats.get("numDocsScanned", 0)),
            "time_ms": int(stats.get("timeUsedMs", 0)),
        },
        "next_step": judged.next_step,
    }
    if verdict == "incomplete":
        code = _incomplete_code(judged, execution)
        reasons = [_reason(Reason(code, judged.summary))]
        fields |= {"reasons": reasons, "next_step": judged.next_step or _after(reasons)}
        return _finish(fields | {"verdict": verdict, "answered": False})
    columns = [{"name": name} for name in names]
    if len(execution.column_types) == len(names):
        for column, kind in zip(columns, execution.column_types, strict=True):
            column["type"] = kind
    rows = [[row[name] for name in names] for row in execution.rows]
    shown = fitting(columns, rows)
    if verdict == "complete" and len(shown) < len(rows):
        verdict = "truncated"
        fields |= {"total_rows": len(rows), "next_step": _TOO_LONG}
    elif verdict == "truncated":
        fields["summary"] = judged.summary
    fields |= {
        "verdict": verdict,
        "answered": True,
        "columns": columns,
        "rows": shown,
        "row_count": len(shown),
        "notices": [
            _OWN_SQL,
            *([_SQL_TOTAL] if checked.select.args.get("group") else []),
        ],
    }
    return _finish(fields)


def _sql_time(checked: Checked) -> dict[str, str]:
    """Say in dates which time the SQL covers, so that a wrong end can be seen.

    The check has proven that there is one range, from a start up to an excluded end.
    """
    time = checked.session.bound.time
    if time is None:
        return {}
    name = time.column.name.lower()
    ends = {
        end[0]: end[1]
        for item in conditions_of(checked.select.args.get("where"))
        if (end := _end(item, name, time.clock)) is not None
    }
    window = Window(ends["low"], ends["high"], None, time.zone, time.spec.zone)
    return {
        "start": window.show(window.start),
        "end": window.show(window.end),
        "zone": window.zone_name,
        "text": window.label,
    }


def _as_written(checked: Checked, execution: QueryExecutionResult) -> bool:
    """Tell whether the columns are the SQL's own, and every row has all of them."""
    names = execution.columns
    wanted = [name.lower() for name in checked.columns]
    return [name.lower() for name in names] == wanted and all(
        set(row) == set(names) for row in execution.rows
    )


def _incomplete_code(judged: QueryVerdict, execution: QueryExecutionResult) -> str:
    groups = execution.metadata.execution_limit_flags.get("numGroupsLimitReached")
    if judged.reason == "EXECUTION_LIMIT_REACHED" and groups:
        return "NUM_GROUPS_LIMIT_REACHED"
    return _FROM_QUERY.get(judged.reason or "", "UNVERIFIABLE_RESPONSE")


# From the legacy read_query.

_WHOLE_PAGE = (
    "Filter or aggregate so that one page from offset 0 holds the whole answer, then "
    "run it again."
)
_UNCHECKED_SQL = (
    "This is SQL that the caller wrote, run without the checks of a model. Tell the "
    "user that the definition is the caller's own."
)


def legacy_answer(result: QueryResult) -> dict[str, Any]:
    """Write what the legacy ``read_query`` returned as a ``psm.result/v1`` answer.

    A client calls this itself. ``read_query`` and its schema stay as they are. Rows
    are only kept if they are the whole answer: the verdict and Pinot's evidence both
    say ``complete``, and the page starts at offset 0. A truncated page is left out,
    because the legacy result does not show whether Pinot can have dropped groups.
    The answer has no column types, time range or ``as_of``, which ``read_query`` does
    not return. Its ``tier`` is ``legacy_sql``: no model admitted the SQL.
    """
    metadata = result.metadata
    names = result.columns
    fields: dict[str, Any] = {
        "tool": TOOL,
        "tier": "legacy_sql",
        "executed": True,
        "provenance": compact(
            {
                "author": "caller",
                "request_id": metadata.request_id,
                "query_sha256": metadata.query_sha256,
            }
        ),
    }
    whole = (
        result.verdict.status == "complete"
        and metadata.completeness == "complete"
        and result.offset == 0
        and not result.has_more
        and not result.truncated
        and result.row_count == result.total_rows == len(result.rows)
        and len(set(names)) == len(names)
        and all(set(row) == set(names) for row in result.rows)
    )
    if not whole:
        said = "The legacy result does not show that these rows are the whole answer."
        reasons = [_reason(Reason("UNVERIFIABLE_RESPONSE", said))]
        fields |= {"reasons": reasons, "next_step": _WHOLE_PAGE}
        return _finish(fields | {"verdict": "incomplete", "answered": False})
    columns = [{"name": name} for name in names]
    rows = [[row[name] for name in names] for row in result.rows]
    shown = fitting(columns, rows)
    verdict = "complete"
    if len(shown) < len(rows):
        verdict = "truncated"
        fields |= {"total_rows": len(rows), "next_step": _TOO_LONG}
    fields |= {
        "verdict": verdict,
        "answered": True,
        "columns": columns,
        "rows": shown,
        "row_count": len(shown),
        "notices": [_UNCHECKED_SQL],
    }
    return _finish(fields)


# The text.


def render_answer(answer: Mapping[str, Any]) -> str:
    """Write an answer as text, for agents that only see text.

    It uses the answer as it is now, so a changed ``as_of`` shows in it. Rows are only
    written for an answer that has the verdict ``complete`` or ``truncated`` and says
    that it is answered. Context that has no verdict, such as who the caller is, is
    written as it is.
    """
    delivered = answer.get("verdict") in _DELIVERS and answer.get("answered") is True
    lines = [_headline(answer, delivered)]
    if summary := answer.get("summary"):
        lines.append(clean(str(summary), _MAX_TEXT))
    lines += _time_lines(answer.get("time"))
    for reason in answer.get("reasons", []):
        retry = reason.get("retry", "do_not_retry")
        lines.append(f"- {reason.get('code', '?')} ({retry}): {_said(reason)}")
    for item in answer.get("questions", []):
        code, place = item.get("code", "?"), item.get("field", "?")
        lines.append(f"- {code} at {place}: {item.get('question', '')}")
        lines += [f"  - {_json(choice)}" for choice in item.get("choices", [])]
    lines += _catalog(answer)
    for name, value in answer.items():
        if name not in _ORDER and value is not None:
            lines += _generic(name, value)
    if delivered and "rows" in answer:
        lines += _rows(answer)
    if plan := answer.get("plan"):
        lines += ["", "```sql", str(plan.get("sql", "")), "```"]
        lines += [f"{key}: {value}" for key, value in plan.items() if key != "sql"]
        lines.append("")
    lines += _caveats(answer)
    if step := answer.get("next_step"):
        lines.append(f"Next: {step}")
    lines += [
        f"{item['why']}: {item['tool']} {_json(item['arguments'])}"
        for item in answer.get("follow_ups", [])
    ]
    if as_of := answer.get("as_of"):
        lines.append(f"To cover the same time again, pass as_of: {as_of}")
    if delivered and "rows" in answer and (source := answer.get("provenance")):
        lines.append(_source(source))
    return "\n".join(lines)


def _caveats(answer: Mapping[str, Any]) -> list[str]:
    lines = [f"Always applied: {text}" for text in answer.get("always_applied", [])]
    lines += [f"Read as: {text}" for text in answer.get("assumptions", [])]
    lines += [
        f"Approximate: {item['metric']} is computed with {item['method']}."
        for item in answer.get("approximation", [])
    ]
    return lines + [f"Note: {text}" for text in answer.get("notices", [])]


def _headline(answer: Mapping[str, Any], delivered: bool) -> str:
    verdict = answer.get("verdict")
    if verdict is None and answer.get("tier") == "context":
        return "CONTEXT. Nothing was queried."
    if verdict not in VERDICTS or (verdict in _DELIVERS and not delivered):
        return "UNVERIFIED. This has no valid verdict, so don't treat it as complete."
    codes = " ".join(
        dict.fromkeys(str(item.get("code", "?")) for item in answer.get("reasons", []))
    )
    codes = f" {codes}" if codes else ""
    if answer.get("planned"):
        return "PLANNED. The query for the answer was not run, so there are no rows."
    if verdict == "complete":
        return _complete(answer)
    if verdict == "truncated":
        return _truncated(answer)
    if verdict == "incomplete":
        return (
            f"INCOMPLETE{codes}. No rows are shown, because they would not be the "
            "whole answer."
        )
    if verdict == "refused":
        ran = "Pinot was queried." if answer.get("executed") else "Nothing was run."
        return f"REFUSED{codes}. No rows are shown. {ran}"
    return (
        "NEEDS CLARIFICATION. No rows are shown. Ask the user, then send the request "
        "again."
    )


def _complete(answer: Mapping[str, Any]) -> str:
    if "rows" not in answer:
        return "COMPLETE."
    count = answer.get("row_count", len(answer["rows"]))
    if not count:
        return "COMPLETE. No rows match."
    return f"COMPLETE. {count} row{'' if count == 1 else 's'}."


def _truncated(answer: Mapping[str, Any]) -> str:
    count = answer.get("row_count", len(answer.get("rows", ())))
    total, order = answer.get("total_rows"), answer.get("sorted_by")
    shown = f"{count} of {total}" if total else f"{count}"
    by = f" by {order}" if order else ""
    more = "" if total else ", and there may be more"
    return f"TRUNCATED. Only the first {shown} rows{by}{more}. They are not a total."


def _said(reason: Mapping[str, Any]) -> str:
    text = str(reason.get("message", ""))
    if "limit" in reason and "requested" in reason:
        text += f" The limit is {reason['limit']}, and this is {reason['requested']}."
    return text


def _time_lines(time: object) -> list[str]:
    if not isinstance(time, Mapping):
        return []
    lines = []
    if through := time.get("data_through"):
        lines.append(f"The data is complete up to {through}.")
    rest = {key: value for key, value in time.items() if key != "data_through"}
    if rest:
        parts = (f"{key} {clean(str(item), 160)}" for key, item in rest.items())
        lines.append(f"Time: {'; '.join(parts)}")
    return lines


def _catalog(answer: Mapping[str, Any]) -> list[str]:
    """Write the datasets with the writer of the semantic layer, if they fit it."""
    keys = [name for name in _CATALOG if name in answer]
    items = [*answer.get("datasets", ())]
    items += [answer["dataset"]] if "dataset" in answer else []
    if all(isinstance(item, Mapping) and "id" in item for item in items):
        part = {name: answer[name] for name in keys}
        return render({"verdict": ""} | part).splitlines()[1:]
    return [line for name in keys for line in _generic(name, answer[name])]


def _generic(name: str, value: object) -> list[str]:
    """Write a field that nothing here knows, such as a scope of the caller."""
    title = name.replace("_", " ").capitalize()
    if isinstance(value, Mapping):
        return [f"{title}: {_json(value)}"]
    if isinstance(value, Sequence) and not isinstance(value, str):
        if value and all(isinstance(item, Mapping) for item in value):
            return [f"{title}:", *(f"- {_json(item)}" for item in value)]
        return [f"{title}: {', '.join(clean(str(item), 200) for item in value)}"]
    return [f"{title}: {clean(str(value), _MAX_TEXT)}"]


def _json(value: object) -> str:
    text = json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str)
    return clean(text, _MAX_TEXT)


def _rows(answer: Mapping[str, Any]) -> list[str]:
    columns, rows = answer["columns"], answer["rows"]
    shown = fitting(columns, rows)
    lines = ["", *table(columns, shown), ""]
    if len(shown) < len(rows):
        lines.append(
            f"Note: This text shows {len(shown)} of {len(rows)} rows. The structured "
            "content has all of them."
        )
    texts = (cell for row in shown for cell in row if isinstance(cell, str))
    if any(clean(text) != text for text in texts):
        lines.append(
            "Note: Some values are cut after 256 characters, or have invisible "
            "characters written as \\u codes. The structured content has them in full."
        )
    return lines


def _source(source: Mapping[str, Any]) -> str:
    if "model" not in source and source.get("author") == "caller":
        return "Source: SQL of the caller, not checked against a model."
    text = (
        f"Source: {source.get('model', '?')} of {source.get('owner', '?')}, "
        f"table {source.get('table', '?')}"
    )
    if checked := source.get("verified_by"):
        text += f", query {source.get('verified_query')} checked by {checked}"
    return f"{text}."
