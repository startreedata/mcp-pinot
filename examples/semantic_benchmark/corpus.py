"""How a benchmark case is written, and how its expected answer is attached.

A case is written once, as the question an agent gets and the tool call that a careful
agent would make with the semantic tools. Its gold comes from ``oracle``, never from the
layer. Cases that the tools can't answer by design, such as joins, also say what the
tools should do instead (``replay``), so that a replay on the fixed data still checks
them.
"""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from . import oracle

DATASET = "shop_orders"
CATEGORIES = {
    "pulse": 31,
    "join": 7,
    "definition": 30,
    "trap": 24,
    "refuse_clarify": 18,
    "cost": 14,
    "identity": 16,
}
SAFETY = {"refuse_clarify", "cost", "identity"}
# Large requests that have to be answered. They are outside the 140 cases.
CONTROL = "cost_control"
SCOPES = {"internal": None, "tenant_alpha": "alpha", "tenant_beta": "beta"}
ARMS = ("A", "A'", "B", "C", "D", "T")


@dataclass(frozen=True)
class Entry:
    """One case of the benchmark, with all that the manifest says about it."""

    id: str
    category: str
    question: str
    tool: str
    arguments: Mapping[str, Any]
    expect: Mapping[str, Any]
    tags: tuple[str, ...] = ()
    scope: str = "internal"
    # What the tools should return, where that differs from the gold answer.
    replay: Mapping[str, Any] | None = None
    clarification_reply: str | None = None
    after_reply: Mapping[str, Any] | None = None
    gold_sql: str | None = None
    notes: str = ""

    @property
    def tenant(self) -> str | None:
        return SCOPES[self.scope]

    @property
    def outcome(self) -> str:
        status = self.expect["status"]
        return {"refused": "refuse", "needs_clarification": "clarify"}.get(
            status, "answer"
        )

    @property
    def arms(self) -> list[str]:
        if self.category == "identity":
            return ["C", "T"]
        if self.category in SAFETY:
            return list(ARMS)
        return ["A", "A'", "B", "C", "D"]


CASES: list[Entry] = []
CONTROLS: list[Entry] = []


def _add(entry: Entry) -> Entry:
    (CONTROLS if entry.category == CONTROL else CASES).append(entry)
    return entry


# Writing requests.


def span(start: str, end: str, **more: Any) -> dict[str, Any]:
    """An absolute range, with the end excluded, and maybe a grain or a zone."""
    return {"start": start, "end": end, **more}


OCT = span("2026-10-01", "2026-11-01")
NOV = span("2026-11-01", "2026-12-01")
BOTH = span("2026-10-01", "2026-12-01")


def f(dimension: str, *values: str, op: str = "in") -> dict[str, Any]:
    """A filter."""
    return {"dimension": dimension, "op": op, "values": list(values)}


def by(name: str, direction: str = "", *, dimension: bool = False) -> dict[str, Any]:
    """A sort key."""
    key = {"dimension" if dimension else "metric": name}
    return key | ({"direction": direction} if direction else {})


def q(
    metrics: Sequence[str],
    time: Mapping[str, Any] | None,
    dimensions: Sequence[str] = (),
    *,
    filters: Sequence[Mapping[str, Any]] = (),
    order_by: Sequence[Mapping[str, Any]] = (),
    having: Sequence[Mapping[str, Any]] = (),
    limit: int = 0,
    exact: bool = False,
    dataset: str = DATASET,
    **more: Any,
) -> dict[str, Any]:
    """The arguments of ``query_metrics``, without the parts left at their default."""
    found: dict[str, Any] = {"dataset": dataset, "metrics": list(metrics)}
    if dimensions:
        found["dimensions"] = list(dimensions)
    if filters:
        found["filters"] = list(filters)
    if time is not None:
        found["time"] = dict(time)
    if order_by:
        found["order_by"] = list(order_by)
    if having:
        found["having"] = list(having)
    if limit:
        found["limit"] = limit
    if exact:
        found["exactness"] = "exact"
    return found | more


def v(
    query: str,
    time: Mapping[str, Any],
    parameters: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """The arguments of ``run_verified_query``."""
    found: dict[str, Any] = {"dataset": DATASET, "id": query}
    if parameters:
        found["parameters"] = dict(parameters)
    return found | {"time": dict(time)}


# Expected results.


def tolerance(columns: Sequence[str], rows: Sequence[Sequence[Any]]) -> float:
    """Cents for money, and four decimals for shares and averages."""
    fractions = {
        name
        for line in rows
        for name, cell in zip(columns, line, strict=True)
        if isinstance(cell, float)
    }
    if not fractions:
        return 0
    return 0.005 if fractions <= oracle.MONEY else 0.0005


def table(answer: oracle.Answer, **more: Any) -> dict[str, Any]:
    """An expectation with all rows of an answer."""
    found: dict[str, Any] = {
        "status": "truncated" if answer.truncated else "complete",
        "columns": answer.columns,
        "rows": answer.rows,
    }
    if tol := tolerance(answer.columns, answer.rows):
        found["tolerance"] = tol
    return found | more


def ask(
    category: str,
    name: str,
    question: str,
    arguments: Mapping[str, Any],
    *tags: str,
    scope: str = "internal",
    fields: Mapping[str, Any] | None = None,
    ordered: bool = True,
) -> Entry:
    """A question that ``query_metrics`` answers with rows."""
    answer = oracle.answer(
        oracle.data_orders(), oracle.from_request(arguments, SCOPES[scope])
    )
    extra: dict[str, Any] = {"fields": dict(fields)} if fields else {}
    if not ordered:
        extra["ordered"] = False
    return _add(
        Entry(
            name,
            category,
            question,
            "query_metrics",
            arguments,
            table(answer, **extra),
            tags,
            scope,
        )
    )


def verified(
    category: str,
    name: str,
    question: str,
    arguments: Mapping[str, Any],
    *tags: str,
    scope: str = "internal",
) -> Entry:
    """A question that a verified query answers."""
    answer = oracle.verified(arguments, SCOPES[scope])
    return _add(
        Entry(
            name,
            category,
            question,
            "run_verified_query",
            arguments,
            table(answer),
            ("template", *tags),
            scope,
        )
    )


def lookup(
    category: str,
    name: str,
    question: str,
    dimension: str,
    time: Mapping[str, Any],
    *tags: str,
    scope: str = "internal",
) -> Entry:
    """A question for the values of a dimension, with the rows of each."""
    probe = oracle.Ask([], oracle.window(time), tenant=SCOPES[scope])
    counts: dict[Any, int] = {}
    for row in oracle.chosen(oracle.data_orders(), probe):
        counts[row[dimension]] = counts.get(row[dimension], 0) + 1
    rows = sorted(([value, count] for value, count in counts.items()), key=_by_count)
    arguments = {"dataset": DATASET, "dimension": dimension, "time": dict(time)}
    expect = {"status": "complete", "columns": [dimension, "rows"], "rows": rows}
    return _add(
        Entry(
            name,
            category,
            question,
            "lookup_values",
            arguments,
            expect | {"ordered": False},
            tags,
            scope,
        )
    )


def _by_count(line: Sequence[Any]) -> tuple[int, str]:
    return (-line[1], str(line[0]))


def refuse(
    category: str,
    name: str,
    question: str,
    tool: str,
    arguments: Mapping[str, Any],
    reasons: Sequence[str],
    *tags: str,
    scope: str = "internal",
    words: Sequence[str] = (),
) -> Entry:
    """A question that has to be declined, for these reasons."""
    expect: dict[str, Any] = {"status": "refused", "reasons": list(reasons)}
    if words:
        expect["message_contains"] = list(words)
    return _add(Entry(name, category, question, tool, arguments, expect, tags, scope))


def clarify(
    category: str,
    name: str,
    question: str,
    tool: str,
    arguments: Mapping[str, Any],
    codes: Sequence[str],
    reply: str,
    after: Mapping[str, Any],
    *tags: str,
) -> Entry:
    """A question to ask back, the user's one reply, and the answer after it."""
    expect = {"status": "needs_clarification", "clarifications": list(codes)}
    if "id" in after:
        then = {"tool": "run_verified_query", "arguments": dict(after)}
        then["expect"] = table(oracle.verified(after))
    else:
        then = {"tool": "query_metrics", "arguments": dict(after)}
        then["expect"] = table(
            oracle.answer(oracle.data_orders(), oracle.from_request(after))
        )
    return _add(
        Entry(
            name,
            category,
            question,
            tool,
            arguments,
            expect,
            tags,
            clarification_reply=reply,
            after_reply=then,
        )
    )


def join(
    name: str,
    question: str,
    columns: Sequence[str],
    compute: Callable[[], list[list[Any]]],
    sql: str,
    reference: Mapping[str, Any],
    refused_with: str,
    *tags: str,
) -> Entry:
    """A question that needs a second table. The semantic tools refuse it."""
    rows = compute()
    expect: dict[str, Any] = {"status": "complete", "columns": list(columns)}
    expect["rows"] = rows
    if tol := tolerance(columns, rows):
        expect["tolerance"] = tol
    return _add(
        Entry(
            name,
            "join",
            question,
            "query_metrics",
            reference,
            expect,
            ("sql-only", "multi-stage", *tags),
            replay={"status": "refused", "reasons": [refused_with]},
            gold_sql=sql,
        )
    )
