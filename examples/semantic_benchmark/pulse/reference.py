"""The Pulse gold, computed in plain Python from the raw events.

Each function is written from the words of one question in ``catalog.py``. It reads only
the base columns and the ``properties`` and ``profile`` JSON of an event, and shares no
SQL, filter or projection with the verified query templates. A test compares it with
the templates' SQL, so a disagreement means that one of the two misreads a question.

This is an independent implementation, not a review by an analyst.

Sums, maxima and percentiles are floats, as Pinot returns them.
"""

from collections.abc import Callable, Iterable, Sequence
import json
import math
from typing import Any

Event = dict[str, Any]
Answer = tuple[list[str], list[list[Any]]]
MOBILE = {"ios", "android"}


def decode(rows: Iterable[Event]) -> list[Event]:
    """Keep the base columns, and read the attributes from the JSON payloads."""
    events = []
    for row in rows:
        props = json.loads(row["properties"])
        traits = json.loads(row["profile"])
        events.append(
            {
                **{
                    name: row[name]
                    for name in (
                        "event_id", "session_id", "user_id", "account_id", "event_ms",
                        "action_name", "page_path", "platform", "country", "channel",
                        "sale_cents", "items", "points", "duration_ms", "scroll_pct",
                        "properties", "profile",
                    )
                },
                "plan_name": props["plan_name"],
                "variant": props["variant"],
                "trial": props["trial"],
                "device": props["device"],
                "cart_cents": props["cart_cents"],
                "page_group": props.get("page_group", "unknown"),
                "fault": props.get("fault"),
                "marked": "marker" in props,
                "express": "express" in props["flags"],
                "industry": traits["industry"],
                "stage": traits["stage"],
                "loyalty": traits["loyalty"],
                "risk_pct": traits["risk_pct"],
            }
        )  # fmt: skip
    return events


def _total(rows: Sequence[Event], name: str) -> float:
    return float(sum(row[name] for row in rows))


def _average(rows: Sequence[Event], name: str) -> float:
    return sum(row[name] for row in rows) / len(rows)


def _groups(rows: Iterable[Event], *names: str) -> list[tuple[tuple, list[Event]]]:
    """Group by some attributes, in ascending order of their values."""
    found: dict[tuple, list[Event]] = {}
    for row in rows:
        found.setdefault(tuple(row[name] for name in names), []).append(row)
    return sorted(found.items())


def _table(
    rows: Iterable[Event],
    keys: Sequence[str],
    values: dict[str, Callable[[list[Event]], Any]],
) -> Answer:
    lines = [
        [*key, *(value(members) for value in values.values())]
        for key, members in _groups(rows, *keys)
    ]
    return [*keys, *values], lines


def _events(rows: Sequence[Event]) -> int:
    return len(rows)


def _sales(rows: Sequence[Event]) -> float:
    return _total(rows, "sale_cents")


SALES = {"events": _events, "sales": _sales}
ENGAGED = {**SALES, "mean_points": lambda rows: _average(rows, "points")}


def _listing(rows: Sequence[Event], *names: str) -> Answer:
    return list(names), [[row[name] for name in names] for row in rows]


def _count(rows: Sequence[Event]) -> Answer:
    return ["events"], [[len(rows)]]


def _overall(rows: Sequence[Event], values: dict) -> Answer:
    return list(values), [[value(rows) for value in values.values()]]


def _nearest_rank(values: Sequence[int], percent: int) -> float:
    return float(sorted(values)[math.ceil(percent * len(values) / 100) - 1])


def answer(number: int, rows: Sequence[Event], end_ms: int) -> Answer:
    """Answer question ``number`` on the events of its window."""
    fault = [r for r in rows if r["fault"] is not None]
    match number:
        case 1:
            return _count(rows)
        case 2:
            return _count(fault)
        case 3:
            declined = [r for r in fault if r["fault"] == "declined"]
            values = {"events": _events, "at_risk": lambda g: _total(g, "cart_cents")}
            return _overall(declined, values)
        case 4:
            return _count([r for r in rows if r["marked"]])
        case 5:
            return _overall([r for r in rows if r["trial"] == "plum"], ENGAGED)
        case 6:
            chosen = [
                r for r in rows if r["plan_name"] == "business" and r["variant"] == "B"
            ]
            return _overall(chosen, SALES)
        case 7:
            return _overall([r for r in rows if r["express"]], SALES)
        case 8:
            return _count([r for r in rows if r["cart_cents"] > 12_000])
        case 9:
            chosen = [r for r in fault if r["platform"] in MOBILE]
            columns, lines = _table(chosen, ["country"], {"events": _events})
            return columns, sorted(lines, key=lambda line: (-line[1], line[0]))
        case 10:
            chosen = [r for r in fault if r["fault"] == "timeout"]
            chosen.sort(key=lambda r: (-r["event_ms"], r["event_id"]))
            return _listing(
                chosen, "event_id", "user_id", "account_id", "page_path",
                "cart_cents", "event_ms",
            )  # fmt: skip
        case 11:
            return _table(rows, ["plan_name"], SALES)
        case 12:
            return _table(rows, ["page_group"], ENGAGED)
        case 13:
            return _table(rows, ["plan_name", "variant"], SALES)
        case 14:
            return _table(rows, ["loyalty"], ENGAGED)
        case 15:
            columns, lines = _table(
                rows,
                ["stage"],
                {"events": _events, "mean_risk": lambda g: _average(g, "risk_pct")},
            )
            return columns, sorted(lines, key=lambda line: (-line[2], line[0]))
        case 16:
            return ["trial"], [[name] for name in sorted({r["trial"] for r in rows})]
        case 17:
            columns, lines = _table(
                rows,
                ["device"],
                {"events": _events, "mean_ms": lambda g: _average(g, "duration_ms")},
            )
            return columns, sorted(lines, key=lambda line: (-line[1], line[0]))
        case 18:
            chosen = [r for r in rows if r["variant"] == "B"]
            return _table(chosen, ["industry"], SALES)
        case 19:
            return _table(rows, ["action_name", "platform"], {"events": _events})
        case 20:
            values = {**SALES, "units": lambda g: _total(g, "items")}
            return _table(rows, ["channel"], values)
        case 21:
            timed = [{**r, "minute_ms": r["event_ms"] // 60_000 * 60_000} for r in rows]
            return _table(timed, ["minute_ms", "platform"], SALES)
        case 22:

            def rank(percent: int) -> Callable[[list[Event]], float]:
                return lambda g: _nearest_rank([r["duration_ms"] for r in g], percent)

            values = {f"p{p}": rank(p) for p in (50, 95, 99)}
            return _table(rows, ["platform"], {**values, "events": _events})
        case 23:
            return _listing(
                [r for r in rows if r["event_id"] == 601],
                "event_id", "session_id", "user_id", "account_id", "action_name",
                "page_path", "sale_cents", "properties", "profile", "event_ms",
            )  # fmt: skip
        case 24:
            chosen = [r for r in rows if r["session_id"] == 151]
            chosen.sort(key=lambda r: (r["event_ms"], r["event_id"]))
            return _listing(
                chosen, "event_id", "action_name", "page_path", "duration_ms",
                "scroll_pct", "sale_cents", "event_ms",
            )  # fmt: skip
        case 25:
            return ["lag_ms"], [[float(end_ms - max(r["event_ms"] for r in rows))]]
        case 26:
            values = {
                **SALES,
                "units": lambda g: _total(g, "items"),
                "mean_ms": lambda g: _average(g, "duration_ms"),
                "mean_points": lambda g: _average(g, "points"),
            }
            return _overall(rows, values)
        case 27:
            return ["users", "sessions"], [
                [
                    len({r["user_id"] for r in rows}),
                    len({r["session_id"] for r in rows}),
                ]
            ]
        case 28:
            columns, lines = _table(rows, ["account_id"], SALES)
            return columns, sorted(lines, key=lambda line: (-line[1], line[0]))
        case 29:
            chosen = sorted(rows, key=lambda r: (-r["sale_cents"], r["event_id"]))
            return _listing(
                chosen, "event_id", "user_id", "account_id", "page_path",
                "sale_cents", "duration_ms",
            )  # fmt: skip
        case 30:
            chosen = [r for r in rows if r["account_id"] == 3]
            return _table(chosen, ["action_name"], ENGAGED)
        case 31:
            chosen = [r for r in rows if r["account_id"] == 3 and r["trial"] == "plum"]
            return _table(chosen, ["plan_name"], SALES)
    raise KeyError(number)
