"""The one form in which every tool of the layer answers.

An answer has two halves that say the same, because some clients show their model only
the structured content and others only the text. Both start with the verdict.
"""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
import json
from typing import Any, Literal
import unicodedata

from .findings import RETRY, Findings, Reason, Retry
from .request import place_of

CONTRACT = "pinot.semantic.result/v1"
MAX_CELL = 256
# How many characters a table may have in the text, and its cells in the other half.
MAX_TABLE, MAX_CELLS = 20_000, 100_000

type Row = Sequence[Any]
Status = Literal[
    "complete", "truncated", "incomplete", "refused", "needs_clarification", "planned"
]

_TEXT, _OBJECT = {"type": "string"}, {"type": "object"}
_OBJECTS = {"type": "array", "items": _OBJECT}
_TEXTS = {"type": "array", "items": _TEXT}
# The fields in the order in which they are sent. Only two are always there. Cells have
# no type, and are the only place for a null.
FIELDS: Mapping[str, Mapping[str, Any]] = {
    "contract": _TEXT,
    "status": {
        "type": "string",
        "enum": [
            "complete",
            "truncated",
            "incomplete",
            "refused",
            "needs_clarification",
            "planned",
        ],
    },
    "verdict": _TEXT,
    "summary": _TEXT,
    "refusal": _OBJECT,
    "incomplete": _OBJECT,
    "clarification": _OBJECT,
    "next_step": _TEXT,
    "follow_ups": _OBJECTS,
    "datasets": _OBJECTS,
    "other_datasets": _OBJECTS,
    "more_datasets": {"type": "integer"},
    "dataset": _OBJECT,
    "columns": _OBJECTS,
    "rows": {"type": "array", "items": {"type": "array"}},
    "row_count": {"type": "integer"},
    "total_rows": {"type": "integer"},
    "sorted_by": _TEXT,
    "always_applied": _TEXTS,
    "assumptions": _TEXTS,
    "approximation": _OBJECTS,
    "notices": _TEXTS,
    "time": _OBJECT,
    "as_of": _TEXT,
    "plan": _OBJECT,
    "provenance": _OBJECT,
    "cost": _OBJECT,
    "request": _OBJECT,
}
OUTPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": dict(FIELDS),
    "required": ["contract", "status"],
}


@dataclass(frozen=True, slots=True)
class FollowUp:
    """A complete call that the caller can send as it is."""

    why: str
    tool: str
    arguments: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class Result:
    """The structured content and the text of one answer."""

    content: dict[str, Any]
    text: str


def build(
    status: Status,
    findings: Findings,
    content: Mapping[str, Any] | None = None,
    follow_ups: Sequence[FollowUp] = (),
    executed: bool = True,
    reason: Reason | None = None,
) -> Result:
    """Build an answer from its content and from everything found on the way.

    ``reason`` says why there is no answer although Pinot was asked. The content can
    have a ``next_row``, which is the first one that the limit cut off. It isn't sent.
    """
    body: dict[str, Any] = {**(content or {}), "contract": CONTRACT, "status": status}
    if "rows" in body:
        rows = _fitting(body["columns"], body["rows"])
        if len(rows) < len(body["rows"]):
            # What the tool said of its rows isn't true any more.
            body.pop("verdict", None)
            body |= {"status": "truncated", "next_step": _NARROW}
            body["next_row"] = body["rows"][len(rows)]
        body |= {"rows": rows, "row_count": len(rows)}
        if name := _tied(body):
            other = f"row has the same {name}"
            if name == "rows":
                other = "value has the same number of rows"
            findings.notice(f"At least one more {other} as the last one shown.")
    if status == "refused":
        body["refusal"] = _reasons(findings.reasons)
        body.setdefault("next_step", _AFTER_REFUSAL[body["refusal"]["retry"]])
    if reason is not None:
        retry = RETRY[reason.code]
        body["incomplete"] = reason_content(reason) | {"retry": retry}
        body.setdefault("next_step", _AFTER_FAILURE[retry])
    if findings.open_items:
        body["clarification"] = _questions(findings)
    if status == "needs_clarification":
        body.setdefault(
            "next_step", "Ask the user, then send the request with the answer."
        )
    body["follow_ups"] = [
        {"why": item.why, "tool": item.tool, "arguments": dict(item.arguments)}
        for item in follow_ups
    ]
    body["assumptions"] = findings.assumptions
    body["notices"] = findings.notices
    if "verdict" not in body:
        body["verdict"] = _verdict(body, executed)
    ordered = {
        name: body[name]
        for name in FIELDS
        if name in body and (name == "rows" or not _is_empty(body[name]))
    }
    return Result(ordered, render(ordered))


def invalid(problems: Sequence[str]) -> Result:
    """Answer a request whose arguments don't fit the tool."""
    findings = Findings()
    for problem in problems:
        findings.refuse("INVALID_REQUEST", f"{problem}.")
    return build("refused", findings, executed=False)


_NARROW = (
    "The rows are too long to show them all. Ask for fewer at a time, or add a filter."
)
_AFTER_REFUSAL: Mapping[Retry, str] = {
    "fix_request": "Change the request as the reasons say, then send it again.",
    "retry_later": "Tell the user why there is no answer yet, and try again later.",
    "do_not_retry": "Don't send this again. Tell the user why there is no answer.",
}


_AFTER_FAILURE: Mapping[Retry, str] = {
    "fix_request": "Ask for less: a shorter range, a filter, or fewer dimensions.",
    "retry_later": "Tell the user why there is no answer yet, and try again later.",
    "do_not_retry": "Don't send this again. Tell the user why there is no answer.",
}


def _is_empty(value: object) -> bool:
    return value is None or (isinstance(value, str | list | dict) and not value)


def compact(content: Mapping[str, Any]) -> dict[str, Any]:
    """Leave out what doesn't apply, so that no field is ever null or empty."""
    return {key: value for key, value in content.items() if not _is_empty(value)}


def _reasons(reasons: Sequence[Reason]) -> dict[str, Any]:
    order = ("do_not_retry", "retry_later", "fix_request")
    return {
        "reasons": [reason_content(reason) for reason in reasons],
        "retry": min((RETRY[reason.code] for reason in reasons), key=order.index),
    }


def reason_content(reason: Reason) -> dict[str, Any]:
    """Write a reason for the structured content."""
    return compact(
        {
            "code": reason.code,
            "message": reason.message,
            "limit": reason.limit,
            "requested": reason.requested,
        }
    )


def _questions(findings: Findings) -> dict[str, Any]:
    return {
        "open_items": [
            compact(
                {
                    "code": item.code,
                    "field": place_of(item.path),
                    "question": item.question,
                    "choices": [
                        compact(
                            {"value": choice.value, "description": choice.description}
                        )
                        for choice in item.choices
                    ],
                }
            )
            for item in findings.open_items
        ]
    }


def _verdict(body: Mapping[str, Any], executed: bool) -> str:
    status = body["status"]
    ran = "Only checks were run." if executed else "Nothing was run."
    if status == "refused":
        codes = dict.fromkeys(item["code"] for item in body["refusal"]["reasons"])
        return f"REFUSED {' '.join(codes)}. {ran}"
    if status == "needs_clarification":
        return f"NEEDS CLARIFICATION. {ran}"
    if status == "planned":
        return "PLAN. The query was not run."
    if status == "incomplete":
        return (
            f"INCOMPLETE {body['incomplete']['code']}. No rows are shown, because they "
            "would not be the whole answer."
        )
    count, total = body["row_count"], body.get("total_rows")
    if status == "truncated":
        order = f" by {body['sorted_by']}" if body.get("sorted_by") else ""
        of = f"{count} of {total}" if total else f"{count}"
        first = f"first {of} rows" if total or count > 1 else "first row"
        more = "" if total else ", and there are more"
        warning = "They don't add up to a total." if count > 1 else "It is no total."
        if _is_ranking(body) and not _tied(body):
            warning = f"This answers a top {count}, but it is not a total."
        return f"TRUNCATED. The {first}{order}{more}. {warning}"
    if not count:
        return "COMPLETE. No rows match."
    return f"COMPLETE. {_count(count, 'row')}."


def _is_ranking(body: Mapping[str, Any]) -> bool:
    """Tell whether the rows start with the highest number of something."""
    name, _, direction = body.get("sorted_by", "").partition(", ")[0].rpartition(" ")
    return direction == "desc" and any(
        column["name"] == name and column["kind"] == "metric"
        for column in body["columns"]
    )


def _tied(body: Mapping[str, Any]) -> str:
    """Name the metric that the rows are sorted by, if the cut is between equal ones."""
    rows, after = body["rows"], body.get("next_row")
    name = body.get("sorted_by", "").partition(", ")[0].removesuffix(" desc")
    for at, column in enumerate(body["columns"]):
        if rows and after and (column["name"], column["kind"]) == (name, "metric"):
            last = rows[-1][at]
            return name if last is not None and _cell(last) == _cell(after[at]) else ""
    return ""


def _count(number: int, name: str) -> str:
    return f"{number} {name}{'' if number == 1 else 's'}"


# The text half.


def render(content: Mapping[str, Any]) -> str:
    """Write the text of an answer from its structured content."""
    lines = [content["verdict"]]
    if summary := content.get("summary"):
        lines.append(summary)
    time = content.get("time", {})
    if through := time.get("data_through"):
        lines.append(f"The data is complete up to {through}.")
    for reason in content.get("refusal", {}).get("reasons", []):
        lines.append(f"- {reason['code']}: {_reason(reason)}")
    if reason := content.get("incomplete"):
        lines.append(f"- {reason['code']}: {_reason(reason)}")
    for item in content.get("clarification", {}).get("open_items", []):
        lines.append(f"- {item['code']} at {item['field']}: {item['question']}")
        lines += [f"  - {_line(choice)}" for choice in item.get("choices", [])]
    lines += _catalog(content)
    if content.get("rows"):
        lines += ["", *table(content["columns"], content["rows"]), ""]
    if plan := content.get("plan"):
        lines += ["", *_plan(plan), ""]
    lines += [f"Always applied: {text}" for text in content.get("always_applied", [])]
    lines += [f"Read as: {text}" for text in content.get("assumptions", [])]
    lines += [
        f"Approximate: {item['metric']} is computed with {item['method']}."
        for item in content.get("approximation", [])
    ]
    lines += [f"Note: {text}" for text in content.get("notices", [])]
    if _changes_cells(content.get("rows", [])):
        lines.append(
            f"Note: Some values are cut after {MAX_CELL} characters, or have invisible "
            "characters written as \\u codes. The structured content has them in full."
        )
    if step := content.get("next_step"):
        lines.append(f"Next: {step}")
    lines += [
        f"{item['why']}: {item['tool']} {_line(item['arguments'])}"
        for item in content.get("follow_ups", [])
    ]
    if as_of := content.get("as_of"):
        lines.append(f"To cover the same time again, pass as_of: {as_of}")
    if "rows" in content and (source := content.get("provenance")):
        lines.append(_source(source))
    return "\n".join(lines)


def _source(source: Mapping[str, Any]) -> str:
    text = f"Source: {source['model']} of {source['owner']}, table {source['table']}"
    if checked := source.get("verified_by"):
        text += f", query {source['verified_query']} checked by {checked}"
    return f"{text}."


def _reason(reason: Mapping[str, Any]) -> str:
    text = str(reason["message"])
    if "limit" in reason and "requested" in reason:
        text += f" The limit is {reason['limit']}, and this is {reason['requested']}."
    return text


def _plan(plan: Mapping[str, Any]) -> list[str]:
    lines = [f"{key}: {value}" for key, value in plan.items() if key != "sql"]
    return ["```sql", str(plan["sql"]), "```", *lines]


def _catalog(content: Mapping[str, Any]) -> list[str]:
    """Write what the model has: datasets, or all of one dataset."""
    lines: list[str] = []
    datasets = [*content.get("datasets", [])]
    if "dataset" in content:
        datasets.append(content["dataset"])
    for item in datasets:
        lines += ["", f"## {item['id']}"]
        for key, value in item.items():
            if key == "id":
                continue
            title = key.replace("_", " ").capitalize()
            if isinstance(value, list) and value and isinstance(value[0], dict):
                lines += [f"{title}:", *(f"- {_entry(entry)}" for entry in value)]
            elif isinstance(value, dict):
                lines.append(f"{title}: {_entry(value)}")
            else:
                texts = value if isinstance(value, list) else [value]
                lines.append(f"{title}: {', '.join(map(_text, texts))}")
    if others := content.get("other_datasets"):
        lines += ["", "Other datasets:", *(f"- {_entry(entry)}" for entry in others)]
    if more := content.get("more_datasets"):
        lines.append(f"- and {more} more")
    return [*lines, ""] if lines else lines


def _entry(entry: Mapping[str, Any]) -> str:
    """Write one metric, dimension or query on one line, its id first."""
    parts: list[str] = []
    for key, value in entry.items():
        if key in {"id", "name"} and not parts:
            parts.append(str(value))
        elif key in {"description", "text"}:
            parts.append(_text(value).rstrip("."))
        elif key == "unit":
            parts.append(f"unit: {clean(_unit(value))}")
        else:
            # A list is as long as in the other half. The catalog cuts the long ones.
            text = _text(value) if isinstance(value, str) else _line(value)
            parts.append(f"{key.replace('_', ' ')}: {text}")
    return "; ".join(parts)


def _text(value: object) -> str:
    """Write one text or number. A formula with many values can be a long one."""
    return clean(str(value), 12_000)


def table(columns: Sequence[Mapping[str, Any]], rows: Sequence[Row]) -> list[str]:
    """Write rows as a Markdown table."""
    names = [_heading(column) for column in columns]
    return [
        _row(names),
        f"|{'---|' * len(names)}",
        *(_row(map(_cell, row)) for row in rows),
    ]


def _row(cells: Iterable[str]) -> str:
    return f"| {' | '.join(cells)} |"


def _unit(unit: str) -> str:
    """Write a unit, and how to read the one that is easily taken for percent."""
    return "ratio, 0.05 is 5 %" if unit == "ratio" else unit


def _heading(column: Mapping[str, Any]) -> str:
    unit, name = _unit(column.get("unit", "")), _cell(str(column["name"]))
    return f"{name} ({_cell(unit)})" if unit and unit != name else name


def _fitting(columns: Sequence[Mapping[str, Any]], rows: Sequence[Row]) -> list[Row]:
    """Return as many rows as a client can take, but the first one in any case."""
    size, held = len(_row(map(_heading, columns))), 0
    kept: list[Row] = []
    for row in rows:
        size += len(_row(map(_cell, row))) + 1
        held += sum(len(str(cell)) for cell in row)
        if kept and (size > MAX_TABLE or held > MAX_CELLS):
            break
        kept.append(row)
    return kept


def _cell(value: object) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        return _number(value)
    text = clean(str(value))
    for mark in "\\|`[<":
        text = text.replace(mark, f"\\{mark}")
    return text


def _number(value: float) -> str:
    if value and abs(value) < 0.001:
        return f"{value:.6g}"
    if abs(value) >= 1e15:
        # The last digits of a sum depend on the order in which Pinot adds up, so more
        # of them would make two numbers of a tie.
        return f"{value:.12g}"
    # Adding 0 makes 0.0 of -0.0.
    return f"{value + 0:.6f}".rstrip("0").rstrip(".")


def clean(text: str, limit: int = MAX_CELL) -> str:
    """Put a stored text on one line, cut it, and show characters that hide."""
    flat = "".join(
        " " if char in "\t\r\n" else _visible(char) for char in text[: limit + 1]
    )
    return flat if len(text) <= limit else flat[:limit] + "…"


def _visible(char: str) -> str:
    """Write a control, format or private character as a code, as JSON does."""
    kind = unicodedata.category(char)
    if not kind.startswith("C") and kind not in {"Zl", "Zp"}:
        return char
    codes = char.encode("utf-16-be", "surrogatepass").hex()
    return "".join(f"\\u{codes[at : at + 4]}" for at in range(0, len(codes), 4))


def _changes_cells(rows: Sequence[Row]) -> bool:
    texts = (cell for row in rows for cell in row if isinstance(cell, str))
    return any(clean(text) != text for text in texts)


def _line(content: object) -> str:
    """Write a value as JSON on one line."""
    text = json.dumps(content, ensure_ascii=False, separators=(",", ":"), default=str)
    return "".join(map(_visible, text))
