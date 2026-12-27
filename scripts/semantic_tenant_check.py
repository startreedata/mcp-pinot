"""Check on staging that another tenant's new rows don't change a tenant's answers.

Read only. The operator adds the rows of canary B through their own ingestion between
two captures; this script never writes to Pinot. See docs/tenant-proof.md.

``capture`` calls the six tenant tools as canary A, and ``query_metrics`` as canary B,
and writes the answers to a file that only its owner can read. ``compare`` checks two
captures against each other and against the server's ``agent_audit`` lines. It prints
tool names, field paths and request ids, never rows, tokens or SQL.

Exit codes: 0 when the checks pass, 1 when one fails, 2 when the input can't be used.
"""

import argparse
import asyncio
from collections import Counter
from collections.abc import Mapping, Sequence
import json
import os
from pathlib import Path
import re
import sys
from typing import Any
from urllib.parse import urlsplit

from fastmcp import Client

FORMAT = "mcp-pinot.tenant-check/v1"
PASSED, FAILED, UNUSABLE = 0, 1, 2
_META = "io.github.startreedata/mcp-pinot"
TOOLS = (
    "whoami",
    "find_metrics",
    "describe_dataset",
    "lookup_values",
    "query_metrics",
    "run_verified_query",
)
# These read rows of the dataset, so a capture from cold caches sends statements.
_READS = {"lookup_values", "query_metrics", "run_verified_query"}
_FIELD = re.compile(r"(\w+)=(\S+)")


class CheckError(ValueError):
    """The input or a call can't be used as evidence."""


def read_case(path: Path) -> dict[str, dict[str, Any]]:
    """Read the arguments of each tool. whoami takes none."""
    case = json.loads(path.read_text(encoding="utf-8"))
    wanted = set(TOOLS) - {"whoami"}
    if not isinstance(case, dict) or set(case) != wanted:
        raise CheckError(f"The case file needs exactly: {', '.join(sorted(wanted))}.")
    for tool, arguments in case.items():
        if not isinstance(arguments, dict) or "as_of" in arguments:
            raise CheckError(f"{tool}: write an object of arguments without as_of.")
        if tool in _READS:
            time = arguments.get("time")
            span = time.get("range", time) if isinstance(time, dict) else None
            if not isinstance(span, dict) or not {"start", "end"} <= set(span):
                raise CheckError(f"{tool}: pin a closed time with start and end.")
    return {"whoami": {}, **case}


def _stable(answer: Mapping[str, Any], text: str) -> tuple[dict[str, Any], str]:
    """Blank only what varies between calls: the clock, time taken, ids and tokens.

    The keys stay, so that one which is missing from a later answer still shows.
    """
    found = json.loads(json.dumps(answer))
    changing: list[str] = []
    holders = [(found, "as_of"), (found.get("provenance", {}), "request_id")]
    holders += [(f.get("arguments", {}), "as_of") for f in found.get("follow_ups", [])]
    for holder, key in holders:
        if value := holder.get(key):
            changing.append(str(value))
            holder[key] = "<variable>"
    if "time_ms" in found.get("cost", {}):
        found["cost"]["time_ms"] = "<variable>"
    # Even a closed window reports the current server clock. Only replace the
    # labelled clock in the text, since a row or a bound can have the same value.
    for section in (found, found.get("dataset")):
        clock = section.get("time") if isinstance(section, dict) else None
        now = clock.get("now") if isinstance(clock, dict) else None
        if isinstance(now, str) and now:
            clock["now"] = "<variable>"
            text = _blank_clock(text, now)
    for value in changing:
        text = text.replace(value, "<variable>")
    return found, text


def _blank_clock(text: str, now: str) -> str:
    """Match a whole field of the rendered time line, in either tool format."""
    lines = text.split("\n")
    for index, line in enumerate(lines):
        if not line.startswith("Time: "):
            continue
        fields = line.removeprefix("Time: ").split("; ")
        for position, field in enumerate(fields):
            if field in (f"now {now}", f"now: {now}"):
                fields[position] = field.removesuffix(now) + "<variable>"
                lines[index] = "Time: " + "; ".join(fields)
                return "\n".join(lines)
    return text


async def _call(client: Any, tool: str, arguments: dict[str, Any]) -> dict[str, Any]:
    result = await client.call_tool(tool, arguments, raise_on_error=False)
    answer = result.structured_content
    if result.is_error or not answer or answer.get("status") != "complete":
        codes = [item.get("code") for item in (answer or {}).get("reasons", [])]
        raise CheckError(f"{tool} didn't answer completely: {codes}")
    if tool in {"query_metrics", "run_verified_query"} and not answer.get("rows"):
        raise CheckError(f"{tool} returned no rows, so it shows nothing.")
    request_id = (result.meta or {}).get(_META, {}).get("request_id")
    if not request_id:
        raise CheckError(f"{tool} has no request id to find in the audit log.")
    text = "\n".join(getattr(item, "text", "") for item in result.content)
    stable, text = _stable(answer, text)
    return {"request_id": request_id, "answer": stable, "text": text}


async def capture(a: Any, b: Any, case: Mapping[str, dict[str, Any]]) -> dict[str, Any]:
    """Call every tool with canary A's client, and the query with canary B's."""
    async with a as client:
        listed = {tool.name for tool in await client.list_tools()}
        if listed != set(TOOLS):
            raise CheckError(f"Canary A sees other tools than the six: {listed}")
        first = {tool: await _call(client, tool, case[tool]) for tool in TOOLS}
    async with b as client:
        other = await _call(client, "query_metrics", case["query_metrics"])
    return {"format": FORMAT, "case": dict(case), "a": first, "b": other}


def _differences(left: Any, right: Any, path: str) -> list[str]:
    if isinstance(left, dict) and isinstance(right, dict):
        return [
            found
            for key in sorted(set(left) | set(right))
            for found in (
                _differences(left[key], right[key], f"{path}.{key}")
                if key in left and key in right
                else [f"{path}.{key}"]
            )
        ]
    return [] if left == right else [path]


def audit_lines(log: str) -> dict[str, list[dict[str, str]]]:
    """Index the agent_audit lines of a server log by request id."""
    found: dict[str, list[dict[str, str]]] = {}
    for line in log.splitlines():
        _, marker, rest = line.partition("agent_audit ")
        if marker:
            fields = dict(_FIELD.findall(rest))
            records = found.setdefault(fields.get("request_id", ""), [])
            # Two handlers can write the same record, which is still one call.
            if fields not in records:
                records.append(fields)
    return found


def _sent_ids(record: Mapping[str, str]) -> list[str]:
    """List the client query ids of a record. ``-`` stands for none."""
    sent = record.get("client_query_ids", "-")
    return [] if sent == "-" else [item for item in sent.split(",") if item]


def _audited(
    tool: str, call: Mapping[str, Any], lines: Mapping[str, list[dict[str, str]]]
) -> tuple[dict[str, str], str]:
    """Return the one record of a call, and what is wrong with it."""
    found = lines.get(call["request_id"], [])
    if len(found) != 1:
        return {}, f"{len(found)} audit lines"
    record = found[0]
    expected = {
        "tool": tool,
        "audience": "tenant",
        "decision": "allow",
        "outcome": "complete",
        "startup_proof": "passed",
        "rls_missing": "0",
        "refused": "0",
    }
    wrong = [name for name, value in expected.items() if record.get(name) != value]
    if record.get("tenant_id", "") in {"", "-", "unbound"}:
        wrong.append("tenant_id")
    statements = record.get("statements", "")
    if not statements.isdigit() or any(
        record.get(name) != statements for name in ("predicate_bound", "rls_confirmed")
    ):
        wrong.append("statements, predicate_bound and rls_confirmed differ")
    elif tool in _READS and statements == "0":
        wrong.append("no statement was sent; restart the server before each capture")
    if statements.isdigit() and len(_sent_ids(record)) != int(statements):
        wrong.append("client_query_ids don't name every statement")
    return record, ", ".join(wrong)


def compare(
    before: Mapping[str, Any],
    after: Mapping[str, Any],
    log: str,
    broker_log: str | None = None,
) -> list[str]:
    """List every way in which the two captures fail to show isolation."""
    if before.get("format") != FORMAT or after.get("format") != FORMAT:
        raise CheckError("Both files must be captures of this script.")
    if before["case"] != after["case"]:
        raise CheckError("The two captures used different cases.")
    failures: list[str] = []
    for tool in TOOLS:
        old, new = before["a"][tool], after["a"][tool]
        for part in ("answer", "text"):
            failures += [
                f"{tool}: canary A's {path} changed"
                for path in _differences(old[part], new[part], part)
            ]
    if before["b"]["answer"].get("rows") == after["b"]["answer"].get("rows"):
        failures.append("canary B's rows didn't change, so no new rows were seen")
    lines = audit_lines(log)
    tenants: dict[str, set[str]] = {"a": set(), "b": set()}
    ids: list[str] = []
    calls_seen: list[str] = []
    for label, snapshot in (("before", before), ("after", after)):
        calls = [("a", tool, snapshot["a"][tool]) for tool in TOOLS]
        calls.append(("b", "query_metrics", snapshot["b"]))
        for canary, tool, call in calls:
            record, wrong = _audited(tool, call, lines)
            calls_seen.append(call["request_id"])
            where = f"{label} {tool} as {canary.upper()} ({call['request_id']})"
            if wrong:
                failures.append(f"{where}: {wrong}")
            if record:
                tenants[canary].add(record.get("tenant_id", ""))
                ids += _sent_ids(record)
    for kind, seen in (("request", calls_seen), ("client query", ids)):
        failures += [
            f"{kind} id {item} is used more than once"
            for item, count in Counter(seen).items()
            if count > 1
        ]
    if any(len(found) != 1 for found in tenants.values()) or (
        tenants["a"] & tenants["b"]
    ):
        failures.append("the audit lines don't show two different tenants, A and B")
    if broker_log is not None:
        known = set(re.findall(r"[A-Za-z0-9._:-]+", broker_log))
        # A broker writes the id after a key and = or :, so look inside words too.
        known |= {part for word in known for part in re.split(r"[:=]", word)}
        failures += [
            f"the broker log lacks client query id {item}"
            for item in ids
            if item not in known
        ]
    return failures


def _client(url: str, variable: str) -> Client:
    parts = urlsplit(url)
    if parts.scheme != "https" and parts.hostname not in {"localhost", "127.0.0.1"}:
        raise CheckError("Use https, so that the token isn't sent in the clear.")
    token = os.environ.get(variable)
    if not token:
        raise CheckError(f"Set {variable} to the canary's access token.")
    return Client(url, auth=token)


def _write(path: Path, content: Mapping[str, Any]) -> None:
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as file:
        json.dump(content, file, indent=2)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    one = commands.add_parser("capture")
    one.add_argument("--url", required=True, help="the MCP endpoint on staging")
    one.add_argument("--case", required=True, type=Path)
    one.add_argument("--out", required=True, type=Path)
    one.add_argument("--token-env", default="TENANT_A_TOKEN")
    one.add_argument("--other-token-env", default="TENANT_B_TOKEN")
    two = commands.add_parser("compare")
    two.add_argument("--before", required=True, type=Path)
    two.add_argument("--after", required=True, type=Path)
    two.add_argument("--audit-log", required=True, type=Path)
    two.add_argument("--broker-log", type=Path)
    options = parser.parse_args(argv)
    try:
        if options.command == "capture":
            case = read_case(options.case)
            a = _client(options.url, options.token_env)
            b = _client(options.url, options.other_token_env)
            _write(options.out, asyncio.run(capture(a, b, case)))
            print(f"captured {options.out}")
            return PASSED
        broker = options.broker_log
        failures = compare(
            json.loads(options.before.read_text(encoding="utf-8")),
            json.loads(options.after.read_text(encoding="utf-8")),
            options.audit_log.read_text(encoding="utf-8"),
            broker.read_text(encoding="utf-8") if broker else None,
        )
    except CheckError as error:
        print(f"unusable: {error}", file=sys.stderr)
        return UNUSABLE
    except Exception as error:
        # A transport or parse error can quote a URL, a token or an answer.
        print(f"unusable: {type(error).__name__}", file=sys.stderr)
        return UNUSABLE
    for failure in failures:
        print(f"FAIL {failure}")
    if not failures:
        print("PASS canary A's six answers didn't change, and the audit lines match")
    return FAILED if failures else PASSED


if __name__ == "__main__":
    sys.exit(main())
