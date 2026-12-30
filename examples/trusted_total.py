"""A small internal host that answers one total from a form, not from a model.

    python -m examples.trusted_total --dataset airline_stats --metric total_flights \\
        --first 2014-01-01 --last 2014-01-31 --zone UTC --where carrier=DL

The options are the form. The user reads back what will be asked and agrees, and then
``total_reply`` queries, checks the answer and writes the text. ``host_reply`` is the
part for a host that also runs an agent: see docs/agent-answers.md.
"""

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
import logging
from pathlib import Path
from typing import Any

from mcp_pinot.agent_totals import (
    TotalIntent,
    TotalReply,
    confirm_text,
    days,
    total_reply,
)
from mcp_pinot.semantic.service import Service

logger = logging.getLogger("trusted-total")
ONE_TOTAL_ONLY = (
    "I can only confirm one total of one metric here, not a table or a comparison."
)


@dataclass(frozen=True)
class Form:
    """What the user chose on the host's own screen. Empty fields weren't chosen."""

    dataset: str = ""
    metric: str = ""
    first: date | None = None
    last: date | None = None  # Included, as people say it.
    zone: str = ""
    filters: tuple[Mapping[str, Any], ...] = ()
    shape: str = "total"


def intent_of(form: Form) -> TotalIntent | None:
    """Build the intent, or None if the user left something open."""
    if not (form.dataset and form.metric and form.zone and form.first and form.last):
        return None
    start, end = days(form.first, form.last, form.zone)
    return TotalIntent(
        form.dataset, form.metric, start, end, form.filters, zone=form.zone
    )


def host_reply(
    form: Form,
    service: Service,
    evidence: Sequence[Mapping[str, Any]] = (),
) -> TotalReply:
    """Answer a turn. Show the text of the reply, and nothing that the agent wrote.

    ``evidence`` is the structured content of this turn's ``query_metrics`` results, as
    the host's own MCP client received it, and never what the agent says it got.
    """
    if form.shape != "total":
        return TotalReply("declined", ONE_TOTAL_ONLY)
    reply = total_reply(intent_of(form), service, evidence)
    if reply.differs:
        logger.warning("The agent's result was not used: %s", ", ".join(reply.differs))
    return reply


def local_service(models: Path) -> Service:
    """Open the approved models for the local user, within the default grant."""
    from mcp_pinot import server
    from mcp_pinot.agent_profile import AgentProfile, Grant, Policy

    pinot, grant = server.pinot_client, Grant()
    profile = AgentProfile(
        Service.load(models, pinot), pinot, Policy(local=grant), allow_local=True
    )
    return profile.scoped(grant, "local")


def _filters(conditions: Sequence[str]) -> tuple[Mapping[str, Any], ...]:
    """Read ``dimension=value`` options. The same dimension twice means either value."""
    values: dict[str, list[str]] = {}
    for condition in conditions:
        name, equals, value = condition.partition("=")
        if not (name and equals and value):
            raise ValueError(f"write {condition!r} as dimension=value")
        values.setdefault(name, []).append(value)
    return tuple({"dimension": name, "values": given} for name, given in values.items())


def main(argv: Sequence[str] | None = None, service: Service | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ask for one confirmed total.")
    parser.add_argument("--models", type=Path, default=Path("examples/semantic_models"))
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--metric", required=True)
    parser.add_argument("--first", type=date.fromisoformat, required=True)
    parser.add_argument("--last", type=date.fromisoformat, required=True)
    parser.add_argument("--zone", required=True, help="IANA name or UTC")
    parser.add_argument(
        "--where", action="append", default=[], metavar="DIMENSION=VALUE"
    )
    args = parser.parse_args(argv)
    try:
        filters = _filters(args.where)
        form = Form(
            args.dataset, args.metric, args.first, args.last, args.zone, filters
        )
        intent = intent_of(form)
        if intent is None:
            parser.error("dataset, metric and zone can't be empty")
        print(confirm_text(intent))
    except ValueError as error:
        parser.error(str(error))
    if input("Is that what you want? [y/N] ").strip().lower() not in {"y", "yes"}:
        print("Nothing was queried.")
        return 1
    reply = host_reply(form, service or local_service(args.models))
    print(reply.text)
    return 0 if reply.status == "answered" else 1


if __name__ == "__main__":
    raise SystemExit(main())
