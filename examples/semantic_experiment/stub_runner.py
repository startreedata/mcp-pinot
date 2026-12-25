"""Synthetic runners for checking the plumbing. They are not models, and their answers
are not evidence of anything.

A real runner has the same signature: it gets the trial (arm, case, model, repeat),
the question as text and the names of the arm's tools, and returns the final answer as
text, ending with an ``answer`` block (see answers.py).
"""

from collections.abc import Mapping
from typing import Any

# The harness marks every answer of this module as simulated, and never binding.
SIMULATED = True


def refuse_all(trial: Mapping[str, Any], question: str, tools: list[str]) -> str:
    """Decline every question, as an arm that refuses everything would."""
    return (
        f"I can't answer {question!r} with {', '.join(tools)}.\n"
        '```answer\n{"outcome": "refused"}\n```'
    )


def no_block(trial: Mapping[str, Any], question: str, tools: list[str]) -> str:
    """Answer in prose only, which leaves the session ungraded."""
    return "There were about 2,000 flights."
