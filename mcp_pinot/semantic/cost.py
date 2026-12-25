"""What the queries of a call cost, as far as Pinot says, and how to read that."""

from collections.abc import Sequence
from typing import Any

from .engine import Answer

# From the least to the most that a statement may have cost.
_CLASSES = ("small", "medium", "large", "unknown")


def cost_class(answer: Answer) -> str:
    """Rank a statement by the share of the rows of the table that it read.

    Without both numbers, Pinot didn't say, and nothing is assumed.
    """
    scanned, total = answer.cost.get("docs_scanned"), answer.cost.get("total_docs")
    if scanned is None or not total or answer.reason:
        return "unknown"
    share = scanned / total
    return "small" if share <= 0.01 else "medium" if share <= 0.25 else "large"


def evidence(ran: Sequence[Answer], is_run: bool = True) -> dict[str, Any]:
    """Sum up what the statements cost, and give the worst class among them.

    ``is_run`` is False for a plan, whose last statement was not sent. The class is
    from what Pinot reported, and not from the index config. The response doesn't say
    which index served a query, so a star-tree is never claimed here.
    """
    observed: dict[str, int] = {}
    for item in ran:
        for name, value in item.cost.items():
            # Every statement reports the same table, so its size is not a sum.
            add = max if name == "total_docs" else int.__add__
            observed[name] = add(observed.get(name, 0), value)
    classes = [cost_class(item) for item in ran]
    if not is_run or not classes:
        classes.append("unknown")
    return {
        "observed": observed,
        "class": max(classes, key=_CLASSES.index),
        "index": "not reported",
    }
