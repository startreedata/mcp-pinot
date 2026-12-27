"""Compare the rows of two answers to the same SQL by the types of their columns."""

from collections import Counter
from collections.abc import Sequence
from decimal import Decimal, InvalidOperation
import json
import math
from typing import Any, Protocol

# Of row comparisons: equal, different, or impossible to tell apart.
SAME, DIFFERENT, AMBIGUOUS = "same", "different", "ambiguous"
_TOLERANT = {"FLOAT", "DOUBLE"}
# A float holds every whole number up to here, and not all of those above it.
_EXACT_FLOAT = 2**53
_UNSURE = object()


class Rows(Protocol):
    """An answer, with None for rows that can't be used."""

    @property
    def columns(self) -> Sequence[str]:
        """Name the columns."""

    @property
    def types(self) -> Sequence[str]:
        """Name the types of the columns."""

    @property
    def rows(self) -> Sequence[Sequence[Any]] | None:
        """Return the rows."""


def compare(one: Rows, other: Rows, ordered: bool) -> str:
    """Compare the rows of two complete answers by the types of their columns.

    Whole numbers, texts and decimals must be equal. FLOAT and DOUBLE may differ in
    their last bits, since a star-tree adds up stored partial sums. Rows are compared
    in order if the SQL promises one; if they only differ in order, that can be a tie
    or not, so it is ambiguous. Answers whose columns or types differ can't be
    compared, and neither can rows that can't be paired up.
    """
    if one.rows is None or other.rows is None:
        return AMBIGUOUS
    shapes = [(list(it.columns), list(it.types)) for it in (one, other)]
    if shapes[0] != shapes[1]:
        return AMBIGUOUS
    if len(one.types) != len(one.columns):
        return AMBIGUOUS
    kinds = [str(kind).upper() for kind in one.types]
    if not ordered:
        return _any_order(one.rows, other.rows, kinds)
    found = _in_order(one.rows, other.rows, kinds)
    if found == DIFFERENT and _any_order(one.rows, other.rows, kinds) == SAME:
        return AMBIGUOUS
    return found


def _worse(one: str, other: str) -> str:
    order = (SAME, AMBIGUOUS, DIFFERENT)
    return max(one, other, key=order.index)


def _in_order(
    left: Sequence[Sequence[Any]], right: Sequence[Sequence[Any]], kinds: list[str]
) -> str:
    if len(left) != len(right):
        return DIFFERENT
    found = SAME
    for one, other in zip(left, right, strict=True):
        if len(one) != len(kinds) or len(other) != len(kinds):
            return AMBIGUOUS
        for a, b, kind in zip(one, other, kinds, strict=True):
            found = _worse(found, _cell(a, b, kind))
    return found


def _any_order(
    left: Sequence[Sequence[Any]], right: Sequence[Sequence[Any]], kinds: list[str]
) -> str:
    if len(left) != len(right):
        return DIFFERENT
    if any(len(row) != len(kinds) for row in [*left, *right]):
        return AMBIGUOUS
    tolerant = [index for index, kind in enumerate(kinds) if kind in _TOLERANT]

    def key(row: Sequence[Any]) -> tuple[Any, ...]:
        return tuple(
            _exact(value, kinds[index])
            for index, value in enumerate(row)
            if index not in tolerant
        )

    keys, others = [key(row) for row in left], [key(row) for row in right]
    if any(value is _UNSURE for found in [*keys, *others] for value in found):
        return AMBIGUOUS
    if Counter(keys) != Counter(others):
        return DIFFERENT
    if not tolerant:
        return SAME
    if len(set(keys)) < len(keys):
        # Rows with the same exact values can't be paired by their other values.
        return AMBIGUOUS
    paired = dict(zip(others, right, strict=True))
    found = SAME
    for found_key, row in zip(keys, left, strict=True):
        for index in tolerant:
            cell = _cell(row[index], paired[found_key][index], kinds[index])
            found = _worse(found, cell)
    return found


def _cell(a: Any, b: Any, kind: str) -> str:
    if kind in _TOLERANT and _is_number(a) and _is_number(b):
        if math.isnan(a) or math.isnan(b):
            return SAME if math.isnan(a) and math.isnan(b) else DIFFERENT
        return SAME if math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-9) else DIFFERENT
    if kind in _TOLERANT:
        return SAME if a == b else DIFFERENT
    one, other = _exact(a, kind), _exact(b, kind)
    if one is _UNSURE or other is _UNSURE:
        return AMBIGUOUS
    return SAME if one == other else DIFFERENT


def _is_number(value: Any) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def _exact(value: Any, kind: str) -> Any:
    """Return a value as it must be equal, or _UNSURE if a float hides its digits."""
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, float):
        if math.isfinite(value) and value.is_integer() and abs(value) <= _EXACT_FLOAT:
            return ("number", int(value))
        # Outside FLOAT and DOUBLE, a fraction or a big float can't be held exactly.
        return _UNSURE
    if isinstance(value, int):
        return ("number", value)
    if kind == "BIG_DECIMAL" and isinstance(value, str):
        try:
            return ("number", Decimal(value))
        except InvalidOperation:
            return ("text", value)
    if isinstance(value, list | dict):
        return ("json", json.dumps(value, sort_keys=True))
    return (type(value).__name__, value)
