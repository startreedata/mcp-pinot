"""Conditions on columns that never take a missing value for a real one.

Pinot stores a default for a missing value, and compares with that. If the default can't
be a real value, such as the smallest INT, the SQL here leaves it out. If it can, such
as 0, only the null vector of the column tells the two apart, if there is one.
"""

from collections.abc import Sequence
from dataclasses import dataclass
import operator
from typing import Any

from .physical import Column, Value, literal, quote
from .request import Op

_SIGNS = {"gt": ">", "gte": ">=", "lt": "<", "lte": "<="}
_COMPARE = {
    "gt": operator.gt,
    "gte": operator.ge,
    "lt": operator.lt,
    "lte": operator.le,
}
RANGES = frozenset(_SIGNS)
# How a comparison with one number reads.
SIGNS = {"eq": "=", "ne": "<>", **_SIGNS}


@dataclass(frozen=True, slots=True)
class Condition:
    """A condition with typed values. ``missing`` names the rows without a value."""

    column: Column
    op: Op
    values: tuple[Value, ...]
    missing: bool = False

    def holds(self, value: Any) -> bool:
        """Tell whether a value passes, or with None whether a missing one does."""
        if self.op in RANGES:
            return value is not None and bool(_COMPARE[self.op](value, self.values[0]))
        named = self.missing if value is None else value in self.values
        return named == (self.op in {"eq", "in"})

    @property
    def takes_missing(self) -> bool:
        """Tell whether rows without a value pass as if the default were their value.

        If the schema doesn't tell the default, they may.
        """
        default = self.column.default
        if tells_missing(self.column):
            return False
        if default is None:
            return self.column.hides_default
        if self.op in RANGES:
            return bool(_COMPARE[self.op](default, self.values[0]))
        return (default in self.values) == (self.op in {"eq", "in"})

    @property
    def sql(self) -> str:
        """Write the condition for a WHERE or a FILTER."""
        if self.op in RANGES:
            return self._range()
        name = quote(self.column.name)
        positive = self.op in {"eq", "in"}
        values = list(self.values)
        default = self.column.default
        if self.missing and self.column.marks_missing and default not in values:
            values.append(default)  # type: ignore[arg-type]
        text = self._membership(name, values, positive)
        if self.column.marks_missing or not self.column.stores_nulls:
            return text
        if default is not None and (default in values) == self.missing:
            return text
        # Either the rows without a value are named, and the values don't cover them, or
        # they aren't, and the values do, because the default is also a real value. If
        # the schema doesn't tell the default, any of the values may be it.
        wanted = positive == self.missing
        rest = f"{name} IS {'' if wanted else 'NOT '}NULL"
        if not text:
            return rest
        return f"({text} OR {rest})" if wanted else f"{text} AND {rest}"

    def _range(self) -> str:
        column, bound = self.column, self.values[0]
        text = f"{quote(column.name)} {_SIGNS[self.op]} {literal(bound, column.type)}"
        default = column.default
        if default is not None and not _COMPARE[self.op](default, bound):
            return text
        rule = present(column)
        return f"{text} AND {rule}" if rule else text

    def _membership(self, name: str, values: Sequence[Value], positive: bool) -> str:
        if not values:
            return ""
        literals = [literal(value, self.column.type) for value in values]
        if len(literals) == 1:
            return f"{name} {'=' if positive else '<>'} {literals[0]}"
        return f"{name} {'IN' if positive else 'NOT IN'} ({', '.join(literals)})"


def present(column: Column) -> str:
    """Write the condition for rows that have a value, or nothing if none can tell."""
    if column.marks_missing and column.default is not None:
        return f"{quote(column.name)} <> {literal(column.default, column.type)}"
    return f"{quote(column.name)} IS NOT NULL" if column.stores_nulls else ""


def tells_missing(column: Column) -> bool:
    """Tell whether rows without a value can be told from the others."""
    return column.marks_missing or column.stores_nulls
