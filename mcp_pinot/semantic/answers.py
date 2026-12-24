"""Turn the rows that Pinot returns into measures and metrics."""

from collections.abc import Callable, Mapping, Sequence
from decimal import Decimal
import math
from typing import Any

from .binding import Bound, BoundMeasure
from .compiler import ALL, MATCHING, ROWS, VALUE, Statement
from .expressions import adds_up, divide, evaluate
from .model import Metric, Model, OutputColumn
from .physical import WHOLE, Column

type Number = int | float

# A DOUBLE holds every whole number up to here.
EXACT_UP_TO = 2**53


def measure_values(
    bound: Bound, statement: Statement, row: Sequence[Any]
) -> dict[str, Number | None]:
    """Read every measure of a statement from one row."""
    return {
        name: _measure(bound.measures[name], statement, row)
        for name in dict.fromkeys(name for name, _ in statement.parts)
        if name != ALL
    }


def _measure(
    measure: BoundMeasure, statement: Statement, row: Sequence[Any]
) -> Number | None:
    name, kind = measure.spec.id, measure.spec.aggregation
    if kind == "count":
        return number(row[statement.parts[name, ROWS]])
    value = number(row[statement.parts[name, VALUE]])
    if kind.startswith("distinct"):
        return value
    if kind == "sum" and not number(row[statement.parts[name, MATCHING]]):
        return 0
    rows = number(row[statement.parts[name, ROWS]])
    if not rows:
        # Pinot returns 0, Infinity or NaN here. Without any value, a sum isn't known.
        return 0 if measure.spec.on_empty == "zero" else None
    if kind == "avg":
        return divide(value, rows)
    if (
        value is not None
        and measure.column is not None
        and measure.column.type in WHOLE
        and kind != "percentile_tdigest"
    ):
        return int(value)
    return value


def number(value: object) -> Number | None:
    """Read a number. Pinot writes some as text, and NaN and Infinity as names."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    try:
        number = float(str(value))
    except ValueError:
        return None
    return number if math.isfinite(number) else None


def stored_value(column: Column, value: Any) -> Any:
    """Read a value of a column, with None for a missing one."""
    if column.type in {"FLOAT", "DOUBLE"} and isinstance(value, str):
        # Pinot writes Infinity as text.
        value = float(value)
    return None if column.marks_missing and value == column.default else value


def metric_values(
    model: Model, metrics: Sequence[Metric], values: Mapping[str, Number | None]
) -> list[Number | None]:
    """Compute metrics from the measures of one row."""
    known: dict[str, Number | None] = {}

    def compute(metric: Metric) -> Number | None:
        if metric.id not in known:
            known[metric.id] = scaled(evaluate(metric.tree, look_up(metric)), metric)
        return known[metric.id]

    def look_up(metric: Metric) -> Callable[[str], Number | None]:
        def value_of(name: str) -> Number | None:
            if metric.expression is not None and name in model.metric:
                return compute(model.metric[name])
            return values[name]

        return value_of

    return [compute(metric) for metric in metrics]


def scaled(value: Number | None, spec: Metric | OutputColumn) -> Number | None:
    """Bring a number to its unit, without the noise of binary fractions."""
    if value is None or not math.isfinite(value):
        return None
    if spec.scale != 1:
        # 12345 cents are 123.45, not 123.45000000000002.
        value = float(Decimal(str(value)) * Decimal(str(spec.scale)))
    if isinstance(value, float) and not (
        value.is_integer() and abs(value) <= EXACT_UP_TO
    ):
        rounded = float(f"{value:.15g}")
        return rounded if math.isfinite(rounded) else value
    # This makes 0.0 of -0.0.
    return value + 0


def is_total(model: Model, metric: Metric) -> bool:
    """Tell whether the values of a metric can be added up over groups."""
    known: dict[str, bool] = {}

    def total(item: Metric) -> bool:
        if item.id not in known:
            is_of_metrics = item.expression is not None

            def adds(name: str) -> bool:
                if is_of_metrics and name in model.metric:
                    return total(model.metric[name])
                return model.measure[name].aggregation in {"count", "sum"}

            known[item.id] = adds_up(item.tree, adds)
        return known[item.id]

    return total(metric)
