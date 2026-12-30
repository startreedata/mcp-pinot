"""The model file: what the numbers of one Pinot table mean.

A model names a table's metrics and dimensions, says how to compute them, and sets
limits. It holds no column types and no statistics. Those are read from Pinot, so they
can't go stale.
"""

from datetime import date
from functools import cached_property
import hashlib
import json
import math
import re
from typing import Annotated, Literal, get_args

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    StringConstraints,
    model_validator,
)

from ..pinot_client import validate_pinot_path_component
from . import expressions
from .request import Op, SavedRequest
from .timeline import DAY, Grain, load_zone, parse_duration

MAX_GROUPS = 50_000


def _like(pattern: str, rule: str) -> BeforeValidator:
    """Check a text against a pattern, and say in words what it should be."""

    def check(value: object) -> object:
        # A version 1.0 without quotes is a number, but quotes alone wouldn't help it.
        if re.fullmatch(pattern, str(value)) is None:
            raise ValueError(rule)
        return value

    return BeforeValidator(check)


Id = Annotated[
    str,
    _like(
        "[a-z][a-z0-9_]{0,63}",
        "write small letters, digits and underscores, a letter first, 64 at most",
    ),
]
Column = Annotated[
    str,
    _like(
        r'[^"\x00-\x1f\x7f]{1,256}', "write the name of a column, without double quotes"
    ),
]
Version = Annotated[
    str, _like(r"[0-9]+\.[0-9]+\.[0-9]+", "write three numbers, such as 1.0.0")
]
Term = Annotated[str, StringConstraints(min_length=1, max_length=100)]
Text = Annotated[str, StringConstraints(max_length=600)]


def _scale(value: float) -> float:
    if not value:
        raise ValueError("scale is a number other than zero")
    return value


Scale = Annotated[float, AfterValidator(_scale)]


def _scalar(value: object) -> object:
    if not isinstance(value, bool | int | float | str):
        raise ValueError("write a text, a number, true or false")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("write a finite number")
    return value


Scalar = Annotated[bool | int | float | str, BeforeValidator(_scalar)]


def _duration(value: object) -> int:
    if not isinstance(value, str):
        raise ValueError("write a duration such as P7D, PT12H or PT15M")
    return parse_duration(value)


Duration = Annotated[int, BeforeValidator(_duration)]
Limit = Annotated[Duration, Field(gt=0)]


def _listed(value: object) -> object:
    return value if isinstance(value, list) else [value]


Scalars = Annotated[
    list[Scalar], BeforeValidator(_listed), Field(min_length=1, max_length=20)
]


class _Part(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, strict=True, allow_inf_nan=False
    )


class ModelFilter(_Part):
    """A condition on a dimension that is part of the model."""

    dimension: Id
    op: Op = "eq"
    values: list[Scalar] = Field(min_length=1, max_length=1000)


class DefaultFilter(ModelFilter):
    """A condition that every query of the dataset has."""

    id: Id
    text: Text = Field(min_length=1)


class BucketColumn(_Part):
    """A column that holds the start of the UTC hour or day of the time column."""

    column: Column
    grain: Literal["hour", "day"]


RangeUnit = Literal["hour", "day", "week", "month"]


class DefaultRange(_Part):
    """The range of a request that names none."""

    last: int = Field(ge=1, le=10_000)
    unit: RangeUnit


class TimeColumn(_Part):
    """The time of a row, and up to when the table holds all rows."""

    column: Column
    zone: str = "UTC"
    resolution: Literal["hour", "day"] | None = None
    complete_through: Literal["latest_event", "clock"] | None = None
    completeness_lag: Duration = 0
    batch_grain: RangeUnit | None = None
    batch_zone: str = "UTC"
    bucket_columns: list[BucketColumn] = Field(default_factory=list, max_length=2)
    range_required: bool = True
    default_range: DefaultRange | None = None

    @model_validator(mode="after")
    def _check(self) -> "TimeColumn":
        load_zone(self.zone)
        load_zone(self.batch_zone)
        if self.batch_grain and self.complete_through == "clock":
            raise ValueError("batch_grain goes with complete_through: latest_event")
        if self.default_range and not self.range_required:
            raise ValueError("default_range needs range_required: true")
        return self


class Dataset(_Part):
    """The table behind a model."""

    table: str
    time: TimeColumn | None = None
    default_filters: list[DefaultFilter] = Field(default_factory=list, max_length=20)

    @model_validator(mode="after")
    def _check(self) -> "Dataset":
        validate_pinot_path_component(self.table, "table")
        if '"' in self.table:
            raise ValueError("write the table without double quotes")
        if self.table.endswith(("_OFFLINE", "_REALTIME")):
            raise ValueError("write the table without _OFFLINE or _REALTIME")
        return self


Sensitivity = Literal["public", "internal", "confidential", "restricted"]
# From the least to the most sensitive.
SENSITIVITIES: tuple[Sensitivity, ...] = get_args(Sensitivity)
# The list is closed, because a misspelt class would protect nothing.
ColumnClass = Literal[
    "pci_pan",
    "pci_sad",
    "secret",
    "credential",
    "phi",
    "personal_direct",
    "personal_quasi",
]
# Nobody can open a column of one of these.
DENIED_CLASSES: frozenset[ColumnClass] = frozenset(
    {"pci_pan", "pci_sad", "secret", "credential"}
)
ValueExposure = Literal["none", "enumerated", "live_lookup"]


class ColumnTag(_Part):
    """Who may use a column of the table, and whether its values may come out.

    A column without a tag works as if there were no tags. With one, all is closed that
    the tag doesn't open.
    """

    sensitivity: Sensitivity | None = None
    classes: list[ColumnClass] = Field(default_factory=list, max_length=20)
    value_exposure: ValueExposure = "none"
    usable: bool | None = None

    @model_validator(mode="after")
    def _check(self) -> "ColumnTag":
        denied = sorted(DENIED_CLASSES.intersection(self.classes))
        if self.usable and denied:
            raise ValueError(f"a column of class {denied[0]} can never be usable")
        if not self.is_usable:
            if self.value_exposure != "none":
                raise ValueError("a column that isn't usable has value_exposure: none")
        elif self.sensitivity is None:
            raise ValueError(f"say its sensitivity: {', '.join(SENSITIVITIES)}")
        return self

    @property
    def is_usable(self) -> bool:
        """Tell whether anything may read the column. For phi, the owner has to say."""
        if DENIED_CLASSES.intersection(self.classes):
            return False
        return "phi" not in self.classes if self.usable is None else self.usable

    @property
    def is_closed(self) -> bool:
        """Tell whether no stored value may come out, so that it can only be counted."""
        return self.value_exposure == "none"

    def is_within(self, ceiling: Sensitivity) -> bool:
        """Tell whether a caller with this ceiling may see the column."""
        return self.sensitivity is not None and SENSITIVITIES.index(
            self.sensitivity
        ) <= SENSITIVITIES.index(ceiling)


class Dimension(_Part):
    """A column to group and filter by."""

    id: Id
    column: Column
    description: Text = ""
    synonyms: list[Term] = Field(default_factory=list, max_length=50)
    values: list[Scalar] | None = Field(default=None, min_length=1, max_length=1000)
    value_aliases: dict[Term, Scalars] = Field(default_factory=dict, max_length=5000)
    lookup: bool = False
    null_label: Term | None = None
    # The owner accepts that rows without a value are grouped with the stored default.
    missing: Literal["keep"] | None = None
    hidden: bool = False


Aggregation = Literal[
    "count",
    "sum",
    "min",
    "max",
    "avg",
    "distinct_count",
    "distinct_count_hll",
    "percentile_tdigest",
]


class Measure(_Part):
    """An aggregate that Pinot computes. Metrics are built from measures."""

    id: Id
    aggregation: Aggregation
    column: Column | None = None
    filters: list[ModelFilter] = Field(default_factory=list, max_length=20)
    missing: Literal["skip", "keep"] | None = None
    on_empty: Literal["zero"] | None = None
    percentile: float | None = Field(default=None, gt=0, le=100)
    compression: int | None = Field(default=None, ge=20, le=1000)
    log2m: int | None = Field(default=None, ge=8, le=16)

    @model_validator(mode="after")
    def _check(self) -> "Measure":
        kind = self.aggregation
        if (self.column is None) != (kind == "count"):
            raise ValueError(
                "count counts rows and takes no column"
                if kind == "count"
                else f"{kind} needs a column"
            )
        if (self.percentile is None) == (kind == "percentile_tdigest"):
            raise ValueError("percentile_tdigest, and only that, needs a percentile")
        for name, value, home in (
            ("compression", self.compression, "percentile_tdigest"),
            ("log2m", self.log2m, "distinct_count_hll"),
            ("on_empty", self.on_empty, "sum"),
        ):
            if value is not None and kind != home:
                raise ValueError(f"{name} is only for {home}")
        if self.missing and kind == "count":
            raise ValueError("missing is only for measures with a column")
        return self


class Metric(_Part):
    """A number that people ask for."""

    id: Id
    description: Text = Field(min_length=1)
    synonyms: list[Term] = Field(default_factory=list, max_length=50)
    anti_synonyms: list[Term] = Field(default_factory=list, max_length=50)
    default_for: list[Term] = Field(default_factory=list, max_length=20)
    measure: Id | None = None
    numerator: Id | None = None
    denominator: Id | None = None
    expression: str | None = None
    exact_measure: Id | None = None
    scale: Scale = 1.0
    unit: Annotated[str, StringConstraints(max_length=40)] = ""

    @model_validator(mode="after")
    def _check(self) -> "Metric":
        ratio = self.numerator is not None or self.denominator is not None
        ways = [self.measure is not None, ratio, self.expression is not None]
        if sum(ways) != 1 or (ratio and None in (self.numerator, self.denominator)):
            raise ValueError(
                "say how to compute it in one way: measure, numerator with "
                "denominator, or expression"
            )
        if self.exact_measure is not None and self.measure is None:
            raise ValueError("exact_measure goes with measure")
        return self

    @property
    def tree(self) -> expressions.Expression:
        """How to compute the metric, before its scale."""
        if self.measure is not None:
            return expressions.Name(self.measure)
        if self.expression is not None:
            return expressions.parse(self.expression)
        return expressions.Operation(
            "/",
            expressions.Name(str(self.numerator)),
            expressions.Name(str(self.denominator)),
        )


class Parameter(_Part):
    """A value that the caller of a verified query chooses.

    One with a dimension takes values of it. One with a type goes into SQL as a number.
    """

    name: Id
    description: Text = ""
    dimension: Id | None = None
    type: Literal["integer", "number"] | None = None
    minimum: float | None = None
    maximum: float | None = None
    required: bool = True

    @model_validator(mode="after")
    def _check(self) -> "Parameter":
        if (self.dimension is None) == (self.type is None):
            raise ValueError("a parameter has a dimension or a type")
        if self.type and None in (self.minimum, self.maximum):
            raise ValueError("a parameter with a type needs a minimum and a maximum")
        if self.dimension and (self.minimum, self.maximum) != (None, None):
            raise ValueError("minimum and maximum go with a type")
        return self

    @property
    def limits(self) -> tuple[float, float]:
        """The least and the largest number that a caller can give."""
        low, high = self.minimum or 0, self.maximum or 0
        if self.type == "integer":
            low, high = math.ceil(low), math.floor(high)
        return low, high


class OutputColumn(_Part):
    """What a column of a verified query's SQL holds."""

    name: Annotated[str, StringConstraints(min_length=1, max_length=128)]
    description: Text = ""
    unit: Annotated[str, StringConstraints(max_length=40)] = ""
    scale: Scale = 1.0


class Verified(_Part):
    """Who checked a query, and when."""

    by: Term
    at: Annotated[date, Field(strict=False)]


class VerifiedQuery(_Part):
    """A question with an answer that the owner has checked."""

    id: Id
    question: Annotated[str, StringConstraints(min_length=1, max_length=300)]
    description: Text = ""
    parameters: list[Parameter] = Field(default_factory=list, max_length=10)
    request: SavedRequest | None = None
    sql: Annotated[str, StringConstraints(max_length=20_000)] | None = None
    columns: list[OutputColumn] = Field(default_factory=list, max_length=50)
    verified: Verified | None = None

    @model_validator(mode="after")
    def _check(self) -> "VerifiedQuery":
        if (self.request is None) == (self.sql is None):
            raise ValueError("write a request or sql")
        if self.request is not None and self.columns:
            raise ValueError("columns are only for sql")
        for parameter in self.parameters:
            if self.request is not None and parameter.type:
                raise ValueError(
                    f"parameter {parameter.name}: a request takes only parameters "
                    "with a dimension"
                )
            if self.sql is not None and not parameter.required:
                raise ValueError(f"parameter {parameter.name}: SQL needs every value")
        return self


class Rule(_Part):
    """Something to say or to mind when a metric or a dimension is used."""

    id: Id
    text: Text = Field(min_length=1)
    applies_to: list[Id] = Field(default_factory=list, max_length=100)


class Policy(_Part):
    """Limits for every query of the dataset."""

    max_time_range: Limit = 92 * DAY
    grain_limits: dict[Grain, Limit] = Field(default_factory=dict)
    max_rows: int = Field(default=1000, ge=1, le=1000)
    max_groups: int = Field(default=10_000, ge=1, le=MAX_GROUPS)
    allowed_cost_classes: list[Literal["A", "B", "C"]] = Field(
        default=["A", "B", "C"], min_length=1, max_length=3
    )
    max_sketch_state_bytes: int = Field(default=32 * 1024 * 1024, ge=1024, le=2**30)
    timeout_ms: int = Field(default=10_000, ge=100, le=60_000)
    read_query: Literal["allow", "check", "refuse"] = "allow"

    def longest_range(self, grain: Grain | None) -> int:
        """Return the longest range at a grain, or without one."""
        defaults: dict[Grain, int] = {"5m": DAY, "15m": 3 * DAY, "hour": 14 * DAY}
        if grain is None:
            return self.max_time_range
        limit = self.grain_limits.get(grain, defaults.get(grain, self.max_time_range))
        return min(limit, self.max_time_range)


class Model(_Part):
    """One model file."""

    format: Literal["pinot.semantic/v0"]
    id: Id
    version: Version
    status: Literal["draft", "approved"] = "draft"
    owner: Term
    description: Text = Field(min_length=1)
    dataset: Dataset
    columns: dict[Column, ColumnTag] = Field(default_factory=dict, max_length=1000)
    dimensions: list[Dimension] = Field(default_factory=list, max_length=500)
    measures: list[Measure] = Field(min_length=1, max_length=500)
    metrics: list[Metric] = Field(min_length=1, max_length=500)
    verified_queries: list[VerifiedQuery] = Field(default_factory=list, max_length=200)
    rules: list[Rule] = Field(default_factory=list, max_length=100)
    policy: Policy = Field(default_factory=Policy)

    @cached_property
    def hash(self) -> str:
        """A fingerprint of what the model says."""
        content = self.model_dump(mode="json", exclude_defaults=True)
        text = json.dumps(content, sort_keys=True)
        return hashlib.sha256(text.encode()).hexdigest()[:16]

    @cached_property
    def dimension(self) -> dict[str, Dimension]:
        """The dimensions by id."""
        return {item.id: item for item in self.dimensions}

    @cached_property
    def measure(self) -> dict[str, Measure]:
        """The measures by id."""
        return {item.id: item for item in self.measures}

    @cached_property
    def metric(self) -> dict[str, Metric]:
        """The metrics by id."""
        return {item.id: item for item in self.metrics}

    @cached_property
    def verified_query(self) -> dict[str, VerifiedQuery]:
        """The verified queries by id."""
        return {item.id: item for item in self.verified_queries}

    @cached_property
    def tags(self) -> dict[str, ColumnTag]:
        """The tags by column in small letters, as Pinot ignores the case of names."""
        return {name.lower(): tag for name, tag in self.columns.items()}

    def tag(self, column: str) -> ColumnTag | None:
        """Look up the tag of a column, if it has one."""
        return self.tags.get(column.lower())

    def metrics_of(self, metric: Metric) -> list[Metric]:
        """List a metric and those that its expression names, directly or not."""
        found, waiting = {metric.id: metric}, [metric]
        while waiting:
            current = waiting.pop(0)
            if current.expression is None:
                continue
            for name in expressions.names(current.tree):
                if name in self.metric and name not in found:
                    found[name] = self.metric[name]
                    waiting.append(self.metric[name])
        return list(found.values())

    def measures_of(self, metric: Metric) -> list[str]:
        """List the measures that a metric is computed from, directly or not."""
        found: dict[str, None] = {}
        for item in self.metrics_of(metric):
            for name in expressions.names(item.tree):
                if item.expression is None or name not in self.metric:
                    found[name] = None
        return list(found)
