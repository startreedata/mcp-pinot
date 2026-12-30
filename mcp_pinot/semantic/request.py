"""What a caller can ask of the semantic layer.

Every field is published with one JSON type, because some hosts drop or damage tools
whose schemas have unions or references. That is why a field that may be left out has a
plain type here, although it holds None then. What a caller means is taken where it is
clear: null for a field that is left out, one value for a list of one, JSON as text,
``daily`` for ``day`` and ``=`` for ``eq``.
"""

from collections.abc import Callable, Mapping, Sequence
import json
import re
from typing import Annotated, Any, Literal, get_args, get_origin

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    ValidationError,
    model_serializer,
    model_validator,
)

Op = Literal["eq", "ne", "in", "not_in", "gt", "gte", "lt", "lte"]
Unit = Literal["hour", "day", "week", "month"]
Split = Literal["5m", "15m", "hour", "day", "week", "month", "total"]
Direction = Literal["asc", "desc"]

_SPELLINGS = {
    "5min": "5m",
    "5 minutes": "5m",
    "15min": "15m",
    "15 minutes": "15m",
    "1h": "hour",
    "hours": "hour",
    "hourly": "hour",
    "1d": "day",
    "days": "day",
    "daily": "day",
    "weeks": "week",
    "weekly": "week",
    "months": "month",
    "monthly": "month",
    "none": "total",
    "": "total",
    "=": "eq",
    "==": "eq",
    "!=": "ne",
    "<>": "ne",
    ">": "gt",
    ">=": "gte",
    "<": "lt",
    "<=": "lte",
    "not in": "not_in",
    "ascending": "asc",
    "descending": "desc",
}


def _word(value: object) -> object:
    if not isinstance(value, str):
        return value
    text = value.strip().casefold()
    return _SPELLINGS.get(text, text)


def _text(value: object) -> object:
    """Take numbers, booleans and null where text is asked for."""
    if value is None or isinstance(value, bool):
        return json.dumps(value)
    return str(value) if isinstance(value, int | float) else value


def _parsed(value: object) -> object:
    """Take an object or a list that a client sent as JSON text."""
    if isinstance(value, str) and value.strip()[:1] in {"{", "["}:
        try:
            return json.loads(value)
        except (ValueError, RecursionError):
            return value
    return value


def _list(value: object) -> object:
    """Take one value for a list of one."""
    parsed = _parsed(value)
    return [parsed] if isinstance(parsed, str | int | float | dict) else parsed


def _named(key: str) -> Callable[[object], object]:
    """Take {"carrier": "DL"} for [{"dimension": "carrier", "values": ["DL"]}]."""

    def read(value: object) -> object:
        parsed = _parsed(value)
        if isinstance(parsed, dict) and key not in parsed:
            return [
                {key: name, **part}
                for name, held in parsed.items()
                for part in _conditions(held)
            ]
        return _list(parsed)

    return read


def _conditions(held: object) -> list[dict[str, Any]]:
    """Read what is written for a name: values, or operators with a value each."""
    if not isinstance(held, dict):
        return [{"values": held}]
    if {"op", "value", "values"} & set(held):
        return [held]
    return [{"op": op, "values": value} for op, value in held.items()]


def _sort_keys(value: object) -> object:
    """Take "revenue desc, city" for two sort keys."""
    found = _list(value)
    if not isinstance(found, list):
        return found
    return [
        key
        for item in found
        for key in (item.split(",") if isinstance(item, str) else [item])
        if key != ""
    ]


def _items(read: Callable[[object], object], most: int) -> BeforeValidator:
    """Read a list, and refuse one that is too long before its items are looked at.

    Each mistake in them takes memory, and there can be any number of them.
    """

    def limited(value: object) -> object:
        found = read(value)
        if isinstance(found, list) and len(found) > most:
            raise ValueError(f"write at most {most} items, not {len(found)}")
        return found

    return BeforeValidator(limited)


def _optional(description: str, **rules: Any) -> Any:
    """Describe a field that is None when it is left out."""

    def publish(schema: dict[str, Any]) -> None:
        schema.pop("default", None)

    return Field(
        default=None, description=description, json_schema_extra=publish, **rules
    )


# How many characters a text in a filter, a parameter or a lookup may have.
LONGEST_TEXT = 1024
Text = Annotated[str, Field(max_length=LONGEST_TEXT), BeforeValidator(_text)]
Texts = Annotated[list[Text], BeforeValidator(_list)]
Name = Annotated[str, Field(min_length=1, max_length=100)]
_VALUES = {"value", "values"}


class _Part(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    @model_validator(mode="before")
    @classmethod
    def _read(cls, value: Any) -> Any:
        value = _parsed(value) if value != "" else {}
        return cls._as_meant(cls.given(value) if isinstance(value, dict) else value)

    @classmethod
    def given(cls, parts: dict[str, Any]) -> dict[str, Any]:
        """Leave out null and empty texts. Some clients send them for what isn't set."""
        return {
            name: part
            for name, part in parts.items()
            if part is not None and part != ""
        }

    @classmethod
    def _as_meant(cls, value: Any) -> Any:
        return value

    @model_serializer(mode="wrap")
    def _leave_out_defaults(
        self, write: SerializerFunctionWrapHandler
    ) -> dict[str, Any]:
        """Write only what says something, as a caller would."""
        fields = type(self).model_fields
        return {
            name: value
            for name, value in write(self).items()
            if getattr(self, name)
            != fields[name].get_default(call_default_factory=True)
            and value not in ([], ())
        }


class _Valued(_Part):
    """A part with values, which can also have one ``value``."""

    @classmethod
    def given(cls, parts: dict[str, Any]) -> dict[str, Any]:
        """Keep an empty text as a value, because that can be stored, too."""
        empty = {name: "" for name in _VALUES if parts.get(name) == ""}
        return super().given(parts) | empty

    @classmethod
    def _as_meant(cls, value: Any) -> Any:
        if isinstance(value, dict) and "value" in value and "values" not in value:
            return {"values" if k == "value" else k: v for k, v in value.items()}
        return value


MOST_IN_FILTER = 500


class Filter(_Valued):
    """One condition. Conditions are joined with AND."""

    dimension: Name = Field(description="Dimension id.")
    op: Annotated[Op, BeforeValidator(_word)] = Field(
        default="in",
        description=(
            "eq and ne with several values mean in and not_in. gt, gte, lt and lte "
            "take one value, a number or a time."
        ),
    )
    values: Texts = Field(
        min_length=1,
        max_length=MOST_IN_FILTER,
        description="Values as text, such as ['DL', 'AA'] or ['100'].",
    )

    @classmethod
    def given(cls, parts: dict[str, Any]) -> dict[str, Any]:
        """Take null as the only value for the rows without one."""
        given = super().given(parts)
        if _VALUES & set(parts) and not _VALUES & set(given):
            given["values"] = [None]
        return given


class TimeRange(_Part):
    """The time that a question covers, in one of three forms."""

    last: int = _optional(
        "With unit: that many complete units, up to data_through.", ge=1, le=10_000
    )
    unit: Annotated[Unit, BeforeValidator(_word)] = _optional("Unit of last.")
    to_date: Annotated[Literal["day", "week", "month"], BeforeValidator(_word)] = (
        _optional(
            "The current day, week or month so far, never a named one. Use it alone."
        )
    )
    start: str = _optional(
        "With end, for named dates or months: an ISO date or time. The start is "
        "included.",
        max_length=40,
    )
    end: str = _optional(
        "ISO date or time. The end is excluded, so January ends at 2026-02-01.",
        max_length=40,
    )

    @classmethod
    def _as_meant(cls, value: Any) -> Any:
        if isinstance(value, dict) and set(value) == {"range"}:
            return _parsed(value["range"])
        return value


class TimeSpec(_Part):
    """Which time to cover, and how to split it."""

    range: TimeRange = Field(
        default_factory=TimeRange,
        description=(
            "{'last': 7, 'unit': 'day'}, {'to_date': 'month'} or "
            "{'start': '2026-01-01', 'end': '2026-02-01'}."
        ),
    )
    grain: Annotated[Split, BeforeValidator(_word)] = Field(
        default="total",
        description="One row per this unit of time, or total for no split by time.",
    )
    zone: str = Field(
        default="",
        max_length=64,
        description=(
            "IANA time zone for days, weeks and months. Default: the dataset's own."
        ),
    )
    include_partial: bool = Field(
        default=False,
        description="With last: count the current, incomplete unit as one of them.",
    )

    @classmethod
    def _as_meant(cls, value: Any) -> Any:
        """Take the parts of a range that are written next to it."""
        parts = set(TimeRange.model_fields)
        if (
            isinstance(value, dict)
            and "range" in value
            and {"start", "end"} & value.keys()
        ):
            raise ValueError(
                "For named dates, remove the existing range and keep start and end. "
                "The end is exclusive, the first day after the period. "
                "For relative dates, keep range and omit start and end"
            )
        if isinstance(value, dict) and "range" not in value and parts & set(value):
            inner = {k: v for k, v in value.items() if k in parts}
            return {"range": inner} | {k: v for k, v in value.items() if k not in parts}
        return value


_SIGN = re.compile(r"\s*([-+])\s*(?=\w)")


def _signed(key: dict[str, Any]) -> dict[str, Any]:
    """Read a sign before the name of a sort key as its direction."""
    field = "metric" if key.get("metric") else "dimension"
    name = key.get(field)
    if not isinstance(name, str) or not (sign := _SIGN.match(name)):
        return key
    meant = "desc" if sign[1] == "-" else "asc"
    given = _word(key.get("direction", meant))
    if given in get_args(Direction) and given != meant:
        raise ValueError(
            f"{sign[1]} before a name means {meant}, but the direction is {given}"
        )
    return {"direction": meant} | key | {field: name[sign.end() :]}


class OrderBy(_Part):
    """One sort key: a metric or a dimension."""

    metric: str = Field(default="", max_length=100, description="Metric id.")
    dimension: str = Field(
        default="", max_length=100, description="Dimension id, or time_bucket."
    )
    direction: Annotated[Direction, BeforeValidator(_word)] = _optional(
        "Default: desc for a metric, asc for a dimension."
    )

    @classmethod
    def _as_meant(cls, value: Any) -> Any:
        """Take ``total_flights desc`` and ``-total_flights``."""
        if isinstance(value, str):
            name, _, last = value.strip().rpartition(" ")
            if name and _word(last) in get_args(Direction):
                value = {"metric": name.strip(), "direction": last}
            else:
                value = {"metric": value.strip()}
        return _signed(value) if isinstance(value, dict) else value

    @model_validator(mode="after")
    def _check(self) -> "OrderBy":
        if bool(self.metric) == bool(self.dimension):
            raise ValueError("name a metric or a dimension")
        return self

    @property
    def name(self) -> str:
        """The id to sort by, whichever kind it is."""
        return self.metric or self.dimension


class Having(_Part):
    """A condition on a metric in the result."""

    metric: Name = Field(description="Metric id, one of the metrics asked for.")
    op: Annotated[
        Literal["eq", "ne", "gt", "gte", "lt", "lte"], BeforeValidator(_word)
    ] = Field(description="Comparison.")
    value: float = Field(
        allow_inf_nan=False,
        description="Number to compare with, in the metric's unit.",
    )


class ParameterValue(_Valued):
    """The value of one parameter."""

    name: Name = Field(description="Parameter name.")
    values: Texts = Field(
        min_length=1, max_length=500, description="Its value, or several."
    )


# The arguments of the tools. A tool and its request below share them, so that both
# describe and check an argument in the same way.

MOST_VALUES = 200
MOST_METRICS, MOST_DIMENSIONS = 5, 3
ANY_RANGE, ANY_TIME = TimeRange(), TimeSpec()


def _no_default(schema: dict[str, Any]) -> None:
    schema.pop("default", None)


DatasetId = Annotated[Name, Field(description="Dataset id from find_metrics.")]
Question = Annotated[
    str,
    Field(
        max_length=1000,
        description="The user's question in their own words. Leave it out to list all.",
    ),
]
OneDataset = Annotated[
    str, Field(max_length=100, description="Dataset id, to look in one dataset.")
]
DimensionId = Annotated[Name, Field(description="Dimension id.")]
CheckedValues = Annotated[
    Sequence[Text],
    _items(_list, 50),
    Field(max_length=50, description="Values to check."),
]
Search = Annotated[
    str,
    Field(
        max_length=LONGEST_TEXT,
        description="Start of the values to find, at least 3 characters, in any case.",
    ),
]
CountedTime = Annotated[
    TimeRange,
    Field(
        description=(
            "Time to count rows in. Default: the default_range of the dataset or its "
            "last complete days, at most 7, and all rows if it needs no range."
        ),
        json_schema_extra=_no_default,
    ),
]
ValueLimit = Annotated[
    int, Field(ge=1, le=MOST_VALUES, description="Most values to return.")
]
MetricIds = Annotated[
    Sequence[Name],
    _items(_list, MOST_METRICS),
    Field(
        min_length=1,
        max_length=MOST_METRICS,
        description="Metric ids from find_metrics.",
    ),
]
DimensionIds = Annotated[
    Sequence[Name],
    _items(_list, MOST_DIMENSIONS),
    Field(
        max_length=MOST_DIMENSIONS,
        description="Dimension ids to split by. To split by time, set time.grain.",
    ),
]
Filters = Annotated[
    Sequence[Filter],
    _items(_named("dimension"), 20),
    Field(max_length=20, description="Conditions, joined with AND."),
]
Time = Annotated[
    TimeSpec,
    Field(
        description="The range, and the grain to split it by.",
        json_schema_extra=_no_default,
    ),
]
OrderKeys = Annotated[
    Sequence[OrderBy],
    _items(_sort_keys, 5),
    Field(
        max_length=5,
        description="Sort keys. Default: by time, then by the dimensions.",
    ),
]
Havings = Annotated[
    Sequence[Having],
    _items(_list, 5),
    Field(max_length=5, description="Conditions on metrics."),
]
RowLimit = Annotated[
    int,
    Field(
        ge=0,
        le=10_000,
        description="Most rows to return. 0 stands for 200, or a whole time series.",
    ),
]
Exactness = Annotated[
    Literal["default", "exact"],
    BeforeValidator(_word),
    Field(description="exact refuses approximate metrics that have no exact variant."),
]
AsOf = Annotated[
    str,
    Field(
        max_length=40,
        description=(
            "The as_of of an earlier result, so that both cover the same time. Leave "
            "it out for the latest."
        ),
    ),
]
DryRun = Annotated[
    bool,
    Field(
        description=(
            "Run only checks, and show the SQL and, if that is known, how large the "
            "result can be."
        )
    ),
]
QueryId = Annotated[Name, Field(description="Id of the verified query.")]
ParameterValues = Annotated[
    Sequence[ParameterValue],
    _items(_named("name"), 10),
    Field(max_length=10, description="A value for each parameter that the query has."),
]
AnswerTime = Annotated[
    TimeRange,
    Field(
        description="The time that the answer covers.", json_schema_extra=_no_default
    ),
]
OwnLimit = Annotated[
    int,
    Field(
        ge=0,
        le=10_000,
        description="Most rows to return. 0 stands for the query's own limit.",
    ),
]


class SavedTime(_Part):
    """The part of the time that a verified query fixes."""

    grain: Split = "total"
    zone: str = ""


class SavedRequest(_Part):
    """The request of a verified query, without its dataset and range."""

    metrics: MetricIds
    dimensions: DimensionIds = ()
    filters: Filters = ()
    time: SavedTime = Field(default_factory=SavedTime)
    order_by: OrderKeys = ()
    having: Havings = ()
    limit: RowLimit = 0
    exactness: Exactness = "default"


class FindRequest(_Part):
    """A search for the metrics that a question is about."""

    query: Question = ""
    dataset: OneDataset = ""


class DescribeRequest(_Part):
    """A request for all that is known about one dataset."""

    dataset: DatasetId


class LookupRequest(_Part):
    """A request to check or to find the values of a dimension."""

    dataset: DatasetId
    dimension: DimensionId
    values: CheckedValues = ()
    search: Search = ""
    time: CountedTime = ANY_RANGE
    limit: ValueLimit = 20


class QueryRequest(_Part):
    """A request for numbers from one dataset."""

    dataset: DatasetId
    metrics: MetricIds
    dimensions: DimensionIds = ()
    filters: Filters = ()
    time: Time = ANY_TIME
    order_by: OrderKeys = ()
    having: Havings = ()
    limit: RowLimit = 0
    exactness: Exactness = "default"
    as_of: AsOf = ""
    dry_run: DryRun = False


class VerifiedRequest(_Part):
    """A request for the answer of a verified query."""

    dataset: DatasetId
    id: QueryId
    parameters: ParameterValues = ()
    time: AnswerTime = ANY_RANGE
    limit: OwnLimit = 0
    as_of: AsOf = ""
    dry_run: DryRun = False


# The tools, and what each of them is asked.
TOOLS: Mapping[str, type[_Part]] = {
    "find_metrics": FindRequest,
    "describe_dataset": DescribeRequest,
    "lookup_values": LookupRequest,
    "query_metrics": QueryRequest,
    "run_verified_query": VerifiedRequest,
}
# How many mistakes in a request are listed.
_MOST_MISFITS = 10


def misfits(error: ValidationError, request: type[BaseModel]) -> list[str]:
    """Say in one line for each field what is wrong with a request.

    If there are many, the last line says how many more there are.
    """
    found: dict[str, str] = {}
    for detail in error.errors(include_url=False, include_input=False):
        steps = detail["loc"]
        kind, place = detail["type"], place_of(steps)
        said = detail["msg"].removeprefix("Value error, ")
        if kind in {"extra_forbidden", "unexpected_keyword_argument"}:
            known = ", ".join(_fields(request, steps[:-1]))
            said = f"there is no such field here, only {known}"
        elif kind in {"missing", "missing_argument"}:
            said = "is required"
        elif kind == "literal_error":
            said = f"use {detail['ctx']['expected']}"
        elif kind == "model_type":
            said = f"write an object with {', '.join(_fields(request, steps))}"
        found.setdefault(place, said)
    lines = [f"{place}: {said}" if place else said for place, said in found.items()]
    if len(lines) > _MOST_MISFITS:
        more = len(lines) - _MOST_MISFITS
        lines = [*lines[:_MOST_MISFITS], f"Further mistakes: {more}"]
    return lines


def place_of(steps: Sequence[int | str]) -> str:
    """Write where something is in a request, such as filters[0].values[2]."""
    text = ""
    for step in steps:
        if isinstance(step, int):
            text += f"[{step}]"
        else:
            text += f".{step}" if text else step
    return text


def _fields(model: Any, steps: Sequence[int | str]) -> list[str]:
    """List the fields of the model that some steps lead to."""
    for step in steps:
        if isinstance(step, str) and step in model.model_fields:
            model = model.model_fields[step].annotation
            while get_origin(model) in {Annotated, list, Sequence}:
                model = get_args(model)[0]
    return list(getattr(model, "model_fields", {}))
