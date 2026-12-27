"""Read model files, and check what the format alone can't: how the parts fit."""

from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
import json
from pathlib import Path
import re
from typing import Any, get_args, get_origin

from pydantic import PrivateAttr, ValidationError
import yaml

from . import expressions
from .conditions import RANGES
from .governance import conflicts, misuses, sql_misuses
from .model import Dimension, Metric, Model, Scalar, VerifiedQuery
from .request import Op
from .templates import DEFAULT_FILTERS, LIMIT, RESERVED, TIME_RANGE, Template, prepare
from .terms import MISSING, closest, fold, words
from .timeline import load_zone, longest

TIME_BUCKET = "time_bucket"
_SUFFIXES = {".yaml", ".yml", ".json"}
_MAX_FILES = 200
_MAX_BYTES = 1024 * 1024
_MAX_PROBLEMS = 50
# How many other metrics one metric can be built on.
_MAX_STEPS = 100
_ESTIMATES = {"distinct_count_hll", "percentile_tdigest"}
_FORMAT = get_args(Model.model_fields["format"].annotation)[0]
_MIGRATION = "docs/semantic-layer.md#models-in-the-proposal-syntax"
_JSON_TEXT = re.compile(r'"(?:[^"\\]|\\.)*"')
# What the YAML reader says about a text that needs quotes, such as one with a colon.
_UNQUOTED = re.compile("mapping values are not allowed|found character '[%@`]'")
_WORDING = {
    "bool_type": "write true or false",
    "date_from_datetime_inexact": "write a date without a time, such as 2026-12-18",
    "dict_type": "write keys and values here",
    "list_type": "write a list, such as [first, second]",
    "missing": "is required",
    "model_type": "write keys and values here",
    "string_type": "write a text",
}


class ModelError(ValueError):
    """The problems of model files, one per line."""

    def __init__(self, problems: Sequence[str]) -> None:
        """Keep the problems and join them into one message."""
        self.problems = list(problems)
        shown = self.problems[:_MAX_PROBLEMS]
        if len(self.problems) > len(shown):
            shown.append(f"... and {len(self.problems) - len(shown)} more")
        super().__init__("\n".join(shown))


@dataclass(frozen=True, slots=True)
class Loaded:
    """The models by the name of their file, and the problems of the other files."""

    models: Mapping[str, Model]
    problems: Mapping[str, Sequence[str]]

    @property
    def lines(self) -> list[str]:
        """Write each problem after the name of its file."""
        return [
            f"{name}: {problem}"
            for name, found in self.problems.items()
            for problem in found
        ]


class StaleModel(Model):
    """A model whose table changed since its lock was written.

    ``stale`` are the parts that depend on what changed, written as ``kind[id]``. It can
    be empty, for a model that only shares its table with one that has such parts. SQL
    that a caller wrote is closed for all of them. A copy of the model keeps this, so a
    narrower view of it can't lose it.
    """

    _stale: frozenset[str] = PrivateAttr(default=frozenset())

    @property
    def stale(self) -> frozenset[str]:
        """The parts that can't be used until the owner has checked them."""
        return self._stale

    @classmethod
    def of(cls, model: Model, stale: Iterable[str]) -> "StaleModel":
        """Copy a model with its stale parts. It keeps its fingerprint."""
        fields = {name: getattr(model, name) for name in Model.model_fields}
        found = cls.model_construct(model.model_fields_set, **fields)
        found._stale = frozenset(stale)
        return found


def load_models(path: Path) -> Loaded:
    """Read one file, or every model file directly in a folder.

    A file with a problem doesn't keep the others from being used. An approved model
    and a draft may have the same id.
    """
    try:
        files = [path] if path.is_file() else _files(path)
    except OSError as error:
        raise ModelError([f"{path}: can't be read: {error}"]) from None
    problems: dict[str, Sequence[str]] = {}
    models: dict[str, Model] = {}
    seen: dict[tuple[str, str], str] = {}
    for file in files:
        try:
            model = _read(file)
        except ModelError as error:
            problems[file.name] = error.problems
            continue
        first = seen.setdefault((model.id, model.status), file.name)
        if first != file.name:
            problems[file.name] = [f"id: {model.id} is also the id in {first}"]
        else:
            models[file.name] = model
    for name, found in _differing_tags(models).items():
        problems[name] = found
        del models[name]
    return Loaded(models, problems)


def _differing_tags(models: Mapping[str, Model]) -> dict[str, list[str]]:
    """Find approved models that open what another one of the same table protects."""
    approved = {
        name: model for name, model in models.items() if model.status == "approved"
    }
    found: dict[str, list[str]] = {}
    for name, model in approved.items():
        for other, second in approved.items():
            if columns := conflicts(model, second):
                found.setdefault(name, []).append(
                    f"columns: {', '.join(columns[:5])} needs the same tag as in "
                    f"{other}, which has the same table"
                )
    return found


def templates(model: Model) -> dict[str, Template]:
    """Check and prepare the SQL of a model's verified queries."""
    return {
        query.id: _template(model, query)
        for query in model.verified_queries
        if query.sql is not None
    }


def _files(folder: Path) -> list[Path]:
    if not folder.is_dir():
        raise ModelError([f"{folder}: there is no such file or folder"])
    files = sorted(
        file
        for file in folder.iterdir()
        if file.suffix.lower() in _SUFFIXES
        and not file.name.startswith(".")
        and (file.is_file() or not file.exists())  # A link can lead nowhere.
    )
    if not files:
        raise ModelError([f"{folder}: there is no .yaml, .yml or .json file"])
    if len(files) > _MAX_FILES:
        raise ModelError([f"{folder}: there are more than {_MAX_FILES} model files"])
    return files


def _read(file: Path) -> Model:
    try:
        if file.stat().st_size > _MAX_BYTES:
            raise ModelError([f"the file is larger than {_MAX_BYTES} bytes"])
        text = file.read_text(encoding="utf-8-sig")
        content = _parsed(text, is_json=file.suffix.lower() == ".json")
        if problems := _proposal(content):
            raise ModelError(problems)
        model = Model.model_validate(content)
    except ValidationError as error:
        raise ModelError(
            [_problem(detail, content) for detail in error.errors()]
        ) from None
    except yaml.YAMLError as error:
        raise ModelError([_yaml_problem(error, text)]) from None
    except RecursionError:
        raise ModelError(["the content is nested too deeply"]) from None
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise ModelError([f"can't be read: {error}"]) from None
    except ModelError:
        raise
    except ValueError as error:
        raise ModelError([str(error)]) from None
    if problems := list(_misfits(model)):
        raise ModelError(problems)
    return model


def _parsed(text: str, is_json: bool) -> Any:
    if not is_json:
        return _parsed_yaml(text)
    repeats: list[str] = []
    odd: list[str] = []

    def noted(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        repeats.extend(_repeated(key for key, _ in pairs))
        return dict(pairs)

    content = json.loads(text, object_pairs_hook=noted, parse_constant=odd.append)
    if repeats:
        # The other reader refuses this too, and it knows the line.
        _parsed_yaml(text.replace("\t", " "))
        raise ValueError(f"{repeats[0]} is written twice")
    if odd:
        rest = _JSON_TEXT.sub(lambda match: " " * len(match[0]), text)
        line = text.count("\n", 0, rest.index(odd[0])) + 1
        raise ValueError(f"line {line}: {odd[0]} is not a number of this format")
    return content


def _parsed_yaml(text: str) -> Any:
    loader = _YamlLoader(text)
    try:
        return loader.get_single_data()
    finally:
        loader.dispose()


class _YamlLoader(yaml.SafeLoader):
    """YAML without its surprises.

    Only true and false are booleans, so that the country NO stays text. A date and a
    number with a leading zero stay text too. Keys are text, and unique.
    """

    def compose_node(self, parent: Any, index: Any) -> Any:
        event = self.peek_event()
        refused = ""
        if isinstance(event, yaml.AliasEvent):
            refused = "aliases (*name) are not supported"
        elif getattr(event, "tag", None):
            refused = "tags (!name) are not supported"
        if refused:
            raise yaml.constructor.ConstructorError(
                None, None, refused, event.start_mark
            )
        return super().compose_node(parent, index)

    def construct_mapping(self, node: Any, deep: bool = False) -> dict[Any, Any]:
        content: dict[Any, Any] = {}
        for key, value in node.value:
            if not isinstance(key, yaml.ScalarNode):
                raise yaml.constructor.ConstructorError(
                    None, None, "a key has to be text", key.start_mark
                )
            if key.value in content:
                raise yaml.constructor.ConstructorError(
                    None, None, f"{key.value} is written twice", key.start_mark
                )
            content[key.value] = self.construct_object(value, deep=deep)
        return content


_YamlLoader.yaml_implicit_resolvers = {}
for _tag, _pattern, _starts in (
    ("bool", r"^(?:true|false)$", "tf"),
    ("null", r"^(?:null|~|)$", ["n", "~", ""]),
    ("int", r"^-?(?:0|[1-9][0-9]*)$", "-0123456789"),
    (
        "float",
        r"^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+(?:[eE][-+]?[0-9]+)?|[eE][-+]?[0-9]+)$",
        "-0123456789",
    ),
):
    _YamlLoader.add_implicit_resolver(
        f"tag:yaml.org,2002:{_tag}", re.compile(_pattern), list(_starts)
    )


def _proposal(content: object) -> list[str]:
    """Say how to move a model in the syntax of the proposal, if the file has it.

    Nothing of it is read: a model for one tenant without its tenant would answer for
    the rows of every tenant.
    """
    if not isinstance(content, dict) or "psm" not in content:
        return []
    dataset = content.get("dataset")
    dataset = dataset if isinstance(dataset, dict) else {}
    time = dataset.get("time")
    time = time if isinstance(time, dict) else {}
    found = [
        "psm: this is the syntax of the proposal, which the server doesn't read. Write "
        f"format: {_FORMAT} instead, and move the rest as {_MIGRATION} says. "
        "examples/semantic_models/airline_stats.yaml is a model in this format"
    ]
    # A tenant of null is a model for all tenants, with nothing to lose by a move.
    if dataset.get("tenant") is not None:
        found.append(
            "dataset.tenant: a model for one tenant isn't supported. Without this key "
            "it would answer for the rows of every tenant, so it can't be moved"
        )
    if "lock" in dataset:
        found.append(
            "dataset.lock: remove this key, generate a lock with semantic sync "
            "and pass it to the server with --semantic-lock"
        )
    if "week_start" in time:
        found.append(
            "dataset.time.week_start: weeks always start on Monday in this format, so "
            "leave it out only if it says Monday"
        )
    if "profile" in time:
        found.append(
            "dataset.time.profile: the format has no profiles; say the same with zone, "
            "completeness_lag, batch_grain or complete_through"
        )
    return found


def _yaml_problem(error: yaml.YAMLError, text: str) -> str:
    if isinstance(error, yaml.MarkedYAMLError) and error.problem_mark:
        mark, said = error.problem_mark, str(error.problem)
        if _UNQUOTED.match(said):
            said += "; if this is a text, put it in quotes"
        return f"line {mark.line + 1}, column {mark.column + 1}: {said}"
    if isinstance(error, yaml.reader.ReaderError):
        line = text.count("\n", 0, error.position) + 1
        return f"line {line}: it has a control character"
    return "is not YAML"


def _problem(detail: Any, content: object) -> str:
    """Write one error of the format, with ids instead of positions where possible."""
    where, value = "", content
    for step in detail["loc"]:
        if isinstance(step, int) and isinstance(value, list) and step < len(value):
            value = value[step]
            name = (
                value.get("id") or value.get("name")
                if isinstance(value, dict)
                else None
            )
            where += f"[{name if isinstance(name, str) else step + 1}]"
        elif step != "[key]":  # This stands for a wrong key, which is named already.
            value = value.get(step) if isinstance(value, dict) else None
            where += f".{step}" if where else str(step)
    message = _advice(detail)
    return f"{where}: {message}" if where else message


def _advice(detail: Any) -> str:
    """Say what to write instead, or at least what is wrong."""
    kind = detail["type"]
    if kind == "extra_forbidden":
        return f"is not a key of this format{_known_keys(detail['loc'])}"
    if kind == "string_type" and isinstance(detail["input"], int | float):
        return "put it in quotes"
    return _WORDING.get(kind, detail["msg"].removeprefix("Value error, "))


def _known_keys(steps: Sequence[int | str]) -> str:
    """Name the key that an unknown one looks like, or else all that there are."""
    *way, unknown = steps
    part: Any = Model
    is_key = False
    for step in way:
        if is_key:
            is_key = False
        elif isinstance(step, str):
            part = part.model_fields[step].annotation
            if get_origin(part) is dict:
                # The next step is a key that the owner chose, such as a column.
                is_key, part = True, get_args(part)[1]
            # A list of parts, or a part that can be left out, names the part first.
            while kinds := get_args(part):
                part = kinds[0]
    keys = list(part.model_fields)
    near = closest(str(unknown), keys, 1)
    return f", but {near[0]} is" if near else f". Here it has {', '.join(keys)}"


def _misfits(model: Model) -> Iterator[str]:
    """List the names that are used twice, unknown or contradictory."""
    dataset = model.dataset
    named = {
        "dimensions": [item.id for item in model.dimensions],
        "measures": [item.id for item in model.measures],
        "metrics": [item.id for item in model.metrics],
        "verified_queries": [item.id for item in model.verified_queries],
        "rules": [item.id for item in model.rules],
        "dataset.default_filters": [item.id for item in dataset.default_filters],
    }
    for place, ids in named.items():
        for name in _repeated(ids):
            yield f"{place}: the id {name} is used twice"
    for name in sorted({*named["dimensions"]} & {*named["metrics"]}):
        yield f"metrics[{name}]: a dimension has the same id"
    for place in ("dimensions", "metrics"):
        if TIME_BUCKET in named[place]:
            yield f"{place}[{TIME_BUCKET}]: this id is reserved for the time buckets"

    for item in dataset.default_filters:
        yield from _filter(
            model,
            item.dimension,
            item.op,
            item.values,
            f"dataset.default_filters[{item.id}]",
        )
    if dataset.time:
        for grain in _repeated(bucket.grain for bucket in dataset.time.bucket_columns):
            yield f"dataset.time.bucket_columns: {grain} is there twice"
        usual = dataset.time.default_range
        if usual and longest(usual.last, usual.unit) > model.policy.max_time_range:
            yield "dataset.time.default_range: it can be longer than max_time_range"
    for dimension in model.dimensions:
        yield from _values(dimension)
    for measure in model.measures:
        for condition in measure.filters:
            yield from _filter(
                model,
                condition.dimension,
                condition.op,
                condition.values,
                f"measures[{measure.id}].filters",
            )
    yield from _metrics(model)
    yield from misuses(model)
    for rule in model.rules:
        for name in rule.applies_to:
            if name not in model.metric and name not in model.dimension:
                place = f"rules[{rule.id}].applies_to"
                yield f"{place}: there is no metric or dimension {name}"
    for query in model.verified_queries:
        for problem in _query(model, query):
            yield f"verified_queries[{query.id}]{problem}"


def _repeated(names: Iterable[str]) -> list[str]:
    return [name for name, count in Counter(names).items() if count > 1]


def _filter(
    model: Model, name: str, op: Op, values: Sequence[Scalar], place: str
) -> Iterator[str]:
    """Check the names in a filter: its dimension, and values of a closed list."""
    dimension = model.dimension.get(name)
    if dimension is None:
        yield f"{place}: there is no dimension {name}"
    elif op in RANGES:
        if len(values) > 1:
            yield f"{place}: {op} takes one value"
    elif dimension.values is not None:
        known = _forms(dimension.values)
        names = {fold(alias) for alias in dimension.value_aliases} | {MISSING}
        if dimension.null_label:
            names.add(fold(dimension.null_label))
        for value in values:
            said = _written(value)
            if known.isdisjoint(_forms([value])) and fold(said) not in names:
                yield f"{place}: {name} has no value {said} in its list of values"


def _written(value: Scalar) -> str:
    return str(value).lower() if isinstance(value, bool) else str(value)


def _forms(values: Iterable[Scalar]) -> set[object]:
    """Write values in every form in which two of them can be the same.

    So 1 is the same as 1.0 and as the text 1, but not as true.
    """
    forms: set[object] = set()
    for value in values:
        forms.add(_written(value))
        if not isinstance(value, bool | str):
            forms.add(value)
    return forms


def _values(dimension: Dimension) -> Iterator[str]:
    place = f"dimensions[{dimension.id}]"
    known = dimension.values
    names = [fold(alias) for alias in dimension.value_aliases]
    for alias in _repeated(names):
        yield f"{place}.value_aliases: {alias} is there twice; give it a list of values"
    if MISSING in names:
        yield f"{place}.value_aliases: {MISSING} stands for the rows without a value"
    label = dimension.null_label
    if label and fold(label) in names:
        yield f"{place}.null_label: {label} is also an alias"
    if known is None:
        return
    for text in _repeated(_written(value) for value in known):
        yield f"{place}.values: {text} is there twice"
    if label and fold(label) in {fold(_written(value)) for value in known}:
        yield f"{place}.null_label: {label} is also a value"
    forms = _forms(known)
    spelled: dict[str, list[Scalar]] = {}
    for value in known:
        spelled.setdefault(fold(_written(value)), []).append(value)
    for alias, targets in dimension.value_aliases.items():
        where = f"{place}.value_aliases[{alias}]"
        for target in targets:
            if forms.isdisjoint(_forms([target])):
                yield f"{where}: {_written(target)} is not one of values"
        meant = _forms(targets)
        if any(meant.isdisjoint(_forms([it])) for it in spelled.get(fold(alias), ())):
            yield f"{where}: this is also one of values"


def _metrics(model: Model) -> Iterator[str]:
    defaults: dict[str, str] = {}
    for metric in model.metrics:
        place = f"metrics[{metric.id}]"
        for key in ("measure", "numerator", "denominator", "exact_measure"):
            name = getattr(metric, key)
            if name is not None and name not in model.measure:
                yield f"{place}.{key}: there is no measure {name}"
        yield from (
            f"{place}.exact_measure: {problem}" for problem in _exact(model, metric)
        )
        yield from (
            f"{place}.expression: {problem}"
            for problem in _expression(model, metric.id)
        )
        rejected = {words(term) for term in metric.anti_synonyms}
        for term in [metric.id, *metric.synonyms, *metric.default_for]:
            if words(term) in rejected:
                yield f"{place}.anti_synonyms: {term} is also a name of this metric"
        for term in metric.default_for:
            other = defaults.setdefault(fold(term), metric.id)
            if other != metric.id:
                yield f"{place}.default_for: {term} already means {other} by default"


def _exact(model: Model, metric: Metric) -> Iterator[str]:
    """Check that the exact variant of a metric is exact, and is the same metric."""
    exact = model.measure.get(metric.exact_measure or "")
    usual = model.measure.get(metric.measure or "")
    if exact is None or usual is None:
        return
    if exact.aggregation in _ESTIMATES:
        yield f"{exact.id} is an estimate, too"
    elif usual.aggregation not in {"distinct_count_hll", "distinct_count"}:
        yield f"{usual.aggregation} has no exact variant"
    elif exact.aggregation != "distinct_count":
        yield f"{exact.id} has to use distinct_count to count the same as {usual.id}"
    elif (exact.column, exact.filters) != (usual.column, usual.filters):
        yield f"{exact.id} has another column or other filters than {usual.id}"
    # Where both measures can be bound, distinct counts skip missing values by default.
    elif (exact.missing == "keep") != (usual.missing == "keep"):
        yield f"{exact.id} has to handle missing values the same way as {usual.id}"


def _expression(model: Model, start: str) -> Iterator[str]:
    """Check an expression with everything that it leads to."""
    text = model.metric[start].expression
    if text is None:
        return
    try:
        used = list(expressions.names(expressions.parse(text)))
    except ValueError as error:
        yield str(error)
        return
    if not used:
        yield "it uses no measure or metric"
    for name in dict.fromkeys(used):
        if name in model.measure and name in model.metric:
            yield f"{name} is both a measure and a metric; rename one of them"
        elif name not in model.measure and name not in model.metric:
            yield f"there is no measure or metric {name}"
    seen: set[str] = set()
    waiting = [name for name in used if name in model.metric]
    while waiting:
        name = waiting.pop()
        if name == start:
            yield "it leads back to itself"
            return
        if name in seen:
            continue
        seen.add(name)
        if len(seen) > _MAX_STEPS:
            yield f"it builds on more than {_MAX_STEPS} other metrics"
            return
        text = model.metric[name].expression
        if text is None:
            continue
        try:
            waiting.extend(
                part
                for part in expressions.names(expressions.parse(text))
                if part in model.metric
            )
        except ValueError:
            return  # The other metric reports this.


def _query(model: Model, query: VerifiedQuery) -> Iterator[str]:
    for name in _repeated(parameter.name for parameter in query.parameters):
        yield f".parameters: {name} is there twice"
    for parameter in query.parameters:
        place = f".parameters[{parameter.name}]"
        if parameter.name in RESERVED:
            yield f"{place}: this name is reserved"
        dimension = model.dimension.get(parameter.dimension or "")
        if parameter.dimension and dimension is None:
            yield f"{place}: there is no dimension {parameter.dimension}"
        elif dimension and dimension.hidden:
            yield f"{place}: the dimension {dimension.id} is hidden"
        least, most = parameter.limits
        if least > most:
            yield f"{place}: minimum is larger than maximum"
    if query.sql is not None:
        try:
            template = _template(model, query)
        except ValueError as error:
            yield f".sql: {error}"
            return
        yield from (f".sql: {problem}" for problem in sql_misuses(model, template))
        for column in query.columns:
            if column.name not in template.columns:
                yield f".columns: the SQL has no output column {column.name}"
        for name in _repeated(column.name for column in query.columns):
            yield f".columns: {name} is there twice"
    if query.request is not None:
        yield from (f".request: {problem}" for problem in _request(model, query))
    if query.verified is None and model.status == "approved":
        yield ".verified: an approved model says who checked each query, and when"


def _request(model: Model, query: VerifiedQuery) -> Iterator[str]:
    request = query.request
    if request is None:
        return
    for name in request.metrics:
        if name not in model.metric:
            yield f"there is no metric {name}"
    for item in request.having:
        if item.metric not in request.metrics:
            yield f"having: {item.metric} is not one of the metrics asked for"
    for name in request.dimensions:
        if name not in model.dimension:
            yield f"there is no dimension {name}"
        elif model.dimension[name].hidden:
            yield f"the dimension {name} is hidden"
    for condition in request.filters:
        yield from _filter(
            model, condition.dimension, condition.op, condition.values, "filters"
        )
    keys = {*request.metrics, *request.dimensions}
    if request.time.grain != "total":
        keys.add(TIME_BUCKET)
    for key in request.order_by:
        if key.name not in keys:
            yield f"order_by: {key.name} is not a metric or dimension of the request"
    if request.time.grain != "total" and model.dataset.time is None:
        yield "time.grain: the dataset has no time column"
    if request.limit > model.policy.max_rows:
        yield f"limit: it is above policy.max_rows, {model.policy.max_rows}"
    if request.time.zone:
        try:
            load_zone(request.time.zone)
        except ValueError as error:
            yield f"time.zone: {error}"


def _template(model: Model, query: VerifiedQuery) -> Template:
    needed = [LIMIT]
    if model.dataset.time:
        needed.append(TIME_RANGE)
    if model.dataset.default_filters:
        needed.append(DEFAULT_FILTERS)
    names = [parameter.name for parameter in query.parameters]
    return prepare(query.sql or "", model.dataset.table, names, needed)
