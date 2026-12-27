"""Describe what a model has, and find the parts that a question is about."""

from collections.abc import (
    Callable,
    Collection,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from dataclasses import dataclass, field
from itertools import pairwise
import json
from typing import Any

from . import deadlines
from .answers import is_total
from .binding import Bound, BoundTime
from .expressions import names
from .loader import StaleModel
from .model import (
    Dimension,
    Measure,
    Metric,
    Model,
    ModelFilter,
    Policy,
    VerifiedQuery,
)
from .request import MOST_DIMENSIONS, MOST_METRICS
from .resolver import kind, listed, shown, terms_of
from .results import compact
from .terms import (
    Word,
    about_time,
    as_written,
    has_cause,
    is_filler,
    is_time,
    telling,
    words,
)
from .timeline import format_duration
from .windows import spoken, usual_range

# How many characters the lists of a dataset may take in an answer about it, and in one
# about several.
_ROOM, _BRIEF_ROOM = 12_000, 6_000
# The same for values and for what can't be used.
_VALUE_ROOM, _BRIEF_VALUES, _LOST_ROOM = 2_000, 400, 3_000
# How many metrics or dimensions are named for one word.
_NAMED = 5
# A question is about a verified query if it has this part of its words.
_ALIKE = 0.6
_SIGNS = {
    "eq": "=",
    "ne": "<>",
    "in": "in",
    "not_in": "not in",
    "gt": ">",
    "gte": ">=",
    "lt": "<",
    "lte": "<=",
}
# What stands before a number of users, before users to split by, and before some of
# them to look at.
_COUNTED = frozenset(words("count many number total"))
_SPLIT = frozenset(words("across by each every per top which who"))
_ONLY = frozenset(words("for from in of on with"))
_EACH = frozenset(words("across by each every per"))
_COMPARED = frozenset(words("compare compared versus vs"))
# What asks for a total, and for one end of some numbers, by aggregation.
_ASKS = {
    "sum": frozenset(words("sum total")),
    "max": frozenset(words("best biggest greatest highest largest longest worst")),
    "min": frozenset(words("best lowest shortest smallest worst")),
}
_ENDS = _ASKS["max"] | _ASKS["min"]
_MEAN = frozenset(words("average"))
_NUMBERS = _ASKS["sum"] | _ENDS | _MEAN


@dataclass(frozen=True, slots=True)
class Mention:
    """A name or a value of a model in a question, by position of its words."""

    start: int
    end: int
    part: str
    id: str
    value: str = ""

    @property
    def words(self) -> set[int]:
        """The positions of its words."""
        return set(range(self.start, self.end))


@dataclass(slots=True)
class Match:
    """What a question and a model have in common.

    ``several`` are the words that could mean more than one part of the model, and
    ``loose`` the words that each metric has in any of its names.
    ``is_open`` says that a word could be a metric as well as what to split by.
    ``asked`` are the words of each verified query that asks about the same, and
    ``about`` those in the names of the model and of its table.
    ``told`` are the words that each metric has only in its description, and ``parts``
    those that are only a part of a name of a dimension.
    ``filler`` are the words that change nothing, and ``times`` those of them that say
    which time a request has to cover.
    ``causes`` are the dimensions that say why, if the question asks for that.
    ``by`` are the words after a "by" that name a dimension, but not what is counted.
    """

    mentions: list[Mention] = field(default_factory=list)
    loose: dict[str, set[int]] = field(default_factory=dict)
    several: dict[str, list[str]] = field(default_factory=dict)
    is_open: bool = False
    asked: dict[str, set[int]] = field(default_factory=dict)
    about: set[int] = field(default_factory=set)
    told: dict[str, set[int]] = field(default_factory=dict)
    parts: dict[str, set[int]] = field(default_factory=dict)
    filler: set[int] = field(default_factory=set)
    times: set[int] = field(default_factory=set)
    causes: list[str] = field(default_factory=list)
    by: set[int] = field(default_factory=set)

    @property
    def names(self) -> set[int]:
        """The positions of the words that stand for something here."""
        return self.about.union(
            *(item.words for item in self.mentions),
            *self.loose.values(),
            *self.asked.values(),
        )

    @property
    def words(self) -> set[int]:
        """The positions of all words that matched anything."""
        return self.names.union(*self.told.values(), *self.parts.values())

    @property
    def placed(self) -> set[int]:
        """The positions of all words that matched anything or say which time."""
        return self.words | self.times

    @property
    def is_hit(self) -> bool:
        """Tell whether a question can be about the model.

        A part of a name of a dimension isn't enough, as many have an id or a type.
        """
        return bool(self.names.union(*self.told.values()))

    @property
    def score(self) -> tuple[int, int]:
        """How well the model fits: words in the best name or query, and in all."""
        named = [len(self.named(name)) for name in self.ids("metrics")]
        return max([*named, *map(len, self.asked.values()), 0]), len(self.placed)

    def ids(self, part: str) -> list[str]:
        """List the metrics or the dimensions that it names, or those of the values."""
        return list(dict.fromkeys(i.id for i in self.mentions if i.part == part))

    @property
    def splits(self) -> list[str]:
        """List the dimensions that are named without a value, so to split by them."""
        filtered = self.ids("values")
        return [name for name in self.ids("dimensions") if name not in filtered]

    def named(self, metric: str) -> set[int]:
        """The positions of the words that name a metric."""
        return set().union(
            *(
                item.words
                for item in self.mentions
                if (item.part, item.id) == ("metrics", metric)
            )
        )

    def at(self, metric: str) -> set[int]:
        """The positions of all words that a metric has in its names."""
        return self.named(metric) | self.loose.get(metric, set())

    def near(self, index: int) -> list[str]:
        """List the metrics that a word goes with: the next ones, or else the last.

        Without a whole name in the question, these are all that have a part of one.
        """
        named = [item for item in self.mentions if item.part == "metrics"]
        order = [item for item in named if item.start > index] or named[::-1]
        if not order:
            return [name for name, shared in self.loose.items() if shared]
        return [item.id for item in order if item.start == order[0].start]

    def rank(self, metric: Metric) -> tuple[int, int, int]:
        """Sort the metrics that match best to the front.

        A description often says in the words of the question what a name doesn't. But
        orders by customer aren't customers with an order.
        """
        named, at = self.named(metric.id), self.at(metric.id)
        found = at | self.told.get(metric.id, set())
        return -len(found - self.by | named), -len(at), -len(named)


def match(
    model: Model,
    question: Sequence[Word],
    bound: Bound | None = None,
    held: Collection[str] = (),
) -> Match:
    """Compare the words of a question with every name in a model.

    With the facts of the table, only what can be used counts. Without them, ``held``
    are the verified queries that can't be used.
    """
    usable = _usable(model, bound, held)
    metrics = [item for item in model.metrics if usable("metrics", item.id)]
    dimensions = [
        item
        for item in model.dimensions
        if not item.hidden and usable("dimensions", item.id)
    ]
    filler = {index for index, word in enumerate(question) if is_filler(word)}
    times = about_time(question)
    if not model.dataset.time:
        # A caller can't add the time to the request later.
        filler -= times
    every = dict.fromkeys(_mentions(metrics, dimensions, question, filler))
    # The number in "more than 60 minutes" is no value, but it can't be left out.
    filler -= telling(question)
    mentions = sorted(every, key=lambda item: item.start)
    # The longest name counts: an arrival delay is not any delay.
    outer = [
        item
        for item in mentions
        if not any(
            other.start <= item.start and item.end <= other.end
            for other in mentions
            if len(other.words) > len(item.words)
        )
    ]
    places: dict[tuple[int, int], list[Mention]] = {}
    for item in outer:
        places.setdefault((item.start, item.end), []).append(item)
    has_metric = any(
        {item.part for item in here} == {"metrics"} for here in places.values()
    )
    about = _shared(question, model.id, model.dataset.table) - filler
    found = Match(about=about, times=times & filler)
    for (start, end), here in places.items():
        said = tuple(question[start:end])
        part = _part(question[:start], {item.part for item in here}, has_metric)
        if not part:
            found.is_open = True
            found.mentions += here
            continue
        # In "by store, how many customers", only the stores are what to split by.
        before = question[:start]
        if part == "dimensions" and "by" in before and _COUNTED.isdisjoint(before[-2:]):
            found.by |= set(range(start, end))
        meant = {item.id: item for item in here if item.part == part}
        usual = [
            name
            for name in meant
            if part == "metrics" and said in map(words, model.metric[name].default_for)
        ]
        names_here = usual or list(meant)
        found.mentions += [meant[name] for name in names_here]
        if len(names_here) > 1:
            text = " ".join(as_written(question, range(start, end)))
            found.several[text] = names_here
    _note_words(found, metrics, question, set(range(len(question))) - filler)
    known = found.names | filler
    found.parts = {
        item.id: _shared(question, *terms_of(item)) - known for item in dimensions
    }
    for index, word in enumerate(question):
        # The longest delay isn't the average delay, so this word can't be left out.
        if word in _NUMBERS:
            related = _related(found, metrics, index)
            if _asks_for_another(model, question, found, related, index):
                filler.discard(index)
                _note_words(found, related, question, {index})
    found.filler = filler
    found.asked = _asked(
        (q for q in model.verified_queries if usable("verified_queries", q.id)),
        question,
        filler,
    )
    if has_cause(question):
        found.causes = [
            item.id
            for item in dimensions
            if has_cause(words(" ".join([*terms_of(item), item.description])))
        ]
    return found


def best_matches(matches: Mapping[str, Match]) -> list[str]:
    """List the models that match a question best, which are several in a tie."""
    best = max(matches.values(), key=lambda found: found.score)
    return [
        name
        for name, found in matches.items()
        if (found.score, found.placed) == (best.score, best.placed)
    ]


def _note_words(
    found: Match, metrics: Sequence[Metric], question: Sequence[Word], among: set[int]
) -> None:
    """Note which of some words are in the names of each metric or its description."""
    for metric in metrics:
        unlike = {
            index
            for term in metric.anti_synonyms
            for start, end in _places(question, term)
            for index in range(start, end)
        }
        loose = _shared(question, *terms_of(metric)) & among - unlike
        told = _shared(question, metric.description) & among - unlike - loose
        found.loose.setdefault(metric.id, set()).update(loose)
        found.told.setdefault(metric.id, set()).update(told)


def _asked(
    queries: Iterable[VerifiedQuery], question: Sequence[Word], filler: set[int]
) -> dict[str, set[int]]:
    """Find the verified queries that ask about the same, and the words in both."""
    asked = {}
    for query in queries:
        shared = _shared(question, query.question, query.id) - filler
        said = {question[at] for at in shared}
        asks = {w for w in words(query.question) if w in said or not is_filler(w)}
        if shared and len(said) >= _ALIKE * len(asks):
            asked[query.id] = shared
    return asked


def _related(found: Match, metrics: Sequence[Metric], index: int) -> list[Metric]:
    """List the metrics that share words with those that a word goes with.

    The total of the delays has nothing in common with the total of the flights.
    """
    about = set().union(*map(found.at, found.near(index)))
    return [item for item in metrics if found.at(item.id) & about]


def _asks_for_another(
    model: Model,
    question: Sequence[Word],
    found: Match,
    related: Sequence[Metric],
    index: int,
) -> bool:
    """Tell whether a word asks for another number than the metrics that it goes with.

    An average has no total. And the longest of something is a number of its own, unless
    the question splits by something, and asks which part of that comes first.
    """
    word = question[index]
    kinds = {_kind_of(model, model.metric[name]) for name in found.near(index)}
    if word in _MEAN:
        # A share is an average already, and a total isn't one.
        return kinds == {"sum"}
    if any(word in _ASKS.get(kind, ()) for kind in kinds):
        return False
    if word not in _ENDS or not kinds or not _has_parts(question, found):
        return True
    is_name = any(index in _shared(question, *terms_of(item)) for item in related)
    is_average = "avg" in kinds and "average" not in question
    # The longest delay of each airline isn't the average of each airline.
    return is_name or (is_average and _is_of_each(question, found))


def _is_of_each(question: Sequence[Word], found: Match) -> bool:
    """Tell whether a question asks for a number of each part, as in "by airline".

    What follows can also be a metric, as in "the worst airlines by delay".
    """
    starts = {item.start for item in found.mentions if item.part == "metrics"}
    return any(
        word in _EACH and after not in starts
        for after, word in enumerate(question, start=1)
    )


def _has_parts(question: Sequence[Word], found: Match) -> bool:
    """Tell whether a question splits by something: a dimension, or a unit of time."""
    by_time = any(
        is_time(word) and (before in _SPLIT | _ENDS or before == "what")
        for before, word in pairwise(question)
    )
    return bool(found.splits) or any(found.parts.values()) or by_time


def _kind_of(model: Model, metric: Metric) -> str:
    """Name the aggregation of a metric, with sum for all that is a total."""
    how = model.measure[metric.measure].aggregation if metric.measure else ""
    # Different users don't add up, but the number of them is their total.
    return "sum" if is_total(model, metric) or how.startswith("distinct") else how


def _usable(
    model: Model, bound: Bound | None, held: Collection[str] = ()
) -> Callable[[str, str], bool]:
    """Tell what can be used. Without the facts of the table, all but stale parts."""
    if bound:
        return bound.usable
    stale = model.stale if isinstance(model, StaleModel) else frozenset()
    stale |= {f"verified_queries[{name}]" for name in held}
    return lambda part, name: f"{part}[{name}]" not in stale


def _shared(question: Sequence[Word], *texts: str) -> set[int]:
    """Find the words of a question that some names or texts have, too."""
    known = {word for text in texts for word in words(text)}
    return {index for index, word in enumerate(question) if word in known}


def _part(before: Sequence[Word], could: Collection[str], has_metric: bool) -> str:
    """Tell what some words stand for, by the words before them.

    In "revenue by user", the last word is what to split by, and in "how many users", it
    is a metric. ``has_metric`` says that something else is a metric for certain.
    Returns nothing if it can't be told.
    """
    if "metrics" not in could:
        return "dimensions" if "dimensions" in could else "values"
    if len(could) == 1:
        return "metrics"
    near = set()
    for word in reversed(before):
        if not is_filler(word):
            break
        near.add(word)
    if near & _COUNTED:
        return "metrics"
    if "dimensions" in could and (near & _SPLIT or "by" in before):
        return "dimensions"
    if "values" in could and near & (_ONLY | _SPLIT):
        return "values"
    return "" if has_metric else "metrics"


def _mentions(
    metrics: Sequence[Metric],
    dimensions: Sequence[Dimension],
    question: Sequence[Word],
    filler: set[int],
) -> Iterator[Mention]:
    """Find every name in a question, also those inside of longer ones."""
    # Filler is no value, and neither is a time, such as the day in "sales per day".
    no_values = filler | {i for i, word in enumerate(question) if is_time(word)}
    for metric in metrics:
        others = [
            place for term in metric.anti_synonyms for place in _places(question, term)
        ]
        for term in terms_of(metric):
            for start, end in _places(question, term):
                if not any(first <= start and end <= last for first, last in others):
                    yield Mention(start, end, "metrics", metric.id)
    for dimension in dimensions:
        for term in terms_of(dimension):
            for place in _places(question, term):
                yield Mention(*place, "dimensions", dimension.id)
        for value in [*dimension.value_aliases, *map(str, dimension.values or ())]:
            for start, end in _places(question, value):
                # A short word is seldom a value, unless it is a code.
                is_long = len(value) > 2 or question[start].is_code
                if is_long and not no_values.issuperset(range(start, end)):
                    yield Mention(start, end, "values", dimension.id, value)


def _places(question: Sequence[Word], term: str) -> Iterator[tuple[int, int]]:
    """Find where a question has a term, word by word."""
    wanted = words(term)
    for start in range(len(question) - len(wanted) + 1 if wanted else 0):
        if tuple(question[start : start + len(wanted)]) == wanted:
            yield start, start + len(wanted)


def brief(
    model: Model,
    bound: Bound | None,
    found: Match,
    question: Sequence[Word],
    held: Collection[str] = (),
) -> dict[str, Any]:
    """Describe a dataset for a question, with the metrics that match first."""
    usable = _usable(model, bound, held)
    unknown = _others(question, found.words | found.filler) if found.is_hit else []
    mentioned = found.ids("dimensions")
    dimensions = sorted(model.dimensions, key=lambda item: item.id not in mentioned)
    queries = sorted(
        model.verified_queries,
        key=lambda i: -len(_shared(question, i.question, i.id) - found.filler),
    )
    return compact(
        {
            "id": model.id,
            "description": model.description,
            "not_matched": unknown,
            "partly_matched": _partly(question, found),
            **_part_of(
                "metrics",
                (
                    metric_entry(model, item) | _matches(item.id, found, question)
                    for item in sorted(model.metrics, key=found.rank)
                    if usable("metrics", item.id)
                ),
                _BRIEF_ROOM,
            ),
            **_part_of(
                "dimensions",
                (
                    _brief_dimension(model, bound, item)
                    for item in dimensions
                    if not item.hidden and usable("dimensions", item.id)
                ),
                _BRIEF_ROOM,
            ),
            **_part_of(
                "verified_queries",
                (
                    _query_brief(item)
                    for item in queries
                    if usable("verified_queries", item.id)
                ),
                _BRIEF_ROOM,
            ),
            **_part_of("unavailable", unavailable(bound) if bound else [], _LOST_ROOM),
        }
    )


def _part_of(name: str, entries: Iterable[Any], room: int) -> dict[str, Any]:
    """List the entries that fit under a name, and how many more there are."""
    kept, left = within(entries, room)
    return {name: kept, f"more_{name}": left or None}


def _brief_dimension(
    model: Model, bound: Bound | None, item: Dimension
) -> dict[str, Any]:
    values = _part_of("values", map(str, item.values or ()), _BRIEF_VALUES)
    only = {"only_for_filters": _is_only_for_filters(model, bound, item.id) or None}
    return compact({"id": item.id, "synonyms": item.synonyms, **values, **only})


def example(
    model: Model, bound: Bound | None, found: Match, question: Sequence[Word]
) -> dict[str, Any] | None:
    """Write a request for a question, if the model stands for every word of it."""
    metrics, dimensions = found.ids("metrics"), found.splits
    filters = {
        name: [i.value for i in found.mentions if (i.part, i.id) == ("values", name)]
        for name in found.ids("values")
    }
    if not _COMPARED.isdisjoint(question):
        # What is compared needs a row each.
        dimensions += [name for name, values in filters.items() if len(values) > 1]
    known = {index for item in found.mentions for index in item.words}
    known |= {index for name in metrics for index in found.loose.get(name, ())}
    parts = [("metrics", name) for name in metrics]
    parts += [("dimensions", name) for name in [*dimensions, *filters]]
    if (
        not metrics
        or found.is_open
        or found.several
        or _others(question, known | found.filler)
        or len(metrics) > MOST_METRICS
        or len(dimensions) > MOST_DIMENSIONS
        or not all(_usable(model, bound)(*part) for part in parts)
        or any(_is_only_for_filters(model, bound, name) for name in dimensions)
        or (bound and any(_holds_times(bound, name) for name in dimensions))
    ):
        return None
    time = model.dataset.time
    last = usual_range(time, model.policy).model_dump() if time else {}
    return compact(
        {
            "dataset": model.id,
            "metrics": metrics,
            "dimensions": dimensions,
            "filters": [
                {"dimension": name, "values": values}
                for name, values in filters.items()
            ],
            "time": {"range": last} if last else {},
        }
    )


def _is_only_for_filters(model: Model, bound: Bound | None, name: str) -> bool:
    """Match the grouping restrictions of query_metrics for this caller."""
    if bound is not None and deadlines.is_agent():
        chosen = bound.dimensions.get(name)
        if chosen is not None and not chosen.column.single_value:
            return True
    tag = model.tag(model.dimension[name].column)
    return tag is not None and tag.is_closed


def _holds_times(bound: Bound, name: str) -> bool:
    return bound.dimensions[name].column.type == "TIMESTAMP"


def _others(question: Sequence[Word], known: set[int]) -> list[str]:
    """List the words of a question that aren't known."""
    return as_written(question, set(range(len(question))) - known)


def _partly(question: Sequence[Word], found: Match) -> str:
    """Say which words are only in a description, or only a part of a name."""
    said: dict[str, list[int]] = {}
    for index in sorted(found.words - found.names):
        parts = [name for name, shared in found.parts.items() if index in shared]
        told = [name for name, shared in found.told.items() if index in shared]
        where = "part of a name of" if parts else "in the description of"
        said.setdefault(f"{where} {listed(parts or told, _NAMED)}", []).append(index)
    return " ".join(
        f"{shown(text)} is only {where}."
        for where, places in said.items()
        for text in dict.fromkeys(as_written(question, places))
    )


def _matches(name: str, found: Match, question: Sequence[Word]) -> dict[str, Any]:
    """List the words of a question that a metric has in its names and description."""
    told = found.told.get(name, set())
    return compact(
        {
            "matches": as_written(question, found.at(name)),
            "matches_in_description": as_written(question, told),
        }
    )


def _query_brief(query: VerifiedQuery) -> dict[str, Any]:
    names = [item.name for item in query.parameters]
    return compact({"id": query.id, "question": query.question, "parameters": names})


def unavailable(bound: Bound) -> list[dict[str, str]]:
    """List the parts of a model that don't fit its table, with the reason."""
    if bound.problem:
        return [{"id": bound.model.id, "reason": bound.problem}]
    found = []
    for name, reason in bound.problems.items():
        part, _, rest = name.partition("[")
        hidden = part == "dimensions" and bound.model.dimension[rest[:-1]].hidden
        if part in {"metrics", "dimensions", "verified_queries"} and not hidden:
            found.append({"id": rest[:-1], "reason": reason})
    return found


def within[E](entries: Iterable[E], room: int) -> tuple[list[E], int]:
    """Return the first entry and all others that fit, and how many are left out."""
    kept: list[E] = []
    left = 0
    for entry in entries:
        size = len(json.dumps(entry, ensure_ascii=False, default=str))
        if kept and size > room:
            left += 1
        else:
            kept.append(entry)
            room -= size
    return kept, left


def metric_entry(model: Model, metric: Metric) -> dict[str, Any]:
    """Describe a metric: what it means, and how it is computed."""
    return compact(
        {
            "id": metric.id,
            "unit": metric.unit,
            "description": metric.description,
            "formula": formula(model, metric),
            "synonyms": [*metric.synonyms, *metric.default_for],
            "not_the_same_as": metric.anti_synonyms,
        }
    )


def formula(model: Model, metric: Metric) -> str:
    """Write in words how a metric is computed."""
    if metric.measure:
        text = measure_text(model, model.measure[metric.measure])
    elif metric.expression:
        parts = [
            f"{name} is the {measure_text(model, model.measure[name])}"
            for name in dict.fromkeys(_names(metric))
            if name in model.measure
        ]
        text = ", where ".join(
            [metric.expression, " and ".join(parts)][: 1 + bool(parts)]
        )
    else:
        top, bottom = (model.measure[name] for name in _names(metric))
        first, second = measure_text(model, top), measure_text(model, bottom)
        text = f"{first}, divided by the {second}"
    return text if metric.scale == 1 else f"{text}, times {metric.scale:.15g}"


def _names(metric: Metric) -> Iterator[str]:
    return names(metric.tree)


def measure_text(model: Model, measure: Measure) -> str:
    """Write in words what a measure computes."""
    column = measure.column
    text = {
        "count": "number of rows",
        "sum": f"sum of {column}",
        "min": f"smallest {column}",
        "max": f"largest {column}",
        "avg": f"average {column}",
        "distinct_count": f"number of different {column}",
        "distinct_count_hll": f"estimated number of different {column}",
        "percentile_tdigest": (
            f"estimated percentile {measure.percentile or 0:g} of {column}"
        ),
    }[measure.aggregation]
    rules = _rules(model, measure.filters)
    return f"{text} where {rules}" if rules else text


def _rules(model: Model, filters: Sequence[ModelFilter]) -> str:
    """Write filters in words, without the names of hidden dimensions."""
    rules = [
        f"{item.dimension} {_SIGNS[item.op]} {', '.join(map(str, item.values))}"
        for item in filters
        if not model.dimension[item.dimension].hidden
    ]
    if len(rules) < len(filters):
        rules.append("a condition holds that isn't shown here")
    return " and ".join(rules)


def describe(bound: Bound, time: Mapping[str, Any] | None) -> dict[str, Any]:
    """Describe everything about a dataset that a caller can use."""
    model = bound.model
    metrics = (
        {**metric_entry(model, item), "adds_up": is_total(model, item)}
        for item in model.metrics
        if bound.usable("metrics", item.id)
    )
    dimensions = (
        _dimension(bound, item)
        for item in model.dimensions
        if not item.hidden and bound.usable("dimensions", item.id)
    )
    queries = (
        _query(item)
        for item in model.verified_queries
        if bound.usable("verified_queries", item.id)
    )
    return compact(
        {
            "id": model.id,
            "description": model.description,
            "table": model.dataset.table,
            "version": model.version,
            "owner": model.owner,
            "time": {**_time(bound.time, model.policy), **(time or {})}
            if bound.time
            else None,
            "always_applied": [item.text for item in model.dataset.default_filters],
            **_part_of("metrics", metrics, _ROOM),
            **_part_of("dimensions", dimensions, _ROOM),
            **_part_of("verified_queries", queries, _ROOM),
            "rules": [*_shown_rules(model)],
            "sql": "This table isn't open to SQL."
            if model.policy.read_query == "refuse" or isinstance(model, StaleModel)
            else "",
            "limits": {
                "max_rows": model.policy.max_rows,
                "max_groups": model.policy.max_groups,
            },
            **_part_of("unavailable", unavailable(bound), _LOST_ROOM),
        }
    )


def _shown_rules(model: Model) -> Iterator[dict[str, Any]]:
    """List the rules with what they apply to, as far as a caller sees that."""
    hidden = {item.id for item in model.dimensions if item.hidden}
    for rule in model.rules:
        about = [name for name in rule.applies_to if name not in hidden]
        if about or not rule.applies_to:
            yield compact({"text": rule.text, "applies_to": about})


def _time(time: BoundTime, policy: Policy) -> dict[str, Any]:
    longest = {
        grain: format_duration(policy.longest_range(grain)) for grain in time.grains
    }
    default = time.spec.default_range
    return compact(
        {
            "zone": time.spec.zone,
            "longest_range_by_grain": longest,
            "longest_range": format_duration(policy.max_time_range),
            "default_range": spoken(default) if default else "",
            "range": "" if time.spec.range_required else "optional",
        }
    )


def _dimension(bound: Bound, item: Dimension) -> dict[str, Any]:
    chosen = bound.dimensions[item.id]
    aliases, more = within(item.value_aliases.items(), _VALUE_ROOM)
    return compact(
        {
            "id": item.id,
            "description": item.description,
            "synonyms": item.synonyms,
            "holds": kind(chosen),
            "several_per_row": None if chosen.column.single_value else True,
            **_part_of("values", map(str, item.values or ()), _VALUE_ROOM),
            "other_names_for_values": {
                alias: [str(target) for target in targets] for alias, targets in aliases
            },
            "more_other_names": more or None,
            "null_label": item.null_label,
            "lookup": True if item.lookup else None,
            "only_for_filters": _is_only_for_filters(bound.model, bound, item.id)
            or None,
        }
    )


def _query(query: VerifiedQuery) -> dict[str, Any]:
    checked = query.verified
    return compact(
        {
            "id": query.id,
            "question": query.question,
            "description": query.description,
            "parameters": [
                compact(
                    {
                        "name": item.name,
                        "description": item.description,
                        "dimension": item.dimension,
                        "type": item.type,
                        "minimum": item.limits[0] if item.type else None,
                        "maximum": item.limits[1] if item.type else None,
                        "optional": None if item.required else True,
                    }
                )
                for item in query.parameters
            ],
            "verified": f"by {checked.by} on {checked.at}" if checked else "",
        }
    )
