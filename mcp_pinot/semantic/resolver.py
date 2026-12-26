"""Match the names and values that a caller wrote with those of a model.

Nothing is guessed. A name with one meaning is used, and the answer says so. A name with
several goes back as a question, unless the model says which one is meant by default. A
text that no row has goes back, too, because its numbers would be a clean zero. A number
can't be misspelt in the same way, so that zero is its answer.
"""

from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
import re
from typing import Any, Literal, NamedTuple, Protocol

from .binding import Bound, BoundDimension, cant_tell
from .conditions import RANGES, SIGNS, Condition, tells_missing
from .findings import Choice, Findings, Path
from .loader import TIME_BUCKET
from .model import Dimension, Metric
from .physical import NUMBERS, Column, Value, coerce, shown_value
from .request import LONGEST_TEXT, MOST_IN_FILTER, Filter, place_of
from .results import clean
from .terms import MISSING, closest, fold, words
from .timeline import format_instant, is_instant

_TIME_WORDS = {"time", "date", "day", "hour", "week", "month", "timestamp"}
_SIGNS = tuple("-+~!<>=")
_FEW = 12
# How many codes a result explains, and how many values of a filter it names.
_MOST_NAMES, _MOST_NAMED = 20, 5
_PLAIN = re.compile(r"[\w./:+-]{1,60}")


class Spellings(NamedTuple):
    """How some texts are stored, by their folded form.

    Without ``are_all``, a text that isn't here may still be stored.
    """

    found: Mapping[str, Sequence[str]]
    are_all: bool = True


class Values(Protocol):
    """Where the stored values of a dimension come from."""

    def spellings(self, dimension: BoundDimension, texts: Iterable[str]) -> Spellings:
        """Find out how texts are stored."""

    def stored(
        self, dimension: BoundDimension, values: Sequence[Value | None]
    ) -> Mapping[Value | None, bool]:
        """Find out whether some values are stored. What can't be told is left out."""

    def candidates(
        self, dimension: BoundDimension, texts: Sequence[str]
    ) -> Mapping[str, Sequence[str]]:
        """List stored values that look like some unknown texts.

        A text is left out if nothing was found, but not every value was compared.
        """

    def closest(
        self, texts: Iterable[str], choices: Collection[str], limit: int = 5
    ) -> Mapping[str, Sequence[str]]:
        """List the choices that look like some texts, as long as there is time.

        The texts that are left then are left out.
        """


def terms_of(item: Metric | Dimension) -> list[str]:
    """List every name of a metric or a dimension."""
    if isinstance(item, Metric):
        return [item.id, *item.synonyms, *item.default_for]
    return [item.id, *item.synonyms, item.column]


def with_name(text: str, items: Iterable[Metric | Dimension]) -> list[str]:
    """List the ids of the items that have a name, ignoring case and plural."""
    wanted, plain = words(text), fold(text)
    if plain.startswith(_SIGNS) or plain.endswith(_SIGNS):
        # Words leave out the sign, but !city means the opposite of city.
        return [item.id for item in items if plain in map(fold, terms_of(item))]
    return [
        item.id
        for item in items
        if wanted and any(words(term) == wanted for term in terms_of(item))
    ]


def metric(bound: Bound, text: str, path: Path, findings: Findings) -> Metric | None:
    """Find the metric that a caller names."""
    model = bound.model
    chosen = model.metric.get(text)
    if chosen is None:
        ids = with_name(text, model.metrics)
        # What can't be computed is no choice, unless there is nothing else.
        ids = [name for name in ids if bound.usable("metrics", name)] or ids
        if len(ids) > 1:
            usual = [
                item.id
                for item in model.metrics
                if any(words(term) == words(text) for term in item.default_for)
            ]
            if len(usual) != 1:
                findings.ask(
                    "AMBIGUOUS_METRIC",
                    path,
                    f"Which metric does {shown(text)} mean?",
                    [Choice(name, model.metric[name].description) for name in ids],
                )
                return None
            others = ", ".join(name for name in ids if name != usual[0])
            findings.assume(
                f"{shown(text)} was read as {usual[0]}, the default of this dataset. "
                f"It could also mean {others}."
            )
            ids = usual
        elif ids:
            findings.assume(f"{shown(text)} was read as {ids[0]}.")
        chosen = model.metric[ids[0]] if ids else None
    if chosen is None:
        hint = _as_list(text, model.metrics) or _nearest(bound, text)
        findings.refuse(
            "METRIC_NOT_MODELED",
            f"{model.id} has no metric {shown(text)}.{_unlike(bound, text)}{hint}",
        )
        return None
    if reason := bound.problems.get(f"metrics[{chosen.id}]"):
        findings.refuse("STALE_MODEL", f"{chosen.id} can't be computed: {reason}.")
        return None
    return chosen


def dimension(
    bound: Bound, text: str, path: Path, findings: Findings
) -> BoundDimension | None:
    """Find the dimension that a caller names."""
    visible = [item for item in bound.model.dimensions if not item.hidden]
    ids = [item.id for item in visible if item.id == text]
    if not ids:
        ids = with_name(text, visible)
        ids = [name for name in ids if bound.usable("dimensions", name)] or ids
        if len(ids) > 1:
            found = [bound.model.dimension[name] for name in ids]
            findings.ask(
                "AMBIGUOUS_DIMENSION",
                path,
                f"Which dimension does {shown(text)} mean?",
                [Choice(item.id, item.description) for item in found],
            )
            return None
        if ids:
            findings.assume(f"{shown(text)} was read as the dimension {ids[0]}.")
    if not ids:
        if path[0] == "dimensions" and (several := _as_list(text, visible)):
            hint = several
        elif text == TIME_BUCKET or _TIME_WORDS & set(words(text)):
            hint = " To split by time, set time.grain."
        elif usable := [
            item.id for item in visible if bound.usable("dimensions", item.id)
        ]:
            hint = f" It has {listed(usable)}."
        else:
            hint = ""
        findings.refuse(
            "DIMENSION_NOT_MODELED",
            f"{bound.model.id} has no dimension {shown(text)}.{hint}",
        )
        return None
    if reason := bound.problems.get(f"dimensions[{ids[0]}]"):
        findings.refuse("STALE_MODEL", f"{ids[0]} can't be used: {reason}.")
        return None
    chosen = bound.dimensions[ids[0]]
    if chosen.is_closed and path[0] == "dimensions":
        findings.refuse(
            "VALUE_EXPOSURE_DISABLED",
            f"{ids[0]} is only for filters, because its values aren't shown here.",
        )
        return None
    return chosen


def condition(
    chosen: BoundDimension,
    item: Filter,
    path: Path,
    values: Values,
    findings: Findings,
) -> Condition | None:
    """Read a filter, and check that its values exist."""
    if item.op in RANGES:
        found = _range(chosen, item, path, findings)
    else:
        found = _membership(chosen, item, path, values, findings)
    if found is not None and found.takes_missing:
        mind_missing(chosen, findings)
    return found


def written(chosen: BoundDimension, found: Condition, item: Filter) -> Filter:
    """Write a condition as the filter that is read as the same one again."""
    values = [_text(chosen, value) for value in found.values]
    if MISSING in values:
        # Only another name can stand for this text, so keep what the caller wrote.
        return item
    if found.missing:
        values.append(MISSING)
    if not 0 < len(values) <= MOST_IN_FILTER or max(map(len, values)) > LONGEST_TEXT:
        return item
    return item.model_copy(update={"dimension": chosen.spec.id, "values": values})


def _text(chosen: BoundDimension, value: Value) -> str:
    if isinstance(value, str):
        return value
    if chosen.column.type == "TIMESTAMP" and isinstance(value, int):
        return format_instant(value, chosen.zone)
    return f"{value:f}" if isinstance(value, Decimal) else shown_value(value)


def texts_of(chosen: BoundDimension, found: Condition) -> list[str]:
    """Write the values of a condition, with null for the rows without one."""
    missing = [MISSING] if found.missing else []
    return [*(_text(chosen, value) for value in found.values), *missing]


def in_words(chosen: BoundDimension, found: Condition) -> str:
    """Say which rows a condition keeps, with the values as they are stored."""
    if chosen.spec.hidden:
        return "a condition holds that isn't shown here"
    name, texts = chosen.spec.id, [_text(chosen, value) for value in found.values]
    if found.op in RANGES:
        return f"{name} {SIGNS[found.op]} {texts[0]}"
    keeps = found.op in {"eq", "in"}
    said = [f"{'is' if keeps else 'is not'} {either(texts)}"] if texts else []
    if found.missing:
        said.append("has no value" if keeps else "has a value")
    return f"{name} {(' or ' if keeps else ' and ').join(said)}"


def either(values: Sequence[str]) -> str:
    """Write the values that something can have, or how many there are."""
    if len(values) > _MOST_NAMED:
        return f"one of {len(values)} values"
    texts = [_bare(text) for text in values]
    return " or ".join(filter(None, [", ".join(texts[:-1]), texts[-1]]))


def _bare(text: str) -> str:
    """Write a value without quotes, unless it could be misread then."""
    return text if _PLAIN.fullmatch(text) else shown(text)


def names_of(chosen: BoundDimension) -> dict[str, str]:
    """Find the name of each value that is only a code, if the model has one."""
    found: dict[str, str] = {}
    for name in chosen.spec.value_aliases:
        value, *others = (_text(chosen, item) for item in chosen.aliases[fold(name)])
        if not others and _is_code(value, name):
            found.setdefault(value, name)
    return found


def _is_code(value: str, name: str) -> bool:
    """Tell whether a value says less than its name, as DL and 404 do.

    A word such as web speaks for itself, GERMANY is no code for DE, and USA doesn't
    explain US.
    """
    if value.upper() == value.lower():
        return fold(value) != fold(name)
    is_short = value.isupper() or len(value) < 3
    is_name = len(name) > 3 or not name.isupper()
    return is_short and is_name and len(value) < len(name)


def say_names(
    columns: Sequence[tuple[str, BoundDimension, Iterable[Any]]], findings: Findings
) -> None:
    """Say what the codes in some columns of a result stand for."""
    known: dict[str, list[str]] = {}
    for title, chosen, values in columns:
        names = names_of(chosen)
        texts = [_text(chosen, value) for value in values if value is not None]
        codes = [f"{_bare(text)} is {names[text]}" for text in texts if text in names]
        if codes:
            known[title] = list(dict.fromkeys(codes))
    if known:
        count = sum(map(len, known.values()))
        most = _MOST_NAMES if count <= _MOST_NAMES else _MOST_NAMES // len(known)
        said = [f"{title}: {listed(codes, most)}." for title, codes in known.items()]
        findings.notice(" ".join(said))


def mind_missing(chosen: BoundDimension, findings: Findings) -> None:
    """Say that rows without a value count as if the default were their value."""
    column = chosen.column
    default = shown_value(column.default)
    counted = f"count as {default}" if column.default is not None else "may count, too"
    findings.notice(
        f"{chosen.spec.id} stores a missing value as {default}, so rows without a "
        f"value {counted}."
    )


def label(
    chosen: BoundDimension, values: Iterable[Any], findings: Findings
) -> str | None:
    """Return what stands for a missing value in a result with some stored ones."""
    text = chosen.spec.null_label
    if text and any(
        isinstance(value, str) and fold(value) == fold(text) for value in values
    ):
        findings.notice(
            f"{chosen.spec.id} also has a value that is written like the label for a "
            "missing one, so rows without a value show null."
        )
        return None
    return text


def mind_default(
    chosen: BoundDimension, values: Iterable[Any], findings: Findings
) -> None:
    """Say if one of some groups can also hold the rows without a value."""
    default = chosen.column.default
    # As text, because Pinot returns a BIG_DECIMAL as text.
    if not chosen.column.marks_missing and str(default) in map(str, values):
        findings.notice(
            f"{chosen.spec.id} stores a missing value as {shown_value(default)}, so "
            "that row may also hold rows without a value."
        )


def _range(
    chosen: BoundDimension, item: Filter, path: Path, findings: Findings
) -> Condition | None:
    column, place = chosen.column, place_of(path)
    if chosen.is_closed:
        # With ever smaller ranges, a caller could find a value out.
        findings.refuse(
            "VALUE_EXPOSURE_DISABLED",
            f"{place}: the values of {chosen.spec.id} aren't shown here, so it takes "
            "no range. Use in or not_in with whole values.",
        )
        return None
    if column.type not in {*NUMBERS, "TIMESTAMP"}:
        findings.refuse(
            "PARAMETER_INVALID",
            f"{place}: {item.op} needs a number or a time, and {chosen.spec.id} holds "
            f"{kind(chosen)}. Use in or not_in.",
        )
        return None
    if len(item.values) != 1:
        findings.refuse("PARAMETER_INVALID", f"{place}: {item.op} takes one value.")
        return None
    try:
        value = coerce(item.values[0], column.type, chosen.zone)
    except ValueError as error:
        findings.refuse("PARAMETER_INVALID", f"{place}: {error}.")
        return None
    _say_time(chosen, item.values[0], value, findings)
    return Condition(column, item.op, (value,))


def _say_time(
    chosen: BoundDimension, text: str, value: Value, findings: Findings
) -> None:
    """Record which instant a time in a filter is, if its text leaves that open."""
    if chosen.column.type == "TIMESTAMP" and isinstance(value, int):
        said = _text(chosen, value)
        if said != text:
            findings.assume(f"{shown(text)} was read as {said}.")


@dataclass(frozen=True, slots=True)
class Reading:
    """What one text stands for: stored values, or the rows without a value.

    ``others`` are further spellings that are stored as values of their own.
    """

    how: Literal[
        "exact",
        "other case",
        "other name",
        "no value",
        "several",
        "unknown",
        "unchecked",
    ]
    values: tuple[Value, ...] = ()
    missing: bool = False
    others: tuple[str, ...] = ()
    shadows: bool = False

    def takes_missing(self, column: Column) -> bool:
        """Tell whether rows without a value count as if they had one of the values."""
        if self.missing and self.values:
            return True
        return Condition(column, "in", self.values).takes_missing


def read(chosen: BoundDimension, text: str, stored: Spellings) -> Reading:
    """Find out what a text stands for, given how texts are stored."""
    column = chosen.column
    # The text null is never a value, so it is no spelling of another one either.
    alike = [value for value in stored.found.get(fold(text), ()) if value != MISSING]
    if text == MISSING or (fold(text) == MISSING and not alike):
        if not tells_missing(column):
            raise ValueError(cant_tell(chosen))
        return Reading("no value", missing=True)
    meaning = chosen.named(text)
    # The stored default is no value, so a label for missing rows may look like it.
    real = {value for value in alike if value != column.default}
    if meaning is not None and (not real or real & set(meaning.values)):
        if meaning.missing:
            return Reading("no value", missing=True)
        return Reading("other name", meaning.values)
    if column.type != "STRING":
        return Reading("exact", (coerce(text, column.type, chosen.zone),))
    if not alike:
        if not stored.are_all:
            return Reading("unchecked", (text,))
        # The model knows a value that another name stands for, even if no row has it.
        is_known = any(text in targets for targets in chosen.aliases.values())
        return Reading("exact", (text,)) if is_known else Reading("unknown")
    if text not in alike and len(alike) > 1:
        return Reading("several", others=tuple(alike))
    found = text if text in alike else alike[0]
    return Reading(
        "exact" if found == text else "other case",
        (found,),
        missing=found == column.default and chosen.default_is_label,
        others=tuple(value for value in alike if value != found),
        shadows=meaning is not None,
    )


def spellings(
    chosen: BoundDimension, texts: Sequence[str], values: Values
) -> Spellings:
    """List how texts, and what they stand for, are written in the column."""
    found: dict[str, list[str]] = {}
    if chosen.column.type != "STRING":
        return Spellings(found)
    for value in map(str, chosen.values or ()):
        found.setdefault(fold(value), []).append(value)
    asked = [text for text in texts if text != MISSING]
    asked += [
        str(value)
        for text in texts
        if (meaning := chosen.named(text)) is not None
        for value in meaning.values
    ]
    # The list in the model saves a look at the table, but it can be out of date.
    asked = [
        text for text in dict.fromkeys(asked) if text not in found.get(fold(text), ())
    ]
    if not asked:
        return Spellings(found)
    stored = values.spellings(chosen, asked)
    for key, alike in stored.found.items():
        found[key] = list(dict.fromkeys([*found.get(key, ()), *alike]))
    return Spellings(found, stored.are_all)


def _membership(
    chosen: BoundDimension,
    item: Filter,
    path: Path,
    values: Values,
    findings: Findings,
) -> Condition | None:
    name, place = chosen.spec.id, place_of(path)
    stored = spellings(chosen, item.values, values)
    found: list[Value] = []
    unknown: list[tuple[int, str]] = []
    missing, failed = False, False
    for index, text in enumerate(item.values):
        try:
            reading = read(chosen, text, stored)
        except ValueError as error:
            findings.refuse("PARAMETER_INVALID", f"{place}: {error}.")
            failed = True
            continue
        found += reading.values
        missing = missing or reading.missing
        if reading.how == "unknown":
            unknown.append((index, text))
        elif reading.how == "several":
            findings.ask(
                "AMBIGUOUS_VALUE",
                (*path, "values", index),
                f"{name} has {len(reading.others)} values that differ from "
                f"{shown(text)} only in case. Which one is meant?",
                _choices(chosen, reading.others),
            )
            failed = True
        else:
            _say(chosen, text, reading, stored, findings, item.op in {"eq", "in"})
    unknown += _unlisted(chosen, item.values, found, stored, values, findings)
    if unknown:
        _ask_values(chosen, unknown, path, values, findings)
    if unknown or failed:
        return None
    return Condition(chosen.column, item.op, tuple(dict.fromkeys(found)), missing)


def _say(
    chosen: BoundDimension,
    text: str,
    reading: Reading,
    stored: Spellings,
    findings: Findings,
    is_wanted: bool,
) -> None:
    """Record how a text was read, unless it was taken as it is.

    ``is_wanted`` says that a filter keeps the rows with it.
    """
    name, targets = chosen.spec.id, [_text(chosen, value) for value in reading.values]
    if len(reading.values) == 1 and reading.how == "exact":
        _say_time(chosen, text, reading.values[0], findings)
    if reading.how == "no value":
        findings.assume(f"{shown(text)} stands for the rows without a value.")
    elif reading.how == "other name":
        findings.assume(f"{shown(text)} stands for {listed(targets)}.")
    elif reading.how == "other case":
        findings.assume(f"{shown(text)} was read as {shown(targets[0])}.")
    elif reading.how == "unchecked":
        findings.notice(
            f"{name} has too many values to check {shown(text)}. If there are no rows, "
            "it may be misspelt."
        )
    gone = [
        value for value in targets if value not in stored.found.get(fold(value), ())
    ]
    if gone and stored.are_all and chosen.column.type == "STRING":
        findings.notice(f"No row has {listed(gone)}.")
    if reading.missing and targets:
        mind_missing(chosen, findings)
    if reading.others:
        findings.notice(
            f"{name} has other spellings of {shown(text)}, such as "
            f"{shown(reading.others[0])}. Their rows are "
            f"{'not' if is_wanted else 'still'} included."
        )
    if reading.shadows:
        findings.notice(
            f"{shown(text)} is a stored value of {name}, so it was not read as another "
            "name in the model."
        )
    elif fold(text) == MISSING and targets and tells_missing(chosen.column):
        findings.notice(
            f"{name} has the text {shown(targets[0])} as a value, and {shown(text)} "
            "was read as that. For the rows without a value, write null."
        )


def _unlisted(
    chosen: BoundDimension,
    texts: Sequence[str],
    found: Sequence[Value],
    stored: Spellings,
    values: Values,
    findings: Findings,
) -> list[tuple[int, str]]:
    """Look up the numbers that the model doesn't list. Return those that are nowhere.

    Without a list, no rows is an answer, too. A text was looked up already.
    """
    known, column = chosen.values, chosen.column
    others = [value for value in dict.fromkeys(found) if value not in (known or found)]
    nowhere: list[Value] = []
    if column.type == "STRING":
        others = [
            text for text in others if text in stored.found.get(fold(str(text)), ())
        ]
    elif others:
        rows = values.stored(chosen, others)
        nowhere = [value for value in others if rows.get(value) is False]
        others = [value for value in others if rows.get(value)]
    if others:
        findings.notice(
            f"The model doesn't list {listed(_text(chosen, it) for it in others)} as a "
            f"value of {chosen.spec.id}, but there are rows with it."
        )
    return [
        (index, text)
        for index, text in enumerate(texts)
        if nowhere
        and chosen.named(text) is None
        and coerce(text, column.type, chosen.zone) in nowhere
    ]


def lists_values(chosen: BoundDimension) -> bool:
    """Tell whether callers may see values that they didn't name."""
    return chosen.spec.lookup or chosen.values is not None


def similar(
    chosen: BoundDimension, texts: Sequence[str], values: Values
) -> dict[str, list[str]]:
    """List values and other names that look like some unknown texts.

    A text is left out if nothing was found, but not every value was compared.
    """
    names = values.closest(texts, chosen.spec.value_aliases, 2)
    # A stored marker outside the calendar cannot be submitted as a time.
    known = [
        _text(chosen, value)
        for value in chosen.values or ()
        if chosen.column.type != "TIMESTAMP"
        or (isinstance(value, int) and is_instant(value))
    ]
    if known or not chosen.spec.lookup:
        stored = values.closest(texts, known)
    else:
        stored = values.candidates(chosen, texts)
    few = known if len(known) <= _FEW else []
    near = {text: [*(stored.get(text) or few), *names.get(text, ())] for text in texts}
    return {text: found for text, found in near.items() if found or text in stored}


def _ask_values(
    chosen: BoundDimension,
    unknown: Sequence[tuple[int, str]],
    path: Path,
    values: Values,
    findings: Findings,
) -> None:
    """Ask what unknown values mean, with candidates for the first few."""
    name, first = chosen.spec.id, unknown[:5]
    near = similar(chosen, [text for _, text in first], values)
    # The user may only know a name, and the caller the code for it.
    about = clean(chosen.spec.description.strip(), 200).rstrip(".")
    holds = f"Its description: {about}. " if about else ""
    for index, text in first:
        if near.get(text):
            question = "Is one of these meant?"
        elif text not in near and lists_values(chosen):
            question = (
                "Not all stored values were compared with it, so similar ones may "
                "exist. Ask the user for the spelling."
            )
        elif about:
            question = "Ask the user, unless this tells you how to write it."
        elif lists_values(chosen):
            question = "Nothing stored looks like it. Ask the user."
        else:
            question = "Its values aren't listed here. Ask the user for the spelling."
        findings.ask(
            "VALUE_NOT_FOUND",
            (*path, "values", index),
            f"{name} has no value {shown(text)}. {holds}{question}",
            _choices(chosen, near.get(text, ())),
        )
    if rest := unknown[5:]:
        findings.ask(
            "VALUE_NOT_FOUND",
            (*path, "values"),
            f"{name} doesn't have {len(rest)} more of the values either: "
            f"{listed(shown(text) for _, text in rest)}.",
        )


def _choices(chosen: BoundDimension, values: Iterable[str]) -> list[Choice]:
    """Offer some values, each with its name if it is only a code."""
    names = names_of(chosen)
    return [Choice(value, names.get(value, "")) for value in dict.fromkeys(values)]


def _as_list(text: str, items: Sequence[Metric | Dimension]) -> str:
    """Say how to write several names that came as one text, if they did."""
    parts = [part.strip() for part in text.split(",") if part.strip()]
    if sum(bool(with_name(part, items)) for part in parts) < 2:
        return ""
    return f" Send a list with one name in each item: [{', '.join(map(shown, parts))}]."


def _unlike(bound: Bound, text: str) -> str:
    wanted = words(text)
    names = [
        item.id
        for item in bound.model.metrics
        if any(words(term) == wanted for term in item.anti_synonyms)
    ]
    return f" It is not the same as {listed(names)}." if names else ""


def _nearest(bound: Bound, text: str) -> str:
    """Name the metrics whose names look like a text or share a word with it."""
    wanted = set(words(text))
    usable = [item for item in bound.model.metrics if bound.usable("metrics", item.id)]
    shared = [
        item.id
        for item in usable
        if any(wanted & set(words(term)) for term in terms_of(item))
    ]
    names = {term: item.id for item in usable for term in terms_of(item)}
    alike = [names[term] for term in closest(text, names)]
    if ids := list(dict.fromkeys([*alike, *shared]))[:3]:
        return f" The nearest are {listed(ids)}. Ask the user before using one."
    return f" It has {listed(item.id for item in usable)}." if usable else ""


def kind(chosen: BoundDimension) -> str:
    """Say in a word what the values of a dimension are."""
    column = chosen.column
    if column.type in NUMBERS:
        return "numbers"
    return {"BOOLEAN": "true or false", "TIMESTAMP": "times"}.get(column.type, "text")


def listed(names: Iterable[str], limit: int = _FEW) -> str:
    """Write a list for a message, cut to a number of entries."""
    items = list(names)
    text = ", ".join(items[:limit])
    return f"{text} and {len(items) - limit} more" if len(items) > limit else text


def shown(text: str) -> str:
    """Quote a caller's own text for a message, on one line and not too long."""
    flat = re.sub(r"\s", " ", text)
    return repr(flat if len(flat) <= 60 else flat[:59] + "…")
