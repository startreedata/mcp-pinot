"""Compare what a person calls something with the names in a model."""

from collections.abc import Collection, Iterable, Sequence
import difflib
import heapq
from itertools import groupby
import re
from typing import Self
import unicodedata

# Chinese, Japanese and Korean don't put spaces between words, or not between a word and
# what belongs to it. So each of these characters counts as a word.
_PACKED = (
    "\u3041-\u3096\u309d-\u309f\u30a1-\u30fa\u30fc-\u30ff\u3400-\u4dbf"
    "\u4e00-\u9fff\uac00-\ud7af\uf900-\ufaff"
    "\U00020000-\U0003134f"
)
_WORD = re.compile(rf"[{_PACKED}]|[^\W_{_PACKED}]+")
_IS_PACKED = re.compile(f"[{_PACKED}]")
# What a word with an apostrophe stands for. The "n't" of "weren't" is a word, and the
# end of "today's" or "we've" isn't one.
_SHORT_FORMS = [
    (re.compile(form, re.IGNORECASE), meant)
    for form, meant in (
        (r"\bcan['\u2019]t\b", "can not"),
        (r"\bwon['\u2019]t\b", "will not"),
        (r"n['\u2019]t\b", " not"),
        (r"(?<=\w)['\u2019](s|ve|re|ll|m|d)\b", ""),
    )
]

# Words that say how to look at a metric rather than which one, and filler.
_FILLER_TEXT = """
a about across after against all also an and any are as at average be because been
before best between biggest break breakdown broken by calculate can chart compare
compared could count data did do does down during each every fewest find first for from
get give got greatest had happen happened has have highest how i in into is it its know
largest last latest least less let list longest lowest made make many me more most much
my near need number occur occurred of on only or our out over past per please rank
recent same see shortest show since smallest so some split sum table tell than that the
their them then there these they this those through time to top total trend until up us
use value values versus vs want was we went were what when where which while who with
within worst would you
"""
_CAUSES_TEXT = "cause caused explain reason why"
_FUTURE_TEXT = """
forecast forecasted forecasting predict predicted prediction projection tomorrow will
"""
_NUMBERS_TEXT = "one two three four five six seven eight nine ten twelve"
_UNITS_TEXT = "day hour minute month quarter week year"
_TIMES_TEXT = f"{_UNITS_TEXT} daily hourly monthly today weekly yesterday"


# What a request calls the rows without a value.
MISSING = "null"
# How many characters are compared exactly, which is slow. For a text of 100 characters,
# these are the 200 best choices.
_COMPARED = 20_000


def fold(text: str) -> str:
    """Bring text to the form in which two spellings of a value are the same."""
    return " ".join(unicodedata.normalize("NFKC", text).casefold().split())


# Abbreviations, and plurals that look like other words with an -s at the end.
_SHORT = {
    "ads": "ad",
    "amt": "amount",
    "avg": "average",
    "ids": "id",
    "mean": "average",
    "menus": "menu",
    "pct": "percent",
    "qty": "quantity",
}


class Word(str):
    """A word in the form in which two names are compared.

    It is equal to the same word in another case, and to its plural. The form isn't
    always a word, so ``said`` is how it was written. ``is_code`` says that its two or
    three capital letters stand out, as in US, IT and ME, which aren't us, it and me.
    """

    said: str
    is_code: bool

    def __new__(cls, said: str, is_code: bool) -> Self:
        """Take a word as it is written."""
        word = super().__new__(cls, _plain(fold(said)))
        word.said = said
        word.is_code = is_code
        return word


def words(text: str) -> tuple[Word, ...]:
    """Split a name into comparable words: no case, punctuation or plural."""
    text = unicodedata.normalize("NFKC", text)
    is_upper = text.isupper()
    for form, meant in _SHORT_FORMS:
        text = form.sub(meant, text)
    found = _WORD.findall(text)
    # Among longer words that are all in capitals, a short one doesn't stand out.
    is_loud = is_upper and any(len(said) > 3 for said in found if said.isupper())
    return tuple(
        Word(said, is_code=not is_loud and len(said) in {2, 3} and said.isupper())
        for said in found
    )


def _plain(word: str) -> str:
    """Bring a word and its plural to the same form."""
    if word in _SHORT:
        return _SHORT[word]
    # A longer word, such as a status or a basis, is no plural. SKUs and KPIs are.
    is_one = word.endswith("ss") or (len(word) > 4 and word.endswith(("us", "is")))
    if len(word) > 3 and not is_one:
        word = word.removesuffix("s")
    if word.endswith("ie"):
        return word[:-2] + "y"
    if len(word) > 3 and word.endswith(("che", "she", "sse", "use", "xe")):
        return word[:-1]
    return word


_CAUSES = frozenset(words(_CAUSES_TEXT))
_FUTURE = frozenset(words(_FUTURE_TEXT))
_NUMBERS = frozenset(words(_NUMBERS_TEXT))
_UNITS = frozenset(words(_UNITS_TEXT))
_TIMES = frozenset(words(_TIMES_TEXT))
_FILLER = _NUMBERS | _TIMES | set(words(_FILLER_TEXT))
_JOINED = frozenset(words("a an and or to"))
_AMOUNT = _NUMBERS | _UNITS | _JOINED
# Units for a range of time rather than for how long something takes.
_DATES = _UNITS - {"hour", "minute"}
# What stands before a time that says nothing, and before a number that is a limit.
_ANY_TIME = frozenset(words("across all by many over same that this through"))
_LIMITS = frozenset(words("between least most only over than"))
_EXACT = {"at least", "at most", "less than", "more than"}


def is_filler(word: Word) -> bool:
    """Tell whether a word names no metric, dimension or value."""
    return not word.is_code and (word in _FILLER or word.isdecimal())


def telling(question: Sequence[Word]) -> set[int]:
    """Find the words that change a question, although they are filler in others.

    Being on time isn't the same as over time, a first order is no first week, and more
    than 60 minutes late isn't just late.
    """
    places = range(len(question))
    found = {index for index in places if _is_special(question, index)}
    for is_amount, group in groupby(places, lambda index: _in_amount(question[index])):
        amount = [*group]
        if is_amount and _is_limit(question, amount[0], amount[-1] + 1):
            found |= {index for index in amount if question[index] not in _JOINED}
    return found


def _is_special(question: Sequence[Word], index: int) -> bool:
    """Tell whether a time, or a first or last one, is meant as such."""
    word = question[index]
    before, after = question[index - 1 : index], question[index + 1 : index + 3]
    if word == "time":
        # Neither "by time of day" nor "flights that time out" is about any time, but
        # "over time out of Rome" is.
        is_verb = "out" in after[:1] and ("that" in before or "of" not in after)
        return _ANY_TIME.isdisjoint(before) or "of" in after[:1] or is_verb
    if word not in {"first", "last"}:
        return False
    # At the end, it can be the order of the answer, as in "highest first".
    near, *rest = after or before or [word]
    if near == "one":
        # "The last one week" is a time, and "the first one" isn't.
        return _UNITS.isdisjoint(rest)
    return near == "time" or not is_filler(near)


def _in_amount(word: Word) -> bool:
    """Tell whether a word can be a part of an amount, such as "two to three days"."""
    return word.isdecimal() or word in _AMOUNT


def _is_limit(question: Sequence[Word], start: int, end: int) -> bool:
    """Tell whether an amount limits something, as in "over 2 hours" and "3 or more".

    Other amounts are a time, or say how much to show.
    """
    amount = question[start:end]
    before, after = question[max(start - 2, 0) : start], question[end : end + 1]
    is_range = "over" in before[-1:] and not _DATES.isdisjoint(amount)
    if is_range or amount[0] in _UNITS:
        return False
    if any(map(is_year, amount)):
        # "More flights than 2013" is about a time, and "more than 2000 flights" isn't.
        return " ".join(before) in _EXACT
    is_open = amount[-1] == "or" and not {"less", "more"}.isdisjoint(after)
    return is_open or not _LIMITS.isdisjoint(before[-1:])


def is_time(word: Word) -> bool:
    """Tell whether a word is about time, such as week, daily or yesterday."""
    return word in _TIMES


def is_year(word: Word) -> bool:
    """Tell whether a word is a number that can be a year."""
    return word.isdecimal() and len(word) == 4 and 1800 <= int(word) < 2100


def about_time(question: Sequence[Word]) -> set[int]:
    """Find the words about time, also the one in "over time" and "that time"."""
    before = ("", *question)
    return {
        index
        for index, word in enumerate(question)
        if is_time(word)
        or is_year(word)
        or (word == "time" and before[index] in {"over", "that"})
    }


def has_cause(text: Iterable[Word]) -> bool:
    """Tell whether a question or a description is about a cause."""
    return not _CAUSES.isdisjoint(text)


def beyond_the_data(question: Sequence[Word], known: Collection[int]) -> list[Word]:
    """List the words that ask for a forecast or a cause, and aren't names."""
    after = dict(enumerate(question[1:]))
    asked = [
        word
        for index, word in enumerate(question)
        if index not in known
        and (
            word in _CAUSES | _FUTURE or (word == "next" and after.get(index) in _UNITS)
        )
    ]
    return list(dict.fromkeys(asked))


def as_written(question: Sequence[Word], places: Iterable[int]) -> list[str]:
    """List some words of a question the way they were written."""
    said: list[str] = []
    last = -1
    for place in sorted(places):
        word = question[place].said
        is_packed = _IS_PACKED.match(word)
        if said and is_packed and place == last + 1 and _IS_PACKED.match(said[-1][-1]):
            said[-1] += word
        else:
            said.append(word)
        last = place
    return said


def closest(text: str, choices: Iterable[str], limit: int = 5) -> list[str]:
    """List the choices that look like a text, the best first."""
    wanted = fold(text)
    # With autojunk, the frequent characters of a long text wouldn't count.
    matcher = difflib.SequenceMatcher(None, "", wanted, autojunk=False)
    # One typing error in a short word still counts.
    least = 0.6 if len(wanted) <= 5 else 0.7
    scored: list[tuple[float, str]] = []
    near: list[tuple[float, str, str]] = []
    for choice in choices:
        known = fold(choice)
        matcher.set_seq1(known)
        if min(len(wanted), len(known)) > 2 and (
            known.startswith(wanted) or wanted.startswith(known)
        ):
            scored.append((-0.9, choice))
        # The two quick ones are upper bounds of the exact one.
        elif matcher.real_quick_ratio() >= least:
            bound = matcher.quick_ratio()
            if bound >= least:
                near.append((-bound, choice, known))
    for _, choice, known in heapq.nsmallest(_COMPARED // (len(wanted) or 1), near):
        matcher.set_seq1(known)
        ratio = matcher.ratio()
        if ratio >= least:
            scored.append((-ratio, choice))
    return [choice for _, choice in sorted(scored)[:limit]]
