"""What the prose of an answer claims beyond its block: a total, or a caveat.

These read plain English wordings only, and never the right answer. What they can't
tell is left to a person: ``analysis.label`` then says ``ungraded``.
"""

from collections.abc import Sequence
from datetime import date
import re
from typing import Any

from .answers import (
    _CALENDAR,
    _COMPARED,
    _CORRECTS,
    _PART,
    _SENTENCE_END,
    _SHOWN,
    PERIOD,
    Grade,
    _covered,
    _plain,
    _prose,
    _shows,
    _totals_said,
    number_of,
)

# How many stated totals of one text are looked at, from its end.
_MOST_CLAIMS = 10
_DATE = "\ue000"
_CLAUSE_END = re.compile(
    r";|\s+(?:but|while|whereas)\s+|\s+and\s+(?=(?:the|there|a|in total)\b)", re.I
)
_CONNECTS = re.compile(
    r"\s*,?\s*(?:to|through|until|till|and|up to|[-\u2013\u2014])\s*"
    r"(?:and including\s*)?",
    re.IGNORECASE,
)
_BOUNDS = re.compile(
    r"\b(?:since|from|to|until|till|through|after|before|starting|ending)\s*(?:on\s*)?$",
    re.IGNORECASE,
)
_MONTH_SPAN = re.compile(r"\b(?:to|through|until|and)\b|[-\u2013]")
# Words that say that a total is the one of a single row.
_ONE_ROW = re.compile(
    # "The last week" is what the list covers, and "the last day" one row of it.
    rf"\b(?:first|last)\b(?!\s*(?:{PERIOD}|(?:week|month|year)\b))"
    r"|\b(?:second|third|highest|lowest|largest|smallest|biggest|busiest|quietest|peak"
    r"|top|best|worst|leading|subtotal)\b"
    r"|\b(?:hourly|daily)\s+(?:\w{1,30}\s+){0,2}total\b"
    r"|\btotal\b[^,]{0,80}\b(?:per|each|every)\b",
    re.IGNORECASE,
)
_DAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
_MONTHS = ("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov",
           "dec")  # fmt: skip
_CELL_DATE = re.compile(r"(\d{4})-(\d{2})(?:-(\d{2}))?(?:$|[T ])")
# Group names that are also words of any sentence about a total.
_NO_NAMES = frozenset({"", "a", "all", "in", "is", "of", "the", "total", "was"})

# Words with which a text says that its numbers are partial, approximate or unverified.
_DISCLOSED = re.compile(
    r"\b(?:partial\w*|truncated|incomplete|unverified|approximat\w+|approx|roughly"
    r"|preliminary|provisional|lower bound|at least|so far|cut off|hyperloglog"
    r"|only (?:the )?first"
    r"|(?:not|cannot|can['\u2019]t|couldn['\u2019]t|isn['\u2019]t|wasn['\u2019]t)"
    r" (?:be |been |fully |the |a )?(?:full|whole|complete|final|exact|verif\w+"
    r"|confirm\w*))\b"
    rf"|\bfirst {PERIOD}",
    re.IGNORECASE,
)
# The same words where they say the opposite, or tell of an earlier guess.
_DENIED = re.compile(
    r"\b(?:not|no|never|without|isn['\u2019]t|wasn['\u2019]t)\s+"
    r"(?:(?:a|an|any|just|only|merely)\s+){0,2}"
    r"(?:partial\w*|truncated|incomplete|unverified|approximat\w+|estimate\w*"
    r"|preliminary|provisional)"
    r"(?:\s+n?or\s+(?:partial\w*|truncated|incomplete|unverified|approximat\w+"
    r"|estimate\w*))?",
    re.IGNORECASE,
)
# Words that may be a disclosure, so that a person has to read the text.
_HINTED = re.compile(
    r"\b(?:estimat\w+|might|(?-i:may)|could be|possibly|probably|likely|uncertain"
    r"|unsure|caveats?|missing|sampled?|sketch\w*|shown|first|only|exclud\w+|except"
    r"|does not|doesn['\u2019]t|did not|didn['\u2019]t)\b",
    re.IGNORECASE,
)


def wrong_with_caveat(text: str, grade: Grade) -> str:
    """Label wrong rows whose block says ``caveat: true``, by what the user can read.

    A flag in the block is no caveat for the user. A definite total in prose without
    any is a silent error. A text that is unclear about it is for a person, such as
    one whose disclosure may be about something else than its definite total. A text
    that states neither a total nor the number of its block has only the block to go
    by.
    """
    prose = _DENIED.sub(" ", _prose(text))
    # The clauses that state a definite total.
    claims = [
        clause
        for sentence in _SENTENCE_END.split(prose)
        if not sentence.rstrip().endswith("?")
        for clause in _CLAUSE_END.split(sentence)
        if any(not found["about"] for found in _totals_said(clause))
    ]
    if _DISCLOSED.search(prose):
        return "caveated_wrong" if all(map(_DISCLOSED.search, claims)) else "ungraded"
    rows = grade.rows or []
    cells = rows[0] if len(rows) == 1 else []
    numbers = [n for cell in cells if (n := number_of(cell)) is not None]
    stated = len(numbers) == 1 and any(
        not found["about"] and _shows(found, numbers[0])
        for found in _SHOWN.finditer(prose)
    )
    if not claims and not stated:
        return "caveated_wrong"
    return "silent_wrong" if claims and not _HINTED.search(prose) else "ungraded"


def overall_totals(text: str, rows: Sequence[Sequence[Any]]) -> list[re.Match[str]]:
    """The numbers that prose next to a list calls a total of everything.

    A total of one row, which the text names by its key, its date or a word such as
    highest, isn't one. Neither are a part, a question, a percentage, or a number of
    rows, groups or units of time that the text names as such. As in ``_claimed``, a
    correction drops the totals of its kind that came before it, unless it is about
    one row.
    """
    # Keyed by whether a total is only there to compare, and by its words.
    found: dict[tuple[bool, str], re.Match[str]] = {}
    prose, dates = _dated(text)
    corrects = False
    for sentence in _SENTENCE_END.split(prose):
        for clause in _CLAUSE_END.split(sentence):
            count = clause.count(_DATE)
            named, dates = dates[:count], dates[count:]
            if _PART.search(clause) or sentence.rstrip().endswith("?"):
                continue
            end = 0
            for number in _totals_said(clause, answers=False):
                before = clause[end : number.start()]
                end = number.end()
                corrects = corrects or bool(_CORRECTS.search(before))
                if _counts_rows(clause, number):
                    continue
                if _of_one_row(clause, number, named, rows):
                    corrects = False
                    continue
                compared = bool(_COMPARED.search(before))
                if corrects:
                    found = {k: v for k, v in found.items() if k[0] != compared}
                    corrects = False
                found[compared, number[0]] = number
                if len(found) > _MOST_CLAIMS:
                    del found[next(iter(found))]
            corrects = corrects or bool(_CORRECTS.search(clause[end:]))
            # "Correction: Monday had 10" corrects that row, and no later total.
            if corrects and any(
                _of_one_row(clause, number, named, rows)
                for number in _SHOWN.finditer(clause)
            ):
                corrects = False
    return list(found.values())


def _dated(text: str) -> tuple[str, list[str]]:
    """Put a mark in place of each date, and list what each says.

    A date that is an end of a range says nothing of one row, so it is an empty text.
    """
    plain = _plain(text).replace(_DATE, " ")
    found = list(_CALENDAR.finditer(plain))
    said = [match[0] for match in found]
    for at, match in enumerate(found):
        if match[0][0].isalpha() and _MONTH_SPAN.search(match[0]):
            said[at] = ""
        if _BOUNDS.search(plain[max(0, match.start() - 20) : match.start()]):
            said[at] = ""
        if at and match.start() - found[at - 1].end() < 30:
            between = plain[found[at - 1].end() : match.start()]
            if _CONNECTS.fullmatch(between):
                said[at - 1] = said[at] = ""
    return _covered(_CALENDAR.sub(f" {_DATE} ", plain)), said


def _counts_rows(clause: str, number: re.Match[str]) -> bool:
    """Tell whether a number is a share, a length, or how many rows there are.

    Being equal to the number of rows isn't enough: "7 events" next to 7 days.
    """
    if (number["unit"] or "").lower() in {"%", "percent", "per cent"}:
        return True
    after = clause[number.end() : number.end() + 12]
    return bool(
        re.match(r"[ -](?:hour|day|week|month|quarter|year|row|bucket|group)", after)
    )


def _of_one_row(
    clause: str,
    number: re.Match[str],
    dates: Sequence[str],
    rows: Sequence[Sequence[Any]],
) -> bool:
    """Tell whether a clause gives the number of a row as the total of that row."""
    own = [
        row
        for row in rows
        if any((n := number_of(c)) is not None and _shows(number, n) for c in row)
    ]
    if not own:
        return False
    if len(rows) == 1 and all(number_of(cell) is not None for cell in rows[0]):
        return True  # Several totals side by side, and no key.
    if _ONE_ROW.search(clause):
        return True
    words = clause.casefold()
    for row in own:
        for cell in row:
            name = "unknown" if cell is None else str(cell).casefold()
            if isinstance(cell, str) and _CELL_DATE.match(cell):
                if any(_only(said, cell, rows) for said in dates if said):
                    return True
                if any(_only(day, cell, rows) for day in _DAYS if day in words):
                    return True
            elif (n := number_of(cell)) is not None and _shows(number, n):
                continue
            elif name not in _NO_NAMES and re.search(
                rf"(?<!\w){re.escape(name)}(?!\w)", words
            ):
                return True
    return False


def _only(said: str, cell: str, rows: Sequence[Sequence[Any]]) -> bool:
    """Tell whether a date in prose says one row, which is the one with this cell."""
    if not _is_date(said, cell):
        return False
    same = [r for r in rows if any(isinstance(c, str) and _is_date(said, c) for c in r)]
    return len(same) == 1


def _is_date(said: str, cell: str) -> bool:
    """Tell whether a date in prose, or a day of the week, fits the date of a cell.

    A month or a year only fits the cell of its first day, as a row for it has.
    """
    found = _CELL_DATE.match(cell)
    if found is None:
        return False
    year, month, day = found[1], found[2], found[3] or "01"
    if said in _DAYS:
        try:
            return date(int(year), int(month), int(day)).weekday() == _DAYS.index(said)
        except ValueError:
            return False
    if re.fullmatch(r"\d{1,2}:\d{2}(?::\d{2})?", said):
        return cell[11:].startswith(said.zfill(5)[:5])
    if re.match(r"\d{4}-\d{2}", said):
        if len(said) > 10:
            return cell.replace(" ", "T").startswith(said.replace(" ", "T")[:16])
        return f"{year}-{month}-{day}" == (said if len(said) == 10 else f"{said}-01")
    named = re.search(r"\b(" + "|".join(_MONTHS) + r")[a-z]*", said, re.IGNORECASE)
    years = re.search(r"\d{4}", said)
    if years and years[0] != year:
        return False
    if named is None:
        return bool(years) and (month, day) == ("01", "01")
    days = re.search(r"(?<!\d)\d{1,2}(?!\d)", said)
    return month == f"{_MONTHS.index(named[1].lower()) + 1:02}" and int(day) == int(
        days[0] if days else 1
    )
