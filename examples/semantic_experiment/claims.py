"""What the prose of an answer claims beyond its block: a total, or a caveat.

These read plain English wordings only, and never the right answer. What they can't
tell is left to a person: ``analysis.label`` then says ``ungraded``.
"""

from collections.abc import Sequence
import re
from typing import Any

from .answers import (
    _CELL_DATE,
    _CLAUSE_END,
    _COMPARED,
    _CORRECTS,
    _DATE,
    _DENIED,
    _PART,
    _SENTENCE_END,
    _SHOWN,
    PERIOD,
    Grade,
    _dated,
    _is_date,
    _names_key,
    _prose,
    _row_totals,
    _shows,
    _totals_said,
    number_of,
)

# How many stated totals of one text are looked at, from its end.
_MOST_CLAIMS = 10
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
    one row. Next to a list of one row, ``_row_totals`` says which totals are of that
    row, and a correction of one of those drops only its like.
    """
    # Keyed by whether a total is only there to compare, whether it is said of the
    # only row, and by its words.
    found: dict[tuple[bool, bool, str], re.Match[str]] = {}
    prose, dates = _dated(text)
    of_row = set()
    if len(rows) == 1:
        totals = _row_totals(prose, dates, list(rows[0]))
        of_row = {total.start("number") for total, held in totals if held}
    corrects = False
    at = 0
    for sentence in _SENTENCE_END.split(prose):
        for clause in _CLAUSE_END.split(sentence):
            at = prose.index(clause, at)
            offset, at = at, at + len(clause)
            count = clause.count(_DATE)
            named, dates = dates[:count], dates[count:]
            partial = _PART.search(_DENIED.sub(" ", clause))
            if partial or sentence.rstrip().endswith("?"):
                continue
            end = 0
            for number in _totals_said(clause, answers=False):
                before = clause[end : number.start()]
                end = number.end()
                corrects = corrects or bool(_CORRECTS.search(before))
                if _counts_rows(clause, number):
                    continue
                scoped = offset + number.start("number") in of_row
                compared = bool(_COMPARED.search(before))
                # The number of the row, said of the row, is no overall total.
                own = _of_one_row(clause, number, named, rows) or (
                    scoped
                    and any(
                        (n := number_of(c)) is not None and _shows(number, n)
                        for c in rows[0]
                    )
                )
                if corrects:
                    dropped = (compared, scoped or own)
                    found = {k: v for k, v in found.items() if k[:2] != dropped}
                    corrects = False
                if own:
                    continue
                found[compared, scoped, number[0]] = number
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
            if isinstance(cell, str) and _CELL_DATE.match(cell):
                if any(_only(said, cell, rows) for said in dates if said):
                    return True
            elif (n := number_of(cell)) is not None and _shows(number, n):
                continue
            elif _names_key(cell, words, list(dates)):
                return True
    return False


def _only(said: str, cell: str, rows: Sequence[Sequence[Any]]) -> bool:
    """Tell whether a date in prose says one row, which is the one with this cell."""
    if not _is_date(said, cell, at_start=True):
        return False
    same = [r for r in rows if any(isinstance(c, str) and _is_date(said, c) for c in r)]
    return len(same) == 1
