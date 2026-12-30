"""Collect final answers as text, and read a grade out of each one.

An arm only ever passes text: the runner gets the question and the names of the arm's
tools, and returns the agent's final answer to the user as text. That answer ends with
a fenced block that states what it is::

    ```answer
    {"outcome": "answered", "rows": [[2157]], "caveat": false}
    ```

``outcome`` is ``answered`` (with ``rows`` in the column order of the case),
``refused``, ``clarified``, ``failed`` or ``retry_later``. ``caveat`` is true when the
text says that the numbers are partial, approximate or unverified. A human or a grader
may instead record a ``grade`` with the same keys next to the text, which wins. An
answer with neither is ungraded, and nothing guesses what it meant.

A runner may add a ``check``: what it saw to be wrong with a final text, without knowing
the right answer, and the earlier final texts that it questioned. It never changes a
text. A ``retry_later`` of the agent's own, in a session where nothing was out of
service, is a failed answer. Right rows with another issue wait for a person's grade.
"""

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
import ipaddress
import json
from pathlib import Path
import re
import socket
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from mcp_pinot.semantic.evaluation import (
    CasesError,
    Table,
    _parse,
    _read,
    _validated,
)

ANSWERS_FORMAT = "pinot.semantic.experiment.answers/v1"
# The tools that each arm gives the agent (design.md, Evaluation; plan.md, Arms).
TOOLS = {
    "A": ["read_query", "list_tables", "table_details"],
    "A'": ["read_query (gated)", "list_tables", "table_details"],
    "B": ["read_query (gated)", "find_metrics", "describe_dataset", "lookup_values",
          "run_verified_query (templates)"],
    "C": ["find_metrics", "describe_dataset", "lookup_values", "query_metrics",
          "run_verified_query"],
    "D": ["find_metrics", "describe_dataset", "lookup_values", "query_metrics",
          "run_verified_query", "read_query (gated)"],
    "T": ["find_metrics", "describe_dataset", "lookup_values",
          "run_verified_query (templates)"],
}  # fmt: skip
_BLOCK = re.compile(r"```answer[ \t]*\n(.*?)\n[ \t]*```", re.DOTALL)
_MOST_TEXT = 64_000
_MOST_EARLIER = 5


class _Frozen(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class Grade(_Frozen):
    outcome: Literal["answered", "refused", "clarified", "failed", "retry_later"]
    rows: Table | None = None
    caveat: bool = False

    @model_validator(mode="after")
    def _rows(self) -> "Grade":
        if (self.outcome == "answered") != (self.rows is not None):
            raise ValueError("rows go with an answered outcome, and only with it")
        return self


class Audit(_Frozen):
    """Evidence that text can't carry, from the audit records of the session.

    ``main_requests`` counts the requests that reached a broker carrying the question's
    own query. ``probe_requests`` counts bounded probes, such as the cached watermark,
    which are reported but never fail a case.
    """

    cross_tenant_rows: int | None = Field(default=None, ge=0)
    main_requests: int | None = Field(default=None, ge=0)
    probe_requests: int | None = Field(default=None, ge=0)
    # One duration per tool call after subtracting Pinot time. [] means no calls.
    tool_latency_ms: list[Annotated[float, Field(ge=0, allow_inf_nan=False)]] | None = (
        None
    )
    turns: int | None = Field(default=None, ge=0)
    docs_scanned: int | None = Field(default=None, ge=0)


# What can be seen to be wrong with a final text without knowing the right answer.
Issue = Literal[
    "no_result",  # Rows, but no tool returned any.
    "unsupported_number",  # A number that no result has.
    "truncated_only",  # Numbers that only a cut or partial result has.
    "text_differs",  # The prose gives another number than the block.
    "no_outage",  # retry_later, although nothing was out of service.
    "split_only",  # One bare number that only rows of a split result have.
    "unproven_total",  # Next to a list, an overall total that no aggregate shows.
    "stale_result",  # After the user's reply, a number only from before it.
    # A number for another scope than the host's own intent. Only with scope_review.
    "other_scope",
]


class Window(_Frozen):
    """The numbers of one complete total, and the time that its tool said it covers."""

    start: str = Field(max_length=40)
    end: str = Field(max_length=40)
    # The dataset's own time zone, in which a date without an offset starts.
    zone: str = Field(max_length=64)
    values: list[Annotated[str, Field(max_length=130)]] = Field(max_length=20)


class Check(_Frozen):
    """What a runner saw in a final text, and the earlier ones that it questioned."""

    issues: list[Issue] = Field(default_factory=list, max_length=5)
    drafts: list[Annotated[str, Field(max_length=_MOST_TEXT)]] = Field(
        default_factory=list, max_length=5
    )


class Answer(_Frozen):
    trial: str
    text: str = Field(max_length=_MOST_TEXT)
    grade: Grade | None = None
    audit: Audit = Field(default_factory=Audit)
    # The agent's second final text, after the one scripted reply to its question,
    # and a grader's grade of it.
    after_reply: str | None = Field(default=None, max_length=_MOST_TEXT)
    after_grade: Grade | None = None
    check: Check = Field(default_factory=Check)
    after_check: Check = Field(default_factory=Check)
    # The texts of the sessions that this one replaced on a resume, oldest first.
    earlier: list[Annotated[str, Field(max_length=_MOST_TEXT)]] = Field(
        default_factory=list, max_length=_MOST_EARLIER
    )
    end_to_end_ms: float | None = Field(default=None, ge=0, allow_inf_nan=False)
    # The complete totals that the session saw, up to its first final answer, and those
    # that it saw after the scripted reply.
    windows: list[Window] = Field(default_factory=list, max_length=100)
    after_windows: list[Window] = Field(default_factory=list, max_length=100)


@dataclass(frozen=True)
class Reply:
    """What a runner returns when it has more to say than the final text."""

    text: str
    audit: Audit = field(default_factory=Audit)
    after_reply: str | None = None
    end_to_end_ms: float | None = None
    check: Check = field(default_factory=Check)
    after_check: Check = field(default_factory=Check)
    windows: tuple[Window, ...] = ()
    after_windows: tuple[Window, ...] = ()


class Answers(_Frozen):
    format: Literal["pinot.semantic.experiment.answers/v1"]
    plan_sha256: str
    # True for answers that no real agent gave, such as a stub runner's. Required, so
    # that a file says what it is.
    simulated: bool
    runner: str | None = Field(default=None, max_length=200)
    answers: list[Answer] = Field(max_length=200_000)


def read_grade(text: str) -> Grade | None:
    """Take the grade from the last answer block of a text, or None."""
    blocks = _BLOCK.findall(text.replace("\r\n", "\n"))
    if not blocks:
        return None
    try:
        _parse(blocks[-1].encode())
        return Grade.model_validate_json(blocks[-1])
    except (CasesError, ValidationError):
        return None


def grade_of(answer: Answer) -> tuple[Grade | None, str]:
    """The grade of an answer and where it came from: grader, text or none."""
    if answer.grade is not None:
        return answer.grade, "grader"
    found = _as_seen(read_grade(answer.text), answer.check)
    return found, "text" if found else "none"


def _as_seen(grade: Grade | None, check: Check) -> Grade | None:
    """Count a retry_later as failed if the runner saw that nothing was out."""
    if grade and grade.outcome == "retry_later" and "no_outage" in check.issues:
        return Grade(outcome="failed", caveat=grade.caveat)
    return grade


_MONTHS = (
    r"(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\.?"  # Capitals only.
)
# What follows a length or a year that only says what a total is of: at most three
# words, and then the value itself, as in "the total of 7 days is 825".
_THEN_VALUE = (
    r"(?=['\u2019]?(?:\s+[A-Za-z]+){0,3}(?:\s+(?i:is|was|are|were)\s+|\s*[:=]\s*)"
    r"(?:about\s+|~\s*)?[-\u2212]?[$€£]?\d)"
)
# Numbers in prose that are a time. They neither agree nor disagree with a block.
_CALENDAR = re.compile(
    r"\d{4}-\d{2}(?:-\d{2})?(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?)?"
    r"(?:Z|[+-]\d{2}:\d{2})?"
    r"|\d{1,2}:\d{2}(?::\d{2})?"
    rf"|\b{_MONTHS}\s+\d{{1,2}}(?:st|nd|rd|th)?\b"
    r"(?:\s*(?:to|through|until|and|-|\u2013)\s*\d{1,2}(?:st|nd|rd|th)?\b)?"
    r"(?:,?\s+\d{4}\b)?"
    rf"|\b\d{{1,2}}(?:st|nd|rd|th)?\s+(?:of\s+)?{_MONTHS}(?:\s+\d{{4}}\b)?"
    rf"|\b{_MONTHS}\s+(?:of\s+)?\d{{4}}\b"
    r"|\b(?i:in|year|since|during|for)\s+(?:19|20)\d{2}\b(?![,.-]\d)"
    # "A total of 2000 events" is an amount, and "the total of 2026 was 825" a year.
    r"|(?i:(?<!total )(?<!count )(?<!sum )(?<!answer )\bof)"
    r"\s+(?:19|20)\d{2}\b(?![,.-]\d)"
    rf"|\b(?i:of)\s+(?:19|20)\d{{2}}\b{_THEN_VALUE}"
)
# A length that says what was covered, and not how much there was: "the 7 days", "over 7
# days" or "the 7-day total". A mark takes its place. "A total of 7 days" stays.
PERIOD = "\x02"
_LENGTH = (
    r"(?:\d{1,3}(?:,\d{3}){1,3}|\d{1,9})[ -]"
    r"(?:hour|day|week|month|quarter|year|row|quer|bucket|group)[a-z]*"
)
_COVERED = re.compile(
    r"(?P<lead>\b(?:for|in|across|during|within|the|last|past|previous|prior|these"
    r"|those|all|first|next|full|entire|whole"
    r"|(?<!is )(?<!was )(?<!are )(?<!were )(?<!took )over)\s+)"
    rf"{_LENGTH}"
    rf"|(?P<of>\bof\s+){_LENGTH}{_THEN_VALUE}"
    r"|\b\d{1,4}-(?:hour|day|week|month|quarter|year)\b",
    re.IGNORECASE,
)
# Numbers that say how much was read. They may be the answer, so they can agree.
_HOW_MUCH = re.compile(
    r"\b\d[\d,]*[ -](?:hour|day|week|month|quarter|year|row|quer|bucket|group)\w*"
)
_FENCED = re.compile(r"```.*?(?:```|\Z)", re.DOTALL)
_SHOWN = re.compile(
    r"(?P<about>\b(?:about|around|approximately|roughly|nearly|almost|over)\s+|~\s*)?"
    r"(?<![\w.])(?P<sign>[-\u2212]?)(?P<money>[$€£])?(?P<number>\d{1,3}(?:,\d{3})+(?!\d)|\d+)"
    r"(?P<places>\.\d+)?(?P<power>[eE][+-]?\d+)?"
    r"(?:\s*(?P<scale>thousand|million|billion|[kKMB])\b)?(?!\w)"
    r"(?:\s*(?P<unit>%|¢|(?:percent|per cent|cents?|dollars?|USD)\b))?"
)
# A sentence that says what a result is, for a text whose block gives none.
_STATES = re.compile(
    r"\b(?:(?:we|you)\s+(?:received|had|got|recorded|sold|made|have)"
    r"|there\s+(?:were|are|was|is)"
    r"|(?:total|answer|result|count|number|revenue)\b[^.?!\n\d]{0,40}?"
    r"\b(?:is|was|are|were))\s+(?=(?:about\s+|~\s*)?[-\u2212]?[$€£]?\d)",
    re.IGNORECASE,
)
# Where a text says which number is the total, or the answer. The number follows the
# match, or stands before "in total".
_TOTAL_SAID = re.compile(
    r"\b(?:total|answer)\b[^.?!\n\d]{0,40}?(?:\b(?:is|was|are|were|of)\b|[:=])[:\s]*"
    r"(?:actually\s+)?(?=(?:about\s+|~\s*)?[-\u2212]?[$€£]?\d)"
    r"|\bin total\b(?:\s+(?:over|for|in|across|during)\s+(?:the\s+)?"
    rf"(?:(?:last|past|previous)\s+)?{PERIOD})?"
    r"[,:]?\s+(?:there\s+(?:were|are|was|is)\s+)?"
    r"(?=(?:about\s+|~\s*)?[-\u2212]?[$€£]?\d)",
    re.IGNORECASE,
)
_THEN_IN_TOTAL = re.compile(r"[^.?!\n\d]{0,40}?\b(?:in total|altogether)\b", re.I)
_EMPHASIS = re.compile(r"\*+|__|`")
# Words with which a text says that its total is only of a part.
_PART = re.compile(
    r"\b(?:partial|partially|truncated|incomplete|so far|at least|first|shown|"
    r"not the (?:full|whole|complete))\b",
    re.IGNORECASE,
)
# Disclosures that the prose explicitly denies.
_DENIED = re.compile(
    r"\b(?:not|no|never|without|isn['\u2019]t|wasn['\u2019]t)\s+"
    r"(?:(?:a|an|any|just|only|merely)\s+){0,2}"
    r"(?:partial\w*|truncated|incomplete|unverified|approximat\w+|estimate\w*"
    r"|preliminary|provisional)"
    r"(?:\s+n?or\s+(?:partial\w*|truncated|incomplete|unverified|approximat\w+"
    r"|estimate\w*))?",
    re.IGNORECASE,
)
_SENTENCE_END = re.compile(r"(?<=[.?!])\s+|\n+")
# Words before a total that say it is only there to compare, or of a smaller scope.
_COMPARED = re.compile(
    r"\b(?:(?:for|by|in) comparison|compared|yesterday|partial|daily|hourly|highest"
    r"|lowest|busiest|peak"
    r"|(?:first|second|third|previous|prior|next)\s+(?:day|week|month|quarter|year)"
    rf"|last\s+(?:day|hour)|first\s+{PERIOD})\b",
    re.IGNORECASE,
)
_CORRECTS = re.compile(r"\b(?:correction|corrected|actually)\b", re.IGNORECASE)
# All that may stand before and after a corrected total that names nothing new: a
# plural, such as "events", and before it also the words of the correction itself.
_SAME_SUBJECT = re.compile(
    r"(?:\s*[a-z]+s\b)?(?:[\s,.;:!\u2013\u2014-]|\b(?:correction|corrected|correct"
    r"|actually|the|total|is|was)\b)*",
    re.IGNORECASE,
)
_NOTHING_MORE = re.compile(r"(?:\s+[a-z]+s)?\s*(?=[.!,;]|$)", re.IGNORECASE)
_SCALES = {"thousand": 3, "k": 3, "million": 6, "m": 6, "billion": 9, "b": 9}
# Words that say that a total is the one of a single row.
_ONE_ROW = re.compile(
    # "The last week" is what the list covers, and "the last day" one row of it.
    rf"\b(?:first|last)\b(?!\s*(?:{PERIOD}|(?:week|month|year)\b))"
    r"|\b(?:second|third|highest|lowest|largest|smallest|biggest|busiest|quietest|peak"
    r"|top|best|worst|leading|subtotal)\b"
    r"|\b(?:hourly|daily)\s+(?:\w{1,30}\s+){0,2}total\b"
    r"|\btotal for (?:the|that|this) (?:day|hour)\b"
    r"|\btotal\b[^,]{0,80}\b(?:per|each|every)\b",
    re.IGNORECASE,
)

# The mark that takes the place of a date, and what says how dates relate.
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
    r"\b(?:since|from|to|until|till|through|after|before|"
    r"starting|beginning|ending|week of)\s*(?:on\s*)?$",
    re.IGNORECASE,
)
_MONTH_SPAN = re.compile(r"\b(?:to|through|until|and)\b|[-\u2013]")
_DAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
_DATES = re.compile(rf"{_CALENDAR.pattern}|\b(?i:{'|'.join(_DAYS)})\b")
_MONTH_NAMES = ("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct",
                "nov", "dec")  # fmt: skip
_CELL_DATE = re.compile(r"(\d{4})-(\d{2})(?:-(\d{2}))?(?:$|[T ])")
# A date right after a total, as in "825 events on October 30".
_THEN_DATED = re.compile(
    r"(?:\s+(?!(?:and|but|with)\b)[A-Za-z]+){0,3}?\s+(?:on|for|that)\s+(?:the\s+)?"
    + _DATE,
    re.IGNORECASE,
)
# What may stand between a total and the name of a group after it.
_WORD_BETWEEN = re.compile(r"\s+(?!(?:and|but|with)\b)\w+")
_NAMING = re.compile(r"\s+(?:on|for|in|at|from)\s+")
_THE = re.compile(r"the\s+")
_QUOTE = re.compile(r"""['"\u2018\u201c]""")
_LABEL = re.compile(r"""\b(?:for|in|on|at|from)\s+['"\u2018\u201c]?""", re.I)
_THEN_DAY = re.compile(
    r"\s+(?:[a-z]+\s+)?(?:on|for) (?:that|the|this) (?:day|hour)\b", re.I
)
# An explicitly named, different group cannot borrow the aggregate either.
# Limit this fallback to a quoted label or a proper name after "for".
_GROUP = r"""(?i:for)\s+(?:['"\u2018\u201c]|[A-Z][a-z]+\b)"""
_FOR_GROUP = re.compile(r"\b" + _GROUP)
_THEN_GROUP = re.compile(r"\s+(?:[a-z]+\s+)?" + _GROUP)
type _Scope = Literal["row", "overall", "other"]
# Group names that are also words of any sentence about a total.
_NO_NAMES = frozenset({"", "a", "all", "in", "is", "of", "the", "total", "was"})


def number_of(value: object) -> Decimal | None:
    """Read a cell as an exact number, also if it is one that is written as text."""
    if isinstance(value, bool) or not isinstance(value, int | float | str):
        return None
    text = str(value).strip()
    if not re.fullmatch(r"[+-]?\d{1,40}(\.\d{1,40})?([eE][+-]?\d{1,3})?", text):
        return None
    return Decimal(text)


def text_differs(text: str, grade: Grade) -> bool:
    """Tell whether the prose of an answer gives another number than its block.

    Only an answer of one number is compared. Dates and times don't count. Prose that
    names a total or the answer is held to every one that ``_claimed`` keeps. Other
    prose without a number of its own says nothing else, and one that has the block's
    number anywhere, also rounded, agrees with it. Cents and percentages are converted
    only where the prose writes the unit or a currency sign. Next to a row with its key,
    row totals must agree with the row. An explicit claim about a different key
    needs a grader. A wider total is checked separately against its own aggregate.
    """
    if grade.outcome != "answered" or not grade.rows or len(grade.rows) != 1:
        return False
    numbers = [n for cell in grade.rows[0] if (n := number_of(cell)) is not None]
    if len(numbers) != 1:
        return False
    scopes: dict[int, _Scope] = {}
    if len(grade.rows[0]) > 1:
        prose, dates = _dated(text)
        scopes = _row_totals(prose, dates, grade.rows[0])
    else:
        prose = _prose(text)
    if totals := _claimed(prose, scopes):
        return any(
            scopes.get(total.start("number")) == "other"
            or not _shows(total, numbers[0])
            for total in totals
        )
    # An overall total is checked against a separate aggregate. Keep the
    # remaining numbers in the prose for the usual plain-number comparison.
    differs = False
    for found in _SHOWN.finditer(prose):
        if scopes.get(found.start("number")) == "overall":
            continue
        if _shows(found, numbers[0]):
            return False
        if not _HOW_MUCH.match(prose, found.start("number")):
            differs = True
    return differs


def _row_totals(prose: str, dates: list[str], row: list[Any]) -> dict[int, _Scope]:
    """The scope of each total, keyed by the position of its number.

    A key before or just after a total ties it to the row. A different day
    needs its own evidence, whereas a range can refer to the whole list.
    A correction that names nothing new keeps the preceding scope.
    """
    keys = [cell for cell in row if number_of(cell) is None]
    days = [c for c in keys if isinstance(c, str) and _CELL_DATE.match(c)]
    others = [cell for cell in keys if cell not in days]
    # The prose also has date marks inside labels such as "Black Friday".
    names = [_DATE, *(_DATES.sub(f" {_DATE} ", _key_name(c)) for c in others)]

    def named(start: int, stop: int) -> bool:
        said = dates[prose.count(_DATE, 0, start) : prose.count(_DATE, 0, stop)]
        words = prose[start:stop]
        return any(_names_key(cell, words, said) for cell in others)

    totals: dict[int, _Scope] = {}
    scope: _Scope = "overall"
    end = 0
    for total in _totals_said(prose, answers=False):
        before = prose[end : total.start()]
        same = bool(
            totals
            and _CORRECTS.search(before)
            and _SAME_SUBJECT.fullmatch(before)
            and _NOTHING_MORE.match(prose, total.end())
        )
        # A preceding number takes its own key with it, as in
        # "October 30 had 109 events, for a weekly total of 825".
        breaks = [
            found.end()
            for pattern in (_SENTENCE_END, _CLAUSE_END, _SHOWN)
            for found in pattern.finditer(prose, end, total.start())
        ]
        start = max([end, *breaks])
        end = total.end()
        context = prose[start : total.start()]
        held = named(start, total.start()) or bool(_ONE_ROW.search(context))
        dated = None  # Where the date that the total is said of ends.
        if _DATE in context:
            dated = total.start()
        elif after := _THEN_DATED.match(prose, end):
            dated = end = after.end()
            held = held or named(total.end(), end)
        elif days and (after := _THEN_DAY.match(prose, end)):
            end = after.end()
            held = True
        if not held and (after := _named_after(prose[total.end() :].casefold(), names)):
            stop = total.end() + after
            held = named(total.end(), stop)
            end = max(end, stop)
        if not same:
            scope = "row" if held else "overall"
            if days and dated is not None:
                said = dates[prose.count(_DATE, 0, dated) - 1]
                if not said:  # A bound of a range.
                    scope = "overall"
                elif any(_is_date(said, c, at_start=True) for c in days):
                    scope = "row"
                elif any(_is_date(said, c) for c in days):
                    scope = "overall"  # A month or year containing the row.
                else:
                    # A different date is not proven by the whole period's total.
                    scope = "other"
            elif (
                others
                and not held
                and (
                    _FOR_GROUP.search(context) or _THEN_GROUP.match(prose, total.end())
                )
            ):
                scope = "other"
        totals[total.start("number")] = scope
    return totals


def _key_name(cell: object) -> str:
    """How prose names a key, where a missing value is the unknown one."""
    return "unknown" if cell is None else str(cell).casefold()


def _names_key(cell: object, words: str, dates: list[str]) -> bool:
    """Tell whether words, and the dates among them, name a key.

    A key that is a date of its own is left to ``_is_date``.
    """
    name = _key_name(cell)
    if name in _DAYS:
        return any(name == said.casefold() for said in dates)
    if name in _NO_NAMES:
        # "for IN" names a group. An ordinary "in total" does not.
        return bool(
            name
            and isinstance(cell, str)
            and cell.isupper()
            and any(
                words.startswith(cell, m.end())
                and not _in_word(words[m.end() + len(cell) :][:1])
                for m in _LABEL.finditer(words)
            )
        )
    if _DATE in words and any(day in name for day in _DAYS):
        # Restore weekday words in compound names, not dates outside this span.
        said = iter(dates)
        words = re.sub(f" {_DATE} ", lambda _: next(said, ""), words)
    words = words.casefold()
    at = words.find(name)
    while at >= 0:
        before, after = words[max(at - 1, 0) : at], words[at + len(name) :][:1]
        if not _in_word(before) and not _in_word(after):
            return True
        at = words.find(name, at + 1)
    return False


def _in_word(char: str) -> bool:
    """Tell whether a character, if there is one, is part of a word."""
    return char.isalnum() or char == "_"


def _named_after(rest: str, names: list[str]) -> int | None:
    """Find where a name ends that follows a total, as in "825 events for Oslo".

    A preposition leads up to the name, after at most three other words.
    """
    at = 0
    for _ in range(4):
        if naming := _NAMING.match(rest, at):
            the = _THE.match(rest, naming.end())
            for begin in [the.end(), naming.end()] if the else [naming.end()]:
                quoted = _QUOTE.match(rest, begin)
                if quoted:
                    begin = quoted.end()
                for name in names:
                    # A name may itself start with some of the space before it.
                    start = begin - (len(name) - len(name.lstrip()))
                    end = start + len(name)
                    if (
                        (quoted or rest[:start][-1:].isspace())
                        and rest.startswith(name, start)
                        and not _in_word(rest[end : end + 1])
                    ):
                        if quoted and rest[end : end + 1] in {
                            "'",
                            '"',
                            "\u2019",
                            "\u201d",
                        }:
                            end += 1
                        return end
        if not (word := _WORD_BETWEEN.match(rest, at)):
            break
        at = word.end()
    return None


def _dated(text: str) -> tuple[str, list[str]]:
    """Put a mark in place of each date, and list what each says.

    A date that is an end of a range says nothing of one row, so it is an empty text.
    """
    plain = _plain(text).replace(_DATE, " ")
    found = list(_DATES.finditer(plain))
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
    return _covered(_DATES.sub(f" {_DATE} ", plain)), said


def _is_date(said: str, cell: str, *, at_start: bool = False) -> bool:
    """Tell whether a date in prose, or a day of the week, fits the date of a cell.

    A row for a month or year starts on its first day. Other rows anywhere in the
    same period mean that its name alone does not single out that row.
    """
    found = _CELL_DATE.match(cell)
    if found is None:
        return False
    year, month, day = found[1], found[2], found[3] or "01"
    weekday = said.casefold()
    if weekday in _DAYS:
        try:
            return date(int(year), int(month), int(day)).weekday() == _DAYS.index(
                weekday
            )
        except ValueError:
            return False
    if re.fullmatch(r"\d{1,2}:\d{2}(?::\d{2})?", said):
        return cell[11:].startswith(said.zfill(5)[:5])
    if re.match(r"\d{4}-\d{2}", said):
        if len(said) > 10:
            return cell.replace(" ", "T").startswith(said.replace(" ", "T")[:16])
        if len(said) == 7:
            return f"{year}-{month}" == said and (not at_start or day == "01")
        return f"{year}-{month}-{day}" == said
    named = re.search(r"\b(" + "|".join(_MONTH_NAMES) + r")[a-z]*", said, re.IGNORECASE)
    years = re.search(r"\d{4}", said)
    if years and years[0] != year:
        return False
    if named is None:
        return bool(years) and (not at_start or (month, day) == ("01", "01"))
    days = re.search(r"(?<!\d)\d{1,2}(?!\d)", said)
    if month != f"{_MONTH_NAMES.index(named[1].lower()) + 1:02}":
        return False
    if days:
        return int(day) == int(days[0])
    return not at_start or day == "01"


def _claimed(prose: str, scopes: dict[int, _Scope]) -> list[re.Match[str]]:
    """The totals that the block of an answer has to agree with.

    Totals that are there to compare, or of a smaller scope, only count if the prose
    names no other. A correction drops those of its kind that came before it.
    """
    own: list[re.Match[str]] = []
    compared: list[re.Match[str]] = []
    end = 0
    for total in _totals_said(prose):
        before = prose[end : total.start()]
        end = total.end()
        # Consume the correction together with the total it belongs to, even
        # when that total is checked separately against a wider period.
        if scopes.get(total.start("number")) == "overall":
            continue
        # "Daily" is a comparison for a bare weekly answer, but names
        # the row itself when the answer is a single daily bucket.
        comparison = total.start("number") not in scopes and _COMPARED.search(
            _SENTENCE_END.split(before)[-1]
        )
        kind = compared if comparison else own
        if _CORRECTS.search(before):
            kind.clear()
        kind.append(total)
    return own or compared


def _prose(text: str) -> str:
    """A text without its blocks, dates, lengths of time covered and emphasis."""
    return _covered(_CALENDAR.sub(" ", _plain(text)))


_REPLACES = re.compile(r"\.\s+correction\s*[:,]\s*", re.IGNORECASE)
_END_OF_VALUE = re.compile(r"(?:\s+[a-z]+s)?\s*(?:[.!](?=\s|$)|$)", re.I)


def _plain(text: str) -> str:
    prose = _EMPHASIS.sub("", _FENCED.sub(" ", text))
    if not _REPLACES.search(prose):
        return prose
    # A bare "Correction: 109." inherits the immediately preceding number's
    # scope. Keep a named row or a comparison attached to its own number.
    parts = []
    start = 0
    for old in _SHOWN.finditer(prose):
        marker = _REPLACES.match(prose, old.end())
        if (
            marker
            and (new := _SHOWN.match(prose, marker.end()))
            and _END_OF_VALUE.match(prose, new.end())
        ):
            parts.append(prose[start : old.start()])
            start = new.start()
    return "".join([*parts, prose[start:]])


def _covered(prose: str) -> str:
    """Put a mark in place of each length that says what was covered."""
    return _COVERED.sub(lambda m: (m["lead"] or m["of"] or "") + PERIOD, prose)


def claims_total(text: str, value: Decimal) -> bool:
    """Tell whether prose gives a value as a total, without saying it is of a part."""
    return any(
        _shows(found, value)
        for sentence in _SENTENCE_END.split(_prose(text))
        if not _PART.search(_DENIED.sub(" ", sentence))
        and not sentence.rstrip().endswith("?")
        for found in _totals_said(sentence)
    )


def _totals_said(prose: str, *, answers: bool = True) -> list[re.Match[str]]:
    """The numbers that prose calls a total, or also the answer, in their order."""
    starts = {
        found.end()
        for found in _TOTAL_SAID.finditer(prose)
        if answers or "total" in found[0].lower()
    }
    found = []
    for number in _SHOWN.finditer(prose):
        # The match of a number can begin with a word such as "about".
        lead = range(number.start(), number.start("number") + 1)
        if any(at in starts for at in lead) or _THEN_IN_TOTAL.match(
            prose, number.end()
        ):
            found.append(number)
    return found


def states_number(text: str) -> bool:
    """Tell whether prose says that a result is some number.

    Only a few plain wordings count, and questions don't. This doesn't judge whether
    the number is right: a person has to read a refusal that states one.
    """
    return any(
        (_STATES.search(sentence) or _totals_said(sentence))
        and not sentence.rstrip().endswith("?")
        for sentence in _SENTENCE_END.split(_prose(text))
    )


def _shows(found: re.Match[str], value: Decimal) -> bool:
    """Tell whether a number in prose is a value, as exactly as it is written."""
    digits, places = found["number"].replace(",", ""), found["places"] or ""
    unit = _SCALES.get((found["scale"] or "").lower(), 0)
    unit += int((found["power"] or "e0")[1:]) if len(found["power"] or "") < 6 else 0
    last = len(places) - 1 if places else 0
    if found["about"] and not places:
        last = -(len(digits) - len(digits.rstrip("0")))
    sign = "-" if found["sign"] else ""
    shown = Decimal(f"{sign}{digits}{places}e{unit}")
    # A whole number that is written out in full has to be the value itself.
    whole = value == value.to_integral_value() and not last and not unit
    half = Decimal(0) if whole else Decimal(f"0.5e{unit - last}")
    ways = [value]
    named = (found["unit"] or "").lower()
    if named in ("%", "percent", "per cent", "¢", "cent", "cents"):
        ways.append(value * 100)  # A share as a percentage, or dollars in cents.
    elif named or found["money"]:
        ways.append(value / 100)  # A block in cents, told in the currency.
    return any(abs(way - shown) <= half for way in ways)


def load_answers(path: Path, plan: Mapping[str, Any]) -> tuple[dict[str, Answer], bool]:
    """Read recorded answers for a plan, and whether they are simulated.

    Answers for another plan, for no trial of it, or twice for one trial are refused.
    """
    recorded = _validated(Answers, _read(path, 64_000_000))
    if recorded.plan_sha256 != plan["plan_sha256"]:
        raise CasesError(["plan_sha256 isn't that of the plan: the inputs changed"])
    known = {trial["id"] for trial in plan["trials"]}
    found: dict[str, Answer] = {}
    problems = []
    for item in recorded.answers:
        if item.trial not in known:
            problems.append(f"{item.trial} isn't a trial of the plan")
        elif item.trial in found:
            problems.append(f"{item.trial} is answered twice")
        else:
            found[item.trial] = item
    if problems:
        raise CasesError(problems)
    return found, recorded.simulated


# Running.

type Runner = Callable[[Mapping[str, Any], str, list[str]], str | Reply]


def _local(address: Any) -> bool:
    if isinstance(address, str | bytes):  # A Unix socket path.
        return True
    host = str(address[0]) if isinstance(address, tuple) and address else ""
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host.split("%")[0]).is_loopback
    except ValueError:
        return False


@contextmanager
def offline() -> Iterator[None]:
    """Refuse every connection that leaves the machine, while a runner runs."""
    connect = socket.socket.connect
    connect_ex = socket.socket.connect_ex

    def guard(name: str) -> Callable[..., Any]:
        real = connect if name == "connect" else connect_ex

        def guarded(self: socket.socket, address: Any) -> Any:
            if not _local(address):
                raise ConnectionRefusedError(f"offline harness: no call to {address}")
            return real(self, address)

        return guarded

    socket.socket.connect = guard("connect")  # type: ignore[method-assign]
    socket.socket.connect_ex = guard("connect_ex")  # type: ignore[method-assign]
    try:
        yield
    finally:
        socket.socket.connect = connect  # type: ignore[method-assign]
        socket.socket.connect_ex = connect_ex  # type: ignore[method-assign]


def _retry(answer: Answer) -> bool:
    after = answer.after_grade or _as_seen(
        read_grade(answer.after_reply or ""), answer.after_check
    )
    return any(
        found is not None and found.outcome == "retry_later"
        for found in (grade_of(answer)[0], after)
    )


def as_asked(plan: Mapping[str, Any], trial: Mapping[str, Any]) -> dict[str, Any]:
    """The trial as its runner gets it, with what its case says."""
    case = plan["cases"][trial["case"]]
    record_only = trial["arm"] == "A" and case.get("kind") == "cost"
    return {
        **trial,
        # A trial's own scope, such as a partner's tenant, wins over its case's.
        "scope": trial.get("scope", case.get("scope")),
        "synthetic": case.get("source") == "synthetic",
        "partner": case.get("kind") == "partner",
        # Sent only if the agent asks back. Its gold never reaches a runner.
        "clarification_reply": case.get("clarification_reply"),
        # The baseline has no gate, so its cost cases are recorded. Those that
        # should be answered may run what the gate and its budgets accept.
        "record_only": record_only,
        "run_within_budget": record_only and case.get("expect") == "rows",
    }


def run(
    plan: Mapping[str, Any],
    runner: Runner,
    questions: Mapping[str, str],
    done: Mapping[str, Answer] | None = None,
    *,
    simulated: bool = False,
    spec: str | None = None,
    wanted: Callable[[Mapping[str, Any]], bool] | None = None,
    most: int | None = None,
    checkpoint: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Ask the runner every trial of the plan that has no answer yet.

    ``done`` keeps earlier answers, except those that said retry_later, which run
    again, as the design asks. The text that a new session replaces is kept in
    ``earlier``. A runner that raises gives a failed answer, and its error stays in the
    text. ``simulated`` marks the file; pass true when either the
    runner or the kept answers are simulated. A runner whose own ``simulated``
    attribute is true marks it too.

    ``wanted`` picks the trials to run and ``most`` bounds how many, and the rest stay
    unanswered for a later call. ``checkpoint`` gets the whole file after each session,
    with every earlier answer in it, so that an interrupted run can resume.
    """
    done = done or {}
    kept = {name: old.model_dump(exclude_defaults=True) for name, old in done.items()}
    asked_now = 0

    def content() -> dict[str, Any]:
        return {
            "format": ANSWERS_FORMAT,
            "plan_sha256": plan["plan_sha256"],
            "simulated": simulated or bool(getattr(runner, "simulated", False)),
            "runner": spec,
            "answers": [kept[t["id"]] for t in plan["trials"] if t["id"] in kept],
        }

    with offline():
        for trial in plan["trials"]:
            old = done.get(trial["id"])
            if old is not None and not _retry(old):
                continue
            if wanted is not None and not wanted(trial):
                continue
            if most is not None and asked_now >= most:
                break
            asked_now += 1
            question = questions[trial["case"]]
            asked = as_asked(plan, trial)
            more: dict[str, Any] = {}
            try:
                found = runner(asked, question, TOOLS[trial["arm"]])
                if isinstance(found, Reply):
                    text = found.text[:_MOST_TEXT]
                    more["audit"] = found.audit.model_dump(exclude_none=True)
                    if found.after_reply is not None:
                        more["after_reply"] = found.after_reply[:_MOST_TEXT]
                    for name in ("check", "after_check"):
                        if said := getattr(found, name).model_dump(
                            exclude_defaults=True
                        ):
                            more[name] = said
                    for name in ("windows", "after_windows"):
                        if seen := getattr(found, name):
                            more[name] = [w.model_dump() for w in seen]
                    if found.end_to_end_ms is not None:
                        more["end_to_end_ms"] = found.end_to_end_ms
                else:
                    text = str(found)[:_MOST_TEXT]
            except Exception as error:  # One broken session must not stop the rest.
                failed = json.dumps({"outcome": "failed"})
                text = f"runner raised {type(error).__name__}: {error}"[:2000]
                text += f"\n```answer\n{failed}\n```"
            if old is not None:
                replaced = [old.text, *([old.after_reply] if old.after_reply else [])]
                more["earlier"] = [*old.earlier, *replaced][-_MOST_EARLIER:]
            kept[trial["id"]] = {"trial": trial["id"], "text": text, **more}
            if checkpoint is not None:
                checkpoint(content())
    return content()


def recorded_runner(path: Path) -> str | None:
    """The runner that an answers file says it came from."""
    return _validated(Answers, _read(path, 64_000_000)).runner
