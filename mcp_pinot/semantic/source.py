"""What the layer has to ask Pinot for itself, kept for a while."""

from collections.abc import (
    Callable,
    Collection,
    Hashable,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from dataclasses import dataclass, field, replace
from functools import partial
import hashlib
import json
import logging
import math
import re
from threading import Lock
import time as clock
from typing import Any, Protocol
from uuid import uuid4

import httpx
import httpx2
import requests

from ..pinot_client import BeforeSubmission
from . import deadlines
from .binding import Bound, BoundDimension, BoundTime, bind
from .budget import Counts, call_name
from .compiler import Statement, sketched, times, where
from .conditions import Condition
from .engine import UNREADABLE, Answer, Cache, Pinot, WaitTimeout, run
from .findings import Reason
from .forecast import predict
from .model import Model
from .physical import NUMBERS, Clock, Column, Table, Value, literal, quote, read_table
from .resolver import Spellings
from .syntax import calls
from .templates import Template
from .terms import closest, fold
from .timeline import DAY, FIRST_MS, UTC, Grain, bucket_start, is_instant, shift
from .windows import Coverage, cover

logger = logging.getLogger("mcp-pinot.semantic")

# How long one call may take. Hosts give up after a minute or less.
CALL_SECONDS = 45
TRANSPORT_TIMEOUTS = (requests.Timeout, httpx.TimeoutException, httpx2.TimeoutException)
# These failures occur before the HTTP client sends SQL to the broker.
BEFORE_DISPATCH = (
    BeforeSubmission,
    requests.ConnectTimeout,
    httpx.ConnectTimeout,
    httpx2.ConnectTimeout,
    httpx.PoolTimeout,
    httpx2.PoolTimeout,
    httpx.ConnectError,
    httpx2.ConnectError,
    httpx.ProxyError,
    httpx2.ProxyError,
    httpx.UnsupportedProtocol,
    httpx2.UnsupportedProtocol,
    httpx.LocalProtocolError,
    httpx2.LocalProtocolError,
)
# The most values that are listed to compare a misspelt one with.
_LISTED = 10_000
# How many values one query asks for, and how many with the same start are compared.
_ASKED, _NEAR = 20, 1000
PREFIX = 3
# How many seconds a request may look for similar texts. This is all computing, so the
# other requests get slower meanwhile.
_COMPARE_SECONDS = 2
# What Pinot answers if it can't finish a query.
_UNFINISHED = {"TIMEOUT", "RESOURCE_LIMIT_REACHED", "EARLY_TERMINATION"}


class CheckFailedError(Exception):
    """A query that the layer needs for itself gave no usable answer."""

    def __init__(self, reason: Reason) -> None:
        """Keep the reason for the caller of the tool."""
        super().__init__(reason.message)
        self.reason = reason


@dataclass(frozen=True, slots=True)
class Seen:
    """The first and the last time in a table, and how far its streams are read.

    ``batches`` are the numbers of rows in the newest batch and in the one before.
    With ``has_undated``, some rows have no time, and only their null vector tells. With
    ``has_future``, some seem to have a time after now.
    """

    earliest: int | None = None
    latest: int | None = None
    fresh: int | None = None
    batches: tuple[int, int] | None = None
    has_undated: bool = False
    has_future: bool = False


@dataclass(frozen=True, slots=True)
class BrokerRules:
    """What the broker changes in a query without saying so in the answer.

    ``rows`` is the largest LIMIT that it keeps, as far as the layer needs to know. A
    table without segments has no plan that would tell.
    """

    rows: int
    exact_distinct: bool = True
    is_known: bool = True


@dataclass(frozen=True, slots=True)
class Hold:
    """What of a model can't answer, since its table no longer matches the lock.

    ``stale`` are parts written as ``kind[id]``, or None for all of the model. SQL that
    a caller wrote is closed in either case, even if there is no stale part.
    """

    stale: frozenset[str] | None


@dataclass(frozen=True, slots=True)
class Verdict:
    """What the newest definition of a table, read through one client, says of a model.

    ``version`` changes only when the table says something else, and ``read`` is the
    number of the newest read that says it. ``state`` is only there to tell that.
    ``costs`` is the ``cost_digest`` of the table in that read.
    """

    hold: Hold | None
    state: object
    version: int
    read: int
    costs: str
    # Only set on the return to a caller whose definition lost a race.
    superseded: bool = False


def cost_digest(table: Table | None) -> str:
    """Tell apart the indexes and star-trees on which a cost forecast rests."""
    parts = table.parts if table else {}
    text = json.dumps(parts, sort_keys=True, default=str)
    return hashlib.sha256(text.encode()).hexdigest()[:16]


class LockCheck(Protocol):
    """Compares table definitions with the lock. All sources of a server share one."""

    def begin(self) -> int:
        """Number a read, before its definition is asked for."""

    def verdict(self, target: object, model_id: str) -> Verdict | None:
        """Give what the newest read through a target says about a model."""

    def observe(
        self,
        target: object,
        read: int,
        model_id: str,
        definition: Mapping[str, Any] | None,
    ) -> Verdict | None:
        """Compare a definition for every model on its table, and keep the verdicts."""


@dataclass(frozen=True, slots=True)
class _Facts:
    """A table as it was bound, and the verdict on the definition that was used."""

    bound: Bound
    hold: Hold | None
    version: int | None
    costs: str


class Source:
    """The tables behind the models. One instance serves every request."""

    def __init__(
        self,
        pinot: Pinot,
        now: Callable[[], int],
        call_id: Callable[[], str | None],
    ) -> None:
        """Read through a Pinot client, with a clock in milliseconds.

        ``call_id`` names the call that is being served, so that its queries can be
        found in the logs of the broker.
        """
        self.pinot = pinot
        self.now = now
        self.call_id = call_id
        # Set by a server that was started with a lock.
        self.lock: LockCheck | None = None
        # What the last definition that was read says, also while Pinot is away.
        self.holds: dict[str, Hold | None] = {}
        self.facts: Cache[str, _Facts] = Cache(600)
        # What was last bound, and the version for which it was last thrown out.
        self._kept: dict[str, _Facts] = {}
        self._renewed: dict[str, int] = {}
        self._renewing = Lock()
        self.times: Cache[str, Seen] = Cache(60)
        self.rules: Cache[str, BrokerRules] = Cache(60)
        self.buckets: Cache[tuple[str, Seen | None], frozenset[Grain]] = Cache(60)
        self.counted: Cache[str, Counts] = Cache(600)
        # One list can have ten thousand values.
        self.values: Cache[str, Sequence[Any]] = Cache(600, 100)

    def held(self, model_id: str) -> Hold | None:
        """Say what of a model is held back, as far as anything that was read tells."""
        if self.lock and (verdict := self.lock.verdict(self.pinot, model_id)):
            return verdict.hold
        return self.holds.get(model_id)

    def open(self, model: Model, templates: Mapping[str, Template]) -> "Session":
        """Start a request on one dataset."""
        current: Table | None = None

        def load() -> _Facts:
            facts = self._kept[model.id] = read_facts()
            return facts

        def read_facts() -> _Facts:
            nonlocal current
            name = model.dataset.table
            read = self.lock.begin() if self.lock else 0
            definition = self.pinot.get_table_definition(name)
            current = read_table(name, definition)
            bound = bind(model, current, templates)
            verdict = (
                self.lock.observe(self.pinot, read, model.id, definition)
                if self.lock
                else None
            )
            costs = cost_digest(current)
            if verdict is None:
                return _Facts(bound, None, None, costs)
            if verdict.hold and verdict.hold != self.holds.get(model.id):
                logger.warning("The table of %s no longer matches its lock", model.id)
            self.holds[model.id] = verdict.hold
            if verdict.superseded:
                # A newer read says something else, so this binding is out of date.
                return _Facts(bound, Hold(None), None, costs)
            return _Facts(bound, verdict.hold, verdict.version, costs)

        deadline = clock.monotonic() + CALL_SECONDS
        # Old definitions are still good for an outage. The rest is of no use any more.
        self.times.drop_old()
        self.rules.drop_old()
        self.buckets.drop_old()
        self.counted.drop_old()
        self.values.drop_old()
        budget = deadlines.current()
        self._renew(model.id)
        get = partial(
            self.facts.get,
            model.id,
            load,
            keep=not budget,
            until=budget.deadline if budget else None,
        )
        facts = get()
        verdict = self.lock.verdict(self.pinot, model.id) if self.lock else None
        if verdict and verdict.costs != facts.costs:
            # The indexes changed while this was read. Don't forecast from old ones.
            self.facts.drop(model.id)
            current = None
            facts = get()
        hold = facts.hold
        verdict = self.lock.verdict(self.pinot, model.id) if self.lock else None
        if verdict and verdict.version != facts.version:
            # The table changed while this was read, or it can't be read again. A
            # binding from a held table isn't trusted, even if the table is back.
            if facts.version is None or facts.costs != verdict.costs:
                hold = Hold(None)
            else:
                hold = verdict.hold or (Hold(None) if facts.hold else None)
            current = None
        bound = facts.bound
        if bound.problem or (verdict and facts.version is None):
            # Someone may be fixing it, or it is out of date, so look again next time.
            self.facts.drop(model.id)
        call_id = self.call_id() or uuid4().hex
        now = self.now()
        return Session(self, bound, now, deadline, call_id, current=current, hold=hold)

    def _renew(self, model_id: str) -> None:
        """Read a definition again if another one told that the table changed.

        This happens once for each change, so that an outage costs no more reads. Only
        a binding from a table that matched, with the indexes that it still has, is kept
        for when Pinot doesn't answer.
        """
        if self.lock is None:
            return
        verdict = self.lock.verdict(self.pinot, model_id)
        if verdict is None:
            return
        with self._renewing:
            facts = self._kept.get(model_id)
            if (
                facts is None
                or facts.version == verdict.version
                or self._renewed.get(model_id) == verdict.version
            ):
                return
            self._renewed[model_id] = verdict.version
            if facts.hold or facts.costs != verdict.costs:
                self.facts.drop(model_id)
            else:
                self.facts.expire(model_id)


@dataclass(slots=True)
class Session:
    """One request on one dataset, with the queries that it ran.

    ``near`` are the conditions of its time. A value that has rows there needs no look
    at the whole table. With ``is_stale``, Pinot doesn't know something that the table
    had when its definition was read. ``waited`` are the seconds that went into each
    check that every request needs, and ``compared`` those for finding similar texts.
    """

    source: Source
    bound: Bound
    now: int
    deadline: float
    call_id: str
    near: Sequence[str] = ()
    is_stale: bool = False
    compared: float = 0
    ran: list[Answer] = field(default_factory=list)
    waited: dict[str, float] = field(default_factory=dict)
    answer_query_sent: bool = False
    dry_run: bool = False
    forecast: dict[str, Any] = field(default_factory=dict)
    current: Table | None = None
    hold: Hold | None = None

    def exact_columns(self) -> Mapping[str, Column]:
        """Check partition flags once per exact-count call, even on a cache hit."""
        if self.current is None:
            table = self.bound.table
            self.ensure_in_time()
            read = self.source.lock.begin() if self.source.lock else 0
            definition = self.source.pinot.get_table_definition(table.name)
            self.ensure_in_time()
            current = read_table(table.name, definition)
            name = self.bound.model.id
            moved = False
            if lock := self.source.lock:
                target = self.source.pinot
                verdict = lock.observe(target, read, name, definition)
                moved = verdict is not None and (
                    verdict.superseded or verdict.hold != self.hold
                )
            if current != table or moved:
                self.source.facts.drop(name)
            if (
                moved
                or current is None
                or not table.columns.keys() <= current.columns.keys()
            ):
                raise CheckFailedError(
                    Reason("STALE_MODEL", "The table definition changed.")
                )
            self.current = current
        return self.current.columns

    def plan_cost(self, sql: str) -> Reason | None:
        """Apply the cost policy to the statement that would reach Pinot.

        A class has to be allowed by the model and, if the call has a cost scope, by
        the caller's grant.
        """
        model = self.bound.model
        dataset = model.policy.allowed_cost_classes
        scope = deadlines.costs()
        allowed = [it for it in dataset if scope is None or it in scope.allowed]
        if deadlines.is_agent() or set(allowed) != deadlines.COST_CLASSES:
            table = self.bound.table
            prepare = getattr(self.source.pinot, "forecast_sql", None)
            if prepare is not None:
                sql = prepare(sql, table.name)
            self.forecast = predict(sql, table)
            predicted = self.forecast["class"]
            if scope is not None:
                scope.model = f"{model.id}@{model.version}"
                scope.predicted = predicted
            if predicted not in allowed:
                said = f"The dataset allows {', '.join(dataset)}."
                if len(allowed) < len(dataset):
                    said = (
                        f"This caller may run {', '.join(allowed)} here."
                        if allowed
                        else "This caller may run no class that the dataset allows."
                    )
                return Reason(
                    "COST_CLASS_NOT_ALLOWED",
                    f"This query is predicted to be class {predicted}. {said} "
                    "Narrow the request.",
                )
        return None

    def run(
        self, sql: str, options: Sequence[str] = (), *, main: bool = False
    ) -> Answer:
        """Run a statement on the table of the dataset."""
        model, budget = self.bound.model, deadlines.current()
        started = clock.monotonic()
        left = int((deadlines.cap(self.deadline) - started) * 1000)
        if left < 100:
            answer = Answer(sql, "", (), (), (), self._late(), {})
            if budget:
                # Nothing was sent, so it is no query of this call.
                return answer
        else:
            timeout = min(model.policy.timeout_ms, left)
            if budget:
                timeout = min(timeout, budget.statement_ms)
            request_id = f"{self.call_id}-{len(self.ran) + 1}"
            try:
                answer = run(
                    self.source.pinot,
                    sql,
                    table=self.bound.table.name,
                    timeout_ms=timeout,
                    request_id=request_id,
                    options=options,
                )
                if answer.reason and not answer.request_id:
                    # Refused before it was sent, as tenant mode does, so it is no
                    # query of this call.
                    return answer
            except (requests.Timeout, httpx.HTTPError, httpx2.HTTPError) as error:
                if not budget:
                    raise
                unsent = isinstance(error, BEFORE_DISPATCH)
                if isinstance(error, TRANSPORT_TIMEOUTS):
                    message = (
                        "The call expired before submission."
                        if unsent
                        else "Pinot did not answer before the timeout."
                    )
                    reason = Reason("TIMEOUT", message)
                else:
                    reason = Reason("BROKER_UNAVAILABLE", "Pinot is unavailable.")
                if unsent:
                    return Answer(sql, "", (), (), (), reason, {})
                # A lost response still counts as a query sent to Pinot.
                answer = Answer(sql, request_id, (), (), (), reason, {})
            self.answer_query_sent |= main
            if budget:
                took = int((clock.monotonic() - started) * 1000)
                answer = replace(answer, cost={**answer.cost, "wall_ms": took})
                if answer.reason is None and budget.is_late(started, timeout):
                    # The broker may not keep to its timeout. Late rows are not used.
                    answer = replace(answer, rows=[], reason=self._overrun(took))
        self.ran.append(answer)
        if answer.reason and answer.reason.code == "STALE_MODEL":
            self.source.facts.expire(model.id)
            self.is_stale = True
        return answer

    def _overrun(self, took: int) -> Reason:
        """Say that Pinot answered after the time that the call has."""
        return Reason(
            "TIMEOUT",
            f"Pinot answered after {took} ms, which is later than this call may take. "
            "Its rows are not used.",
        )

    def ensure_in_time(self) -> None:
        """Stop a call that has used all of its time, whatever took it."""
        if deadlines.is_agent() and deadlines.cap(self.deadline) < clock.monotonic():
            raise CheckFailedError(self._late())

    def _late(self) -> Reason:
        """Say what took the time of this call, so that none is left for a query."""
        budget = deadlines.current()
        seconds = deadlines.TOTAL_MS / 1000 if budget else CALL_SECONDS
        said = f"The checks before this query took {seconds:g} seconds already."
        if sum(self.waited.values()) <= seconds / 2:
            return Reason("TIMEOUT", said)
        longest = max(self.waited, key=self.waited.__getitem__)
        return Reason(
            "CHECK_TIMEOUT",
            f"{said} Most of that went into what every request needs, such as "
            f"{longest}.",
        )

    def check(self, sql: str, options: Sequence[str] = ()) -> Answer:
        """Run a statement whose answer the layer can't do without."""
        answer = self.run(sql, options)
        if answer.reason:
            raise CheckFailedError(answer.reason)
        return answer

    def _cached[K: Hashable, V](
        self, kept: Cache[K, V], key: K, load: Callable[[], V]
    ) -> V:
        """Read a cache, and in a call with a budget, wait for no loader beyond it."""
        budget = deadlines.current()
        try:
            return kept.get(key, load, until=budget.deadline if budget else None)
        except WaitTimeout:
            said = "Another request was still loading what this one needs."
            raise CheckFailedError(Reason("TIMEOUT", said)) from None

    def _common[K: Hashable, V](
        self, what: str, kept: Cache[K, V], key: K, load: Callable[[], V]
    ) -> V:
        """Check something that every request on the dataset needs, if nobody has yet.

        If Pinot can't finish that, it doesn't help to ask for less.
        """
        start = clock.monotonic()
        try:
            return self._cached(kept, key, load)
        except CheckFailedError as error:
            if error.reason.code not in _UNFINISHED:
                raise
            said = f"Pinot did not finish the check of {what}."
            raise CheckFailedError(
                Reason("CHECK_TIMEOUT", f"{said} Every request needs that.")
            ) from error
        finally:
            spent = clock.monotonic() - start
            self.waited[what] = self.waited.get(what, 0) + spent

    def select(
        self, statement: Statement, options: Sequence[str], *, main: bool = True
    ) -> Answer:
        """Run a statement, and hold the form of the answer against it."""
        answer = self.run(statement.sql, options, main=main)
        if answer.reason is None and not _fits(statement, answer):
            raise CheckFailedError(UNREADABLE)
        return answer

    def _one(
        self, sql: str, width: int, options: Sequence[str] = ()
    ) -> tuple[Sequence[object], Answer]:
        """Run a check that has one row of so many numbers."""
        answer = self.check(sql, options)
        if [len(row) for row in answer.rows] != [width]:
            raise CheckFailedError(UNREADABLE)
        return answer.rows[0], answer

    def count(self, items: Iterable[str], rules: Sequence[str]) -> list[int]:
        """Compute some whole numbers over the rows that pass some conditions."""
        named = [f'{item} AS "rows_{index}"' for index, item in enumerate(items, 1)]
        lines = [
            f"SELECT {', '.join(named)}",
            f"FROM {quote(self.bound.table.name)}",
            where(rules),
            "LIMIT 1",
        ]
        row, _ = self._one("\n".join(filter(None, lines)), len(named))
        return [*map(_count, row)]

    def with_fitting_buckets(self, time: BoundTime) -> BoundTime:
        """Stop using the bucket columns that don't go with the time in all rows."""
        if not time.buckets:
            return time
        # New rows can lack a bucket, so another end of the data needs another look.
        fitting = self._common(
            "the bucket columns",
            self.source.buckets,
            (self.bound.model.id, self.seen()),
            partial(self.fitting_buckets, time),
        )
        kept = {
            grain: time.buckets[grain] for grain in time.buckets if grain in fitting
        }
        time = replace(time, buckets=kept)
        self.bound = replace(self.bound, time=time)
        return time

    def fitting_buckets(self, time: BoundTime) -> frozenset[Grain]:
        """Compare the first and the last bucket of each bucket column with the time.

        A column that was added later holds its default in older rows, and a range over
        it would lose these. Except for an upsert table, Pinot knows the least and the
        largest value of a column without reading rows.
        """
        if self.bound.table.is_upsert:
            return frozenset()
        columns = [time.column, *time.buckets.values()]
        items = [
            f'{function}({quote(column.name)}) AS "{function.lower()}_{index}"'
            for index, column in enumerate(columns)
            for function in ("MIN", "MAX")
        ]
        row, _ = self._one(
            f"SELECT {', '.join(items)}\nFROM {quote(self.bound.table.name)}\nLIMIT 1",
            len(items),
        )
        ends = [
            [(column.clock or time.clock).instant(_number(cell)) for cell in pair]
            for column, pair in zip(columns, _slices(row, 2), strict=True)
        ]
        return frozenset(
            grain
            for grain, held in zip(time.buckets, ends[1:], strict=True)
            if held == [_bucket(instant, grain) for instant in ends[0]]
        )

    def distinct(
        self, column: Column, conditions: Sequence[str], limit: int, keep: bool
    ) -> tuple[list[Any], bool]:
        """List different values of a column, and tell whether these are all.

        What is kept must not be a value that is missing, because it can still arrive.
        """
        limit = min(limit, self.broker_rules().rows)
        name = quote(column.name)
        lines = [
            f"SELECT DISTINCT {name}",
            f"FROM {quote(self.bound.table.name)}",
            where(conditions),
            f"ORDER BY {name}",
            f"LIMIT {limit}",
        ]
        sql = "\n".join(filter(None, lines))

        def load() -> list[Any]:
            rows = self.check(sql).rows
            if any(len(row) != 1 for row in rows):
                raise CheckFailedError(UNREADABLE)
            return [row[0] for row in rows]

        values = self._cached(self.source.values, sql, load) if keep else load()
        return list(values), len(values) < limit

    def seen(self) -> Seen | None:
        """Find out from when to when the table has rows."""
        time = self.bound.time
        if time is None:
            return None
        seen = self._common(
            "the first and the last time in the table",
            self.source.times,
            self.bound.model.id,
            partial(self._look, time),
        )
        time = replace(time, has_undated=seen.has_undated)
        self.bound = replace(self.bound, time=time)
        return seen

    def coverage(self) -> Coverage | None:
        """Find out up to when the data is complete."""
        seen, time = self.seen(), self.bound.time
        if seen is None or time is None:
            return None
        found = cover(time, seen.earliest, seen.latest, self.now, seen.fresh)
        return replace(found, has_future=seen.has_future)

    def _look(self, time: BoundTime) -> Seen:
        """Find the first and the last time in the table."""
        name, table = quote(time.column.name), self.bound.table
        # Without a condition, Pinot reads this from the metadata of the segments. For a
        # table with upserts, that takes an option with which replaced rows count, too.
        # So these only say where to look: the first and the last time of the rows that
        # weren't replaced still have to be looked for.
        row, answer = self._one(
            f'SELECT MIN({name}) AS "first", MAX({name}) AS "last", '
            f'COUNT(*) AS "rows"\nFROM {quote(table.name)}\nLIMIT 1',
            3,
            ["skipUpsert=true"] if table.is_upsert else [],
        )
        if not _count(row[-1]):
            return Seen(fresh=answer.fresh)
        first, last = map(_number, row[:2])
        time = replace(time, has_undated=self._has_undated(time))
        end = _time(last, time.clock, up=True)
        is_newest = (
            not (table.is_upsert or time.has_undated)
            and last != time.column.default
            and is_instant(end)
            and end <= self.now
        )
        latest = end if is_newest else self._newest(time)
        has_future = end > self.now
        if has_future and table.is_upsert:
            # The row that seemed to be from the future may have been replaced.
            rule = f"{name} >= {time.clock.edge(self.now + 1)}"
            [later] = self.count(["COUNT(*)"], [rule, time.has_time])
            has_future = later > 0
        found = Seen(
            fresh=answer.fresh,
            has_undated=time.has_undated,
            has_future=has_future,
        )
        if latest is None:
            return found
        return replace(
            found,
            earliest=self._oldest(time, first),
            latest=latest,
            batches=self._batches(time, latest),
        )

    def _has_undated(self, time: BoundTime) -> bool:
        """Tell whether there are rows without a time that seem to have one."""
        column = time.column
        if column.default is not None or not column.stores_nulls:
            return False
        [undated] = self.count(["COUNT(*)"], [f"{quote(column.name)} IS NULL"])
        return undated > 0

    def _newest(self, time: BoundTime) -> int | None:
        """Look for the last time up to now.

        The newest days come first, because they need the fewest segments.
        """
        name = quote(time.column.name)
        for days in (1, 7, None):
            rules = [times(time, self.now)]
            if days:
                rules.append(f"{name} >= {time.clock.edge(self.now - days * DAY)}")
            last = self._end(f'MAX({name}) AS "last"', rules)
            if last is not None:
                return min(_time(last, time.clock, up=True), self.now)
        return None

    def _oldest(self, time: BoundTime, first: float) -> int | None:
        """Read the first time, or look for it if other rows can come before it.

        Those are rows without a time, and in a table with upserts, replaced rows.
        """
        start = _time(first, time.clock, up=False)
        is_time = first != time.column.default and is_instant(start)
        is_upsert = self.bound.table.is_upsert
        if is_time and not is_upsert:
            return start
        name = quote(time.column.name)
        rules = [times(time, self.now)]
        if not is_instant(start):
            rules.append(f"{name} >= {time.clock.edge(FIRST_MS)}")
        # No row is older than a replaced one that was, so the days from there come
        # first, because they need the fewest segments.
        spans: list[list[str]] = [[]]
        if is_time:
            spans = [
                [f"{name} < {time.clock.edge(start + days * DAY)}"] for days in (1, 7)
            ] + spans
        found = None
        try:
            for span in spans:
                found = self._end(f'MIN({name}) AS "first"', [*rules, *span])
                if found is not None:
                    break
        except CheckFailedError:
            # This may have to read all rows, and the numbers are right without it.
            return None
        return None if found is None else _time(found, time.clock, up=False)

    def _end(self, item: str, rules: Sequence[str]) -> float | None:
        """Ask for the first or the last time of some rows, if there are any."""
        table = quote(self.bound.table.name)
        sql = f"SELECT {item}\nFROM {table}\n{where(rules)}\nLIMIT 1"
        row, _ = self._one(sql, 1)
        # Pinot has an infinite one for no rows.
        return None if math.isinf(_float(row[0])) else _number(row[0])

    def _batches(self, time: BoundTime, latest: int) -> tuple[int, int] | None:
        """Count the rows of the newest batch, and of the one before."""
        if time.spec.batch_grain is None:
            return None
        grain, zone = time.spec.batch_grain, time.batch_zone
        start = bucket_start(latest, grain, zone)
        before = shift(start, -1, grain, zone)
        name, edge = quote(time.column.name), time.clock.edge
        row, _ = self._one(
            f'SELECT COUNT(*) FILTER (WHERE {name} >= {edge(start)}) AS "newest", '
            f'COUNT(*) AS "both"\nFROM {quote(self.bound.table.name)}\n'
            f"WHERE {name} >= {edge(before)} AND {times(time, self.now)}\n"
            "LIMIT 1",
            2,
        )
        newest, both = map(_count, row)
        return newest, both - newest

    def broker_rules(self, *, check_distinct: bool = False) -> BrokerRules:
        """Find out whether the broker would lower a LIMIT or replace an aggregate.

        Its answers say neither, so without this, none of them could count as whole.
        """
        bound = self.bound
        wanted = max(bound.model.policy.max_groups, _LISTED) + 1

        def load() -> BrokerRules:
            column = bound.time.column if bound.time else None
            column = column or next(iter(bound.table.columns.values()))
            counted = [
                measure.column
                for measure in bound.measures.values()
                if measure.spec.aggregation == "distinct_count" and measure.column
            ]
            if check_distinct or any(map(_counts_distinct, bound.templates.values())):
                counted += [column, *bound.table.columns.values()]
            # For a column marked isSegmentPartitioned, Pinot swaps in another function,
            # so its plan doesn't tell what becomes of the counts of other columns.
            plain = [item.name for item in counted if not item.segment_partitioned]
            items = [quote(column.name), "COUNT(*)"]
            items += [f"DISTINCTCOUNT({quote(name)})" for name in plain[:1]]
            sql = (
                f"EXPLAIN PLAN FOR SELECT {', '.join(items)}\n"
                f"FROM {quote(bound.table.name)}\n"
                f"GROUP BY {items[0]}\nORDER BY {items[0]}\nLIMIT "
            )
            answer = self.run(f"{sql}{wanted}")
            reason = answer.reason
            if reason and reason.code == "RESOURCE_LIMIT_REACHED" and reason.limit:
                # A broker that refuses a LIMIT says how much it allows.
                answer = self.run(f"{sql}{reason.limit}")
            if answer.reason:
                raise CheckFailedError(answer.reason)
            plan = [str(row[0]) for row in answer.rows]
            if plan == ["BROKER_EVALUATE"]:
                return BrokerRules(wanted, is_known=False)
            limits = re.findall(r"limit:(\d+)", plan[0]) if plan else []
            if not limits:
                raise CheckFailedError(UNREADABLE)
            swapped = any(re.search(r"distinctCount\w+\(", step) for step in plan)
            return BrokerRules(int(limits[-1]), not swapped)

        # SQL can ask for a distinct count even if the model has none. A
        # cached LIMIT-only probe cannot attest to aggregate rewrites.
        key = bound.model.id + (":distinct" if check_distinct else "")
        rules = self._common("the settings of the broker", self.source.rules, key, load)
        if not rules.is_known:
            self.source.rules.drop(key)
        return rules

    def counts(self, columns: Sequence[Column], conditions: Sequence[str]) -> Counts:
        """Count the rows that a question covers, and the values in some columns."""
        if not columns:
            return Counts()
        names = {column.name: sketched(column) for column in columns}
        items = [
            f'DISTINCTCOUNTHLL({value}, 12) AS "values_{index}"'
            for index, value in enumerate(names.values(), 1)
        ]
        sql = (
            f'SELECT {", ".join(items)}, COUNT(*) AS "rows"\n'
            f"FROM {quote(self.bound.table.name)}\n{where(conditions)}\nLIMIT 1"
        )

        def load() -> Counts:
            row, _ = self._one(sql, len(names) + 1)
            *values, total = map(_count, row)
            return Counts(total, dict(zip(names, values, strict=True)))

        if deadlines.is_agent():
            # What decides about memory has to be about the table as it is now.
            return load()
        return self._cached(self.source.counted, sql, load)

    def groups(self, statement: Statement, options: Sequence[str]) -> int | None:
        """Count the groups of a statement, up to its LIMIT.

        Returns None if there are more than Pinot was allowed to have.
        """
        answer = self.select(statement, options, main=False)
        if answer.reason and answer.reason.code == "NUM_GROUPS_LIMIT_REACHED":
            return None
        if answer.reason:
            raise CheckFailedError(answer.reason)
        return len(answer.rows)

    def tally(self, items: Sequence[Condition], rules: Sequence[str]) -> list[int]:
        """Count the rows for each of some conditions."""
        found: list[int] = []
        for some in _slices(items, _ASKED):
            found += self.count(
                (f"COUNT(*) FILTER (WHERE {item.sql})" for item in some), rules
            )
        return found

    def stored(
        self, dimension: BoundDimension, values: Sequence[Value | None]
    ) -> Mapping[Value | None, bool]:
        """Find out whether some values are stored. What can't be told is left out."""
        found: dict[Value | None, bool] = {}
        for rules in self._places():
            waiting = [value for value in values if value not in found]
            items = [
                Condition(dimension.column, "eq", (), missing=True)
                if value is None
                else Condition(dimension.column, "eq", (value,))
                for value in waiting
            ]
            try:
                counts = self.tally(items, rules)
            except CheckFailedError:
                if self._matters(rules):
                    raise
                return found
            pairs = zip(waiting, counts, strict=True)
            found |= {value: count > 0 for value, count in pairs if count or not rules}
        return found

    def spellings(self, dimension: BoundDimension, texts: Iterable[str]) -> Spellings:
        """Find out how some texts are stored."""
        wanted = {text: fold(text) for text in texts}
        found: dict[str, list[str]] = {}
        are_all = True
        for rules in self._places():
            # A text that has another case there may still be a value of its own.
            waiting = [
                text for text, key in wanted.items() if text not in found.get(key, ())
            ]
            are_all = True
            for some in _slices(waiting, _ASKED):
                try:
                    values, is_all = self.distinct(
                        dimension.column,
                        [*rules, alike(dimension.column, some)],
                        _LISTED + 1,
                        keep=bool(rules),
                    )
                except CheckFailedError:
                    if self._matters(rules):
                        raise
                    return Spellings(found, are_all=False)
                for value in map(str, values):
                    key = fold(value)
                    if key in wanted.values() and value not in found.get(key, ()):
                        found.setdefault(key, []).append(value)
                are_all = are_all and is_all
        return Spellings(found, are_all)

    def _places(self) -> Iterable[Sequence[str]]:
        """Say where to look for values: in the time of the request, then anywhere."""
        return dict.fromkeys((tuple(self.near), ()))

    def _matters(self, rules: Sequence[str]) -> bool:
        """Tell whether a question can't be answered if such a look fails.

        One at the whole table can take too long, when one at the time of the request
        doesn't.
        """
        return bool(rules) or not self.near

    def candidates(
        self, dimension: BoundDimension, texts: Sequence[str]
    ) -> Mapping[str, Sequence[str]]:
        """List stored values that look like some unknown texts.

        A text is left out if nothing was found, but not every value was compared.
        """
        if self.compared >= _COMPARE_SECONDS:
            # Values that a query lists now would not be compared any more.
            return {}
        try:
            return self._candidates(dimension.column, texts)
        except CheckFailedError:
            # The look at the whole table can take too long, and it is only a help.
            return {}

    def _candidates(self, column: Column, texts: Sequence[str]) -> dict[str, list[str]]:
        listed, is_all = self.distinct(column, [], _LISTED + 1, keep=True)
        if is_all:
            return self.closest(texts, _texts(listed, column))
        long = [text for text in texts if len(text) >= PREFIX]
        near: dict[Any, None] = {}
        # Half of a text leaves room for a typo in the rest. If too many values begin
        # with that, more has to be the same, and if none is alike, less.
        for quarters in (2, 3, 4):
            starts = {text[: max(PREFIX, len(text) * quarters // 4)] for text in long}
            values, is_all = self._starting(column, starts)
            near |= dict.fromkeys(values)
            if is_all:
                break
        found = self.closest(long, _texts(near, column))
        rest = [text for text in long if not found.get(text)]
        values, _ = self._starting(column, {text[:PREFIX] for text in rest})
        found |= self.closest(rest, _texts(values, column))
        return {text: alike for text, alike in found.items() if alike}

    def closest(
        self, texts: Iterable[str], choices: Collection[str], limit: int = 5
    ) -> dict[str, list[str]]:
        """List the choices that look like some texts, as long as there is time.

        The texts that are left then are left out.
        """
        found: dict[str, list[str]] = {}
        for text in texts:
            if self.compared >= _COMPARE_SECONDS:
                break
            start = clock.monotonic()
            found[text] = closest(text, choices, limit)
            self.compared += clock.monotonic() - start
        return found

    def _starting(
        self, column: Column, starts: Collection[str]
    ) -> tuple[list[Any], bool]:
        """List values that start with one of some texts."""
        if not starts:
            return [], True
        rules = sorted(starts_with(column, text) for text in starts)
        return self.distinct(column, [f"({' OR '.join(rules)})"], _NEAR, keep=True)


def _counts_distinct(template: Template) -> bool:
    return any(
        call_name(call) in {"DISTINCTCOUNT", "PERCENTILE"}
        for call in calls(template.select)
    )


def pattern(text: str) -> str:
    """Write a LIKE pattern that every value with the text matches, in any case.

    Pinot reads some escapes in a way of its own, so any one character stands for
    those that would need one. What else matches has to be left out afterwards.
    """
    return re.sub(r"[\\%_']", "_", text)


def starts_with(column: Column, text: str) -> str:
    """Write the condition for values that start with a text, in any case."""
    return f"{quote(column.name)} LIKE {literal(pattern(text) + '%', 'STRING')}"


def alike(column: Column, texts: Sequence[str]) -> str:
    """Write the condition for values that are written like some texts."""
    name = quote(column.name)
    exact = ", ".join(literal(text, "STRING") for text in texts)
    others = [f"{name} LIKE {literal(pattern(text), 'STRING')}" for text in texts]
    return f"({' OR '.join([f'{name} IN ({exact})', *others])})"


def _texts(values: Iterable[object], column: Column) -> list[str]:
    """Write some values as texts, without the one for a missing value."""
    return [str(value) for value in values if value != column.default]


def _slices[T](items: Sequence[T], size: int) -> Iterator[Sequence[T]]:
    return (items[start : start + size] for start in range(0, len(items), size))


def _fits(statement: Statement, answer: Answer) -> bool:
    """Tell whether an answer has the columns and the rows that a statement asks for."""
    names, count, rows = statement.columns, len(statement.keys), answer.rows
    return (
        list(answer.columns) == list(names)
        and len(answer.types) == len(names)
        and all(kind in NUMBERS for kind in answer.types[count:])
        and all(cell is not None for row in rows for cell in row)
        and len({tuple(row[:count]) for row in rows}) == len(rows)
        and (len(rows) <= statement.limit if count else len(rows) == 1)
    )


def _float(value: object) -> float:
    try:
        return float(str(value))
    except ValueError:
        return math.nan


def _number(value: object) -> float:
    """Read a number that a check can't do without."""
    number = _float(value)
    if not math.isfinite(number):
        raise CheckFailedError(UNREADABLE)
    return number


def _count(value: object) -> int:
    return int(_number(value))


def _bucket(instant: int, grain: Grain) -> int | None:
    return bucket_start(instant, grain, UTC) if is_instant(instant) else None


def _time(number: float, stored: Clock, up: bool) -> int:
    """Read the first or the last time of a table.

    Pinot returns it as a DOUBLE, which can't hold every nanosecond. So the time moves
    on to the next number that a DOUBLE can hold, away from the other rows.
    """
    if abs(number) > 2**53:
        number = math.nextafter(number, math.inf if up else -math.inf)
    return stored.instant(number)
