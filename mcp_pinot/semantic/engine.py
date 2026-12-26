"""Run SQL on Pinot, and tell whether the answer covers all the data it should."""

from collections.abc import Callable, Hashable, Mapping, Sequence
from dataclasses import dataclass
import logging
import math
import re
from threading import Lock
import time
from typing import Any, Protocol

from pinotdb import NativeQueryResult

from ..pinot_client import (
    MalformedAnswerError,
    broker_error_codes,
    response_size_capped,
)
from .findings import Reason

logger = logging.getLogger("mcp-pinot.semantic")

_FIXED_OPTIONS = (
    "useMultistageEngine=false",
    # A broker can turn these two on for queries that don't mention them.
    "enableNullHandling=false",
    "ignoreMissingSegments=false",
    # From Pinot 1.6 on, these keep the aggregates as they are written.
    "useApproximateFunction=false",
    "enableMaterializedViewRewrite=false",
    "applicationName=mcp-pinot-semantic",
)
# Keeps Pinot from dropping groups before it has all their rows. A query needs these if
# its ORDER BY doesn't hold every key, or if it has a HAVING.
EVERY_GROUP = (
    "minSegmentGroupTrimSize=-1",
    "minServerGroupTrimSize=-1",
    "minBrokerGroupTrimSize=-1",
    "sortAggregateLimitThreshold=1",
)
_UNKNOWN_COLUMN = 710
# What Pinot's error codes mean for the caller (QueryErrorCode in pinot-spi).
_CODES: Mapping[int, str] = {
    150: "INTERNAL_ERROR",
    180: "ACCESS_DENIED",
    190: "STALE_MODEL",
    191: "TABLE_DISABLED",
    210: "BROKER_UNAVAILABLE",
    211: "BROKER_UNAVAILABLE",
    230: "BROKER_UNAVAILABLE",
    235: "SERVERS_MISSING",
    240: "TIMEOUT",
    245: "RESOURCE_LIMIT_REACHED",
    246: "RESOURCE_LIMIT_REACHED",
    250: "TIMEOUT",
    305: "SERVERS_MISSING",
    400: "TIMEOUT",
    410: "BROKER_UNAVAILABLE",
    420: "BROKER_UNAVAILABLE",
    425: "BROKER_UNAVAILABLE",
    427: "TIMEOUT",
    428: "BROKER_UNAVAILABLE",
    429: "BROKER_UNAVAILABLE",
    430: "BROKER_UNAVAILABLE",
    503: "BROKER_UNAVAILABLE",
    510: "BROKER_UNAVAILABLE",
    700: "INTERNAL_ERROR",
    _UNKNOWN_COLUMN: "STALE_MODEL",
}
_MESSAGES: Mapping[str, str] = {
    "INTERNAL_ERROR": "Pinot refused SQL that this server wrote.",
    "ACCESS_DENIED": "Pinot doesn't let this server read the table.",
    "STALE_MODEL": "The table no longer has something that the model relies on.",
    "TABLE_DISABLED": "The table, or a part of it, is disabled in Pinot.",
    "BROKER_UNAVAILABLE": "Pinot can't take the query right now.",
    "SERVERS_MISSING": "Some segments of the table are not available right now.",
    "TIMEOUT": "Pinot did not finish within the time limit.",
    "RESOURCE_LIMIT_REACHED": "The query needed more resources than Pinot allows.",
    "BROKER_EXCEPTION": "Pinot reported an error.",
}


_ROW_LIMIT = re.compile(r"'LIMIT' \(\d+\) exceeds maximum allowed value of (\d+)")
_UNKNOWN_ZONE = re.compile(r"[Tt]ime\s?zone:? '?([A-Za-z0-9_+/-]+)'? not supported")


class Pinot(Protocol):
    """What the layer needs from the Pinot client."""

    @property
    def database(self) -> str:
        """Name the database that the server reads, or nothing for the default one."""

    def run_generated_query(
        self,
        sql: str,
        *,
        table: str,
        options: Sequence[str],
        timeout_ms: int,
        request_id: str,
    ) -> NativeQueryResult:
        """Run one statement and return all that Pinot says."""

    def get_table_definition(self, table_name: str) -> dict[str, Any] | None:
        """Return a table's schema and configs, or None if there is no such table."""

    def is_table_visible(self, table_name: str) -> bool:
        """Tell whether the table filter lets this server show a table."""


class Refused(Exception):
    """A client of the ``Pinot`` protocol that won't run, or won't keep, a statement.

    Tenant mode raises it when a statement can't carry its tenant predicate, when the
    startup proof hasn't passed, or when the broker doesn't confirm its row filter.
    ``sent`` tells whether the statement reached the broker. No rows come with it.
    """

    def __init__(self, reason: Reason, *, sent: bool = False) -> None:
        """Keep the reason for the answer."""
        super().__init__(reason.message)
        self.reason = reason
        self.sent = sent


@dataclass(frozen=True, slots=True)
class Answer:
    """Rows, or the reason why they can't be used."""

    sql: str
    request_id: str
    columns: Sequence[str]
    types: Sequence[str]
    rows: Sequence[Sequence[Any]]
    reason: Reason | None
    cost: Mapping[str, int]
    fresh: int | None = None


def run(
    pinot: Pinot,
    sql: str,
    *,
    table: str,
    timeout_ms: int,
    request_id: str,
    options: Sequence[str] = (),
) -> Answer:
    """Run one statement, and keep its rows only if nothing is missing from them."""
    try:
        native = pinot.run_generated_query(
            sql,
            table=table,
            options=[*_FIXED_OPTIONS, *options],
            timeout_ms=timeout_ms,
            request_id=request_id,
        )
    except MalformedAnswerError:
        native = None
    except Refused as refusal:
        logger.warning("Semantic query %s: %s", request_id, refusal.reason.code)
        sent = request_id if refusal.sent else ""
        return Answer(sql, sent, (), (), (), refusal.reason, {})
    reason = judge(native) if native else UNREADABLE
    if reason:
        # Broker error text can include SQL, filter values and server addresses.
        logger.warning("Semantic query %s: %s", request_id, reason.code)
    return Answer(
        sql=sql,
        request_id=request_id,
        columns=native.columns if native else [],
        types=native.column_types if native else [],
        rows=native.rows if native and not reason else [],
        reason=reason,
        cost=_cost(native) if native else {},
        fresh=_fresh(native) if native else None,
    )


UNREADABLE = Reason(
    "UNVERIFIABLE_RESPONSE", "Pinot's answer is not in the form that it documents."
)
# Without one of these, nobody can tell whether an answer is whole.
_EVIDENCE = (
    "exceptions",
    "numServersQueried",
    "numServersResponded",
    "numGroupsLimitReached",
)


def judge(native: NativeQueryResult) -> Reason | None:
    """Find the first sign that an answer doesn't cover all the data."""
    if native.exceptions:
        codes = broker_error_codes(native.exceptions)
        said = " ".join(
            str(item.get("message"))
            for item in native.exceptions
            if isinstance(item, Mapping)
        )
        if limit := _ROW_LIMIT.search(said):
            return Reason(
                "RESOURCE_LIMIT_REACHED",
                f"The broker allows no more than {limit[1]} rows in an answer.",
                limit=int(limit[1]),
            )
        if zone := _UNKNOWN_ZONE.search(said):
            return Reason(
                "PARAMETER_INVALID", f"Pinot doesn't know the time zone {zone[1]}."
            )
        code = next((_CODES[code] for code in codes if code in _CODES), None)
        code = code or "BROKER_EXCEPTION"
        if response_size_capped(native.exceptions):
            code = "RESOURCE_LIMIT_REACHED"
        numbers = ", ".join(str(number) for number in codes)
        error = f" (error {numbers})" if numbers else ""
        return Reason(code, _MESSAGES[code].removesuffix(".") + f"{error}.")
    metadata = native.metadata
    if metadata.execution_limit_flags.get("numGroupsLimitReached"):
        return Reason(
            "NUM_GROUPS_LIMIT_REACHED",
            "There were more groups than the query may have, so some are missing or "
            "too small.",
        )
    if native.query_statistics.get("groupsTrimmed") is True:
        return Reason(
            "GROUPS_TRIMMED",
            "Pinot dropped groups before it had all their rows, so totals are too low.",
        )
    if metadata.partial_result:
        return Reason("PARTIAL_RESULT", "Pinot says that its result is partial.")
    queried, responded = metadata.servers_queried, metadata.servers_responded
    if queried is not None and responded is not None and responded < queried:
        return Reason(
            "SERVERS_MISSING", f"Only {responded} of {queried} servers answered."
        )
    if metadata.execution_limit_reached:
        return Reason("EARLY_TERMINATION", "Pinot stopped before it had read all rows.")
    if left_out := native.query_statistics.get("numSegmentsPrunedInvalid"):
        # Before 1.4, Pinot skips a segment without one of the columns.
        return Reason(
            "PARTIAL_RESULT",
            f"Pinot left out {left_out} segments that lack a column. They need a "
            "reload.",
        )
    said = native.raw_response
    if not native.columns or any(said.get(name) is None for name in _EVIDENCE):
        return UNREADABLE
    return None


def _fresh(native: NativeQueryResult) -> int | None:
    """Return the time up to which all stream partitions of the table were read."""
    statistics = native.query_statistics
    fresh = statistics.get("minConsumingFreshnessTimeMs")
    consuming = statistics.get("numConsumingSegmentsQueried")
    if type(fresh) is int and type(consuming) is int and consuming and fresh > 0:
        return fresh
    return None


def _cost(native: NativeQueryResult) -> dict[str, int]:
    names = {
        "numDocsScanned": "docs_scanned",
        "timeUsedMs": "time_ms",
        # What an agent is told, to judge how much a query read.
        "numEntriesScannedInFilter": "entries_scanned_in_filter",
        "numEntriesScannedPostFilter": "entries_scanned_post_filter",
        "numSegmentsProcessed": "segments_processed",
        "totalDocs": "total_docs",
    }
    return {
        name: value
        for key, name in names.items()
        if type(value := native.query_statistics.get(key)) is int
    }


class WaitTimeout(TimeoutError):
    """The load that a caller waited for did not end before its deadline."""


class _Entry[V]:
    """A value, until when it is good, and a lock for whoever loads it.

    ``error`` is why the load failed, for those who waited for it.
    """

    def __init__(self) -> None:
        self.lock = Lock()
        self.held: tuple[V, float] | None = None
        self.error: Exception | None = None


class Cache[K: Hashable, V]:
    """Values that are kept for a while. Only one caller at a time loads each."""

    def __init__(self, seconds: float, size: int = 1000) -> None:
        """Keep up to ``size`` values for a number of seconds."""
        self._seconds, self._size = seconds, size
        self._entries: dict[K, _Entry[V]] = {}
        self._lock = Lock()

    def get(
        self,
        key: K,
        load: Callable[[], V],
        keep: bool = False,
        until: float | None = None,
    ) -> V:
        """Return a value, and load it if there is none or it is too old.

        If a load fails, everyone who waited for it gets its error, because trying one
        after the other could take minutes. With ``keep``, an old value is better than
        waiting for a new one, unless it has expired, and always better than the error
        of a failed load. After a failure there is a minute without a new try.

        Waiting for another loader ends at ``until``, on the monotonic clock, with a
        ``WaitTimeout``. The load of this caller is bounded by its own queries.
        """
        with self._lock:
            entry = self._entries.pop(key, None) or _Entry[V]()
            while len(self._entries) >= self._size:
                del self._entries[next(iter(self._entries))]
            self._entries[key] = entry
        held = entry.held
        if held and time.monotonic() < held[1]:
            return held[0]
        old = held if keep else None
        waits = old is None or old[1] == -math.inf
        if waits and until is not None:
            if not entry.lock.acquire(timeout=max(0.0, until - time.monotonic())):
                raise WaitTimeout(f"The load of {key} did not end in time.")
        elif not entry.lock.acquire(blocking=waits):
            return old[0]  # type: ignore[index]
        try:
            held = entry.held
            if held and time.monotonic() < held[1]:
                return held[0]
            if entry.error:
                raise entry.error
            try:
                value = load()
            except Exception as error:
                if old is None:
                    # Whoever comes later gets a new entry, and so tries again.
                    entry.error = error
                    self.drop(key)
                    raise
                logger.warning("Using old facts of %s, since reading them failed", key)
                entry.held = old[0], time.monotonic() + min(60, self._seconds)
                return old[0]
            entry.held = value, time.monotonic() + self._seconds
            return value
        finally:
            entry.lock.release()

    def drop(self, key: K) -> None:
        """Forget a value."""
        with self._lock:
            self._entries.pop(key, None)

    def expire(self, key: K) -> None:
        """Load a value again next time, because something in it is wrong by now."""
        with self._lock:
            entry = self._entries.get(key)
            if entry and entry.held:
                entry.held = entry.held[0], -math.inf

    def drop_old(self) -> None:
        """Forget every value that is too old, unless a new one is being loaded."""
        with self._lock:
            now = time.monotonic()
            self._entries = {
                key: entry
                for key, entry in self._entries.items()
                if not entry.held or now < entry.held[1] or entry.lock.locked()
            }
