"""What the last replays showed of each verified query, shared with running servers.

A scheduled replay writes one small file, and a server that is started with it holds
back every verified query whose answer was wrong. The file holds ids, hashes, counts and
times, never rows, parameters, SQL or the ids of cases.

A verdict belongs to one query of one build of a model (its version and hash) on one
target. Only two things change it: an answer that differs from what the owner checked,
and a later replay in which every case of that query matched. An outage, a run that
broke off, a run with fewer cases and a run without one of the cases that failed, as it
was then, leave it as it is, so they can't clear a mismatch.
Runs are ordered by a number that each takes when it starts, not by a clock, so a slow
run that ends late can't undo what a newer one found. A newer match only speaks for the
cases it ran, so a mismatch that a slow run found in another case still counts.
"""

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
import errno
import json
import logging
import os
from pathlib import Path
import sys
import tempfile
from threading import Lock
import time
from typing import Annotated, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
)

from .model import Model

logger = logging.getLogger("mcp-pinot.semantic")

FORMAT = "pinot.semantic.replay-state/v1"
MISMATCH = "its answer no longer matches what its owner checked"
OVERDUE = "no recent replay shows that it still matches what its owner checked"
_MOST_BYTES = 4_000_000
# How many builds of a query keep a verdict that it matched. Mismatches are all kept.
_BUILDS = 8
# How long a server trusts its last look at the file.
_LOOK_SECONDS = 1.0
# How often Windows is asked again for a lock, or to replace a file that is being read.
_RETRY_SECONDS = 0.05
_REPLACE_TRIES = 40

type Verdict = Literal["matched", "mismatched", "inconclusive"]
# The model, its version and hash, and the query.
type Key = tuple[str, str, str, str]

_Name = Annotated[str, StringConstraints(min_length=1, max_length=200)]
# The hash of what a case asked and expected.
_Signature = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]


def _valid_instant(value: str) -> str:
    """Reject invalid calendar dates before accepting a state file."""
    datetime.fromisoformat(value)
    return value


_Instant = Annotated[
    str,
    StringConstraints(pattern=r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$"),
    AfterValidator(_valid_instant),
]


class StateError(ValueError):
    """A file of evidence that can't be used, or that isn't for this server."""


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class Record(_Strict):
    """The last conclusive verdict on one verified query of one build of a model."""

    model: _Name
    version: _Name
    hash: _Name
    query: _Name
    verdict: Literal["matched", "mismatched"]
    # The run that said so, how many cases with rows it had, and when it started.
    run: int = Field(ge=1)
    cases: int = Field(ge=1)
    checked_at: _Instant
    # When the current verdict was first given.
    since: _Instant
    # The cases that failed since the last match. All have to match to clear it.
    unresolved: list[_Signature] = Field(default_factory=list)
    # The cases that matched in run ``run``. An older run can't call them wrong.
    covered: list[_Signature] = Field(default_factory=list)

    @property
    def key(self) -> Key:
        """What the verdict is about."""
        return self.model, self.version, self.hash, self.query


class Scope(_Strict):
    """Where the queries ran. Evidence from one place says nothing about another."""

    target: _Name
    database: str = Field(max_length=200)


class State(_Strict):
    """All that a file of evidence says."""

    format: Literal["pinot.semantic.replay-state/v1"] = "pinot.semantic.replay-state/v1"
    scope: Scope
    # The number of the last run that started, and of the last with a verdict on all.
    started: int = Field(ge=0)
    finished: int = Field(ge=0)
    finished_at: _Instant | None = None
    records: list[Record] = Field(default_factory=list)


@dataclass(frozen=True, slots=True)
class Tested:
    """What one run found out about one verified query, over ``cases`` with rows."""

    verdict: Verdict
    cases: int
    # Of the cases that failed if it is a mismatch, of those that matched if not.
    signatures: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True)
class Run:
    """A replay that has started, by its number."""

    number: int
    at: str


def key_of(model: Model, query: str) -> Key:
    """Name a verified query of a build of a model."""
    return model.id, model.version, model.hash, query


def scope_of(target: str, database: str) -> Scope:
    """Name where queries run. No database is Pinot's default one."""
    try:
        return Scope(target=target, database=database or "default")
    except ValidationError:
        raise StateError("name the target in 1 to 200 characters") from None


def read_state(path: Path, scope: Scope | None = None) -> State:
    """Read a file of evidence. Raises StateError if it isn't one, or of elsewhere."""
    try:
        with path.open("rb") as file:
            data = file.read(_MOST_BYTES + 1)
    except OSError as error:
        why = error.strerror or type(error).__name__
        raise StateError(f"the replay evidence can't be read: {why}") from None
    if len(data) > _MOST_BYTES:
        raise StateError(f"the replay evidence has more than {_MOST_BYTES} bytes")
    try:
        state = State.model_validate_json(data)
    except ValidationError:
        raise StateError(
            f"the replay evidence isn't a file of the format {FORMAT}"
        ) from None
    keys = {record.key for record in state.records}
    if len(keys) < len(state.records):
        raise StateError("the replay evidence has a verified query twice")
    newest = max((record.run for record in state.records), default=0)
    if max(newest, state.finished) > state.started:
        raise StateError("the replay evidence has a run that never started")
    if scope is not None and state.scope != scope:
        raise StateError(
            f"the replay evidence is of target {state.scope.target}, database "
            f"{state.scope.database}, and not of {scope.target}, {scope.database}"
        )
    return state


def create_state(path: Path, scope: Scope) -> None:
    """Start a file without evidence. An existing file is never replaced."""
    text = _text(State(scope=scope, started=0, finished=0))
    path.parent.mkdir(parents=True, exist_ok=True)
    with locked(path):
        if path.exists():
            raise StateError("the replay evidence exists already, so it isn't started")
        replace_file(path, text)


def start_run(path: Path, scope: Scope) -> Run:
    """Take the next number, before any query runs."""
    with locked(path):
        state = read_state(path, scope)
        number = state.started + 1
        replace_file(path, _text(state.model_copy(update={"started": number})))
    return Run(number, instant())


def finish_run(
    path: Path, scope: Scope, run: Run, tested: Mapping[Key, Tested]
) -> State:
    """Add what a run found to what is known by now, in one step."""
    with locked(path):
        state = read_state(path, scope)
        if run.number > state.started:
            raise StateError("the replay evidence was replaced during the run")
        records = {record.key: record for record in state.records}
        for key, found in tested.items():
            if new := _next(records.get(key), key, found, run):
                records[key] = new
        update: dict[str, object] = {"records": _kept(records)}
        is_whole = tested and all(
            found.verdict != "inconclusive" for found in tested.values()
        )
        if is_whole and run.number > state.finished:
            update |= {"finished": run.number, "finished_at": instant()}
        state = state.model_copy(update=update)
        replace_file(path, _text(state))
    return state


def _next(old: Record | None, key: Key, found: Tested, run: Run) -> Record | None:
    """Return the record that a run leads to, or None if the old one stays."""
    if found.verdict == "inconclusive" or found.cases < 1:
        return None
    wrong = old is not None and old.verdict == "mismatched"
    if old and run.number <= old.run:
        if found.verdict != "mismatched":
            return None
        # The newer run must meet the same case count in either finish order.
        # Don't credit its signatures once a larger failing run is known.
        covered = old.covered if old.cases >= found.cases else []
        unproven = found.signatures.difference(covered)
        if found.signatures and not unproven:
            return None
        both = sorted(unproven.union(old.unresolved))
        # Keep the newer run number so that later runs stay in order.
        return old.model_copy(
            update={
                "verdict": "mismatched",
                "since": old.since if wrong else run.at,
                "unresolved": both,
                "covered": covered,
                "cases": max(found.cases, old.cases) if wrong else found.cases,
            }
        )
    is_cleared = old and wrong and found.verdict == "matched"
    # The case that failed may be the one that was taken out or changed.
    if (
        old
        and is_cleared
        and (found.cases < old.cases or not found.signatures >= set(old.unresolved))
    ):
        return None
    model, version, digest, query = key
    is_same = old is not None and old.verdict == found.verdict
    cases = found.cases
    unresolved: set[str] = set()
    if found.verdict == "mismatched":
        unresolved |= found.signatures
        if old and wrong:
            cases = max(cases, old.cases)
            unresolved |= set(old.unresolved)
    return Record(
        model=model,
        version=version,
        hash=digest,
        query=query,
        verdict=found.verdict,
        run=run.number,
        cases=cases,
        checked_at=run.at,
        since=old.since if old and is_same else run.at,
        unresolved=sorted(unresolved),
        covered=sorted(found.signatures) if found.verdict == "matched" else [],
    )


def _kept(records: Mapping[Key, Record]) -> list[Record]:
    """Leave out old builds that matched. Nothing that was wrong is ever left out."""
    builds: dict[tuple[str, str], int] = {}
    kept = []
    for record in sorted(records.values(), key=lambda item: -item.run):
        name = record.model, record.query
        builds[name] = builds.get(name, 0) + 1
        if record.verdict == "mismatched" or builds[name] <= _BUILDS:
            kept.append(record)
    return sorted(kept, key=lambda item: item.key)


def held_back(records: Mapping[Key, Record], model: Model) -> dict[str, Record]:
    """Name the verified queries of a model that must not answer, with the evidence.

    A build that was never replayed is held if the newest verdict on another build of
    the query is a mismatch. So a new version is no way around it until it is replayed.
    """
    others: dict[str, Record] = {}
    for record in records.values():
        if record.model == model.id and (
            record.query not in others or record.run > others[record.query].run
        ):
            others[record.query] = record
    found = {}
    for query in model.verified_queries:
        newest = records.get(key_of(model, query.id)) or others.get(query.id)
        if newest and newest.verdict == "mismatched":
            found[query.id] = newest
    return found


class Evidence:
    """The evidence of one target as a running server sees it.

    It looks at the file again at most once a second. A file that is gone, broken or of
    another target changes nothing: what is held stays held. A verdict only changes for
    a newer run, not because a file no longer mentions it. A file with fewer runs than
    one seen before is an old one, which can't clear anything.

    With ``max_age``, a query also doesn't answer unless this build of it matched in a
    replay that started no longer ago than that. So a replay that stops running, or a
    file that can't be read anymore, holds queries back after a while.
    """

    def __init__(
        self,
        path: Path,
        scope: Scope,
        look_seconds: float = _LOOK_SECONDS,
        *,
        max_age: timedelta | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        """Read the file. Raises StateError if it can't be used now."""
        self._path, self._scope, self._wait = path, scope, look_seconds
        self._max_age, self._clock = max_age, clock
        # The builds of queries that were last found to be overdue, for the log.
        self._overdue: set[Key] = set()
        self._lock = Lock()
        self._records: dict[Key, Record] = {}
        self._trouble = ""
        # The most runs that a file has had.
        self._runs = 0
        self._seen = self._stamp()
        self._next = time.monotonic() + look_seconds
        self._take(read_state(path, scope))

    def held(self, model: Model) -> dict[str, str]:
        """Name the verified queries that must not answer now, each with why."""
        with self._lock:
            if time.monotonic() >= self._next:
                self._look()
                self._next = time.monotonic() + self._wait
            records = self._records
        found = dict.fromkeys(held_back(records, model), MISMATCH)
        if self._max_age is not None:
            for query in model.verified_queries:
                if query.id not in found and self._is_overdue(records, model, query.id):
                    found[query.id] = OVERDUE
        return found

    def _is_overdue(
        self, records: Mapping[Key, Record], model: Model, query: str
    ) -> bool:
        """Tell whether this build of a query lacks a recent enough match."""
        key = key_of(model, query)
        record = records.get(key)
        is_overdue = record is None or (
            self._max_age is not None
            and not timedelta()
            <= self._clock() - datetime.fromisoformat(record.checked_at)
            <= self._max_age
        )
        with self._lock:
            if not is_overdue:
                self._overdue.discard(key)
            elif key not in self._overdue:
                self._overdue.add(key)
                logger.warning(
                    "Verified query %s of %s@%s is held back: %s (last match: %s)",
                    query,
                    model.id,
                    model.version,
                    OVERDUE,
                    record.checked_at if record else "none",
                )
        return is_overdue

    def _stamp(self) -> tuple[int, int, int] | None:
        try:
            found = self._path.stat()
        except OSError:
            return None
        return found.st_ino, found.st_mtime_ns, found.st_size

    def _look(self) -> None:
        # Before the file is read, so that a change in between is seen next time.
        stamp = self._stamp()
        if stamp is not None and stamp == self._seen:
            return
        try:
            state = read_state(self._path, self._scope)
        except StateError as error:
            if str(error) != self._trouble:
                self._trouble = str(error)
                logger.error("Replay evidence stays as it was: %s", error)
            return
        self._seen, self._trouble = stamp, ""
        self._take(state)

    def _take(self, state: State) -> None:
        is_old = state.started < self._runs
        if is_old:
            logger.error(
                "Replay evidence is older than what was read before: %d runs, not %d",
                state.started,
                self._runs,
            )
        self._runs = max(self._runs, state.started)
        known = dict(self._records)
        for record in state.records:
            old = known.get(record.key)
            is_wrong = record.verdict == "mismatched"
            # A slow run can turn a match into a mismatch under the same number.
            is_late = (
                old is not None
                and record.run == old.run
                and old.verdict == "matched"
                and is_wrong
            )
            # An old file may still hold back, by a run newer than what is known.
            if (old and record.run <= old.run and not is_late) or (
                is_old and not is_wrong
            ):
                continue
            known[record.key] = record
            if old is None or old.verdict != record.verdict or is_wrong:
                if is_wrong:
                    logger.warning(
                        "Verified query %s of %s@%s is held back: %s (since %s)",
                        record.query,
                        record.model,
                        record.version,
                        MISMATCH,
                        record.since,
                    )
                elif old:
                    logger.warning(
                        "Verified query %s of %s@%s matches again (replay %d)",
                        record.query,
                        record.model,
                        record.version,
                        record.run,
                    )
        # A new dictionary, because others may be reading the old one.
        self._records = known


def instant(seconds: float | None = None) -> str:
    """Write a time, or now, as the files here do."""
    at = datetime.now(UTC) if seconds is None else datetime.fromtimestamp(seconds, UTC)
    return at.strftime("%Y-%m-%dT%H:%M:%SZ")


def _text(state: State) -> str:
    text = json.dumps(state.model_dump(), indent=2, sort_keys=True) + "\n"
    if len(text.encode("utf-8")) > _MOST_BYTES:
        raise StateError(f"writing replay evidence would exceed {_MOST_BYTES} bytes")
    return text


@contextmanager
def locked(path: Path, *, wait: bool = True) -> Iterator[None]:
    """Keep other writers of a file out, by a lock on a file next to it.

    The system lets go of the lock if the process ends. Without ``wait``, it raises
    BlockingIOError if another writer is there.
    """
    try:
        file = path.with_name(f".{path.name}.lock").open("a")
    except OSError as error:
        why = error.strerror or type(error).__name__
        raise StateError(f"{path.name} can't be written: {why}") from None
    with file, _exclusive(file.fileno(), wait):
        yield


@contextmanager
def _exclusive(handle: int, wait: bool) -> Iterator[None]:
    """Hold the lock of an open lock file."""
    if sys.platform == "win32":
        import msvcrt

        # A lock starts where the file stands, so every writer goes to its first byte.
        os.lseek(handle, 0, os.SEEK_SET)
        while True:
            try:
                # LK_LOCK gives up after ten tries, so the waiting is done here.
                msvcrt.locking(handle, msvcrt.LK_NBLCK, 1)
                break
            except OSError as error:
                if error.errno not in (errno.EACCES, errno.EDEADLK):
                    raise
                if not wait:
                    raise BlockingIOError(error.errno, error.strerror) from None
            time.sleep(_RETRY_SECONDS)
        try:
            yield
        finally:
            os.lseek(handle, 0, os.SEEK_SET)
            msvcrt.locking(handle, msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(handle, fcntl.LOCK_EX | (0 if wait else fcntl.LOCK_NB))
        yield


def replace_file(path: Path, text: str) -> None:
    """Write a file in one step, so that a reader sees the old or the new one."""
    handle, name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(handle, "w", encoding="utf-8", newline="\n") as file:
            file.write(text)
            file.flush()
            os.fsync(file.fileno())
        # The server can run as another user than the replay.
        os.chmod(name, path.stat().st_mode & 0o777 if path.exists() else 0o644)
        _replace(name, path)
    except BaseException:
        Path(name).unlink(missing_ok=True)
        raise


def _replace(source: str, path: Path) -> None:
    """Put a file in the place of another one.

    Windows refuses while somebody, such as a server, reads the old file.
    """
    tries = _REPLACE_TRIES if sys.platform == "win32" else 1
    for left in reversed(range(tries)):
        try:
            os.replace(source, path)
            return
        except PermissionError:
            if not left:
                raise
        time.sleep(_RETRY_SECONDS)
