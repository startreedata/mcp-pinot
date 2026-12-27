"""Admit an agent call only if its audit record can be written, and describe it.

Tenant mode keeps a bounded number of calls in flight between admission and the end
of their audit record. When every slot is taken, a new call is refused with
RETRY_LATER instead of running unaudited. A slot is given back only after the record
was handed to the log, also when the call or the logging fails. The records go to the
server's usual log, as before.

``Subject`` is what a record says about what was asked. It only takes ids that the
approved model defines and times that the server computed, never what a caller wrote.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from threading import BoundedSemaphore

# Calls in flight, each with a record still to write.
DEFAULT_SLOTS = 64
RETRY_LATER = (
    "RETRY_LATER: the server can't record this call now, so it didn't run it. "
    "Try again later."
)


class AuditFull(Exception):
    """Every slot is taken, so the call isn't admitted."""


class AuditSlots:
    """A fixed number of slots for calls whose audit record isn't written yet."""

    def __init__(self, slots: int = DEFAULT_SLOTS) -> None:
        """Allow ``slots`` calls at once."""
        if slots < 1:
            raise ValueError("Audit slots must be at least 1.")
        self.slots = slots
        self._free = BoundedSemaphore(slots)

    @contextmanager
    def admitted(self) -> Iterator[None]:
        """Hold one slot for the block, which must end with the call's record.

        Raises ``AuditFull`` without waiting if none is free.
        """
        if not self._free.acquire(blocking=False):
            raise AuditFull(RETRY_LATER)
        try:
            yield
        finally:
            self._free.release()


@dataclass(slots=True)
class Subject:
    """What one call was about. A field that isn't known stays empty."""

    model: str = ""
    metrics: tuple[str, ...] = ()
    verified_query: str = ""
    cost_class: str = ""
    as_of: str = ""


_subject: ContextVar[Subject | None] = ContextVar("agent_subject", default=None)


@contextmanager
def describing() -> Iterator[Subject]:
    """Collect what one call was about."""
    subject = Subject()
    token = _subject.set(subject)
    try:
        yield subject
    finally:
        _subject.reset(token)


def subject() -> Subject | None:
    """Return the subject of the call that is being served."""
    return _subject.get()
