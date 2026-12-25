"""Admit an agent call only if its audit record can be written.

Tenant mode keeps a bounded number of calls in flight between admission and the end
of their audit record. When every slot is taken, a new call is refused with
RETRY_LATER instead of running unaudited. A slot is given back only after the record
was handed to the log, also when the call or the logging fails. The records go to the
server's usual log, as before.
"""

from collections.abc import Iterator
from contextlib import contextmanager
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
