"""An opt-in time budget for one agent call, shared by every query that it makes."""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
import time as clock

# What a whole call may take, and what one statement of it may take, in milliseconds.
TOTAL_MS, STATEMENT_MS = 4500, 4000


@dataclass(frozen=True, slots=True)
class Budget:
    """The time of one call, on the monotonic clock. ``deadline`` is in seconds."""

    deadline: float
    statement_ms: int = STATEMENT_MS

    def left_ms(self) -> int:
        """Return the milliseconds until the end of the call, and 0 after that."""
        return max(0, int((self.deadline - clock.monotonic()) * 1000))

    def is_late(self, started: float, timeout_ms: int) -> bool:
        """Tell whether a statement that began at ``started`` ended too late.

        A broker can ignore the timeout it was given, so this looks at the clock. That
        timeout is the one that was sent, which can be lower than the limits here.
        """
        now = clock.monotonic()
        return now > self.deadline or (now - started) * 1000 > timeout_ms


_current: ContextVar[Budget | None] = ContextVar("agent_budget", default=None)


@contextmanager
def agent_budget() -> Iterator[Budget]:
    """Give the semantic calls inside this block one budget for all they run.

    Enter it once per invocation. Inside another one, the outer budget stays.
    """
    outer = _current.get()
    if outer is not None:
        yield outer
        return
    budget = Budget(clock.monotonic() + TOTAL_MS / 1000)
    token = _current.set(budget)
    try:
        yield budget
    finally:
        _current.reset(token)


def current() -> Budget | None:
    """Return the budget of the call that is being served, if it has one."""
    return _current.get()


def is_agent() -> bool:
    """Tell whether the call has a budget. That is the agent profile.

    Only there do the budgets for the SQL of the owners apply, and costs are reported.
    """
    return _current.get() is not None


def cap(deadline: float) -> float:
    """Return a deadline, or that of the call if it comes first."""
    budget = _current.get()
    return deadline if budget is None else min(deadline, budget.deadline)
