"""What holds for one agent call, shared by every query that it makes.

That is its time budget, and the cost classes that its caller may run.
"""

from collections.abc import Collection, Iterator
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


COST_CLASSES = frozenset("ABC")


@dataclass(slots=True)
class CostScope:
    """The cost classes of one caller, and what admission found, for the audit.

    ``model`` and ``predicted`` are of the last statement that was forecast.
    """

    allowed: frozenset[str]
    model: str = ""
    predicted: str = ""


_costs: ContextVar[CostScope | None] = ContextVar("agent_costs", default=None)


@contextmanager
def cost_scope(allowed: Collection[str]) -> Iterator[CostScope]:
    """Narrow the cost classes of every model to some, for the calls in this block.

    Inside another scope, only classes that both allow are left. The outer scope then
    also gets what admission found here, so that an audit around it still says it.
    """
    outer = _costs.get()
    narrowed = frozenset(allowed)
    scope = CostScope(narrowed if outer is None else narrowed & outer.allowed)
    token = _costs.set(scope)
    try:
        yield scope
    finally:
        _costs.reset(token)
        if outer is not None and scope.predicted:
            outer.model, outer.predicted = scope.model, scope.predicted


def costs() -> CostScope | None:
    """Return the cost scope of the call that is being served, if it has one."""
    return _costs.get()
