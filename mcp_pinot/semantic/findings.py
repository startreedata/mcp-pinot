"""What the layer has to say about a request besides its numbers."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

Retry = Literal["fix_request", "do_not_retry", "retry_later"]

# The steps to one place in a request, such as ("filters", 0, "values", 2).
type Path = tuple[str | int, ...]

# What the caller can do about each refusal.
RETRY: Mapping[str, Retry] = {
    "INVALID_REQUEST": "fix_request",
    "INVALID_HANDLE": "fix_request",
    "METRIC_NOT_MODELED": "fix_request",
    "DIMENSION_NOT_MODELED": "fix_request",
    "QUERY_NOT_MODELED": "fix_request",
    "PARAMETER_INVALID": "fix_request",
    "MV_SEMANTICS_REQUIRED": "fix_request",
    "TIME_RANGE_TOO_LARGE": "fix_request",
    "GRAIN_WINDOW_EXCEEDED": "fix_request",
    "GROUP_BUDGET_EXCEEDED": "fix_request",
    "COST_CLASS_NOT_ALLOWED": "fix_request",
    "SKETCH_STATE_EXCEEDED": "fix_request",
    "EXACTNESS_UNAVAILABLE": "fix_request",
    "NUM_GROUPS_LIMIT_REACHED": "fix_request",
    "GROUPS_TRIMMED": "do_not_retry",
    "RESOURCE_LIMIT_REACHED": "fix_request",
    "EARLY_TERMINATION": "fix_request",
    "NOT_FOUND_OR_NOT_PERMITTED": "fix_request",
    "VALUE_EXPOSURE_DISABLED": "fix_request",
    "COLUMN_NOT_PERMITTED": "do_not_retry",
    "ACCESS_DENIED": "do_not_retry",
    "TABLE_DISABLED": "do_not_retry",
    "STALE_MODEL": "do_not_retry",
    "UNVERIFIABLE_RESPONSE": "do_not_retry",
    "INTERNAL_ERROR": "do_not_retry",
    "DATA_NOT_READY": "retry_later",
    "PARTIAL_RESULT": "retry_later",
    "SERVERS_MISSING": "retry_later",
    "BROKER_UNAVAILABLE": "retry_later",
    "CHECK_TIMEOUT": "retry_later",
    "TIMEOUT": "fix_request",
    "BROKER_EXCEPTION": "do_not_retry",
    # Tenant mode: the startup proof hasn't passed, or a statement lost a lock.
    "MODEL_UNAVAILABLE": "retry_later",
    "RLS_NOT_CONFIRMED": "do_not_retry",
    "TENANT_PREDICATE_UNVERIFIED": "do_not_retry",
}


@dataclass(frozen=True, slots=True)
class Reason:
    """Why something was refused, or why an answer is incomplete."""

    code: str
    message: str
    limit: int | str | None = None
    requested: int | str | None = None


@dataclass(frozen=True, slots=True)
class Choice:
    """A value that would settle an open question."""

    value: Any
    description: str = ""


@dataclass(frozen=True, slots=True)
class OpenItem:
    """A question that only the caller can answer, with the choices.

    A choice settles it when its value is put at ``path`` in the request.
    """

    code: str
    path: Path
    question: str
    choices: Sequence[Choice] = ()


@dataclass(slots=True)
class Findings:
    """Everything found on the way to an answer."""

    reasons: list[Reason] = field(default_factory=list)
    open_items: list[OpenItem] = field(default_factory=list)
    assumptions: list[str] = field(default_factory=list)
    notices: list[str] = field(default_factory=list)

    @property
    def stop(self) -> bool:
        """Tell whether the request can't run as it is."""
        return bool(self.reasons or self.open_items)

    def refuse(
        self,
        code: str,
        message: str,
        limit: int | str | None = None,
        requested: int | str | None = None,
    ) -> None:
        """Add a reason not to run the request."""
        reason = Reason(code, message, limit, requested)
        if reason not in self.reasons:
            self.reasons.append(reason)

    def ask(
        self,
        code: str,
        path: Path,
        question: str,
        choices: Sequence[Choice] = (),
    ) -> None:
        """Add a question to the caller."""
        self.open_items.append(OpenItem(code, path, question, choices))

    def assume(self, text: str) -> None:
        """Record how something in the request was read."""
        if text not in self.assumptions:
            self.assumptions.append(text)

    def notice(self, text: str) -> None:
        """Record something that the reader of the numbers has to know."""
        if text not in self.notices:
            self.notices.append(text)
