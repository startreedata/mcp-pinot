"""Evidence used by the tenant proof. See docs/tenant-proof.md."""

from collections.abc import Mapping
from dataclasses import dataclass
import json
from pathlib import Path
import re
import time
from typing import Any

from pinotdb import NativeQueryResult
from sqlglot import exp

from .config import PinotConfig
from .semantic.engine import judge
from .semantic.model import Model
from .semantic.physical import quote, read_table
from .semantic.timeline import DAY
from .sql_text import _parse_select

FLOORS = {"pinot": (1, 6, 1), "startree": (0, 20, 0)}


def version(value: object) -> tuple[int, int, int] | None:
    """Only stable, explicitly identified releases can satisfy a version floor."""
    if not isinstance(value, str):
        return None
    match = re.fullmatch(r"([0-9]+)\.([0-9]+)\.([0-9]+)", value)
    return (int(match[1]), int(match[2]), int(match[3])) if match else None


def configured_endpoint(config: PinotConfig) -> str:
    """Name the server's own broker as the inventory and a pinned list write it."""
    return f"{config.broker_scheme}://{config.broker_host}:{config.broker_port}"


def read_versions(
    config: PinotConfig,
    distribution: str,
    path: Path,
    routes: tuple[str, ...] = (),
) -> dict[str, str]:
    """Read the operator's live inventory for this controller and direct brokers.

    Pinot's controller /version describes its local jars. It says nothing about
    the brokers serving our queries, or about the StarTree Cloud release.

    Without pinned ``routes`` the inventory covers the configured broker, under
    ``broker``. With them it covers exactly those, each under ``broker <route>``.
    """
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or data.get("distribution") != distribution:
        raise ValueError("Version evidence is for a different distribution.")
    observed = data.get("observed_at")
    if type(observed) is not int or not 0 <= time.time() - observed < 60:
        raise ValueError("A fresh version inventory is required.")
    controller, brokers = data.get("controller"), data.get("brokers")
    if (
        not isinstance(controller, dict)
        or controller.get("url") != config.controller_url
    ):
        raise ValueError("The version evidence doesn't cover this controller.")
    expected = set(routes) or {configured_endpoint(config)}
    if not isinstance(brokers, dict) or set(brokers) != expected:
        raise ValueError("The inventory must cover exactly the direct brokers in use.")
    served = (
        {f"broker {route}": brokers[route] for route in routes}
        if routes
        else {"broker": brokers[configured_endpoint(config)]}
    )
    return {
        "controller": controller["version"],
        **served,
        "observed_at": str(observed),
    }


@dataclass(frozen=True)
class Window:
    """The same half-open interval for every count on a physical dataset."""

    column: str
    longest_ms: int
    fixed: tuple[int, int] | None

    @classmethod
    def load(cls, model: Model, spec: Any) -> "Window":
        """By default count the previous UTC day, within the model's limit."""
        clock = model.dataset.time
        if not clock:
            raise ValueError(f"{model.id}: the tenant proof needs a model time column.")
        limit = model.policy.max_time_range
        fixed = None
        if spec is not None:
            if not isinstance(spec, dict) or set(spec) != {"start_ms", "end_ms"}:
                raise ValueError(f"{model.id}: name start_ms and end_ms for the proof.")
            start, end = spec["start_ms"], spec["end_ms"]
            if (
                type(start) is not int
                or type(end) is not int
                or not 0 < end - start <= limit
                or end > time.time_ns() // 1_000_000
            ):
                raise ValueError(f"{model.id}: proof window exceeds policy or clock.")
            fixed = (start, end)
        return cls(clock.column, limit, fixed)

    def condition(
        self,
        name: str,
        definition: Mapping[str, Any] | None,
        tenant_key: str,
        kind: str,
    ) -> str:
        """Recheck the physical key and clock before sending any counts."""
        table = read_table(name, definition)
        if table is None:
            raise ValueError("A physical table and schema are required.")
        key, clock = table.columns.get(tenant_key), table.columns.get(self.column)
        if not key or not key.single_value or key.type != kind:
            raise ValueError("The tenant column must have the declared scalar type.")
        if not clock or not clock.single_value or not clock.clock:
            raise ValueError("The clock must be a scalar epoch column.")
        today = time.time_ns() // 1_000_000 // DAY * DAY
        start, end = self.fixed or (today - min(DAY, self.longest_ms), today)
        low, high = clock.clock.edge(start), clock.clock.edge(end)
        if low >= high:
            raise ValueError("The proof window is too short for the stored clock.")
        field = quote(self.column)
        return f"{field} >= {low} AND {field} < {high}"


@dataclass(frozen=True)
class Capacity:
    """What the broker must show it can report and return for one dataset."""

    max_rows: int
    group_by: str


def group_limit_reported(
    control: NativeQueryResult | None, limited: NativeQueryResult | None
) -> bool:
    """With numGroupsLimit=1, a query of several groups must be flagged.

    The control, without the limit, shows that there are several groups to lose.
    """
    if not control or judge(control) is not None or len(control.rows) < 2:
        return False
    if not limited or limited.exceptions:
        return False
    return limited.metadata.execution_limit_flags.get("numGroupsLimitReached") is True


def all_rows_returned(native: NativeQueryResult | None, rows: int) -> bool:
    """Require exactly this many rows of a complete answer, so nothing capped them."""
    if not native or judge(native) is not None:
        return False
    return native.metadata.completeness == "complete" and len(native.rows) == rows


def missing_parameter(error: Exception) -> bool:
    """The StarTree template renderer returns this specific HTTP error."""
    response = getattr(error, "response", None)
    if response is None or response.status_code != 400:
        return False
    try:
        data = response.json()
    except ValueError:
        return False
    return isinstance(data, dict) and data.get("code") == "RLS_PARAM_MISSING"


def rejected_set(native: NativeQueryResult | None) -> bool:
    """The SQL options gate returns a query validation error in the broker body."""
    if not native or native.rows or len(native.exceptions) != 1:
        return False
    error = native.exceptions[0]
    return error.get("errorCode") == 700 and (
        "Query options are not allowed in the SQL" in str(error.get("message", ""))
    )


def _pruned(native: NativeQueryResult) -> bool:
    meta = native.metadata
    return (
        meta.servers_queried == meta.servers_responded == 0
        and meta.unknown_reasons == ["no_server_execution_attested"]
        and native.raw_response.get("rlsFiltersApplied") is False
        and judge(native) is None
    )


def count(native: NativeQueryResult | None, *, crossed: bool = False) -> int | None:
    """Require a complete, exact single count, including evidence of server work."""
    if not native or judge(native) is not None:
        return None
    if native.column_types != ["LONG"] or len(native.rows) != 1:
        return None
    row = native.rows[0]
    if len(row) != 1 or type(row[0]) is not int or row[0] < 0:
        return None
    if crossed and row[0] == 0 and _pruned(native):
        return 0
    return row[0] if native.metadata.completeness == "complete" else None


def empty_input(native: NativeQueryResult, sql: str) -> bool:
    """Allow only a proven zero-server empty page or a plain COUNT(*) of zero."""
    if not _pruned(native):
        return False
    if not native.rows:
        return True
    if count(native, crossed=True) != 0:
        return False
    try:
        select = _parse_select(sql)
    except ValueError:
        return False
    if len(select.expressions) != 1 or select.args.get("group"):
        return False
    item = select.expressions[0].unalias()
    return (
        isinstance(item, exp.Anonymous)
        and item.name.upper() == "COUNT"
        and len(item.expressions) == 1
        and isinstance(item.expressions[0], exp.Star)
    )
