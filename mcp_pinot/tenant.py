"""Opt-in tenant mode of the agent profile: two locks on every row of a tenant.

``mcp-pinot --agent-profile ... --agent-tenants tenants.json`` lets callers of
other organisations ask the approved models, each only for the rows of its own
tenant. It needs OAuth over HTTP, and nothing in a call can choose the tenant:

* A server-owned binding maps a verified token, by its issuer and its subject or one
  scalar claim, to one tenant. A token from a tenant issuer that matches no binding,
  or more than one, gets nothing, and never falls back to the internal policy.
* Each tenant has its own Pinot credential, which the broker gives a row filter, and
  optionally a URL parameter that the server sets for a templated filter. No tenant
  shares a credential with another one or with the server.
* Every statement that the layer sends for a tenant goes through ``TenantPinot``.
  It puts the tenant predicate into the outer WHERE, reads the statement back to
  prove that the predicate holds for every row, and refuses what it can't prove.
  The broker must report ``rlsFiltersApplied: true``, or no row is used.
* At load and every ten minutes a proof runs on two canary tenants against the real
  broker: their counts under their own credentials equal the server's counts with
  the predicate, another canary's rows can't be seen, a missing URL parameter and a
  SET statement fail, and Pinot is at least the configured version. With the first
  canary, the broker must also flag numGroupsLimit=1 and return max_rows + 1 rows.
  Until it passes, tenants get ``MODEL_UNAVAILABLE``.

Tenants get no SQL tool, no raw SQL, no table-wide statistics and no shared caches.
docs/tenant-mode.md says how to stage it. Passing these checks against a staging
broker is evidence for a review, not a certification.
"""

from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from functools import partial
import hmac
import itertools
import json
import logging
import os
from pathlib import Path
import re
from threading import Event, Lock, Thread
import time
from typing import Any, Literal, Protocol
from uuid import uuid4

from fastmcp.server.auth.auth import AccessToken
from pinotdb import NativeQueryResult
from sqlglot import exp

from . import tenant_proof as proof
from .pinot_client import PinotClient
from .semantic.deadlines import COST_CLASSES
from .semantic.engine import _FIXED_OPTIONS, Refused
from .semantic.findings import Reason
from .semantic.model import Model
from .semantic.physical import quote
from .sql_text import _parse_select, _tokens

logger = logging.getLogger("mcp-pinot")

FORMAT = "mcp-pinot.tenants/v1"
TENANT, INTERNAL = "tenant", "internal"
# The static token is one shared credential, which can never be a tenant.
_STATIC_CLIENT = "mcp-static-client"
_NAME = re.compile(r"[a-z][a-z0-9_-]{0,63}")
_COLUMN = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")
_PARAMETER = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")
_CLAIM = re.compile(r"[A-Za-z_][A-Za-z0-9_.:-]{0,127}")
_TEXT_VALUE = re.compile(r"[A-Za-z0-9._:-]{1,128}")
_ENV = re.compile(r"[A-Z_][A-Z0-9_]{0,127}")
# Claims that say who signed a token or for whom, never which tenant it is.
_RESERVED_CLAIMS = {"iss", "sub", "aud", "exp", "iat", "nbf", "jti", "scope", "scp"}
_MOST_TENANTS, _MOST_BINDINGS = 10_000, 100_000
# Every route adds queries to the proof, which must finish within its lifetime.
_MOST_ROUTES = 16
# One spelling per broker: lower case, an explicit port, and no path or login.
_ENDPOINT = re.compile(r"https?://[a-z0-9_-]+(?:\.[a-z0-9_-]+)*:([1-9][0-9]{0,4})")
PROOF_SECONDS = 600
_PROOF_TIMEOUT_MS = 10_000
# What the broker never answers for a tenant: only its row filter decides.
_FORBIDDEN_WORDS = {"JOIN", "UNION", "INTERSECT", "EXCEPT", "WITH", "SET", "OPTION"}
_AFTER_WHERE = {"GROUP", "HAVING", "ORDER", "LIMIT"}


class TenantError(ValueError):
    """The tenant configuration can't be used, so the server doesn't start."""


class PredicateError(ValueError):
    """A statement can't be shown to carry its tenant predicate, so it isn't sent."""


# The binding.


@dataclass(frozen=True, slots=True)
class TenantColumn:
    """How the rows of a tenant-bound dataset name their tenant."""

    dataset: str
    table: str
    column: str
    type: Literal["LONG", "INT", "STRING"]
    parameter: str | None = None

    def literal(self, value: int | str) -> str:
        """Write a tenant value as Pinot SQL. Values are checked at load."""
        return f"'{value}'" if self.type == "STRING" else str(int(value))

    def predicate(self, value: int | str) -> str:
        """Write the condition that keeps only the rows of one tenant."""
        return f'"{self.column}" = {self.literal(value)}'


@dataclass(frozen=True, slots=True)
class Credential:
    """Where the Pinot credential of one tenant comes from. Never the secret itself."""

    token_env: str | None = None
    token_file: str | None = None
    username_env: str | None = None
    password_env: str | None = None


@dataclass(frozen=True, slots=True)
class Tenant:
    """One tenant: its value in the tenant column, its datasets and its credential.

    A query also has to be of a class in ``allowed_cost_classes``, as well as in one
    that its model allows.
    """

    name: str
    value: int | str
    datasets: frozenset[str]
    credential: Credential
    allowed_cost_classes: frozenset[str] = COST_CLASSES


@dataclass(frozen=True, slots=True)
class Binding:
    """Map a verified token to a tenant by issuer and either subject or claim."""

    issuer: str
    tenant: str
    subject: str | None = None
    claim: str | None = None
    equals: str | None = None

    def matches(self, claims: Mapping[str, Any]) -> bool:
        """Tell whether the claims of a token from this issuer fit the binding."""
        if self.subject is not None:
            return _scalar(claims.get("sub")) == self.subject
        return self.claim is not None and _scalar(claims.get(self.claim)) == self.equals


def _scalar(value: object) -> str | None:
    """Read a claim only if it is one text or whole number. A list is no tenant."""
    if isinstance(value, bool) or not isinstance(value, str | int):
        return None
    return str(value)


@dataclass(frozen=True, slots=True)
class Match:
    """What the binding makes of a token from a tenant issuer.

    ``tenant`` is None when no binding, or more than one, fits. That caller gets
    nothing, and isn't looked up in the internal policy either.
    """

    tenant: str | None


# Statements.


def _significant(sql: str) -> list[tuple[re.Match[str], int]]:
    """List the tokens of a statement with their depth of parentheses.

    Comments, a semicolon and unbalanced parentheses are refused, since Pinot would
    read them in its own way.
    """
    try:
        tokens = list(_tokens(sql))
    except ValueError as error:
        raise PredicateError("The statement can't be read.") from error
    found: list[tuple[re.Match[str], int]] = []
    depth = 0
    for token in tokens:
        kind = token.lastgroup
        if kind == "space":
            continue
        if kind == "comment" or token[0] == ";":
            raise PredicateError("The statement has a comment or a semicolon.")
        if token[0] == ")":
            depth -= 1
            if depth < 0:
                raise PredicateError("The statement has unbalanced parentheses.")
        found.append((token, depth))
        if token[0] == "(":
            depth += 1
    if depth:
        raise PredicateError("The statement has unbalanced parentheses.")
    return found


def _word(token: re.Match[str]) -> str:
    return token[0].upper() if token.lastgroup == "word" else ""


def bind_predicate(sql: str, table: str, predicate: str) -> str:
    """Put the tenant predicate first in the outer WHERE of one plain statement.

    The statement must be one SELECT, or EXPLAIN PLAN FOR one, on ``table`` without
    an alias, a join, a subquery, a set operation, WITH, SET or OPTION. The old WHERE
    goes into parentheses after ``predicate AND``, so that no OR in it can reach past
    the predicate. Every other character stays as it was.
    """
    tokens = _significant(sql)
    words = [_word(token) for token, _ in tokens]
    if sum(word == "SELECT" for word in words) != 1:
        raise PredicateError("The statement must have exactly one SELECT.")
    if forbidden := _FORBIDDEN_WORDS.intersection(words):
        raise PredicateError(f"The statement has {sorted(forbidden)[0]}.")
    start = 3 if words[:3] == ["EXPLAIN", "PLAN", "FOR"] else 0
    if words[start : start + 1] != ["SELECT"]:
        raise PredicateError("The statement must be a SELECT.")
    outer = [index for index, (_, depth) in enumerate(tokens) if depth == 0]
    froms = [index for index in outer if words[index] == "FROM"]
    if len(froms) != 1 or froms[0] + 1 >= len(tokens):
        raise PredicateError("The statement must read one table.")
    named, _ = tokens[froms[0] + 1]
    if _unquoted(named) != table:
        raise PredicateError("The statement reads another table.")
    rest = [index for index in outer if index > froms[0] + 1]
    following = rest[0] if rest else None
    if following is not None and words[following] not in {"WHERE", *_AFTER_WHERE}:
        raise PredicateError("The table has an alias, or something else follows it.")
    clauses = [index for index in rest if words[index] in _AFTER_WHERE]
    end = tokens[clauses[0]][0].start() if clauses else len(sql)
    tail = f"\n{sql[end:]}" if end < len(sql) else ""
    if following is not None and words[following] == "WHERE":
        where = tokens[following][0].end()
        condition = sql[where:end].strip()
        if not condition:
            raise PredicateError("The statement has an empty WHERE.")
        bound = f"{sql[:where]} {predicate} AND ({condition}){tail}"
    else:
        bound = f"{sql[: named.end()]}\nWHERE {predicate}{tail}"
    return bound


def _unquoted(token: re.Match[str]) -> str:
    text = token[0]
    if token.lastgroup == "name":
        return text[1:-1].replace('""', '"')
    return text if token.lastgroup == "word" else ""


def verify_predicate(sql: str, binding: TenantColumn, value: int | str) -> None:
    """Read a bound statement back, and prove that the predicate holds for every row.

    The outer WHERE must be the predicate, or the predicate AND a parenthesised
    condition, on the one table of the dataset, with no subquery or join anywhere.
    """
    tokens = _significant(sql)
    words = [_word(token) for token, _ in tokens]
    core = sql
    if words[:3] == ["EXPLAIN", "PLAN", "FOR"]:
        core = sql[tokens[3][0].start() :]
    try:
        select = _parse_select(core)
    except ValueError as error:
        raise PredicateError("The bound statement can't be parsed.") from error
    if (
        len(list(select.find_all(exp.Select))) != 1
        or select.find(exp.Join, exp.Subquery, exp.With, exp.Lateral) is not None
    ):
        raise PredicateError("The bound statement has a subquery or a join.")
    tables = list(select.find_all(exp.Table))
    if len(tables) != 1 or tables[0].name != binding.table or tables[0].db:
        raise PredicateError("The bound statement reads another table.")
    where = select.args.get("where")
    condition = where.this if isinstance(where, exp.Where) else None
    first = condition
    if isinstance(condition, exp.And):
        if not isinstance(condition.expression, exp.Paren):
            raise PredicateError("The rest of the WHERE isn't in parentheses.")
        first = condition.this
    if not _is_predicate(first, binding, value):
        raise PredicateError("The outer WHERE doesn't start with the tenant predicate.")


def _is_predicate(node: object, binding: TenantColumn, value: int | str) -> bool:
    if not isinstance(node, exp.EQ):
        return False
    column, literal = node.this, node.expression
    if (
        not isinstance(column, exp.Column)
        or column.table
        or column.name != binding.column
    ):
        return False
    # SQLGlot represents a negative integer as Neg(Literal), not one literal.
    if isinstance(literal, exp.Neg):
        if binding.type == "STRING" or not isinstance(value, int) or value >= 0:
            return False
        literal, value = literal.this, -value
    if not isinstance(literal, exp.Literal):
        return False
    is_text = binding.type == "STRING"
    return bool(literal.is_string) == is_text and literal.this == str(value)


# What one call did, for the audit record.


_MOST_REQUEST_IDS = 32
_SAFE_ID = re.compile(r"[A-Za-z0-9._:-]{1,128}")


@dataclass(slots=True)
class Facts:
    """What the tenant statements of one call showed.

    ``request_ids`` are the clientQueryIds of the statements sent to the broker, to
    join the record with the broker log. ``docs_scanned`` and ``broker_ms`` add up
    what the broker reported for them. Nothing here holds SQL, values or rows.
    """

    statements: int = 0
    predicate_bound: int = 0
    rls_confirmed: int = 0
    rls_missing: int = 0
    refused: int = 0
    docs_scanned: int = 0
    broker_ms: int = 0
    request_ids: list[str] = field(default_factory=list)


_facts: ContextVar[Facts | None] = ContextVar("tenant_facts", default=None)


@contextmanager
def tracking() -> Iterator[Facts]:
    """Collect the facts of the tenant statements of one call."""
    facts = Facts()
    token = _facts.set(facts)
    try:
        yield facts
    finally:
        _facts.reset(token)


def _note(**counts: int) -> None:
    if (facts := _facts.get()) is not None:
        for name, number in counts.items():
            setattr(facts, name, getattr(facts, name) + number)


def _sent(request_id: str, native: NativeQueryResult | None) -> None:
    """Keep the id of a statement that reached the broker, and its own numbers."""
    if (facts := _facts.get()) is None:
        return
    if _SAFE_ID.fullmatch(request_id) and len(facts.request_ids) < _MOST_REQUEST_IDS:
        facts.request_ids.append(request_id)
    statistics = native.query_statistics if native is not None else {}
    for key, name in (("numDocsScanned", "docs_scanned"), ("timeUsedMs", "broker_ms")):
        if type(value := statistics.get(key)) is int and value >= 0:
            setattr(facts, name, getattr(facts, name) + value)


# Clients.


class Broker(Protocol):
    """What tenant mode needs of a client that queries the broker."""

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


class Metadata(Broker, Protocol):
    """The server's own client, which also reads definitions from the controller."""

    @property
    def database(self) -> str:
        """Name the database."""

    def get_table_definition(self, table_name: str) -> dict[str, Any] | None:
        """Return a table's schema and configs."""

    def is_table_visible(self, table_name: str) -> bool:
        """Tell whether the table filter shows a table."""


# Builds the broker client of a tenant, with or without its URL parameters.
type Connect = Callable[[Tenant, Mapping[str, str]], Broker]
# The same, for one of the pinned broker endpoints.
type ConnectRoute = Callable[[str, Tenant, Mapping[str, str]], Broker]


class _Rotation:
    """Take turns over the routes of one tenant. A failed statement isn't retried."""

    def __init__(self, brokers: Sequence[Broker]) -> None:
        self.brokers = tuple(brokers)
        self._turn = itertools.count()

    def run_generated_query(
        self,
        sql: str,
        *,
        table: str,
        options: Sequence[str],
        timeout_ms: int,
        request_id: str,
    ) -> NativeQueryResult:
        broker = self.brokers[next(self._turn) % len(self.brokers)]
        return broker.run_generated_query(
            sql,
            table=table,
            options=options,
            timeout_ms=timeout_ms,
            request_id=request_id,
        )


def rls_applied(native: object) -> bool:
    """Tell whether the broker says that it applied a row filter. Missing is no."""
    if not isinstance(native, NativeQueryResult):
        return False
    raw = native.raw_response
    return isinstance(raw, Mapping) and raw.get("rlsFiltersApplied") is True


class TenantPinot:
    """The ``Pinot`` protocol of the layer, for one tenant and nothing else.

    Definitions come from the server's metadata client, but only for the tenant's
    own tables. Every statement carries the tenant predicate and runs on the tenant's
    own broker credential, and no row is used unless the broker confirms its filter.
    """

    def __init__(
        self,
        tenant: Tenant,
        columns: Mapping[str, TenantColumn],
        broker: Broker,
        metadata: Metadata,
        guard: "Guard",
    ) -> None:
        """Serve one tenant. ``columns`` are its datasets' bindings, by table."""
        self.tenant = tenant
        self.columns = dict(columns)
        self.broker = broker
        self.metadata = metadata
        self.guard = guard

    @property
    def database(self) -> str:
        """Name the database that the server reads."""
        return self.metadata.database

    def is_table_visible(self, table_name: str) -> bool:
        """Show only the tenant's own tables, and those only if the filter does."""
        return table_name in self.columns and self.metadata.is_table_visible(table_name)

    def get_table_definition(self, table_name: str) -> dict[str, Any] | None:
        """Read the definition of one of the tenant's own tables."""
        if table_name not in self.columns:
            return None
        return self.metadata.get_table_definition(table_name)

    def forecast_sql(self, sql: str, table: str) -> str:
        """Account for the mandatory filter when predicting tree eligibility."""
        try:
            predicate = self.columns[table].predicate(self.tenant.value)
            return bind_predicate(sql, table, predicate)
        except (KeyError, PredicateError):
            # Unknown shapes are class C. Execution still requires a proven predicate.
            return ""

    def run_generated_query(
        self,
        sql: str,
        *,
        table: str,
        options: Sequence[str],
        timeout_ms: int,
        request_id: str,
    ) -> NativeQueryResult:
        """Bind, prove and send one statement, and keep its rows only under RLS."""
        _note(statements=1)
        if not self.guard.serving(self.tenant.name):
            _note(refused=1)
            raise Refused(_unavailable())
        binding = self.columns.get(table)
        if binding is None:
            _note(refused=1)
            raise Refused(
                Reason("NOT_FOUND_OR_NOT_PERMITTED", "This dataset isn't yours.")
            )
        try:
            bound = bind_predicate(sql, table, binding.predicate(self.tenant.value))
            verify_predicate(bound, binding, self.tenant.value)
        except PredicateError as error:
            _note(refused=1)
            logger.error(
                "tenant_refusal request_id=%s code=TENANT_PREDICATE_UNVERIFIED why=%s",
                request_id,
                error,
            )
            raise Refused(
                Reason(
                    "TENANT_PREDICATE_UNVERIFIED",
                    "The server couldn't prove that this query is limited to your "
                    "rows, so it wasn't sent.",
                )
            ) from None
        _note(predicate_bound=1)
        try:
            native = self.broker.run_generated_query(
                bound,
                table=table,
                options=options,
                timeout_ms=timeout_ms,
                request_id=request_id,
            )
        except Exception:
            # It may have reached the broker, so its id still joins the logs.
            _sent(request_id, None)
            raise
        _sent(request_id, native)
        if native.exceptions:
            # No rows come with an error, and its codes say what it was.
            return native
        if not rls_applied(native):
            if proof.empty_input(native, bound):
                # No servers ran. This is not affirmative evidence of RLS.
                return native
            _note(rls_missing=1)
            self.guard.trip(
                f"the broker didn't confirm its row filter for request {request_id}"
            )
            raise Refused(
                Reason(
                    "RLS_NOT_CONFIRMED",
                    "Pinot didn't confirm that it limited the answer to your rows, so "
                    "no rows are shown.",
                ),
                sent=True,
            )
        _note(rls_confirmed=1)
        return native


def _unavailable() -> Reason:
    return Reason(
        "MODEL_UNAVAILABLE",
        "Tenant answers are off until the server proves again that Pinot keeps "
        "tenants apart.",
    )


# The startup proof.


@dataclass(frozen=True, slots=True)
class Report:
    """The outcome of one run of the proof."""

    state: Literal["pending", "passed", "failed"]
    checked_at: float = 0.0
    failures: tuple[str, ...] = ()
    tenants: frozenset[str] = frozenset()
    versions: Mapping[str, str] = field(default_factory=dict)


type Versions = Callable[[], Mapping[str, str]]


class Guard:
    """Run the proof, and say whether a tenant may be served now."""

    def __init__(
        self,
        tenancy: "Tenancy",
        *,
        interval: float = PROOF_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Guard the tenants of a configuration. No tenant is served before a proof."""
        self.tenancy = tenancy
        self.interval = min(interval, PROOF_SECONDS)
        self.clock = clock
        self.report = Report("pending")
        # Tenants whose own count matched at load. Canaries keep proving the broker.
        self._checked: frozenset[str] = frozenset()
        self._lock = Lock()
        self._stop = Event()
        self._thread: Thread | None = None

    @property
    def state(self) -> str:
        """Say whether the last proof passed, for whoami and the audit record."""
        return self.state_for(None)

    def state_for(self, tenant: str | None) -> str:
        """A healthy canary pair does not clear a failed individual proof."""
        report = self.report
        if report.state == "passed":
            if self._is_stale(report):
                return "stale"
            if tenant is not None and tenant not in report.tenants:
                return "failed"
        return report.state

    def serving(self, tenant: str) -> bool:
        return self.state_for(tenant) == "passed"

    def _is_stale(self, report: Report) -> bool:
        return self.clock() - report.checked_at >= self.interval

    def trip(self, why: str) -> None:
        """Stop serving every tenant until the next proof passes, and say why."""
        with self._lock:
            logger.error("tenant_alert proof=failed why=%s", why)
            self.report = replace(
                self.report,
                state="failed",
                failures=(*self.report.failures, why)[-20:],
            )

    def prove(self, *, every_tenant: bool | None = None) -> Report:
        """Run the proof now. The first run also checks each tenant's own count."""
        every = not self._checked if every_tenant is None else every_tenant
        previous = self.report
        started = self.clock()
        try:
            report = self.tenancy.prove(every, self._checked)
            if observed := report.versions.get("observed_at"):
                # The inventory may already have aged when the proof began.
                started = min(started, self.clock() - (time.time() - int(observed)))
        except Exception as error:  # A proof that can't run has failed.
            why = f"proof failed: {type(error).__name__}"
            report = Report("failed", failures=(why,))
        report = replace(report, checked_at=started)
        if report.state == "passed" and self._is_stale(report):
            report = Report("failed", started, ("proof expired while running",))
        with self._lock:
            if previous is not self.report and self.report.state == "failed":
                # A live query tripped the guard after this proof began.
                return self.report
            if report.state == "passed" and every:
                self._checked = report.tenants
            self.report = report
        level = logging.INFO if report.state == "passed" else logging.ERROR
        logger.log(
            level,
            "tenant_proof state=%s tenants=%d failures=%s",
            report.state,
            len(report.tenants),
            "; ".join(report.failures) or "-",
        )
        return report

    def refresh_delay(self) -> float:
        """Refresh at 80% of the proof lifetime, including inventory and query time."""
        report = self.report
        if report.state != "passed":
            return min(60.0, self.interval * 0.8)
        return max(0.0, self.interval * 0.8 - (self.clock() - report.checked_at))

    def start(self) -> None:
        """Run the proof again every interval, in a thread of its own."""
        if self._thread is not None:
            return

        def loop() -> None:
            # Refresh before expiry, allowing time to read the inventory and counts.
            while not self._stop.wait(self.refresh_delay()):
                self.prove()

        self._thread = Thread(target=loop, name="tenant-proof", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """Stop the thread of the proof."""
        self._stop.set()


# The configuration.


@dataclass(frozen=True, slots=True)
class Audit:
    """The key that names principals and tenants in the audit record."""

    key: bytes = field(repr=False)
    key_id: str


class Tenancy:
    """The tenants of one deployment, their clients, the proof and the audit key."""

    def __init__(
        self,
        tenants: Mapping[str, Tenant],
        columns: Mapping[str, TenantColumn],
        bindings: Sequence[Binding],
        canaries: tuple[str, str],
        min_version: tuple[int, int, int],
        audit: Audit,
        metadata: Metadata,
        connect: Connect,
        versions: Versions,
        *,
        windows: Mapping[str, proof.Window],
        capacity: Mapping[str, proof.Capacity],
        interval: float = PROOF_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        routes: Mapping[str, Connect] | None = None,
    ) -> None:
        """Hold a checked configuration. ``load_tenancy`` checks it.

        ``routes`` are the pinned broker endpoints, each with its own ``connect``.
        Without them, ``connect`` reaches the one direct broker.
        """
        self.tenants = dict(tenants)
        self.columns = dict(columns)
        self.bindings = tuple(bindings)
        self.issuers = frozenset(binding.issuer for binding in bindings)
        self.canaries = canaries
        self.min_version = min_version
        self.audit = audit
        self.metadata = metadata
        # An empty name is the one configured broker.
        self.routes = dict(routes) if routes else {"": connect}
        self.versions = versions
        self.windows = windows
        self.capacity = capacity
        self.guard = Guard(self, interval=interval, clock=clock)
        self._clients: dict[str, TenantPinot] = {}
        self._lock = Lock()

    # Who is a tenant.

    def bind(self, token: AccessToken) -> Match | None:
        """Find the tenant of a verified token, or None for a token of no tenant issuer.

        Only the claims that the verifier checked count. The static token is never a
        tenant, and a token of a tenant issuer never counts as internal.
        """
        claims = token.claims or {}
        issuer = claims.get("iss")
        if (
            token.client_id == _STATIC_CLIENT
            and issuer is None
            and not claims.get("sub")
        ):
            return None
        if not isinstance(issuer, str) or issuer not in self.issuers:
            # Only the local static provider may use the internal policy.
            return Match(None)
        found = {
            binding.tenant
            for binding in self.bindings
            if binding.issuer == issuer and binding.matches(claims)
        }
        return Match(found.pop() if len(found) == 1 else None)

    def datasets(self, tenant: str) -> frozenset[str]:
        """Name the datasets of a tenant."""
        return self.tenants[tenant].datasets

    def client(self, tenant: str) -> TenantPinot:
        """Return the one client of a tenant, which is built on first use."""
        with self._lock:
            if tenant not in self._clients:
                spec = self.tenants[tenant]
                brokers = [
                    connect(spec, self._parameters(spec))
                    for connect in self.routes.values()
                ]
                self._clients[tenant] = TenantPinot(
                    spec,
                    self._columns_of(spec),
                    brokers[0] if len(brokers) == 1 else _Rotation(brokers),
                    self.metadata,
                    self.guard,
                )
            return self._clients[tenant]

    def _columns_of(self, tenant: Tenant) -> dict[str, TenantColumn]:
        return {
            self.columns[name].table: self.columns[name] for name in tenant.datasets
        }

    def _parameters(self, tenant: Tenant) -> dict[str, str]:
        names = {self.columns[name].parameter for name in tenant.datasets}
        return {name: str(tenant.value) for name in names if name}

    # Names in the log.

    def pseudonym(self, value: str) -> str:
        """Name a principal or a tenant by a keyed HMAC-SHA-256, cut to 128 bits."""
        return hmac.digest(self.audit.key, value.encode(), "sha256").hex()[:32]

    def binding_hash(self, tenant: str) -> str:
        """Name the binding of a tenant, for handles that must not cross tenants."""
        spec = self.tenants[tenant]
        return self.pseudonym(f"tenant:{spec.name}:{spec.value}")

    # The proof.

    def prove(self, every_tenant: bool, checked: frozenset[str]) -> Report:
        """Check the broker against the canaries, and each tenant at load."""
        failures: list[str] = []
        versions = self._check_versions(failures)
        if failures:
            return Report("failed", failures=tuple(failures), versions=versions)
        first, second = (self.tenants[name] for name in self.canaries)
        windows = {}
        for dataset, column in sorted(self.columns.items()):
            definition = self.metadata.get_table_definition(column.table)
            window = self.windows[dataset].condition(
                column.table, definition, column.column, column.type
            )
            windows[dataset] = window
            # One failing route fails the proof, so no request can rotate onto it.
            for route, connect in self.routes.items():
                for one, other in ((first, second), (second, first)):
                    failures += self._prove_canary(
                        column, window, one, other, route, connect
                    )
                failures += self._prove_capacity(column, window, first, route, connect)
        if failures:
            return Report("failed", failures=tuple(failures), versions=versions)
        passed = set(self.canaries)
        for tenant in self.tenants.values():
            if tenant.name in passed:
                continue
            if not every_tenant:
                if tenant.name in checked:
                    passed.add(tenant.name)
                continue
            problems = []
            for name in sorted(tenant.datasets):
                for route, connect in self.routes.items():
                    problem = self._own_count(
                        self.columns[name], windows[name], tenant, route, connect
                    )
                    if problem:
                        problems.append(problem)
            if problems:
                failures += problems
            else:
                passed.add(tenant.name)
        # A tenant whose own check failed stays off. The canaries prove the broker.
        return Report(
            "passed",
            failures=tuple(failures),
            tenants=frozenset(passed),
            versions=versions,
        )

    def _check_versions(self, failures: list[str]) -> dict[str, str]:
        try:
            found = dict(self.versions())
        except Exception as error:
            failures.append(f"Pinot's version can't be read: {type(error).__name__}")
            return {}
        brokers = [f"broker {route}" if route else "broker" for route in self.routes]
        for role in ("controller", *brokers):
            seen = proof.version(found.get(role))
            if seen is None:
                failures.append(f"the {role} doesn't say its version")
            elif seen < self.min_version:
                wanted = ".".join(map(str, self.min_version))
                failures.append(f"the {role} runs {found[role]}, below {wanted}")
        return found

    def _prove_canary(
        self,
        column: TenantColumn,
        window: str,
        one: Tenant,
        other: Tenant,
        route: str,
        connect: Connect,
    ) -> list[str]:
        """Prove one route's filter with one canary, and the other one's rows."""
        place = f"{column.dataset} as canary {one.name}{_via(route)}"
        broker = connect(one, self._parameters(one))
        table = column.table
        count = _count_sql(table, window)
        failures: list[str] = []
        own = _ask(broker, f"{count} LIMIT 1", table)
        internal = _ask(
            self.metadata,
            f"{count} AND {column.predicate(one.value)} LIMIT 1",
            table,
        )
        expected = proof.count(internal)
        if expected is None or expected <= 0:
            failures.append(f"{place}: the canary has no rows, so nothing is proven")
        elif not rls_applied(own):
            failures.append(f"{place}: the broker doesn't report rlsFiltersApplied")
        elif proof.count(own) != expected:
            failures.append(
                f"{place}: the broker's count isn't the canary's own, so its row "
                "filter doesn't hold"
            )
        filtered = f"{count} AND {column.predicate(other.value)} LIMIT 1"
        crossed = _ask(broker, filtered, table)
        if crossed is None or proof.count(crossed, crossed=True) is None:
            failures.append(f"{place}: the broker can't answer a filtered count")
        elif not proof.empty_input(crossed, filtered) and (
            not rls_applied(crossed) or proof.count(crossed) != 0
        ):
            failures.append(f"{place}: the rows of {other.name} can be seen")
        if column.parameter:
            bare = connect(one, {})
            if not _missing_parameter(bare, f"{count} LIMIT 1", table):
                failures.append(
                    f"{place}: missing parameter rejection was not confirmed"
                )
        statement = f"SET useMultistageEngine=true; {count} LIMIT 1"
        if not proof.rejected_set(_ask(broker, statement, table)):
            failures.append(f"{place}: a SET statement isn't refused")
        return failures

    def _prove_capacity(
        self,
        column: TenantColumn,
        window: str,
        canary: Tenant,
        route: str,
        connect: Connect,
    ) -> list[str]:
        """Prove that one route reports dropped groups and returns a full result."""
        place = f"{column.dataset} as canary {canary.name}{_via(route)}"
        broker = connect(canary, self._parameters(canary))
        capacity, table = self.capacity[column.dataset], column.table
        source = (
            f"FROM {quote(table)} WHERE {window} AND {column.predicate(canary.value)}"
        )
        failures: list[str] = []
        key = quote(capacity.group_by)
        grouped = f'SELECT {key}, COUNT(*) AS "rows" {source} GROUP BY {key} LIMIT 2'
        control = _ask(broker, grouped, table)
        limited = _ask(broker, grouped, table, "numGroupsLimit=1")
        if not (
            rls_applied(control)
            and rls_applied(limited)
            and proof.group_limit_reported(control, limited)
        ):
            failures.append(
                f"{place}: numGroupsLimit=1 wasn't flagged on two groups of "
                f"{capacity.group_by}"
            )
        wanted = capacity.max_rows + 1
        rows = f"SELECT {quote(column.column)} {source} LIMIT {wanted}"
        full = _ask(broker, rows, table)
        if not (
            full is not None
            and rls_applied(full)
            and proof.all_rows_returned(full, wanted)
            and all(list(row) == [canary.value] for row in full.rows)
        ):
            failures.append(
                f"{place}: LIMIT {wanted} didn't return {wanted} of the canary's rows"
            )
        return failures

    def _own_count(
        self,
        column: TenantColumn,
        window: str,
        tenant: Tenant,
        route: str,
        connect: Connect,
    ) -> str:
        """Check that a tenant's credential sees exactly its own rows on a route."""
        table = column.table
        count = _count_sql(table, window)
        broker = connect(tenant, self._parameters(tenant))
        own = _ask(broker, f"{count} LIMIT 1", table)
        predicate = column.predicate(tenant.value)
        internal = _ask(self.metadata, f"{count} AND {predicate} LIMIT 1", table)
        expected = proof.count(internal)
        if not rls_applied(own) or expected is None or proof.count(own) != expected:
            return (
                f"{column.dataset} as {tenant.name}{_via(route)}: its credential "
                "doesn't see exactly its own rows"
            )
        return ""


def _via(route: str) -> str:
    return f" via {route}" if route else ""


def _count_sql(table: str, window: str) -> str:
    # The window is built from the physical clock and integer epoch bounds.
    return f'SELECT COUNT(*) AS "rows" FROM {quote(table)} WHERE {window}'  # noqa: S608


def _send(client: Broker, sql: str, table: str, *options: str) -> NativeQueryResult:
    return client.run_generated_query(
        sql,
        table=table,
        options=(*_FIXED_OPTIONS, *options),
        timeout_ms=_PROOF_TIMEOUT_MS,
        request_id=f"psm-proof-{uuid4().hex[:16]}",
    )


def _ask(
    client: Broker, sql: str, table: str, *options: str
) -> NativeQueryResult | None:
    """Run one statement of the proof. One that fails proves nothing."""
    try:
        return _send(client, sql, table, *options)
    except Exception as error:
        logger.warning("A tenant proof statement failed: %s", type(error).__name__)
        return None


def _missing_parameter(client: Broker, sql: str, table: str) -> bool:
    """Only the StarTree missing-parameter error proves this gate."""
    try:
        _send(client, sql, table)
    except Exception as error:
        return proof.missing_parameter(error)
    return False


def _tenant_config(
    internal: PinotClient,
    tenant: Tenant,
    tables: list[str],
    environ: Mapping[str, str],
) -> Any:
    """Copy the server's settings with the tenant's own secret and nothing else.

    A tenant client reaches the same broker, has no controller credential, and its
    table filter shows only the tenant's own tables.
    """
    credential = tenant.credential
    token = environ.get(credential.token_env, "") if credential.token_env else None
    username = (
        environ.get(credential.username_env, "") if credential.username_env else None
    )
    password = (
        environ.get(credential.password_env, "") if credential.password_env else None
    )
    config = replace(
        internal.config,
        token=token or None,
        token_filename=credential.token_file,
        username=username or None,
        password=password or None,
        controller_username=None,
        controller_password=None,
        controller_token=None,
        included_tables=tables,
        table_filter_file=None,
    )
    config.current_token()
    return config


def _authorization(client: object) -> str:
    """Read the credential that a client would send to the broker."""
    headers = getattr(client, "_create_auth_headers", None)
    return str(headers().get("Authorization", "")) if callable(headers) else ""


def load_tenancy(
    path: str,
    models: Mapping[str, Model],
    issuers: Collection[str],
    internal: Metadata,
    *,
    connect: Connect | None = None,
    versions: Versions | None = None,
    environ: Mapping[str, str] = os.environ,
    interval: float = PROOF_SECONDS,
    clock: Callable[[], float] = time.monotonic,
    connect_route: ConnectRoute | None = None,
) -> Tenancy:
    """Read and check the server-owned tenant configuration.

    ``models`` are the approved models and ``issuers`` the OAuth issuers whose
    tokens the server verifies. ``connect`` and ``versions`` default to the real
    broker and controller of ``internal``, which must then be a ``PinotClient``.
    With ``broker.endpoints``, ``connect_route`` takes the place of ``connect``.
    """
    try:
        content = json.loads(Path(path).expanduser().read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise TenantError(f"The tenant file {path} can't be read: {error}") from None
    _only(
        content,
        {"format", "broker", "proof", "audit", "datasets", "tenants", "bindings"},
        "the tenant file",
    )
    if content.get("format") != FORMAT:
        raise TenantError(f"format: write {FORMAT}.")
    broker = content.get("broker")
    _only(
        broker, {"min_version", "distribution", "version_file", "endpoints"}, "broker"
    )
    endpoints = _endpoints(broker["endpoints"]) if "endpoints" in broker else ()
    distribution = broker.get("distribution", "pinot")
    if not isinstance(distribution, str) or distribution not in proof.FLOORS:
        raise TenantError("broker.distribution: choose pinot or startree.")
    min_version = proof.version(broker.get("min_version"))
    floor = proof.FLOORS[distribution]
    if min_version is None or min_version < floor:
        lowest = ".".join(map(str, floor))
        raise TenantError(
            f"broker.min_version: {distribution} requires at least {lowest}."
        )
    columns = _columns(content.get("datasets"), models)
    if distribution != "startree" and any(c.parameter for c in columns.values()):
        raise TenantError("Only the startree distribution supports url_parameter.")
    tenants = _tenants(content.get("tenants"), columns)
    bindings = _bindings(content.get("bindings"), tenants, issuers)
    canaries = _canaries(content.get("proof"), tenants, columns)
    ranges = content["proof"].get("windows", {})
    _only(ranges, set(columns), "proof.windows")
    try:
        windows = {
            name: proof.Window.load(models[name], ranges.get(name)) for name in columns
        }
    except ValueError as error:
        raise TenantError(f"proof.windows: {error}") from None
    # The loaded windows have shown that each model has a time column.
    capacity = _capacity(content["proof"].get("group_by", {}), models, columns)
    audit = _audit(content.get("audit"), environ)
    if endpoints and connect is not None and connect_route is None:
        raise TenantError("broker.endpoints: a single connect can't reach each one.")
    if connect_route is not None and not endpoints:
        raise TenantError("broker.endpoints: pin the endpoints that routes connect to.")
    if (connect is None and connect_route is None) or versions is None:
        if not isinstance(internal, PinotClient):
            raise TenantError("Tenant mode needs the server's Pinot client.")
        server = internal

        def tables_of(tenant: Tenant) -> list[str]:
            return [columns[name].table for name in tenant.datasets]

        def build(tenant: Tenant, parameters: Mapping[str, str]) -> Broker:
            config = _tenant_config(server, tenant, tables_of(tenant), environ)
            return PinotClient(config, broker_parameters=parameters)

        def build_route(
            endpoint: str, tenant: Tenant, parameters: Mapping[str, str]
        ) -> Broker:
            scheme, address = endpoint.split("://")
            host, port = address.rsplit(":", 1)
            config = replace(
                _tenant_config(server, tenant, tables_of(tenant), environ),
                broker_scheme=scheme,
                broker_host=host,
                broker_port=int(port),
            )
            return PinotClient(config, broker_parameters=parameters)

        # The server's own counts are the reference, so they need a proved broker.
        own = proof.configured_endpoint(server.config)
        if endpoints and own not in endpoints:
            raise TenantError(
                "broker.endpoints: include the server's configured broker, which "
                "answers the reference counts."
            )
        if endpoints:
            connect_route = connect_route or build_route
        else:
            connect = connect or build
        if versions is None:
            source = broker.get("version_file")
            if not isinstance(source, str) or not source.strip():
                raise TenantError("broker.version_file: name the live inventory file.")
            inventory = Path(source).expanduser()

            def versions() -> dict[str, str]:
                return proof.read_versions(
                    server.config, distribution, inventory, endpoints
                )

        _check_credentials(server, tenants, build)
    routes: dict[str, Connect] = {}
    if connect_route is not None:
        routes = {name: partial(connect_route, name) for name in endpoints}
        connect = routes[endpoints[0]]
    assert connect is not None  # noqa: S101 - one of the two was set above.
    return Tenancy(
        tenants,
        columns,
        bindings,
        canaries,
        min_version,
        audit,
        internal,
        connect,
        versions,
        windows=windows,
        capacity=capacity,
        interval=interval,
        clock=clock,
        routes=routes,
    )


def _endpoints(content: Any) -> tuple[str, ...]:
    """Check the pinned broker endpoints. That each is one broker is the operator's."""
    if not isinstance(content, list) or not 0 < len(content) <= _MOST_ROUTES:
        raise TenantError(f"broker.endpoints: list 1 to {_MOST_ROUTES} direct brokers.")
    for item in content:
        match = _ENDPOINT.fullmatch(item) if isinstance(item, str) else None
        if match is None or int(match[1]) > 65535:
            raise TenantError(
                "broker.endpoints: write each as scheme://host:port in lower case, "
                "with no path or login."
            )
    if len(set(content)) != len(content):
        raise TenantError("broker.endpoints: list each broker once.")
    return tuple(content)


def _check_credentials(
    server: PinotClient, tenants: Mapping[str, Tenant], build: Connect
) -> None:
    """Refuse a tenant without a credential, or with one that another one has."""
    # Compare the headers only during startup. Never persist or log their values.
    seen = {_authorization(server): "the server"}
    for tenant in tenants.values():
        secret = _authorization(build(tenant, {}))
        if not secret:
            raise TenantError(
                f"tenants.{tenant.name}.credential: it resolves to no credential. "
                "Each tenant needs its own."
            )
        if other := seen.get(secret):
            raise TenantError(
                f"tenants.{tenant.name}.credential: it is the same as that of "
                f"{other}. A tenant can't share a credential."
            )
        seen[secret] = f"tenant {tenant.name}"


def _only(content: Any, keys: set[str], place: str) -> None:
    if not isinstance(content, dict):
        raise TenantError(f"{place}: write an object.")
    if unknown := sorted(set(content) - keys):
        raise TenantError(
            f"{place}: {', '.join(unknown)} is not a key here; there are "
            f"{', '.join(sorted(keys))}."
        )


def _columns(content: Any, models: Mapping[str, Model]) -> dict[str, TenantColumn]:
    if not isinstance(content, dict) or not content:
        raise TenantError("datasets: name at least one tenant-bound dataset.")
    found: dict[str, TenantColumn] = {}
    for dataset, spec in content.items():
        place = f"datasets.{dataset}"
        if dataset not in models:
            raise TenantError(f"{place}: there is no approved model {dataset!r}.")
        _only(spec, {"column", "type", "url_parameter"}, place)
        column, kind = spec.get("column"), spec.get("type")
        if not isinstance(column, str) or not _COLUMN.fullmatch(column):
            raise TenantError(f"{place}.column: write the name of the tenant column.")
        if kind not in {"LONG", "INT", "STRING"}:
            raise TenantError(
                f"{place}.type: write LONG, INT or STRING. Lists aren't keys."
            )
        parameter = spec.get("url_parameter")
        if parameter is not None and (
            not isinstance(parameter, str) or not _PARAMETER.fullmatch(parameter)
        ):
            raise TenantError(
                f"{place}.url_parameter: write a plain name, such as tenant_id."
            )
        model = models[dataset]
        for dimension in model.dimensions:
            # A stored list would show the values of every tenant to every tenant.
            if dimension.column == column and (
                dimension.values or dimension.value_aliases
            ):
                raise TenantError(
                    f"{place}: the dimension {dimension.id} lists values of the tenant "
                    "column, which every tenant would see."
                )
        found[dataset] = TenantColumn(
            dataset, model.dataset.table, column, kind, parameter
        )
    tables = [column.table for column in found.values()]
    if len(set(tables)) != len(tables):
        raise TenantError("datasets: two tenant-bound datasets read the same table.")
    return found


def _tenants(content: Any, columns: Mapping[str, TenantColumn]) -> dict[str, Tenant]:
    if not isinstance(content, dict) or len(content) < 2:
        raise TenantError("tenants: name at least the two canary tenants.")
    if len(content) > _MOST_TENANTS:
        raise TenantError(f"tenants: write up to {_MOST_TENANTS}.")
    found: dict[str, Tenant] = {}
    values: dict[tuple[str, str], str] = {}
    for name, spec in content.items():
        place = f"tenants.{name}"
        if not _NAME.fullmatch(name):
            raise TenantError(f"{place}: write small letters, digits, - and _.")
        _only(spec, {"value", "datasets", "credential", "allowed_cost_classes"}, place)
        names = spec.get("datasets")
        if (
            not isinstance(names, list)
            or not names
            or not all(isinstance(item, str) for item in names)
        ):
            raise TenantError(f"{place}.datasets: list its tenant-bound datasets.")
        if unknown := sorted(set(names) - set(columns)):
            raise TenantError(
                f"{place}.datasets: {', '.join(unknown)} isn't tenant-bound. A tenant "
                "never reads a dataset without its predicate."
            )
        value = spec.get("value")
        for dataset in names:
            _check_value(value, columns[dataset], f"{place}.value")
            key = (columns[dataset].table, str(value))
            if key in values:
                raise TenantError(
                    f"{place}.value: tenant {values[key]} has the same value."
                )
            values[key] = name
        classes = spec.get("allowed_cost_classes", sorted(COST_CLASSES))
        if (
            not isinstance(classes, list)
            or not classes
            or not all(isinstance(it, str) and it in COST_CLASSES for it in classes)
        ):
            raise TenantError(
                f"{place}.allowed_cost_classes: write a list of A, B or C, or leave "
                "it out."
            )
        found[name] = Tenant(
            name,
            value,
            frozenset(names),
            _credential(spec.get("credential"), place),
            frozenset(classes),
        )
    return found


def _check_value(value: Any, column: TenantColumn, place: str) -> None:
    if column.type == "STRING":
        if not isinstance(value, str) or not _TEXT_VALUE.fullmatch(value):
            raise TenantError(f"{place}: write a text of letters, digits and ._:-.")
        return
    bits = 63 if column.type == "LONG" else 31
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not -(2**bits) <= value < 2**bits
    ):
        raise TenantError(f"{place}: write a whole number that fits {column.type}.")


def _credential(content: Any, place: str) -> Credential:
    place = f"{place}.credential"
    keys = {"token_env", "token_file", "username_env", "password_env"}
    if isinstance(content, dict) and {"token", "password", "username"} & set(content):
        raise TenantError(
            f"{place}: don't write a secret here. Name an environment variable or a "
            "file that holds it."
        )
    _only(content, keys, place)
    credential = Credential(**content)
    for name in ("token_env", "username_env", "password_env"):
        value = getattr(credential, name)
        if value is not None and (
            not isinstance(value, str) or not _ENV.fullmatch(value)
        ):
            raise TenantError(
                f"{place}.{name}: write the name of an environment variable."
            )
    if credential.token_file is not None and not isinstance(credential.token_file, str):
        raise TenantError(f"{place}.token_file: write a path.")
    kinds = [
        credential.token_env is not None,
        credential.token_file is not None,
        credential.username_env is not None or credential.password_env is not None,
    ]
    if sum(kinds) != 1 or (
        kinds[2] and None in (credential.username_env, credential.password_env)
    ):
        raise TenantError(
            f"{place}: write token_env, token_file, or username_env with password_env."
        )
    return credential


def _bindings(
    content: Any, tenants: Mapping[str, Tenant], issuers: Collection[str]
) -> list[Binding]:
    if not isinstance(content, list) or not content:
        raise TenantError("bindings: map verified tokens to tenants.")
    if len(content) > _MOST_BINDINGS:
        raise TenantError(f"bindings: write up to {_MOST_BINDINGS}.")
    found: list[Binding] = []
    keys: set[tuple[str, ...]] = set()
    reached: dict[str, str] = {}
    for index, spec in enumerate(content):
        place = f"bindings[{index}]"
        _only(spec, {"issuer", "subject", "claim", "equals", "tenant"}, place)
        issuer, tenant = spec.get("issuer"), spec.get("tenant")
        if not isinstance(issuer, str) or issuer not in issuers:
            raise TenantError(
                f"{place}.issuer: the server verifies no tokens of this issuer. It "
                "must be OAUTH_ISSUER."
            )
        if tenant not in tenants:
            raise TenantError(f"{place}.tenant: there is no tenant {tenant!r}.")
        subject, claim, equals = (
            spec.get("subject"),
            spec.get("claim"),
            spec.get("equals"),
        )
        if (subject is None) == (claim is None):
            raise TenantError(f"{place}: write a subject, or a claim with equals.")
        if subject is not None:
            if not isinstance(subject, str) or not subject or equals is not None:
                raise TenantError(f"{place}.subject: write the subject of the token.")
            key: tuple[str, ...] = (issuer, "sub", subject)
        else:
            if (
                not isinstance(claim, str)
                or not _CLAIM.fullmatch(claim)
                or claim in _RESERVED_CLAIMS
            ):
                raise TenantError(
                    f"{place}.claim: write a claim that names the tenant, not one "
                    "about the token itself."
                )
            if not isinstance(equals, str) or not equals:
                raise TenantError(f"{place}.equals: write the claim's value as a text.")
            key = (issuer, claim, equals)
        if key in keys:
            raise TenantError(f"{place}: another binding has the same key.")
        keys.add(key)
        if reached.setdefault(tenant, issuer) != issuer:
            raise TenantError(
                f"{place}: tenant {tenant} is reached from two issuers. Each tenant "
                "has one issuer."
            )
        found.append(Binding(issuer, tenant, subject, claim, equals))
    return found


def _canaries(
    content: Any, tenants: Mapping[str, Tenant], columns: Mapping[str, TenantColumn]
) -> tuple[str, str]:
    _only(content, {"canaries", "windows", "group_by"}, "proof")
    names = content.get("canaries")
    if (
        not isinstance(names, list)
        or len(names) != 2
        or len(set(names)) != 2
        or not all(name in tenants for name in names)
    ):
        raise TenantError("proof.canaries: name two different tenants.")
    for name in names:
        if missing := sorted(set(columns) - tenants[name].datasets):
            raise TenantError(
                f"proof.canaries: {name} lacks {', '.join(missing)}, so the proof "
                "can't cover it."
            )
    return names[0], names[1]


def _capacity(
    content: Any, models: Mapping[str, Model], columns: Mapping[str, TenantColumn]
) -> dict[str, proof.Capacity]:
    """Choose what each capacity canary groups by: the time column unless named."""
    _only(content, set(columns), "proof.group_by")
    found: dict[str, proof.Capacity] = {}
    for dataset, column in columns.items():
        model = models[dataset]
        assert model.dataset.time  # noqa: S101 - the proof window needs one.
        key = content.get(dataset, model.dataset.time.column)
        # The model has checked its own column. Only an override is restricted.
        named = dataset in content
        if (
            named and not (isinstance(key, str) and _COLUMN.fullmatch(key))
        ) or key == column.column:
            raise TenantError(
                f"proof.group_by.{dataset}: name a column, not the tenant column, "
                "with two or more values in the canary's rows."
            )
        found[dataset] = proof.Capacity(model.policy.max_rows, key)
    return found


def _audit(content: Any, environ: Mapping[str, str]) -> Audit:
    _only(content, {"key_env", "key_id"}, "audit")
    name, key_id = content.get("key_env"), content.get("key_id")
    if not isinstance(name, str) or not _ENV.fullmatch(name):
        raise TenantError("audit.key_env: name the environment variable of the key.")
    if not isinstance(key_id, str) or not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", key_id):
        raise TenantError(
            "audit.key_id: write the id of the key, such as psm-audit-k1."
        )
    key = environ.get(name, "").encode()
    if len(key) < 32:
        raise TenantError(f"audit.key_env: {name} must hold a key of 32 bytes or more.")
    return Audit(key, key_id)
