"""Admit an agent call only if its audit record can be written, and describe it.

Tenant mode keeps a bounded number of calls in flight between admission and the end
of their audit record. When every slot is taken, a new call is refused with
RETRY_LATER instead of running unaudited. A slot is given back only after the record
was handed to the log, also when the call or the logging fails. The records go to the
server's usual log, as before. A slot bounds calls in flight. It doesn't show that a
record reached the log store.

``Subject`` is what a record says about what was asked and sent. It only takes ids that
the approved model defines, times that the server computed, table names that passed the
server's checks, and checked correlation ids and numbers from the broker. It never
takes what a caller wrote. The shape of each statement is kept in memory without its
literals, and only its keyed digest is logged.

Principals are named under ``AuditKey``, never by a hash that can be computed without
the key.
"""

from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
import hmac
import re
import secrets
from threading import BoundedSemaphore
from typing import Any

from .sql_text import _tokens

# Calls in flight, each with a record still to write.
DEFAULT_SLOTS = 64
RETRY_LATER = (
    "RETRY_LATER: the server can't record this call now, so it didn't run it. "
    "Try again later."
)
KEY_ENV, KEY_ID_ENV = "MCP_AGENT_AUDIT_KEY", "MCP_AGENT_AUDIT_KEY_ID"
_KEY_ID = re.compile(r"[A-Za-z0-9._-]{1,64}")
_NAME = re.compile(r"[A-Za-z0-9_.-]{1,128}")
_CLIENT_QUERY_ID = re.compile(r"[A-Za-z0-9._:-]{1,128}")
# Pinot numbers its requests.
_BROKER_ID = re.compile(r"-?[0-9]{1,32}")
# How many values of one field a record lists.
_MOST = 32
_STATISTICS = {
    "numDocsScanned": "docs_scanned",
    "timeUsedMs": "broker_ms",
    "numSegmentsQueried": "segments_queried",
    "numSegmentsProcessed": "segments_processed",
}


@dataclass(frozen=True, slots=True)
class AuditKey:
    """The key that names principals in the record, and the id of that key."""

    key: bytes = field(repr=False)
    key_id: str

    def pseudonym(self, value: str) -> str:
        """Name a value by a keyed HMAC-SHA-256, cut to 128 bits."""
        return hmac.digest(self.key, value.encode(), "sha256").hex()[:32]


def ephemeral_key() -> AuditKey:
    """Make a random key that only this process knows."""
    return AuditKey(secrets.token_bytes(32), f"ephemeral-{secrets.token_hex(4)}")


def load_audit_key(environ: Mapping[str, str]) -> AuditKey:
    """Read the configured key, or make one for this process if none is configured.

    A half or weak configuration is an error rather than a silent fallback.
    """
    key = environ.get(KEY_ENV, "").encode()
    key_id = environ.get(KEY_ID_ENV, "").strip()
    if not key and not key_id:
        return ephemeral_key()
    if len(key) < 32:
        raise ValueError(f"{KEY_ENV} must hold a key of 32 bytes or more.")
    if not _KEY_ID.fullmatch(key_id) or key_id.startswith("ephemeral"):
        raise ValueError(
            f"{KEY_ID_ENV} must name the key in up to 64 letters, digits and ._- "
            "without starting with 'ephemeral'."
        )
    return AuditKey(key, key_id)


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
    statements: list["Statement"] = field(default_factory=list)


@dataclass(slots=True)
class Statement:
    """One statement that the call sent to a broker."""

    client_query_id: str
    tables: tuple[str, ...]
    engine: str
    # The SQL without literals, or nothing if it can't be read. Never logged.
    shape: str
    broker_request_id: str = ""
    statistics: dict[str, int] = field(default_factory=dict)

    def answered(self, native: Any) -> None:
        """Keep the broker's id and numbers, where it reported usable ones."""
        number = str(native.metadata.native_query_id)
        if _BROKER_ID.fullmatch(number):
            self.broker_request_id = number
        said = native.query_statistics
        for name, ours in _STATISTICS.items():
            if type(value := said.get(name)) is int and value >= 0:
                self.statistics[ours] = value
        for name, ours in (
            ("servers_queried", "servers_queried"),
            ("servers_responded", "servers_responded"),
        ):
            value = getattr(native.metadata, name)
            if type(value) is int and value >= 0:
                self.statistics[ours] = value


def literal_free(sql: str) -> str:
    """Write the shape of a statement: its words and symbols, with each literal as ?.

    A list of literals becomes one ?, so that its length doesn't show either.
    """
    words: list[str] = []
    try:
        for token in _tokens(sql):
            text = token[0]
            if token.lastgroup in {"space", "comment"}:
                continue
            if (
                token.lastgroup == "string"
                or (token.lastgroup == "word" and text[0].isdigit())
                or text.upper() in {"TRUE", "FALSE", "NULL"}
            ):
                text = "?"
                if words[-2:] == ["?", ","]:
                    words.pop()
                    continue
            elif token.lastgroup == "word":
                text = text.upper()
            words.append(text)
    except ValueError:
        return ""
    return " ".join(words)


def sending(
    sql: str, tables: Iterable[str], options: Sequence[str], client_query_id: str
) -> Statement | None:
    """Note a statement just before it is sent, if an audited call is being served."""
    about = _subject.get()
    if about is None:
        return None
    chosen = next((it for it in options if it.startswith("useMultistageEngine=")), None)
    engine = {
        "useMultistageEngine=false": "single_stage",
        "useMultistageEngine=true": "multi_stage",
    }.get(chosen or "", "broker_default")
    statement = Statement(
        client_query_id if _CLIENT_QUERY_ID.fullmatch(client_query_id) else "",
        tuple(it for it in tables if _NAME.fullmatch(it)),
        engine,
        literal_free(sql),
    )
    about.statements.append(statement)
    return statement


def _listed(values: Iterable[str]) -> str:
    return ",".join(list(dict.fromkeys(filter(None, values)))[:_MOST]) or "-"


def attribution(about: Subject, key: AuditKey) -> dict[str, str]:
    """Write what the statements of a call were, with - for what isn't known.

    Numbers are sums over the statements that reported them.
    """
    statements = about.statements

    def total(name: str) -> str:
        found = [it.statistics[name] for it in statements if name in it.statistics]
        return str(sum(found)) if found else "-"

    return {
        "tables": _listed(table for it in statements for table in it.tables),
        "engine": _listed(it.engine for it in statements),
        "sql_digests": _listed(
            key.pseudonym(f"sql:{it.shape}") if it.shape else "" for it in statements
        ),
        "broker_statements": str(len(statements)),
        "client_query_ids": _listed(it.client_query_id for it in statements),
        "broker_request_ids": _listed(it.broker_request_id for it in statements),
        **{
            name: total(name)
            for name in (
                "segments_queried",
                "segments_processed",
                "servers_queried",
                "servers_responded",
                "docs_scanned",
                "broker_ms",
            )
        },
    }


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
