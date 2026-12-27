"""Serve what still fits its lock, and hold back the rest.

This is the opt-in alternative to stopping at the first drift. Only a change in a table
can be set aside: a lock or a model that can't be trusted still stops the server.

A change that is confined to columns makes stale only what depends on them: dimensions,
measures, metrics and verified queries. Every other change, and one in the time or in a
filter that the model always applies, holds back the whole model, which then isn't
loaded at all. Either way, SQL that a caller wrote is closed for the table until a
restart finds it sound.

With a lock, selective or not, ``LiveLock`` makes the same comparison whenever a
running server reads a table definition again.
"""

from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import suppress
from dataclasses import replace
import logging
from pathlib import Path
from threading import Lock
from typing import Any

from .engine import Pinot
from .findings import Findings
from .guard import is_table, parse
from .loader import Loaded, StaleModel, templates
from .locks import LockError, dependency_drift, live_columns, read_lock
from .model import Model, VerifiedQuery
from .physical import read_table
from .resolver import shown
from .service import Entry, Service
from .source import Hold, Verdict, cost_digest
from .templates import Template
from .terms import words

logger = logging.getLogger("mcp-pinot.semantic")


class LiveLock:
    """Compare a table definition with what was locked for the models on it.

    One instance serves every source. What a definition says is kept for each target,
    the client that read it, so models on one table and copies of them learn of a change
    together. Only verdicts are shared, and never between two targets.
    """

    def __init__(
        self,
        loaded: Loaded,
        entries: Sequence[Mapping[str, Any]],
        database: str,
    ) -> None:
        """Keep the approved models as loaded, and their entries of the lock."""
        facts = {
            entry["id"]: entry["table"]
            for entry in entries
            if entry["status"] == "approved"
        }
        # Narrower copies of a model are judged as the whole model that was locked.
        self._models = {
            model.id: (model, templates(model), facts[model.id])
            for model in loaded.models.values()
            if model.status == "approved" and model.id in facts
        }
        self._database = database
        self._verdicts: dict[tuple[int, str], Verdict] = {}
        self._reads = 0
        self._mutex = Lock()

    def begin(self) -> int:
        """Number a read, before its definition is asked for."""
        with self._mutex:
            self._reads += 1
            return self._reads

    def verdict(self, target: object, model_id: str) -> Verdict | None:
        """Give what the newest read through a target says about a model."""
        with self._mutex:
            return self._verdicts.get((id(target), model_id))

    def observe(
        self,
        target: object,
        read: int,
        model_id: str,
        definition: Mapping[str, Any] | None,
    ) -> Verdict | None:
        """Compare a definition for every model on its table, and keep the verdicts.

        A read that began before the one that is kept changes nothing. The answer is
        the verdict that is kept for ``model_id``, or None if it isn't locked.
        """
        found = self._compare(model_id, definition)
        costs = ""
        if model_id in self._models:
            # _compare logs a definition that can't be read, and holds the table.
            with suppress(Exception):
                name = self._models[model_id][0].dataset.table
                costs = cost_digest(read_table(name, definition))
        with self._mutex:
            for name, (hold, state) in found.items():
                key = id(target), name
                last = self._verdicts.get(key)
                said = hold, state, costs
                same = last and (last.hold, last.state, last.costs) == said
                if last and last.read > read:
                    # A newer read may have reconfirmed the old version. Don't
                    # attach that verdict to a different, slower definition.
                    if name == model_id and not same:
                        return replace(last, superseded=True)
                    continue
                version = last.version if last and same else read
                self._verdicts[key] = Verdict(hold, state, version, read, costs)
            return self._verdicts.get((id(target), model_id))

    def _compare(
        self, model_id: str, definition: Mapping[str, Any] | None
    ) -> dict[str, tuple[Hold | None, object]]:
        """Say for each model on a table what to hold back, and what was found."""
        if model_id not in self._models:
            return {}
        own = self._models[model_id][0].dataset.table
        try:
            found = {
                name: self._stale(model, prepared, old, definition)
                for name, (model, prepared, old) in self._models.items()
                if _on(model, [own], self._database)
            }
        except Exception:
            logger.exception("The table %s can't be compared with its lock", own)
            siblings = [
                name
                for name, (model, _, _) in self._models.items()
                if _on(model, [own], self._database)
            ]
            return {name: (Hold(None), None) for name in siblings}
        if all(stale == (False, frozenset()) for stale in found.values()):
            return {name: (None, stale) for name, stale in found.items()}
        # A model that is held as a whole can have rules that the others lack.
        if any(parts is None for _, parts in found.values()):
            return {name: (Hold(None), stale) for name, stale in found.items()}
        return {name: (Hold(stale[1]), stale) for name, stale in found.items()}

    @staticmethod
    def _stale(
        model: Model,
        prepared: Mapping[str, Template],
        old: Mapping[str, Any],
        definition: Mapping[str, Any] | None,
    ) -> tuple[bool, frozenset[str] | None]:
        """Tell whether a table changed, and which parts of one model that affects."""
        table = read_table(model.dataset.table, definition)
        columns = live_columns(model, prepared, old, table, definition or {})
        if columns is None:
            return True, None
        return bool(columns), _stale_parts(model, prepared, columns)


class SelectiveService(Service):
    """A service that knows which models it holds back."""

    def __init__(
        self,
        loaded: Loaded,
        pinot: Pinot,
        quarantined: Mapping[str, Model],
        call_id: Callable[[], str | None] = lambda: None,
    ) -> None:
        """Serve ``loaded``, and keep the tables of ``quarantined`` models closed."""
        super().__init__(loaded, pinot, call_id=call_id)
        self.quarantined = dict(quarantined)
        self._held_names = {
            words(alias)
            for model in quarantined.values()
            for alias in (model.id, model.dataset.table)
        }

    def _find(self, name: str, findings: Findings) -> Entry | None:
        """Holding a dataset must never redirect its callers to a different one."""
        entry = super()._find(name, findings)
        if entry is None or entry.model.id == name:
            return entry
        # An exact id takes precedence over a table alias. A normalized match
        # must still be unique when the held models are taken into account.
        if name in self.quarantined or (
            name != entry.model.dataset.table and words(name) in self._held_names
        ):
            findings.refuse(
                "NOT_FOUND_OR_NOT_PERMITTED",
                f"There is no dataset {shown(name)} here.",
            )
            return None
        return entry

    def objections(self, sql: str, is_multi_stage: bool = False) -> list[str]:
        """Also refuse SQL on a table that changed since its lock.

        The checks of its models can't be trusted now, so unlike for a healthy table
        this fails closed, whatever their ``policy.read_query`` says.
        """
        changed = [
            *self.quarantined.values(),
            *(
                entry.model
                for entry in self.entries.values()
                if isinstance(entry.model, StaleModel)
            ),
        ]
        parsed = parse(sql) if changed else None
        database = self.source.pinot.database
        for model in changed:
            table = model.dataset.table
            if (
                any(is_table(name, table, database) for name in parsed[1])
                if parsed is not None
                # SQL that can't be read, but names the table.
                else table.lower().rpartition(".")[2] in sql.lower()
            ):
                return [
                    f"{table} isn't open to SQL while its model is out of date.",
                    "Use find_metrics to see what can still be answered, and tell the "
                    "user if nothing can until the owner has checked the model.",
                ]
        return super().objections(sql, is_multi_stage)


def load_selectively(
    loaded: Loaded,
    lock: Path,
    pinot: Pinot,
    call_id: Callable[[], str | None] = lambda: None,
) -> SelectiveService:
    """Check the approved models against a lock, and serve what has no drift.

    A model is also held if it shares its table with one that is held, because it can
    lack the rules of that one. Raises LockError for a drift that isn't in a table, and
    if no approved model is left.
    """
    entries = read_lock(lock)
    drifted = dependency_drift(loaded, entries, pinot)
    approved = [m for m in loaded.models.values() if m.status == "approved"]
    broken: list[str] = []
    changed: list[str] = []
    stale: dict[str, frozenset[str]] = {}
    for model in approved:
        if drift := drifted.get(model.id):
            for item in drift.found:
                logger.warning("Model %s has drifted: %s", model.id, item)
            parts = (
                None
                if drift.columns is None
                else _stale_parts(model, templates(model), drift.columns)
            )
            if parts is None:
                broken.append(model.dataset.table)
            else:
                stale[model.id] = parts
                changed.append(model.dataset.table)
    database = pinot.database
    held = {m.id: m for m in approved if _on(m, broken, database)}
    if len(held) == len(approved):
        lines = [str(item) for drift in drifted.values() for item in drift.found]
        raise LockError(lines or ["there is no approved model"])
    for model_id in sorted(held):
        logger.warning("Model %s is held back as a whole", model_id)
    for model_id in sorted(stale.keys() - held.keys()):
        logger.warning(
            "Model %s is served without: %s",
            model_id,
            ", ".join(sorted(stale[model_id])) or "nothing, but SQL on it is closed",
        )
    kept = {
        name: StaleModel.of(model, stale.get(model.id, ()))
        if model.status == "approved" and _on(model, changed, database)
        else model
        for name, model in loaded.models.items()
        if model.id not in held
    }
    service = SelectiveService(Loaded(kept, {}), pinot, held, call_id)
    service.source.lock = LiveLock(loaded, entries, database)
    return service


def _on(model: Model, tables: Iterable[str], database: str) -> bool:
    own = model.dataset.table
    return any(
        is_table(own, table, database) or is_table(table, own, database)
        for table in tables
    )


def _stale_parts(
    model: Model, prepared: Mapping[str, Template], columns: frozenset[str]
) -> frozenset[str] | None:
    """List what depends on some columns, or None if that is all of the model."""
    dimensions = {d.id for d in model.dimensions if d.column.lower() in columns}
    # Every answer depends on the time, and on the filters that are always applied.
    if time := model.dataset.time:
        times = (time.column, *(item.column for item in time.bucket_columns))
        if any(name.lower() in columns for name in times):
            return None
    if any(item.dimension in dimensions for item in model.dataset.default_filters):
        return None
    measures = {
        measure.id
        for measure in model.measures
        if (measure.column or "").lower() in columns
        or any(item.dimension in dimensions for item in measure.filters)
    }
    metrics = {
        metric.id
        for metric in model.metrics
        # One stale measure is enough, whether it is the usual or the exact one.
        if not measures.isdisjoint(
            [
                *model.measures_of(metric),
                *(item.exact_measure for item in model.metrics_of(metric)),
            ]
        )
    }
    queries = {
        query.id
        for query in model.verified_queries
        if _depends(query, prepared.get(query.id), columns, dimensions, metrics)
    }
    return frozenset(
        f"{kind}[{name}]"
        for kind, found in (
            ("dimensions", dimensions),
            ("measures", measures),
            ("metrics", metrics),
            ("verified_queries", queries),
        )
        for name in found
    )


def _depends(
    query: VerifiedQuery,
    template: Template | None,
    columns: frozenset[str],
    dimensions: set[str],
    metrics: set[str],
) -> bool:
    """Tell whether a verified query reads or asks for something that is stale."""
    used = {item.dimension for item in query.parameters}
    if request := query.request:
        used |= {*request.dimensions, *(item.dimension for item in request.filters)}
        return bool(used & dimensions or metrics.intersection(request.metrics))
    # The template's sources leave out a name that can only be an output column, as in
    # the locks.
    return (
        bool(used & dimensions)
        or template is None
        or any(name.lower() in columns for name in template.sources)
    )
