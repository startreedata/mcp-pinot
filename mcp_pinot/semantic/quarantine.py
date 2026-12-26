"""Serve the models that still fit their lock, and hold back the others.

This is the opt-in alternative to stopping at the first drift. Only a change in a table
can be set aside: a lock or a model that can't be trusted still stops the server. A held
model is not loaded at all, so none of its SQL runs until a restart finds it sound.
"""

from collections.abc import Callable, Mapping
import logging
from pathlib import Path

from .engine import Pinot
from .findings import Findings
from .guard import is_table, parse
from .loader import Loaded
from .locks import LockError, dependency_drift
from .model import Model
from .resolver import shown
from .service import Entry, Service
from .terms import words

logger = logging.getLogger("mcp-pinot.semantic")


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
        """Also refuse SQL on the table of a held model that asks for checks.

        Its checks can't be trusted now, so unlike a healthy model it fails closed.
        """
        closed = [
            model
            for model in self.quarantined.values()
            if model.policy.read_query != "allow"
        ]
        parsed = parse(sql) if closed else None
        if parsed is not None:
            database = self.source.pinot.database
            for model in closed:
                table = model.dataset.table
                if any(is_table(name, table, database) for name in parsed[1]):
                    return [
                        f"{table} isn't open to SQL while its model is out of date.",
                        "Tell the user that there is no answer until its owner has "
                        "checked the model.",
                    ]
        return super().objections(sql, is_multi_stage)


def load_selectively(
    loaded: Loaded,
    lock: Path,
    pinot: Pinot,
    call_id: Callable[[], str | None] = lambda: None,
) -> SelectiveService:
    """Check the approved models against a lock, and serve those without drift.

    A model is also held if it shares its table with one that drifted, because SQL on
    that table would otherwise lose the rules of the held one. Raises LockError for a
    drift that isn't in a table, and if no approved model is left.
    """
    drifted = dependency_drift(loaded, lock, pinot)
    approved = [m for m in loaded.models.values() if m.status == "approved"]
    broken = [m.dataset.table for m in approved if m.id in drifted]
    database = pinot.database
    held = {
        model.id: model
        for model in approved
        if any(
            is_table(model.dataset.table, table, database)
            or is_table(table, model.dataset.table, database)
            for table in broken
        )
    }
    for model_id, found in drifted.items():
        for item in found:
            logger.warning("Model %s is held back: %s", model_id, item)
    for model_id in sorted(held.keys() - drifted.keys()):
        logger.warning(
            "Model %s is held back: it shares a table with a drifted model", model_id
        )
    if len(held) == len(approved):
        lines = [str(item) for found in drifted.values() for item in found]
        raise LockError(lines or ["there is no approved model"])
    kept = {
        name: model for name, model in loaded.models.items() if model.id not in held
    }
    return SelectiveService(Loaded(kept, {}), pinot, held, call_id)
