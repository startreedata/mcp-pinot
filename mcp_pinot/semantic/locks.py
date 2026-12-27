"""Lock files: what the tables were like when the models were last checked against them.

A lock file sits next to the model files. It is written by a command and never by hand,
so the model files stay as their owner wrote them. For each model, it holds the model's
version and fingerprint, and the facts of its table that the model relies on: the
columns that it uses, with their types, how a missing value is stored, the unit of a
time and the indexes on them in each part of the table, and the star-trees that hold
them. Nothing else of the table config is copied, so neither credentials nor settings
that change on their own end up in it.

A drift is a difference between the lock and what is there now. Pinot isn't asked for
anything but table definitions.
"""

from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import tempfile
from typing import Any

from .binding import bind
from .checks import trouble
from .engine import Pinot
from .loader import Loaded, ModelError, load_models, templates
from .model import Model
from .physical import Table, as_json, column_indexes, read_table, star_trees
from .segments import SegmentSource, snapshot
from .service import UNREACHABLE
from .templates import Template

FORMAT = "pinot.semantic.lock/v1"
_MODEL_SUFFIXES = {".yaml", ".yml", ".json"}
_ROLES = {
    "dimensionFieldSpecs": "dimension",
    "metricFieldSpecs": "metric",
    "dateTimeFieldSpecs": "date_time",
    "complexFieldSpecs": "complex",
}
_ENTRY_KEYS = {"id": str, "status": str, "version": str, "fingerprint": str}
_STATUSES = {"draft", "approved"}
# This key is only there if it is true.
_PARTITIONED = "segment_partitioned"


class LockError(ValueError):
    """The problems that keep a lock from being written or read, one per line."""

    def __init__(self, problems: Sequence[str]) -> None:
        """Keep the problems and join them into one message."""
        self.problems = list(problems)
        super().__init__("\n".join(self.problems))


@dataclass(frozen=True, slots=True)
class Drift:
    """One way in which a model, its table or the lock differs from the others."""

    subject: str
    text: str

    def __str__(self) -> str:
        """Write it in one line."""
        return f"{self.subject}: {self.text}"


@dataclass(frozen=True, slots=True)
class TableDrift:
    """How the table of one approved model differs from its lock.

    ``columns`` are the names, in small letters, of the columns whose facts differ, if
    nothing else does. With None, the change can't be narrowed to columns, so all of
    the model has to be taken as stale.
    """

    found: Sequence[Drift]
    columns: frozenset[str] | None


def lock_text(path: Path, pinot: Pinot, *, segment_stats: bool = False) -> str:
    """Write the lock of every model in a file or a folder, drafts included.

    With ``segment_stats``, each entry also gets the advisory cardinality of its
    dimension columns, which is never compared for drift.

    Raises LockError if a model can't be read, or doesn't fit its table.
    """
    try:
        loaded = load_models(path)
    except ModelError as error:
        raise LockError(error.problems) from None
    problems = loaded.lines
    if not loaded.models and not problems:
        problems.append(f"{path}: there is no model")
    entries: list[dict[str, Any]] = []
    definition = _definitions(pinot)
    for model in loaded.models.values():
        subject = _subject(model.id, model.status)
        try:
            payload = definition(model.dataset.table)
        except LockError as error:
            problems += [f"{subject}: {line}" for line in error.problems]
            continue
        table = read_table(model.dataset.table, payload)
        if table is None:
            problems.append(f"{subject}: Pinot has no table {model.dataset.table}")
            continue
        if misfits := _misfits(model, table):
            problems += [f"{subject}: doesn't fit its table: {it}" for it in misfits]
            continue
        entry = _entry(model, table, payload or {})
        if segment_stats and model.dimensions:
            try:
                entry["segment_stats"] = _segment_stats(pinot, model, table, entry)
            except UNREACHABLE as error:
                problems.append(f"{subject}: {trouble(error)}")
            except ValueError as error:
                problems.append(f"{subject}: {error}")
        entries.append(entry)
    if problems:
        raise LockError(problems)
    entries.sort(key=lambda entry: (entry["id"], entry["status"]))
    document = {"format": FORMAT, "models": entries}
    return json.dumps(document, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def _segment_stats(
    pinot: Pinot, model: Model, table: Table, entry: Mapping[str, Any]
) -> Mapping[str, Any]:
    if not isinstance(pinot, SegmentSource):
        raise ValueError("this client can't read segment metadata")
    columns = {
        item.column
        if item.column in table.columns
        else table.misspelled(item.column) or item.column
        for item in model.dimensions
    }
    return snapshot(pinot, table.name, entry["table"]["parts"], sorted(columns))


def write_lock(lock: Path, text: str, models: Path | None = None) -> bool:
    """Replace a lock file in one step. Return False if it already has this text.

    ``models`` is the file or folder of the models, which the lock must neither replace
    nor be read as. Only a lock file is replaced, never another file.
    """
    if lock.is_dir():
        raise LockError([f"{lock} is a folder; name a file for the lock"])
    if models is not None:
        _keep_models(lock, models)
    if lock.exists():
        try:
            old = lock.read_bytes().decode("utf-8")
        except UnicodeError:
            old = ""
        if old == text:
            return False
        if not _is_lock(old):
            raise LockError(
                [f"{lock} exists and isn't a lock file; remove it or name another file"]
            )
    lock.parent.mkdir(parents=True, exist_ok=True)
    handle, name = tempfile.mkstemp(dir=lock.parent, prefix=f".{lock.name}.")
    try:
        with os.fdopen(handle, "w", encoding="utf-8", newline="\n") as file:
            file.write(text)
            file.flush()
            os.fsync(file.fileno())
        # A temporary file is only for its owner, and the lock is for everyone.
        os.chmod(name, lock.stat().st_mode & 0o777 if lock.exists() else 0o644)
        os.replace(name, lock)
    except BaseException:
        Path(name).unlink(missing_ok=True)
        raise
    return True


def _keep_models(lock: Path, models: Path) -> None:
    """Refuse a lock that is a model file, by any name, or would be read as one."""
    sources = [models]
    if models.is_dir():
        try:
            sources = [
                file
                for file in models.iterdir()
                if file.suffix.lower() in _MODEL_SUFFIXES
            ]
        except OSError:
            sources = []
    if lock.exists() and any(_same_file(lock, source) for source in sources):
        raise LockError([f"{lock} is a model file; name another file for the lock"])
    folder = models if models.is_dir() else models.parent
    target = lock.resolve()
    suffixes = {lock.suffix.lower(), target.suffix.lower()}
    places = (lock.parent, target.parent)
    if suffixes & _MODEL_SUFFIXES and any(_same_file(it, folder) for it in places):
        raise LockError(
            [f"{lock} would be read as a model; give it another suffix, such as .lock"]
        )


def _is_lock(text: str) -> bool:
    try:
        content = json.loads(text)
    except ValueError:
        return False
    return isinstance(content, dict) and content.get("format") == FORMAT


def read_lock(lock: Path) -> list[dict[str, Any]]:
    """Read the entries of a lock file. Raises LockError if it isn't one."""
    return _parse_lock(lock, _lock_bytes(lock))


def _lock_bytes(lock: Path) -> bytes:
    try:
        return lock.read_bytes()
    except (OSError, ValueError) as error:
        raise LockError([f"{lock}: can't be read: {error}"]) from None


def _parse_lock(lock: Path, data: bytes) -> list[dict[str, Any]]:
    try:
        content = json.loads(data.decode("utf-8-sig"))
    except ValueError as error:
        raise LockError([f"{lock}: can't be read: {error}"]) from None
    if not isinstance(content, dict) or content.get("format") != FORMAT:
        raise LockError([f"{lock}: is not a lock file of the format {FORMAT}"])
    entries = content.get("models")
    if not isinstance(entries, list):
        raise LockError([f"{lock}: models: write a list"])
    problems: list[str] = []
    seen: set[tuple[str, str]] = set()
    for index, entry in enumerate(entries, 1):
        place = f"{lock}: models[{index}]"
        if not isinstance(entry, dict):
            problems.append(f"{place}: write keys and values here")
            continue
        for key, kind in _ENTRY_KEYS.items():
            if not isinstance(entry.get(key), kind):
                problems.append(f"{place}.{key}: write a text")
        model_id, status = entry.get("id"), entry.get("status")
        if isinstance(status, str) and status not in _STATUSES:
            problems.append(f"{place}.status: write draft or approved")
        table = entry.get("table")
        if not isinstance(table, dict) or not isinstance(table.get("columns"), dict):
            problems.append(f"{place}.table: write the table with its columns")
        # Only texts can name a model twice; anything else is a problem already.
        if isinstance(model_id, str) and isinstance(status, str):
            if (model_id, status) in seen:
                problems.append(f"{place}: {_subject(model_id, status)} is there twice")
            seen.add((model_id, status))
    if problems:
        raise LockError(problems)
    return entries


def check_drift(
    path: Path | Loaded, lock: Path, pinot: Pinot | None, *, drafts: bool = True
) -> list[Drift]:
    """List how models, their tables and a lock differ. Nothing means no drift.

    Without ``pinot``, only the models are compared with the lock. Without ``drafts``,
    only approved models count, as for a server. Nothing is raised for what a lock,
    a model or Pinot can be wrong about: that is a drift, too.
    """
    return check_drift_with_hash(path, lock, pinot, drafts=drafts)[0]


@dataclass(frozen=True, slots=True)
class ComparedTable:
    """One model with the exact table and lock entry used for a drift report."""

    model: Model
    table: Table
    entry: Mapping[str, Any]


def check_drift_with_hash(
    path: Path | Loaded,
    lock: Path,
    pinot: Pinot | None,
    *,
    drafts: bool = True,
    compared: list[ComparedTable] | None = None,
) -> tuple[list[Drift], str | None]:
    """Return the drift and the SHA-256 of the exact lock bytes compared, if read."""
    digest = None
    try:
        data = _lock_bytes(lock)
        digest = hashlib.sha256(data).hexdigest()
        entries = _parse_lock(lock, data)
    except LockError as error:
        return [Drift("lock", line) for line in error.problems], digest
    try:
        loaded = path if isinstance(path, Loaded) else load_models(path)
    except ModelError as error:
        return [Drift("models", line) for line in error.problems], digest
    definition = _definitions(pinot) if pinot is not None else None
    return _compare(loaded, entries, definition, drafts, compared), digest


def _compare(
    loaded: Loaded,
    entries: Sequence[Mapping[str, Any]],
    definition: Callable[[str], dict[str, Any] | None] | None,
    drafts: bool,
    compared: list[ComparedTable] | None = None,
) -> list[Drift]:
    """List the drift of models from the entries of a lock that was read already."""
    found = [
        Drift(name, problem)
        for name, problems in loaded.problems.items()
        for problem in problems
    ]
    models = {
        (model.id, model.status): model
        for model in loaded.models.values()
        if drafts or model.status == "approved"
    }
    locked = {
        (entry["id"], entry["status"]): entry
        for entry in entries
        if drafts or entry["status"] == "approved"
    }
    for key in sorted(locked.keys() - models.keys()):
        found.append(Drift(_subject(*key), "is in the lock, but there is no model"))
    for key in sorted(models):
        texts = _drift(models[key], locked.get(key), definition, compared)
        found += [Drift(_subject(*key), text) for text in texts]
    return found


def check_for_serving(
    loaded: Loaded, lock: Path, pinot: Pinot
) -> tuple[list[Drift], list[dict[str, Any]]]:
    """Check the approved models, and return the lock entries that were compared.

    A server keeps them, so that it never reads the file again.
    """
    try:
        entries = read_lock(lock)
    except LockError as error:
        return [Drift("lock", line) for line in error.problems], []
    return _compare(loaded, entries, _definitions(pinot), drafts=False), entries


def live_columns(
    model: Model,
    prepared: Mapping[str, Template],
    old: Mapping[str, Any],
    table: Table | None,
    payload: Mapping[str, Any],
) -> frozenset[str] | None:
    """Name the columns whose answers can differ now from when they were locked.

    None means that all of the model can be affected. Indexes and star-trees are left
    out: they change what a query costs, which is forecast from the table as it is.
    """
    if table is None or bind(model, table, prepared).problem:
        return None
    now = _facts(model, table, payload, old)
    others = (old.keys() | now.keys()) - {"columns", "star_trees"}
    if any(old.get(key) != now.get(key) for key in others):
        return None
    was, has = old["columns"], now["columns"]
    return frozenset(
        name.lower()
        for name in was.keys() | has.keys()
        if name not in was
        or name not in has
        or _unindexed(was[name]) != _unindexed(has[name])
    )


def _unindexed(facts: Mapping[str, Any] | None) -> dict[str, Any] | None:
    if facts is None:
        return None
    return {key: value for key, value in facts.items() if key != "indexes"}


def dependency_drift(
    loaded: Loaded, entries: Sequence[Mapping[str, Any]], pinot: Pinot
) -> dict[str, TableDrift]:
    """Return the table drift of each approved model that has any, by model id.

    Raises LockError for every other drift: a lock or a model file that can't be read,
    and a model that changed since it was locked, has no entry or is gone. Those say
    that the approval itself can't be trusted, so no model can be set aside for them.
    """
    # One snapshot for both passes: a lock that is replaced in between must not turn
    # a changed model into a table drift.
    if unapproved := _compare(loaded, entries, None, drafts=False):
        raise LockError([str(item) for item in unapproved])
    approved = {
        _subject(model.id, model.status): model
        for model in loaded.models.values()
        if model.status == "approved"
    }
    locked = {_subject(entry["id"], entry["status"]): entry for entry in entries}
    # Each table is read once, so that what is found and what it means can't differ.
    definition = _definitions(pinot)
    found: dict[str, list[Drift]] = {}
    for item in _compare(loaded, entries, definition, drafts=False):
        found.setdefault(item.subject, []).append(item)
    return {
        approved[subject].id: TableDrift(
            items,
            _changed_columns(approved[subject], locked[subject]["table"], definition),
        )
        for subject, items in found.items()
    }


def _changed_columns(
    model: Model,
    old: Mapping[str, Any],
    definition: Callable[[str], dict[str, Any] | None],
) -> frozenset[str] | None:
    """Name the columns that account for the whole drift of a table, if they can."""
    try:
        payload = definition(model.dataset.table)
    except LockError:
        return None
    table = read_table(model.dataset.table, payload)
    if table is None or bind(model, table, templates(model)).problem:
        return None
    now = _facts(model, table, payload or {}, old)
    if any(old.get(key) != now.get(key) for key in (old.keys() | now) - {"columns"}):
        return None
    was, has = old["columns"], now["columns"]
    changed = frozenset(
        name.lower()
        for name in was.keys() | has.keys()
        if name not in was or name not in has or was[name] != has[name]
    )
    return changed or None


def _facts(
    model: Model,
    table: Table,
    payload: Mapping[str, Any],
    old: Mapping[str, Any],
) -> dict[str, Any]:
    """Describe the table as it is now, in the terms of an entry that was locked."""
    now = _entry(model, table, payload)["table"]
    # An older lock has no routing, and stays valid without it.
    if "routing" not in old:
        now.pop("routing", None)
    else:
        now.setdefault("routing", {part: _routing({}) for part in now["parts"]})
    return now


def _drift(
    model: Model,
    entry: Mapping[str, Any] | None,
    definition: Callable[[str], dict[str, Any] | None] | None,
    compared: list[ComparedTable] | None,
) -> Iterator[str]:
    if entry is None:
        yield "is not in the lock"
        return
    if entry["version"] != model.version:
        yield (
            "the model changed since the lock was written: version "
            f"{entry['version']} is now {model.version}"
        )
    elif entry["fingerprint"] != model.hash:
        yield (
            "the model changed since the lock was written, but its version is still "
            f"{model.version}"
        )
    if definition is None:
        return
    name = model.dataset.table
    try:
        payload = definition(name)
    except LockError as error:
        yield from error.problems
        return
    table = read_table(name, payload)
    if table is None:
        yield f"Pinot has no table {name}"
        return
    if compared is not None:
        compared.append(ComparedTable(model, table, entry))
    now = _facts(model, table, payload or {}, entry["table"])
    yield from _differences(entry["table"], now)
    yield from (f"doesn't fit its table: {it}" for it in _misfits(model, table))


def _definitions(pinot: Pinot) -> Callable[[str], dict[str, Any] | None]:
    """Read each table's definition once, and say why one can't be read."""
    read: dict[str, dict[str, Any] | None] = {}
    failures: dict[str, str] = {}

    def definition(name: str) -> dict[str, Any] | None:
        if name not in read and name not in failures:
            if not pinot.is_table_visible(name):
                failures[name] = f"the table filter leaves out {name}"
            else:
                try:
                    read[name] = pinot.get_table_definition(name)
                except UNREACHABLE as error:
                    failures[name] = trouble(error)
        if name in failures:
            raise LockError([failures[name]])
        return read[name]

    return definition


def _misfits(model: Model, table: Table) -> list[str]:
    bound = bind(model, table, templates(model))
    found = [bound.problem] if bound.problem else []
    return found + [
        f"{place}: {text}" for place, text in sorted(bound.problems.items())
    ]


def _entry(model: Model, table: Table, payload: Mapping[str, Any]) -> dict[str, Any]:
    """Describe a model, and what its table has of the columns that it uses."""
    parts = {
        key: config
        for key in ("offline", "realtime")
        if isinstance(config := payload.get(key), dict)
    }
    configs = list(parts.values())
    schema = payload.get("schema")
    roles = _roles(schema if isinstance(schema, dict) else {})
    indexes = {part: column_indexes(config) for part, config in parts.items()}
    columns: dict[str, Any] = {}
    for name in _used(model):
        found = name if name in table.columns else table.misspelled(name)
        column = table.columns.get(found or "")
        if column is None:
            columns[name] = None
            continue
        columns[column.name] = {
            "kind": roles.get(column.name, "dimension"),
            "type": column.type,
            "single_value": column.single_value,
            "default": as_json(column.default),
            "stores_nulls": column.stores_nulls,
            "time_unit": column.clock.unit if column.clock else None,
            "indexes": {
                part: sorted(found.get(column.name, ()))
                for part, found in indexes.items()
            },
        }
        if column.segment_partitioned:
            # Left out otherwise, so that the locks of other tables stay as they are.
            columns[column.name][_PARTITIONED] = True
    used = {name for name, facts in columns.items() if facts is not None}
    # COUNT(*) can use a tree even if the model names none of its dimensions.
    if any(item.aggregation == "count" for item in model.measures):
        used.add("*")
    times = {
        own
        for config in configs
        if isinstance(
            own := (config.get("segmentsConfig") or {}).get("timeColumnName"), str
        )
    }
    facts: dict[str, Any] = {
        "name": table.name,
        "parts": list(parts),
        "upsert": table.is_upsert,
        "segment_time_columns": sorted(times),
        "columns": dict(sorted(columns.items())),
        "star_trees": {
            part: star_trees(config, used) for part, config in parts.items()
        },
    }
    routing = {part: _routing(config) for part, config in parts.items()}
    # Left out where nothing is set, so that the locks of other tables stay the same.
    if any(value for found in routing.values() for value in found.values()):
        facts["routing"] = routing
    return {
        "id": model.id,
        "status": model.status,
        "version": model.version,
        "fingerprint": model.hash,
        "table": facts,
    }


def _routing(config: Mapping[str, Any]) -> dict[str, Any]:
    """Describe how the broker of one part picks segments and their servers."""
    routing = config.get("routing")
    routing = routing if isinstance(routing, dict) else {}
    pruners = routing.get("segmentPrunerTypes")
    selector = routing.get("instanceSelectorType")
    return {
        "segment_pruners": sorted(str(item).lower() for item in pruners)
        if isinstance(pruners, list)
        else [],
        "instance_selector": selector if isinstance(selector, str) else None,
    }


def _used(model: Model) -> set[str]:
    """Name the columns that a model reads, also in its verified SQL.

    A tagged column counts too, because governed SQL can read it although nothing else
    in the model does. Its name can differ in case from the table's.
    """
    names = set(model.columns)
    names |= {item.column for item in model.dimensions}
    names |= {item.column for item in model.measures if item.column}
    if time := model.dataset.time:
        names |= {time.column, *(item.column for item in time.bucket_columns)}
    for template in templates(model).values():
        names |= template.sources
    return names


def _roles(schema: Mapping[str, Any]) -> dict[str, str]:
    roles: dict[str, str] = {}
    for key, role in _ROLES.items():
        for spec in schema.get(key) or []:
            if isinstance(spec, dict) and isinstance(spec.get("name"), str):
                roles[spec["name"]] = role
    older = schema.get("timeFieldSpec") or {}
    spec = older.get("outgoingGranularitySpec") or older.get("incomingGranularitySpec")
    if isinstance(spec, dict) and isinstance(spec.get("name"), str):
        roles[spec["name"]] = "date_time"
    return roles


def _differences(old: Any, new: Any, place: str = "") -> Iterator[str]:
    """Say what is different, one line for each value."""
    if isinstance(old, dict) and isinstance(new, dict):
        for key in sorted(old.keys() | new.keys(), key=str):
            here = f"{place}.{key}" if place else str(key)
            if key == _PARTITIONED and True in (old.get(key), new.get(key)):
                yield from _differences(old.get(key, False), new.get(key, False), here)
            elif key not in new:
                yield f"{here}: was {_shown(old[key])}, and the model no longer uses it"
            elif key not in old:
                yield f"{here}: is {_shown(new[key])}, and isn't in the lock"
            else:
                yield from _differences(old[key], new[key], here)
    elif old != new:
        if new is None and isinstance(old, dict):
            yield f"{place}: the table no longer has it"
        else:
            yield f"{place}: was {_shown(old)}, is now {_shown(new)}"


def _shown(value: object) -> str:
    if value is None:
        return "nothing"
    if isinstance(value, str):
        return value
    return json.dumps(value, sort_keys=True, ensure_ascii=False)


def _subject(model_id: str, status: str) -> str:
    return f"{model_id} ({status})"


def _same_file(one: Path, other: Path) -> bool:
    """Tell whether two paths lead to one file or folder, also through links."""
    try:
        return os.path.samefile(one, other)
    except OSError:
        return False
