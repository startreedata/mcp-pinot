"""What the owner of a model should look at, and what to do about it.

``cost_signals`` compares the indexes and star-trees of a lock with those of the tables
now, and forecasts again how costly the metrics and verified queries are. It reads
table definitions only. ``review`` reads the files about replays and use.
"""

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from typing import Any

from .binding import Bound, bind, condition, present_columns
from .compiler import select, window_conditions
from .conditions import Condition
from .forecast import predict
from .loader import Loaded, templates
from .locks import ComparedTable
from .model import Metric, Model, VerifiedQuery
from .physical import Table
from .replays import State, held_back, key_of
from .templates import DEFAULT_FILTERS, LIMIT, TIME_RANGE
from .timeline import DAY, bucket_start, load_zone, shift
from .usage import Usage, last_day
from .windows import Window

INACTIVE_DAYS, OVERDUE_HOURS = 90, 36
type Signal = dict[str, Any]
_WORSE = {"A": 0, "B": 1, "C": 2}
# Whole days, so that a forecast is about the query and not about odd ends.
_WEEK = Window(20_000 * DAY, 20_007 * DAY, None, UTC, "UTC")


def cost_signals(compared: Sequence[ComparedTable]) -> list[Signal]:
    """Forecast changes from the same lock and tables as the drift report."""
    found: list[Signal] = []
    for item in compared:
        model, entry = item.model, item.entry
        if model.status == "approved" and entry["fingerprint"] == model.hash:
            found += _model_signals(model, item.table, entry["table"])
    return found


def _model_signals(
    model: Model, table: Table, old: Mapping[str, Any]
) -> Iterator[Signal]:
    lost = [*_lost(table, old)]
    if not lost:
        return
    about = {"model": model.id, "owner": model.owner}
    for part, what in lost:
        yield about | {
            "signal": "index_lost",
            "part": part,
            "lost": what,
            "action": "Restore it in the table config, or accept the change with sync.",
        }
    bound = bind(model, table, templates(model))
    if bound.problem:
        return
    before = replace(table, parts=_as_locked(table, old))
    for kind, name, sql in _statements(bound):
        was, now = (predict(sql, it)["class"] for it in (before, table))
        if _WORSE[now] > _WORSE[was]:
            is_allowed = now in model.policy.allowed_cost_classes
            yield about | {
                "signal": "cost_class_worse",
                kind: name,
                "was": was,
                "now": now,
                "allowed": is_allowed,
                "action": "Restore the index or the star-tree, or review the budget."
                if is_allowed
                else "The model doesn't allow this class, so such requests are refused "
                "now. Restore the index or the star-tree.",
            }


def _lost(table: Table, old: Mapping[str, Any]) -> Iterator[tuple[str, str]]:
    """List the indexes and star-trees that a lock has and the table doesn't."""
    for part, trees in sorted((old.get("star_trees") or {}).items()):
        now = table.parts.get(part)
        if now is None:
            continue  # The whole part is gone, which is a drift of its own.
        for column, facts in sorted(old["columns"].items()):
            had = ((facts or {}).get("indexes") or {}).get(part) or ()
            gone = set(had) - set(now["indexes"].get(column) or ())
            # Without this setting, a column has a dictionary, which is no loss.
            for index in sorted(gone - {"no_dictionary"}):
                yield part, f"{index} index on {column}"
        for tree in trees:
            if tree not in now["star_trees"]:
                yield part, f"star-tree on {', '.join(tree['dimensions'])}"


def _as_locked(table: Table, old: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Give the parts of a table the indexes and star-trees that a lock has."""
    parts = {}
    for part, now in table.parts.items():
        indexes = dict(now["indexes"])
        for column, facts in old["columns"].items():
            if facts:
                indexes[column] = (facts.get("indexes") or {}).get(part) or []
        trees = (old.get("star_trees") or {}).get(part, now["star_trees"])
        parts[part] = {**now, "indexes": indexes, "star_trees": trees}
    return parts


def _statements(bound: Bound) -> Iterator[tuple[str, str, str]]:
    """Write a typical statement for each metric and each verified query.

    It covers whole days, with the filters that always apply. A metric has no split.
    A verified query with parameters is left out, since its cost depends on them.
    """
    model = bound.model
    for metric in model.metrics:
        if bound.usable("metrics", metric.id):
            yield "metric", metric.id, _aggregate(bound, [metric], [])
    for query in model.verified_queries:
        if query.parameters or not bound.usable("verified_queries", query.id):
            continue
        if sql := _verified(bound, query):
            yield "verified_query", query.id, sql


def _aggregate(
    bound: Bound,
    metrics: Sequence[Metric],
    splits: Sequence[str],
    conditions: Sequence[Condition] = (),
    window: Window = _WEEK,
) -> str:
    model = bound.model
    measures = [name for metric in metrics for name in model.measures_of(metric)]
    dimensions = [bound.dimensions[name] for name in splits]
    return select(
        bound,
        list(dict.fromkeys(measures)),
        dimensions,
        window if bound.time else None,
        [*bound.default_conditions, *(item.sql for item in conditions)],
        100,
        required=present_columns(conditions),
    ).sql


def _verified(bound: Bound, query: VerifiedQuery) -> str | None:
    if (saved := query.request) is not None:
        metrics = [bound.model.metric[name] for name in saved.metrics]
        if saved.exactness == "exact":
            for index, metric in enumerate(metrics):
                if exact := metric.exact_measure:
                    if exact not in bound.measures:
                        return None
                    metrics[index] = metric.model_copy(update={"measure": exact})
        window = _WEEK
        if bound.time:
            name = saved.time.zone or bound.time.spec.zone
            zone = load_zone(name)
            start = bucket_start(_WEEK.start, "day", zone)
            grain = None if saved.time.grain == "total" else saved.time.grain
            window = Window(start, shift(start, 7, "day", zone), grain, zone, name)
        filters = [
            condition(bound.dimensions[item.dimension], item) for item in saved.filters
        ]
        try:
            return _aggregate(bound, metrics, saved.dimensions, filters, window)
        except ValueError:
            # A coarse time column may not support the saved zone and grain.
            return None
    times = window_conditions(bound.time, _WEEK if bound.time else None)
    return bound.templates[query.id].render(
        {
            TIME_RANGE: " AND ".join(times) or "1 = 1",
            DEFAULT_FILTERS: " AND ".join(bound.default_conditions) or "1 = 1",
            LIMIT: "100",
        }
    )


def review(
    loaded: Loaded,
    state: State | None,
    usage: Usage | None,
    now: datetime,
    *,
    inactive_days: int = INACTIVE_DAYS,
    overdue_hours: int = OVERDUE_HOURS,
) -> list[Signal]:
    """List what replays and use say about the approved models."""
    found: list[Signal] = []
    if state is not None:
        found += _late(state, now, overdue_hours)
    models = [item for item in loaded.models.values() if item.status == "approved"]
    records = {record.key: record for record in state.records} if state else {}
    oldest = now.astimezone(UTC).date() - timedelta(days=inactive_days)
    for model in sorted(models, key=lambda item: item.id):
        held = held_back(records, model)
        for query in model.verified_queries:
            about = {
                "model": model.id,
                "version": model.version,
                "verified_query": query.id,
                "owner": model.owner,
            }
            record = records.get(key_of(model, query.id))
            if wrong := held.get(query.id):
                found.append(
                    about
                    | {
                        "signal": "answer_mismatch",
                        "since": wrong.since,
                        "checked_at": wrong.checked_at,
                        "cases": wrong.cases,
                        "action": "Servers answer STALE_MODEL. Run its eval cases, "
                        "fix the data or approve a new version, and replay them all.",
                    }
                )
            elif state is not None and record is None:
                found.append(
                    about
                    | {
                        "signal": "not_replayed",
                        "action": "No replay has matched this build. Run the replay.",
                    }
                )
            elif record is not None and now - datetime.fromisoformat(
                record.checked_at
            ) > timedelta(hours=overdue_hours):
                # A newer model version may have advanced the global replay time.
                found.append(
                    about
                    | {
                        "signal": "replay_overdue",
                        "checked_at": record.checked_at,
                        "action": "Replay this build of the verified query.",
                    }
                )
            if usage is not None:
                last = last_day(usage, model.id, query.id)
                if date.fromisoformat(last or usage.since) <= oldest:
                    found.append(
                        about
                        | {
                            "signal": "inactive",
                            "last_used": last,
                            "tracked_since": usage.since,
                            "action": f"No answer in {inactive_days} days. Decide "
                            "whether to keep it or to retire it.",
                        }
                    )
    return found


def _late(state: State, now: datetime, hours: int) -> Iterator[Signal]:
    done = state.finished_at
    if done and now - datetime.fromisoformat(done) <= timedelta(hours=hours):
        return
    yield {
        "signal": "replay_overdue",
        "last_whole_replay": done,
        "runs_since": state.started - state.finished,
        "action": "No recent replay reached a verdict on every query. Check the "
        "schedule and the target. What is held back stays so.",
    }
