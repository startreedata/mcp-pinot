"""The questions that the layer answers, each with one kind of result."""

from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import tzinfo
from functools import partial
import logging
from pathlib import Path
import time as clock
from typing import Any

import httpx
import httpx2
import requests

from . import deadlines, verified
from .binding import Bound
from .catalog import Match, best_matches, brief, describe, example, match, within
from .cost import evidence
from .engine import Cache, Pinot
from .findings import Findings, OpenItem, Reason
from .findings import Path as Place
from .guard import is_table, mistakes, parse
from .loader import Loaded, ModelError, StaleModel, load_models, templates
from .lookup import look_up
from .model import DefaultRange, Model, VerifiedQuery
from .question import Outcome, Question
from .replays import Evidence
from .request import (
    LONGEST_TEXT,
    DescribeRequest,
    FindRequest,
    LookupRequest,
    QueryRequest,
    VerifiedRequest,
)
from .resolver import listed, shown
from .results import FollowUp, Result, build, clean, compact
from .source import TRANSPORT_TIMEOUTS, CheckFailedError, Session, Source
from .templates import Template
from .terms import Word, beyond_the_data, has_cause, words
from .timeline import format_instant
from .usage import UsageLog
from .windows import spoken

logger = logging.getLogger("mcp-pinot.semantic")

DESCRIBE, LOOKUP = "describe_dataset", "lookup_values"
QUERY, VERIFIED = "query_metrics", "run_verified_query"
type OnDataset = DescribeRequest | LookupRequest | QueryRequest | VerifiedRequest
# Pinot answered, but the request can't work as it is.
_REFUSED = {"STALE_MODEL", "PARAMETER_INVALID", "INTERNAL_ERROR"}
UNREACHABLE = (requests.RequestException, httpx.HTTPError, httpx2.HTTPError)
# How many datasets one search describes, and how many characters that may take.
_DESCRIBED, _BRIEFS, _NAMES = 20, 24_000, 4_000
# How long one search may read what the tables have. Its answer is of use without that.
_FACTS_SECONDS = 10
_MOST_FOLLOW_UPS = 3
# How many tables the instructions of the server name.
_NAMED = 20
_STALE = "its table changed since the owner last checked it"
# How many characters they have for the names of the tables that are closed to SQL.
_CLOSED = 200


@dataclass(frozen=True, slots=True)
class Entry:
    """A model that is in use, with its checked SQL."""

    model: Model
    templates: Mapping[str, Template]


@dataclass(frozen=True, slots=True)
class _Work:
    """What a tool found out, for the common parts of its result."""

    outcome: Outcome
    follow_ups: Sequence[FollowUp] = ()
    request: Mapping[str, Any] | None = None
    query: VerifiedQuery | None = None


class Service:
    """The models in use, and the tables behind them."""

    def __init__(
        self,
        loaded: Loaded,
        pinot: Pinot,
        now: Callable[[], int] = lambda: clock.time_ns() // 1_000_000,
        call_id: Callable[[], str | None] = lambda: None,
        drafts: bool = False,
        *,
        canonical_ids: bool = False,
        replays: Evidence | None = None,
        usage: UsageLog | None = None,
        cost_classes: frozenset[str] = deadlines.COST_CLASSES,
    ) -> None:
        """Serve the approved models, and with ``drafts`` the others, too.

        With ``replays``, a verified query that the evidence holds back doesn't answer.
        ``usage`` notes on which day each verified query last did. ``cost_classes`` are
        what the caller that this service is for may run. ``total_reply`` enters them as
        a ``cost_scope``. The methods here don't, and only follow a scope around them.
        """
        self.source = Source(pinot, now, call_id)
        self.replays, self.usage = replays, usage
        self.canonical_ids = canonical_ids
        self.cost_classes = cost_classes
        # The datasets that the log has named, because their SQL runs without a check,
        # and whether that is because their table can't be read.
        self._unchecked: Cache[tuple[str, bool], None] = Cache(600)
        self.unusable = len(loaded.problems)
        self.entries: dict[str, Entry] = {}
        for name, problems in loaded.problems.items():
            logger.warning("Model file %s is not used: %s", name, "; ".join(problems))
        approved = {
            model.id for model in loaded.models.values() if model.status == "approved"
        }
        for name, model in loaded.models.items():
            if model.status == "approved" or (drafts and model.id not in approved):
                self.entries[model.id] = Entry(model, templates(model))
                table = model.dataset.table
                if not pinot.is_table_visible(table):
                    logger.warning(
                        "Model file %s is not used: the table filter leaves out %s",
                        name,
                        table,
                    )
            else:
                logger.warning("Model file %s is not used: it is a draft", name)

    @classmethod
    def load(
        cls,
        path: Path | Loaded,
        pinot: Pinot,
        call_id: Callable[[], str | None] = lambda: None,
    ) -> "Service":
        """Read a model file, or a folder of them, of which one has to be usable."""
        loaded = path if isinstance(path, Loaded) else load_models(path)
        service = cls(loaded, pinot, call_id=call_id)
        if not service.entries:
            drafts = [f"{name}: it is a draft" for name in loaded.models]
            raise ModelError([*loaded.lines, *drafts])
        return service

    def session(self, dataset: str) -> Session:
        """Start to work with the table of a dataset, also for SQL of the caller.

        If the table changed since the lock, the whole model has a problem here: only
        what the server compiles can leave out the parts that are stale.
        """
        entry = self.entries[dataset]
        session = self._open(entry)
        if isinstance(entry.model, StaleModel) or session.hold:
            session.bound = replace(session.bound, problem=_STALE)
        return session

    def guide(self, with_names: bool = True) -> str:
        """Tell a client in its instructions what these tools are for.

        If the table filter shows none of the tables, there is nothing to tell.
        """
        if not self._visible():
            return ""
        is_open, closed = self._open_to_sql(with_names)
        rest = (
            " Use read_query only for what these metrics don't cover, and tell the "
            "user that the definition is your own."
        )
        return (
            f"{self._tables(with_names)} metrics with a checked definition. For a "
            "number from them, start with find_metrics, then use query_metrics, or "
            "run_verified_query if a checked question fits. Each result starts with a "
            "verdict. COMPLETE is the whole answer. TRUNCATED rows are only the first "
            "ones, so never call them a total. REFUSED, NEEDS CLARIFICATION and "
            "INCOMPLETE have no numbers: follow next_step, or ask the user, and never "
            "guess. Say which time the numbers cover, and pass on the notices."
            f"{rest if is_open else ''}{closed}"
        )

    def pointer(self) -> str:
        """Point from a tool for SQL to the metrics that are defined already."""
        if not self._visible():
            return ""
        is_open, closed = self._open_to_sql()
        rest = ", and this only for what the metrics don't cover"
        return (
            f"{self._tables()} checked metrics: use find_metrics first for a "
            f"number from them{rest if is_open else ''}.{closed}"
        )

    def _open_to_sql(self, with_names: bool = True) -> tuple[bool, str]:
        """Tell whether a table here is open to SQL, and say which ones aren't."""
        models = [entry.model for entry in self._visible()]
        tables = {model.dataset.table for model in models}
        closed = {
            model.dataset.table: None
            for model in models
            if model.policy.read_query == "refuse"
            or isinstance(model, StaleModel)
            or self.source.held(model.id)
        }
        if not closed:
            return True, ""
        is_open = len(closed) < len(tables)
        names = ", ".join(closed)
        which = f"{names} {'is' if len(closed) == 1 else 'are'}n't"
        if not with_names or len(names) > _CLOSED:
            which = f"{'Some of these' if is_open else 'These'} tables aren't"
        return is_open, (
            f" {which} open to SQL: if no metric fits, tell the user that it isn't "
            "defined here."
        )

    def _tables(self, with_names: bool = True) -> str:
        """Start a sentence about the tables that have a model."""
        names = {entry.model.dataset.table: None for entry in self._visible()}
        if not with_names or len(names) > _NAMED:
            return "The tables that find_metrics lists have"
        return f"{listed(names, _NAMED)} {'has' if len(names) == 1 else 'have'}"

    def _visible(self) -> list[Entry]:
        see = self.source.pinot.is_table_visible
        return [
            entry for entry in self.entries.values() if see(entry.model.dataset.table)
        ]

    def _open(self, entry: Entry) -> Session:
        session = self.source.open(entry.model, entry.templates)
        if isinstance(entry.model, StaleModel):
            session.bound = _without(session.bound, entry.model.stale)
        if hold := session.hold:
            if hold.stale is None:
                session.bound = replace(session.bound, problem=_STALE)
            else:
                session.bound = _without(session.bound, hold.stale)
        by_reason: dict[str, set[str]] = defaultdict(set)
        for name, why in self._held(entry.model).items():
            by_reason[why].add(f"verified_queries[{name}]")
        for why, parts in by_reason.items():
            session.bound = _without(session.bound, frozenset(parts), why)
        return session

    def _held(self, model: Model) -> dict[str, str]:
        """Name the verified queries that replay evidence holds back, with why."""
        return self.replays.held(model) if self.replays else {}

    def _blocked(self, model: Model) -> frozenset[str]:
        """Name the parts that are known to be held, without a look at the table."""
        parts = frozenset(f"verified_queries[{name}]" for name in self._held(model))
        hold = self.source.held(model.id)
        if hold is None:
            return parts
        if hold.stale is not None:
            return parts | hold.stale
        return parts | {
            f"{kind}[{item.id}]"
            for kind, items in (
                ("metrics", model.metrics),
                ("dimensions", model.dimensions),
                ("verified_queries", model.verified_queries),
            )
            for item in items
        }

    def _find(self, name: str, findings: Findings) -> Entry | None:
        """Find a dataset by its id, or by its table."""
        entries = self._visible()
        # A physical table name can be another model's id. A caller with a
        # restricted catalog must never silently get that model's sibling.
        if self.canonical_ids:
            entries = [entry for entry in entries if entry.model.id == name]
        for wanted in (
            lambda model: model.id == name,
            lambda model: model.dataset.table == name,
            lambda model: words(name) in (words(model.id), words(model.dataset.table)),
        ):
            found = [entry for entry in entries if wanted(entry.model)]
            if len(found) == 1:
                return found[0]
        known = listed(entry.model.id for entry in entries)
        findings.refuse(
            "NOT_FOUND_OR_NOT_PERMITTED",
            f"There is no dataset {shown(name)} here."
            + (f" There are: {known}." if known else ""),
        )
        return None

    def filter_types(self, dataset: str) -> dict[str, tuple[str, tzinfo]]:
        """Give each non-text dimension's stored type and default time zone."""
        entry = self._find(dataset, Findings())
        if entry is None:
            return {}
        dimensions = self._open(entry).bound.dimensions
        return {
            name: (item.column.type, item.zone)
            for name, item in dimensions.items()
            if item.column.type != "STRING"
        }

    # The tools.

    def find_metrics(self, request: FindRequest) -> Result:
        """Find what the models have for a question, without a query."""
        findings = Findings()
        entries = self._visible()
        if request.dataset:
            entry = self._find(request.dataset, findings)
            if entry is None:
                return build("refused", findings, executed=False)
            entries = [entry]
        question = words(request.query)
        held = {entry.model.id: self._blocked(entry.model) for entry in entries}
        matches = {
            entry.model.id: match(entry.model, question, held=held[entry.model.id])
            for entry in entries
        }
        ranked = sorted(
            entries,
            key=lambda entry: tuple(-n for n in matches[entry.model.id].score),
        )
        hits = [entry for entry in ranked if matches[entry.model.id].is_hit]
        chosen = (hits or ranked)[:_DESCRIBED]
        facts = self._facts(chosen, findings)
        for entry in chosen:
            # What the table no longer has isn't what the question means. Reading the
            # facts can find a new hold, also for a table that then can't be read.
            name = entry.model.id
            held[name] = self._blocked(entry.model)
            matches[name] = match(entry.model, question, facts.get(name), held[name])
        datasets, _ = within(
            (
                brief(entry.model, facts.get(name), matches[name], question, held[name])
                for entry in chosen
                for name in [entry.model.id]
            ),
            _BRIEFS,
        )
        listed_ids = {item["id"] for item in datasets}
        others, left = within(
            (
                {"id": entry.model.id, "description": entry.model.description}
                for entry in ranked
                if entry.model.id not in listed_ids
            ),
            _NAMES,
        )
        self._remark(question, chosen, matches, findings)
        verdict = f"COMPLETE. {_count(len(datasets), 'dataset')}."
        if not entries:
            verdict = "COMPLETE. No dataset is available here."
        elif question and not hits:
            verdict = "COMPLETE. No metric matches the question."
            where = f"in {ranked[0].model.id}" if request.dataset else "here"
            what = "" if request.dataset or left else ", so these are all datasets"
            findings.notice(
                f"No name {where} matches the question{what}. Read the definitions and "
                "the checked queries before you tell the user that it isn't modeled."
            )
        if left:
            findings.notice(
                f"This leaves out {_count(left, 'dataset')}. To find others, use other "
                + (
                    "words in query, or a dataset id from whoami."
                    if self.canonical_ids
                    else "words in query, or name a table from list_tables in dataset."
                )
            )
        content = {
            "verdict": verdict,
            "datasets": datasets,
            "other_datasets": others,
            "more_datasets": left or None,
        }
        follow_ups = []
        if hits:
            best = best_matches(matches)
            first, found = self.entries[best[0]].model, matches[best[0]]
            if len(best) > 1 and found.score[0]:
                findings.notice(
                    f"{listed(best)} match the question equally well. Ask the user "
                    "which dataset is meant."
                )
            elif arguments := example(first, facts.get(first.id), found, question):
                why = "An example to adapt to the question"
                if "time" in arguments:
                    why += ", above all its time"
                follow_ups.append(FollowUp(why, QUERY, arguments))
        return build("complete", findings, compact(content), follow_ups)

    def _facts(self, entries: Iterable[Entry], findings: Findings) -> dict[str, Bound]:
        """Read the facts of the tables, as long as the controller answers in time."""
        facts: dict[str, Bound] = {}
        unread: defaultdict[str, list[str]] = defaultdict(list)
        silent = "Pinot's controller doesn't answer right now"
        deadline = deadlines.cap(clock.monotonic() + _FACTS_SECONDS)
        for entry in entries:
            name = entry.model.id
            if silent in unread:
                unread[silent].append(name)
            elif clock.monotonic() > deadline:
                unread["Reading the definitions took too long"].append(name)
            else:
                try:
                    facts[name] = self._open(entry).bound
                except UNREACHABLE as error:
                    logger.warning("The facts of %s can't be read", name)
                    unread[_answer_of(error) or silent].append(name)
        for why, names in unread.items():
            fit = "fits its table" if len(names) == 1 else "fit their tables"
            findings.notice(
                f"{why}, so it isn't checked whether {listed(names)} still {fit}."
            )
        return facts

    def _remark(
        self,
        question: Sequence[Word],
        chosen: Sequence[Entry],
        matches: Mapping[str, Match],
        findings: Findings,
    ) -> None:
        """Say what in a question has several meanings, or none."""
        for entry in chosen[:3]:
            for word, ids in matches[entry.model.id].several.items():
                findings.notice(
                    f"In {entry.model.id}, {shown(word)} can mean {listed(ids)}. Ask "
                    "the user which one."
                )
        known: set[int] = set()
        for entry in chosen:
            found = matches[entry.model.id]
            known |= found.names.union(*found.parts.values())
        best = best_matches(matches) if matches else []
        causes = dict.fromkeys(item for name in best for item in matches[name].causes)
        if beyond := beyond_the_data(question, known):
            but = ""
            if causes and has_cause(beyond):
                but = f", beyond what is in {listed(causes)}"
            findings.notice(
                "The numbers here say what happened, not why, nor what will happen. "
                f"They can't answer {listed(shown(word.said) for word in beyond)}{but}."
            )
        if self.unusable:
            findings.notice(
                f"{_count(self.unusable, 'model file')} can't be used. The command "
                "mcp-pinot semantic validate says why."
            )

    def describe_dataset(self, request: DescribeRequest) -> Result:
        """Tell all that is known about one dataset."""

        def work(session: Session, findings: Findings) -> _Work:
            times = None
            try:
                coverage = session.coverage()
            except (CheckFailedError, *UNREACHABLE):
                coverage = None
                findings.notice("Up to when the data is complete isn't known now.")
            if coverage and session.bound.time:
                zone = session.bound.time.zone
                times = {"now": format_instant(coverage.now, zone)}
                if coverage.latest is None:
                    findings.notice("No row has a time before now.")
                if coverage.is_known:
                    through = format_instant(coverage.through, zone)
                    times = {"data_through": through} | times
                if coverage.earliest is not None:
                    start = format_instant(coverage.earliest, zone)
                    times = {"data_from": start} | times
            content = {
                "verdict": "COMPLETE.",
                "dataset": describe(session.bound, times),
            }
            return _Work(Outcome("complete", content))

        return self._on_dataset(DESCRIBE, request, work)

    def lookup_values(self, request: LookupRequest) -> Result:
        """Check the values of a dimension, or find them."""

        def work(session: Session, findings: Findings) -> _Work:
            outcome = look_up(session, request, findings)
            asked = request.model_dump()
            return _Work(outcome, _within(outcome, LOOKUP, asked))

        return self._on_dataset(LOOKUP, request, work)

    def query_metrics(self, request: QueryRequest) -> Result:
        """Compute metrics."""

        def work(session: Session, findings: Findings) -> _Work:
            question = Question(session, request, findings)
            outcome = question.answer()
            follow_ups = [
                FollowUp(item.why, QUERY, question.canonical(item))
                for item in outcome.alternatives
            ]
            return _Work(outcome, follow_ups, question.canonical())

        return self._on_dataset(QUERY, request, work)

    def run_verified_query(self, request: VerifiedRequest) -> Result:
        """Run a query that the owner of the model has checked."""

        def work(session: Session, findings: Findings) -> _Work:
            query = verified.find(session, request, findings)
            if query is None:
                return _Work(Outcome())
            outcome = verified.answer(session, query, request, findings)
            if why := self._held(session.bound.model).get(query.id):
                # The replay found out, or grew too old, while this ran.
                findings.refuse("STALE_MODEL", f"{query.id} can't be used: {why}.")
                return _Work(Outcome())
            if self.usage and outcome.status in ("complete", "truncated"):
                self.usage.note(session.bound.model.id, query.id)
            asked = request.model_dump(exclude={"as_of", "dry_run"})
            # The grain is part of the query, so only the range can change.
            grain = query.request.time.grain if query.request else "total"
            follow_ups = _within(outcome, VERIFIED, asked, grain)
            times = (outcome.content or {}).get("time") or {}
            if ends := {key: times[key] for key in ("start", "end") if key in times}:
                asked["time"] = ends
            return _Work(outcome, follow_ups, asked, query)

        return self._on_dataset(VERIFIED, request, work)

    def objections(self, sql: str, is_multi_stage: bool = False) -> list[str]:
        """Say why some SQL shouldn't run, if the model of its table asks for that.

        The last sentence says what to do instead. SQL that can't be checked runs.
        """
        if changed := self._changed(sql):
            return changed
        try:
            return self._objections(sql, is_multi_stage)
        except Exception:
            logger.exception("read_query runs SQL without a check, since that failed")
            return []

    def _changed(self, sql: str) -> list[str]:
        """Refuse SQL on a table that no longer matches its lock.

        This holds whatever ``policy.read_query`` says. While the definition can't be
        read, what the last one said still counts.
        """
        if self.source.lock is None:
            return []
        parsed = parse(sql)
        database = self.source.pinot.database
        for entry in self._visible():
            table = entry.model.dataset.table
            if not (
                any(is_table(name, table, database) for name in parsed[1])
                if parsed is not None
                else table.lower().rpartition(".")[2] in sql.lower()
            ):
                continue
            try:
                self._open(entry)
            except Exception:
                logger.warning("%s can't be compared with its lock now", table)
            if self.source.held(entry.model.id):
                return [
                    f"{table} isn't open to SQL while it differs from its lock.",
                    "Use find_metrics to see what can still be answered, and tell the "
                    "user if nothing can until the owner has checked the model.",
                ]
        return []

    def _objections(self, sql: str, is_multi_stage: bool) -> list[str]:
        text = sql.lower()
        entries = [
            entry
            for entry in self._visible()
            if entry.model.policy.read_query != "allow"
            # SQL can only leave out the database in front of the name.
            and entry.model.dataset.table.lower().rpartition(".")[2] in text
        ]
        parsed = parse(sql) if entries else None
        if parsed is None:
            return []
        statement, tables = parsed
        database = self.source.pinot.database
        read = [
            entry
            for entry in entries
            if any(
                is_table(name, entry.model.dataset.table, database) for name in tables
            )
        ]
        for entry in read:
            name, table = entry.model.id, entry.model.dataset.table
            if entry.model.policy.read_query == "refuse":
                return [
                    f"{table} isn't open to SQL here.",
                    f"Use find_metrics, and then query_metrics with dataset {name}.",
                    "If no metric fits, tell the user that it isn't defined here.",
                ]
        found: list[str] = []
        for entry in read:
            name = entry.model.id
            try:
                bound = self._open(entry).bound
            except UNREACHABLE as error:
                self._unchecked.get((name, True), partial(_warn_unchecked, name, error))
                continue
            if bound.problem:
                why = f"the model doesn't fit its table: {bound.problem}"
                self._unchecked.get((name, False), partial(_warn_unchecked, name, why))
            elif wrong := mistakes(statement, bound, database, is_multi_stage):
                found += [
                    *wrong,
                    f"Or use query_metrics with dataset {name}, if one of its metrics "
                    "is what the user means.",
                ]
        return found

    # What all results on one dataset have in common.

    def _on_dataset(
        self,
        tool: str,
        request: OnDataset,
        work: Callable[[Session, Findings], _Work],
    ) -> Result:
        findings = Findings()
        entry = self._find(request.dataset, findings)
        if entry is None:
            return build("refused", findings, executed=False)
        session = self._open(entry)
        if isinstance(request, QueryRequest | VerifiedRequest):
            # Refusals and failed probes are still dry runs, including on retry.
            session.dry_run = request.dry_run
        result = self._answer(tool, request, work, session)
        if session.is_stale:
            # The table has changed since its definition was read, and what the request
            # needs can still be there. So start once more, in what is left of the time.
            try:
                reopened = self._open(entry)
            except (TimeoutError, *UNREACHABLE) as error:
                if not deadlines.is_agent():
                    raise
                return _failed_refresh(session, error, findings)
            session = replace(
                session,
                bound=reopened.bound,
                current=reopened.current,
                hold=reopened.hold,
                near=(),
                is_stale=False,
            )
            result = self._answer(tool, request, work, session)
        return result

    def _answer(
        self,
        tool: str,
        request: OnDataset,
        work: Callable[[Session, Findings], _Work],
        session: Session,
    ) -> Result:
        findings, model = Findings(), session.bound.model
        if session.bound.problem:
            findings.refuse(
                "STALE_MODEL",
                f"The model of {model.id} doesn't fit its table: "
                f"{session.bound.problem}.",
            )
            ran = bool(session.ran)
            return build("refused", findings, _origin(session), executed=ran)
        try:
            done = work(session, findings)
            # A late answer is not whole, even if every query of it came in time.
            session.ensure_in_time()
        except (TimeoutError, *UNREACHABLE) as error:
            if not deadlines.is_agent():
                raise
            return _failed_refresh(session, error, findings)
        except CheckFailedError as error:
            if not findings.stop:
                return _failed(session, error.reason, findings)
            # What was wrong before stays wrong when Pinot answers again.
            done = _Work(Outcome())
        outcome = done.outcome
        content = dict(outcome.content or {})
        if not outcome.status:
            if deadlines.is_agent():
                limits = {
                    "TIME_RANGE_TOO_LARGE",
                    "GRAIN_WINDOW_EXCEEDED",
                    "GROUP_BUDGET_EXCEEDED",
                    "SKETCH_STATE_EXCEEDED",
                }
                for reason in findings.reasons:
                    if reason.code in limits:
                        session.forecast = {"class": "D", "limit": reason.code}
                        break
            status = "refused" if findings.reasons else "needs_clarification"
            return build(
                status,  # type: ignore[arg-type]
                findings,
                _origin(session),
                _choices(tool, request, findings) or done.follow_ups,
                executed=bool(session.ran),
            )
        origin = _origin(session, done.query)
        if outcome.status == "planned":
            # The last statement was a check, and not the one of the plan.
            for name in ("sql", "request_id"):
                origin["provenance"].pop(name, None)
        content |= origin
        content["request"] = done.request
        if "rows" in content or outcome.status == "planned":
            filters = model.dataset.default_filters
            content["always_applied"] = [item.text for item in filters]
        if outcome.status == "truncated":
            ways = _narrower(session.bound, done.query)
            content.setdefault("next_step", _all_rows(content, outcome.most, ways))
        return build(
            outcome.status,  # type: ignore[arg-type]
            findings,
            content,
            done.follow_ups,
            executed=bool(session.ran),
        )


def _without(bound: Bound, stale: frozenset[str], why: str = _STALE) -> Bound:
    """Take out the stale parts, as binding does with those that don't fit."""
    # A sensitivity ceiling can remove metrics and verified queries from a copy.
    # Its unavailable list must not restore names absent from that copy.
    model = bound.model
    stale = stale.intersection(
        f"{kind}[{name}]"
        for kind, parts in (
            ("dimensions", model.dimension),
            ("measures", model.measure),
            ("metrics", model.metric),
            ("verified_queries", model.verified_query),
        )
        for name in parts
    )
    return replace(
        bound,
        dimensions={
            name: item
            for name, item in bound.dimensions.items()
            if f"dimensions[{name}]" not in stale
        },
        measures={
            name: item
            for name, item in bound.measures.items()
            if f"measures[{name}]" not in stale
        },
        problems={**bound.problems, **dict.fromkeys(stale, why)},
    )


def _warn_unchecked(name: str, why: object) -> None:
    logger.warning("read_query runs SQL on %s without a check: %s", name, why)


def _answer_of(error: Exception) -> str:
    """Say what the controller answered instead of a definition, if it did answer."""
    response = getattr(error, "response", None)
    if response is not None:
        return f"Pinot's controller answers with HTTP {response.status_code}"
    if isinstance(error, requests.exceptions.InvalidJSONError):
        return "Pinot's controller gives an answer that can't be read"
    return ""


def _failed_refresh(session: Session, error: Exception, findings: Findings) -> Result:
    """Keep the cost and request id of any SQL sent before a metadata refresh."""
    if isinstance(error, (TimeoutError, *TRANSPORT_TIMEOUTS)):
        reason = Reason("TIMEOUT", "The model refresh timed out.")
    else:
        reason = Reason("BROKER_UNAVAILABLE", "Pinot is unavailable.")
    return _failed(session, reason, findings)


def _failed(session: Session, reason: Reason, findings: Findings) -> Result:
    """Say why there are no rows, although Pinot was asked."""
    if reason.code in _REFUSED:
        findings.reasons.append(reason)
        return build("refused", findings, _origin(session))
    return build("incomplete", findings, _origin(session), reason=reason)


def _origin(session: Session, query: VerifiedQuery | None = None) -> dict[str, Any]:
    """Tell where the numbers come from, and what they cost.

    An agent call also gets what Pinot reported, and how much that was.
    """
    model, ran = session.bound.model, session.ran
    last = ran[-1] if ran else None
    checked = query.verified if query else None
    provenance = {
        "model": f"{model.id}@{model.version}",
        "hash": model.hash,
        "owner": model.owner,
        "table": model.dataset.table,
        "verified_query": query.id if query else "",
        "verified_by": f"{checked.by}, {checked.at}" if checked else "",
        "sql": last.sql if last else "",
        "request_id": last.request_id if last else "",
    }
    cost: dict[str, Any] = {
        "queries": len(ran),
        "docs_scanned": sum(item.cost.get("docs_scanned", 0) for item in ran),
        "time_ms": sum(item.cost.get("time_ms", 0) for item in ran),
    }
    if ran and deadlines.is_agent():
        cost["evidence"] = evidence(ran, not session.dry_run)
        cost["answer_query_sent"] = session.answer_query_sent
    if session.forecast:
        cost["prediction"] = session.forecast
    return compact(
        {
            "provenance": compact(provenance),
            "cost": cost if ran or session.forecast else {},
        }
    )


def _narrower(bound: Bound, query: VerifiedQuery | None) -> str:
    """List what a caller can change to get fewer rows."""
    ways = [] if query else ["fewer dimensions", "more filters"]
    if bound.time:
        ways.append("a shorter time range")
    if query and query.parameters:
        ways.append("other parameters")
    return ", or ".join(ways)


def _all_rows(content: Mapping[str, Any], most: int, ways: str) -> str:
    """Say how to get the rows that were cut off."""
    total = content.get("total_rows")
    if total and total <= most:
        return f"For all rows, set limit to {total}."
    if len(content["rows"]) < most:
        other = f", or use {ways}" if ways else ""
        return f"For more rows, raise limit to up to {most}{other}."
    if ways:
        return f"For all rows, use {ways}."
    return f"Tell the user that this shows no more than {most} rows."


def _within(
    outcome: Outcome, tool: str, asked: Mapping[str, Any], grain: str = "total"
) -> list[FollowUp]:
    """Write a call for each other range that works, for tools without a grain."""
    return [
        FollowUp(
            item.why, tool, {**asked, "time": {"start": item.start, "end": item.end}}
        )
        for item in outcome.alternatives
        if (item.grain or "total") == grain
    ]


def _choices(tool: str, request: OnDataset, findings: Findings) -> list[FollowUp]:
    """Write a call for each answer to the one question that is open."""
    if findings.reasons or len(findings.open_items) != 1:
        return []
    [item] = findings.open_items
    content = request.model_dump()
    # A stored value can be longer than a request may have it.
    usable = [
        choice for choice in item.choices if len(str(choice.value)) <= LONGEST_TEXT
    ]
    return [
        FollowUp(
            f"If the user means {_said(item, choice.value)}",
            tool,
            _settled(content, item.path, choice.value),
        )
        for choice in usable[:_MOST_FOLLOW_UPS]
    ]


def _settled(content: Any, path: Place, value: Any) -> Any:
    """Put an answer at its place, and where the request says the same name again."""
    settled = _put(content, path, value)
    if path[0] not in {"metrics", "dimensions"}:
        return settled
    name = content[path[0]][path[1]]
    for part in ("order_by", "having"):
        for index, item in enumerate(content.get(part, ())):
            for kind in ("metric", "dimension"):
                # The same word can stand for a metric here and for a dimension there.
                is_other = f"{kind}s" != path[0] and name in content.get(f"{kind}s", ())
                if item.get(kind) == name and not is_other:
                    settled = _put(settled, (part, index, kind), value)
    return settled


def _said(item: OpenItem, value: Any) -> str:
    if item.code == "TIME_RANGE_REQUIRED":
        return f"the {spoken(DefaultRange(**value))}"
    return clean(str(value), 100)


def _put(content: Any, path: Place, value: Any) -> Any:
    """Copy a request with a value put at one place in it."""
    if not path:
        return value
    first, rest = path[0], path[1:]
    if isinstance(first, int):
        items = [*(content or [])]
        items[first] = _put(items[first], rest, value)
        return items
    inner = dict(content or {})
    inner[first] = _put(inner.get(first), rest, value)
    return inner


def _count(number: int, name: str) -> str:
    return f"{number} {name}{'' if number == 1 else 's'}"
