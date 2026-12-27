"""Answer a question whose query the owner of the model has checked."""

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from math import isfinite
import re
from typing import Any

from sqlglot import exp

from . import deadlines, resolver
from .answers import number, scaled
from .binding import condition
from .budget import (
    Counts,
    Size,
    call_name,
    format_bytes,
    groups_limit,
    partitioned_counts,
    shape_of,
    why_untrusted,
    written_size,
)
from .engine import EVERY_GROUP, UNREADABLE, Answer
from .findings import Findings, Reason
from .model import OutputColumn, Parameter, SavedRequest, VerifiedQuery
from .physical import (
    NUMBERS,
    WHOLE,
    Column,
    as_json,
    is_writable,
    literal,
    quote,
    shown_value,
)
from .question import (
    DEFAULT_ROWS,
    Outcome,
    Question,
    covered,
    describe_batch,
    last_complete,
    settle_time,
    time_content,
)
from .request import Filter, ParameterValue, QueryRequest, TimeSpec, VerifiedRequest
from .results import clean
from .source import CheckFailedError, Session
from .syntax import (
    KEEPS_LEAST,
    function_name,
    handles_nonfinite,
    is_call,
    leaves_out,
    literal_value,
    takes_values,
)
from .templates import DEFAULT_FILTERS, LIMIT, TIME_RANGE, Partner, Template, slot_of
from .terms import closest
from .windows import describe

type Given = Mapping[str, tuple[int, ParameterValue]]

# These return one of the stored values, which may be the default.
_EXTREMA = {"MIN", "MAX", "MINLONG", "MAXLONG"}
_ONE_OF_THEM = (
    KEEPS_LEAST
    | _EXTREMA
    | {
        "MODE",
        "FIRSTWITHTIME",
        "LASTWITHTIME",
        "GREATEST",
        "LEAST",
    }
)
_ESTIMATES = re.compile(
    r"HLL|SKETCH|SMART|TDIGEST|KLL|(COUNT|RAW)ULL|PERCENTILE(RAW)?EST"
)
# For no rows, these are right to be 0, and those below are Infinity or NaN. All others
# give a number that can also be a real result, and so does what is computed from one.
_ZERO_FOR_NOTHING = re.compile(r"COUNT|SUM|HISTOGRAM")
_NO_NUMBER_FOR_NOTHING = re.compile(
    r"(MIN|MAX|AVG|MODE|PERCENTILE(TDIGEST)?|(STDDEV|COVAR|VAR)POP)\d*"
)
_DIVIDES = {"DIV", "DIVIDE", "INTDIV"}
# These have no number for 0 in the argument at this place.
_NOT_FOR_0 = dict.fromkeys(_DIVIDES | {"MOD"}, 1)
_NOT_FOR_0 |= dict.fromkeys(("LN", "LOG", "LOG2", "LOG10"), 0)


def find(
    session: Session, request: VerifiedRequest, findings: Findings
) -> VerifiedQuery | None:
    """Find the query that a caller names."""
    bound = session.bound
    known = bound.model.verified_query
    query = known.get(request.id)
    if query is None:
        near = closest(request.id, known) or list(known)
        hint = f" It has {resolver.listed(near)}." if near else ""
        findings.refuse(
            "QUERY_NOT_MODELED",
            f"{bound.model.id} has no verified query {resolver.shown(request.id)}."
            f"{hint}",
        )
    elif reason := bound.problems.get(f"verified_queries[{query.id}]"):
        text = f"{query.id} can't be used: {reason.rstrip('.')}."
        findings.refuse("STALE_MODEL", text)
        return None
    return query


def answer(
    session: Session,
    query: VerifiedQuery,
    request: VerifiedRequest,
    findings: Findings,
) -> Outcome:
    """Run a verified query with the caller's parameters and range."""
    given = _given(query, request, findings)
    if query.request is not None:
        found = _structured(session, query, query.request, request, given, findings)
    else:
        found = _Written(session, query, request, given, findings).answer()
    if found.content is not None:
        found.content["summary"] = _summary(query, found.content["summary"])
    return found


def _summary(query: VerifiedQuery, covers: str) -> str:
    """Say the question, what this answer covers, and how the owner explains it."""
    asks, explains = (
        clean(text.strip(), 600) for text in (query.question, query.description)
    )
    return " ".join(
        text if text.endswith((".", "!", "?")) else f"{text}."
        for text in (asks, covers, explains)
        if text
    )


def _given(query: VerifiedQuery, request: VerifiedRequest, findings: Findings) -> Given:
    """Match the caller's parameters with those of the query."""
    known = {item.name: item for item in query.parameters}
    given: dict[str, tuple[int, ParameterValue]] = {}
    for index, value in enumerate(request.parameters):
        place = f"parameters[{index}]"
        if value.name not in known:
            has = f"only {', '.join(known)}" if known else "and takes none"
            findings.refuse(
                "PARAMETER_INVALID",
                f"{place}: {query.id} has no parameter {resolver.shown(value.name)}, "
                f"{has}.",
            )
        elif value.name in given:
            findings.refuse(
                "PARAMETER_INVALID",
                f"{place}: {value.name} is there twice. Name each parameter once.",
            )
        else:
            given[value.name] = index, value
    for name, item in known.items():
        if item.required and name not in given:
            text = f" {item.description}" if item.description else ""
            findings.ask(
                "PARAMETER_REQUIRED",
                ("parameters",),
                f"{query.id} needs a value for {name}.{text}",
            )
    return given


def _structured(
    session: Session,
    query: VerifiedQuery,
    saved: SavedRequest,
    request: VerifiedRequest,
    given: Given,
    findings: Findings,
) -> Outcome:
    """Run a query that is saved as a request, with parameters as further filters."""
    dimensions = {item.name: item.dimension or "" for item in query.parameters}
    filters = [
        (
            ("parameters", index),
            Filter(dimension=dimensions[name], op="in", values=value.values),
        )
        for name, (index, value) in given.items()
    ]
    asked = QueryRequest(
        dataset=session.bound.model.id,
        metrics=saved.metrics,
        dimensions=saved.dimensions,
        time=TimeSpec(range=request.time, grain=saved.time.grain, zone=saved.time.zone),
        order_by=saved.order_by,
        having=saved.having,
        limit=request.limit or saved.limit,
        exactness=saved.exactness,
        as_of=request.as_of,
        dry_run=request.dry_run,
    )
    question = Question(session, asked, findings, filters, time_path=("time",))
    # The owner wrote these, so they need no lookup.
    for item in saved.filters:
        chosen = session.bound.dimensions[item.dimension]
        found = condition(chosen, item)
        question.conditions.append(found)
        question.kept.append(resolver.in_words(chosen, found))
    question.used |= {item.dimension for item in saved.filters}
    return question.answer()


@dataclass(frozen=True, slots=True)
class _Output:
    """An output column of the SQL.

    ``column`` is the column of the table whose stored values it shows, if it does.
    With ``is_plain``, it shows them as they are, and not only the largest one.
    ``evidence`` are the places in a row of what tells whether there is a value: the
    count of the rows that an aggregate had, what the SQL divides by, or a time in
    milliseconds. It is 0 if there is none. Inactive branches contribute 1.
    """

    spec: OutputColumn
    column: Column | None
    is_plain: bool
    evidence: Sequence[int]
    # Zero when a CASE chose an explicit result that can equal the stored marker.
    marker_check: int | None

    def read(self, value: Any, kind: str, row: Sequence[Any]) -> Any:
        """Read a cell: a number in its unit, or nothing for a missing value."""
        if self.marker_check is not None:
            flag = row[self.marker_check]
            if isinstance(flag, bool) or flag not in (0, 1, "0", "1"):
                raise CheckFailedError(UNREADABLE)
        if value is None or self._is_missing(value, kind, row):
            return None
        is_number = kind in NUMBERS or (
            kind == "OBJECT" and type(value) in {int, float}
        )
        if not is_number:
            return value
        found = number(value)
        is_text = found is None or kind == "BIG_DECIMAL"
        if is_text and self.is_plain and self.spec.scale == 1:
            # A stored Infinity is a value, and a decimal keeps all of its digits.
            return value
        if found is not None and kind in WHOLE:
            found = int(found)
        return scaled(found, self.spec)

    def _is_missing(self, value: Any, kind: str, row: Sequence[Any]) -> bool:
        try:
            # Pinot writes a decimal, NaN and Infinity as text.
            proofs = [float(row[place] or 0) for place in self.evidence]
        except (TypeError, ValueError):
            raise CheckFailedError(UNREADABLE) from None
        if not all(proof and isfinite(proof) for proof in proofs):
            return True
        if kind == "OBJECT" and value in ("Infinity", "-Infinity", "NaN"):
            return True
        column = self.column
        return bool(
            column
            and column.marks_missing
            and as_json(column.default) in (value, number(value))
            and (self.marker_check is None or row[self.marker_check] in (1, "1"))
        )


class _Written:
    """A query that is written in SQL, with literals of the server in its slots."""

    def __init__(
        self,
        session: Session,
        query: VerifiedQuery,
        request: VerifiedRequest,
        given: Given,
        findings: Findings,
    ) -> None:
        self.session, self.query, self.request = session, query, request
        self.given, self.findings = given, findings
        # The parameters with their values as they were read, for the summary.
        self.said: list[str] = []
        self.bound, self.policy = session.bound, session.bound.model.policy
        self.template: Template = self.bound.templates[query.id]
        # Pinot takes the name of a column in any case.
        self.table = {
            name.lower(): column for name, column in self.bound.table.columns.items()
        }
        self.comparisons: dict[tuple[str, Partner], str] = {}
        self.extra: dict[str, str] = {}
        self.outputs = self._outputs()

    def answer(self) -> Outcome:
        """Fill the slots, run the SQL and read its rows."""
        session, findings, request = self.session, self.findings, self.request
        functions = {
            call_name(call) for call in self.template.select.find_all(exp.Anonymous)
        }
        if "SEGMENTPARTITIONEDDISTINCTCOUNT" in functions:
            findings.refuse(
                "EXACTNESS_UNAVAILABLE",
                f"The SQL of {self.query.id} adds distinct counts across segments. "
                "Values can occur in more than one segment. Use DISTINCTCOUNT instead.",
            )
            return Outcome()
        if functions & {"DISTINCTCOUNT", "DISTINCTCOUNTMV"}:
            current = {key.lower(): col for key, col in session.exact_columns().items()}
        else:
            current = self.table
        if columns := partitioned_counts(self.template.select, current):
            # No parameter and no range changes that, so nothing needs to be asked.
            findings.refuse(
                "EXACTNESS_UNAVAILABLE",
                f"The SQL of {self.query.id} needs an exact distinct count, but "
                f"{why_untrusted(columns)}. Its owner can use DISTINCTCOUNTHLL.",
            )
            return Outcome()
        coverage, window = settle_time(
            session, TimeSpec(range=request.time), request.as_of, findings, ("time",)
        )
        slots = {
            TIME_RANGE: " AND ".join(filter(None, session.near)) or "1 = 1",
            DEFAULT_FILTERS: " AND ".join(self.bound.default_conditions),
        }
        for item in self.query.parameters:
            if item.name in self.given:
                slots[item.name] = self._literal(item, *self.given[item.name])
        if findings.stop:
            unit = request.time.to_date
            return Outcome(alternatives=last_complete(session, unit, window, findings))
        most = min(self.policy.max_rows, session.broker_rules().rows - 1)
        limit = min(request.limit or DEFAULT_ROWS, most)
        if request.limit > most:
            findings.notice(f"The limit was lowered to {most}, the most allowed.")
        extra = [f"{expr} AS {quote(name)}" for expr, name in self.extra.items()]
        fetch = limit + 1
        options = [*EVERY_GROUP, f"numGroupsLimit={groups_limit(self.policy)}"]
        plan: dict[str, str] = {}
        groups: int | None = None
        if deadlines.is_agent():
            options, plan, groups = self._budget()
            if findings.stop:
                return Outcome()
            if groups is not None:
                # Rows up to one more than the groups that are allowed count them.
                fetch = max(fetch, groups + 1)
        sql = self.template.render(
            {**slots, LIMIT: str(fetch)}, extra, comparisons=self.comparisons
        )
        if denied := session.plan_cost(sql):
            findings.reasons.append(denied)
            return Outcome()
        covers = f"For {covered(coverage, window)}"
        if self.said:
            covers += f"{',' if window else ''} with {', and '.join(self.said)}"
        content: dict[str, Any] = {
            "summary": f"{covers}.",
            "columns": self._columns(),
            "approximation": self._approximation(),
            **time_content(session, coverage, window),
        }
        if request.dry_run:
            return Outcome("planned", content | {"plan": {"sql": sql} | plan})
        if groups is not None and self.template.select.args.get("having"):
            probe = self.template.render(
                {**slots, LIMIT: str(groups + 1)},
                extra,
                before_having=True,
                comparisons=self.comparisons,
            )
            if self._over_budget(session.run(probe, options), groups + 1, groups):
                return Outcome()
        found = session.run(sql, options, main=True)
        if self._over_budget(found, fetch, groups):
            return Outcome()
        if window and coverage:
            describe(window, coverage, findings)
        describe_batch(session, coverage, window, findings)
        rows = self._rows(found)
        more = len(rows) > limit
        self._say_names(rows[:limit])
        content |= {
            "rows": rows[:limit],
            "total_rows": None if more else len(rows),
        }
        self._repeat_rules()
        return Outcome("truncated" if more else "complete", content, most=most)

    # What the SQL may take, in a call with a budget.

    def _over_budget(self, found: Answer, fetch: int, groups: int | None) -> bool:
        self._check(found, fetch)
        if groups is None or len(found.rows) <= groups:
            return False
        self.findings.refuse(
            "GROUP_BUDGET_EXCEEDED",
            f"The SQL of {self.query.id} has too many groups. Use other parameters "
            "or a shorter time range.",
            limit=groups,
            requested=f"at least {len(found.rows)}",
        )
        return True

    def _budget(self) -> tuple[list[str], dict[str, str], int | None]:
        """Hold the SQL against the groups and memory that the policy allows.

        A dry run and a real run do the same here. Exact distinct counts, and sketches
        that are grouped, need a probe of the rows. Its rows are exact, but its values
        are estimates, so the memory that it gives is an estimate, too. The groups are
        counted when the SQL runs. A state that has no size that can be told is refused.
        The last value is the most groups that are allowed, if the SQL has groups.
        """
        policy, session, query = self.policy, self.session, self.query
        shape = shape_of(self.template.select, self.table)
        most = min(policy.max_groups, session.broker_rules().rows - 1)
        options = [
            *EVERY_GROUP,
            f"numGroupsLimit={groups_limit(policy, shape.sketch_bytes)}",
        ]
        if shape.open:
            self.findings.refuse(
                "SKETCH_STATE_EXCEEDED",
                f"The SQL of {query.id} has {', '.join(shape.open)}, and its memory "
                "can't be bounded here. Its owner can use DISTINCTCOUNTHLL, "
                "PERCENTILETDIGEST, or DISTINCTCOUNT of a column with one value.",
            )
            return options, {}, None
        size = Size(1, 1, shape.sketch_bytes, 0)
        probed = bool(shape.counted or (shape.keys and shape.sketch_bytes))
        if probed:
            used = {
                slot_of(node)
                for node in self.template.select.find_all(exp.Column)
                if slot_of(node)
            }
            rules = [
                *(session.near if TIME_RANGE in used else ()),
                *(self.bound.default_conditions if DEFAULT_FILTERS in used else ()),
            ]
            named = [*filter(None, shape.keys), *shape.counted]
            columns = list({column.name: column for column in named}.values())
            if columns:
                counts = session.counts(columns, rules)
            else:
                counts = Counts(session.count(["COUNT(*)"], rules)[0])
            size = written_size(shape, counts)
        state = size.state(size.at_most)
        if state > policy.max_sketch_state_bytes:
            self.findings.refuse(
                "SKETCH_STATE_EXCEEDED",
                f"The SQL of {query.id} would need too much memory for its sketches "
                "and distinct counts. Use other parameters or a shorter time range.",
                limit=format_bytes(policy.max_sketch_state_bytes),
                requested=f"up to {format_bytes(state)}",
            )
        groups = "counted when run, up to"
        if probed:
            groups = f"estimated up to {size.at_most} of"
        plan = {
            "options": ";".join(options),
            "groups": f"{groups} {most} allowed" if shape.keys else "1",
            "memory": f"estimated up to {format_bytes(state)} of "
            f"{format_bytes(policy.max_sketch_state_bytes)} allowed",
        }
        return options, plan, most if shape.keys else None

    # What goes into the SQL.

    def _literal(self, item: Parameter, index: int, value: ParameterValue) -> str:
        """Write the values of a parameter for the SQL, or say what is wrong."""
        place = f"parameters[{index}]"
        several = item.name in self.template.lists
        if len(value.values) > 1 and not several:
            self.findings.refuse(
                "PARAMETER_INVALID", f"{place}: {item.name} takes one value."
            )
            return ""
        if item.dimension is None:
            try:
                numbers = [_checked(item, text) for text in value.values]
            except ValueError as error:
                self.findings.refuse("PARAMETER_INVALID", f"{place}: {error}.")
                return ""
            texts = [f"{number:f}" for number in numbers]
            self.said.append(f"{item.name} {resolver.either(texts)}")
            return self._numbers(item.name, numbers)
        chosen = self.bound.dimensions[item.dimension]
        found = resolver.condition(
            chosen,
            Filter(dimension=item.dimension, op="in", values=value.values),
            ("parameters", index),
            self.session,
            self.findings,
        )
        if found is None:
            return ""
        if found.missing and self.template.is_end(item.name):
            self.findings.refuse(
                "PARAMETER_INVALID",
                f"{place}: {item.name} is the end of a range, so it needs a value.",
            )
            return ""
        texts = resolver.texts_of(chosen, found)
        self.said.append(f"{item.name} {resolver.either(texts)}")
        column, values = chosen.column, list(found.values)
        if found.missing and column.default not in values:
            if not column.marks_missing or column.default is None:
                self.findings.refuse(
                    "PARAMETER_INVALID",
                    f"{place}: {item.name} needs a value. This query can't look for "
                    "rows without one.",
                )
                return ""
            values.append(column.default)
        elif (
            not found.missing
            and (column.default in values or column.hides_default)
            and not leaves_out(self.template.select, column)
        ):
            # The SQL compares with the value alone, and not with the null vector.
            resolver.mind_missing(chosen, self.findings)
        if len(values) > 1 and not several:
            names = resolver.listed(texts)
            self.findings.refuse(
                "PARAMETER_INVALID",
                f"{place}: {item.name} takes one value, not {names}.",
            )
        return ", ".join(literal(value, column.type) for value in values)

    def _numbers(self, parameter: str, values: Sequence[Decimal]) -> str:
        """Choose literals for each comparison without changing other uses."""

        def written(value: Decimal, whole: bool) -> str:
            if whole and value == value.to_integral_value():
                value = Decimal(int(value))
            text = f"{value:f}"
            # Pinot takes a whole number beyond 64 bits for another one that fits.
            return text if "." in text or abs(value) < 2**63 else f"{text}.0"

        text = ", ".join(written(value, False) for value in values)
        partners = self.template.partners(parameter)
        for partner in partners:
            column = self.table.get(partner.column)
            if column is None:
                continue
            # BIG_DECIMAL accepts exact text, but a unary minus needs a number.
            if column.type == "BIG_DECIMAL" and not partner.negated:
                compared = ", ".join(literal(value, column.type) for value in values)
            elif column.type in WHOLE or column.type == "BIG_DECIMAL":
                # An INT comparison in FILTER needs 0, but NULLIF needs 0.0.
                compared = ", ".join(written(value, True) for value in values)
            else:
                continue
            if len(partners) == 1:
                return compared
            if compared != text:
                self.comparisons[parameter, partner] = compared
        return text

    # What comes back.

    def _check(self, found: Answer, limit: int) -> None:
        """Stop if there is no answer, or if it isn't the one to this SQL."""
        if found.reason and found.reason.code == "INTERNAL_ERROR":
            # Pinot can't run the SQL, and this server didn't write it.
            said = found.reason.message.replace(
                "SQL that this server wrote", f"the SQL of {self.query.id}"
            )
            raise CheckFailedError(Reason("STALE_MODEL", said))
        if found.reason:
            raise CheckFailedError(found.reason)
        names = [str(name).lower() for name in found.columns]
        if (
            names
            != [name.lower() for name in (*self.template.columns, *self.extra.values())]
            or len(found.types) != len(names)
            or not all(isinstance(kind, str) for kind in found.types)
            or any(len(row) != len(names) for row in found.rows)
            or len(found.rows) > limit
        ):
            raise CheckFailedError(UNREADABLE)

    def _described(self) -> list[OutputColumn]:
        """List the output columns with what the model says of them."""
        known = {item.name: item for item in self.query.columns}
        return [
            known.get(name, OutputColumn(name=name)) for name in self.template.columns
        ]

    def _columns(self) -> list[dict[str, Any]]:
        columns = []
        for item in self._described():
            about = {"unit": item.unit, "description": item.description}
            written = {key: text for key, text in about.items() if text}
            columns.append({"name": item.name, "kind": "column", **written})
        return columns

    def _outputs(self) -> list[_Output]:
        """Identify stored values and the evidence needed for ambiguous results."""
        items = self.template.select.expressions
        indexes: dict[str, int] = {}
        reserved = {name.lower() for name in self.template.columns} | self.table.keys()
        for index, item in enumerate(items):
            call = item.unalias().unnest()
            if (
                is_call(call, "COUNT")
                and len(call.expressions) == 1
                and isinstance(call.expressions[0], exp.Star)
            ):
                indexes["COUNT(*)"] = index

        def evidence(sql: str) -> int:
            if sql not in indexes:
                index = len(items) + len(self.extra)
                name = f"__pinot_evidence_{index}"
                while name in reserved:
                    name += "_"
                self.extra[sql] = name
                indexes[sql] = index
            return indexes[sql]

        outputs = []
        for spec, item in zip(self._described(), items, strict=True):
            shown = item.unalias().unnest()
            is_plain = isinstance(shown, exp.Column)
            column = self.table.get(_shown_column(shown))
            proofs = [
                evidence(required)
                for part, sql in (*self._unclear(shown), *self._divisors(shown))
                if (required := self._required(shown, part, sql))
            ]
            if (
                is_plain
                and column
                and column.type == "TIMESTAMP"
                and column.marks_missing
                and column.single_value
            ):
                # The broker writes local time without a zone. The companion LONG is
                # the stored epoch millisecond, independent of that zone.
                proofs.append(evidence(f"CAST({quote(column.name)} AS LONG)"))
            check = None
            if (
                column
                and column.marks_missing
                and (sql := self._marker_check(item, column))
            ):
                check = evidence(sql)
            outputs.append(_Output(spec, column, is_plain, proofs, check))
        return outputs

    def _marker_check(self, item: exp.Expr, column: Column) -> str:
        """Tell stored markers from explicit CASE results in a single extra column."""
        if column.default is None or column.type in {"FLOAT", "DOUBLE"}:
            # Non-finite numbers don't have a JSON numeric result.
            return ""
        shown = item.unalias().unnest()
        marker = literal(column.default, column.type)
        checks = []
        for case, places in _explicit_choices(shown):
            choice = self.template.choice_sql(case, places)
            proof = f"CASE WHEN ({choice}) = 1 THEN 0 ELSE 1 END"
            if check := self._required(shown, case, proof, marker):
                checks.append(check)
        if not checks:
            return ""
        # Separate flags for equal branches would split a DISTINCT result.
        sql = checks[0] if len(checks) == 1 else f"LEAST({', '.join(checks)})"
        select = self.template.select
        if select.args.get("distinct"):
            # Equal ordinary values must stay equal before DISTINCT and LIMIT,
            # even when one came from a parameter or a cast.
            value = self.template.distinct_value(item)
            sql = f"CASE WHEN ({value}) = {marker} THEN {sql} ELSE 1 END"
        if select.args.get("group") and not any(map(_is_aggregate, shown.walk())):
            # A group key can be the entire CASE. Its test needn't be a key.
            sql = f"MIN({sql})"
        return sql

    def _required(
        self, shown: exp.Expr, part: exp.Expr, proof: str, marker: str | None = None
    ) -> str:
        """Only require evidence for the values used to compute this output."""
        # Any token in this result locates it within each enclosing CASE.
        place = next(p.meta["start"] for p in part.walk() if "start" in p.meta)
        while part is not shown and (parent := part.parent) is not None:
            if isinstance(parent, exp.Anonymous) and function_name(parent) in {
                "COALESCE",
                "IFNOTFINITE",
            }:
                proof = self.template.when_selected(parent, part, proof)
                if not proof:
                    return ""
            elif (
                marker is not None
                and isinstance(parent, exp.Anonymous)
                and function_name(parent) in _EXTREMA | {"LEAST", "GREATEST"}
            ):
                # A different argument or row can win. Only a selected explicit
                # marker among the contributing values can explain this result.
                value = self.template.argument_sql(parent, part.index or 0)
                proof = f"CASE WHEN ({value}) = {marker} THEN {proof} ELSE 1 END"
                if function_name(parent) in _EXTREMA:
                    where = self.template.call_sql(parent)[1]
                    proof = f"CASE WHEN MIN({proof}){where} = 0 THEN 0 ELSE 1 END"
            elif isinstance(parent, exp.Case | exp.If) and part.arg_key == "this":
                # A test chooses a branch. It doesn't supply the result.
                return ""
            elif isinstance(parent, exp.Case):
                # Let Pinot make the same choice, including the first matching WHEN.
                # Pinot does not support an aggregate in ELSE, so put the proof in THEN.
                choice = self.template.choice_sql(parent, [place])
                proof = f"CASE WHEN ({choice}) = 1 THEN {proof} ELSE 1 END"
            part = parent
        return proof

    def _unclear(self, shown: exp.Expr) -> Iterator[tuple[exp.Expr, str]]:
        """Count the rows of each aggregate whose result doesn't tell if it had any."""
        is_grouped = self.template.select.args.get("group") is not None
        for call in filter(_is_aggregate, shown.find_all(exp.Anonymous)):
            name = function_name(call)
            whole = call.parent if isinstance(call.parent, exp.Filter) else call
            is_filtered = whole is not call
            count = "COUNT(*)" + self.template.call_sql(call)[1]
            if name.endswith("SAMP"):
                # Pinot has -Infinity for a single row, too.
                if whole is not shown and not handles_nonfinite(whole):
                    yield call, f"{count} > 1"
            elif not (
                _ZERO_FOR_NOTHING.search(name)
                or (
                    _NO_NUMBER_FOR_NOTHING.fullmatch(name)
                    and (whole is shown or handles_nonfinite(whole))
                )
                # Each group has rows.
                or (is_grouped and not is_filtered)
            ):
                yield call, count

    def _divisors(self, shown: exp.Expr) -> Iterator[tuple[exp.Expr, str]]:
        """List what the SQL divides by, if the result doesn't tell whether that is 0.

        Pinot has NaN or Infinity then, and ROUND, a CAST or a comparison makes a real
        result of it, such as 0.
        """
        for node in shown.find_all(exp.Div, exp.Mod, exp.Anonymous):
            divisor = node.args.get("expression")
            place = _NOT_FOR_0.get(function_name(node))
            if place is not None and len(node.expressions) == place + 1:
                divisor = node.expressions[place]
            if (
                divisor
                and any(map(_is_aggregate, divisor.find_all(exp.Anonymous)))
                and not _is_above_0(divisor.unnest())
                # INTDIV itself can turn NaN into 0.
                and (is_call(node, "INTDIV") or not handles_nonfinite(node, shown))
                and (total := self.template.total_sql(divisor))
            ):
                yield node, total

    def _rows(self, found: Answer) -> list[list[Any]]:
        """Read the cells, and put a label in place of a missing value."""
        columns = []
        for index, output in enumerate(self.outputs):
            kind = found.types[index]
            stored = [row[index] for row in found.rows]
            cells = [output.read(row[index], kind, row) for row in found.rows]
            label = self._label(output, stored, cells) if output.is_plain else None
            columns.append([label if cell is None else cell for cell in cells])
            if kind == "TIMESTAMP" and any(cells):
                self.findings.notice(
                    f"Pinot writes the times in {output.spec.name} in the time zone "
                    "that it runs in, which is usually UTC."
                )
        return [list(row) for row in zip(*columns, strict=True)]

    def _label(
        self, output: _Output, stored: Sequence[Any], cells: Sequence[Any]
    ) -> str | None:
        """Return what stands for a missing value, and say if none can be told."""
        column = output.column
        if column is None:
            return None
        if stored and column.hides_default:
            self.findings.notice(
                f"The schema doesn't tell what {output.spec.name} stores for a missing "
                "value, so it may show that for rows without one."
            )
        if not column.marks_missing and str(column.default) in map(str, stored):
            default = shown_value(column.default)
            self.findings.notice(
                f"{output.spec.name} has {default} for rows without a value, too, "
                "because Pinot stores that."
            )
        chosen = next(
            (
                item
                for item in self.bound.dimensions.values()
                if item.column is column and item.spec.null_label
            ),
            None,
        )
        return resolver.label(chosen, cells, self.findings) if chosen else None

    # What to know about it.

    def _say_names(self, rows: Sequence[Sequence[Any]]) -> None:
        """Say what the codes in the columns that show a dimension stand for."""
        held = [
            (output.spec.name, item, [row[index] for row in rows])
            for index, output in enumerate(self.outputs)
            for item in self.bound.dimensions.values()
            if output.is_plain and item.column is output.column and not item.spec.hidden
        ]
        resolver.say_names(held, self.findings)

    def _approximation(self) -> list[dict[str, str]]:
        """Name the functions of the SQL that estimate."""
        is_exact = self.session.broker_rules().exact_distinct
        swapped = set() if is_exact else {"DISTINCTCOUNT", "PERCENTILE"}
        found = []
        for item in self.template.select.expressions:
            calls = [call_name(call) for call in item.find_all(exp.Anonymous)]
            names = [
                name for name in calls if _ESTIMATES.search(name) or name in swapped
            ]
            if names:
                how = ", ".join(dict.fromkeys(names))
                found.append({"metric": item.alias_or_name, "method": how})
        return found

    def _repeat_rules(self) -> None:
        """Repeat the rules for everything, and those for what the SQL reads."""
        model = self.bound.model
        read = {name.lower() for name in self.template.sources}
        used = {item.id for item in model.dimensions if item.column.lower() in read}
        used |= {item.dimension for item in self.query.parameters if item.dimension}
        for metric in model.metrics:
            measures = [model.measure[name] for name in model.measures_of(metric)]
            if any((item.column or "").lower() in read for item in measures):
                used.add(metric.id)
        for rule in model.rules:
            if not rule.applies_to or used & set(rule.applies_to):
                self.findings.notice(rule.text)


def _is_aggregate(node: exp.Expr) -> bool:
    """Tell whether something is computed from many rows, together with its FILTER."""
    if isinstance(node, exp.Anonymous):
        # A default changes nothing in BOOL_OR, so that doesn't count as taking it.
        return takes_values(node) or function_name(node) == "BOOLOR"
    return isinstance(node, exp.Filter)


def _is_above_0(node: exp.Expr) -> bool:
    """Tell whether something can't be 0, such as GREATEST(x, 1)."""
    least = map(literal_value, node.expressions)
    return is_call(node, "GREATEST") and any(
        isinstance(value, float) and value > 0 for value in least
    )


def _case_results(case: exp.Case) -> Iterator[exp.Expr]:
    """Only THEN and ELSE supply values, even in a nested CASE."""
    for branch in case.args["ifs"]:
        yield branch.args["true"]
    if default := case.args.get("default"):
        yield default


def _has_stored_value(node: exp.Expr) -> bool:
    if isinstance(node, exp.Column):
        return not slot_of(node)
    parts = (
        _case_results(node) if isinstance(node, exp.Case) else node.iter_expressions()
    )
    return any(map(_has_stored_value, parts))


def _explicit_choices(node: exp.Expr) -> Iterator[tuple[exp.Case, list[int]]]:
    """Locate explicit results together, so each CASE needs only one copy."""
    while isinstance(node, exp.Paren | exp.Cast | exp.Filter):
        node = node.this
    if isinstance(node, exp.Case):
        places = []
        for result in _case_results(node):
            if _has_stored_value(result):
                yield from _explicit_choices(result)
            elif not isinstance(result.unnest(), exp.Null):
                # Pinot applies casts and supplies parameter values. Keep the
                # whole result together, even if it has a CASE of its own.
                place = next(
                    (p.meta["start"] for p in result.walk() if "start" in p.meta), None
                )
                if place is not None:
                    places.append(place)
        if places:
            yield node, places
    elif isinstance(node, exp.Anonymous):
        name = function_name(node)
        if name in {"COALESCE", "LEAST", "GREATEST"}:
            for arg in node.expressions:
                yield from _explicit_choices(arg)
        elif name in KEEPS_LEAST | _EXTREMA and node.expressions:
            # A rounding precision isn't a value.
            yield from _explicit_choices(node.expressions[0])


def _shown_column(shown: exp.Expr) -> str:
    """Name the column that an output shows, also if that is only one of its values."""
    while not isinstance(shown, exp.Column):
        if isinstance(shown, exp.Filter | exp.Paren | exp.Cast):
            shown = shown.this
            continue
        if isinstance(shown, exp.Case):
            parts = list(_case_results(shown))
        elif function_name(shown) in _ONE_OF_THEM:
            # In LEAST(5, x), the column isn't the first argument.
            parts = shown.expressions
        else:
            return ""
        parts = [part for part in parts if _has_stored_value(part)]
        if isinstance(shown, exp.Case):
            # Each part can have another default, or a number of its own.
            names = set(map(_shown_column, parts))
            return names.pop() if len(names) == 1 else ""
        shown = parts[0] if parts else exp.Null()
    return shown.name.lower()


def _checked(item: Parameter, text: str) -> Decimal:
    """Read a number that keeps within the limits of its parameter."""
    is_whole = item.type == "integer"
    kind = "a whole number" if is_whole else "a number"
    try:
        value = Decimal(text.strip())
    except InvalidOperation:
        value = Decimal("NaN")
    if not is_writable(value) or (is_whole and value != value.to_integral_value()):
        raise ValueError(f"{item.name} is {kind}, not {resolver.shown(text)}")
    low, high = item.limits
    if not Decimal(str(low)) <= value <= Decimal(str(high)):
        raise ValueError(
            f"{item.name} is from {low:.15g} to {high:.15g}, not {resolver.shown(text)}"
        )
    return Decimal(int(value)) if is_whole else value
