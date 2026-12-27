# Agent answers: `psm.result/v1`

Agents get one answer shape, whichever way it was made. `mcp_pinot.agent_answers` turns
the results of the semantic layer, and the answers of a narrow SQL path, into the same
envelope. It does not change `read_query` or any tool of the legacy interface.

## Functions

```python
from mcp_pinot.agent_answers import render_answer, semantic_answer, sql_answer

# A result of one of the five semantic tools, by the name of the tool.
answer = semantic_answer("query_metrics", service.query_metrics(request))

# SQL that is checked against the approved models, and then run.
answer = sql_answer(
    "SELECT SUM(amount) AS total FROM events "
    "WHERE ts >= 1793000000000 AND ts < 1793086400000 "
    "AND is_bot = false AND is_bot IS NOT NULL LIMIT 5",
    pinot_client,
    service,
)

# The same answer for an agent that only sees text.
text = render_answer(answer)
```

`semantic_answer` takes `find_metrics`, `describe_dataset`, `lookup_values`,
`query_metrics` or `run_verified_query`, and raises `ValueError` for any other name.
`render_answer` also writes a context document without a verdict, such as who the caller
is: a dict with `tier: "context"`, a `summary`, and fields like `datasets` or `scopes`.

## The envelope

`verdict` is one of five words, and the same word starts the text.

| verdict | meaning | rows |
| --- | --- | --- |
| `complete` | the rows, or the context, are the whole answer | yes |
| `truncated` | only the first rows, never a total | yes |
| `incomplete` | the answer can't be shown as whole | never |
| `refused` | the request can't run as it is | never |
| `needs_clarification` | only the user can say what is meant | never |

`status` has the same word as `verdict`, for clients that read that name.

`answered` says whether the verdict comes with the answer. It is true for `complete` and
`truncated`. `executed` says whether any query was sent to Pinot for the answer. The
checks that come before the answer and the probes of a dry run count, and so does a
`lookup_values` that read values, so `cost.queries` says how many. The `tool` of an
answer from governed SQL is `read_query`.

A dry run is not an answer. It has the verdict `incomplete`, `planned: true` and
`answered: false`, and `next_step` says to send the request again without `dry_run`.
Its `executed` is true if it probed Pinot. For compiled and verified calls,
`cost.answer_query_sent` distinguishes the main query from earlier probes.

The other fields are only there when they have something to say: `tool`, `tier`
(`context`, `compiled`, `verified` or `governed_sql`), `summary`, `reasons`, `questions`,
`next_step`, `follow_ups`, `columns`, `rows`, `row_count`, `total_rows`, `sorted_by`,
`always_applied`, `assumptions`, `approximation`, `notices`, `time`, `as_of`, `plan`,
`provenance`, `cost`, `request`, and what a tool adds, such as `datasets`.

Each of the `reasons` has a `code`, a `message`, sometimes a `limit` and `requested`, and
a `retry` of `fix_request`, `retry_later` or `do_not_retry`. `next_step` says what to do
about the worst of them.

For one number over a whole time, one aggregate is safer than adding up rows. So a
`query_metrics` answer that is split by time or by dimensions has a follow-up with the
same metrics, filters, time and `as_of`, and no split. It is there for `truncated`
answers too. There is none if the request had `having`, because a total would also count
the groups that `having` left out, and none for `run_verified_query`, whose split is
part of the checked query.

Rows are only built into an answer if the evidence is there. A compiled or verified
result is `incomplete`, with the reason `UNVERIFIABLE_RESPONSE`, if its rows don't fit
its columns, or if it doesn't say which query Pinot ran. A `complete` result that says
it has more rows than it shows is `truncated`.

## Text

`render_answer` writes the verdict, the reasons with their limits, the table, the notices,
the next step, and `as_of`, in that order. For `truncated` it says how many rows it shows
and that they are not a total. It reads the answer that it is given, so a changed `as_of`
is in the text. It writes rows only for an answer that is `complete` or `truncated` and
has `answered: true`. If the table is too long for the text, the text says how many of
the rows it shows, and the structured content has all of them.

## One total, written by the host

If the host already knows that the user wants one unfiltered total of one metric for a
fixed time, it can render the result directly. Pass the envelope returned by the trusted
service. Never use an envelope supplied by the model.

```python
from mcp_pinot.agent_answers import semantic_answer, single_total
from mcp_pinot.semantic.request import QueryRequest

want = {"dataset": "events", "metric": "event_count", "start": start, "end": end}
text = single_total(answer, **want)  # answer: the host's own query_metrics envelope
if text is None:  # send one query without a split, and check that answer
    request = QueryRequest(
        dataset="events",
        metrics=["event_count"],
        time={"start": start.isoformat(), "end": end.isoformat()},
    )
    text = single_total(
        semantic_answer("query_metrics", service.query_metrics(request)), **want
    )
reply = text or "I can't give a complete total for that time."  # never the model's sum
```

`start` (included) and `end` (excluded) are `datetime`s with a time zone. The result is
`None` unless the answer is `complete`, has one number for that dataset, metric and
time, has no split, filter or `having`, and `data_through` reaches `end`. The model's
default filters and other caveats are in the text. The helper doesn't work out what the
user meant, so don't use it if the host has to guess that.

## Governed SQL

`sql_answer` takes SQL that fits all of these, and refuses the rest without running it:

- Exactly one `SELECT`, with no `OPTION`, `OFFSET`, joins, subqueries, `WITH`, `HAVING`
  or window functions, and no function that isn't on the list in `mcp_pinot.agent_sql`.
  Comments are removed before the check.
- One table, which is the table of an approved model that the table filter shows. A
  name with `_OFFLINE` or `_REALTIME` is refused, because it reads one half.
- An explicit `LIMIT n`, from 1 to the `max_rows` of the model (at most 1000).
- No `*`. Every column is a plain column, or has a name with `AS`, and names are unique.
- An `ORDER BY`, unless the query is an aggregate without `GROUP BY`. With `GROUP BY`,
  `ORDER BY` has to start with every grouping column, because Pinot can drop groups
  before it adds up the totals that rank them.
- Every condition that the model always applies, written as a top-level `AND` condition
  of the `WHERE` with `=` or `IN` and plain values, such as `is_bot = false`. Naming the
  column elsewhere, in an `OR` or in the columns, doesn't count, and a default
  condition of another kind can't be met here. When a column has a null vector
  and a filter includes its stored default, add a top-level `IS NOT NULL` on the
  same column, as in `is_bot = false AND is_bot IS NOT NULL`. Otherwise missing
  values can match the filter.
- For a dataset with a time column: one half-open range on that bare column, written
  as `time >= start AND time < end` with numbers in the unit of the column, and nothing
  else about the column. It can't be longer than `max_time_range` of the model. In a
  column of microseconds or nanoseconds, `start` and `end` have to be whole
  milliseconds (multiples of 1000 or 1000000), so that the dates in the answer are the
  time that the SQL covers.
- `read_query: refuse` refuses. The other rules of the model that `read_query` checks
  for `read_query: check` apply here for `allow` too.

For a multi-row request the server checks the broker's effective row limit before
running the SQL. It refuses a larger limit. For a distinct count it also checks
whether Pinot would substitute an estimate. An unknown plan withholds the answer.
The checks share the query deadline. A cached probe can be reused for up to 60 seconds.

The SQL that runs is the SQL that was checked, without comments, on the single-stage
engine. Its columns have to be the ones that it names. Rows are only shown if Pinot says
that the query finished (`completeness` is `complete`), no groups can have been
dropped, Pinot reports no invalid segments skipped, and the verdict from
`verdict.py` is complete or truncated. A multi-row query that fills its
`LIMIT` is `truncated`, because more rows can exist. Everything else is
`incomplete`, with no rows. Pinot's own error text is never passed on, only its error
numbers.

`sql_answer(..., remaining_ms=...)` takes a function that says how many milliseconds the
caller has left. A call has 4500 ms for its checks and its query, and the query gets at
most 4000 ms of that, or the `timeout_ms` of the model if that is less. If the call has
a budget from `semantic.deadlines`, its time left and its statement limit apply too.
Rows that arrive after the time are not used, and the answer is `incomplete`.

## Limits

- Governed SQL checks `max_groups` and `max_sketch_state_bytes` before it sends your
  SQL. For `GROUP BY` or `SELECT DISTINCT`, a probe counts the groups, and more than
  `max_groups` (or one fewer than the broker's row limit) is refused with
  `GROUP_BUDGET_EXCEEDED`, whatever your `LIMIT` is. For an exact distinct count, a
  probe reads the rows and column values, and an estimate over the memory limit is
  refused with `SKETCH_STATE_EXCEEDED`. So are a distinct count of an expression or
  a multi-value column, and a group key that uses a multi-value column.
  `SUM(DISTINCT x)` and `AVG(DISTINCT x)` are always refused this way.
- `SELECT DISTINCT` with an aggregate, and `GROUP BY` an aggregate, are refused with
  `INVALID_REQUEST`. As in Pinot, `GROUP BY` takes an alias only when its case matches.
- The probes use the time range, the model's default filters and your plain `=` and
  `IN` conditions. Text with a `'` in it and all other conditions are not applied,
  so a query that only those narrow can still be refused. The values in the memory
  estimate come from a sketch with a 20% margin, so it isn't a proof. Data can also
  change between a probe and your SQL; a `numGroupsLimit` on your SQL is the
  backstop for groups.
- Probes count in `cost.queries` and share the call deadline. A refusal over a group
  or memory budget has `cost.answer_query_sent: false` and `cost.prediction.class: D`.
  If nothing had to be sent to see it, `cost.queries` is 0 and `executed` is false.
- An exact distinct count is always predicted class C, even with a filter index, so
  `allowed_cost_classes: [A, B]` refuses it before any probe.
- Governed SQL has no tenant or identity handling. Whoever calls it decides who may, and
  it is not offered in tenant mode.
- The default conditions of a model are only met by `=` and `IN`. A model with another
  kind has to be queried with `query_metrics`.
- Table discovery and SQL share the [call deadline](semantic-limits.md). A late
  result is withheld.
- Cells are what Pinot returns. A dry run of governed SQL doesn't exist.
- Governed SQL answers have no `as_of`. The range is whatever numbers the SQL has, so
  there is no anchor to replay. To run it again, send the same SQL. Their `time` says
  which dates those numbers are in the dataset's zone: `start`, `end` (excluded), `zone`
  and a `text` such as `2026-02-01 to 2026-02-28 (28 days, UTC)`, with the last day
  included. It shows a month that is a day short, or days of another zone. It doesn't
  say whether the data for that time is complete.

## What clients can rely on

In every `psm.result/v1` answer, `contract`, `verdict`, `status`, `answered`, `executed`,
`tool` and `tier` are there for any call that was made with a tool. Each column of an
answer with rows has a `name`. Everything else is optional.

A governed SQL column also has a `type`, such as `LONG`, `STRING`, `TIMESTAMP` or
`STRING_ARRAY`, when Pinot reported a type for every column. It is Pinot's own word for
the result column, passed on as it is. If it is missing, don't infer it from the cells.
Columns of semantic answers describe their `kind` instead and need not have a `type`.

The `provenance` of governed SQL has `author: "caller"`. Its `model` is the one that
admitted the SQL, not a definition of the numbers in the answer.

## Clients of the legacy `read_query`

`read_query` of the legacy interface keeps its own schema and four-state `verdict`
(`complete`, `truncated`, `partial`, `unknown`). A client that wants one answer shape can
convert its structured content itself:

```python
from mcp_pinot.agent_answers import legacy_answer
from mcp_pinot.models import QueryResult

answer = legacy_answer(QueryResult.model_validate(structured_content))
```

This is a change of shape, not of trust. The `tier` is `legacy_sql`, and no model checks
the SQL. Rows are only kept when the legacy verdict and the execution evidence both say
`complete` and the one page from offset 0 holds all of them. Everything else, a truncated
page included, is `incomplete` with no rows, because the legacy result does not show
whether Pinot can have dropped groups. There are no column types, `time` or `as_of`. The
legacy path also doesn't ask Pinot to fail on missing segments as the agent profile
does, so use the agent profile where that matters.

The adapter is for internal users who may already call `read_query`. It decides nothing
about access and is not for tenants.
