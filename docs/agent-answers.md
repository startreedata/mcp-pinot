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

A number that a tool returned is no proof of a total: it can be one day of a daily
series, one group, a cut result or another filter. If the host knows from input that it
trusts that the user wants one total, let it write the answer. Such input is a report
screen, a form or the host's own parser, and never the model's text or tool arguments.

```python
from datetime import UTC, datetime

from mcp_pinot.agent_totals import TotalIntent, period, total_reply

# "How many iOS events in the last 7 days?" as the host's form says it.
start, end = period(now=datetime.now(UTC), zone="America/New_York", last=7, unit="day")
intent = TotalIntent(
    dataset="events",
    metric="event_count",
    start=start,
    end=end,
    filters=({"dimension": "platform", "values": ["ios"]},),
)
reply = total_reply(intent, service)  # one query without a split
show(reply.text)  # show() is the host's; never the model's sum or wording
```

`total_reply` returns one of three statuses:

- `answered`, with the number, its time, filters and caveats.
- `clarify`, if the intent is None or the service has a question.
- `declined`, if the result doesn't prove the total, or Pinot times out or can't be
  reached. The text never repeats an error message.

Only `answered` has a number. If you have no trusted intent, pass None. The reply then
asks what the user wants, and nothing is queried.

**Use a service for this caller.** `service` decides what can be read, so build it for
each caller and turn from your own policy, such as
`profile.scoped(grant, principal)` of the agent profile, and never share one with a
wider scope. A service from `scoped` also carries the grant's `allowed_cost_classes`, and
the query of `total_reply` keeps to them, so a query that the agent's own call would be
refused is `declined` here too. A `cost_scope` around the call can only narrow them
further. The service's own methods, such as `query_metrics`, don't apply the grant's
classes when you call them directly. This path is for internal callers only. It doesn't run the tenant checks,
and its text names the table, so don't use it for tenants. `reply.answer` is the whole
envelope, with SQL: keep it out of what the user sees.

### Put it in a host

`examples/trusted_total.py` is a small host that you can run against Pinot's batch
quickstart. Its options are the form. It shows what it will ask, and queries only after
you agree:

```bash
export PINOT_CONTROLLER_URL=http://localhost:9000 PINOT_BROKER_URL=http://localhost:8000
python -m examples.trusted_total --dataset airline_stats --metric total_flights \
    --first 2014-01-01 --last 2014-01-31 --zone UTC --where carrier=DL
```

To add this to a host that runs an agent:

1. Take the scope from your form or report. `days(first, last, zone)` turns a first and
   last day, both included, into `start` and `end`.
2. If a model filled in the form, show `confirm_text(intent)` as it is, and go on only
   when the user agrees. A model's proposal is not trusted before that. Don't read an
   intent back from the agent's tool calls: a wrong call would then confirm itself.
3. Let the agent run. Keep the structured content of its `query_metrics` results from
   your own MCP client.
4. Call `total_reply(intent, service, evidence)` and show `reply.text` in place of the
   agent's answer. Keep the agent's own text for your log only.

For all events from October 30 through November 5 in the test data, the right total is
825. This is what happens to other results that the agent could have picked:

| Agent's result | Its number | `reply.differs` | Shown |
| --- | ---: | --- | --- |
| all platforms, seven days | 825 | nothing, so it is reused | 825 |
| only iOS | 177 | `filters` | 825, from a new query |
| six days | 708 | `period` | 825, from a new query |
| first row of a daily series | 109 | `shape` | 825, from a new query |

`differs` describes the newest evidence if none of it fits. It can also have `dataset`,
`metric`, `zone`, `coverage` (the data ends too early), `answer` (not a complete
`query_metrics` answer, such as SQL or a verified query) and `unclear` (it doesn't say
what it covers). `scope_differences(intent, answer)` is this check alone, without a
query. Without the column types, it compares filter values as written.

For a table, a comparison or any other question, don't build an intent. The example
declines these, because nothing here can check them. Free text that an agent writes in
such a turn has no guarantee, so don't show it as a confirmed number.

### Details

- To reuse results, pass `evidence`: `query_metrics` envelopes that the host's own
  service returned to this caller in this turn. One is used only if it fits the intent
  and ends exactly where the intent ends. Without `evidence`, each call with an intent
  sends a new query.
- After the user answers a question, build a new intent. An all-platform total then no
  longer fits "only iOS", and the host queries again.
- `filters` are all the conditions that the user asked for, with the stored values, so
  an alias such as `mobile` has to be written as the values that it stands for. The
  model's own default filters are not among them.
- A value of a `TIMESTAMP` dimension can be written with any offset. `total_reply`
  compares the instants, and reads a time without an offset in the intent's `zone`, or
  else the dataset's. It compares numeric and boolean filters in the column's type,
  so a bound of `1` on a `DOUBLE` matches `1.0`. It compares `STRING` values as written,
  even when they look like numbers or times. Reading the schema and running the query
  share the same 4500 ms budget.

`period` resolves `last` with `unit`, or `to_date`, from an anchor `now` that the host
trusts, and the user's zone. It reads units as `query_metrics` does: `hour`, `day`, `week`
or `month` for `unit`, and `day`, `week` or `month` for `to_date`, also in the plural or
with capitals. Any other unit, such as `quarter`, and a mix of the two forms raise
`ValueError`, so catch it and ask the user. The helper also raises `ValueError` if a
clock change makes the requested hours longer or shorter than 60 minutes each, as
can happen on Lord Howe Island. In that case ask for explicit start and end times.
Right when a day, week or month begins, the
period to date is empty: `start` equals `end`. `total_reply` then declines without a
query. A `start` after `end` is still a `ValueError`. The zone is an IANA name or UTC,
which can also be written `Z` or `Etc/UTC`.

Choose the anchor by what the user means:

- **The calendar**: pass the host's clock. A whole period that the data doesn't reach
  yet is declined. A period to date ends now and data ends a bit earlier, so set
  `max_lag` to the most that the user can accept. It only applies to the query that
  `total_reply` sends itself: that answer may end at its `data_through`, within
  `max_lag` of `end`. A reused result may not end early, because it could have been
  asked for a shorter time. `confirm_text` tells the user how early it may end.
- **The latest data**: pass the dataset's watermark. The units are then counted as
  `query_metrics` counts its own `last`, and the text shows the dates, which can be
  older than the user expects.

```python
from mcp_pinot.semantic.request import DescribeRequest

described = service.describe_dataset(DescribeRequest(dataset="events"))
through = described.content["dataset"]["time"]["data_through"]
start, end = period(
    now=datetime.fromisoformat(through), zone="America/New_York", last=7, unit="day"
)
```

A dataset may have no `data_through`, and `describe_dataset` can fail. Ask the user or
decline in that case.

`single_total(envelope, ...)` is the check alone, for a host that runs its own queries.
It returns text only if the envelope is `complete`, has one number for that dataset,
metric, time and filters (and `zone`, if given), has no split or `having`, and ends at
`end` with data up to there. Never pass it an envelope that the model supplied. It has no
schema, so it compares all filter values as written. For a `TIMESTAMP` filter, pass them
as `answer["request"]` writes them, or use `total_reply`.

Neither function works out what the user meant, so don't use them if the host has to
guess that. They cover one total of one metric. They don't cover lists, comparisons of
periods, verified queries or SQL. If the data starts after `start`, the answer is still
given, with a note that says so.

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
