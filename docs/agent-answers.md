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
  else about the column. It can't be longer than `max_time_range` of the model.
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

- The model's `max_groups` and `max_sketch_state_bytes` checks apply to semantic
  requests and verified templates. Governed SQL checks the result limit, time
  range, default filters and timeout. Leave SQL disabled for principals that
  require the semantic group and memory checks.
- Governed SQL has no tenant or identity handling. Whoever calls it decides who may, and
  it is not offered in tenant mode.
- The default conditions of a model are only met by `=` and `IN`. A model with another
  kind has to be queried with `query_metrics`.
- Table discovery and SQL share the [call deadline](semantic-limits.md). A late
  result is withheld.
- Cells are what Pinot returns. Columns have no types, and a dry run of governed SQL
  doesn't exist.
- Governed SQL answers have no `as_of`, because they can't be run again for the same
  time.
