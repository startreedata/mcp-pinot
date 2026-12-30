# Semantic layer

A language model that writes SQL gets some numbers wrong without any error. It averages
the `-2147483648` that stands for a missing value, forgets that test traffic has to be
left out, adds up daily distinct users, or takes the first ten rows for a total.

With the semantic layer, the owner of a Pinot table writes down once what its numbers
mean. Agents then ask for metrics by name. The server writes the SQL, holds the request
against limits before it runs, and starts each result with a verdict that says whether
these are all the rows.

The tools are off until the server starts with a model file.

This guide covers the default server. For a dedicated read-only server, start with
the [agent profile](agent-profile.md) and optional [tenant mode](tenant-mode.md). It has its own
[answer format and SQL rules](agent-answers.md), [budgets and cost estimates](semantic-limits.md),
and caller-bound time tokens. The regular tools still take timestamps.
See [model lifecycle](semantic-lifecycle.md) for compiling, locking and comparing
models, and [evaluation](semantic-evaluation.md) for replaying reference questions.
[Operational checks](semantic-operations.md) cover scheduled drift and distributed
query comparisons. The [synthetic benchmark](semantic-benchmark.md) also supplies
the reference cases for the [six-arm experiment](semantic-experiment.md).

- [Try it](#try-it)
- [Add a model for your table](#add-a-model-for-your-table)
- [Tools](#tools)
- [Requests](#requests)
- [Results](#results)
- [Model file](#model-file)
- [How numbers are computed](#how-numbers-are-computed)
- [SQL next to the models](#sql-next-to-the-models)
- [Keep models right](#keep-models-right)
- [Deployment](#deployment)
- [Limits](#limits)

## Try it

Start Pinot's batch quickstart, and give the server the
[example model](../examples/semantic_models/airline_stats.yaml) of its `airlineStats`
table:

```bash
docker run -d --name pinot-quickstart -p 9000:9000 -p 8000:8000 \
  apachepinot/pinot:1.5.1 QuickStart -type batch
mcp-pinot --semantic-models examples/semantic_models
```

Then ask your client which airlines had the longest arrival delays in the last seven
days. You can also ask from a shell, without a client:

```bash
mcp-pinot semantic query examples/semantic_models '{
  "metrics": ["avg_arrival_delay", "cancellation_rate"],
  "dimensions": ["carrier"],
  "time": {"last": 7, "unit": "day"},
  "order_by": ["avg_arrival_delay"],
  "limit": 3}'
```

```text
TRUNCATED. The first 3 of 14 rows by avg_arrival_delay desc, carrier. This answers a top 3, but it is not a total.
avg_arrival_delay, cancellation_rate by carrier, 2014-01-25 to 2014-01-31 (7 days, UTC).
The data is complete up to 2014-02-01T00:00:00Z.

| carrier | avg_arrival_delay (minutes) | cancellation_rate (ratio, 0.05 is 5 %) |
|---|---|---|
| DL | 25.915344 | 0.155738 |
| F9 | 22.090909 | 0 |
| EV | 18.844221 | 0.177536 |

Note: The data ends before now: its last complete day is 2014-01-31.
Note: Don't add up or average the rows of avg_arrival_delay, cancellation_rate. For a total, ask again without carrier.
Note: Cancelled and diverted flights have no arrival delay, so they don't count here.
Note: carrier: DL is Delta, F9 is Frontier, EV is ExpressJet.
Next: For all rows, set limit to 14.
To cover the same time again, pass as_of: 2014-02-01T00:00:00Z
Source: airline_stats@1.0.0 of flight-data-team, table airlineStats.
```

## Add a model for your table

1. Write a draft from the table's schema and config. Pinot is found by the same
   `PINOT_*` settings that the server uses.

   ```bash
   mcp-pinot semantic init my_table --output models/my_table.yaml
   ```

2. Replace the `TODO`s, delete the columns that nobody should ask for, and add the
   metrics that people ask about. The [model file](#model-file) section has every key.

3. Check the file. This reads it, compares it with the table, and tries every metric,
   dimension, value and verified query on Pinot.

   ```bash
   mcp-pinot semantic validate models
   ```

4. Try some questions with `mcp-pinot semantic query models '{...}'`. It takes a request
   for any of the [tools](#tools), and works with a draft, too. If the folder also has an
   approved model with the same `id`, give the draft's own file.

5. Set `status: approved`, and start the server with the file or its folder, by
   `--semantic-models models` or `MCP_SEMANTIC_MODELS=models`. Drafts are not served.

The server reads its models once, when it starts, so restart it after a change. A file
with a problem is left out and named in the log, and the others are used. If no file can
be used, the server doesn't start. The log also names the models whose table the table
filter leaves out.

## Tools

| Tool | What it is for |
|---|---|
| `find_metrics` | Find the metrics, dimensions and verified queries that a question is about. Runs no query. |
| `describe_dataset` | Read all definitions of one dataset, and up to when its data is complete. |
| `lookup_values` | Check how a value is stored, or list the values of a dimension with their rows. |
| `query_metrics` | Compute up to five metrics, split by up to three dimensions and by time. |
| `run_verified_query` | Run a query that the owner of the data has checked, with new parameters. |

All five only read, need the `pinot:read` scope, and respect the table filter. A dataset
is one model, and so one table. This is a request for each of them:

- `find_metrics`: `{"query": "late arrivals by airline"}`
- `describe_dataset`: `{"dataset": "airline_stats"}`
- `lookup_values`: `{"dataset": "airline_stats", "dimension": "carrier",
  "values": ["Delta"]}`
- `query_metrics`: `{"dataset": "airline_stats", "metrics": ["total_flights"],
  "dimensions": ["carrier"], "time": {"last": 7, "unit": "day"}}`
- `run_verified_query`: `{"dataset": "airline_stats", "id": "busiest_routes",
  "parameters": {"carrier": "Delta"}, "time": {"last": 7, "unit": "day"}}`

`mcp-pinot semantic query` finds the tool by the fields of a request. It needs no
`dataset` if there is only one model.

`lookup_values` takes a `dimension`, and one of these: `values` to check, up to 50, or
`search` for the values that start with a text of three characters or more. Without both,
it lists the most common values. A list has up to 20 values, or as many as `limit` says,
up to 200. Neither a list nor a check of `values` has more rows than `policy.max_rows`. The
tool counts the rows of each value in the `time` of the request. If that is left out, it
takes the `default_range` of the dataset, or its last complete days, up to seven. With
`range_required: false`, it counts all rows.

## Requests

These are the arguments of `query_metrics`. Only `dataset` and `metrics` are always
needed.

```json
{
  "dataset": "airline_stats",
  "metrics": ["total_flights", "late_arrival_rate"],
  "dimensions": ["carrier"],
  "filters": [{"dimension": "origin", "op": "in", "values": ["ATL", "ORD"]}],
  "time": {"range": {"last": 4, "unit": "week"}, "grain": "week"},
  "order_by": [{"metric": "total_flights", "direction": "desc"}],
  "having": [{"metric": "total_flights", "op": "gte", "value": 10}],
  "limit": 50
}
```

- **Names.** Metrics, dimensions and values can be given by their synonyms and aliases.
  A synonym that fits several metrics gets a question back.
- **Filters.** `op` is `in`, which is the default, `not_in`, `eq`, `ne`, `gt`, `gte`, `lt`
  or `lte`. The first four take up to 500 values, the others one number or time, but no
  alias. With several values, `eq` means `in`, and `ne` means `not_in`. The case of a value
  doesn't matter as long as only one stored value fits. A text that isn't stored comes back
  as a question, with similar values if the dimension has `lookup: true` or a list of
  `values`.
- **Rows without a value.** The text `"null"` stands for them in a filter. `ne` and
  `not_in` keep these rows, unless `"null"` is among the values. Another spelling, such as
  `NULL`, means the same, unless some rows have such a text.
- **Time.** `range` has one of three forms: `{"last": 7, "unit": "day"}` for complete
  hours, days, weeks or months, `{"to_date": "month"}` for the current day, week or month
  so far, or `{"start": "2026-01-01", "end": "2026-02-01"}` with the end excluded. With
  `include_partial: true`, the current unit counts as one of the `last`. `grain` splits
  the range by `5m`, `15m`, `hour`, `day`, `week` (from Monday) or `month`.
- **Time zone.** `zone` is an IANA name with a region, such as `Europe/Berlin`, or `UTC`.
  Without it, days, weeks and months are those of the dataset's own zone. Dates and times
  without an offset are read in the same zone, also those in a filter. The dates in a
  model are always in the zone of its dataset.
- **Rows.** Without a `limit`, there are up to 200 rows, or a whole time series.
  `order_by` takes metrics, dimensions and `time_bucket`. Rows in which a metric has no
  value come last. `having` keeps the rows whose metric fits, and drops those in which it
  has no value. A notice says how many there are, unless the result shows them all.
- **`exactness: exact`** refuses metrics that are only approximate.
- **`as_of`** takes the `as_of` of an earlier result, so that both cover the same time.
  Rows that arrived late in the meantime do count. An `as_of` after the end of the
  complete data is refused, with that end as its `limit`, because its numbers could still
  change. So `data_through` is never later than the data. A result about all rows that
  counted rows after the end of the complete data has no `as_of`, since none could give
  the same numbers.
- **`dry_run`** shows the SQL and how large the result would be, and runs nothing but
  the checks.

## Results

Every tool returns its answer as text and as structured content. The text starts with a
verdict, which goes by the `status`:

| `status` | Meaning |
|---|---|
| `complete` | These are all rows. |
| `truncated` | These are the first rows. `next_step` says how to get the others, and `total_rows` how many there are, if that is known. |
| `needs_clarification` | The request has several readings, or lacks a time. `clarification` has the question for the user, with choices. |
| `refused` | The request can't run as it is. `refusal` has the reasons, and `retry` says whether to change it, wait, or give up. |
| `incomplete` | Pinot was asked, but its answer didn't cover all data, so no rows are shown. |
| `planned` | The answer to `dry_run`. |

An `incomplete` result has a `code` and `retry`, too:

| `code` | Meaning |
|---|---|
| `TIMEOUT`, `RESOURCE_LIMIT_REACHED`, `NUM_GROUPS_LIMIT_REACHED`, `EARLY_TERMINATION` | The query was too large for Pinot. It can help to ask for less. |
| `CHECK_TIMEOUT` | Pinot was too slow, or short of resources, for a check that every request needs, such as the look for the newest row. Asking for less doesn't help, but waiting can. |
| `BROKER_UNAVAILABLE`, `SERVERS_MISSING`, `PARTIAL_RESULT` | A part of Pinot, or of the data, isn't available right now. |
| `ACCESS_DENIED` | Pinot doesn't let the server read the table. |
| `TABLE_DISABLED` | The table, or a part of it, is disabled in Pinot. |
| `GROUPS_TRIMMED`, `UNVERIFIABLE_RESPONSE`, `BROKER_EXCEPTION` | Something else is wrong with the answer. The message says what. |

A result with rows also says which time it covers (`time`), what every query of the
dataset leaves out (`always_applied`), how the request was read (`assumptions`), which
numbers are estimates (`approximation`), and what to mind (`notices`). `provenance` has
the model, its owner and the SQL. `follow_ups` are complete calls that the caller can send
next.

`null` in a cell means that there is no value, such as the average of no rows, or that a
computed number isn't finite. It never stands for zero.

The text rounds numbers to six decimals, and those below 0.001 to six digits. From 10^15
on, it shows twelve digits of a number that can have decimals, and all digits of the others.
In the structured content, numbers with a fraction have about 15 significant digits, and a
stored `BIG_DECIMAL` is a text with all of its digits. A table is cut, and the result is
`truncated`, if it has more than 20,000 characters in the text or more than 100,000 in the
structured content.

If Pinot can't be reached at all, a tool returns an error like the other tools of this
server, with a `code` and whether to retry.

## Model file

A model is a YAML or JSON file for one table. Unknown keys are errors, so that a typo
isn't ignored. Column types and defaults aren't in the file, because the server reads them
from Pinot. This is a small one:

```yaml
format: pinot.semantic/v0
id: web_events
version: 1.0.0
status: approved
owner: web-team
description: One row for each event on the website.
dataset:
  table: web_events
  time:
    column: event_time
    zone: America/New_York
    completeness_lag: PT15M
  default_filters:
    - {id: no_bots, dimension: is_bot, values: [false], text: Bots are left out.}
dimensions:
  - {id: is_bot, column: is_bot, hidden: true}
  - {id: country, column: country, lookup: true, value_aliases: {USA: US}}
measures:
  - {id: events, aggregation: count}
  - {id: users, aggregation: distinct_count_hll, column: user_id}
  - {id: users_exact, aggregation: distinct_count, column: user_id}
metrics:
  - {id: event_count, measure: events, description: Number of events.}
  - id: active_users
    measure: users
    exact_measure: users_exact
    synonyms: [users, visitors]
    description: Different users with at least one event.
```

| Key | Default | Meaning |
|---|---|---|
| `format` | required | `pinot.semantic/v0`. The format is new, so a later release can still change it. The [changelog](../CHANGELOG.md) will say what to change in your files. |
| `id` | required | The name of the dataset for callers. |
| `version` | required | Three numbers, such as `1.0.0`. Every result names it. |
| `status` | `draft` | `approved` for a model that is ready to be served. |
| `owner` | required | Who answers for the numbers. Every result names them. |
| `description` | required | What one row of the table is. |
| `dataset`, `measures`, `metrics` | required | See the sections below. |
| `columns` | none | Set `sensitivity`, `classes`, `value_exposure` and `usable` for each physical column. See [column governance](column-governance.md). |
| `dimensions`, `verified_queries`, `rules`, `policy` | none | See the sections below. |

An `id` has small letters, digits and underscores, and starts with a letter. A metric and
a dimension can't have the same one.

A folder can hold up to 200 files, directly in it, that end in `.yaml`, `.yml` or `.json`
and have up to 1 MiB each. Names that start with a dot are skipped. A draft may have the
`id` of an approved model, so that you can work on its next version. If two approved ones
have the same `id`, the first file by name is used.

### `dataset`

| Key | Default | Meaning |
|---|---|---|
| `table` | required | The table, without `_OFFLINE` or `_REALTIME`. One of a named database is written as `shop.web_events`. |
| `time` | none | The time column, see below. |
| `default_filters` | none | Conditions that every query gets. Each has an `id`, a `dimension`, an `op`, `values`, and a `text` that every result repeats. |

In the conditions of a model, `op` is `eq` if you leave it out, which means `in` if there
are several values. Values are written as they are stored, and the text `"null"` stands for
the rows without a value. In a column of texts, `NULL` is a text like any other.

### `dataset.time`

| Key | Default | Meaning |
|---|---|---|
| `column` | required | A `TIMESTAMP`, or a number of one unit since 1970, such as `1:MILLISECONDS:EPOCH`. |
| `zone` | `UTC` | IANA time zone of days, weeks and months. |
| `resolution` | the column's unit | `hour` or `day` if the column counts smaller units but only holds the start of each hour or day. |
| `complete_through` | see [Complete data](#complete-data) | `latest_event` or `clock`. |
| `completeness_lag` | none | How late rows can arrive, such as `PT15M` or `P1D`. |
| `batch_grain` | none | `hour`, `day`, `week` or `month`, if the table is loaded in whole batches of that size, because the newest one counts as complete then. Not for tables that read a stream. |
| `batch_zone` | `UTC` | The zone of these batches. |
| `bucket_columns` | none | Columns that hold the start of each UTC hour or day: `[{column: event_day, grain: day}]`. See [Bucket columns](#bucket-columns). |
| `range_required` | `true` | Whether a request has to say which time it covers. With `false`, one without a range covers all rows, unless it has a `grain`. Such a total is not held to `max_time_range`, so leave this `true` if all history is too much. |
| `default_range` | none | The range of a request without one, such as `{last: 7, unit: day}`. Without a default, the caller is asked. |

### `dimensions`

Columns to group and filter by. A `TIMESTAMP` is only for filters.

| Key | Default | Meaning |
|---|---|---|
| `id`, `column` | required | The name for callers, and the column. |
| `description`, `synonyms` | none | What it is, such as `Two-letter code of the state`, and other names for it. A question about an unknown value repeats the description. |
| `values` | none | All values, if there are only a few. A request with another value gets a question back, unless there are rows with it. |
| `value_aliases` | none | Other names for values: `{Delta: DL, mobile: [ios, android]}`. A result explains a code such as `DL` with the first name that stands for it alone. |
| `lookup` | `false` | Whether callers may list the values. Leave it out for personal data. |
| `missing` | none | `keep` groups rows without a value with the stored default, although the server could tell them apart. See [Missing values](#missing-values). |
| `null_label` | none | How to show rows without a value, such as `unknown`. Callers can filter by it, too. Results only show it if the default of the column can't be a real value, see [Missing values](#missing-values). |
| `hidden` | `false` | For filters of the model only. Callers can't use it, but a formula or the SQL of a result may name it. |

`lookup` only decides about lists of values. A caller can still group by such a dimension.
Use `hidden` for a column whose values these tools shouldn't show. Neither of them keeps
other tools, such as `read_query`, or other clients of Pinot from reading the column.

### `measures`

What Pinot computes. Metrics are built from them, and callers don't see them.

| Key | Default | Meaning |
|---|---|---|
| `id` | required | |
| `aggregation` | required | `count`, `sum`, `min`, `max`, `avg`, `distinct_count`, `distinct_count_hll` or `percentile_tdigest`. |
| `column` | required, except for `count` | The column. `count` counts rows. |
| `filters` | none | Conditions on the rows, such as `[{dimension: cancelled, values: [1]}]`. |
| `missing` | see [Missing values](#missing-values) | `skip` or `keep`. |
| `on_empty` | none | `zero` shows a sum as 0 if no row matches, or if none of the matching rows has a value. Otherwise it is `null`, if the server can tell, see [Missing values](#missing-values). |
| `percentile` | required for `percentile_tdigest` | Such as `95`. It goes up to 100. |
| `compression`, `log2m` | `100`, `12` | Precision of `percentile_tdigest`, from 20 to 1,000, and of `distinct_count_hll`, from 8 to 16. |

### `metrics`

What people ask for.

| Key | Default | Meaning |
|---|---|---|
| `id`, `description` | required | The name, and what it counts, in words for people who don't know the table. |
| `measure` | one of these three | The measure that it is. |
| `numerator`, `denominator` | | A ratio of two measures, such as `0.05` for a share of 5 %. |
| `expression` | | Measures and metrics with `+ - * /` and parentheses, such as `revenue / active_users`. A metric comes with its `scale`, a measure as Pinot computes it. |
| `synonyms` | none | Other names. If two metrics have the same one, the user is asked which is meant. |
| `anti_synonyms` | none | Names of things that it is easily confused with, such as `profit` for revenue. |
| `default_for` | none | Synonyms for which this metric is meant, although others have them, too. |
| `exact_measure` | none | The `distinct_count` measure to use for `exactness: exact` instead of one with `distinct_count_hll`. Both must use the same column, filters and treatment of missing values. |
| `scale` | `1` | Factor for the result, such as `0.01` for cents, or `100` for a ratio in percent. |
| `unit` | none | Such as `USD`, `minutes` or `ratio`. With `ratio`, `validate` checks that the value is at most 1. |

### `verified_queries`

Questions whose answers the owner has checked. Each has an `id`, a `question`, an optional
`description`, `parameters`, and `verified: {by: web-team, at: 2026-12-18}`, which an
approved model needs. Every result repeats the question and the description, so say there
how to read the rows. The query itself is either `sql` or a `request`. A request has the
fields from [above](#requests), except for `include_partial`, and for the `dataset`, the
`range`, `as_of` and `dry_run`, which come from the caller. This is one with SQL:

```yaml
verified_queries:
  - id: flights_by_distance
    question: How do the flights to an airport split by distance?
    parameters:
      - {name: dest, dimension: dest}
      - {name: min_miles, type: integer, minimum: 0, maximum: 5000}
    sql: |
      SELECT "DistanceGroup" AS "distance_group", COUNT(*) AS "flights"
      FROM "airlineStats"
      WHERE {{time_range}} AND "Dest" IN ({{dest}}) AND "Distance" >= {{min_miles}}
      GROUP BY "DistanceGroup"
      ORDER BY "DistanceGroup"
      LIMIT {{limit}}
    verified: {by: flight-data-team, at: 2026-12-18}
```

A parameter has a `name`, an optional `description`, and one of these: a `dimension`, whose
values and aliases it takes, or a `type`, `integer` or `number`, with a `minimum` and a
`maximum`. A `request` only has parameters with a dimension. They are further filters, and
with `required: false` callers can leave them out. SQL needs all of its parameters, and has
to be right for every value that they allow. So `"ArrDelay" < {{most}}` needs one more
condition, which leaves out the rows [without a value](#missing-values).

The SQL reads one table, without joins, subqueries and window functions. Every output
column has a name, and groups have an `ORDER BY`. The server fills in the slots with
literals, so write them without quotes:

- `{{limit}}` is always needed. The SQL ends with `LIMIT {{limit}}`, without an `OFFSET`.
- `{{time_range}}` is needed if the dataset has a time column, and `{{default_filters}}` if
  it has default filters. Both are conditions in `WHERE`, joined to the others with `AND`.
- A parameter in `IN (...)` can take several values.

`columns` can add a `description`, a `unit` and a `scale` to the output columns, by their
`name`. A `TIMESTAMP` comes back in the time zone in which Pinot runs. To choose one, write
`TODATETIME("event_time", 'yyyy-MM-dd HH:mm', 'Europe/Berlin')`. For two decimals, write
`ROUND_DECIMAL(x, 2)`, because Pinot's `ROUND(x, 2)` gives a multiple of 2. If the SQL has
a `FILTER`, write `("City" LIKE 'A%') = false` in `WHERE` instead of `"City" NOT LIKE 'A%'`
or another `NOT`, because Pinot can also count some of the rows then that the `NOT` leaves
out. `NOT IN` and `IS NOT NULL` are fine.

Ranges go by the days of the dataset's `zone`, but functions such as `DATETRUNC` go by
those of UTC. So name the zone to split by day, as in this SQL for the `web_events` from
[above](#model-file):

```sql
SELECT TODATETIME("event_time", 'yyyy-MM-dd', 'America/New_York') AS "day",
  COUNT(*) AS "events"
FROM "web_events"
WHERE {{time_range}} AND {{default_filters}}
GROUP BY TODATETIME("event_time", 'yyyy-MM-dd', 'America/New_York')
ORDER BY TODATETIME("event_time", 'yyyy-MM-dd', 'America/New_York')
LIMIT {{limit}}
```

`TODATETIME` takes a `TIMESTAMP` or milliseconds. For a column of seconds, write
`"event_time" * 1000`.

Such functions use the time zone rules that come with the Pinot release, whatever Java it
runs on. After a zone has changed its rules, days can begin at the wrong hour until a
newer release has them. The numbers of `query_metrics` don't depend on it.

### `rules` and `policy`

A rule is a sentence that results repeat when they use certain metrics or dimensions, also
in an expression, in a filter or in verified SQL:
`{id: delays, text: Diverted flights have no arrival delay., applies_to: [avg_arrival_delay]}`.
Without `applies_to`, it goes with every result.

| `policy` key | Default | Meaning |
|---|---|---|
| `max_time_range` | `P92D` | The longest range of one query. |
| `grain_limits` | `{5m: P1D, 15m: P3D, hour: P14D}` | The longest range for each grain. A grain that you leave out keeps its default, and none can go beyond `max_time_range`. |
| `max_rows` | `1000` | The most rows of one result, up to 1,000. |
| `max_groups` | `10000` | The most groups that a query may have, up to 50,000. |
| `max_sketch_state_bytes` | 32 MiB | Memory for percentiles and distinct counts, from 1 KiB to 1 GiB. |
| `timeout_ms` | `10000` | Time limit for one query in Pinot, from 100 to 60,000. One call has 45 seconds for all of its queries, so more than that has no effect. |
| `allowed_cost_classes` | `[A, B, C]` | Admit only these [predicted classes](semantic-limits.md) before dispatching a compiled, verified or agent SQL answer. |
| `read_query` | `allow` | What to do with SQL on this table, see [below](#sql-next-to-the-models). |

### Models in the proposal syntax

See the [worked migration](semantic-migration.md) for owner decisions and validation.

The format that this page describes, with `format: pinot.semantic/v0` on top, is the only
one that the server reads. Some companion models of the format's proposal, such as
`airline_stats.psm.yaml` and `product_events.psm.yaml`, start with `psm:` instead and have
keys that the format doesn't have. The server refuses such a file, says why, and serves the
others. It never drops a key to make a file fit. To move a model:

| Proposal | In this format |
|---|---|
| `psm: pinot.semantic/v0` | `format: pinot.semantic/v0` |
| `dataset.time.week_start` | Weeks always start on Monday. Leave the key out if it says Monday. Otherwise the model can't be moved. |
| `dataset.time.profile` | Say the same with `zone`, `completeness_lag`, `batch_grain` and `complete_through` of [`dataset.time`](#datasettime). |
| `dataset.lock` | Remove the inline key. Generate a [separate lock](semantic-lifecycle.md) with `semantic sync` and supply it at startup with `--semantic-lock`. |
| `dataset.tenant: null` | The model is for all tenants. Leave the key out. |
| `dataset.tenant` with a policy | Keep this key out of the model. Configure and validate [tenant mode](tenant-mode.md) separately before making any such dataset available. |

Everything else is checked like any other model, so the error for a key that is left over
names it. [`examples/semantic_models/airline_stats.yaml`](../examples/semantic_models/airline_stats.yaml)
is the airline model in this format, and the tests load and query it.

`scripts/semantic_author.py` in a source checkout does the mechanical part offline:

```bash
python scripts/semantic_author.py migrate airline_stats.psm.yaml --output airline_stats.draft.yaml
```

It never replaces a file or approves a model. It prints migration notes and adds them
as comments to YAML drafts. Use `--output draft.json` for JSON without comments.
What it can't move or check stays under
`unresolved_migration`, and the server refuses the draft until you have settled those
entries and removed the key. Exit status 0 means that the draft loads offline, 2 that it
doesn't yet, and 1 that nothing was written, as for a model for one tenant. Review the
draft and run [`semantic validate`](#keep-models-right) before you approve it.

`describe` asks LiteLLM on this machine for descriptions and synonyms of metrics and
dimensions, and writes them to a separate file marked as unreviewed:

```bash
python scripts/semantic_author.py describe model.yaml --output suggestions.yaml \
  --endpoint http://127.0.0.1:4000/v1 --model <name>
```

`--endpoint` accepts only `http://127.0.0.1:4000/v1`, written exactly like that, and the
request always goes to `http://127.0.0.1:4000/v1/chat/completions`. Another host, port or
path is refused, so LiteLLM has to listen there. The helper uses no proxy and follows no
redirect.

It sends ids, units and column names, and leaves out hidden and protected ones. Names can
be telling, and what LiteLLM forwards them to depends on how you set it up.

## How numbers are computed

### Missing values

Pinot stores a default where a value is missing, and computes with it. The server leaves
such rows out if the default can't be a real value: the smallest `INT` or `LONG`,
`-Infinity`, the text `null`, or the first moment of 1970 in a `TIMESTAMP`. If the table
has null vectors (`nullHandlingEnabled` or `enableColumnBasedNullHandling`), it leaves out
the rows that these mark. Segments that were built before null handling was turned on have
no such marks, so load that data again to correct them. After a column is added to the
schema, reload the segments. Until then, the older ones count its default as a value, also
with null vectors.

The server always sends `enableNullHandling=false`, also for a table with null vectors, and
writes `IS NULL` and `IS NOT NULL` where a model needs them. These read the null vectors
without the option. So a real value that equals the default still counts, and each
measure keeps its own rule for missing values.

Pinot groups a row without a value under the stored default, such as `false` in a
`BOOLEAN` column. In a table with null vectors, `query_metrics` and verified requests
count such rows first, and refuse to group by the dimension if there are any. The grouped
query also checks each group it returns for missing values that arrived after the count.
These counts can prevent star-tree use. The compiler omits them when a filter guarantees
that a single-value column has a value.

Use `{"dimension": "flag", "op": "ne", "value": "null"}` to leave them out. To count
them with the default, the owner sets `missing: keep` on the dimension. A `null_label`
that is the default itself says the same. Without null vectors, nobody can tell these rows apart,
so the group is shown with a notice that it may hold them. Verified SQL is not checked.

Otherwise nobody can tell a missing value from a real one, for example with the default
`0` of a metric column. Then the model has to say `missing: skip` to leave out every row
with that value, or `missing: keep` to count them. A sum needs no such decision, because
zeros don't change it. It is 0 then if rows match, also if none has a value. A notice says so if there
are rows to add up, but every sum of the measure is 0 in a `complete` result, and in the
groups that `having` left out of it. With `on_empty: zero`, there is no such notice.

A `TIMESTAMP` with a default of its own needs null vectors, because the schema shows that
default without its time zone. Without them, nobody can tell the rows without a time from
the others, and `validate` says so.

Verified SQL has to leave such rows out itself, as in `"CancellationCode" <> 'null'`.
`IS NOT NULL` only does that if the table has null vectors. Write
`AVG("ArrDelay") FILTER (WHERE "ArrDelay" > 0)` instead of a `CASE` without an `ELSE`,
because Pinot can make 0 or an empty text of its `NULL`. `validate` finds these mistakes,
also with a common function, as in `AVG(ABS("ArrDelay"))` or `ABS("ArrDelay") > 60`, and in
`"TailNum" LIKE 'N%'`, which the text `null` meets, because Pinot's `LIKE` ignores case. It
doesn't know what every function makes of a default, and it doesn't judge a comparison of
two columns.

Without any matching row, a count is 0, and a sum, an average, a ratio, a percentile, a
minimum or a maximum is `null`. A sum with `on_empty: zero` is 0. Verified SQL shows what
Pinot returns for a sum, which is 0 without any row. For other aggregates that would not be
`null` then, such as a rounded maximum or ratio, the server adds a count of the rows, or
what the SQL divides by, to tell whether there is a value.

If there are rows, but the server leaves all of them out because they have no value, a sum
is `null`, too, and so is an expression that uses it. The condition for that can keep Pinot
from using a star-tree index for the sum. In a table with null vectors, `on_empty: zero`
avoids both for a column with the default `0`: the sum is 0 then, and needs no condition.

### Moving from 6.6

- **Empty sums.** A sum of no matching rows was 0 and is now `null`, also in one group or
  time bucket of a filtered measure. An expression such as `sales - refunds` is then
  `null`, too. Add `on_empty: zero` to each sum where nothing means 0, and record verified
  results again if they expect the old 0. Counts stay 0.
- **Groups with missing values.** A question that groups by a dimension with null vectors,
  whose default can be a real value, is now refused while rows without a value match. Add
  the filter above, or `missing: keep` to the dimension for the old numbers. Older servers
  refuse a model file that has this key, so upgrade them first.

### Averages, ratios and distinct counts

An average is a sum divided by its number of values, and a ratio is computed from the
totals of each row of the result. That is why the rows of an average, a ratio, a
percentile or a distinct count can't be added up or averaged. The result says so, and the
caller asks again without the split to get the total.

A filter in a request holds for both parts of a ratio. A cancellation rate with a filter
for one reason is 1, for example, because only cancelled flights have a reason. The share
of all flights needs two numbers then: the cancelled flights with the filter, and all
flights without it.

`distinct_count_hll` and `percentile_tdigest` are estimates. The result names them under
`approximation`.

### Complete data

`last 7 days` means seven complete days, and `to_date` ends where the complete data ends.
For a table that is loaded in batches, that is right after its newest row, or at the end of
the newest batch if the model has a `batch_grain`. For a table that reads a stream, it is
the time up to which Pinot has read every partition. Set `complete_through` to go by the
newest row (`latest_event`) or by the clock (`clock`) instead.

`completeness_lag` makes room for rows that arrive late, and is taken off this time. For
batches and for columns of whole hours or days, it says how long to wait instead: with a lag
of `PT2H`, a day counts as complete from two o'clock on the next day.

A result says so if a bucket of time is only partly covered, if the data starts or ends
within the range, and, in a model with a `batch_grain`, if the newest batch has less than a
tenth of the rows of the one before. A series by day, week or month also names the days that
don't have 24 hours.

Small gaps between the data and the ends of the range aren't mentioned. Up to an hour is
small, or up to a twentieth of a range of less than 20 hours. At the end of a range of more
than a day, anything below 24 hours is small, because all rows of a day may have the time of
its start.

If a range ends before the first row, the result says that the table has nothing from this
time. A count of 0 then doesn't mean that nothing happened.

Rows without a time are in no range. Without null vectors, that only works if Pinot stored
something for them that can't be a time. If it can be one, nobody can tell these rows from
others, and they count at that time.

Pinot always stores a possible time in the table's own time column (`timeColumnName`). For a
row without one, that is the default of the column if it is between 1971 and 2071, and
otherwise the time at which Pinot began to load the rows. So without null vectors, a measure
on that column needs a decision about [missing values](#missing-values).

A column that holds whole days stands for days of UTC and can't be split into days of
another zone.

In a table with upserts, replaced rows count for neither end of the data. Pinot's segment
metadata still holds their times, so the server looks for the first and the newest row
among those that are left. If it can't finish the look for the first one, it says nothing
about where the data starts.

### Bucket columns

With a column that holds the start of each hour or day, Pinot doesn't have to compute it
for every row, and can use a star-tree index on it. The server takes such a column where it
gives the same answer. That is always so in UTC, and for a column of hours also in zones
that are whole hours away from it.

When you add such a column to a table, fill it in old rows, too. The server compares its
first and last value with the time column, and does without it if they don't match. It also
does without it for a table with upserts.

## SQL next to the models

`read_query` stays available for what the metrics don't cover. Its description points to
the metrics first. `policy.read_query` says what else happens with SQL that reads the table
of a model:

- `allow` runs it.
- `check` sends it back if it takes a stored default for a value, expects a `NULL` that
  Pinot doesn't have, has no start of the time range, or leaves out a default filter. The
  answer says what to change.
- `refuse` sends it back, and names the tools to use instead. Clients are told from the
  start that the table isn't open to SQL.

What is sent back has the code `SEMANTIC_MODEL_MISMATCH`, and was not run.

`check` follows the rows through subqueries, `WITH`, `UNION` and joins, and looks at every
column, also under a new name, and in `FILTER`, `CASE` and `HAVING`. It lets a query
pass that only looks at some rows, counts all of them, or asks for the first and last time.
It knows what common functions such as `ABS` or `UPPER` make of a default, but not all of
them. It doesn't judge a comparison of two columns, or what a subquery or `WITH` computes
from a column, as in `ABS("ArrDelay") AS "delay"`. It lets everything pass if the model
doesn't fit its table, or if the server hasn't read the table's definition yet and Pinot's
controller can't be reached or refuses it. The log says so then.

This keeps agents from wrong numbers. It is not access control: SQL that can't be judged
runs, and Pinot's own permissions decide who can read what.

## Keep models right

`mcp-pinot semantic validate` compares a model with its table and tries all of its parts.
An error is something that is refused or gives a wrong number, such as a column that isn't
there, or a measure that needs a decision about missing values. A warning is something to
look at, such as a value that no row has, or rows with a time in the future. The command
exits with 1 if there is an error, and with `--strict` also for warnings. `--offline` only
reads the files.

Run it in the CI of the models, and also on a schedule, because a table can change without
its model. While the server runs, it reads schemas and table configs again every ten
minutes, and as soon as a query fails because a column is gone. If a column disappears,
only the metrics that need it are refused, with the code `STALE_MODEL`.

The server also keeps lists of values and row counts for up to ten minutes. For up to one,
it keeps the first and the last time in a table, the limits of the broker, and whether the
[bucket columns](#bucket-columns) match. What is older is dropped with the next request for
a dataset. Only schemas and table configs stay, so that the tools still work while Pinot's
controller can't be reached.

## Deployment

`mcp-pinot --semantic-models PATH` and the environment variable `MCP_SEMANTIC_MODELS` take
a file or a folder. For Docker, mount it:

```bash
docker build -t mcp-pinot .
docker run --rm -i \
  -e PINOT_CONTROLLER_URL=http://host.docker.internal:9000 \
  -e PINOT_BROKER_URL=http://host.docker.internal:8000 \
  -e MCP_SEMANTIC_MODELS=/app/config/models \
  --mount "type=bind,source=$(pwd)/examples/semantic_models,target=/app/config/models,readonly" \
  mcp-pinot
```

For Helm, put the files into a ConfigMap and set `mcp.semanticModels`, for example in
`semantic-values.yaml`:

```yaml
mcp:
  semanticModels: /app/config/models
volumes:
  additional:
    - name: semantic-models
      configMap:
        name: semantic-models
volumeMounts:
  additional:
    - name: semantic-models
      mountPath: /app/config/models
      readOnly: true
```

```bash
kubectl create configmap semantic-models --from-file=examples/semantic_models
helm upgrade --install mcp-pinot ./helm/mcp-pinot \
  -f deployment-values.yaml -f semantic-values.yaml
```

## Limits

- A question is about one table. There are no joins between models.
- Dates are `TIMESTAMP`s or numbers since 1970. A time that is stored as text, such as
  `2026-12-18`, can't be a time column.
- A model can't use a JSON path, a map or a transformed column. Add a column with an
  ingestion transform instead.
- Measures can't use columns with several values per row. Dimensions can. In the
  [agent profile](agent-profile.md), such a dimension is only for filters: `eq` and `in`
  keep a row if any of its values matches, `ne` and `not_in` keep it if none does, and
  grouping by it is refused with `MV_SEMANTICS_REQUIRED` before the query runs. The legacy
  `query_metrics` tool still groups by it. A row then counts for each of its values, and
  twice for a value that it has twice. Verified SQL is run as its owner wrote it.
- Pinot adds up in `DOUBLE`. A sum that passes 2^53 on the way can be off in its last
  digits, even if the result is small.
- A request takes up to five metrics, three dimensions and 20 filters. A value in a
  filter, a parameter or a lookup can have up to 1,024 characters.
- In some zones the clock is turned back to midnight, so that midnight happens twice on
  that day, such as 2025-11-02 in `America/Havana`. A range with such a day can't be split
  by day, nor by month if a month starts with it.
- Where the clock is turned back by half an hour, such as in `Australia/Lord_Howe`, the half
  hour after that is labelled half an hour too early in a series by hour. Its numbers are
  right.
