# The life of a semantic model

A model goes from a draft to an approved file that the server serves. The commands
below help the owner along the way. They all find Pinot through the same `PINOT_*`
settings as the server, and only `query` and `eval` run queries whose answers you see.
[semantic-layer.md](semantic-layer.md) describes the model format itself.

```text
init ──> edit ──> validate ──> compile / query ──> approve ──> eval ──> sync ──> drift (CI)
```

## Draft and check

`init` proposes a sum only where something shows that a column adds up: a star-tree
with a `SUM` pair, a `SUM` rollup at ingestion (`aggregationConfigs`, or
`aggregateMetrics` on a stream), or a query that you reviewed. Other metric columns are
named in a comment, so that you decide. `--queries` takes a local SQL file of reviewed
`SELECT`s, separated by `;`. It reads plain queries of that one table (no joins or
subqueries) and writes only column names and counts to the draft, never SQL or values.

```bash
mcp-pinot semantic init airlineStats -o models/airline_stats.yaml \
  --queries reviewed.sql
mcp-pinot semantic validate models/                # all checks, on Pinot
mcp-pinot semantic validate --offline models/      # only the files
```

## See the SQL without running it

`compile` takes the same arguments as `query_metrics` or `run_verified_query`, as JSON
or in a file, and plans them as the server would. It forces `dry_run`, so the query
itself never runs. Pinot is still asked what the plan needs: the table definition, up
to when the data is complete, the broker's limits and, for a parameter, whether its
value exists.

```bash
mcp-pinot semantic compile examples/semantic_models '{
  "metrics": ["cancellation_rate"], "dimensions": ["carrier"],
  "time": {"last": 7, "unit": "day"}}'
mcp-pinot semantic compile examples/semantic_models '{"id": "busiest_routes",
  "parameters": {"carrier": "Delta"}, "time": {"last": 7, "unit": "day"}}' --json
```

The exit code is 1 if the request can't be planned, for example when it is refused or
needs a clarification. The result is still printed, so that you can see why. Requests
for the other tools are refused, because they have no SQL to show.

## Evaluate

```bash
mcp-pinot semantic eval models/ cases.json
mcp-pinot semantic eval models/ cases.json --json
```

`eval` asks the models the questions in a file of cases and grades the answers. Its
case format and exit codes are in the [evaluation guide](semantic-evaluation.md).

### Replay verified queries on a schedule

A verified query was right when its owner checked it. To see that it still is, write a
case for it with `tool: run_verified_query`, the `dataset`, the `id`, fixed `start` and
`end` dates in `time`, and the `columns` and `rows` that the owner checked. Then run:

```bash
mcp-pinot semantic eval models/ cases.json --require-verified --json
```

Try it on the stock `airlineStats` batch QuickStart. The two expected results come
from counting the 9,746 January 2014 Avro records by route and by distance group.
The first case also checks that ties at the tenth route have a stable order.

```bash
mcp-pinot semantic eval examples/semantic_models/airline_stats.yaml \
  examples/semantic_eval/airline_verified.json --require-verified --json
```

`--require-verified` also exits with 1 if a verified query of an approved model didn't
run in a matching case with rows. It names the query on stderr, and in
`missing_verified` of the JSON report, whose `ok` is then false. A dry run or a failing
case doesn't count. To schedule it safely:

- Run it nightly, from the reviewed branch, with a read-only Pinot token that can read
  only the tables of these models.
- Use fixed dates inside the retention of the table. A relative range such as the last
  7 days changes its answer every day, and dates that have aged out fail.
- Treat the case file and the output like data of the table: rows and failure lines
  show values. Keep tenant data out of shared logs.
- When a case fails, check the data and the model before you change the expected rows,
  and let the owner approve the change.

The [drift workflow](semantic-operations.md#drift-in-ci) can do this for you. With its
target configured (models, lock, protected environment and `SEMANTIC_OPS_TARGET`), also
set the variable `SEMANTIC_VERIFIED_CASES`, in the repository or in that environment, to
the case file's path in the repository. The target job then replays it after a clean
drift comparison, in the 02:17 UTC run and in manual runs of the workflow. Leave the
variable unset to turn this off.

- The environment's token must be allowed to query the tables, not only to read their
  definitions.
- Restrict the environment to trusted branches, because a manual run uses the code,
  models and cases of the branch it starts from.
- The log and run summary show only `replay:` with `passed`, `failed`, `invalid_cases`,
  `not_validated` or `error`, and nothing is uploaded. To find the failing case, run
  the `eval` command above yourself, where you may see the rows. `failed` also covers a
  query that couldn't reach Pinot.
- GitHub can delay or drop scheduled runs, so a night can be missed.

## Lock the tables

The server reads column types from Pinot. A table can change after a model is approved. A lock file records what the tables were like when the models were approved,
and `drift` tells when that is no longer true.

```bash
mcp-pinot semantic sync models/ --lock models.lock
git add models/ models.lock
```

`sync` reads the definition of each model's table, checks that every part of the
model fits it, and writes the lock in one step. If any model can't be read, its table
is missing or hidden, or a part of the model doesn't fit, nothing is written and the
command fails. Running it again on unchanged tables writes nothing and says so. The lock
holds drafts too, so a folder of models can be locked as it is.

`sync` only ever replaces a lock file. It refuses a `--lock` that is one of the model
files it reads, also through a symbolic or hard link, and a name ending in `.yaml`,
`.yml` or `.json` in the folder of the models, which would be read as a model. It also
refuses an existing file that isn't a lock.

The lock is JSON, sorted, with no times in it, so the same tables always give the
same file and a review shows only what changed. It is separate from the model files,
which stay exactly as their owner wrote them.

### Segment statistics

`sync --segment-stats` also records, for each model's dimension columns and each
`offline` or `realtime` part, the number of segments, the largest cardinality of one
segment and the sum over segments (`segment_stats`). This is an advisory snapshot for the
owner. It is never compared for drift and no query, budget or tenant check reads it, so
the limits are still checked live. It counts the rows of all tenants, so it is not a
bound for any one of them. No segment names, times or values are kept.

A controller can answer for the segments of only one server. `sync` then reads each
segment that was left out, one request at a time, for at most 64 segments per part,
model and run; with more it fails. So the option suits small tables. It uses the same
controller settings and credentials as the rest of `sync`.

The command fails, and writes nothing, if a part has no segment, more than 10,000, a
segment that is listed twice or answered without being listed, or a listed segment that
can't be read or lacks the cardinality of a column, as a consuming segment or a column
without a dictionary can. Leave the option out then. A later `sync` without it removes
the statistics.

### What is locked

```text
format                               "pinot.semantic.lock/v1"
models[]                             sorted by id, then status
  id, status, version, fingerprint   the model; fingerprint covers all it says
  table.name
  table.parts                        ["offline"], ["realtime"] or both
  table.upsert                       true if a part has upserts
  table.segment_time_columns         the column by which Pinot manages segments
  table.columns.<column>             each column the model uses, or null if gone:
    kind                             dimension, metric, date_time or complex
    type, single_value
    default                          what Pinot stores for a missing value, or null
    stores_nulls                     whether it keeps null vectors
    time_unit                        unit of a time column, or null
    indexes.<part>                   sorted index names in that part
  table.routing.<part>               only if a part sets one of these:
    segment_pruners                  sorted segmentPrunerTypes
    instance_selector                instanceSelectorType, or null
  table.star_trees.<part>[]          star-trees of that part with a used column:
    dimensions                       in split order
    aggregations[]                   sorted:
      function, column, parameters   such as DISTINCTCOUNTHLL, user_id, {"log2m": "8"}
```

A column is used if a dimension, a measure, the time, a bucket column or the SQL of
a verified query reads it. For a count measure, the lock includes trees with a
`COUNT__*` pair even if the model names none of their dimensions. Index names are `inverted`, `range`, `bloom_filter`, `json`,
`sorted` and `no_dictionary` from `tableIndexConfig`, plus the index types of the field
config in lower case. Each part of a hybrid table has its own list, so an index dropped
from one part is a drift. A star-tree's aggregations come from `functionColumnPairs`
(such as `SUM__amount`, without parameters) and from `aggregationConfigs`, so a
changed function or parameter is a drift. How a tree is stored, such as its
compression or its leaf size, isn't locked. Neither is `enableDefaultStarTree`.

Nothing else is copied. There are no credentials, stream settings, tenants, quotas,
retention, replication or other columns in it, so these can change without any drift.

A lock written before routing was recorded stays valid: routing is only compared if the
lock has it, so run `sync` to start tracking it. A server older than 6.3.0 reports a
lock with routing as drift.

## Find drift

```bash
mcp-pinot semantic drift models/ --lock models.lock
```

`drift` only reads. It prints one line for each difference and exits with 1 if there
is any:

```text
events (approved): columns.amount.type: was LONG, is now DOUBLE
events (approved): columns.country.indexes.realtime: was ["inverted"], is now []
events (approved): columns.city: the table no longer has it
events (approved): doesn't fit its table: dimensions[city]: the table events has no column city
4 differences from models.lock
```

A drift is also a lock that can't be read or has another format, a model file that
can't be read, a model that changed since the lock was written, a model that isn't in
the lock, a lock entry without a model, and a table that is missing, hidden by the table
filter or can't be read because Pinot doesn't answer. If the tables changed on purpose,
check the models with `validate`, then run `sync` again and commit the new lock.

`validate --lock models.lock` adds the same comparison to the other checks. With
`--offline`, it only compares the models with the lock, so it needs no Pinot. That
suits a check on every pull request: a model that changes without a new lock fails.

### In CI

Run `drift` on a schedule against the cluster that the server reads, so that a change
to a table shows up before users run into it:

```yaml
on:
  schedule:
    - cron: "17 * * * *"
jobs:
  drift:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: astral-sh/setup-uv@v6
      - run: uv run --frozen mcp-pinot semantic drift models/ --lock models.lock
        env:
          PINOT_CONTROLLER_URL: ${{ secrets.PINOT_CONTROLLER_URL }}
          PINOT_TOKEN: ${{ secrets.PINOT_TOKEN }}
```

### At startup

`mcp_pinot.semantic.locks.check_drift` does the same, without printing, and returns
the differences as a list. An empty list means no drift. It raises nothing for a wrong
lock, a wrong model or an unreachable Pinot: those come back as differences. With
`drafts=False`, it ignores drafts, as a server does. With `None` instead of a Pinot
client, it only compares the models with the lock.

```python
from mcp_pinot.semantic.locks import check_drift

for item in check_drift(models, lock, pinot_client, drafts=False):
    logger.warning("Semantic drift: %s", item)
```

Start the server with `mcp-pinot --semantic-models models/ --semantic-lock models.lock`
to require a matching lock. This works with either server profile. Startup checks
the approved models against the live tables and serves that same snapshot.
Any difference stops startup. Without this option the server loads models as usual.
For changes after startup, schedule `semantic drift` separately.

### Serve the unaffected models

Add `--semantic-lock-selective` so that one changed table doesn't stop every dataset.
It is off by default. At startup, a model whose table differs from the lock (or is
missing, hidden or can't be read) is held back and logged, and the rest are served:

- A held model is not loaded, so none of its compiled or verified SQL runs. Models that
  share its table are held too.
- If its `policy.read_query` is `check` or `refuse`, `read_query` on its table is
  refused. With `allow`, raw SQL runs as before.
- Everything else still stops startup: an unreadable lock or model file, a model that
  changed since the lock was written, a model that isn't locked, a locked model that is
  gone, and no approved model left.
- In tenant mode, a held dataset that the tenant file names stops startup, because
  tenants are never served without their full configuration.

A held model comes back after you fix the table, or review the model and run `sync`,
and restart the server.
