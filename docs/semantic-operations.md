# Operating semantic models

`scripts/semantic_ops.py` has read-only checks for whoever runs semantic models in
production. `drift` compares trusted models with their lock file and, for a named
target, with the tables in Pinot. `scheduled` runs `drift` as the deployment configures
it, and is what the hourly workflow
[`semantic-drift.yml`](../.github/workflows/semantic-drift.yml) runs. `replay` replays the
verified queries on that target. `distributed` is a
repeatable validation that an operator runs by hand on a cluster: it compares star-tree
on and off for fixed time windows and keeps the evidence of how the cluster answered.

All of them build on the commands in [semantic-lifecycle.md](semantic-lifecycle.md) and on
the same `PINOT_*` settings as the server. None writes to Pinot, changes a model or a
lock, or prints rows, SQL text, plan operators or Pinot's error messages. Addresses and
tokens are masked in anything that is printed.

| Exit code | Meaning |
| --- | --- |
| 0 | The checks passed. Without a target, only the files were checked, and the report says so. A scheduled check with nothing configured at all is skipped with 0 and says so. |
| 1 | Drift, a replay that fails or doesn't cover every approved verified query, or rows that differ between star-tree on and off. |
| 2 | Refused: a wrong argument, a target that the deployment doesn't name, a path outside `--within`, a cases file that doesn't fit, or a scheduled check whose paths are configured only in part. |
| 3 | Inconclusive: Pinot couldn't be reached, an answer was partial, rows couldn't be compared, the control didn't apply, a case of cost class A has no full star-tree coverage, a configured environment names no target, or a target check has no approved model or verified query to cover. Nothing can be said either way. |

## Naming a target

Pinot is only asked when you pass `--target NAME`, and `NAME` must equal the
`SEMANTIC_OPS_TARGET` variable of the environment. That variable belongs to the
deployment configuration, next to `PINOT_CONTROLLER_URL` and `PINOT_BROKER_URL` (or
`PINOT_BROKER_HOST`), which must also be set in the environment itself. The script
refuses to fall back to the quickstart addresses on localhost. This way a shell that
points at production can't be used by mistake for a check meant for staging, and the
other way round.

```bash
export SEMANTIC_OPS_TARGET=staging-internal       # from the deployment, not by hand
python scripts/semantic_ops.py drift models/ --lock models/semantic.lock \
  --target staging-internal --approved-only
```

`--model ID` restricts either command to some models, and can be repeated. `--within DIR`
refuses models, a lock or a cases file outside `DIR`. `--report FILE` also writes the
JSON report, and `--json` prints it instead of the text.

## Drift

```bash
python scripts/semantic_ops.py drift models/ --lock models/semantic.lock
```

Without `--target`, the models are compared with the lock only: a changed version, a
changed model with the same version, a model missing from the lock and the other way
round. The status is `no_drift_offline` and `pinot_checked` is false. With a target, the
table definitions are read from its controller as `mcp-pinot semantic drift` does, and
column types, null handling, time units, indexes and star-trees are compared too. Only
table definitions are read for drift, never rows.

With a target and no model to compare, for example only drafts with `--approved-only`,
the status is `nothing_to_check` with exit code 3. The report lists `checked_models`,
counts their `verified_queries`, and has the time of the check and a SHA-256 of the lock.

A definition that can't be read is reported as `unreachable` with exit code 3, not as
drift. Fix the access or the address, and run it again. Drift is fixed by the model's
owner: either change the model and run `mcp-pinot semantic sync` to write a new lock, or
put the table back as the lock describes it.

## Scheduled drift

`scheduled` reads its configuration from the environment, so that CI passes no paths or
names on the command line:

| Variable | Meaning |
| --- | --- |
| `SEMANTIC_MODELS_PATH`, `SEMANTIC_LOCK_PATH` | The trusted models and their lock. |
| `SEMANTIC_DRIFT_ENVIRONMENT` | The deployment environment with a target, if there is one. |
| `SEMANTIC_OPS_TARGET` | The target of that environment. |
| `SEMANTIC_APPROVED_ONLY` | `false` to include drafts; anything else leaves them out. |

It never passes on a configuration that is only partly there. Exit 0 for
`skipped_unconfigured` means only that there was nothing to do; read `status` and
`pinot_checked` before calling anything clean.

| Configured | Status | Exit |
| --- | --- | --- |
| None of the paths and no environment | `skipped_unconfigured` | 0 |
| Only one path, or an environment without paths | `incomplete_configuration`, naming what is missing | 2 |
| Both paths, no environment, or `--offline` | `drift` of the files against the lock | 0 or 1 |
| Both paths and an environment, but no `SEMANTIC_OPS_TARGET` | `target_not_named`, naming the environment | 3 |
| Both paths, an environment and its target | `drift` against the target's tables | 0, 1 or 3 |

```bash
SEMANTIC_MODELS_PATH=models SEMANTIC_LOCK_PATH=models/semantic.lock \
  python scripts/semantic_ops.py scheduled --offline --within .
```

## Replay

`replay` needs both paths, `SEMANTIC_DRIFT_ENVIRONMENT`, `SEMANTIC_OPS_TARGET` and
`SEMANTIC_VERIFIED_CASES`, an [eval cases file](semantic-evaluation.md). It first runs the
drift check against the target's tables. It then requires, for every verified query of
every approved model, a `run_verified_query` case with at least one expected row that is
not a dry run, and only then runs the cases. A case can name the dataset by its id or its
table. Write the expected rows from a source you have checked, over a
fixed time window whose data is retained and no longer changes. A window that expires or
gets late data fails the replay. Every case in the file runs, so keep the file small and
bounded, since it runs against your cluster.

```bash
python scripts/semantic_ops.py replay --within . --report reports/replay.json
```

| Status | Meaning | Exit |
| --- | --- | --- |
| `passed` | Every case matched, and every approved verified query is covered. | 0 |
| `failed` | A case didn't match, or raised an error. | 1 |
| `incomplete_coverage` | A verified query has no case that could show its rows, and then no query ran, or no answer came from it. | 1 |
| `still_held` | The current cases passed but did not recheck every previously failed case for this version. | 1 |
| `nothing_to_replay` | The approved models have no verified query. | 3 |
| `invalid_cases` | The cases file doesn't fit. | 2 |
| `not_validated` | The drift check wasn't clean. No query ran. | 1 or 3 |
| `error` | Something else failed. Details are dropped, since they can hold values. | 3 |

It prints only the status. The report adds the time, the target, the drift status, counts
of models, verified queries and cases, and SHA-256 hashes of the lock and the cases file.
`covered_verified_queries` counts the approved verified queries whose expected rows
matched in this run, by the provenance of the answers, so it is 0 if no query ran.
It has no rows, parameters, case ids or SQL. To find a failing case, run
`mcp-pinot semantic eval models/ cases.json --require-verified` yourself, where its
output is allowed to be seen.

To make a failed replay stop the affected verified query in running servers, follow the
[shared evidence setup](semantic-lifecycle.md#stop-wrong-answers-in-running-servers).
It requires a file visible to the scheduler and the servers. The writer can run on a
POSIX system or on Windows.
The CI report alone has no effect on serving. A failed or missed replay only holds back
queries that once matched if the servers also set a
[maximum age](semantic-lifecycle.md#hold-back-what-wasnt-replayed-lately). Use
[`semantic_ops.py review`](semantic-lifecycle.md#what-owners-should-look-at)
to check which queries need attention.

## Drift in CI

The workflow runs hourly, on pull requests to `main`, and by manual dispatch, with
`contents: read` only.

| Job | Runs on | What a green job shows |
| --- | --- | --- |
| `offline` | every event, without secrets | The files agree with their locks. Nothing about Pinot. |
| `target` | schedule and dispatch, when an environment is named | The deployment's tables have no drift; in the replay slot, its verified queries matched. |
| `status` ("What this run verified") | schedule and dispatch | The jobs that had to run succeeded. Its text says whether that was a deployment or only the example. |
| `example` ("Example only: local QuickStart (not production)") | pull requests, and schedule and dispatch when no environment is named | The tooling and the bundled airline example work on a throwaway Pinot. Nothing about a deployment. |

Until an environment is configured, every scheduled and manual run does the drift check
and the replay on the example instead, and passes if they do. The run summary then says
"Production target: NOT CONFIGURED" and "EXAMPLE ONLY". **Such a green run says nothing
about a deployment.**

If a deployment has to be checked, set the repository variable `SEMANTIC_TARGET_REQUIRED`
to `true`. A scheduled or manual run without an environment then fails with exit 3, so a
variable that gets lost can't turn into an example-only success. It also fails if the
repository sets `SEMANTIC_OPS_TARGET` or `SEMANTIC_VERIFIED_CASES` but no environment,
since only a target uses them.

`offline` first compares `examples/semantic_models` with each `*.lock` file there, and
says so when there is none. It then runs `scheduled --offline` on the repository variables
`SEMANTIC_MODELS_PATH` and `SEMANTIC_LOCK_PATH`, with paths relative to the repository.
On a pull request, no job sees a secret or a deployment environment.

`target` never runs on a pull request. `SEMANTIC_DRIFT_ENVIRONMENT` names a GitHub
deployment environment. Protect it with a branch rule, so that only trusted code runs
next to its secrets; a manual run uses the code of the branch it is started on. Note that
required reviewers would also hold every hourly run until someone approves it. It holds:

| Name | Kind | Purpose |
| --- | --- | --- |
| `SEMANTIC_OPS_TARGET` | variable | Name of the cluster. Without it the job fails as inconclusive. |
| `PINOT_CONTROLLER_URL`, `PINOT_BROKER_URL` | secrets | Where the cluster is. |
| `PINOT_TOKEN`, `PINOT_CONTROLLER_TOKEN` | secrets | Only if the cluster needs them. Use a read-only identity. |
| `PINOT_DATABASE` | variable | Only for a database other than the default. |

The repository variable `SEMANTIC_VERIFIED_CASES` names the cases file. The 02:17 UTC
run and manual runs replay it after a clean comparison, and fail if it is unset. The
other hourly runs only compare tables, so a green hourly run says nothing about answers.
Runs of the same ref don't overlap.

A manual run can override the models, the lock and the environment, and can include
drafts in the drift check; replay always takes approved models only. Scheduled runs and
pull requests leave drafts out, as a server does. Each job keeps its JSON reports as an
artifact for 14 days and adds the text to the run summary. Reports name models, columns
and the target, so treat access to them like access to the repository's operations. The
log of a failed job says whether it was drift (exit 1), a configuration that is
incomplete (exit 2), or an inconclusive run (exit 3).

GitHub can delay or drop scheduled runs, and pauses schedules of inactive public
repositories, so alert on the age of the last successful run too.

### Activating the production check

1. Commit the approved models, their lock and the cases file.
2. Set the repository variables `SEMANTIC_MODELS_PATH`, `SEMANTIC_LOCK_PATH`,
   `SEMANTIC_DRIFT_ENVIRONMENT` and `SEMANTIC_VERIFIED_CASES`.
3. Create the environment with the values above, using a read-only identity.
4. Set `SEMANTIC_TARGET_REQUIRED` to `true`.
5. Start the workflow by hand, and check that `target` compared the tables and replayed
   with `passed`, and that the reports name your target.

The job runs on a GitHub-hosted runner, so the runner must be able to reach the cluster.

This check only reports. It writes no replay evidence, so to stop answers in running
servers, schedule `replay` where they can
[share the file](semantic-lifecycle.md#stop-wrong-answers-in-running-servers).

### Before relying on a deployment

A green workflow doesn't cover these. Check each on the deployment itself and keep the
result with its date and versions:

- **Tenant isolation:** the [startup proof and staging check](tenant-proof.md).
- **Audit:** delivery, retention and alerts are yours to set up, as
  [listed here](agent-profile.md#audit). The server only writes lines to stderr.
- **Quotas:** the server's rate limits are kept per process, so more replicas allow more
  calls, and a restart resets them. Enforce cluster-wide limits with Pinot workload
  budgets or a gateway, and test that one is refused.
- **Holds:** break one replay case on test data and see the server refuse the query, then
  repair it and see it answer. With a maximum age, also stop the schedule and check that
  your alert arrives first.

## Verifying on a local Pinot

This runs the same checks on the bundled example. It needs Docker, and shows nothing about
a deployment.

```bash
docker run -d --name pinot-quickstart -p 127.0.0.1:9000:9000 -p 127.0.0.1:8000:8000 \
  apachepinot/pinot:1.5.1 QuickStart -type batch
.github/scripts/setup_python_test_env.sh   # waits for the tables; needs jq

export SEMANTIC_MODELS_PATH=examples/semantic_models
export SEMANTIC_LOCK_PATH=examples/semantic_models/airline_stats.lock
export SEMANTIC_VERIFIED_CASES=examples/semantic_eval/airline_verified.json
export SEMANTIC_DRIFT_ENVIRONMENT=local-quickstart-example
export SEMANTIC_OPS_TARGET=local-quickstart-example
export PINOT_CONTROLLER_URL=http://localhost:9000 PINOT_BROKER_URL=http://localhost:8000

python scripts/semantic_ops.py scheduled --within .   # expect: no_drift
python scripts/semantic_ops.py replay --within .      # expect: passed
docker rm -f pinot-quickstart
```

## Distributed validation

This is for an internal operator, on data that the operator owns and that belongs to no
tenant, such as a synthetic events table loaded for this purpose. The cases file has to
say so, and the script refuses it otherwise. That line is an attestation by whoever
writes the file; the script can't tell whose data a table holds.

```json
{
  "format": "pinot.semantic.ops-cases/v1",
  "data": {"owner": "internal", "tenant": false},
  "cases": [
    {
      "id": "flights_by_carrier_jan",
      "request": {
        "dataset": "airline_stats",
        "metrics": ["total_flights"],
        "dimensions": ["carrier"],
        "time": {"start": "2014-01-01", "end": "2014-02-01"}
      }
    }
  ]
}
```

Each request is a `query_metrics` request, or a `run_verified_query` one when it has an
`id`. It must have a fixed `start` and `end`, so that every run asks for the same window.

```bash
python scripts/semantic_ops.py distributed models/ cases.json \
  --target staging-internal --runs 10 --report reports/distributed.json
```

For each case the semantic layer plans the SQL once, as `mcp-pinot semantic compile`
does; that asks Pinot what a plan needs, but doesn't run the query. Then Pinot is asked
for `EXPLAIN PLAN FOR` that SQL once in each arm, with the same options and
`explainPlanVerbose=true`, so that no segment's plan is left out. Both plans are
done before the first timed run, so they are neither timed nor between timed runs. After
that the SQL runs `--runs` times with the star-tree allowed and as many times with the
control `useStarTree=false`, in alternating order so that neither arm always runs on a
warm cache. Every answer is judged as the server judges it: one with exceptions, missing
servers, a partial flag, an early stop or trimmed groups is `incomplete` and its rows are
not compared. A call that fails is recorded by its error type and HTTP status only.

The comparison checks every pair of complete answers using each column’s type.

- `INT`, `LONG`, `BIG_DECIMAL`, texts and the rest must be equal, digit for digit. A
  whole number that comes as a float is only taken up to 2^53; above that, or as a
  fraction, it is ambiguous.
- `FLOAT` and `DOUBLE` may differ by a relative 1e-9, since a star-tree adds up stored
  partial sums.
- If the SQL has an `ORDER BY`, rows are compared in their order. Rows that are the same
  but in another order may be ties, so that is ambiguous. Without one, the order doesn't
  count.
- Answers whose columns or types differ, and rows that can't be paired because their
  exact values are the same but their `DOUBLE` values differ, are ambiguous.

A case is

- `match` when every run of both arms was complete and every comparison was equal;
- `mismatch` when any two complete answers differ;
- `ambiguous` when they couldn't be told apart, which is never a pass;
- `incomplete` when some answers were incomplete or failed, or an arm has no complete
  answer;
- `failed` when the request couldn't be planned or no call returned;
- `control_not_applied` when the rows match but the plan of the control arm reads a
  star-tree, so the arms were not star-tree on and off;
- `not_covered` when the rows match and the forecast says cost class A, but the plans
  don't prove that a star-tree served all of it (see
  [below](#star-tree-coverage-of-cost-class-a));
- `not_distributed` with `--require-distributed`, when the rows match but not every
  complete answer came from two or more servers.

Only `match` passes. `mismatch` exits with 1, and everything else with 3.

The report keeps, for each run of each arm, the status, the reason code, the client
latency, the servers queried and responded, the row count, and Pinot's counters:
`numDocsScanned`, `totalDocs`, `numEntriesScannedInFilter`,
`numEntriesScannedPostFilter`, `numSegmentsQueried`, `numSegmentsProcessed`,
`numSegmentsMatched`, the pruned and consuming segment counts, `timeUsedMs`, and the
offline and realtime CPU times, when Pinot sends them. It also keeps a SHA-256 of the SQL,
so that runs on different days can be told to have asked the same thing, and whether the
SQL has an `ORDER BY`.

### What the evidence does and doesn't show

- `multiple_servers` is `every_complete_answer`, `some_complete_answers`, `no` or
  `unknown`, from `numServersResponded`. Only `every_complete_answer` shows that the
  query was answered by more than one server. A table on one server is a valid result,
  just not evidence of a distributed run.
- `segment_types` names `offline`, `realtime` and `consuming` only when a counter shows
  them: offline or realtime CPU time above zero, or consuming segments queried. CPU time
  is only sent when the cluster measures it, so an empty list means "not shown", not
  "none". `table_parts` lists the parts that the table definition has.
- `star_tree.plans` has, for each arm, whether its plan is `available`, how many
  operators it has, and how many of them read a star-tree, such as
  `FILTER_STARTREE_INDEX`. The operators themselves are not kept, since they can hold
  the values of filters. A plan is `unavailable`, with a reason code, when the call
  failed, the answer was incomplete, it had no operator column, or the broker answered
  without planning any segment.
- `star_tree.finding` comes from the plans alone: `plan_shows_star_tree`,
  `plan_shows_no_star_tree`, `unavailable`, or `control_plan_shows_star_tree`.
  `median_docs_scanned` is shown for each arm, but nothing is concluded from it, since
  fewer documents can also come from pruning. The number of star-tree operators is not
  a number of segments, and `plan_shows_star_tree` only says that there is one.
- `star_tree.coverage` has the `predicted_class`, how many `segments` the plan reads in
  which way, whether full coverage is `proven`, and what the proof `lacks`. For class B
  and C it is only shown, and never changes the status.
- `latency_ms` has the nearest-rank p50 and p95 of the complete runs of each arm, with
  the number of samples. It is client wall time from this machine, network and caches
  included. With fewer than about 20 samples, p95 is close to the slowest run. These are
  measurements of one run on one cluster, not a performance claim, and no comparison
  between the arms is made for you.

### Star-tree coverage of cost class A

Cost class A is a forecast from the table config. `validate --star-tree` proves it on
Pinot for every metric of a model that has it. Run it as the internal identity of the
`PINOT_*` settings, never with a tenant's credential:

```bash
mcp-pinot semantic validate models/ --star-tree --start 2026-11-01 --end 2026-11-03
```

Each metric is planned as the server plans it. If its forecast is class A, its verbose
single-stage plan is read segment by segment. A segment counts as covered only if every
subplan of it that reads something is a `FILTER_STARTREE_INDEX`. Branches with
`FILTER_EMPTY` and pruned segments read nothing and count for neither side, but at least
one segment has to read a star-tree, and all segments that the broker asked for have to
add up. Then the same SQL has to return the same rows, by the comparison above, with
`useStarTree=false`, on the same number of segments, from more than zero documents.

Pinot 1.6.1 leaves out the operator that joins two filters, so their parent id is missing.
This is read only as a scan, and only for two full-scan or inverted-index filters below a
`DOC_ID_SET`. Any other gap makes the plan unreadable. A control that reads nothing is no
proof either.

Anything else is an error for that metric, and the command exits with 1: a segment that
scans, mixed subplans, an operator that isn't known, an incomplete answer, or a metric
that can't be planned. Classes B and C are listed as `not claimed`. A model without any
proven metric gets a warning, which fails with `--strict`.

- The control can scan the whole window. It only runs after the plan has shown full
  coverage, and the model's `max_time_range` and `timeout_ms` limit it. A dataset without
  a time column would be scanned whole, so its class A metrics stay unproven.
- Without `--start` and `--end`, the window is the last complete day, or a shorter unit if
  the policy asks for that. If the forecast is `segments_wholly_inside_range`, choose a
  window that starts and ends between segments, since a segment across an edge may scan.
- Consuming segments have no star-tree. Choose a window that ends before them, or the
  proof fails.
- Pinot can answer a plain count from metadata or an index and read no star-tree. The
  metric is then tried again with groups of a dimension that the trees hold, and the
  output names it.
- The proof is for the metric's total, or for those groups, in that window and on the
  segments of that moment. It says nothing about other dimensions, filters or grains, nor
  about verified queries. Write these as `distributed` cases. There, a count without
  dimensions can be `not_covered` for the reason above.

### Repeating it

Keep the cases file and the models under version control, run the same command with the
same `--runs` after every Pinot upgrade, table change or model approval, and keep the
reports. A `match` on a single server, or with no segment types shown, should be reported
as exactly that.
