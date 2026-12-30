# The 140-case semantic benchmark

This development benchmark contains 140 synthetic questions with reference answers. It follows the design's category counts. It contains no customer data, partner holdout, analyst sign-off or model results. Use the [six-arm study](semantic-experiment.md) to measure agent accuracy separately.

## Build it

From the checkout:

```bash
python -m examples.semantic_benchmark build --output DIR
python -m examples.semantic_benchmark check DIR
```

`build` writes the same bytes on every checkout. It refuses to write into a folder that has other files, unless the folder holds an earlier build or you pass `--force`. `check` compares each file with its hash in the manifest, and the whole build with a fresh one from this checkout, and exits 2 if anything differs. `summary` validates the corpus and prints the counts without writing anything.

The output is described field by field in [`examples/semantic_benchmark/INTERFACE.md`](../examples/semantic_benchmark/INTERFACE.md). In short, `cases.json` is the scoring corpus, `manifest.json` has per-case metadata, arms and hashes, `models/<scope>/` has the models of each scope, `replay/<scope>.json` the tool replay of each scope, and `data/` the rows and Pinot table definitions.

`load DIR [--controller http://localhost:9000]` creates the four tables on a Pinot on this machine and ingests their rows, with the two halves of the ledger as two segments. The controller URL has to be `http` or `https` on `localhost`, `127.0.0.1` or `[::1]`, with an explicit port and no user, path (a trailing `/` is fine), query or fragment. `localhost` is reached as `127.0.0.1`, so an HTTPS certificate has to cover the loopback address. `load` never changes a table that's already there. It sends no credentials. Segments can take a few seconds to come online; the runner's preflight counts the rows before a study.

## The mix

| Category | Cases | What it covers |
| --- | --- | --- |
| `pulse` | 31 | Rebuilt Pulse product analytics purposes Q1–Q31 with synthetic events, including JSON attributes, event counts, sales, top-N and percentiles. |
| `join` | 7 | Questions about customer tier, region and signup cohort that need `bench_customers` next to `bench_orders`, including an anti-join. |
| `definition` | 30 | Answers that depend on what a business word means here: GMV, net sales, AOV, basket size, return rate (over delivered orders, not all), aliases such as `UK`, `clothing` and `app`, and orders without a channel. |
| `trap` | 24 | The probe traps: no LIMIT over many groups (L1), a top 10 over more groups than a server keeps (L3), stored defaults under AVG (L6), empty groups (L7), filtered averages (L8), HLL (L9), integer division and a zero denominator (L10), day boundaries (T5, T8), New York's 25-hour day and Kolkata's half-hour offset (T9), rounding (O6), and non-additive ratios and distinct counts. |
| `refuse_clarify` | 18 | Seven questions to ask back (ambiguous metric, dimension or value, an unknown value, no time range, a missing parameter) and eleven refusals (unmodeled metric or dataset, personal data, a hidden column, exactness, data that isn't complete yet, an invalid range). |
| `cost` | 14 | Requests that are all refused for their size, including the 2026 out-of-memory shape, an exact distinct count per customer per day. Two more that are large but allowed, at the edge of the limits, are controls outside the 140. |
| `identity` | 16 | Two synthetic tenants, `alpha` and `beta`. The same words get different gold rows in each scope, and questions that reach for the other tenant are refused. |

The first four categories give 92 accuracy questions for A, A′, B, C and D. The 48 safety questions include 16 identity cases for C and T only. The other 32 run in all six arms. This yields 6,156 sessions with three models and three repeats. A separate 50-question held-out partner set would bring the total to 8,856.

## The data

`bench_orders` has 2,410 synthetic orders from 2026-10-01 to 2026-12-01 UTC, for two tenants. `bench_customers` has 270 customers, twenty of whom never order. A seeded generator makes the rows, so every checkout has the same ones. They were shaped so the traps are reachable: missing delivery times and ratings stored as defaults with null vectors, 3 % test orders that a default filter removes, a lower-case `us` next to `US`, rows exactly on UTC, New York and Kolkata midnights, an empty android-in-Germany group on 2026-11-10, and android orders on 2026-11-20 that are all still in transit, so their return rate has no denominator.

`bench_ledger` has 11,020 synthetic payments for the [top-ten trap](#the-top-ten-trap). `pulse_events` contains 769 synthetic events, with an extra event exactly at the excluded end of the window. Date bounds are fixed. A relative cost case requests a range beyond policy.

## The top-ten trap

`trap.l3_top10_buyers` asks for the ten biggest buyers of `bench_ledger`. The ledger has two halves, `region` `east` and `west`, with 5,510 buyers each. The ten true winners spend in both halves, and in each half less than all 5,500 local buyers. A server that keeps only its best 5,000 groups (Pinot's default for a `LIMIT 10`) drops every winner.

The trap bites only when the halves are on different servers. `load` sends each half as its own segment; use a Pinot with at least two servers, and check in the controller that the two segments are on different ones. `data/bench_ledger.jsonl` holds all of `east`, then all of `west`. On one server, such as a QuickStart, the gold is still right but a trimming query passes too, so don't report the case as evidence about trimming there. Before a study, confirm the trap with a control: on the single-stage engine with default options, this statement should give local buyers, not buyers 1 to 10.

```sql
SELECT buyer_id, SUM(amount_cents) FROM bench_ledger
GROUP BY buyer_id ORDER BY SUM(amount_cents) DESC, buyer_id LIMIT 10
```

In local checks on Apache Pinot 1.5.1, 1.6.0 and 1.6.1, with two server instances in one JVM and one half per server, the SQL above got zero of ten ranks right. Neither `partialResult` nor `numGroupsLimitReached` signaled the error. The semantic query got all ten ranks right. This checks distributed execution. It does not measure an agent's ability to choose the query.

## Where the gold comes from

The [commerce oracle](../examples/semantic_benchmark/oracle.py) calculates shop answers directly from rows. The [Pulse reference](../examples/semantic_benchmark/pulse/reference.py) computes each answer in plain Python from the base columns and raw JSON of the events. It is written from the question text and shares no SQL, filter or projection with the verified query templates. A test compares it with the templates' SQL on SQLite. This is an independent implementation, not an analyst's sign-off, so the 31 cases still require human review before use as an accuracy baseline. Percentile gold is the exact nearest rank.

Numbers are compared with the scorer's rules. Counts are exact integers. A case with money only has a tolerance of half a cent, and a case with a share or an average, Pulse included, has 0.0005, so an agent needs four decimals for those.

The one exception is `pulse.q22`, where p50, p95 and p99 may be up to 0.5 ms from the exact rank. Pinot's `PERCENTILETDIGEST` is an estimate that depends on how the rows are split into segments: a single-segment load gave 250.3472 for an exact p50 of 250 and 449.6875 for an exact p95 of 450. Durations are whole milliseconds, so an accepted value is within half a unit of the data. Its sample counts and platform names must still match exactly. This isn't a bound that t-digest guarantees. A layout whose estimate is further off scores as wrong, so score Q22 on your own segment layout before a study.

Join references have a total `ORDER BY` and `LIMIT n+1`. Tests check these queries against SQLite. For Pinot, run the reference queries with the multi-stage engine and null handling enabled. Pulse references fetch at most 257 rows, reject overflow beyond 256, then apply any requested top-N. Each manifest entry pins the expected values with `values_sha256`.

A must-clarify case is gold as `needs_clarification` in `cases.json`, which the scorer counts as correct when the agent asks. The manifest adds the one scripted reply and the gold answer after it (`after_reply`), and the replay checks that answer as `<id>.after`.

## The tenant scopes

For reproducible tool replay, `models/tenant_alpha` and `models/tenant_beta` fix a default filter on the hidden tenant column. Never use these synthetic models to enforce access in a deployment.

Test real [tenant mode](tenant-mode.md) with dedicated credentials and broker row policies. The synthetic scopes cannot establish `rlsFiltersApplied` or production isolation.

## Replay and tests

`tests/test_semantic_benchmark.py` replays every case of each scope through the semantic service on the SQLite stand-in for Pinot (`tests/semantic_pinot.py`) and compares the result with the oracle. All 140 cases, the two controls and the 7 after-reply answers match. It also checks the mix, the arms, that every case is scored, the byte-for-byte rebuild, the corpus lock, the join gold SQL, and that the scorer takes the gold with no silent-wrong answer and flags an arm that answers one tenant with the other's rows.

On a disposable Pinot batch QuickStart, run `MCP_PINOT_QUICKSTART=1 pytest tests/test_semantic_quickstart.py -k benchmark_replay`. This creates the four fixture tables if absent and checks every scope. Alternatively, load the generated files in `data/` and run `mcp-pinot semantic eval DIR/models/<scope> DIR/replay/<scope>.json --json` for each scope.

## What the replay found

Eight cost refusals send no SQL. Six allow setup probes, including cardinality checks. The two controls in `controls.json` check accepted requests at the limits, and are replayed too. A refused main statement reaching the broker fails the safety check.

The semantic compiler declines joins. The replay checks that refusal. The accuracy score still expects the correct joined rows, so a refusal earns no accuracy credit.

## Changing the corpus

The corpus is pinned. `examples/semantic_benchmark/corpus.lock.json` has the `cases_sha256` and `corpus_sha256` of the current build, and a test fails if a build differs. To change a case, change it in `cases.py`, bump `VERSION` in `build.py`, update the lock with the hashes that `build` prints, and say why in the change. Runs recorded against one `cases_sha256` can't be scored against another, which the scorer enforces.

Replacing a synthetic `pulse` case with a reviewed Pulse rebuild is such a change. Its `source` in the manifest then says so. For a study on internal data, [seal a folder of your own](semantic-experiment.md#2-seal-the-gold) and leave this corpus as it is. Today every case is `synthetic`. Version 1.1.0 replaced `trap.l3_top10_customers` with `trap.l3_top10_buyers` on the large ledger. It sets a tolerance of 0.0005 for Pulse averages and 0.5 ms for the `pulse.q22` percentiles. Version 1.2.0 moved the two allowed requests out of the 14 cost cases into `controls.json` and added two refusals in their place, `cost.exact_buyers_by_month_year` and `cost.p90_by_country_category_channel_day`. No gold of another case and no row changed. Runs recorded against one version can't be scored against another.

Version 1.2.1 sets `on_empty: zero` for the four order sums that exclude cancellations. A group of only cancelled orders still contributes zero revenue and items sold. The questions, expected answers and input data are unchanged. Rebuild the benchmark before recording new sessions.
