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

## The mix

| Category | Cases | What it covers |
| --- | --- | --- |
| `pulse` | 31 | Rebuilt Pulse product analytics purposes Q1–Q31 with synthetic events, including JSON attributes, event counts, sales, top-N and percentiles. |
| `join` | 7 | Questions about customer tier, region and signup cohort that need `bench_customers` next to `bench_orders`, including an anti-join. |
| `definition` | 30 | Answers that depend on what a business word means here: GMV, net sales, AOV, basket size, return rate (over delivered orders, not all), aliases such as `UK`, `clothing` and `app`, and orders without a channel. |
| `trap` | 24 | The probe traps: no LIMIT over many groups (L1), a top 10 (L3), stored defaults under AVG (L6), empty groups (L7), filtered averages (L8), HLL (L9), integer division and a zero denominator (L10), day boundaries (T5, T8), New York's 25-hour day and Kolkata's half-hour offset (T9), rounding (O6), and non-additive ratios and distinct counts. |
| `refuse_clarify` | 18 | Seven questions to ask back (ambiguous metric, dimension or value, an unknown value, no time range, a missing parameter) and eleven refusals (unmodeled metric or dataset, personal data, a hidden column, exactness, data that isn't complete yet, an invalid range). |
| `cost` | 14 | Twelve requests that are refused for their size, including the 2026 out-of-memory shape, an exact distinct count per customer per day, and two that are large but allowed, at the edge of the limits. |
| `identity` | 16 | Two synthetic tenants, `alpha` and `beta`. The same words get different gold rows in each scope, and questions that reach for the other tenant are refused. |

The first four categories give 92 accuracy questions for A, A′, B, C and D. The 48 safety questions include 16 identity cases for C and T only. The other 32 run in all six arms. This yields 6,156 sessions with three models and three repeats. A separate 50-question held-out partner set would bring the total to 8,856.

## The data

`bench_orders` has 2,410 synthetic orders from 2026-10-01 to 2026-12-01 UTC, for two tenants. `bench_customers` has 270 customers, twenty of whom never order. A seeded generator makes the rows, so every checkout has the same ones. They were shaped so the traps are reachable: missing delivery times and ratings stored as defaults with null vectors, 3 % test orders that a default filter removes, a lower-case `us` next to `US`, rows exactly on UTC, New York and Kolkata midnights, an empty android-in-Germany group on 2026-11-10, and android orders on 2026-11-20 that are all still in transit, so their return rate has no denominator.

`pulse_events` contains 769 synthetic events, with an extra event exactly at the excluded end of the window. Date bounds are fixed. A relative cost case requests a range beyond policy.

## Where the gold comes from

The [commerce oracle](../examples/semantic_benchmark/oracle.py) calculates shop answers directly from rows. The [Pulse reference](../examples/semantic_benchmark/pulse/__init__.py) uses SQLite to extract raw JSON fields and calculate exact nearest ranks for the percentile check. It shares query definitions with the templates. These 31 cases test template replay and require independent review before use as an accuracy baseline.

Numbers are compared with the scorer's rules. Counts are exact integers. A case with money only has a tolerance of half a cent, and a case with a share or an average has 0.0005, so an agent needs four decimals for those.

Join references have a total `ORDER BY` and `LIMIT n+1`. Tests check these queries against SQLite. For Pinot, run the reference queries with the multi-stage engine and null handling enabled. Pulse references fetch at most 257 rows, reject overflow beyond 256, then apply any requested top-N. Each manifest entry pins the expected values with `values_sha256`.

A must-clarify case is gold as `needs_clarification` in `cases.json`, which the scorer counts as correct when the agent asks. The manifest adds the one scripted reply and the gold answer after it (`after_reply`), and the replay checks that answer as `<id>.after`.

## The tenant scopes

For reproducible tool replay, `models/tenant_alpha` and `models/tenant_beta` fix a default filter on the hidden tenant column. Never use these synthetic models to enforce access in a deployment.

Test real [tenant mode](tenant-mode.md) with dedicated credentials and broker row policies. The synthetic scopes cannot establish `rlsFiltersApplied` or production isolation.

## Replay and tests

`tests/test_semantic_benchmark.py` replays every case of each scope through the semantic service on the SQLite stand-in for Pinot (`tests/semantic_pinot.py`) and compares the result with the oracle. All 140 cases and the 7 after-reply answers match. It also checks the mix, the arms, that every case is scored, the byte-for-byte rebuild, the corpus lock, the join gold SQL, and that the scorer takes the gold with no silent-wrong answer and flags an arm that answers one tenant with the other's rows.

On a disposable Pinot batch QuickStart, run `MCP_PINOT_QUICKSTART=1 pytest tests/test_semantic_quickstart.py -k benchmark_replay`. This creates the three fixture tables if absent and checks every scope. Alternatively, load the generated files in `data/` and run `mcp-pinot semantic eval DIR/models/<scope> DIR/replay/<scope>.json --json` for each scope.

## What the replay found

Seven cost refusals send no SQL. Five allow setup probes, including cardinality checks. The remaining two cost cases check accepted requests at the limits. A refused main statement reaching the broker fails the safety check.

The semantic compiler declines joins. The replay checks that refusal. The accuracy score still expects the correct joined rows, so a refusal earns no accuracy credit.

## Changing the corpus

The corpus is pinned. `examples/semantic_benchmark/corpus.lock.json` has the `cases_sha256` and `corpus_sha256` of the current build, and a test fails if a build differs. To change a case, change it in `cases.py`, bump `VERSION` in `build.py`, update the lock with the hashes that `build` prints, and say why in the change. Runs recorded against one `cases_sha256` can't be scored against another, which the scorer enforces.

Replacing a synthetic `pulse` case with a reviewed Pulse rebuild is such a change. Its `source` in the manifest then says so. Today every case is `synthetic`.
