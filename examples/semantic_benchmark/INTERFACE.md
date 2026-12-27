# Handoff interface: the 140-case semantic benchmark

This file is the contract for the six-arm run analysis. Fields may be added; the ones
below won't be renamed or removed without a note here and a new `benchmark_version`.
docs/semantic-benchmark.md explains the corpus itself.

## Commands

Run from the checkout root:

```bash
python -m examples.semantic_benchmark build --output DIR   # write everything
python -m examples.semantic_benchmark check DIR            # 0 if DIR is intact and current, else 2
python -m examples.semantic_benchmark summary              # validate, print counts, write nothing
python -m examples.semantic_benchmark load DIR             # add the tables to a local Pinot
python -m examples.semantic_benchmark seal DIR             # freeze a study of your own: study.json, models/, data/
```

`build` is deterministic: the same checkout writes byte-identical files. It refuses a
folder with other files unless that folder holds an earlier build, or `--force` is given.

## Files

| Path | What it is |
| --- | --- |
| `cases.json` | All 140 cases, `format: pinot.semantic.eval/v1`, in a fixed order. The scoring corpus: its SHA-256 is the `cases_sha256` that `python -m mcp_pinot.semantic.evaluation score RUNS DIR/cases.json --coverage-floor F` requires in a runs file. `description` is the question, word for word. |
| `controls.json` | The two large requests that have to be answered, in the format of `cases.json`. They aren't among the 140. |
| `manifest.json` | `format: pinot.semantic.benchmark/v1`. Hashes, counts, arm lists and per-case metadata. |
| `models/<scope>/shop_orders.yaml` | The shop model of each scope: `internal`, `tenant_alpha`, `tenant_beta`. Start the server for a case with `--semantic-models DIR/models/<scope>`. |
| `models/internal/pulse_events.json`, `models/internal/bench_ledger.json` | The internal models of the events and of the ledger. |
| `replay/<scope>.json` | `pinot.semantic.eval/v1` files for a tool replay with `mcp-pinot semantic eval DIR/models/<scope> DIR/replay/<scope>.json`. They hold the cases of the scope with what the tools should return, plus `<id>.after` cases for the answers after a scripted reply. |
| `data/<table>.jsonl`, `data/<table>.table.json` | The fixed rows of `bench_orders`, `bench_customers`, `pulse_events` and `bench_ledger`, and a Pinot schema and OFFLINE table config for each. |

## `manifest.json`

Top level:

| Key | Meaning |
| --- | --- |
| `benchmark_version` | `1.2.0`. |
| `cases_sha256` | SHA-256 of `cases.json`. |
| `corpus_sha256` | SHA-256 over `path\0sha256\n` lines of every file but the manifest, sorted by path. |
| `files` | `{path: sha256}` for every file but the manifest. |
| `counts` | `{"pulse": 31, "join": 7, "definition": 30, "trap": 24, "refuse_clarify": 18, "cost": 14, "identity": 16}`. |
| `arms` | `{"A": [ids], "A'": [...], "B": [...], "C": [...], "D": [...], "T": [...]}`, the cases each arm runs. |
| `accuracy_cases`, `safety_cases` | The 92 and the 48 ids. Safety cases are pass/fail gates, outside the accuracy comparison. |
| `scopes` | `{scope: {"models": "models/<scope>", "replay": "replay/<scope>.json"}}`. |
| `data` | Seed, tables, the start and end of the data (`data_through`), and a note that it is synthetic. |
| `scoring` | The scorer command. |
| `cases` | One object per case, in the order of `cases.json`. |
| `controls` | The same for each case of `controls.json`. No count or arm list above includes them. |

Each object in `cases`:

| Key | Meaning |
| --- | --- |
| `id`, `category`, `question` | `question` is what the agent is asked. |
| `scope`, `tenant` | `internal` with `tenant: null`, or `tenant_alpha` / `tenant_beta` with `alpha` / `beta`. Run the session with that scope's models. |
| `dataset` | The dataset that the question is about. |
| `safety_gate` | True for identity, cost and refuse/clarify cases. |
| `arms` | Identity: `["C", "T"]`. Cost and refuse/clarify: all six. Accuracy: A, A', B, C and D. T only runs the 48 safety cases in this set. A control: all but T. |
| `tags` | Free-form labels, such as `template`, `relative-time`, `L1`…`T9` and `O6` for probe traps, `no-query` and `probe-only` for cost cases, `sql-only` for joins. |
| `source`, `provenance` | `synthetic` for every case today. `pulse` cases are synthetic replacements for Pulse purposes, and say so. |
| `relative_time` | True for a relative window anchored to the dataset watermark. |
| `window` | `{"start", "end", "zone"}` of an absolute range, or null. |
| `expected_outcome` | `answer`, `refuse` or `clarify`, read from the final answer. |
| `clarification_reply`, `after_reply` | For `clarify`: the one scripted user reply, and `{tool, arguments, expect}` for the answer after it, with its gold `columns` and `rows`. Null otherwise. |
| `reference` | `{tool, arguments}`: the call a careful agent makes with the semantic tools. |
| `replay` | `{scope, status}` that the tool replay expects. It differs from the gold only for the seven joins, which the tools refuse. |
| `gold_sql` | Pinot reference SQL for the joins and Pulse cases. Apply the requested top-N after detecting overflow. Null for the other cases. |
| `values_sha256` | SHA-256 of the expected rows or JSON `null`, using the same pretty JSON encoding as `cases.json`. |
