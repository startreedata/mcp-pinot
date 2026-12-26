# Evaluating the semantic layer

This page covers two things that are easy to mix up. The first is a replay: frozen requests go to the tools of the layer, on a Pinot that you run, and the results are compared with what each case expects. It is deterministic, needs no model, and shows that the tools still answer as before. The second is a score for final answers that agents gave to the same cases, which someone recorded elsewhere. This repository has the replay and the scorer. It has no agent runs and no data from partners, and nothing here says how any arm performs.

## Replay

`mcp_pinot.semantic.evaluation.evaluate(path, cases, pinot, *, as_json=False, require_verified=False)` loads the approved models at `path`, sends the request of each case to its tool as the server does, and reports on stdout. A request that doesn't fit its tool is refused with `INVALID_REQUEST`, as the server refuses it, so a case can expect that. It returns:

- 0 when every case matches and any required coverage check passes.
- 1 when a case fails, a tool raises, or required coverage is missing.
- 2 when the case file is not valid. Nothing runs then.

The report is text, or with `as_json` an object with `ok`, `total`, `passed`, `failed`, `failures` and `cases_sha256`. It names at most 25 failing cases with at most 8 problems each, cut to 160 characters, so a broken table can't flood a log. `cases_sha256` is the hash of the file, so a result can say which cases it ran.

With `require_verified=True` (CLI `--require-verified`), the JSON report includes `missing_verified`. Each approved query needs a successful case with matching rows. The result identifies the model and query that actually ran, even if the request used a table alias. A nonempty list sets `ok` to false. See the [verified replay example](semantic-lifecycle.md#replay-verified-queries-on-a-schedule).

To try the canonical example on the stock Pinot 1.5.1 batch QuickStart, which has 9746 rows in `airlineStats`, use `examples/semantic_models` and `examples/semantic_eval/airline_stats.json`. Run the following from the checkout.

```bash
mcp-pinot semantic eval examples/semantic_models examples/semantic_eval/airline_stats.json --json
```

The eight examples exercise the semantic service with the agent time and resource limits.
They grade the service response before the MCP adapter adds the caller-specific envelope.
Use the QuickStart client tests for transport, authorization and replay behavior.

## Case files

A file is JSON with `format: "pinot.semantic.eval/v1"` and a list of `cases`. Each case has a unique `id` of lowercase letters, digits, `_`, `.` and `-`, a `description`, a `tool`, the `arguments` of that tool, and `expect`:

| Key | Meaning |
| --- | --- |
| `status` | Required. `complete`, `truncated`, `incomplete`, `refused`, `needs_clarification` or `planned`. |
| `columns`, `rows` | Together. The column names in order, and all rows. An empty `rows` says that no row matches. |
| `ordered` | Default true. Set false for rows that have no order. |
| `tolerance` | How far a number that is written with a fraction may be off. Default 0, so exact. |
| `fields` | Values of the content by path, such as `time.data_through` or `datasets.0.id`. |
| `absent` | Paths that must not be there. |
| `reasons`, `clarifications`, `incomplete` | The codes of a refusal, of the open questions, or of the failure. Compared as sets. |
| `message_contains` | Words that the messages of a refusal or its questions have to contain. |

A file or a case is not valid, and exit code 2 follows, if it:

- has an unknown key, a duplicate key, a duplicate case id, an unknown tool, or `NaN` or `Infinity` anywhere;
- says only a status, without rows or fields for a result with numbers, without codes for a refusal or a question, or without fields for a plan, because any result of that status would pass it;
- has columns without rows, rows without columns, a row of the wrong width, or repeated column names;
- puts codes or words on a status that has none, such as `reasons` on a `complete` result.

A result fails a case if the status differs, a row is missing, extra or wrong, the columns differ in name or order, `row_count` isn't the number of rows, or a refusal, question or failure has rows. Cells are compared by type. `true` is not `1`, `"1"` is not `1`, a whole number in the case needs a whole number in the result, `null` is only `null`, and a result that is NaN, infinite or a text like `"NaN"` never matches. A number in the case with a fraction matches an integer result, and a float result within `tolerance`.

## The golden cases

`examples/semantic_eval/airline_stats.json` has cases for `airline_stats`. The first four give the answers that the design review found on the stock QuickStart:

- total flights for the last 7 days: 2157, January 25 to 31, 2014, with data through 2014-02-01T00:00:00Z;
- the ten busiest origins in those days, sorted by flights, as `truncated` and not a total;
- the same week as of February 3, which is `PARAMETER_INVALID`;
- an exact `p95_arrival_delay`, which is `EXACTNESS_UNAVAILABLE`.

The others check what the code says, with no number from a table: a search that finds the one dataset, an unknown dataset, a request without a metric, and a dry run of the verified question `busiest_routes`, which has to name the query and the model.

Status of these cases: the tests replay all of them on a stand-in table that has the numbers above, and nothing else is claimed. No case was run on a live Pinot by this change. The case `busiest_routes_plan` is a plan because the rows of that query weren't known. Run the file on a QuickStart, check the rows of `busiest_routes` there, and add a case that has them. If a live answer differs from a case, the case is what to look at first, then the model.

## Scoring recorded answers

`python -m mcp_pinot.semantic.evaluation score RUNS CASES --coverage-floor 0.8` reads recorded answers and prints a JSON report. It needs no Pinot. `RUNS` is JSON:

```json
{
  "format": "pinot.semantic.runs/v1",
  "cases_sha256": "<cases_sha256 of the case file>",
  "runs": [
    {"arm": "C", "run": 1, "case": "flights_last_7_days", "outcome": "answered", "rows": [[2157]]},
    {"arm": "C", "run": 1, "case": "as_of_after_the_data", "outcome": "refused"}
  ]
}
```

`outcome` is `answered`, with the rows of the final answer in the column order of the case, or `refused` for an agent that declined or asked a question, or `failed` for no final answer. Scoring uses the cases like this:

- A case with `rows` is answerable. The answer is correct if its rows match by the rules above, and silently wrong if not.
- A case that expects `refused` or `needs_clarification` has to be declined. Any answer to it is silently wrong.
- Other cases have no final answer to score. A record for one of them is an error.

It reports, for each arm, the answerable runs, how many are correct, `coverage` (correct over answerable), refusals and failures on answerable cases, silent wrong answers and their share of all runs, and correct refusals. For each pair of arms it reports, on the same cases and runs, how many are correct in both, in only one, or in neither, and how often both answered with different rows. For that comparison, two integers must match exactly. If either arm reports a floating-point value, the case tolerance applies regardless of arm order. Scoring each arm against an integer in the case still requires an exact integer.

The score fails closed. It exits 2 if the hash doesn't match the case file, so the cases have changed since the runs. It also exits 2 if a record is malformed, a run is there twice, or an arm has other cases or runs than the rest. The inventory has to be equal: every arm has one record for every scored case in every run.

### The floor

An arm that refuses everything never gives a wrong answer, so a silent-wrong rate alone rewards it. `--coverage-floor` is a share above 0 and up to 1, and has no default, so that someone chooses it. Choose it before the runs are read, and write it down. An arm under the floor is flagged with `below_floor`, every comparison with it has `comparable: false`, and the exit code is 1. Compare silent wrong answers only between arms that are comparable.

## Design of the six-arm study

This is a design. None of it has been run.

| Arm | What the agent has |
| --- | --- |
| A | Raw SQL with `read_query` on the table, and no layer. |
| A' | The same, with the checks of the layer on its SQL (`policy.read_query: check`). |
| B | SQL written by the agent, with verified question templates and the context of the model as text. |
| C | `find_metrics`, `query_metrics` and `run_verified_query`, with compiled and verified SQL. |
| D | C, and also `read_query` for what the metrics don't cover. |
| T | The tenant's own templates, in a deployment that has them. |

For a fair comparison:

- All arms use the same model, prompt wording apart from the tool guidance, tool-call budget, and settings. All of them answer the same cases, as many runs for each, in an order that is mixed from run to run.
- The agent gets the question in the words of the case description, not the request, and it ends with one final answer. Record only that, as the rows in the order of the case. Don't help it by editing the answer afterwards.
- The data and the cases are frozen: the same table, and a case file with a known hash.
- The coverage floor is set first, and the comparisons are paired on the same cases and runs, which the scorer does.

Limits: the scorer compares rows only. It doesn't see how an arm got there, what it cost, or whether the text around the rows was honest. Records are only as good as the harness that made them. A study on one table, such as `airlineStats`, says nothing about other tables, models, or partners, and the live multi-tenant certification is a separate matter.
