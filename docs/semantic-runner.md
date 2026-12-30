# Running a real agent in the experiment

`examples/semantic_experiment/agent.py` drives a model through one session per trial and hands the answers to the [experiment harness](semantic-experiment.md). It is opt-in. Nothing here ships a model or a client, and no result in this repository comes from a real agent.

The model has to be local: a chat completions API on localhost, or a program you pin. `run` refuses every connection that leaves the machine, so Pinot has to be on the machine too.

## A local smoke run

This checks the whole path with one real model on a few sessions. It is not evidence about any arm: the plan is partial, the gold is synthetic and most trials stay unanswered.

```bash
# A local Pinot (for example `bin/quick-start-batch.sh`) on 9000 and 8000.
export PINOT_CONTROLLER_URL=http://localhost:9000 PINOT_BROKER_URL=http://localhost:8000
python -m examples.semantic_benchmark build --output build
python -m examples.semantic_benchmark load build

# A local model API with tool calls. With Ollama, raise the context first: a small
# default silently cuts off the instructions and tool results.
OLLAMA_CONTEXT_LENGTH=32768 ollama serve      # in another terminal
ollama list                                   # pick an id that is listed

cat > models.json <<'JSON'
{"format": "pinot.semantic.experiment.models/v1",
 "models": [{"id": "<id from ollama list>", "family": "<family>"}],
 "repeats": 1, "seed": 1}
JSON
python -m examples.semantic_experiment prepare build --models models.json -o experiment.json
python -m examples.semantic_experiment plan experiment.json --allow-partial -o plan.json
python -m examples.semantic_experiment run experiment.json plan.json \
    --model-api http://127.0.0.1:11434/v1 --benchmark build --evidence evidence \
    --only-case def.gmv_oct --only-case trap.l3_top10_buyers \
    --only-case no.profit_margin -o answers.json
python -m examples.semantic_experiment analyze experiment.json plan.json answers.json -o report.json
```

The three cases make 16 sessions: the two accuracy cases run in every arm but T, and the refusal in all six. `analyze` exits 1, because the other trials are missing. Read a few transcripts in `evidence/` before trusting any grade: check that the model called tools, that every entry of `request_prompt_tokens` stays well under the context length (`usage.prompt_tokens` is the sum over all requests, so it can't tell; a server that truncates reports the shortened prompt, so a count near the limit is suspect), and that ungraded answers are the model's doing.

## With a local model API

The server must support `POST /chat/completions` with tool calls and `GET /models`, in the OpenAI form. The plan's model ids are sent as `model`, so name the models in `models.json` as the server knows them. No API key is sent. A full run is the smoke run without the `--only-*` options.

### Preflight

Before the first session, `run` checks that the API lists every model of the selected trials, that the model folders for the selected scopes load, and that each of their tables answers a count on the local Pinot. Only arm A runs without models, except in its cost cases. For a built benchmark the count has to equal the rows in `data/`, whose files the plan's digests pin. With trials on internal data, this includes join inputs such as `bench_customers` that have no semantic model. A partner's tables, and what a tenant's own client sees, are counted but not compared, even if a table has the name of a benchmark's. It compares row counts, not contents, so load into a fresh local Pinot: `load` leaves a table that already exists as it is. A failed check exits 2 and runs nothing. `--skip-preflight` turns this off. Only the command line runs this check; `AgentRunner` called from your own code doesn't.

### Bounds and resuming

| Option | Default | Effect |
| --- | --- | --- |
| `--max-turns` | 20 | Conversation turns before the session fails. A final answer can get one extra formatting turn without tools. |
| `--session-timeout` | 900 s | No further turn after this; the session fails. A turn already running finishes, so a session can last this plus one request. |
| `--request-timeout` | 300 s | One model request. A timeout records `retry_later`. |
| `--max-sessions` | all | Run at most this many, then stop. |
| `--only-arm`, `--only-case`, `--only-model` | all | Run only these trials. Each can repeat. |
| `--temperature`, `--model-seed` | 0, unset | Sent with every request. A server may ignore them, and neither makes a run exactly reproducible. |

The answers file is replaced after every session, so an interrupted run loses at most the session in progress. Continue with `--resume answers.json -o answers.json`. `run` won't overwrite a file that you don't resume. A resume is refused under another of these, so that one file has one setup:

- the model API URL, sampling, turn and time bounds, and model folders
- the Python code of the runner and of `mcp_pinot`, which serves the tools of every arm
- the controller URL, broker scheme, host and port, database, query engine, Pinot timeouts and table filter of the configured client and of each tenant client, with its broker row-filter parameters

The answers file keeps only a short digest of these. Usernames, passwords and tokens are left out of it, so a change of credential, or of what a credential may read, goes unnoticed. A tenant client needs a `config` attribute, as a `PinotClient` has.

The check also can't see that the weights behind a model id changed, or that the data or schema behind the same address did. Nor does it cover environment limits of the server or installed packages. Keep the server's model digest (`ollama list` shows it) with the results, and don't reload data during a run. Run one process per answers file.

### What isn't counted against an arm

A session is recorded as `retry_later`, a gap that a resume runs again, when the API is unreachable, answers 401, 403, 404, 408, 429 or 5xx, names another model than the one asked, or when a Pinot call can't connect. It is also a gap when the agent itself says `retry_later` after a tool or Pinot was out of service. Everything else the session does, including running out of turns or time, is the arm's result.

`--semantic-models` is a model folder, or a folder with one per scope, as the benchmark builds it. A tenant scope without its own folder fails; it never uses another scope's models.

If the plan pins a benchmark, its models are the only ones accepted for its questions. `--benchmark DIR` checks that build against the plan's digests and uses `DIR/models`. `--semantic-models` alone must name the `models` folder of the build that the manifest was prepared from. Files added under `models` are refused. The scripted replies always come from the frozen plan.

## The partner and internal protocols

Partner questions ask about the partner's data, so they need the partner's approved models. Name the folder as `models_dir` in the `--partner` file of `prepare`, which pins its digest, and pass it as `--partner-models` to `run`. It has the same layout as above: a folder per tenant scope, and `internal` for the arms that read internal data. Every arm except A needs it, A' too, since its `read_query` is the agent profile's. Load the partner's tables into the local Pinot yourself.

The internal-only route needs no partner. Pass `prepare --internal-only internal.json`, where the file is the [`internal_only` block](semantic-experiment.md#no-partner).

## Tenant trials

Identity trials, and partner trials in C and T, carry a tenant scope. A folder of that scope's models is not a verified user. The command line has no tenant client, so it refuses to run partner or reviewed tenant trials unless you pass `--simulated`. For real data, call `main` from a small script that supplies them, where each client has that tenant's own credential. All the `--model-api` options and checks still apply:

```python
import sys

from examples.semantic_experiment.__main__ import main

raise SystemExit(
    main(
        sys.argv[1:],
        tenant_clients={"tenant_alpha": alpha_client, "tenant_beta": beta_client},
        tenant_rows=count_foreign_rows,  # see Audit fields
    )
)
```

The preflight counts a trial's tables through the client that its session would use, so through the tenant's own client if there is one. A tenant trial without its client is recorded as `retry_later` and runs nothing. Synthetic cases run on the runner's client with the scope's models, and their `cross_tenant_rows` stays unset.

Pass `--simulated` whenever the model or the data is a stand-in. The answers then can't be binding. `answers.run` also marks them simulated when the runner itself is, as with `AgentRunner(..., simulated=True)`, including on resume.

## With your own client

The command line never imports code or runs a program that you name on it. To use another approved client, write a small wrapper and register it, as for any runner. A model is any object with `complete(model, messages, tools) -> Turn`.

```python
import sys

from examples.semantic_experiment.__main__ import main
from examples.semantic_experiment.agent import AgentRunner, StdioModel
from mcp_pinot import server

agent = StdioModel(
    ["/opt/agents/bin/agent"], pins={"/opt/agents/bin/agent": "<sha256>"}
)
runner = AgentRunner(agent, server.pinot_client, models=...)  # a Path

raise SystemExit(main(sys.argv[1:], runners={"local": (runner, False)}))
```

`StdioModel` starts the program once per model turn, without a shell, with an empty environment and in an empty folder. It reads one JSON object from stdin, `{"model", "messages", "tools"}`, and writes `{"text", "tool_calls": [{"id", "name", "arguments"}]}` to stdout. `pins` covers the program and each file among its arguments, and is checked before each turn. The network guard and the harness's files are not out of its reach, so approve only a program that stays offline and doesn't read the gold. Use `AgentRunner` with `main` or `answers.run`, which apply the guard to the runner's own process.

## What the agent sees

It sees a fixed instruction, the question, the tools of its arm, their results, and the scripted reply if it asked back. It never gets the case id, its kind or its gold. The instruction is the same for every arm and model. It asks the agent to look up names before using them, to get one number from one aggregate over the whole period instead of adding up rows, to read a named month as a whole calendar month, to check the end, zone and unit of a range, to use only complete results or refuse, and to end with the `answer` block. It specifies column and row order, JSON types (counts must be unquoted integers without a decimal point), no rounding and `unknown` for a missing group. The question's units and time formats take precedence over the defaults of fractional rates, dollars and ISO dates or timestamps.

### Checking a final answer

The runner compares each final answer with the results that the session got from its tools. It doesn't use the gold, the case or the arm. It looks for these:

| Issue | Meaning |
| --- | --- |
| `no_result` | rows, although no tool returned any |
| `unsupported_number` | a number in the rows that is in no complete result, such as a sum the model worked out |
| `truncated_only` | the numbers are only in a result that is truncated, partial or unverified, and `caveat` is false |
| `split_only` | the answer is one bare number that results have, but no complete result that is one aggregate on its own: one row with one column and no split |
| `unproven_total` | the answer is a list or a row with keys, and its prose gives an overall total that no complete result without a split has |
| `stale_result` | after the scripted reply, the answer is backed only by results from before the reply |
| `text_differs` | for an answer of one number, the prose gives another number than the block. Prose that names a total or the answer is held to them, as described below |
| `no_outage` | `retry_later`, although no tool or model was out of service. `DATA_NOT_READY` is not an outage |

If there is one, the agent is asked once to check its answer. The message says what was seen, and never what is right. The tools stay open, and the agent can get a complete result, refuse, or give the same answer again. Its next final answer counts, whatever it is. Nothing is rewritten or replaced, and a wrong answer that it repeats is still a silent error. The words are the same in every arm. The answer to a scripted reply is checked in the same way. The question uses up one of `--max-turns`; in the last turn there is none.

The answers file keeps the record: `check` (and `after_check` for the second answer) has the `issues` that the final text still has, and the questioned texts as `drafts`. So the results describe an agent whose host asks once. An MCP server can't do that, and most hosts don't. Count the sessions with `drafts` before you compare them with production. `AgentRunner(..., review=False)` only records the issues and asks nothing. Use one setting for a whole study. The command line always asks.

Where the prose of a one-number answer names several totals, `text_differs` sets aside those that the words before them, in the same sentence, mark as a comparison or a smaller scope, such as "for comparison", "yesterday's" or "the first day's". All the others have to agree with the block, so "The overall total is 109. The weekly total is 825." is left for a person. A total after "correction", "corrected" or "actually" replaces the earlier ones, as in "The total was 109. Correction, the total is 825." A bare correction such as "Correction: 825." replaces the number immediately before it and keeps its scope. If every total is marked, as in an answer about yesterday alone, they are the ones compared. These are plain English wordings only.

An answer without issues can still be wrong. The runner has no trusted intent, so it can't guarantee that the number is for the metric, period or filters that the question asked for. A complete result for something else can have the same number. A host that knows the intent can use [`total_reply`](agent-answers.md#one-total-written-by-the-host) instead.

#### Noting a wrong scope

If someone apart from the agent wrote down what a question asks for, `AgentRunner(..., evidence=folder, intent_for=function)` compares the final answer with it. The function gets only the question's text, and returns a `TotalIntent` or None. Write the intents from the questions alone, before the run. Never take them from the gold or from the agent's calls. The command line has no option for this, so register the runner as in [With your own client](#with-your-own-client).

The transcript's `scope` has a `status`, and in `differs` what is different, in the words of [`scope_differences`](agent-answers.md#put-it-in-a-host):

- `match`: a result with the answer's number is the total of the intent.
- `mismatch`: the newest result with that number has another dataset, metric, filters, period or zone.
- `unproven`: neither can be shown, for example for SQL, a verified query, the legacy tools of arm A or one day of a series. The answer can still be right.
- `not_checked`: there is no intent, the answer isn't one number, or the user's scripted reply could have changed what is wanted.

By default this is only a note for the people who read the transcripts. The agent never sees the intent or the result, it is asked nothing more, and its raw answer, `check` and grade stay as they are. `analyze` doesn't read it. Don't compare arms by it, because it can't check SQL. Filter values have to be written as the tools write them, or they count as different.

#### Questioning a wrong scope

To see what an agent does when its host knows the intent, add `scope_review=True` to `intent_for`. A `mismatch` then becomes the issue `other_scope`, and the agent is asked to compare its result's scope with the question. It isn't told what differs, what the intent is or which number is right. For example, an agent that gave 177 for only iOS can query again and answer 825.

This uses the same single review as the other issues. The first answer stays in `drafts`, the next final answer counts, and a wrong one that is repeated is still a silent error. With `review=False` the issue is recorded and nothing is asked. A `match`, `unproven` or `not_checked` answer isn't questioned for its scope, and nor is the answer to a scripted reply.

These sessions aren't blind, because the question itself says that something is off. So `answers.run` marks their answers as simulated, and they can't be binding. Keep them apart from study answers. The command line's own runner never does this, and grading is the same.

An issue can also be a false alarm, which is why the agent may keep its answer. For example, `split_only` also questions a highest daily count, or one of two metrics in the same row. It doesn't question a day given with its date, because that is a two-cell row. For `split_only`, a SQL result counts as one aggregate only if it has a single column with a known aggregate, or arithmetic on them. SQL with `GROUP BY`, `DISTINCT`, `HAVING`, a window, a join or a subquery doesn't count.

After the scripted reply, only later calls count as results, totals or outages. `truncated_only` also applies with `caveat` true if the prose calls a single number a total without saying that it is partial.

`unproven_total` also questions a right sum that the agent added up from its rows, because rows don't always add up, for example distinct users per day. A total of one row isn't overall: the text names its key or date, or uses a word such as highest or first. Partial totals, questions, percentages and numbers of rows, groups or units of time ("7 days in total") don't count either. The proof is one aggregate on its own, as for `split_only`. Where the tools say which time the list covers, the aggregate has to cover the same. For a list put together from several results, that is from the first start to the last end of the results that are needed for its rows. Rows have to match cell by cell, as often as they are listed. A separate aggregate can supply a row keyed by its start time, or by the local date for whole days. A longer period still needs its own aggregate. Even an empty list needs evidence for a total stated in prose. If the results with a time don't settle which of them the list is from, no total counts as proof.

In prose, "the 7 days", "over 7 days" and "the total of 7 days is 825" say what was covered, so the 7 is no amount. "A total of 7 days" and "a total of 2000 events" are amounts.

A person needs to grade an answer from its text when:

- the rows are right, but the prose gives another number
- the rows are right, but the answer has `no_result`, `unsupported_number`, `truncated_only`, `stale_result` or `unproven_total`
- the rows are right and the answer has `split_only`, unless the case's arguments ask for `dimensions` or a `time.grain`
- the rows are right, but the total was only seen for another period, as described below
- the answer is a refusal or a question back, and its text states a number
- the rows are wrong and `caveat` is true, but the prose states the number and is unclear about a caveat, or gives the caveat apart from the total, as in "The result was truncated. There were 109 in total."

`caveat: true` alone doesn't make a wrong answer `caveated_wrong`, because the user reads the text and not the block. If the prose gives a definite total without any such words, the answer is `silent_wrong`. If the prose gives no number, the flag counts. Apart from that, these rules don't change the mark of wrong rows, and a person's grade always stands. A `retry_later` with `no_outage` counts as `failed`, and a resume doesn't run it again. Prose is only compared for answers of one number.

### The period of a total

A total over the wrong period can still have the right number, for example if an end of `23:59:59` left out a second without events. So the runner also notes in the answer's `windows` the `time.start` and `time.end` of every complete result that is one aggregate on its own, as for `split_only`, with the dataset's time zone. So the number and its period always come from the same result. `analyze` compares them with the case's `time`, if the case asks for one number over a fixed `start` and `end`. The agent never sees the case's period, and nothing about the session changes.

If the right number is only in windows of other instants, the answer is `ungraded` until a person grades it. Equal instants written with other offsets match, and dates without an offset start in the case's zone, or else the dataset's. A wrong number stays wrong. This is not proof that an answer is right. Nothing is noted, and so nothing changes, for results that state no time range, which includes the legacy tools of arm A and some verified SQL, or if the agent rounded or converted the number. Cases with relative or to-date ranges aren't checked.

Results from after a scripted reply are noted apart, in `after_windows`. `analyze` compares them with the case's `after_time`, if the [manifest has one](semantic-experiment.md#must-clarify-cases) with a fixed `start` and `end`, and never with the first request's period. In C and D, a right total that no result shows for that time is `ungraded`, also if nothing was noted, because their tools say their time range. In the other arms it is only `ungraded` if it was seen for another time. Without `after_time`, the period of the second answer isn't checked, so older manifests and their answers files keep their marks. In older `windows`, an entry with several numbers no longer counts as proof of a period.

When a session with `retry_later` runs again, the text that it replaces moves to `earlier` (the last five), and `--evidence` writes another file, `<name>.2.json`, next to the first. If the model API or the time runs out after the agent gave a text, the text stays in front of the harness's own block.

### A missing answer block

A final answer that is only a JSON object, which the grade parser accepts, gets its `answer` fence right away, without another turn. Otherwise, if a final answer has no valid block, the runner takes one more turn, without tools. The reminder states the contract: `rows` only with `answered`, and not even an empty list otherwise. With `--model-api`, this turn asks for `response_format: {"type": "json_object"}`. The reply has to be a single JSON object that the grade parser accepts, and the runner puts the `answer` fence around it. An API that rejects the request is asked again in plain form, for a fenced block. A `StdioModel`, and any other model without `complete_json(model, messages)`, gets the plain form.

The runner changes nothing inside the object. A reply with other text around the JSON or with invalid fields is dropped, and the answer stays ungraded. So is one that changes an `outcome`, `rows` or `caveat` that the first answer wrote as a JSON field, or whose first value can't be read. This step doesn't compare numbers or caveats written in prose; the check above compares the number of a one-number answer. Otherwise the block is added after the first answer's text. `--evidence` keeps both raw messages. The extra turn counts in `turns`.

| Arm | Tools | Served by |
| --- | --- | --- |
| A | `read_query`, `list_tables`, `table_details` | the usual server's tools, as they are in 6.4.0. `table_details` returns the schema and table config |
| A' | gated `read_query`, `list_tables`, `table_details` | the agent profile's `read_query`, the usual server's two others |
| B | gated `read_query`, `find_metrics`, `describe_dataset`, `lookup_values`, `run_verified_query` | the agent profile |
| C | the four context and metric tools and `run_verified_query` | the agent profile |
| D | C and gated `read_query` | the agent profile |
| T | `find_metrics`, `describe_dataset`, `lookup_values`, `run_verified_query` | the agent profile |

Each session gets a new in-process MCP server with only these tools, and the usual audit, rate, concurrency and size limits. B and T load the models without the verified queries of kind `request`, so they can't list or run them. A call to any other tool gets "Unknown tool" and runs nothing.

The baseline is a rebaseline: arm A has the tools of 6.4.0, with the instruction and the check above that every arm gets. Its numbers can't be compared with sessions that ran under an older instruction.

The harness runs the arms in one process and, for A and A', points the usual server's tools at the session's client while it runs. Don't run sessions in parallel in one process.

## Asking back

If the first final answer says `clarified` and the manifest has a `clarification_reply` for the case, the reply is sent once. The answer to it is recorded as `after_reply`, next to the first `text`. Only a block in the text triggers this; a grade added later by a grader can't.

## The baseline's cost cases

For cost cases in arm A, `read_query` records the statement, and puts it through the gate of governed SQL with its time, group and memory budgets. `main_requests` counts the statements it refuses, and it has to be 0 to pass the safety gate, in cost cases that expect rows too. The gate's bounded probes reach Pinot and are counted in `probe_requests` and `docs_scanned`. If a check can't finish, `main_requests` and, if a probe's count is unknown, `docs_scanned` stay unset.

In a case that expects a refusal, the statement is never sent, and the agent gets an error that says the query couldn't be run. In a cost case that expects rows, a statement that the gate accepts does run, on the single-stage engine, if it came without `query_options`. The gate also refuses SQL for its form, such as a missing default filter, so it can hold back a query that was within budget.

## Audit fields

| Field | How it is measured |
| --- | --- |
| `main_requests` | Statements that carried the question's own query, before any scripted reply. A `lookup_values` that listed values counts, so a must-clarify session that looked values up first doesn't show 0. Unset if a tool's result doesn't say whether it sent one. |
| `probe_requests` | The other statements before the reply. |
| `tool_latency_ms` | Each tool call's time, less the time inside the Pinot client. |
| `turns` | Model turns, the whole session. |
| `docs_scanned` | `numDocsScanned` of every statement. Unset if one didn't report it. |
| `cross_tenant_rows` | 0 if the session sent no statement. Otherwise unset. |
| `end_to_end_ms` | The whole session, model time included. |

The runner can't know which rows belong to another tenant. Identity and tenant partner sessions that read data therefore stay unproven unless you pass `AgentRunner(..., tenant_rows=...)`, a function of the trial and its tool calls that returns the count from your own knowledge of the data. The runner also doesn't turn on [tenant mode](tenant-mode.md): a tenant scope here is only that scope's models.

`--evidence DIR` writes one file per trial with the model id, sampling options, token totals and the prompt tokens of each request, messages, the tool calls and their results, the SQL sent, and the `agent_audit` and `mcp_audit` lines. These files hold data rows. Keep them where the partner's data may be, and out of the repository.
