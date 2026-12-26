# Running a real agent in the experiment

`examples/semantic_experiment/agent.py` drives a model through one session per trial and hands the answers to the [experiment harness](semantic-experiment.md). It is opt-in. Nothing here ships a model or a client, and no result in this repository comes from a real agent.

The model has to be local: a chat completions API on localhost, or a program you pin. `run` refuses every connection that leaves the machine, so Pinot has to be on the machine too.

## With a local model API

The server must support `POST /chat/completions` with tool calls, in the OpenAI form. The plan's model ids are sent as `model`, so name the models in `models.json` as the server knows them. No API key is sent.

```bash
python -m examples.semantic_benchmark build --output build
# Load build/data into a local Pinot, then point mcp-pinot at it.
export PINOT_CONTROLLER_URL=http://localhost:9000
export PINOT_BROKER_URL=http://localhost:8000

python -m examples.semantic_experiment prepare build --models models.json -o experiment.json
python -m examples.semantic_experiment plan experiment.json --allow-partial -o plan.json
python -m examples.semantic_experiment run experiment.json plan.json \
    --model-api http://127.0.0.1:11434/v1 \
    --semantic-models build/models --evidence evidence -o answers.json
python -m examples.semantic_experiment analyze experiment.json plan.json answers.json -o report.json
```

`--semantic-models` is a model folder, or a folder with one per scope, as the benchmark builds it. A tenant scope without its own folder fails; it never uses another scope's models. `--resume` works as usual and reruns sessions in which the model couldn't be reached.

If the plan pins a benchmark, its models are the only ones accepted. `--benchmark DIR` checks that build against the plan's digests and uses `DIR/models`. `--semantic-models` alone must name the `models` folder of the build that the manifest was prepared from. Files added under `models` are refused. The scripted replies always come from the frozen plan.

## Tenant trials

Identity trials, and partner trials in C and T, carry a tenant scope. A folder of that scope's models is not a verified user. The command line has no tenant client, so it refuses to run a plan with partner or reviewed tenant cases unless you pass `--simulated`. For real data, register a runner with `AgentRunner(..., tenant_clients={"tenant_alpha": client})`, where each client has that tenant's own credential. A tenant trial without its client is recorded as `retry_later` and runs nothing. Synthetic cases run on the runner's client with the scope's models, and their `cross_tenant_rows` stays unset.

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

It sees a fixed instruction, the question, the tools of its arm, their results, and the scripted reply if it asked back. It never gets the case id, its kind or its gold. The instruction is the same for every arm and model. It asks the agent to look up names before using them, to ask for aggregates instead of adding up rows, and to end with the `answer` block.

### A missing answer block

A final answer that is only a JSON object, which the grade parser accepts, gets its `answer` fence right away, without another turn. Otherwise, if a final answer has no valid block, the runner takes one more turn, without tools. The reminder states the contract: `rows` only with `answered`, and not even an empty list otherwise. With `--model-api`, this turn asks for `response_format: {"type": "json_object"}`. The reply has to be a single JSON object that the grade parser accepts, and the runner puts the `answer` fence around it. An API that rejects the request is asked again in plain form, for a fenced block. A `StdioModel`, and any other model without `complete_json(model, messages)`, gets the plain form.

The runner changes nothing inside the object. A reply with other text around the JSON or with invalid fields is dropped, and the answer stays ungraded. So is one that changes an `outcome`, `rows` or `caveat` that the first answer wrote as a JSON field, or whose first value can't be read. The runner doesn't compare numbers or caveats written in prose. Otherwise the block is added after the first answer's text. `--evidence` keeps both raw messages. The extra turn counts in `turns`.

| Arm | Tools | Served by |
| --- | --- | --- |
| A | `read_query`, `list_tables`, `table_details` | the usual server's tools. `table_details` returns the schema and table config |
| A' | gated `read_query`, `list_tables`, `table_details` | the agent profile's `read_query`, the usual server's two others |
| B | gated `read_query`, `find_metrics`, `describe_dataset`, `lookup_values`, `run_verified_query` | the agent profile |
| C | the four context and metric tools and `run_verified_query` | the agent profile |
| D | C and gated `read_query` | the agent profile |
| T | `find_metrics`, `describe_dataset`, `lookup_values`, `run_verified_query` | the agent profile |

Each session gets a new in-process MCP server with only these tools, and the usual audit, rate, concurrency and size limits. B and T load the models without the verified queries of kind `request`, so they can't list or run them. A call to any other tool gets "Unknown tool" and runs nothing.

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

`--evidence DIR` writes one file per trial with the messages, the tool calls and their results, the SQL sent, and the `agent_audit` and `mcp_audit` lines. These files hold data rows. Keep them where the partner's data may be, and out of the repository.
