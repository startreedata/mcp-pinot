# Agent profile

The agent profile is an opt-in, read-only MCP surface for AI agents. It serves the
[semantic layer](semantic-layer.md) and nothing of the usual administration tools.
Without `--agent-profile`, the server is exactly as before: 18 tools, or 23 with
`--semantic-models`.

| Tool | Shown to |
|---|---|
| `whoami` | every verified caller |
| `find_metrics`, `describe_dataset`, `lookup_values`, `query_metrics`, `run_verified_query` | callers with `pinot:semantic` and at least one granted dataset |
| `read_query` (only `query`) | callers with `pinot:sql` whose principal the policy file allows SQL |

There are no resources, prompts, schema or table tools, and no writes. A tool that a
caller may not use isn't listed, and calling it gives the same error as a tool that
doesn't exist. Only approved models are served. Drafts never are. Access is for internal
callers of one organization, unless the opt-in [tenant mode](tenant-mode.md) is on (see
[Tenants](#tenants)).

Every tool returns a [`psm.result/v1` answer](agent-answers.md) and declares its
output schema. `status` and `verdict` agree. Read `answered` before using rows.
For `truncated`, report only the rows shown. For other non-complete statuses, use
the reasons and next step. See [execution limits](semantic-limits.md) for details.

### `read_query`

It takes one `query` of up to 4,000 characters: one plain `SELECT` that reads the visible
table of one approved dataset by its name, without an alias, and ends with `LIMIT n`,
from 1 to 1,000 and at most the model's `max_rows`. `WITH`, subqueries, joins, `HAVING`,
`OFFSET` and `*` are refused, as are functions outside a short list. Each computed column
needs `AS`, several rows need `ORDER BY`, and the model's rules for the time range and
its default filters apply. [Column permissions](column-governance.md) apply to
governed SQL and the semantic tools. The single-stage query must also fit the
[group and aggregate memory budgets](semantic-limits.md).

### `as_of`

`query_metrics` and `run_verified_query` return `as_of` as an opaque token. Passed back
unchanged, it covers the same time again. It only works for the same principal, the same
dataset and version of its model, and this server process, for ten minutes. Otherwise
the answer is refused with `INVALID_HANDLE`. Leave the token out for a new answer.
A token fixes the time range. Late arrivals, backfills and upserts can change the rows.

## Run it

Locally, on stdio, the local process can use the semantic tools and nothing else:

```bash
mcp-pinot --semantic-models examples/semantic_models --agent-profile
```

For a client's settings:

```json
{
  "mcpServers": {
    "pinot-agent": {
      "command": "mcp-pinot",
      "args": ["--semantic-models", "/path/to/models", "--agent-profile"]
    }
  }
}
```

Over HTTP, the profile refuses to start without an auth provider, and the caller's token
has to carry the agent scopes. No default grants them. For one trusted backend with a
shared token:

```bash
# MCP_STATIC_TOKEN comes from your secret store.
MCP_TRANSPORT=http MCP_HOST=0.0.0.0 MCP_ALLOWED_HOSTS=agents.example.com \
AUTH_PROVIDER=static MCP_STATIC_SCOPES=pinot:semantic \
mcp-pinot --semantic-models /models --agent-profile /etc/mcp-pinot/agents.json
```

Add `pinot:sql` to `MCP_STATIC_SCOPES` only if the policy allows SQL for
`client:mcp-static-client`. With `AUTH_PROVIDER=oauth`, set
`OAUTH_GRANTED_SCOPES=pinot:semantic`, or let your identity provider issue the scopes. The
other settings of HTTP, such as TLS, the Host and Origin allowlists and the rate limits,
work as for the usual server ([user guide](../user_guide.md)).

`MCP_AGENT_PROFILE` does the same as the flag: a path to a policy file, or `default` for
none. Over HTTP, `/livez` and `/readyz` answer as for the usual server.

To start only if the approved models and their live tables still match a lock file, add
`--semantic-lock PATH`. The server stops at startup and lists the differences if they
don't.

## Who calls

A caller's identity comes only from what the server verified, never from arguments:

- On stdio, the caller is `local`.
- Over HTTP, it is `sub:<subject>` if the token has a subject (a person, with OAuth), and
  otherwise `client:<client id>` (the shared static token is `client:mcp-static-client`).
  The prefixes keep a user from taking the name of a service. A name with other
  characters than letters, digits and `._@+:-`, or longer than 128, is refused.
- With OAuth, the deployment has one issuer, `OAUTH_ISSUER`. A subject counts only in a
  token whose `iss` is that issuer, because a subject is unique only per issuer.

`whoami` queries nothing. For a caller that may use something, it tells its principal,
how it was authenticated, its permissions, its tools, the datasets it may ask, and its
budget: `call_ms` for a whole call, `statement_ms` for one statement of it, and the
server's rate, concurrency and size limits. `describe_dataset` says up to when the data
of a dataset is complete.

For a verified caller that may use nothing, `whoami` is refused with only its principal
and one reason: `PRINCIPAL_NOT_BOUND` if the policy grants it nothing, or `MISSING_SCOPE`
if its token lacks the scope for what the policy grants. It shows no datasets or tools.

## Policy file

Without a policy file, the local process and every principal with `pinot:semantic` may
ask every approved dataset, and nobody may run SQL. A policy file decides per
principal:

```json
{
  "local": {"datasets": ["*"]},
  "principals": {
    "client:mcp-static-client": {
      "datasets": ["airline_stats"],
      "allowed_cost_classes": ["A", "B"]
    },
    "sub:analyst@example.com": {"datasets": ["*"], "sql": true},
    "sub:former-employee@example.com": null
  },
  "default": null
}
```

- `datasets` lists the ids of approved models, or `["*"]` for all of them.
- `sql` allows `read_query`, which also needs `pinot:sql`. Only a grant of `["*"]` can
  have it, so that SQL is never a way around a narrower grant.
- `allowed_cost_classes` narrows the predicted [cost classes](semantic-limits.md) that
  this principal may run, such as `["A", "B"]`. Left out, the grant adds no restriction.
  See [Cost classes](#cost-classes).
- `default` is for principals that the file doesn't name. Leaving it out, or `null`,
  grants them nothing.
- `local` is for stdio. Leaving it out keeps the default of semantic access only, and
  `null` takes it away.

The server refuses to start if the file has an unknown key, an id that isn't an approved
model, or a tenant. The table filter (`PINOT_TABLE_FILTER_FILE`) still applies on top.

## Cost classes

A query has to be of a class that both the model's `policy.allowed_cost_classes` and the
caller's grant allow. A grant can't widen what a model allows. If the two share no class,
every query of that dataset is refused for that caller.

The check applies to `query_metrics`, `run_verified_query` and `read_query`, dry runs
included, and refuses with `COST_CLASS_NOT_ALLOWED` before the answer query is sent.
`whoami` lists `allowed_cost_classes` for a caller whose grant narrows them.

It isn't a scan quota. As with the model's own list, the class is a forecast, and it
doesn't cover `lookup_values` or the checks and probes that the server runs before an
answer query, such as counting groups or reading the time range. Keep physical limits in
Pinot. A grant in the policy file is for internal callers and never applies to tenants.
A tenant has the model's list, narrowed by the optional `allowed_cost_classes` of its
[tenant file entry](tenant-mode.md#the-tenant-file).

## Audit

Each call logs one `agent_audit` line besides the usual `mcp_audit` line. It has:

| Field | Value |
|---|---|
| `request_id` | joins the `mcp_audit` line |
| `principal_id`, `via` | the principal as a hash (see below), and `local` or `token` |
| `tool`, `decision`, `outcome` | `allow` or `deny:` with the reason, and for example `complete` or `refused` |
| `hmac_key_id` | the id of the audit key, or `-` without a tenant file |
| `model` | `id@version` of the approved model |
| `metrics`, `verified_query` | ids that the approved model defines |
| `cost_class` | the predicted class A, B or C, or D for a request over a group, sketch or time budget |
| `as_of` | the time anchor that the server computed, never the `as_of` handle |
| `latency_ms`, `result_bytes` | the call's time in the server and the size of its structured answer |

`-` stands for what isn't known. A denied call has no model. `read_query` has one only
once its statement has reached the cost check, and it never has metrics. A name that a
caller wrote and the model doesn't define is left out, not logged. The record holds no
query text, argument values, rows or tokens. [Tenant mode](tenant-mode.md#audit) adds
its own fields.

### Identity

The following keying applies to `agent_audit`. The separate `mcp_audit` line keeps
its unkeyed principal hash even in tenant mode and shares the request ID.

Without a tenant file, `principal_id` is the first 16 hex digits of an unkeyed SHA-256
of the principal. It hides the name from a casual reader only: anyone who can guess a
name can check it. Treat these logs as identifying. With a tenant file, every principal,
internal ones too, is HMAC-SHA-256 under the `audit` key, cut to 32 hex digits, and
`hmac_key_id` names the key. Keep the key in your secret store, never in the tenant file
or in the repository. To rotate it, set a new key and `key_id` and restart. Keep each old
key, under the same access control, for as long as you keep records that used it.

### Retention and operator controls

The server writes `agent_audit` and `agent_audit_full` lines to stderr at every
`MCP_LOG_LEVEL`, in the usual format under the logger name `mcp-pinot.audit`. It doesn't
store, rotate or expire them. Before production use:

- Name an owner for the records, and ship the lines to a log store that the server's
  own account can't edit.
- Keep them for 12 months, and delete them after that unless a legal hold applies.
  Limit who can read them.
- Leave `MCP_LOG_LEVEL` at `INFO` or `DEBUG` if you also need the `mcp_audit` lines. A
  higher level drops those, but never the `agent_audit` lines.
- If your own code adds log handlers, their levels still count. One at `WARNING` gets
  `agent_audit_full` but no `agent_audit` lines.
- Alert when the lines stop, and on `agent_audit_full`.
- Set `sqlRedaction=LITERAL_VALUES` on brokers that serve agents, since the broker log
  otherwise holds the SQL with its values.
- Set workload budgets in Pinot for `agents-internal` and `agents-tenant` separately,
  and check that each one is enforced. The server only sends the workload name.

## Tenants

The policy file is for internal callers, and one that mentions `tenant`, `tenants` or
`tenant_...` still stops the server. Tenants are configured apart from it, in an opt-in
[tenant file](tenant-mode.md) given with `--agent-tenants` (or `MCP_AGENT_TENANTS`). It
needs OAuth over HTTP, and then:

- a verified token of a tenant issuer is bound to one tenant by its issuer and subject or
  one claim, and is never internal,
- each tenant queries Pinot with its own credential, and the broker must confirm its row
  filter on every answer,
- every statement of the semantic tools carries the tenant predicate, which the server
  proves before sending it, and tenants never get `read_query`,
- a startup proof against two canary tenants on the real broker must pass before any
  tenant is served, and runs again every ten minutes at most.

Without `--agent-tenants`, nothing of this is active. A shared credential, such as the
static token, can never be a tenant.

## Limits

- One server serves one policy, read at startup. Change it by restarting.
- Cost classes of a grant don't apply to tenants; the tenant file has its own.
- `as_of` tokens don't survive a restart and don't work across replicas.
- The rate limits count per client id of a token, as in the usual server.
