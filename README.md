# Pinot MCP Server
<!-- mcp-name: io.github.startreedata/mcp-pinot -->

[![Build and Test](https://github.com/startreedata/mcp-pinot/actions/workflows/build-and-test.yml/badge.svg)](https://github.com/startreedata/mcp-pinot/actions/workflows/build-and-test.yml)
[![PyPI version](https://img.shields.io/pypi/v/mcp-pinot-server.svg)](https://pypi.org/project/mcp-pinot-server/)
[![Python versions](https://img.shields.io/pypi/pyversions/mcp-pinot-server.svg)](https://pypi.org/project/mcp-pinot-server/)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

## Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Quick Start](#quick-start)
- [Configuration Reference](#configuration-reference)
- [Docker Build](#docker-build)
- [Claude Desktop Integration](#claude-desktop-integration)
- [Try a Prompt](#try-a-prompt)
- [Security and Vulnerability Reporting](#security-and-vulnerability-reporting)
- [Developer Notes](#developer-notes)

## Overview

This project is a Python-based [Model Context Protocol (MCP)](https://github.com/anthropic-ai/mcp) server for interacting with Apache Pinot. It is built using the [FastMCP framework](https://github.com/jlowin/fastmcp). It is designed to integrate with Claude Desktop to enable real-time analytics and metadata queries on a Pinot cluster.

It allows you to
- List tables, segments, and schema info from Pinot
- Execute read-only SQL queries
- View index/column-level metadata
- Designed to assist business users via Claude integration
- and much more.

## Features

- Every tool advertises typed input and output JSON Schemas, MCP risk annotations,
  and failure-recovery guidance for agent planning.
- Large query, table, segment-name, and segment-metadata responses use bounded
  pages with continuation metadata instead of returning unbounded agent context.
- Read-only SQL is parsed and enforced before execution; validation, permission,
  and transient connectivity errors are surfaced as actionable MCP errors.
- Every mutating tool supports `dry_run`; always preview the exact target and
  payload before applying. Applying requires the preview's short-lived, one-time
  `confirmation_token`, including for table-filter reloads. A preview is not a
  guarantee that Pinot will accept the later write.
- Single-purpose schema and table-config inspection tools avoid ambiguous combined
  operations: use `get_schema` and `get_table_config` independently.
- An optional [semantic layer](docs/semantic-layer.md) lets the owner of a table define
  its metrics once. Agents then ask for them by name, and every result says whether it
  is whole.

## MCP Tool Contract

Tool names are case-sensitive and use underscores. Version 4 renamed four tools
to make every operation verb-first; clients using the former noun-first names must
update their calls.

| Tool | Purpose |
|---|---|
| `test_connection` | Diagnose broker, controller, and query connectivity. |
| `list_tables` | List visible Pinot table names. |
| `get_schema` | Get one table's column schema. |
| `get_table_config` | Get one table's indexing and ingestion configuration. |
| `get_table_size` | Get reported and estimated storage size for one table. |
| `list_segments` | List exact segment names for one table. |
| `list_segment_metadata` | Page through metadata for a table's segments. |
| `get_segment_index_metadata` | Inspect per-column indexes for one exact segment. |
| `read_query` | Run one read-only Pinot SQL query. |
| `find_metrics` / `describe_dataset` | Find defined metrics and read their definitions. Needs [semantic models](docs/semantic-layer.md). |
| `lookup_values` | Check how a value is stored, or list the values of a dimension. Needs semantic models. |
| `query_metrics` / `run_verified_query` | Compute defined metrics, or run a query that the data's owner has checked. Needs semantic models. |
| `begin_investigation` / `query_incident` | Open and query an opt-in scoped evidence run. |
| `get_trace` / `finish_investigation` | Fetch recorded span edges and close with citations. |
| `create_schema` / `update_schema` | Preview or apply schema changes. |
| `create_table_config` / `update_table_config` | Preview or apply table-config changes. |
| `reload_table_filters` | Preview or apply the configured table-filter YAML. |

For every schema, table-config, or table-filter change, first call the same tool
with `dry_run=true`, present the preview to the user, and call it with
`dry_run=false` and the preview's one-time `confirmation_token` only after
confirmation. Editing a table-filter file after preview invalidates its token.
Pinot performs authoritative validation during table/schema apply calls, so a
write can still fail after a successful preview.

<a href="https://glama.ai/mcp/servers/@startreedata/mcp-pinot">
  <img width="380" height="200" src="https://glama.ai/mcp/servers/@startreedata/mcp-pinot/badge" alt="StarTree Server for Apache Pinot MCP server" />
</a>

## Per-query options

Pass `query_options` to configure one `read_query` call. Each field is optional.

| Field | Type | Behavior |
|---|---|---|
| `use_multi_stage_engine` | Boolean | Requests the multi-stage engine with `true` or the single-stage engine with `false`. This overrides `PINOT_USE_MSQE` for this call. |
| `auto_rewrite_aggregation_type` | Boolean | On Apache Pinot 1.5.0 and later, controls automatic aggregation type rewriting, such as for `MIN` or `MAX` on strings. |
| `num_groups_limit` | Integer | Overrides the Broker's `GROUP BY` group limit for this call. Accepts `1` through `1000001`, inclusive. When omitted, Pinot uses its configured default. |

Only these option names and types are accepted. SQL `OPTION(...)` clauses
and `SET` statements remain blocked. Query timeouts, row limits, and table
access rules still apply.

```json
{
  "query": "SELECT MIN(hostname) FROM events",
  "query_options": {"auto_rewrite_aggregation_type": true}
}
```

### Per-query group limit

Higher group limits can increase Pinot's memory usage, even when the SQL
`LIMIT` is small.

```json
{
  "query": "SELECT service, COUNT(*) FROM events GROUP BY service ORDER BY service LIMIT 10",
  "query_options": {"num_groups_limit": 1000001}
}
```

## Query execution evidence

`read_query` returns a `verdict` before the rows. It says whether they are the whole
answer to the query, and `next_step` says what to do when they are not:

| `status` | Meaning | `reason` |
|----------|---------|----------|
| `complete` | Pinot finished the query and no rows follow this page. | `null` |
| `truncated` | More rows exist or can exist. If totals can be wrong too, `next_step` says so. | `MORE_ROWS`, `QUERY_LIMIT_REACHED` |
| `partial` | Rows can be missing and totals can be wrong. | `EXECUTION_LIMIT_REACHED`, `SERVERS_MISSING`, `PARTIAL_RESPONSE`, `OFFSET_IGNORED`, `GROUP_TRIMMING` |
| `unknown` | The response does not show whether the answer is whole. | `EVIDENCE_MISSING`, `GROUP_TRIMMING` |

`OFFSET_IGNORED` is about an `OFFSET` in the SQL, which the single-stage engine often
ignores. Use the tool's own `offset` to page.

`GROUP_TRIMMING` is mostly about `GROUP BY` on the single-stage engine, where each
server can drop groups before the broker adds up their totals. Pinot does not always
report that, so the verdict also looks at the query. Ordering by all the `GROUP BY`
columns avoids this, because each server then keeps the groups that come first.
Totals can be wrong without `ORDER BY` or with `GAPFILL`. With Pinot's default
settings, sorting by a total or filtering with `HAVING` can also lose groups when there
are more than 5,000.

The evidence behind the verdict is in `metadata`. For example,
`{"query":"SELECT service, count(*) FROM events GROUP BY service ORDER BY service","limit":20}`
returns `metadata.completeness` as `complete`, `partial`, or `unknown`, along with
native server counts, query ID, query SHA-256, and bounded execution statistics.
Missing `resultTable` or required execution flags remains `unknown`. A partial
server response or group limit remains `partial`; an empty page is not proof of
healthy telemetry. Native `complete` describes this bounded SQL execution, not
coverage of the incident window or the entire dataset. `row_limit_reached` is
separate from execution completeness and paging.

Pinot runs the statement as it was written. The server makes only two edits: it
removes comments, which includes optimizer hints, and it adds the outer `LIMIT` or
lowers it to what the page needs. Functions from other databases are not translated,
so use the names that Pinot has, such as `COALESCE` instead of `IFNULL`. The check that
the statement is one `SELECT` does not know every form that Pinot accepts, and its
error says where it stopped.

A `complete` verdict is about missing rows and groups, not about SQL that Pinot reads
in its own way. For example, `COUNT(CASE WHEN x THEN 1 END)` counts every row on the
single-stage engine. The description of `read_query` warns about the common cases. When
a query groups by two or more expressions, the server also adds the query option
`sortAggregateLimitThreshold`, because Pinot 1.5.0 to 1.6.1 can mix up those groups.

The MCP query path uses `pinotdb>=9.2.1` for the HTTP session and for decoding.
The SDK exposes full structured `query_statistics`;
MCP projects bounded counters and safe execution evidence into the tool response.
The path submits once and does not switch transports after an ambiguous failure.
Its unique `clientQueryId` and `applicationName=mcp-pinot` support optional
correlation with query history or broker logs when available. Python integrations can
call `execute_query_with_metadata(..., timeout_seconds=5)` to bound native and
HTTP timeouts without modifying shared configuration. HTTP timeouts are
inactivity limits; late results are rejected, but this is not native cancellation.

When available, native numeric errors from the Broker appear as
`broker_error_codes` in the JSON tool error, for example `[700]`. They also decide
the MCP `code` for native query failures. An unexplained HTTP 500 remains retryable.
`PINOT_TIMEOUT`, `PINOT_SERVER_ERROR`, `PINOT_RATE_LIMITED`,
`PINOT_RESOURCE_LIMIT`, and `PINOT_PERMISSION_DENIED` mean that Pinot could not finish
the query or refused to run it. `INVALID_INPUT` means that it did not accept the SQL,
or on the multi-stage engine that a server can be down. `recovery_steps` says what to
do. The tool returns its own sanitized message.

Tool results, including tool errors, include timing evidence in the standard
MCP response `_meta["io.github.startreedata/mcp-pinot"]`. Existing tool data and
output schemas are preserved. For example, this response metadata fragment
requires no log access:

```json
{
  "_meta": {
    "io.github.startreedata/mcp-pinot": {
      "request_id": "38cb1444b20c446a96bc272531f34518",
      "status": "success",
      "admitted": true,
      "queue_wait_ms": 12,
      "execution_ms": 84,
      "duration_ms": 97
    }
  }
}
```

MCP rate-limit protocol errors preserve their JSON-RPC code and message and carry
the same envelope in `error.data._meta["io.github.startreedata/mcp-pinot"]`.
Other transport/protocol failures or cancellation may not produce a tool result.

With `MCP_TRANSPORT=http` on the default port 8080, a FastMCP Python client reads
wire `_meta` through `result.meta`. `call_tool_mcp` also returns tool errors:

```python
from fastmcp import Client


async def read_timing():
    async with Client("http://localhost:8080/mcp") as client:
        result = await client.call_tool_mcp("read_query", {"query": "SELECT 1"})
        return result.meta["io.github.startreedata/mcp-pinot"]
```

Orchestrators should read `.meta` and forward this evidence to the agent when the
host does not automatically surface protocol metadata.

`queue_wait_ms` measures only waiting for the MCP concurrency semaphore.
`execution_ms` measures the admitted MCP tool pipeline, including SDK HTTP work
and validation; `admitted=false` means that pipeline never started. `duration_ms`
covers the server's tool invocation, including admission checks, and excludes
model reasoning and client delivery. `status` is `success` or `error` for the MCP
outcome; for `read_query`, separately inspect `verdict`.

An agent can use `queue_wait_ms` to identify MCP admission delay, then inspect
`read_query`'s `metadata.native_stats.timeUsedMs` for Pinot's native query duration
when present. Native query time overlaps `execution_ms`; their different timer
boundaries do not support exact network-overhead subtraction. The shared
`request_id` also appears in query metadata and native `clientQueryId`, enabling
optional history/log correlation when more context is needed.

Response timing metadata contains no secrets, principal identifiers, tool
arguments, SQL, or rows. Audit logs record the same timings with hashed principal
identifiers. `MCP_MAX_RESPONSE_BYTES` limits the tool payload before this bounded
timing envelope is added; it excludes the added observability metadata.
Cancellation is audit-only when no response is returned and does not prove that
Pinot execution stopped.

## Semantic layer

An agent that writes SQL gets some numbers wrong without any error: it averages the
default that Pinot stores for a missing value, forgets to leave out test traffic, or takes
the first rows for a total. A semantic model says once what the numbers of a table mean.
The server then writes the SQL for a metric, checks the request against limits, and says
whether the result is whole.

```bash
mcp-pinot semantic init my_table --output models/my_table.yaml  # write a draft
mcp-pinot semantic validate models                              # try all of it on Pinot
mcp-pinot --semantic-models models                              # serve approved models
```

The tools `find_metrics`, `describe_dataset`, `lookup_values`, `query_metrics` and
`run_verified_query` appear only when the server has a model. See the
[guide](docs/semantic-layer.md) and the
[example model](examples/semantic_models/airline_stats.yaml) of the Pinot quickstart.

### Run the agent profile

For an internal agent, start with the [agent profile](docs/agent-profile.md).
It exposes `whoami` and the five semantic tools. A separate policy can grant
`read_query`. Review [column permissions](docs/column-governance.md) before
granting SQL access. For a tenant deployment, use [tenant mode](docs/tenant-mode.md)
with OAuth, a dedicated read-only credential per tenant and
[verified broker endpoints](docs/tenant-proof.md). Tenants have no SQL tool.

Run these commands from the checkout against Pinot's batch QuickStart.

```bash
mcp-pinot semantic sync examples/semantic_models --lock airline.lock
mcp-pinot semantic drift examples/semantic_models --lock airline.lock
mcp-pinot semantic eval examples/semantic_models examples/semantic_eval/airline_stats.json
mcp-pinot --semantic-models examples/semantic_models --semantic-lock airline.lock --agent-profile
```

Call `whoami`, then call `query_metrics` with this request.

```json
{"dataset":"airline_stats","metrics":["total_flights"],"time":{"last":7,"unit":"day"}}
```

On the Pinot 1.5.1 fixture, expect `status: complete` and `rows: [[2157]]`.
Pass back the returned `as_of` within ten minutes to reuse the time bounds.
Check the [answer contract](docs/agent-answers.md) before quoting a number.
See [managing models](docs/semantic-lifecycle.md) for lock review and
[operations](docs/semantic-operations.md) for hourly drift checks and distributed
query comparisons. To test a change, start with the [140 synthetic questions](docs/semantic-benchmark.md).
Use the [local model runner](docs/semantic-runner.md) to collect tool calls and
answers for the [six-arm study](docs/semantic-experiment.md). Run the
[two-server checks](docs/semantic-conformance.md) on a disposable cluster.

## Incident evidence

Incident tools are disabled until the server starts with `--incident-profiles`.
See [the incident evidence guide](docs/incident-evidence.md) and
[example profile](examples/incident-profiles.example.json) for configuration and a
workflow using `begin_investigation`, `query_incident`, optional `get_trace`, and
`finish_investigation`. Evidence queries expose the same response `_meta` timings
and native request IDs when reported; log access is optional. Runs are
owner-bound and budgeted; complete execution still leaves root-cause hypotheses
and dataset coverage unvalidated. This first version uses bounded in-memory state
in one process.

## Pinot MCP in Action

See Pinot MCP in action below:

### Fetching Metadata
![Pinot MCP fetching metadata](assets/pinot-mcp-in-action.png)

### Fetching Data, followed by analysis

Prompt:
Can you do a histogram plot on the GitHub events against time
![Pinot MCP fetching data and analyzing table](assets/github-events-analysis.png)

### Sample Prompts
Once Claude is running, click the hammer 🛠️ icon and try these prompts:

- Can you help me analyse my data in Pinot? Use the Pinot tool and look at the list of tables to begin with.
- Can you do a histogram plot on the GitHub events against time


## Quick Start

### Prerequisites

#### Install uv (if not already installed)
[uv](https://github.com/astral-sh/uv) is a fast Python package installer and resolver, written in Rust. It's designed to be a drop-in replacement for pip with significantly better performance.

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh

# Reload your bashrc/zshrc to take effect. Alternatively, restart your terminal
# source ~/.bashrc
```


### Installation
```bash
# Clone the repository
git clone https://github.com/startreedata/mcp-pinot.git
cd mcp-pinot
uv pip install -e . # Install dependencies

# For development dependencies (including testing tools), use:
# uv pip install -e .[dev] 
```

### Configure Pinot Cluster
The MCP server expects a uvicorn config style `.env` file in the root directory to configure the Pinot cluster connection. This repo includes a sample `.env.example` file that assumes a pinot quickstart setup.
```bash
mv .env.example .env
```

## Configuration Reference

The server loads configuration from environment variables and from a `.env` file
found from the current working directory. Process environment variables take
precedence over `.env`, so deployment-time settings cannot be silently replaced
by a checked-out file.

### Common Profiles

| Use case | Required settings | Notes |
|---|---|---|
| Claude Desktop | `MCP_TRANSPORT=stdio` | Default and recommended for local desktop use; no HTTP listener is started. |
| Local HTTP | `MCP_TRANSPORT=http`, `MCP_HOST=127.0.0.1` | Explicit local web profile. Accessible only from the same machine. |
| Remote HTTP/HTTPS | `MCP_TRANSPORT=http`, `MCP_HOST=0.0.0.0`, `MCP_ALLOWED_HOSTS=<host[:port]>`, `AUTH_PROVIDER=oauth`\|`static`\|`oauth+static` | The server refuses non-loopback HTTP/HTTPS binds unless an auth provider is active, and a wildcard bind requires an explicit Host allowlist. Use `oauth+static` to serve interactive users and one trusted backend at once. Use TLS directly or an authenticated reverse proxy. |
| Helm exposure | `service.enabled=true`, `mcp.host=0.0.0.0`, `mcp.oauth.enabled=true` | Helm defaults are local-only and render no Service unless exposure is explicitly enabled. |

### Pinot Connection

| Variable | Default | Description |
|---|---|---|
| `PINOT_CONTROLLER_URL` | `http://localhost:9000` | Pinot controller endpoint used for metadata and table/schema operations. |
| `PINOT_BROKER_URL` | `http://localhost:8000` | Pinot broker endpoint used for SQL queries. |
| `PINOT_BROKER_HOST` | Parsed from `PINOT_BROKER_URL` | Optional host override for the broker connection. |
| `PINOT_BROKER_PORT` | Parsed from `PINOT_BROKER_URL` | Optional port override for the broker connection. |
| `PINOT_BROKER_SCHEME` | Parsed from `PINOT_BROKER_URL` | Optional scheme override, usually `http` or `https`. |
| `PINOT_USERNAME` / `PINOT_PASSWORD` | unset | Basic authentication for Pinot. |
| `PINOT_TOKEN` | unset | Bearer or raw token for Pinot; takes precedence over `PINOT_TOKEN_FILENAME`. |
| `PINOT_TOKEN_FILENAME` | unset | File containing a Pinot token: one line of printable ASCII, with or without a `Bearer ` prefix. The file is re-read as requests are made, so rotated tokens such as projected Kubernetes service account tokens are picked up. If the file cannot be used at startup (missing, empty, unreadable, or invalid), the server logs a warning and runs without token auth until it is restarted. If that happens later, the last token read stays in use and the failure is logged once, not on every request. |
| `PINOT_DATABASE` | empty | Optional database header for multi-database Pinot deployments. |
| `PINOT_USE_MSQE` | `false` | Enables the Pinot multi-stage query engine option by default. `read_query` can override this per request. |
| `PINOT_REQUEST_TIMEOUT` | `60` | HTTP request timeout in seconds. |
| `PINOT_CONNECTION_TIMEOUT` | `60` | HTTP connection timeout in seconds. |
| `PINOT_QUERY_TIMEOUT` | `60` | SQL query timeout in seconds. |

### MCP Server

| Variable | Default | Description |
|---|---|---|
| `MCP_TRANSPORT` | `stdio` | Transport mode. Use `stdio` for desktop clients and `http` for Streamable HTTP clients. |
| `MCP_HOST` | `127.0.0.1` | HTTP bind host. Set `0.0.0.0` only with an auth provider enabled. |
| `MCP_PORT` | `8080` | HTTP listen port. |
| `MCP_PATH` | `/mcp` | MCP HTTP path. |
| `MCP_ALLOWED_HOSTS` | exact host[:port] of a concrete bind | Comma-separated Host authorities accepted at the MCP endpoint. A wildcard bind (`0.0.0.0`, `::`) has no inferable public authority, so it defaults to empty and **the server exits at startup** until you list the names clients use, e.g. `mcp.example.com,mcp.example.com:443`. |
| `MCP_ALLOWED_ORIGINS` | unset | Comma-separated browser `Origin` values accepted. Empty rejects requests that send `Origin` while still allowing clients that omit it. |
| `MCP_SSL_KEYFILE` | unset | TLS private key path. Requires `MCP_SSL_CERTFILE`. |
| `MCP_SSL_CERTFILE` | unset | TLS certificate path. Requires `MCP_SSL_KEYFILE`. |
| `MCP_LOG_LEVEL` | `INFO` | Application log level: `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL`. Logs go to stderr so STDIO protocol output remains valid. |
| `MCP_RATE_LIMIT_RPS` / `MCP_RATE_LIMIT_BURST` | `10` / `20` | Per-principal (authenticated) or per-peer (loopback HTTP) tool-call rate and burst limits. |
| `MCP_RATE_LIMIT_MAX_CLIENTS` | `10000` | Maximum in-memory client buckets; least-recently-used buckets are evicted. |
| `MCP_RATE_LIMIT_IDLE_TTL_SECONDS` | `600` | Idle time before a rate-limit bucket can be evicted. |
| `MCP_CONFIRMATION_TTL_SECONDS` | `300` | Confirmation-token lifetime, constrained to 30–3600 seconds. Tokens are process-bound and intentionally fail after restart. |
| `MCP_AGENT_PROFILE` | unset | Use `default` or a path to an [internal agent policy](docs/agent-profile.md). The CLI flag takes precedence. |
| `MCP_SEMANTIC_MODELS` | unset | Semantic model file, or a folder of them, read once at startup. The option `--semantic-models` takes precedence. See the [semantic layer guide](docs/semantic-layer.md). |

### Authentication

An auth provider is required before binding HTTP or HTTPS to a non-loopback host.

| Variable | Default | Description |
|---|---|---|
| `AUTH_PROVIDER` | unset | Active auth provider: `none` (default), `oauth`, `static`, or `oauth+static`. Some provider is required before a non-loopback bind. |
| | | `oauth+static` accepts both an OIDC login and the shared token on one deployment — the usual hosted case, where people use a browser and one trusted backend cannot. Either spelling works; the shared secret is checked first, and each credential keeps its own scopes (`MCP_STATIC_SCOPES` vs `OAUTH_GRANTED_SCOPES`). |
| `MCP_STATIC_TOKEN` | empty | Shared bearer secret for `AUTH_PROVIDER=static` — a service-to-service caller sends it as `Authorization: Bearer <token>`. Required when the static provider is active. |
| `MCP_STATIC_SCOPES` | `pinot:read pinot:write pinot:admin` | Space- or comma-separated scopes granted to the static principal. Use `pinot:read` for a read-only service. |
| `OAUTH_ENABLED` | `false` | Legacy flag; `true` is equivalent to `AUTH_PROVIDER=oauth`. Enables OAuth authentication. |
| `OAUTH_CLIENT_ID` | empty | OAuth client ID. |
| `OAUTH_CLIENT_SECRET` | empty | OAuth client secret. |
| `OAUTH_BASE_URL` | `http://localhost:8080` | Public base URL for this MCP server. |
| `OAUTH_AUTHORIZATION_ENDPOINT` | empty | Upstream authorization endpoint. |
| `OAUTH_TOKEN_ENDPOINT` | empty | Upstream token endpoint. |
| `OAUTH_JWKS_URI` | empty | JWKS URI used for token verification. |
| `OAUTH_ISSUER` | empty | Expected token issuer. |
| `OAUTH_AUDIENCE` | canonical MCP resource URI | Audience tokens are validated against. Defaults to `OAUTH_BASE_URL` (without a trailing slash) plus `MCP_PATH`, which is what RFC 9728 metadata advertises. Set it explicitly when the provider issues a different `aud` — many (Dex among them) set it to the client ID; the server logs a warning and honours your value. |
| `OAUTH_GRANTED_SCOPES` | `pinot:read pinot:write pinot:admin` | Pinot scopes granted to every principal this provider authenticates, unioned onto the scopes the token already carries. Needed because general-purpose OIDC providers issue a fixed scope catalog and cannot mint `pinot:*`, so without a grant every tool call from a valid user would be denied. Set to `pinot:read` for a read-only deployment. |
| `OAUTH_EXTRA_AUTH_PARAMS` | unset | Optional JSON object with additional authorization parameters. |

### Table Filtering

| Variable | Default | Description |
|---|---|---|
| `PINOT_TABLE_FILTER_FILE` | unset | YAML file with `included_tables` glob patterns. If configured and missing, startup fails. |

See [SECURITY.md](SECURITY.md) for the production exposure checklist and
vulnerability reporting process.

### Configure Table Filtering (Optional)

> ⚠️ **Security Note:** For production access control, use [Pinot's native table-level ACLs](https://docs.pinot.apache.org/operators/operating-pinot/access-control) (available since Pinot 0.8.0+). Table filtering in this MCP server is a convenience feature for organizing tables and improving UX, not a security boundary. It uses best-effort SQL parsing and should not be relied upon for security.

Table filtering allows you to control which Pinot tables are visible through the MCP server. This is useful for:
- **Reduce Cognitive Load**: Focus on relevant tables when your Pinot cluster has hundreds or thousands of tables
- **Multi-Tenancy UX**: Run multiple MCP server instances against the same Pinot cluster, each showing different table subsets for different teams or use cases
- **Environment Separation**: Deploy different MCP server instances (dev, staging, prod) that show only environment-specific tables
- **Hide System Tables**: Filter out internal, test, or deprecated tables from end-user view

When table filtering is enabled, **all table operations** are filtered to show only the configured tables.

#### What Gets Filtered

Table filtering applies across **all MCP operations**:

1. **Table Listing** - Only configured tables appear in table lists
2. **Query Execution** - SQL queries are checked to ensure all referenced tables (in FROM, JOIN, subqueries, CTEs, function arguments, etc.) match the configured patterns
3. **Table Operations** - Direct table access operations filter by table name:
   - Get table details, size, and metadata
   - Get table segments and segment metadata
   - Get index/column details
   - Get/update table configurations
4. **Schema Operations** - Schema operations filter by schema name:
   - Get/create/update schemas
   - Create table configurations

#### Setup
Copy the example configuration file:
```bash
cp table_filters.yaml.example table_filters.yaml
```

Edit `table_filters.yaml` to specify which tables to include:
```yaml
included_tables:
  - production_*        # All tables starting with "production_"
  - analytics_events    # Specific table name
  - metrics_*          # All tables starting with "metrics_"
```

Configure the filter file path in your `.env`:
```bash
PINOT_TABLE_FILTER_FILE=table_filters.yaml
```

#### Pattern Matching
The filter supports glob-style patterns using standard Unix filename pattern matching:
- `exact_table_name` - Matches exactly this table
- `prefix_*` - Matches all tables starting with "prefix_"
- `*_suffix` - Matches all tables ending with "_suffix"
- `*pattern*` - Matches all tables containing "pattern"
- `sharded_table_?` - Matches tables with exactly one character after the underscore (e.g., `sharded_table_1`, `sharded_table_a`)

For the server's own database (`PINOT_DATABASE`, or `default` if unset), a pattern like `events` matches both bare and qualified table names. For another database, match the full name with a pattern like `other.events` or `other.*`. Only patterns that start with `*` match tables in every database.

#### Query Filtering
When filtering is enabled, SQL queries are checked before execution:

- **Supported SQL Features**: FROM clauses, JOIN clauses (INNER, LEFT, RIGHT, OUTER, CROSS), subqueries, CTEs (WITH), and comma-separated table lists
- **Quoted Identifiers**: Supports double-quoted (`"table name"`) table names
- **Function arguments** — The filter also checks tables read by functions such as `LOOKUP` and `IN_SUBQUERY`. Pass the table name or query as a single-quoted string. The filter treats `LOOKUP('users', ...)` as a reference to `default.users` even when `PINOT_DATABASE` names a different database.
- **Comments and options** — The server removes comments from the outer SQL before checking it. Omit comments and `OPTION(...)` from queries and filters passed as strings.

**Example filtered query:**
```sql
SELECT * FROM allowed_table
JOIN other_table ON allowed_table.id = other_table.id
```
**Error:** `Query references unauthorized tables: other_table. Allowed tables: allowed_table, prod_*`

#### Configuration Features

**Fail-Fast Validation:**
- ⚠️ If `PINOT_TABLE_FILTER_FILE` is configured but the file doesn't exist, the server will **fail to start** with a `FileNotFoundError`
- This prevents accidentally showing all tables due to misconfiguration
- Empty filter files or missing `included_tables` key will show all tables (no filtering)

**Comprehensive Filtering:**
- All MCP tools that access tables apply filtering before execution
- Consistent filtering across all table access points
- Clear error messages indicate which tables don't match the configured patterns

#### Disabling Table Filtering

To disable table filtering, either:
1. Remove the `PINOT_TABLE_FILTER_FILE` environment variable, or
2. Don't configure it in your `.env` file

When not configured, all tables in the Pinot cluster are visible.

When a filter file supplies both `allow_all: true` and a non-empty
`included_tables`, the explicit allow-list takes precedence and the server logs a
warning. Applying a reload requires the token from an unchanged dry-run candidate.

### Read-only Query Enforcement

The `read_query` tool always validates SQL before forwarding it to Pinot. It
accepts one statement only, and that statement must be a read-only `SELECT` or
`WITH ... SELECT` query. SQL comments are stripped, semicolon-stacked statements
are rejected, and write/DDL/admin keywords are blocked.

### Configure OAuth Authentication (Optional)
To enable OAuth authentication, set the following environment variables in your `.env` file:

**Required variables (when `OAUTH_ENABLED=true`):**
- `OAUTH_CLIENT_ID`: OAuth client ID
- `OAUTH_CLIENT_SECRET`: OAuth client secret
- `OAUTH_BASE_URL`: Your MCP server base URL
- `OAUTH_AUTHORIZATION_ENDPOINT`: OAuth authorization endpoint URL
- `OAUTH_TOKEN_ENDPOINT`: OAuth token endpoint URL
- `OAUTH_JWKS_URI`: JSON Web Key Set URI for token verification
- `OAUTH_ISSUER`: Token issuer identifier

**Optional variables:**
- `OAUTH_AUDIENCE`: audience tokens are validated against. Defaults to the canonical MCP resource URI (`OAUTH_BASE_URL` + `MCP_PATH`). Set it when your provider issues a different `aud` — for example an IdP that puts the client ID there.
- `OAUTH_GRANTED_SCOPES`: Pinot scopes granted to authenticated principals (default all three). Use `pinot:read` to make the deployment read-only for every OIDC caller.
- `OAUTH_REQUIRED_SCOPES`: baseline scopes an access token must already carry (default: none enforced).
- `OAUTH_EXTRA_AUTH_PARAMS`: Additional authorization parameters as JSON object (e.g., `{"scope": "openid profile"}`)

Tool-level authorization uses `pinot:read` / `pinot:write` / `pinot:admin`. General-purpose OIDC providers issue a fixed scope catalog and cannot mint resource scopes like these, so `OAUTH_GRANTED_SCOPES` is what makes an authenticated user able to call anything — narrow it rather than leaving tools ungated.

Example configuration:
```bash
OAUTH_ENABLED=true
OAUTH_CLIENT_ID=client-id
OAUTH_CLIENT_SECRET=client-secret
OAUTH_BASE_URL=http://localhost:8000
OAUTH_AUTHORIZATION_ENDPOINT=https://example.com/oauth/authorize
OAUTH_TOKEN_ENDPOINT=https://example.com/oauth/token
OAUTH_JWKS_URI=https://example.com/.well-known/jwks.json
OAUTH_ISSUER=https://example.com
OAUTH_AUDIENCE=http://localhost:8000/mcp
OAUTH_EXTRA_AUTH_PARAMS={"scope": "openid profile"}
```

### Run the server

```bash
uv --directory . run mcp_pinot/server.py
```
You should see logs indicating that the server is running.

> Security notes:
> - STDIO is the default. When HTTP is selected it binds to `127.0.0.1`; set `MCP_HOST=0.0.0.0` only with OAuth or static-token authentication plus TLS or an authenticated reverse proxy.
> - The server refuses to start when HTTP is bound to a non-loopback host without an auth provider (`AUTH_PROVIDER=oauth` or `static`, or the legacy `OAUTH_ENABLED=true`).
> - `read_query` enforces a single read-only SQL statement before execution. This is a guardrail, not a replacement for Pinot authentication and authorization.
> - The supported `mcp[cli]` dependency includes DNS rebinding protections for the Streamable HTTP server.
> - Confirmation replay state and rate-limit buckets are process-local. Run exactly one server process/Helm replica. The chart rejects `replicas != 1`; horizontal scaling requires a shared state-store implementation.
> - `/readyz` reports MCP process readiness, not Pinot cluster health. Use `test_connection` to diagnose Pinot dependencies.

### Launch Pinot Quickstart (Optional)

Start Pinot QuickStart using docker:

```bash
docker run --name pinot-quickstart -p 2123:2123 -p 9000:9000 -p 8000:8000 -d apachepinot/pinot:1.5.1 QuickStart -type batch
```

Query MCP Server

```bash
uv --directory . run examples/example_client.py
```

This quickstart just checks all the tools and queries the airlineStats table.

## Claude Desktop Integration

### Open Claude's config file
```bash
vi ~/Library/Application\ Support/Claude/claude_desktop_config.json
```

### Add an MCP server entry
```json
{
  "mcpServers": {
      "pinot_mcp": {
          "command": "/path/to/uv",
          "args": [
              "--directory",
              "/path/to/mcp-pinot-repo",
              "run",
              "mcp_pinot/server.py"
          ],
          "env": {
            // You can also include your .env config here
          }
      }
  }
}
```
Replace `/path/to/uv` with the absolute path to the uv command, you can run `which uv` to figure it out.

Replace `/path/to/mcp-pinot` with the absolute path to the folder where you cloned this repo.

Note: you must use stdio transport when running your server to use with Claude desktop.

You could also configure environment variables here instead of the `.env` file, in case you want to connect to multiple pinot clusters as MCP servers.

### Restart Claude Desktop

Claude will now auto-launch the MCP server on startup and recognize the new Pinot-based tools.

## Using the MCP Bundle

The release workflow publishes a Claude Desktop MCP Bundle (`.mcpb`). Its UV
runtime installs the locked dependencies for the user's platform, so one small
bundle works across macOS, Linux, and Windows. To build one locally:

```bash
npm install -g @anthropic-ai/mcpb@2.1.2
mcpb validate manifest.json
mcpb pack
```

Open the resulting `.mcpb` file to install it in Claude Desktop.

## Security and Vulnerability Reporting

See [SECURITY.md](SECURITY.md) for vulnerability reporting instructions,
security categories, and the checklist for safely exposing the MCP HTTP
endpoint.

## Developer

- MCP tool definitions live in `mcp_pinot/server.py`; Pinot HTTP/DB operations
  live in `mcp_pinot/pinot_client.py`.
- The semantic layer lives in `mcp_pinot/semantic`. The docstring of its `__init__.py`
  says how the modules fit together.
- See [MCP SDK compatibility and migration](docs/mcp-compatibility.md) for the
  dependency policy, SDK 2 integration changes, validation, and rollback.

### Build
Build the project with

```bash
uv sync --frozen
```

### Test
Test the repo with:
```bash
uv run pytest --cov=mcp_pinot
```

### Build the Docker image
```bash
docker build -t mcp-pinot .
```

### Run the container
```bash
docker run --rm -i -v "$(pwd)/.env:/app/config/.env:ro" mcp-pinot
```

This uses the default STDIO transport. For HTTP/Kubernetes deployments, configure
an inbound auth provider before binding to a non-loopback address; see the
configuration and Helm sections above.
