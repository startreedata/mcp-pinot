# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [6.7.0] - 2026-12-30

### Changed

- Empty sums now return null by default. Set `on_empty: zero` when no matches
  should count as zero. Counts still return zero. The synthetic benchmark
  pins its order sums explicitly in corpus 1.2.1.
- Grouping now stops when missing dimension values can merge with real defaults.
  Filter out missing rows or set `missing: keep` on the dimension to combine them.
  See [null handling](docs/semantic-conformance.md).
- The real-agent baseline and binding plans require saved transcripts.
  Incomplete trials stay out of the decision. [Study instructions](docs/semantic-experiment.md)

### Added

- [Confirm a total](examples/trusted_total.py) from a form and check the metric,
  filters and dates independently. Optional [scope review](docs/semantic-runner.md)
  keeps the first draft and marks assisted runs as simulated.
- Use [replay age limits](docs/semantic-lifecycle.md) to hold back unverified or
  overdue answers. [Share a signing key](docs/agent-profile.md) to reuse semantic
  time anchors across replicas. Both options are off by default.
- [Migration diagnostics](docs/semantic-migration.md) identify decisions model owners
  must make before serving proposal-format models.

### Fixed

- Read-only SQL accepts Pinot `BIG_DECIMAL` cast targets and still allows columns
  with the same name.

## [6.6.1] - 2026-12-29

### Security

- Pin FastMCP to 4.2.11 for upstream security fixes ([#291](https://github.com/startreedata/mcp-pinot/pull/291)).

### Changed

- Update the frozen environment to pinotdb 10.0.3, httpx2 and httpcore2 2.18.2,
  and rpds-py 2026.12.2.

## [6.6.0] - 2026-12-28

### Added

- Hosts that know what the user wants can have one total written from trusted intent
  with [total_reply](docs/agent-answers.md#one-total-written-by-the-host), including
  filters and relative periods. It keeps to the cost classes of the grant that its
  service was scoped to. `single_total` now also checks filters and zone.

### Fixed

- The experiment runner asks about one bare number that no single aggregate shows,
  about answers backed only from before the user's reply, and about prose whose stated
  total differs from its answer block. `analyze` leaves such right answers, and
  refusals that state a total, for a person to grade.
- The runner also asks about an overall total next to a list that no aggregate shows.
- `analyze` counts a definite wrong total as `silent_wrong` even if its answer block says
  `caveat: true`, takes a total and its period from the same result, and can check the
  period of the answer after a scripted reply.

## [6.5.0] - 2026-12-27

### Added

- Servers can share replay evidence to withhold a verified query after a wrong
  answer and restore it after a clean replay. See the [operator setup](docs/semantic-lifecycle.md#stop-wrong-answers-in-running-servers).
- `semantic validate --star-tree` checks class A predictions against verbose
  Pinot plans and results with star-trees disabled.
- The [internal experiment](docs/semantic-experiment.md) pins the legacy tools,
  separates allowed controls from the 140 scored cases and records drafts and
  answer checks. Regenerate plans for the new corpus.
- Hosts can use [single_total](docs/agent-answers.md#one-total-written-by-the-host)
  to render a complete unfiltered total for a known metric and time range.
- `scripts/semantic_author.py` prepares offline model drafts for owner review.

### Changed

- Locked servers recheck table definitions on refresh and recalculate costs when
  indexes change. Scoped views using the same client share drift verdicts.
- Internal agent rate limits follow each principal. Audit identifiers now use
  keyed pseudonyms. [Configure a stable audit key](docs/agent-profile.md) for
  correlation across restarts.

### Fixed

- Verified SQL preserves an explicit `CASE` result even when its value matches
  the missing-value marker of a column returned by another branch.

## [6.4.0] - 2026-12-27

### Added
- Agent grants and tenant bindings can narrow the model's cost classes. Audit
  records include model, metric, cost and time information when available.
  The server writes them under `mcp-pinot.audit` even when `MCP_LOG_LEVEL`
  is above `INFO`. Update filters that require the old exact logger name.
- The [benchmark](docs/semantic-benchmark.md) includes a local Pinot loader,
  independent Pulse answers and a distributed top-ten fixture. Corpus 1.1.0
  changes the plan hash. Start fresh runs with the new corpus.
- [Scheduled drift checks](docs/semantic-operations.md) distinguish a live
  example run from checks and verified answer replay on a configured target.

### Changed
- Before enabling or restarting tenant mode, provision the first canary with
  `max_rows + 1` rows in the proof window and two group values in one segment.
  See [capacity checks](docs/tenant-proof.md#prepare-the-capacity-canary).
- [Selective startup](docs/semantic-lifecycle.md#serve-the-unaffected-parts)
  can keep unaffected metrics and verified queries available. A changed table
  blocks caller SQL and tenant startup. Review and refresh locks for verified
  SQL where an output alias shadows a column used in a filter or function.

### Fixed
- A mixed star-tree and scan plan for filtered aggregates now requires
  cost class C even with an indexed predicate. Exact distinct counts also
  require C. See [cost limits](docs/semantic-limits.md).
- Verified SQL keeps decimal parameters such as `0.0` in functions like `NULLIF`
  even when the same parameter needs an integer literal in a filter.

## [6.3.0] - 2026-12-25

### Added
- Models can set column permissions and restrict value lookups. Agent grants
  can set a sensitivity ceiling.
- The experiment runner can call a local model, record tool use and grade
  follow-up answers. It keeps simulated runs separate from measured results.
- Tenant mode can verify several pinned broker endpoints. Model owners can
  opt into selective startup checks and require replay of verified queries.

### Changed
- Sketch memory estimates are stricter, so grouped percentiles and approximate
  distinct counts that ran before can now be refused with `SKETCH_STATE_EXCEEDED`.
  At the default 32 MiB, one t-digest per group now fits about 655 groups. Narrow
  the query or raise `policy.max_sketch_state_bytes`. See the
  [size estimates](docs/semantic-limits.md#sketch-size-estimates).

### Fixed
- Grouped queries now check how many values are stored, even if a model
  lists only a few. Queries over the group budget can now be refused.
- Exact distinct counts stay in cost class C even with an indexed filter.
  Governed SQL checks group and aggregate memory budgets before dispatch.
- Upsert coverage excludes replaced rows. The agent profile refuses grouping
  by multi-value dimensions to avoid counting the same row multiple times.
- Semantic validation now warns when a missing `INT` can outrank a real `LONG`
  in `GREATEST`, even if the query excludes missing values of the `LONG` column.

## [6.2.0] - 2026-12-25

### Added
- The agent profile can serve OAuth tenants using separate read-only credentials,
  mandatory row predicates and recurring broker checks. Tenant mode is opt-in.
- Models can limit predicted query costs with `policy.allowed_cost_classes`.
- Added a synthetic 140-question benchmark, a six-arm evaluation harness,
  hourly drift checks and distributed star-tree comparisons.
- The Helm chart accepts agent, tenant and model lock file paths.

### Fixed
- Exact distinct counts can double count values when a field is incorrectly marked
  `isSegmentPartitioned`. The semantic layer now refuses those counts and records
  the flag in the model lock.
- Semantic evaluation now scores equivalent integer and floating-point results
  consistently at the tolerance boundary and preserves large integer precision.

## [6.1.0] - 2026-12-24

### Added
- Use `--agent-profile` for a read-only internal agent with `whoami`, dataset grants,
  scoped SQL access, a common answer format and ten-minute time anchors.
  [Set up a profile](docs/agent-profile.md) and review the [query limits](docs/semantic-limits.md).
- Model owners can now `sync` a lock, check `drift`, `compile` a request and `eval`
  reference cases. Use `--semantic-lock` to require a matching snapshot at startup.
  The [model guide](docs/semantic-lifecycle.md) covers the commands.

### Fixed
- Semantic layer: an `as_of` after the end of the complete data is refused with
  `PARAMETER_INVALID`, whose `limit` is that end. It used to give a `complete` result for
  a later range and move `data_through` to the `as_of`, with only a notice that rows may
  be missing. This applies to `query_metrics`, `run_verified_query` and results about
  all rows. A result about all rows that counted rows after the complete data no longer
  offers an `as_of`, because it would be refused.
- Semantic layer: a model file in the syntax of the format's proposal (`psm:` instead of
  `format:`) gets one error that says how to move it, with a line for each of
  `dataset.lock`, `dataset.time.week_start`, `dataset.time.profile`, and a
  `dataset.tenant` that isn't null. A model for one tenant stays unsupported, while
  `tenant: null` only has to be left out. The guide has a new section, "Models in the
  proposal syntax".

## [6.0.0] - 2026-12-24

### Breaking Changes
- `read_query` no longer translates SQL from other databases. Spellings that Pinot
  does not have used to be replaced and are now rejected. Examples are `IFNULL`,
  `NVL`, `LEN`, `INSTR`, `POSITION(x IN y)`, `STRING_AGG`, `x::INT`, a comma before
  `FROM`, and `ILIKE` on the multi-stage engine. Use `COALESCE`, `LENGTH`, `STRPOS`
  (counts from 0, and -1 means no match), `LISTAGG`, `CAST(x AS INT)`, and
  `LOWER(x) LIKE 'a%'`. The single-stage engine cannot compare `TIMESTAMP '...'` with
  a `LONG` column or pass it to a function; use
  `FROMDATETIME('2026-01-31', 'yyyy-MM-dd')`, which is in UTC.
- `DAYOFWEEK` in `read_query` is now Pinot's own, from 1 for Monday to 7 for Sunday. It
  used to be changed to count from 1 for Sunday, so a filter that was written for that
  has to change.
- `read_query` no longer repairs text that Pinot does not accept, such as a no-break
  space between words, an unclosed `/*`, or `LIMIT 1_000`. The error says what is wrong.
- The table filter compares the database of a table too, in `read_query` and in every
  other tool. A pattern without a database covers the server's own database
  (`PINOT_DATABASE`, or Pinot's `default`). To allow a table of another database,
  include the database: `other.events` instead of `events`. Only patterns that start
  with `*` cover every database.
- On a server with a table filter, the tables that functions such as `LOOKUP` and
  `IN_SUBQUERY` read in a query have to be in it too. These functions need their table
  name or query as a plain string.

### Added
- A semantic layer. The owner of a table defines its metrics, dimensions and checked
  queries in a file, and agents ask for them by name with `find_metrics`,
  `describe_dataset`, `lookup_values`, `query_metrics` and `run_verified_query`. The
  server writes the SQL, leaves out missing values, checks the request against limits,
  and says in every result whether it is whole. The tools appear only when the server
  starts with `--semantic-models` or `MCP_SEMANTIC_MODELS`, or with `mcp.semanticModels`
  in the Helm chart. `mcp-pinot semantic init`, `validate` and `query` help to write
  models. See the [guide](docs/semantic-layer.md).
- `read_query` results start with a `verdict`: whether the rows are the whole answer
  to the query (`complete`, `truncated`, `partial`, or `unknown`), why, and what to do
  next. It also covers two cases that Pinot does not always report: `GROUP BY` queries
  whose totals can be wrong because servers dropped groups, and an `OFFSET` that the
  single-stage engine ignored. Existing fields keep their meaning.

### Changed
- Added support for pinotdb 10.x while retaining support for 9.2.1 and later
  9.x releases. Broker queries with pinotdb 10 use httpx2 and the system CA
  store by default. Custom container images need CA certificates installed.
- `read_query` sends `sqlOptionsMode=REJECT`, so Pinot 1.6 and later refuse options
  written in the SQL. Older versions ignore it.
- `read_query` tool errors follow the error codes in Pinot's response. A timeout, an
  unavailable server, a quota, a resource limit, or denied access that Pinot reported
  there used to be `INVALID_INPUT` with advice to check the SQL. They are now
  `PINOT_TIMEOUT`, `PINOT_SERVER_ERROR`, `PINOT_RATE_LIMITED`, `PINOT_RESOURCE_LIMIT`
  (new), and `PINOT_PERMISSION_DENIED`. The multi-stage engine does not say when a
  server is unavailable, so that stays `INVALID_INPUT`, with a step that tells it from
  a mistake in the SQL. HTTP 500 remains a retryable `PINOT_SERVER_ERROR` unless
  Pinot identifies the failure with a specific error code, cannot read a value, a type
  or a time unit, or reports an unsupported nested query. A query that needs the
  multi-stage engine now gets an error that says so, also when Pinot answers it with the
  result of its subquery.
- `read_query` gives Pinot slightly less time than the HTTP request has, so that Pinot
  can report a timeout itself.
- A broker that closes the connection without an answer is reported as
  `PINOT_UNAVAILABLE`, which can be retried, and no longer as `PINOT_INTERNAL_ERROR`.

### Fixed
- `read_query` runs the statement as it was written, apart from comments and the outer
  `LIMIT`. It used to print the parsed query in another SQL dialect, which changed
  results without an error: `SUBSTRING(name, 1, 3)`, `LEFT`, and `RIGHT` lost a
  character. It also broke valid Pinot SQL such as `NOW()`, `DATEDIFF`,
  `CAST(x AS FLOAT)`, `ARRAY_AGG(x, 'LONG')`, `JSON_EXTRACT_SCALAR(x, '$.k', 'INT')`,
  and `CROSS APPLY`.
- `%%` and `%(` in a string literal reach Pinot unchanged. `%%` used to arrive as `%`,
  and `%(` failed before the query was sent.
- Totals are right when `read_query` groups by two or more expressions, such as
  `MONTH(ts), DAY(ts)`, and orders by all of them. Pinot 1.5.0 to 1.6.1 can mix up
  those groups ([apache/pinot#19663](https://github.com/apache/pinot/pull/19663)), so
  these queries are sent with an option that avoids it.
- `read_query` accepts the functions `REPLACE` and `TRUNCATE`, which it used to refuse
  as keywords.
- On a server with `PINOT_DATABASE`, `list_tables` and the other table tools accept a
  filter pattern that leaves out that database. Only `read_query` did before.
- A slash at the end of `PINOT_CONTROLLER_URL` no longer makes every request to the
  controller fail with HTTP 404.

## [5.1.0]

### Added
- `read_query` accepts typed per-query options for engine selection and
  aggregation type rewriting.
- `read_query` accepts an optional, bounded `query_options.num_groups_limit`
  and forwards it to Pinot as `numGroupsLimit`.
- `read_query` tool errors include `broker_error_codes` when numeric Broker codes
  are available, alongside the existing MCP error classification and sanitized
  message.

### Changed
- Updated FastMCP from 4.1.0 to 4.2.8. The locked MCP Python SDK remains at 2.3.0.

### Fixed
- `read_query` preserves Pinot hash inputs when it applies a row limit,
  including the distinction between hex literals and explicit `TO_UTF8` calls.
  It also reports malformed SQL tokens as invalid input.
- `PINOT_TOKEN_FILENAME` is re-read as requests are made instead of only at
  startup, so rotated tokens such as projected Kubernetes service account tokens
  keep working. Previously, hosted deployments got 403 from Pinot once the startup
  token expired, about 24 hours after the pod started. A token file holding
  anything other than printable ASCII, such as a second line, is now rejected
  instead of sent; if a token was read earlier, it stays in use.

## [5.0.0] - 2026-10-11

### Breaking Changes
- Promoted v5 to a stable release with MCP Python SDK 2.3.0 and FastMCP 4.1.0.
  Python integrations upgrading from SDK 1 must use snake-case model attributes
  and the renamed `MCPError` exception. See [migration and rollout guidance](docs/mcp-compatibility.md).

### Added
- A synthetic replay example for the four incident tools, with scripted and real
  host-model modes, independent receipt scoring, and native protocol/fault checks.
- A Claude plugin, `plugins/startree-pinot`, for the Claude directory, which no
  longer accepts `.mcpb` desktop extensions. It runs `mcp-pinot-server==5.0.0` through
  `uvx`, asks for the controller and broker URLs and credentials through `userConfig`
  (tokens and passwords go to the system credential store), and adds a
  `pinot-analytics` skill for exploring tables and applying changes only after the
  user confirms.
- Tool results, including tool errors, expose request IDs, admission, and MCP
  timings in standard response `_meta`, preserving tool data and output schemas.
  Rate-limit protocol errors carry the same envelope in `error.data._meta`;
  payload-free audit events use the same IDs and timings.
- Opt-in incident evidence tools with server-owned profiles, owner-bound runs,
  monotonic deadlines, budgets, real trace span IDs, and immutable citations.
  Hypotheses and dataset coverage remain explicitly unvalidated.
- `read_query` retains native execution completeness, server counts, IDs,
  query hashes, and bounded statistics; missing metadata stays unknown.
- Optional Helm `mcp.oauth.persistence.existingClaim` retains OAuth registrations
  and token state across pod replacements using FastMCP's encrypted disk store.
- A manual **Set MCP Registry status** workflow that marks one published version
  `deleted`, `deprecated` or `active` through the repository's GitHub OIDC identity.
  The registry grants the `io.github.startreedata/*` namespace to a personal login
  only for org owners, so members could not pull a version from a laptop.

### Changed
- Upgraded the MCP Python SDK and protocol models from 2.1.1 to stable 2.3.0.
- Upgraded FastMCP from 4.0.0b5 to stable 4.1.0, including the locked
  `fastmcp-slim` runtime dependency.

### Fixed
- Raised Requests, python-dotenv and pytest minimum requirements to patched
  versions, so regular pip installs reject affected versions (#185).
- Replay scoring now requires cited evidence and treats missing cohorts as
  incomplete; live runs reject timeouts over 300 seconds and loopback load checks
  ignore ambient proxies (#184).
- Pre-release tags are no longer published to the official MCP Registry, from the
  release workflow or the manual publish workflow. The registry marks the highest
  semver as latest, so `5.0.0-beta.1` had become the default version over `4.1.0`
  for every client installing `io.github.startreedata/mcp-pinot` by name.

## [5.0.0-beta.1] - 2026-08-29

### Breaking Changes
- Upgraded the MCP Python SDK from 1.x to 2.1.1 and FastMCP from 3.x to the
  pinned 4.0.0b5 beta. Integrators importing MCP protocol models must use the SDK 2
  snake-case Python attributes and the renamed `MCPError` exception.

### Changed
- Oversized tool responses now fail with a bounded, actionable `ToolError`
  instead of being truncated into text that violates the tool's advertised
  structured output schema.
- CI now checks that the committed lockfile actually resolves MCP 2.x and
  FastMCP 4.x, preventing permissive dependency ranges from producing a false
  upgrade while the frozen artifacts remain on MCP 1.x.

## [4.1.0] - 2026-08-29

### Added
- `AUTH_PROVIDER=oauth+static` (either spelling) accepts **both** an OIDC login and
  the static shared token on one deployment. An OAuth proxy retains the interactive
  discovery/login routes while checking the shared token at the client-facing MCP
  endpoint before delegating other credentials to the OAuth flow. A hosted MCP
  normally has both kinds of caller — people with a browser and one trusted backend
  without one — and selecting a single provider forced a choice between them, with no
  clean workaround (a second deployment needs a second hostname and certificate;
  many IdPs cannot issue the client-credentials grant). Each credential keeps its own
  scopes: `MCP_STATIC_SCOPES` for the backend, `OAUTH_GRANTED_SCOPES` for people.
  Chart: `mcp.auth.provider: oauth+static`.
- `OAUTH_GRANTED_SCOPES` (default `pinot:read pinot:write pinot:admin`): Pinot
  authorization scopes granted to every principal the OAuth provider
  authenticates, unioned onto the scopes the token already carries. General-purpose
  OIDC providers issue a fixed scope catalog and cannot mint `pinot:*`, so before
  this an authenticated user's token carried no Pinot scope and every tool call was
  denied. Set to `pinot:read` for a read-only deployment.
- Chart value `mcp.oauth.grantedScopes` renders `OAUTH_GRANTED_SCOPES`, so a
  read-only OIDC deployment is expressible from Helm (`[pinot:read]`).
- Chart values `mcp.allowedHosts` / `mcp.allowedOrigins` render `MCP_ALLOWED_HOSTS`
  / `MCP_ALLOWED_ORIGINS`, and the chart now fails render when `mcp.host` is a
  wildcard bind with no Host allowlist. Without them a chart-managed deployment
  bound to 0.0.0.0 exited at startup ("Refusing to start HTTP transport without an
  exact Host allowlist") with no chart-level way to fix it; both variables were
  also undocumented.
- Helm chart auto-generates the `static` shared token when `mcp.auth.staticToken`
  is left empty (with `mcp.auth.provider=static`): a random token is minted on
  first install and persisted in the `-secrets` Secret, reused on every upgrade via
  `lookup`. Makes the static provider zero-touch per environment — operators never
  pick, paste, or distribute a token.

### Fixed
- Hybrid `oauth+static` deployments now accept the raw shared bearer token at the
  real HTTP MCP endpoint. `OAuthProxy` first validates its own client-facing JWT
  and only calls its configured verifier after swapping for the stored upstream
  token, so placing a static verifier behind the proxy made direct static requests
  return `401` even though verifier-only unit tests passed.
- `test_connection` no longer reports a healthy deployment as broken. It probed
  through the pinotdb DB-API connection, which no tool uses: against a broker whose
  response pinotdb rejects (`check_sufficient_responded`) it returned
  `connection_test`/`query_test`/`tables_test` all false while `read_query`,
  `list_tables` and the inspection tools all worked. Each check now runs
  independently through the same path as the tool it stands in for, the DB-API probe
  is reported separately as informational `dbapi_test`, and the error names which
  checks actually failed.
- Health probes follow `mcp.ssl.enabled` instead of always using `http://`, so a
  deployment that terminates TLS in the server can keep probes enabled — previously
  the probe could never succeed there and had to be turned off, leaving Kubernetes
  with no readiness signal.
- Made confirmation tokens canonical and replay-safe by keying consumption on the
  signed nonce; malformed base64url, expiry, signature tampering, cross-operation
  reuse, and string-malleated replays are rejected.
- Added the same exact-candidate confirmation-token flow to
  `reload_table_filters`, including protection against file changes between preview
  and apply.
- Bound unauthenticated loopback HTTP rate limits to the direct peer instead of a
  fresh stateless session ID, and bounded/expired the limiter cache.
- Restored application logging initialization, added the MCP Registry OCI ownership
  label, and corrected v-stripped Docker release references.
- Rejected excessive nested percent encoding, classified Pinot SQL errors as safe
  invalid input, made direct filter reloads preview-first, and replaced quadratic
  duplicate-field detection.

### Changed
- `OAUTH_AUDIENCE` is now optional and defaults to the canonical MCP resource URI
  (`OAUTH_BASE_URL` + `MCP_PATH`). A value that differs from that URI is honoured
  with a warning instead of refusing to start, because providers that set `aud` to
  the client ID cannot issue the resource URI.
- Helm intentionally supports one replica while confirmation and rate-limit state
  are process-local; rolling updates no longer overlap two server processes and the
  optional PDB defaults to `maxUnavailable: 1`.
- Static-token principals can be restricted with `MCP_STATIC_SCOPES`.
- PinotDB is bounded to the supported 9.x line and MCPB schema metadata is pinned to
  an immutable commit.

## [4.0.0] - 2026-07-22

### Breaking Changes
- Renamed four noun-first tools for unambiguous, verb-first agent discovery:
  `table_details` to `get_table_size`, `segment_list` to `list_segments`,
  `index_column_details` to `get_segment_index_metadata`, and
  `segment_metadata_details` to `list_segment_metadata`.
- Aligned package, MCP Registry, MCPB, and Helm metadata on version `4.0.0` for
  the breaking tool contract.

### Added
- Built-in `static` auth provider for service-to-service callers: set
  `AUTH_PROVIDER=static` and `MCP_STATIC_TOKEN=<shared secret>`; a trusted backend
  presents it as `Authorization: Bearer <token>`. Satisfies the non-loopback-bind
  auth requirement without a full OIDC flow. Missing/blank `MCP_STATIC_TOKEN`
  fails startup rather than booting unauthenticated.
- Bounded, deterministic pagination for `list_segment_metadata`, with a typed
  `{segments, returned_segments, total_segments, offset, has_more}` result.
- Explicit failure classification and recovery guidance in every MCP tool
  description, plus advertised Pinot identifier constraints.
- A safe preview mode for `reload_table_filters`; it now defaults to
  `dry_run=true` and requires `dry_run=false` plus the preview's confirmation token
  to apply unchanged, validated YAML.
- STDIO is now the safe default transport; HTTP must be selected explicitly.

### Removed
- The ambiguous `tableconfig_schema_details` MCP tool. Use the single-purpose
  `get_schema` and `get_table_config` tools instead.

## [3.2.0] - 2026-06-16

### Breaking Changes
- Tool results are now **structured** (typed `outputSchema` + `structuredContent`).
  The JSON text shape also changed — e.g. `read_query` returns
  `{columns, rows, row_count, total_rows, has_more}` instead of a bare array, and
  `list_tables` returns `{tables, ...}`. A JSON text block is still emitted for
  backward compatibility, but its shape differs.
- `read_query` and `list_tables` now **paginate** and default to `limit=100`
  (previously all rows/tables were returned). Use `limit`/`offset` and `has_more`.
- Tool failures now raise `ToolError` (surfaced as `isError`) instead of returning
  an `"Error: ..."` string in the success channel.

### Added
- Pluggable authentication provider system: the active provider is selected with
  `AUTH_PROVIDER` and resolved through a registry with Python entry-point
  discovery (group `mcp_pinot.auth_providers`). External or proprietary providers
  can be added without modifying the server.
- `OAUTH_SCOPES` (default `openid profile email`) controlling the scopes
  **advertised** in OAuth discovery metadata (`scopes_supported`), and a separate
  `OAUTH_REQUIRED_SCOPES` (default: none) to **enforce** scopes on access tokens.
- Structured, typed tool outputs: every tool now returns a documented output
  schema (`structuredContent`) instead of an opaque JSON string.
- MCP tool annotations (`readOnlyHint`, `destructiveHint`, `idempotentHint`) on
  all tools, and per-parameter descriptions and validation constraints.
- Pagination (`limit`/`offset` with a `has_more` flag) for `read_query` and
  `list_tables`.
- `dry_run` previews for the schema and table-config write tools.
- Server `instructions` to guide MCP clients.
- Documented output schemas for the inspection tools (`table_details`,
  `segment_list`, `index_column_details`, `segment_metadata_details`,
  `tableconfig_schema_details`, `get_schema`, `get_table_config`) via typed
  Pydantic models; declared fields are documented while extra fields are
  preserved (`extra="allow"`), so response shapes are unchanged.
- The schema/table-config write tools accept their JSON payload as a structured
  object **or** a JSON string (back-compatible).
- MCP **resources** (`pinot://tables`, `pinot://schema/{name}`,
  `pinot://table-config/{name}`) and an `explore_table` prompt.
- Pagination (`limit`/`offset` + `has_more`) for `segment_list`, and richer
  descriptions on the inspection tools clarifying when to use each.
- Repo supportability: `SUPPORT.md`, GitHub issue templates, and README status
  badges.

### Changed
- OAuth discovery now advertises a non-empty `scopes_supported`, so the
  `mcp-remote` bridge (Claude Desktop) completes the OAuth flow instead of
  refusing it. (See fastmcp#1716.)
- Tool failures now raise structured `ToolError`s with actionable messages;
  internal error details are masked (`mask_error_details=True`) to avoid leaking
  connection internals.
- OAuth construction moved behind a single `build_auth()` seam; the non-loopback
  HTTP safety check now applies to any active auth provider, not only OAuth.

### Security
- HTTP transport binds to `127.0.0.1` by default; the server refuses to start on
  a non-loopback host unless an auth provider is enabled.
- `read_query` enforces single-statement, read-only SQL (SELECT / WITH ... SELECT)
  via `sqlglot`, rejecting stacked statements and write/DDL/admin keywords.
