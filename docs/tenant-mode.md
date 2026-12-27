# Tenant mode

Tenant mode is an opt-in part of the [agent profile](agent-profile.md). It lets agents
of other organizations ask the approved semantic models, each only for the rows of its
own tenant. Without `--agent-tenants`, nothing changes: the agent profile serves
internal callers, and a policy file that mentions a tenant still stops the server.

This page says what the server enforces and how to stage it. Passing these checks on a
staging broker is evidence for a security review. It is not a certification, and this
project hasn't run them against a live partner cluster.

## What a tenant gets

- `whoami`, `find_metrics`, `describe_dataset`, `lookup_values`, `query_metrics` and
  `run_verified_query`, on its own datasets only. Never `read_query`, whatever the
  policy file says, and never a legacy tool.
- Answers in which SQL shows only as `sql_sha256`, without the physical table, the cost
  model's estimates or broker evidence that describes the shared cluster. `cost` keeps
  only `queries`, `time_ms` and `answer_query_sent`. A tenant never sees
  `docs_scanned`, which would hint at how many rows other tenants hold.
- `whoami` with `access: tenant` and a `tenant_binding` that says how the rows are kept
  apart and whether the startup proof passed. The tenant value shows as `redacted`.

## Two locks

Every statement that the layer sends for a tenant, whether a compiled query, a verified
query, a value lookup or one of the checks every request needs (watermark, bucket
columns, broker limits, group counts), goes through one client, `TenantPinot`:

1. **The layer's predicate.** It puts `"<tenant column>" = <value>` first in the outer
   `WHERE` and puts the old condition in parentheses after `AND`. It then parses the
   statement back and refuses to send it unless the outer `WHERE` provably starts with
   that predicate, on the one table of the dataset, with no subquery, join, set
   operation, `WITH`, `SET`, `OPTION`, comment or semicolon. A refused statement
   answers `TENANT_PREDICATE_UNVERIFIED` and isn't sent.
2. **The broker's row filter.** The statement runs on the tenant's own Pinot credential,
   and with `url_parameter`, the server adds `?<parameter>=<value>` to the broker URL
   for a templated row filter. No caller header or parameter is forwarded. Unless the
   broker answers `rlsFiltersApplied: true`, no row is used: the answer is
   `RLS_NOT_CONFIRMED`, the operator log gets a `tenant_alert` line, and every tenant
   is off until the next proof passes.

Each tenant has its own service, so probe, lookup and definition caches are never
shared with another tenant or with internal callers. `as_of` tokens are signed over the
tenant binding too, so one never crosses tenants.

## Who is a tenant

A tenant comes only from a verified OAuth token, never from arguments, headers or URL
parameters. A binding is keyed by the issuer and either the subject or one scalar
claim, such as `org_account_id`. Tokens of an issuer that a binding names are tenant
tokens: one that matches no binding, or more than one, gets only `whoami`
(`PRINCIPAL_NOT_BOUND`) and is never looked up in the internal policy. A claim that is
a list, a boolean or missing matches nothing. The static token
(`client:mcp-static-client`) is never a tenant.

Tenant mode refuses to start on stdio, or without `AUTH_PROVIDER=oauth` (or
`oauth+static`), because only the OAuth verifier checks issuer, audience, expiry and
signature. Every binding's issuer must be `OAUTH_ISSUER`. Before binding, the server
checks the verified token again: its `iss` must be `OAUTH_ISSUER`, its `sub` a
non-empty string, its expiry (from the provider or the `exp` claim) in the future, and
any `nbf` not in the future. A token that fails gets no tools.

## The tenant file

The file is server-owned deployment configuration. It names secrets only by the
environment variable or file that holds them.

```json
{
  "format": "mcp-pinot.tenants/v1",
  "broker": {
    "distribution": "startree",
    "min_version": "0.20.0",
    "version_file": "/run/psm/versions.json"
  },
  "proof": {
    "canaries": ["canary_a", "canary_b"],
    "windows": {"product_events": {"start_ms": 1793491200000, "end_ms": 1793577600000}}
  },
  "audit": {"key_env": "PSM_AUDIT_KEY", "key_id": "psm-audit-k1"},
  "datasets": {
    "product_events": {"column": "account_id", "type": "LONG", "url_parameter": "tenant_id"}
  },
  "tenants": {
    "canary_a": {"value": 9001, "datasets": ["product_events"],
                 "credential": {"token_file": "/run/secrets/pinot-canary-a"}},
    "canary_b": {"value": 9002, "datasets": ["product_events"],
                 "credential": {"token_file": "/run/secrets/pinot-canary-b"}},
    "acme":     {"value": 4242, "datasets": ["product_events"],
                 "allowed_cost_classes": ["A", "B"],
                 "credential": {"token_env": "PINOT_TENANT_ACME_TOKEN"}}
  },
  "bindings": [
    {"issuer": "https://id.partner.example", "claim": "org_account_id", "equals": "9001", "tenant": "canary_a"},
    {"issuer": "https://id.partner.example", "claim": "org_account_id", "equals": "9002", "tenant": "canary_b"},
    {"issuer": "https://id.partner.example", "claim": "org_account_id", "equals": "4242", "tenant": "acme"}
  ]
}
```

`allowed_cost_classes` is optional and narrows the predicted [cost
classes](semantic-limits.md) that a tenant may run, to some of `A`, `B` and `C`. A
query has to be allowed by both this list and the model's
`policy.allowed_cost_classes`; otherwise it answers `COST_CLASS_NOT_ALLOWED` and the
answer query isn't sent. Leave it out to keep only the model's list. Grants in the
policy file never apply to tenants. A list that shares no class with a model refuses
every metric and verified query on that dataset.

`url_parameter` needs `"distribution": "startree"` at `0.20.0` or later. With
`"distribution": "pinot"` (at least `1.6.1`), leave `url_parameter` out and give each
tenant's credential a static row policy. `version_file` is the live version inventory
the proof reads; [tenant-proof.md](tenant-proof.md) describes it and the windows.
To send tenant traffic to several brokers, [pin each direct
URL](tenant-proof.md#pin-several-brokers) in `broker.endpoints`.

The server doesn't start if:

- a dataset isn't an approved model, its tenant `type` isn't `LONG`, `INT` or
  `STRING`, two datasets read the same table, or the model lists stored values of the
  tenant column (every tenant would see them),
- a tenant names a dataset that isn't tenant-bound, two tenants share a value, or a
  credential holds an inline secret,
- two tenants share a credential, or a tenant has the server's own credential, or a
  credential resolves to nothing,
- a binding's issuer isn't `OAUTH_ISSUER`, its claim is about the token itself (`iss`,
  `sub`, `aud`, `exp` and so on), two bindings have the same key, or one tenant is
  reached from two issuers,
- `proof.canaries` doesn't name two different tenants that have every tenant-bound
  dataset, or the audit key is shorter than 32 bytes.

A tenant client reaches the same broker as the server, or the pinned ones, has no
controller credential,
and its table filter shows only the tenant's own tables. Table definitions come from
the server's own client, and only for the tenant's tables.

## The startup proof

A proof expires 600 seconds after the earlier of the inventory observation and the
start of the checks. The server checks at startup and starts refreshing at 480 seconds
from that same point. A failed check is retried after 60 seconds. Each time it
checks the real broker with the two canaries. For each tenant-bound dataset and each
canary:

- the canary's count under its own credential, with no predicate of the layer, reports
  `rlsFiltersApplied: true` and equals the server's count with the predicate, and is
  not zero,
- under the canary's credential, a count filtered to the other canary is zero,
- with `url_parameter`, a statement without the parameter is refused,
- a statement that starts with `SET` is refused,
- with the first canary only, `numGroupsLimit=1` sets `numGroupsLimitReached` and
  `LIMIT max_rows + 1` returns that many rows (see
  [the capacity canary](tenant-proof.md#prepare-the-capacity-canary)),
- the version inventory is fresh and shows the controller and the broker at least at
  `broker.min_version`.

At load, every other tenant's own count is checked the same way, and a tenant that
fails stays off while the rest are served. Until a proof passes, and whenever the last
one is 600 seconds old or more, tenants get `MODEL_UNAVAILABLE`. A failed proof doesn't stop the
server, and internal callers are still served. The exact evidence each check accepts,
such as the proof window and the version inventory, is described in
[tenant-proof.md](tenant-proof.md).

An open-source Pinot 1.6.0 broker accepts `?tenant_id=` and ignores it, returning every
tenant's rows with `rlsFiltersApplied: false`. The proof fails there by design.

## Audit

Each tenant call logs one `agent_audit` line with `audience=tenant`, the principal and
the tenant as HMAC-SHA-256 under the audit key, cut to 128 bits, the `hmac_key_id`, the
state of the proof, and what the call's statements showed: `statements`,
`predicate_bound`, `rls_confirmed`, `rls_missing` and `refused`. A tenant answer with
rows has `predicate_bound` and `rls_confirmed` equal to `statements`. It also has
`client_query_ids`, the broker client request ids of those statements so the line
joins the broker log, and the totals `docs_scanned` and `broker_ms` the broker reported
for them, the call's `latency_ms` and its `result_bytes`. The line has no tenant names,
tenant values, subjects, tokens, SQL, literals, arguments or rows. Brokers that serve
agents should set `sqlRedaction=LITERAL_VALUES`, since the broker log otherwise holds
the SQL with the tenant value.

No call runs unaudited. With tenant mode on, every agent call, including denied ones
and internal callers, takes one of 64 audit slots before it starts and gives it back
only after its line is logged, even when the call or the log fails. When all slots are
taken, the call fails with `RETRY_LATER` without running, and the operator log gets
`agent_audit_full`. The lines go to the usual log; no other service is involved.

## Staging it

1. Use a staging broker at the version floor. On StarTree Cloud, the floor the security
   owner names, with templated row filters, and `sqlOptionsMode=REJECT` honoured.
2. Create two canary tenants with known rows in the proof window, and a read-only
   principal for each tenant whose policy holds only its row filter. Give the server's
   own principal read access with no row filter, and the controller read access for
   table definitions.
3. Write the tenant file with the canaries first, and put the secrets in your secret
   store. Set the audit key.
4. Start with `MCP_TRANSPORT=http AUTH_PROVIDER=oauth mcp-pinot --semantic-models ...
   --agent-profile policy.json --agent-tenants tenants.json`. The log says
   `tenant_proof state=passed` or lists each failure.
5. Call every tool as each canary with a token from the partner's identity provider,
   and as a token with no binding. Check that each answer covers only its rows and that
   each `agent_audit` line has `predicate_bound` and `rls_confirmed` equal to
   `statements`. [The staging check](tenant-proof.md#check-isolation-on-staging)
   also shows that new rows of one canary don't change the other's answers.
6. Run the adversarial cases before any real tenant: `read_query` and a legacy tool by
   name, a tenant in arguments, headers or URL parameters, a token for another resource,
   another issuer's claim, a foreign, expired or altered `as_of`, and an unauthenticated
   request to every route.
7. Break the broker on purpose, for example by removing a canary's row filter, and
   check that the next proof fails and tenants get `MODEL_UNAVAILABLE`.

Keep the evidence of each step with its date and versions. A passing staging run is
input to the security owner's sign-off, not a substitute for it.

## Limits

- Tenant values are scalar. A tenant key that is a list isn't supported.
- One tenant file is read at startup. Change it by restarting.
- Rate limits in tenant mode are process-local and keyed by audience, tenant and
  verified principal. Multiple principals can share the same OAuth application.
- The broker receives the workload name `agents-tenant`. Configure workload
  budgets and audit retention in your deployment.
- The proof uses only the single-stage query path, which is the one tenant traffic
  uses. The layer emits no multi-stage queries for tenants.
- The audit key is read once. Rotating it needs a restart and a new `key_id`.
