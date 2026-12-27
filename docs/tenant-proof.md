# Tenant proof

[Tenant mode](tenant-mode.md) sends tenant traffic only to direct brokers that it
can prove one by one: the configured broker, or a [pinned list](#pin-several-brokers)
of them. A load balancer or an alias that rotates across instances cannot
establish which broker answered. Leave tenant mode off for those routes.

## Pin several brokers

To use more than one broker, list each one's stable URL in `broker.endpoints`:

```json
"broker": {
  "distribution": "startree",
  "min_version": "0.20.0",
  "version_file": "/run/psm/versions.json",
  "endpoints": [
    "https://broker-0.example:8099",
    "https://broker-1.example:8099"
  ]
}
```

The routing contract is:

- **You attest** that each URL always reaches the same single broker, and that
  all of them serve the cluster of the configured controller. The server cannot
  tell a direct address from a load balancer's by looking at it, so check this
  against your deployment, not only the DNS name.
- Write 1 to 16 distinct URLs as `scheme://host:port` in lower case, with no
  path or login. The server's own `PINOT_BROKER_URL` must be one of them,
  because it answers the reference counts of the proof.
- The inventory's `brokers` keys must be exactly this list. An added, removed or
  renamed broker fails the next proof. Change the list and restart.
- Every check below runs on every URL, and every broker must meet the version
  floor. One failed canary or version turns all tenants off. A tenant whose own
  count fails on any broker at startup stays off.
- Tenant statements take turns over the list. A failed statement is not retried
  on another broker. A broker that is down fails its share of requests, and
  fails the next proof.

Each broker adds the proof's queries, so all of them must finish within the
proof's lifetime. Without `endpoints`, the server uses only the configured
broker.

## Choose the release and proof window

In the tenant file, configure the deployment and two canaries with known rows
in a closed period. This example checks one UTC day on the `events` dataset.

```json
{
  "broker": {
    "distribution": "startree",
    "min_version": "0.20.0",
    "version_file": "/run/psm/versions.json"
  },
  "proof": {
    "canaries": ["canary_a", "canary_b"],
    "windows": {
      "events": {"start_ms": 1793491200000, "end_ms": 1793577600000}
    }
  }
}
```

Use `pinot` for Apache Pinot with static row policies. Its minimum release is
`1.6.1`. Use `startree` for the StarTree Cloud release with the dynamic filter
fix, at least `0.20.0`. Only this distribution accepts `url_parameter`. Raise
`min_version` if your deployment requires a later release. Each tenant still
needs a separate read-only credential.

Each window includes `start_ms` and excludes `end_ms`. Both are integer Unix
milliseconds. The server converts them to the physical time column's units.
Without an entry for a dataset, the proof uses the previous UTC day, shortened
to the model's maximum range when necessary. Choose a fixed window for batch
tables or when recent data can still change. Both canaries must have rows
throughout the lifetime of the chosen window. The controller must report a
physical table, the modeled time column, and a scalar tenant column matching
the configured type.

## Prepare the capacity canary

Each proof also shows that the broker reports dropped groups and returns a full
result. For each tenant-bound dataset, it uses the **first** name in
`proof.canaries`, on every route:

- A `GROUP BY` with `numGroupsLimit=1` must set `numGroupsLimitReached`. The
  same statement without the option must return two groups with no flag.
- A selection with `LIMIT max_rows + 1`, where `max_rows` comes from the model's
  policy (1000 by default), must return exactly that many rows of the canary.

So the first canary needs at least `max_rows + 1` rows in the proof window, with
two or more values of the group column in the same segment. Distinct values on
separate segments alone may never trip the group limit. The group column is the model's time
column. If that has one value in the window, such as a day-granularity clock
over one day, name another scalar column:

```json
"proof": {
  "canaries": ["canary_a", "canary_b"],
  "group_by": {"events": "platform"}
}
```

These probes don't measure broker memory, and they cover only the single-stage
path that tenant traffic uses.

**Upgrading from 6.3.0.** The tenant file needs no change, but the data may.
Load the rows before you upgrade, or lower the model's `max_rows`. Otherwise the
server starts, internal callers are served, and every tenant gets
`MODEL_UNAVAILABLE`. The `tenant_proof` log names the failed probe.

## Supply live version evidence

The deployment operator supplies a read-only JSON file. The deployment must
provide the adapter that writes it. The adapter reads live inventory for the
controller and **every** broker serving this process, verifies that exactly
one broker serves the configured route (or each pinned URL), and atomically
replaces the file.
Refresh more frequently than once a minute. Do not refresh the timestamp
unless both observations succeeded.

```json
{
  "distribution": "startree",
  "observed_at": 1793577600,
  "controller": {"url": "https://controller.example:9000", "version": "0.20.0"},
  "brokers": {"https://broker-0.example:8099": "0.20.0"}
}
```

`observed_at` is the older observation's Unix timestamp in **seconds**. The
example timestamp is illustrative. Future timestamps and evidence aged 60
seconds or more fail the check. Use the exact configured controller URL and
broker scheme, host and port. Versions are stable `major.minor.patch` strings.

For Apache Pinot, the controller's `GET /version` describes the jars on that
controller. Read `pinot-controller` there. Obtain the serving broker's version
from the deployment inventory or its live Helix participant record
(`simpleFields.pinotVersion`), matching its instance, host and port. A
`pinot-broker` jar on the controller cannot establish a remote broker version.
For StarTree, supply the Cloud release associated with each running build.
The `startree-pinot` binary version from `GET /pinot-versions` uses a different
version series. If the build mapping is unavailable, withhold the inventory.

## What passes

The server checks the inventory at startup and on every refresh. It sends
uncached counts to the configured broker, or to each pinned one, with the same
engine options as tenant requests. The inventory is not read between proofs, so
a broker change can go unseen until the next refresh, at most ten minutes later. For each canary, the broker's filtered count must be positive,
complete, and match the internal count with the explicit tenant predicate.
The tenant count relies on the broker policy alone. A count restricted to the
other canary must return zero. Every other tenant's own count is checked at
startup.

- Dynamic filters must report HTTP 400 with JSON code `RLS_PARAM_MISSING` when
  the required parameter is absent.
- A statement with `SET` must report Pinot validation error 700 for SQL options
  under `sqlOptionsMode=REJECT`. An unrelated refusal cannot pass either check.
- Positive proof requires `rlsFiltersApplied: true`. When the broker prunes
  every segment, zero servers may return a plain zero count or an empty page
  without this flag set. This can establish empty input only.

The server refreshes before the ten-minute deadline. Failed or expired proof
disables tenant answers with `MODEL_UNAVAILABLE`. Check the proof state in
`whoami` and the operator's `tenant_proof` log. Internal callers remain available.

## Check isolation on staging

`scripts/semantic_tenant_check.py` compares what canary A sees before and after
rows are added for canary B. It only calls MCP tools; you add the rows through
your own ingestion. Run it from a source checkout against a staging server, with
an OAuth access token of each canary in the environment.

The case file holds the arguments of five tools (`whoami` takes none). Use a
closed time window with `start` and `end`, no `as_of`, a dimension without a
stored value list, and queries that return rows:

```json
{
  "find_metrics": {"query": "events"},
  "describe_dataset": {"dataset": "events"},
  "lookup_values": {"dataset": "events", "dimension": "country",
                    "time": {"start": "2026-10-28", "end": "2026-11-04"}},
  "query_metrics": {"dataset": "events", "metrics": ["event_count"],
                    "dimensions": ["platform"], "limit": 10,
                    "time": {"start": "2026-10-28", "end": "2026-11-04"}},
  "run_verified_query": {"id": "your_verified_id", "dataset": "events",
                         "time": {"start": "2026-10-28", "end": "2026-11-04"}}
}
```

1. Restart the server, so no cached lookup or count can stand in for a read.
   Wait for `tenant_proof state=passed`.
2. `python scripts/semantic_tenant_check.py capture --url https://staging.example/mcp --case case.json --out before.json`
3. Ingest new rows for canary B inside that window, such that its
   `query_metrics` rows change. Wait until Pinot serves them.
4. Restart the server again and run `capture` with `--out after.json`.
5. `python scripts/semantic_tenant_check.py compare --before before.json --after after.json --audit-log server.log`

`capture` reads the tokens from `TENANT_A_TOKEN` and `TENANT_B_TOKEN`
(`--token-env`, `--other-token-env`), needs `https` except on localhost, never
overwrites a file and writes it readable by its owner only. The files hold the
canaries' answers, so keep them with the other evidence.

`compare` passes only if canary A's six answers have the same keys and values,
apart from the server clock (`time.now` or `dataset.time.now`), `cost.time_ms`,
`provenance.request_id` and `as_of` tokens. The time window and data coverage
must still match. Canary B's rows must change, and every captured call must have
one `agent_audit` line with a passed proof, `predicate_bound` and `rls_confirmed` equal to
`statements`, one `client_query_ids` value per statement, and no refusal or
missing RLS. Request ids and client query ids must not repeat across the two
captures. A and B must have different, non-empty `tenant_id` pseudonyms.
`server.log` must cover both captures. With `--broker-log broker.log`, every
`client_query_ids` value must also appear in the broker log. It exits 0 on a
pass, 1 on a failed check and 2 when the input or a call can't be used.

A pass covers only the routes, window and arguments you ran. With several pinned
brokers, statements take turns, so these calls don't compare every tool on every
broker; the startup proof is what checks each one. The script's tests use
stand-ins, and it hasn't been run against a live cluster.
