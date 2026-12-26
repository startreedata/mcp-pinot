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
