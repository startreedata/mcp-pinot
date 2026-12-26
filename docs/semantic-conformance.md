# Conformance checks

These checks cover Pinot behavior that a one-server QuickStart can't show. They are opt-in and use synthetic data. They are separate from the [140-case benchmark](semantic-benchmark.md) and don't change its corpus.

Local runs on Pinot 1.6.0 and 1.6.1 used two server instances in one JVM. Both reproduced the default trimming error, returned the correct top group with the semantic layer and withheld incomplete results at the group limit. The stock CI Quickstart workflow still tests 1.5.1 only.

The tools JAR returned an empty `/version` on both versions. The local runs used a test copy with a separate provenance check in place of the HTTP version assertion. It checked the running PID, controller and broker ports, classpath, and the embedded Maven versions for the controller, broker, server and tools. The tests here require the HTTP version to match.

## What is checked

| Check | Needs a cluster | What it shows |
| --- | --- | --- |
| Trap data | No | If each of two servers sends only its first 5,000 groups, the key with the highest sum is lost. |
| Semantic top-1 | No and yes | `query_metrics` reads all 12,001 groups and returns the right key. |
| Default trimming | Yes | Plain SQL still returns a wrong key, so the trap is armed. |
| Every-group options | Yes | The options that verified queries send keep the right key when Pinot sorts. |
| Group limit | Yes | A hit group limit keeps no rows. |
| Response size caps | Yes, 1.6.0 or 1.6.1 | A selection over either cap keeps no rows and reports `RESOURCE_LIMIT_REACHED`. |
| Host answer | No | After a group limit, the text and the structured content both say `NUM_GROUPS_LIMIT_REACHED` and hold no rows. |

The offline checks run with the normal tests. They use the SQLite stand-in, so they say nothing about Pinot itself.

## Run the live checks

You need Docker, about 6 GB of free memory and an image digest that you have verified for each version. Run one version at a time:

```bash
bash scripts/pinot_conformance_cluster.sh up apachepinot/pinot:1.6.0@sha256:DIGEST
MCP_PINOT_CONFORMANCE=1.6.0 pytest tests/test_semantic_live_conformance.py
bash scripts/pinot_conformance_cluster.sh down
```

Repeat with the 1.6.1 image and `MCP_PINOT_CONFORMANCE=1.6.1`. Remove the cluster between versions, so that each one starts empty.

The test refuses a controller of another version, and a table that fewer than two servers answer for. It doesn't check the version of each broker and server, so use one image for all of them. Set `PINOT_CONTROLLER_URL` or `PINOT_BROKER_URL` for a cluster elsewhere. The test creates the table `psm_conformance_trim_v1` if it is missing, so use only a disposable cluster.

A native install from the tools JAR can return nothing from `/version`. The version check then fails and the live tests don't run. Don't take the variable as proof of the version. Record where the binaries came from by another route, such as the release's download and checksum, and run the queries by hand.

For each run, keep the image digest, the commit, the pytest output and the date. A failure of the default-trimming check means that this version or its configuration no longer loses the key. Find out why before you read anything into the other results.

## Evidence that an operator has to collect

Use a disposable cluster and synthetic data. Record the engine version, JVM and number of server processes for each run.

### Heap per group of sketch state

On JDK 25, the largest measured t-digest accumulator at compression 100 was 45,664 bytes after a 32-way merge. HLL at log2m 12 retained 2,808 bytes. [Query limits](semantic-limits.md) explains how these measurements informed the estimates. To measure total heap during a query, include the group tables, concurrent copies and serialization buffers.

1. Load one segment on one server with a dictionary-encoded key and a numeric column. Make two tables, with 1,000 and 10,000 keys, and at least 1,000 distinct values per key. A sketch with few values is smaller than a full one.
2. Query each sketch on its own, `GROUP BY` the key, with a `LIMIT` above the number of keys.
3. Record the allocations of the server with Java Flight Recorder: `jcmd <pid> JFR.start name=sketch settings=profile filename=sketch.jfr`, run the query, then `jcmd <pid> JFR.stop name=sketch`.
4. Allocation is not retained size. For retained size, stop the query while it holds its groups, with a debugger breakpoint in the combine step, then run `jcmd <pid> GC.heap_dump sketch.hprof` and read the dominator tree of the group-by result holder.
5. Divide the retained bytes by the number of groups. Also record the peak heap for many time-ordered segments with different keys, since each segment, server and broker holds its own groups.

If a figure differs from the assumed one by more than 10%, raise it with the owners of the [query limits](semantic-limits.md). A heap dump holds table data, so don't share one from a real table.

### Response size caps

An operator probed `maxServerResponseSizeBytes` and `maxQueryResponseSizeBytes` at 10,000 bytes on Pinot 1.6.0 and 1.6.1 with three query shapes. Without a cap, selection returned 12,002 rows and each grouped query returned 12,001 rows. Both servers responded with zero rows in every capped case. Every cut response was HTTP 200 with `partialResult: true` and two exceptions like this one:

```json
{"errorCode": 503, "message": "Serialized query response size 144352 exceeds threshold 10000 for requestId 1000 from broker Broker_broker.test_8099"}
```

Error 503 otherwise means that the broker is unavailable. Semantic queries and governed SQL report `RESOURCE_LIMIT_REACHED` only if every exception has this message form, and they don't pass the message on. The legacy `read_query` classification is unchanged.

The server sends neither option. How they rank against table and cluster settings has not been checked, so the deployment's defaults apply.

To repeat the probes:

1. On the two-server cluster, send a large selection to `/query/sql` without a cap and record `responseSerializationCpuTimeNs`, the row count and the size of the body.
2. Send it again with `"queryOptions": "maxServerResponseSizeBytes=10000"`, then with `"queryOptions": "maxQueryResponseSizeBytes=10000"`.
3. Record the whole response of each: `exceptions` with their error codes, `partialResult`, the number of rows and the servers queried and responded.
4. Repeat with a `GROUP BY` and a sketch aggregation.

A cap is useful only if every response that it cuts short carries an exception or `partialResult`. A cut answer without either is a silent wrong answer, and the option must not be relied on.

## Not covered

- Pinot logical tables. No check creates one, and a model must name a physical table.
- Hybrid, consuming and upsert tables on a live cluster.
- Row filters and tenant mode. See [tenant proof](tenant-proof.md).
- Real hosts. The host check uses the FastMCP client in memory.
