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

When both options are present, check which one takes effect. On a local two-server
Pinot 1.6.1 fixture, grouped HLL and t-digest queries returned all 286 groups with
`maxQueryResponseSizeBytes=1000` and `maxServerResponseSizeBytes=1000000`.
Reversing the values or setting either option alone to 1000 produced zero rows,
`partialResult: true` and error 503. Don't assume the smaller value wins.

The server sends neither option. How they rank against table and cluster settings has not been checked, so the deployment's defaults apply.

To repeat the probes:

1. On the two-server cluster, send a large selection to `/query/sql` without a cap and record `responseSerializationCpuTimeNs`, the row count and the size of the body.
2. Send it again with `"queryOptions": "maxServerResponseSizeBytes=10000"`, then with `"queryOptions": "maxQueryResponseSizeBytes=10000"`.
3. Record the whole response of each: `exceptions` with their error codes, `partialResult`, the number of rows and the servers queried and responded.
4. Repeat with a `GROUP BY` and a sketch aggregation.

A cap is useful only if every response that it cuts short carries an exception or `partialResult`. A cut answer without either is a silent wrong answer, and the option must not be relied on.

## Missing values and null vectors

### The decision

Semantic queries always send `enableNullHandling=false`, also for a table with null vectors. This differs from rule C17 of the design, which turns the option on for such tables. The compiled SQL says what it means instead, with `IS NULL`, `IS NOT NULL` or a comparison with the stored default. Turning the option on would change how Pinot groups and filters SQL that already runs, including verified SQL, and the design found that it returns a `NULL` key as an empty text and can lose a star-tree index. Don't turn it on without comparing every answer again.

| Case | What the semantic layer does |
| --- | --- |
| `sum`, `avg`, `min`, `max`, percentile or distinct count with null vectors | Leaves out marked rows and keeps real values that equal the default. A measure with `missing: keep` counts both. A sum over a default of 0 with `on_empty: zero` needs no condition. |
| Filter on a dimension | `eq` and `in` don't match missing rows unless they name `null`. `ne` and `not_in` keep them unless they name `null`, which SQL with null handling would not. |
| Group by a column with null vectors whose default can be a real value | Refused while matching rows have no value, because Pinot would group them with `false` or `0`. There is no separate `null` group. Filter with `ne` `null` to leave them out, or filter with `null` and no grouping to count them. A dimension with `missing: keep` groups them together and says so. |
| Default that can only mean missing, such as `null` in a `STRING` column | The comparison with the default finds the rows, with or without null vectors. |
| No null vectors and a default that can be a real value | The two can't be told apart. A measure other than a sum of zeros has to say `missing: skip` or `keep`. |

Verified SQL and governed SQL run with the option off, too. Their aggregates count stored defaults unless the SQL leaves them out, and the server's checks don't prove that two queries are equivalent. The legacy `read_query` tool outside the agent profile doesn't send the option, so the broker's setting applies there.

### What an operator has to check

`validate` and the server read null storage from the schema and table config. They can't see whether each segment has null vectors. A segment that was built without them answers `IS NOT NULL` with every row, so its defaults count as values and no flag says so.

- After you turn null handling on, rebuild the old data. After you add a column, reload the segments.
- For each table part and each column that a measure or filter uses, compare `COUNT(*) FILTER (WHERE col IS NULL)` with the source over a fixed time range. A count of 0 where the source has missing values means that the marks are not there.
- On a hybrid table, check the offline and the real-time part separately, on both sides of the time boundary. The server counts null vectors only if both table configs, or the column-based schema, have them. Give both parts the same data for missing values.
- On a consuming table, run the comparison before and after a segment is committed. Turning null handling on doesn't mark rows that were consumed before. A time range that reaches into consuming segments can change between two runs, so compare a range that has ended.
- On an upsert table, compare with the latest row of each key, not with all rows that were sent. The server never sends `skipUpsert`. With partial upsert, also check keys where a later message leaves a column out, since the merge strategy decides what is stored and marked. Repeat after a server restart and during ingestion.

Keep the counts, the table and schema configs, the engine version, the commit and the date. None of the hybrid, consuming or upsert checks is automated.

### Run the live check

On the cluster described above:

```bash
MCP_PINOT_CONFORMANCE=1.6.1 pytest tests/test_semantic_live_nulls.py
```

It loads eight synthetic rows into the offline table `psm_conformance_nulls_v1`. It checks that `IS NULL` reads null vectors with the option off, compares compiled groups and filters with numbers computed from the source rows, and checks that a group of the default doesn't take in missing rows. Until this has passed on the version that you deploy, treat the behavior as unproven there. The same file's offline tests run on the SQLite stand-in and only check the compiled SQL.

## Not covered

- Pinot logical tables. No check creates one, and a model must name a physical table.
- Hybrid, consuming and upsert tables on a live cluster.
- Row filters and tenant mode. See [tenant proof](tenant-proof.md).
- Real hosts. The host check uses the FastMCP client in memory.
