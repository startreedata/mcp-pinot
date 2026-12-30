# Time and resource limits of the semantic layer

The [agent profile](agent-profile.md), `semantic compile` and `semantic eval` share these
limits. The default server keeps the 6.0.0 timeouts of 45 seconds per call and the model
policy's `timeout_ms` per statement.

## Time budget

The server starts one monotonic deadline for a call. The total budget is 4,500 ms.
Each SQL statement gets the least of 4,000 ms, the model policy and the time left.
This includes probes, retries after model drift and the main query. Controller requests,
waiting for cached probes and waiting for table definitions also use the remaining time.
The HTTP client bounds connection and read inactivity. A slow continuous response may
still take longer to return. The service discards late rows. The deadline does not
cancel work already running on Pinot.

## Groups of compiled metrics

Before the main query, the groups are estimated from the values of each key. Only an
`eq` or `in` filter of the query, or a `BOOLEAN` column, limits these without a probe.
The `values` of a dimension or of an enumerated column don't, because no query is held
to them. If the answer has more rows than `max_groups`, the call is refused with
`GROUP_BUDGET_EXCEEDED` and no rows are shown. A query with a smaller `limit` can't
show that, and the probe's count is approximate. So the estimate can let through a
question that the answer then refuses. It never changes the numbers that are shown.

## SQL that an owner wrote

In an agent call, the SQL of a verified query is read for the groups it makes and the state of its aggregates:

- `numGroupsLimit` is lowered so that the sketches of that many groups fit in `max_sketch_state_bytes`. Sketches that are sized: `DISTINCTCOUNTHLL` and `DISTINCTCOUNTRAWHLL` (the `log2m` is a literal, 12 if left out, to be safe), `PERCENTILETDIGEST` and `PERCENTILERAWTDIGEST`, also with a number such as `PERCENTILETDIGEST95` (the compression is a literal, 100 if left out). Each call is a state of its own, also if it has a `FILTER`. The sizes are explained under [Sketch size estimates](#sketch-size-estimates).
- The groups are counted when the SQL runs. It asks for as many rows as `max_groups` allows, plus one, and shows only the limit that the caller asked for. With more rows than `max_groups`, the call is refused with `GROUP_BUDGET_EXCEEDED` and no rows are shown, although Pinot's own limit, which is twice as high, was not reached. For a grouped query with `HAVING`, a bounded probe counts the groups before the filter runs. It shares the call deadline. A dry run skips this probe.
- `DISTINCTCOUNT` of a column, and `COUNT(DISTINCT column)`, keep every value in a hash set, and sketches that are grouped need to know how many groups there are. For both, a dry run and a real run do the same probe of the rows and column values in the window, with the time and default-filter slots of the SQL. The rows are exact, so they limit the groups. The values are a sketch's estimate, raised by 20%, so the memory that follows is an estimate and not a proof. If it doesn't fit in `max_sketch_state_bytes`, the call is refused with `SKETCH_STATE_EXCEEDED`. Conditions of its own and parameters only leave out rows, so a query that they narrow can still be refused here, and then needs the narrowing in the window.
- Anything else that keeps values or a state of its own is refused with `SKETCH_STATE_EXCEEDED`, naming it. That is `PERCENTILE`, `PERCENTILEEST`, `DISTINCTCOUNTSMARTHLL`, theta, KLL and other sketches, `DISTINCTCOUNTBITMAP`, `IDSET`, `ARRAYAGG` and similar, a sketch whose size is not a literal, a distinct count of something that is not a column with one value, and a `GROUP BY` on a column that has several values, where a row is in several groups.
- Groups on a computed key are limited by the number of rows.

Memory checks use fresh counts for each agent call. A backfill can change those
counts between a probe and execution. Ordinary templates can still require probes
for coverage or broker limits.

## Sketch size estimates

Compiled metrics and verified queries check `max_sketch_state_bytes` with these
estimates for one retained sketch in each group. Governed SQL takes no sketches.

| Sketch | Bytes for each group | At the default |
| --- | --- | --- |
| HLL | `ceil(2^log2m / 6) * 4 + 96` | 2,828 at `log2m` 12 |
| t-digest | `512 * max(100, compression)`, rounded up | 51,200 at compression 100 |

They are not hard physical limits, and not the peak heap of a query. Pinot holds
more than one copy while servers and the broker merge results, and other objects
take memory too. The figures are chosen above the retained sizes measured on Pinot
1.6.0 and 1.6.1 with JDK 25 on arm64: 2,808 bytes for an HLL at `log2m` 12, and for
a t-digest at compression 100, 9,040 bytes with one input, 26,568 after merging
serialized inputs and 45,664 after a direct merge of 32 inputs. Additional samples
on Pinot 1.6.1 at compressions 3, 50, 200 and 1,000 also fit the estimate. Larger
merges and different JVMs may need more memory. At the default 32 MiB, a single
sketch per group at the settings above fits 11,865 HLL groups or 655 t-digest groups.

## Exact distinct counts on partitioned columns

A column marked `isSegmentPartitioned` in either table part can make Pinot add
the segment counts. If the same 300 users occur in two segments, that returns
600. The result can look complete even when it is wrong.

The lock records `segment_partitioned: true` for a flagged column. Exact distinct
counts check current table metadata even when the model is cached. Verified
templates that explicitly sum segment counts with
`SEGMENTPARTITIONEDDISTINCTCOUNT` are refused even on an unflagged column.
Compiled metrics, verified templates and governed SQL return `EXACTNESS_UNAVAILABLE`
before dispatching an exact count on it. This also applies to a correctly
partitioned field. A sampled comparison with HLL cannot certify disjointness
across every segment and time window. Use an explicitly approximate metric if
the question allows one. If the segments don't really split the column, remove
`isSegmentPartitioned` from the table config and sync the reviewed lock before
retrying an exact count.

Allowing exact counts on a column that is correctly partitioned is still open. It
needs proof for every segment that the query reads, in both table parts and also
while segments consume, which the server can't collect today.

## Before the main query

`cost.prediction` describes the compiled or verified statement using the table config
available at binding time. Use `semantic compile ... --json` to inspect it. The forecast
does not execute the main query. The service may run probes to check bounds first.

| Class | Interpretation |
| --- | --- |
| A | A configured star-tree in each table part covers the supported aggregate pairs, group keys and filters. |
| B | Every part has an index on a filtered column, and the query is not mixed as described below. The forecast allows for a scan. |
| C | Budget for a bounded scan, including mixed queries, unsupported shapes and missing metadata. |
| D | An enforced time range, group or memory budget was exceeded. The result identifies the limit. |

`star_tree.predicted` distinguishes all segments, completed segments, segments wholly
inside a time range, mixed coverage and no predicted coverage. A dictionary-encoded
time column can disappear from the filter on a whole segment. A segment crossing
a time boundary may still need a scan. Consuming segments have no star-tree.
The classifier is conservative for complex expressions. It has no hard physical
scan-row quota. Use SSE `EXPLAIN PLAN FOR` and compare results with `useStarTree=false`
on representative data before relying on an index for latency.

### Aggregates with a FILTER

Pinot picks a star-tree for each distinct `FILTER` separately, and once more for the
group keys and the aggregates without a `FILTER`. Each of these needs one tree that has
its aggregate pairs, its own filter columns, the group keys and the columns of the
`WHERE`. Different filters can use different trees.

If the keys and other aggregates can use a tree but an aggregate with a `FILTER` can't,
`star_tree.predicted` is `mixed` and the query is class C, even with an index on the
`WHERE` column. One such table part is enough. For example, with `amount` stored as
`SUM__amount` but not in `dimensionsSplitOrder`, this is class C:

```sql
SELECT platform, SUM(amount) FILTER (WHERE amount > 0) AS total, COUNT(*) AS n
FROM events
WHERE ts >= 1793491200000 AND ts < 1793577600000 AND city = 'city_01'
GROUP BY platform ORDER BY platform LIMIT 5
```

Compiled metrics add filters such as `"amount" IS NOT NULL` to leave out missing values,
so they can be mixed without a filter of their own. The forecast expects no star-tree
to serve `IS NOT NULL`, so adding the column to a tree doesn't change those. Allow
class C for a dataset that needs them. In other cases, filter on a dimension of the
tree, or add the column to the tree if its cardinality allows. `why_not` names the
table part and what the filtered aggregate lacks.

A sketch also needs a pair with its own parameters. `DISTINCTCOUNTHLL(user_id, 10)`
can't use a pair with `log2m` 12, nor `PERCENTILETDIGEST(amount, 95, 200)` one with
`compressionFactor` 100. Parameters that a query or a tree leaves out are Pinot's
defaults: `log2m` 8, `compressionFactor` 100, and `p` 14 for HLL++ or 12 for ULL. A
broker can set another `log2m` for queries. When the query omits it, the forecast
allows for a possible mismatch even with an 8-bit precision setting on the tree.
Specify `log2m` explicitly to avoid class C for that uncertainty. Parameters of theta, tuple and CPC sketches are not compared, so a filtered one
matches only if neither side has any. A matching sketch is still never class A.

`mixed` also describes a table with a fitting tree in only one part. That alone is
class B if every part has a filter index. A query whose keys or unfiltered aggregates
can't use a tree is not mixed, and keeps class B or C by its indexes. To confirm a
forecast, check every sub-plan of `EXPLAIN PLAN FOR` on each segment.

To allow only predicted class A and B answers, add the following to the model.

```yaml
policy:
  allowed_cost_classes: [A, B]
```

An exact distinct count (`COUNT(DISTINCT x)`, `DISTINCTCOUNT` or
`DISTINCTCOUNTBITMAP` and their variants) is always class C. A star-tree can't answer
it, and a filter index doesn't bound the values it keeps. This holds for compiled
metrics, verified queries and governed SQL, so `[A, B]` refuses all of them.

[Governed SQL](agent-answers.md#limits) also applies the group and memory budgets.

A disallowed forecast returns `COST_CLASS_NOT_ALLOWED`. This check includes dry
runs, verified queries and governed agent SQL. The compiler accounts for the
tenant predicate. Setup probes and lookups can still run. Configure hard scan
limits on Pinot. For agents, the broker receives the workload name
`agents-internal` or `agents-tenant`. Configure quotas separately on the cluster.

## Cost evidence

When the service dispatched SQL, `cost.queries` counts every statement and
`cost.answer_query_sent` records whether the main query ran. The following fields
under `cost.evidence` describe the broker responses.

- `observed` sums what Pinot reported for the statements that were sent (`docs_scanned`, `entries_scanned_in_filter`, `entries_scanned_post_filter`, `segments_processed`, `time_ms`) and `wall_ms`, which is the time that this server waited. `total_docs` is the size of the table, so it is the largest value and not a sum.
- `class` is `small`, `medium` or `large` by the share of `total_docs` that was scanned (up to 1%, up to 25%, more), taking the worst statement. It is `unknown` if any statement lacks one of the two numbers or failed, and always for a dry run, since the main statement wasn't sent.
- `index` is `not reported` because broker counters alone cannot identify the index that served the statement.
