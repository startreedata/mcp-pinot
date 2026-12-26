# Column governance

A model can tag the columns of its table: how sensitive each one is, what kind of data it
holds, and whether its values may be shown. The tags are optional. A model without them
works as before, and so does a column without one in a model that has some.

```yaml
columns:
  platform: {sensitivity: public, value_exposure: enumerated}
  country: {sensitivity: internal, value_exposure: live_lookup}
  user_id: {sensitivity: restricted, classes: [personal_direct]}
  card_number: {classes: [pci_pan]}
  legacy_score: {usable: false}
```

`columns` goes next to `dimensions`, by the name of the column, for columns that are
dimensions and for those that aren't. Case doesn't matter, as in Pinot.

| Key | Values | Without it |
|---|---|---|
| `sensitivity` | `public`, `internal`, `confidential`, `restricted` | required if the column is usable |
| `classes` | `pci_pan`, `pci_sad`, `secret`, `credential`, `phi`, `personal_direct`, `personal_quasi` | none |
| `value_exposure` | `none`, `enumerated`, `live_lookup` | `none` |
| `usable` | `true`, `false` | `true`, but `false` for `phi` |

## Columns that nothing can use

`pci_pan`, `pci_sad`, `secret` and `credential` close a column for good, and
`usable: true` with one of them is an error. `phi` is closed until the owner writes
`usable: true`. Any other column closes with `usable: false`.

A model that uses such a column doesn't load. That covers its time and bucket columns,
dimensions (hidden ones too), measures, and any mention in the SQL of a verified query.

## Columns whose values stay in

With `value_exposure: none`, which is the default of a tag, the column can be counted and
matched, but its stored values aren't shown:

| Where | Works | Refused |
|---|---|---|
| Measures | `count`, `sum`, `avg` and distinct counts | `min`, `max`, percentiles (the model doesn't load) |
| Dimension | a filter with whole values | grouping, ranges, listing or searching values |
| Model file | `null_label` | `values`, `value_aliases`, `lookup: true`, a saved request that groups by it |
| Verified SQL | the aggregates above, and conditions that the owner wrote | showing or grouping by it, or a parameter that is compared with it by more than `=`, `<>`, `IN` |
| Governed SQL | `COUNT`, `DISTINCTCOUNT`, and `=`, `<>`, `IN`, `IS NULL` | everything else, also `SUM` and `AVG`, since a caller can filter down to one row |

The time range that governed SQL has to have is always allowed. Refusals at run time have
the code `VALUE_EXPOSURE_DISABLED`, and `describe_dataset` shows such a dimension with
`only_for_filters`.

`enumerated` allows the reviewed list in `values`. A lookup then lists only those values.
`live_lookup` allows `lookup: true`. Both also allow grouping, and a query that groups by
the column returns whatever is stored, not only the list.

## A ceiling for each caller

In the [agent profile](agent-profile.md), each grant has a `max_sensitivity`, which is
`internal` unless the policy file says otherwise:

```json
{
  "principals": {
    "sub:analyst@example.com": {"datasets": ["*"], "sql": true, "max_sensitivity": "confidential"}
  }
}
```

Tenants always have `public`. For a caller, a column above the ceiling has these effects:

- Its dimensions, and the metrics that return its values, look like names that don't
  exist. So do verified queries that show it or take a parameter for it.
- Metrics that count, add up or average it still work, and so do the filters that the
  owner wrote. The owner approved those.
- Governed SQL can't name it at all, not even in a count.
- If it is the time column or a bucket column, the caller doesn't see the dataset.

In a model with tags, governed SQL answers `COLUMN_NOT_PERMITTED` in the same words for a
column that is closed and for one that isn't in the table.

## When something doesn't fit

- If a tagged column is no longer in the table, the whole dataset answers `STALE_MODEL`,
  because a renamed column would be open under its new name. `mcp-pinot semantic validate`
  names the column.
- Approved models of the same table need the same tags. One that lacks a tag of another,
  or has a different one, isn't used.

## Limits

- The tags are a second lock. The first is the column security of the Pinot credential.
- They hold for the semantic tools and for governed SQL in the agent profile. The usual
  server has no ceiling, and its `read_query`, schema and sample tools don't read tags.
- Filters with whole values can still confirm a value that the caller already knows, and
  a metric over very few rows can come close to one. A filter also tells how a value is
  written, if the caller only got its case wrong.
- Definitions can show the name of a tagged column, and internal callers see the SQL that
  ran. Don't put a secret in a name, a description or a filter of the model.
- There is no key for how literals are logged. The agent audit leaves them out anyway.
