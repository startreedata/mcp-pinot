# Settle a migrated model

`scripts/semantic_author.py migrate` turns a model in the proposal's `psm:` syntax into a
draft. It decides nothing for the owner. Anything it can't move or check stays under
`unresolved_migration`, and the server refuses a draft with that key. The
[key mapping](semantic-layer.md#models-in-the-proposal-syntax) lists what moves.

## A worked example

This synthetic model has the kinds of blockers that an airline model of the proposal can
have. Save it as `flights.psm.yaml`:

```yaml
psm: pinot.semantic/v0
id: flights
version: 1.0.0
owner: flight-data-team
description: Synthetic flights.
dataset:
  table: airlineStats
columns:
  ArrDelay: {sensitivity: internal, usable: [measure]}
measures:
  - id: arrival_delay
    aggregation: avg
    column: ArrDelay
    null_semantics: default_is_missing
    default_value: -2147483648
  - id: longest_arrival_delay
    aggregation: max
    column: ArrDelay
    null_semantics: default_is_missing
    default_value: -2147483648
metrics:
  - {id: avg_arrival_delay, measure: arrival_delay, description: Average arrival delay.}
  - {id: max_arrival_delay, measure: longest_arrival_delay, description: Longest delay.}
policy:
  audiences: {analysts: {}}
```

```bash
python scripts/semantic_author.py migrate flights.psm.yaml --output flights.draft.yaml
```

It exits with status 2. There are four `UNRESOLVED` entries and one `PROBLEM`:

| Reported | What the owner has to decide or check |
| --- | --- |
| `columns.ArrDelay.usable` | The proposal limited the column to measures. This format has only `true` and `false`. |
| `measures.arrival_delay.default_value` | Whether `-2147483648` is the default that Pinot stores for a missing `ArrDelay`. |
| `measures.longest_arrival_delay.default_value` | The same check for the second measure. |
| `policy.audiences` | Who may reach the server, as this format has no audiences. |
| `measures[longest_arrival_delay]` (problem) | `max` returns a stored value, but `ArrDelay` has `value_exposure: none`. |

## Owner decisions

Work on the draft and keep the proposal as it was. For each choice, record who made it
and why. If the owner hasn't decided, leave the entry there, so the draft stays refused.

**`usable`.** `usable: false` closes the column to everything, so both measures and their
metrics can't stay. `usable: true` allows more than measures: `sensitivity`, `classes`
and `value_exposure` are then what limits the column, as
[column governance](column-governance.md) describes. Choose `true` only if the owner
accepts every use that these allow.

**Missing values.** `missing: skip` leaves out whatever default Pinot has for the column.
Read the table's schema: use the `defaultNullValue` of the field, or Pinot's default for
its type and role if it has none. The defaults differ between dimension and metric
fields. If it isn't the value in `default_value`, don't delete the entry. `skip` would
leave out other rows than the proposal did.

**Audiences.** Restrict who can reach the server or grant access through the
[agent profile](agent-profile.md), and check that this matches the proposal's audiences.
Deleting the entry alone restricts nothing.

**The maximum.** `value_exposure: none` means that no stored value comes out, and a
maximum is one. The owner has two choices:

1. Keep the column closed and take `longest_arrival_delay` and `max_arrival_delay` out of
   the model. Say so to the people who use that number.
2. Decide that its values may come out, and give `ArrDelay` another `value_exposure`,
   such as `enumerated`. This opens more than the maximum: callers who write SQL may see
   values of the column too.

Nothing picks between these, and the tool never drops a measure or opens a column.

For example, an owner who chooses `usable: true`, has confirmed the default and the
audiences, and wants to keep the column closed makes these edits to
`flights.draft.yaml`:

- add `usable: true` to `columns.ArrDelay`,
- delete the `longest_arrival_delay` measure and the `max_arrival_delay` metric,
- delete `unresolved_migration` once every entry in it is settled.

## Validate

```bash
mcp-pinot semantic validate --offline flights.draft.yaml
mcp-pinot semantic validate flights.draft.yaml
```

The first command checks only the file. The second also checks it against Pinot, so run
it on the cluster that will serve the model. The draft stays `status: draft`. Passing
these checks approves nothing; the owner changes `status` after review. Saved queries also
have to be run and checked again, since `verified` isn't carried over.

## A model for one tenant

A proposal with `dataset.tenant`, or `{{tenant}}` in a saved query, gets no draft. A
draft without them would answer with the rows of every tenant.

1. Keep the proposal unchanged. Note its tenant column, the type of that column and any
   other limits it sets.
2. The owner writes a model in [this server's format](semantic-layer.md) by hand, with no
   tenant keys and no `{{tenant}}`, and keeps it `status: draft`. Don't put it in a model
   folder that a running server reads.
3. Bind the dataset to the tenant column in a tenant file and follow
   [tenant mode](tenant-mode.md). The server adds the predicate itself. Tenant mode
   serves approved models only, so the owner's approval comes with this setup.
4. Run the [tenant proof](tenant-proof.md) on staging before any tenant gets access.

A server without `--agent-tenants` applies no tenant predicate, so don't load the model
into one that anybody who is limited to a tenant can reach.
