---
name: pinot-analytics
description: Answer questions from Apache Pinot or StarTree Cloud data with the StarTree Pinot tools. Use when the user asks about metrics, counts, trends or tables in Pinot, or wants to inspect or change a Pinot schema or table config.
---

# Working with Pinot through the StarTree Pinot tools

## Use defined metrics where there are any

If `find_metrics` is among your tools, some tables have metrics with a checked definition. For a number from them:

1. Call `find_metrics` with the user's question. If the result says that a word has several meanings, ask the user which one is meant.
2. Call `query_metrics` with the metrics and dimensions that fit, or `run_verified_query` if one of the checked questions fits. Use `lookup_values` if you aren't sure how a value is written.
3. Read `verdict` first. Truncated rows are not a total, and a refusal has no numbers: follow `next_step` or ask the user, and never guess.
4. Tell the user which time the numbers cover, and pass on the notices.

Write SQL only for what the metrics don't cover, and say then that the definition is your own.

## Find the data before you query it

1. Call `list_tables` to see what exists. Results are paginated; follow `has_more` with `offset` when the list is long.
2. Pick candidate tables by name, then call `get_schema` for each. A table's schema name is normally the table name without an `_OFFLINE` or `_REALTIME` suffix.
3. Note the time column and the dimensions and metrics you need. Call `get_table_config` when you need indexing or ingestion details, for example to see whether a column has an index before filtering on it.

## Query carefully

- `read_query` runs one read-only `SELECT` or `WITH ... SELECT`. Anything else is rejected, so don't try to write data with it.
- Real-time tables can hold billions of rows. Filter on the time column, aggregate rather than selecting raw rows, and always include a `LIMIT`.
- Results come back a page at a time, and each page runs the query again. Before you read past the first page, add an `ORDER BY` that makes the order unique, such as the time column plus a key column, or the group-by columns of an aggregation. Without it, pages can overlap or skip rows, especially on a real-time table. Fetch the next page with `offset` only if `has_more` is true and the user needs more.
- Quote identifiers that clash with SQL keywords using double quotes.
- Summarize what the numbers show, and include the SQL you ran so the user can check it.

## When something fails

- For an unknown table or column, re-read the schema and correct the name. Don't retry the same query unchanged.
- For a timeout or connection error, call `test_connection` to see whether the broker or the controller is unreachable, then retry once it passes.
- For a permission error, tell the user which call was refused. Their credentials may be read-only on purpose.

## Changing schemas, table configs or table filters

`create_schema`, `update_schema`, `create_table_config` and `update_table_config` change the cluster. `reload_table_filters` changes only which tables this server exposes, by reloading the filter file named in `PINOT_TABLE_FILTER_FILE`; it fails when no filter file is configured. All five follow the same steps:

1. Call the tool with `dry_run=true` first and show the user exactly what would change.
2. Apply it with `dry_run=false` and the preview's `confirmation_token` only after the user explicitly confirms. The token expires and works once, so preview again if the user changes their mind about any detail.
3. Never chain a preview and an apply in one step on your own initiative.
