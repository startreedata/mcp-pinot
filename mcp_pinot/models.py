"""Typed input and output models for the Pinot MCP tools.

Returning these instead of opaque JSON strings gives every tool a documented
JSON Schema, advertised as ``outputSchema`` and returned as ``structuredContent``,
so MCP clients and LLMs can validate and parse results reliably. Models that wrap
pass-through Pinot REST payloads allow extra fields so no information is dropped
while the meaningful keys stay documented.
"""

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

_NAME_PATTERN = r"^(?:[A-Za-z0-9_-]+\.)?[A-Za-z0-9_-]+$"


class SchemaFieldSpec(BaseModel):
    """Typed Pinot column definition used by schema write tools."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)
    __pydantic_extra__: dict[str, JsonValue] = Field(init=False)

    name: str = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_-]+$")
    data_type: Literal[
        "INT",
        "LONG",
        "FLOAT",
        "DOUBLE",
        "BIG_DECIMAL",
        "BOOLEAN",
        "TIMESTAMP",
        "STRING",
        "BYTES",
        "JSON",
    ] = Field(alias="dataType", serialization_alias="dataType")
    single_value_field: bool = Field(
        default=True, alias="singleValueField", serialization_alias="singleValueField"
    )
    default_null_value: JsonValue = Field(
        default=None,
        alias="defaultNullValue",
        serialization_alias="defaultNullValue",
    )


class SchemaInput(BaseModel):
    """Structured Pinot schema accepted by create/update operations."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)
    __pydantic_extra__: dict[str, JsonValue] = Field(init=False)

    schema_name: str = Field(
        alias="schemaName",
        serialization_alias="schemaName",
        min_length=1,
        max_length=128,
        pattern=_NAME_PATTERN,
    )
    dimension_field_specs: list[SchemaFieldSpec] = Field(
        default_factory=list,
        alias="dimensionFieldSpecs",
        serialization_alias="dimensionFieldSpecs",
        max_length=10000,
    )
    metric_field_specs: list[SchemaFieldSpec] = Field(
        default_factory=list,
        alias="metricFieldSpecs",
        serialization_alias="metricFieldSpecs",
        max_length=10000,
    )
    date_time_field_specs: list[SchemaFieldSpec] = Field(
        default_factory=list,
        alias="dateTimeFieldSpecs",
        serialization_alias="dateTimeFieldSpecs",
        max_length=100,
    )
    primary_key_columns: list[str] | None = Field(
        default=None,
        alias="primaryKeyColumns",
        serialization_alias="primaryKeyColumns",
        max_length=100,
    )


class TableConfigInput(BaseModel):
    """Structured Pinot table configuration accepted by write tools."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)
    __pydantic_extra__: dict[str, JsonValue] = Field(init=False)

    table_name: str = Field(
        alias="tableName",
        serialization_alias="tableName",
        min_length=1,
        max_length=128,
        pattern=_NAME_PATTERN,
    )
    table_type: Literal["OFFLINE", "REALTIME"] = Field(
        alias="tableType", serialization_alias="tableType"
    )
    segments_config: dict[str, JsonValue] = Field(
        alias="segmentsConfig", serialization_alias="segmentsConfig"
    )
    table_index_config: dict[str, JsonValue] = Field(
        alias="tableIndexConfig", serialization_alias="tableIndexConfig"
    )
    tenants: dict[str, JsonValue] = Field(default_factory=dict)
    ingestion_config: dict[str, JsonValue] | None = Field(
        default=None,
        alias="ingestionConfig",
        serialization_alias="ingestionConfig",
    )


class ReadQueryOptions(BaseModel):
    """The Broker options callers may override for a single read query."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    num_groups_limit: int | None = Field(
        default=None,
        ge=1,
        le=1_000_001,
        description="Override Pinot's GROUP BY group limit for this request.",
    )
    use_multi_stage_engine: bool | None = Field(
        default=None,
        description=(
            "Select the multi-stage (true) or single-stage (false) engine. When left "
            "out, the server's setting decides. Joins, WITH, UNION, window functions "
            "and subqueries need true. With true, whole numbers need care: write "
            "x * 1.0 / y to keep the fraction, FLOOR(x / y) to drop it, and 2592000000 "
            "instead of 30 * 86400000, which does not fit in 32 bits. To calculate "
            "with a window function over a join, put the join in a subquery with a "
            "LIMIT above its number of rows, such as LIMIT 1000000000, or Pinot can "
            "use rows that the join removes. GROUP BY can use a column instead of an "
            "alias with the same name, so give the alias another name. To compare a "
            "multi-value column x with a value, or to group by it, write "
            "ARRAY_TO_MV(x)."
        ),
    )
    auto_rewrite_aggregation_type: bool | None = Field(
        default=None,
        description="Let Pinot select a SQL aggregation variant for the input type.",
    )


QueryExecutionLimitName = Literal[
    "numGroupsLimitReached",
    "maxRowsInJoinReached",
    "maxRowsInWindowReached",
    "mseLiteLeafStageLimitReached",
    "maxRowsInDistinctReached",
    "maxRowsWithoutChangeInDistinctReached",
    "maxExecutionTimeInDistinctReached",
]
QueryEarlyTerminationReason = Literal[
    "DISTINCT_MAX_ROWS",
    "DISTINCT_MAX_ROWS_WITHOUT_CHANGE",
    "DISTINCT_MAX_EXECUTION_TIME",
    "UNRECOGNIZED_NATIVE_REASON",
]


# How groups that Pinot dropped can have changed an answer: it reported dropping some;
# each server stopped at the LIMIT; the order depends on totals; or HAVING or GAPFILL
# came after.
GroupTrimming = Literal[
    "reported", "unordered", "by_value", "before_having", "before_gapfill"
]


class QueryExecutionMetadata(BaseModel):
    """Native execution evidence, independently of paging or dataset coverage."""

    model_config = ConfigDict(strict=True)

    completeness: Literal["complete", "partial", "unknown"] = "unknown"
    request_id: str | None = None
    native_query_id: int | str | None = None
    query_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    servers_queried: int | None = Field(default=None, ge=0)
    servers_responded: int | None = Field(default=None, ge=0)
    partial_result: bool | None = None
    execution_limit_reached: bool | None = Field(
        default=None,
        description="Any reported native execution limit or early termination.",
    )
    execution_limit_flags: dict[QueryExecutionLimitName, bool] = Field(
        default_factory=dict, max_length=7
    )
    early_termination_reasons: list[QueryEarlyTerminationReason] = Field(
        default_factory=list, max_length=4
    )
    row_limit_reached: bool = Field(
        default=False,
        description="The bounded SQL returned its row limit; not proof of more rows.",
    )
    native_stats: dict[str, int | float] = Field(default_factory=dict, max_length=32)
    unknown_reasons: list[str] = Field(default_factory=list)


class QueryExecutionResult(BaseModel):
    """Validated bounded rows and the broker's execution evidence."""

    columns: list[str] = Field(default_factory=list)
    column_types: list[str] = Field(
        default_factory=list,
        description=(
            "The broker's data type of each column, in order. Empty if the broker did "
            "not report one for every column."
        ),
    )
    rows: list[dict[str, Any]] = Field(default_factory=list)
    metadata: QueryExecutionMetadata = Field(default_factory=QueryExecutionMetadata)
    single_row: bool = Field(
        default=False,
        description="The SQL is an aggregation without GROUP BY, which has one row.",
    )
    offset_ignored: bool = Field(
        default=False,
        description="The SQL has an OFFSET that the single-stage engine ignores.",
    )
    group_trimming: GroupTrimming | None = Field(
        default=None,
        description="How groups that Pinot dropped can have changed the rows.",
    )


class QueryVerdict(BaseModel):
    """Whether a page of rows is the whole answer to its query."""

    status: Literal["complete", "truncated", "partial", "unknown"] = Field(
        default="unknown",
        description=(
            "complete: Pinot finished the query and no rows follow this page. "
            "truncated: more rows exist or can exist; if totals can be wrong too, "
            "next_step says so. "
            "partial: rows can be missing and totals can be wrong. "
            "unknown: the response does not show whether the answer is whole."
        ),
    )
    reason: (
        Literal[
            "MORE_ROWS",
            "QUERY_LIMIT_REACHED",
            "EXECUTION_LIMIT_REACHED",
            "SERVERS_MISSING",
            "PARTIAL_RESPONSE",
            "OFFSET_IGNORED",
            "GROUP_TRIMMING",
            "EVIDENCE_MISSING",
        ]
        | None
    ) = Field(
        default="EVIDENCE_MISSING",
        description="Why the status is not complete; null when it is.",
    )
    summary: str = Field(
        default="Pinot did not report whether it finished the query.",
        description="The verdict in one sentence.",
    )
    next_step: str | None = Field(
        default=(
            "Do not present these rows as the full answer; "
            "metadata.unknown_reasons lists what is missing."
        ),
        description="What to do about it, or null when there is nothing to do.",
    )


class QueryResult(BaseModel):
    """A page of rows produced by a read-only SQL query."""

    verdict: QueryVerdict = Field(
        default_factory=QueryVerdict,
        description=(
            "Read this first: whether these rows are the whole answer to the query, "
            "and what to do when they are not. It covers this query, not whether the "
            "table holds all of the data."
        ),
    )
    columns: list[str] = Field(
        default_factory=list, description="Column names, in result order."
    )
    rows: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Rows in this page; each row maps column name to value.",
    )
    row_count: int = Field(description="Number of rows returned in this page.")
    total_rows: int = Field(
        description="Rows the query returned before this page was sliced. Pinot may "
        "have already applied its own LIMIT, so this is rows fetched, not the table "
        "total."
    )
    offset: int = Field(description="Zero-based index of the first returned row.")
    has_more: bool = Field(
        description="True when more fetched rows remain beyond this page (not "
        "necessarily more rows in the underlying table)."
    )
    truncated: bool = Field(
        default=False,
        description=(
            "True when the server's own fetch bound cut the result. A LIMIT in the SQL "
            "does not count here, but it does in verdict."
        ),
    )
    metadata: QueryExecutionMetadata = Field(
        default_factory=QueryExecutionMetadata,
        description=(
            "Execution evidence; complete execution does not imply dataset coverage."
        ),
    )


class TableList(BaseModel):
    """A page of Pinot table names visible to this server."""

    tables: list[str] = Field(
        default_factory=list, description="Table names in this page."
    )
    table_count: int = Field(description="Number of tables in this page.")
    total_tables: int = Field(description="Total tables visible to this server.")
    offset: int = Field(description="Zero-based index of the first returned table.")
    has_more: bool = Field(description="True when more tables remain beyond this page.")


class ConnectionDiagnostics(BaseModel):
    """Diagnostics describing Pinot connectivity and a sample of tables.

    Only the declared fields below are surfaced. The client's internal ``config``
    block (broker host/port/scheme, controller URL, database) is intentionally
    NOT passed through, so connection internals are never exposed to callers.
    """

    connection_test: bool = Field(
        default=False,
        description=(
            "True when the broker answered, i.e. the query check below succeeded."
        ),
    )
    query_test: bool = Field(
        default=False,
        description=(
            "True when a trivial 'SELECT 1' succeeded through the same broker path "
            "read_query uses."
        ),
    )
    tables_test: bool = Field(
        default=False, description="True when the controller table listing succeeded."
    )
    dbapi_test: bool = Field(
        default=False,
        description=(
            "Informational: True when the optional pinotdb DB-API probe also "
            "succeeded. No tool uses that path, so false here does not mean the "
            "deployment is unhealthy — check query_test and tables_test instead."
        ),
    )
    error: str | None = Field(
        default=None,
        description=(
            "Names the checks that failed, or null when both required checks passed."
        ),
    )
    tables_count: int | None = Field(
        default=None, description="Number of tables discovered, when available."
    )
    sample_tables: list[str] = Field(
        default_factory=list, description="Up to five example table names."
    )


class FilterReloadResult(BaseModel):
    """Preview or outcome of hot-reloading the table access filter file."""

    model_config = ConfigDict(extra="allow")

    status: Literal["preview", "success", "error"] = Field(
        description="Whether the candidate filters were previewed, applied, or failed."
    )
    message: str = Field(description="Human-readable summary of the reload.")
    applied: bool = Field(
        default=False,
        description="True only when the in-memory allow-list was changed.",
    )
    previous_filter_count: int = Field(
        default=0, description="Number of allowed tables before the reload."
    )
    new_filter_count: int = Field(
        default=0, description="Number of allowed tables after the reload."
    )
    previous_filters: list[str] | None = Field(
        default=None,
        description="Allow-list patterns active before the operation; null means all.",
    )
    new_filters: list[str] | None = Field(
        default=None,
        description="Validated candidate patterns; null means all tables.",
    )
    confirmation_token: str | None = Field(
        default=None,
        description=(
            "Short-lived token bound to this exact filter preview; required to apply."
        ),
    )


class OperationResult(BaseModel):
    """Result of a schema or table-config create/update operation."""

    model_config = ConfigDict(extra="forbid")

    operation: Literal[
        "create_schema", "update_schema", "create_table", "update_table"
    ] = Field(description="Stable operation identifier.")
    resource_type: Literal["schema", "table"] = Field(
        description="Kind of Pinot resource targeted by the operation."
    )
    resource_name: str = Field(description="Exact schema or table name targeted.")
    status: Literal["preview", "success", "rejected"] = Field(
        default="success",
        description="Whether the operation was previewed, applied, or rejected.",
    )
    applied: bool = Field(
        default=False, description="True only when Pinot accepted a mutating request."
    )
    dry_run: bool = Field(
        default=False, description="True when no mutation was sent to Pinot."
    )
    message: str | None = Field(
        default=None, description="Human-readable detail, when provided."
    )
    warnings: list[str] = Field(
        default_factory=list, description="Safety or validation warnings."
    )
    verification_tool: Literal["get_schema", "get_table_config"] = Field(
        description="Read tool to call after a successful mutation."
    )
    confirmation_token: str | None = Field(
        default=None,
        description=(
            "Short-lived token bound to this exact preview; required to apply it."
        ),
    )
    response_summary: str | None = Field(
        default=None,
        description="Sanitized summary returned by the Pinot controller.",
    )


class TableSizeDetails(BaseModel):
    """Storage size for a table (Pinot ``GET /tables/{name}/size``).

    Declared fields document the common size metrics; any additional fields Pinot
    returns (per-segment breakdowns, etc.) are preserved.
    """

    model_config = ConfigDict(extra="allow")

    tableName: str | None = Field(default=None, description="The table name.")
    reportedSizeInBytes: int | None = Field(
        default=None,
        description="Size reported by the servers currently hosting the table's "
        "segments, in bytes.",
    )
    estimatedSizeInBytes: int | None = Field(
        default=None,
        description="Estimated size assuming every replica is present, in bytes.",
    )


class SegmentList(BaseModel):
    """Segment names for a table, grouped by table type."""

    model_config = ConfigDict(extra="allow")

    @model_validator(mode="before")
    @classmethod
    def _normalize(cls, data: Any) -> Any:
        # Some Pinot versions return a list of single-key maps, e.g.
        # ``[{"OFFLINE": [...]}, {"REALTIME": [...]}]``. Merge into one mapping so
        # the result is always an object keyed by table type.
        if isinstance(data, list):
            merged: dict[str, Any] = {}
            for item in data:
                if isinstance(item, dict):
                    merged.update(item)
            return merged
        return data

    OFFLINE: list[str] | None = Field(
        default=None, description="OFFLINE segment names in this page, when present."
    )
    REALTIME: list[str] | None = Field(
        default=None, description="REALTIME segment names in this page, when present."
    )
    total_segments: int | None = Field(
        default=None, description="Total segments across all types before paging."
    )
    returned_segments: int | None = Field(
        default=None, description="Number of segment names returned in this page."
    )
    offset: int | None = Field(
        default=None, description="Zero-based offset of the first segment in this page."
    )
    has_more: bool | None = Field(
        default=None, description="True when more segments remain beyond this page."
    )


class SegmentIndexDetails(BaseModel):
    """Per-column index metadata for a single segment."""

    model_config = ConfigDict(extra="allow")

    indexes: Any = Field(
        default=None,
        description="Per-column index metadata (index types present on each column).",
    )
    columns: Any = Field(
        default=None, description="Per-column metadata for the segment, when present."
    )


class SegmentMetadataPage(BaseModel):
    """A deterministic page of segment metadata for one Pinot table."""

    segments: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "Metadata keyed by exact segment name. Values can include row counts, "
            "sizes, time boundaries, and column/index details returned by Pinot."
        ),
    )
    returned_segments: int = Field(
        description="Number of segment metadata objects in this page."
    )
    total_segments: int = Field(
        description="Total segment metadata objects fetched before paging."
    )
    offset: int = Field(description="Zero-based index of the first returned segment.")
    has_more: bool = Field(
        description="True when more fetched segment metadata remains after this page."
    )


class PinotSchema(BaseModel):
    """A Pinot table schema definition (column field specs)."""

    model_config = ConfigDict(extra="allow")

    schemaName: str | None = Field(default=None, description="The schema name.")
    dimensionFieldSpecs: list[dict[str, Any]] | None = Field(
        default=None, description="Dimension (attribute) column specifications."
    )
    metricFieldSpecs: list[dict[str, Any]] | None = Field(
        default=None, description="Metric (aggregatable measure) column specifications."
    )
    dateTimeFieldSpecs: list[dict[str, Any]] | None = Field(
        default=None, description="Date/time column specifications."
    )
    primaryKeyColumns: list[str] | None = Field(
        default=None, description="Primary key columns, for upsert-enabled tables."
    )


class TableConfig(BaseModel):
    """A Pinot table configuration (``GET /tables/{name}``)."""

    model_config = ConfigDict(extra="allow")

    tableName: str | None = Field(default=None, description="The table name.")
    tableType: str | None = Field(
        default=None, description="Table type: 'OFFLINE' or 'REALTIME'."
    )
    segmentsConfig: dict[str, Any] | None = Field(
        default=None,
        description="Retention, replication, and time-column settings.",
    )
    tableIndexConfig: dict[str, Any] | None = Field(
        default=None, description="Index configuration (inverted, sorted, range, ...)."
    )
    tenants: dict[str, Any] | None = Field(
        default=None, description="Broker and server tenant assignment."
    )
    ingestionConfig: dict[str, Any] | None = Field(
        default=None, description="Ingestion / transform configuration, when present."
    )


class TableConfigResult(BaseModel):
    """Canonical shape for one-sided and hybrid Pinot table configurations."""

    table_name: str = Field(description="Base table name requested by the caller.")
    offline: TableConfig | None = Field(
        default=None, description="OFFLINE configuration, when present/requested."
    )
    realtime: TableConfig | None = Field(
        default=None, description="REALTIME configuration, when present/requested."
    )


class TableConfigSchema(BaseModel):
    """Combined table configuration and schema (``GET /tableConfigs/{name}``).

    ``schema_data`` uses the JSON alias ``schema`` so the wire format and advertised
    output schema match Pinot without shadowing Pydantic's ``schema`` attribute.
    """

    model_config = ConfigDict(extra="allow")

    tableName: str | None = Field(default=None, description="The table name.")
    offline: dict[str, Any] | None = Field(
        default=None, description="OFFLINE table configuration, when present."
    )
    realtime: dict[str, Any] | None = Field(
        default=None, description="REALTIME table configuration, when present."
    )
    schema_data: dict[str, Any] | None = Field(
        default=None,
        alias="schema",
        serialization_alias="schema",
        description="Pinot schema definition associated with the table.",
    )
