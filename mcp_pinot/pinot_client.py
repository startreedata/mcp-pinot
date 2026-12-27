import base64
from collections.abc import Mapping, Sequence
from fnmatch import fnmatch
import hashlib
import json
import math
import re
from threading import Lock
import time
from typing import Any
import unicodedata
from urllib.parse import quote, unquote, urlencode
from uuid import uuid4

from pinotdb import DataError, NativeQueryResult, connect
from pinotdb.native import decode_query_response
import requests

from . import agent_audit
from .config import PinotConfig, get_logger, reload_table_filters_from_file
from .models import (
    QueryEarlyTerminationReason,
    QueryExecutionMetadata,
    QueryExecutionResult,
    ReadQueryOptions,
)
from .query_shape import (
    group_trimming,
    ignores_offset,
    mixes_up_groups,
    needs_multi_stage,
    returns_one_row,
    selects_aggregation,
)
from .semantic import deadlines
from .sql_text import (
    DEFAULT_DATABASE,
    BoundedQuery,
    bound_rows,
    read_statement,
    referenced_tables,
)

logger = get_logger()

MAX_QUERY_ROWS = 10_501
# How many segments a bulk metadata answer may leave out before nothing is recorded.
MAX_SINGLE_SEGMENTS = 64
_QUERY_STAT_FIELDS = (
    "timeUsedMs",
    "numDocsScanned",
    "totalDocs",
    "numEntriesScannedInFilter",
    "numEntriesScannedPostFilter",
    "numSegmentsQueried",
    "numSegmentsProcessed",
    "numSegmentsMatched",
    "numConsumingSegmentsQueried",
    "minConsumingFreshnessTimeMs",
    "numRowsResultSet",
    "offlineThreadCpuTimeNs",
    "realtimeThreadCpuTimeNs",
    "offlineSystemActivitiesCpuTimeNs",
    "realtimeSystemActivitiesCpuTimeNs",
    "offlineResponseSerializationCpuTimeNs",
    "realtimeResponseSerializationCpuTimeNs",
    "brokerReduceTimeMs",
)
_EARLY_TERMINATION_REASONS: dict[str, QueryEarlyTerminationReason] = {
    "DISTINCT_MAX_ROWS": "DISTINCT_MAX_ROWS",
    "DISTINCT_MAX_ROWS_WITHOUT_CHANGE": "DISTINCT_MAX_ROWS_WITHOUT_CHANGE",
    "DISTINCT_MAX_EXECUTION_TIME": "DISTINCT_MAX_EXECUTION_TIME",
}


def broker_error_codes(exceptions: object) -> tuple[int, ...]:
    """Extract up to 32 distinct native error codes without copying error text."""
    if not isinstance(exceptions, list):
        return ()
    codes: dict[int, None] = {}
    for exception in exceptions:
        if isinstance(exception, dict):
            code = exception.get("errorCode")
            if type(code) is int and -(2**31) <= code < 2**31:
                codes[code] = None
                if len(codes) == 32:
                    break
    return tuple(codes)


# Pinot reports its response size cap with the code of an unavailable broker.
_RESPONSE_CAP = re.compile(
    r"Serialized query response size \d+ exceeds threshold \d+ "
    r"for requestId -?\d+ from broker \S+"
)


def response_size_capped(exceptions: object) -> bool:
    """Tell whether all native errors say that the response was over its size cap."""
    if not isinstance(exceptions, list) or not exceptions:
        return False
    return all(
        isinstance(item, dict)
        and item.get("errorCode") == 503
        and isinstance(message := item.get("message"), str)
        and _RESPONSE_CAP.fullmatch(message) is not None
        for item in exceptions
    )


# How long the semantic layer waits for the facts about one table.
_DEFINITION_SECONDS = 10
# What the controller says about a table that isn't there, before Pinot 1.4 and since.
_NO_TABLE = ("'schema' cannot be null", "Schema does not exist")


class PinotBrokerQueryError(ValueError):
    """A Broker query failure with public numeric codes and sanitized text."""

    def __init__(
        self, exceptions: list[dict[str, Any]], needs_multi_stage_engine: bool = False
    ) -> None:
        super().__init__(
            "Pinot rejected the SQL query. Check table, column, and function names, "
            "function arguments, and query syntax."
        )
        self.broker_error_codes = broker_error_codes(exceptions)
        self.response_size_capped = response_size_capped(exceptions)
        # What the single-stage engine says when the other one can run the query.
        self.needs_multi_stage_engine = needs_multi_stage_engine or any(
            "only supported by the multi-stage query engine"
            in str(exception.get("message"))
            for exception in exceptions
        )


class BeforeSubmission(requests.Timeout):
    """The call ran out of time before the client sent a statement."""


class MalformedAnswerError(ValueError):
    """An answer to a query that isn't in the form that Pinot documents."""


def get_auth_credentials(config: PinotConfig) -> tuple[str | None, str | None]:
    """Extract authentication credentials for PinotDB connection"""
    token = config.current_token()
    if token:
        return "", token  # Empty username, full token (incl. any Bearer) as password
    elif config.username and config.password:
        return config.username, config.password
    return None, None


def test_connection_query(connection: Any) -> None:
    """Test connection with a simple query"""
    test_cursor = connection.cursor()
    test_cursor.execute("SELECT 1")
    test_result = test_cursor.fetchall()
    logger.debug(f"Connection test successful: {test_result}")


# URL pattern constants
class PinotEndpoints:
    QUERY_SQL = "query/sql"
    TABLES = "tables"
    SCHEMAS = "schemas"
    TABLE_SIZE = "tables/{}/size"
    SEGMENTS = "segments/{}"
    SEGMENT_METADATA = "segments/{}/metadata"
    SEGMENT_DETAIL = "segments/{}/{}/metadata?columns=*"
    TABLE_CONFIG = "tableConfigs/{}"


_FORBIDDEN_PATH_COMPONENT_CHARS = frozenset("/\\?#")


def validate_pinot_path_component(value: str, component_name: str) -> str:
    """Validate one untrusted value before it is used as a Pinot URL segment.

    Validation also examines repeatedly percent-decoded forms so encoded traversal
    and delimiter payloads cannot become dangerous in an upstream proxy or client.
    The original, validated value is returned for callers that do not build URLs.
    """
    if not isinstance(value, str) or not value:
        raise ValueError(f"{component_name} must be a non-empty string.")

    candidate = value
    for decoding_round in range(6):
        if candidate in {".", ".."}:
            raise ValueError(f"{component_name} must not be a traversal segment.")
        if any(char in _FORBIDDEN_PATH_COMPONENT_CHARS for char in candidate):
            raise ValueError(f"{component_name} contains a URL path delimiter.")
        if any(unicodedata.category(char) == "Cc" for char in candidate):
            raise ValueError(f"{component_name} contains a control character.")
        decoded = unquote(candidate)
        if decoded == candidate:
            return value
        if decoding_round == 5:
            raise ValueError(
                f"{component_name} contains excessive percent-encoding layers."
            )
        candidate = decoded

    raise AssertionError("unreachable percent-decoding state")


def encode_pinot_path_component(value: str, component_name: str) -> str:
    """Validate and percent-encode a value as exactly one Pinot URL segment."""
    validate_pinot_path_component(value, component_name)
    return quote(value, safe="")


def create_connection(config: PinotConfig) -> connect:
    """Create Pinot connection with proper authentication handling"""
    try:
        auth_username, auth_password = get_auth_credentials(config)

        logger.debug(
            f"Creating connection to {config.broker_host}:{config.broker_port} "
            f"with MSQE={config.use_msqe}"
        )
        auth_method = "token" if config.token else "username/password"
        logger.debug(f"Database: {config.database}, Auth method: {auth_method}")

        connection = connect(
            host=config.broker_host,
            port=config.broker_port,
            path="/query/sql",
            scheme=config.broker_scheme,
            username=auth_username,
            password=auth_password,
            use_multistage_engine=config.use_msqe,
            database=config.database,
            extra_conn_args={
                "timeout": config.query_timeout,
                "verify": True,
                "retries": 3,
                "backoff_factor": 1.0,
            },
        )

        test_connection_query(connection)
        return connection

    except Exception as e:
        logger.error(f"Failed to create Pinot connection: {e}")
        logger.error(
            f"Connection details - Host: {config.broker_host}, "
            f"Port: {config.broker_port}, Scheme: {config.broker_scheme}"
        )
        raise


class PinotClient:
    def __init__(
        self,
        config: PinotConfig,
        *,
        broker_parameters: Mapping[str, str] | None = None,
    ):
        """Talk to Pinot with the credentials of ``config``.

        ``broker_parameters`` go into the URL of every generated query, as a tenant
        client of the agent profile needs for a broker row-filter template. The
        server sets them. An empty mapping means a tenant with a static row
        policy. Only non-tenant clients omit this argument.
        """
        self.config = config
        self.broker_parameters = (
            dict(broker_parameters) if broker_parameters is not None else None
        )
        self.insights: list[str] = []
        self._conn = None
        # Store filters separately to avoid mutating config
        self._included_tables = config.included_tables
        self._config_lock = Lock()  # For thread-safe filter updates

    def reload_table_filters(
        self,
        dry_run: bool = True,
        *,
        expected_filters: list[str] | None = None,
        require_expected: bool = False,
    ) -> dict[str, Any]:
        """Preview or reload filters from the configured file without restarting.

        This allows dynamic updates to the table access list by:
        1. Editing the YAML filter file
        2. Calling this method to reload the configuration

        Args:
            dry_run: Validate and report the candidate filters without applying them.
                Defaults to ``True`` so direct/library callers are preview-first too.
            expected_filters: Exact candidate approved by the preceding preview.
            require_expected: Reject the apply if the file no longer produces the
                expected candidate, preventing preview/apply time-of-check races.

        Returns:
            dict: Preview/application status with previous and new filters and counts.

        Raises:
            ValueError: If no table filter file is configured
            FileNotFoundError: If the filter file doesn't exist
            yaml.YAMLError: If the file contains invalid YAML
        """
        if not self.config.table_filter_file:
            raise ValueError(
                "No table filter file configured. "
                "Set PINOT_TABLE_FILTER_FILE to enable hot-reload."
            )

        action = "Previewing" if dry_run else "Reloading"
        logger.info(f"{action} table filters from {self.config.table_filter_file}")

        # Load new filters (validates file exists and parses YAML)
        new_filters = reload_table_filters_from_file(self.config.table_filter_file)
        if require_expected and new_filters != expected_filters:
            raise ValueError(
                "Table filter file changed after preview; preview the current file "
                "again and confirm the new candidate."
            )

        # Snapshot and, unless this is a preview, atomically update the filters.
        with self._config_lock:
            old_filters = (
                list(self._included_tables)
                if self._included_tables is not None
                else None
            )
            old_count = len(old_filters) if old_filters else 0
            if not dry_run:
                self._included_tables = new_filters
            new_count = len(new_filters) if new_filters else 0

        if dry_run:
            logger.info(f"Table filter preview: {old_count} -> {new_count} patterns")
        else:
            logger.info(f"Table filters reloaded: {old_count} -> {new_count} patterns")

        return {
            "status": "preview" if dry_run else "success",
            "message": (
                "Table filters validated; no change applied"
                if dry_run
                else "Table filters reloaded successfully"
            ),
            "applied": not dry_run,
            "previous_filter_count": old_count,
            "new_filter_count": new_count,
            "previous_filters": old_filters,
            "new_filters": new_filters,
        }

    def _create_auth_headers(self, *, controller: bool = False) -> dict[str, str]:
        """Create HTTP headers with authentication based on configuration"""
        headers = {"accept": "application/json", "Content-Type": "application/json"}

        token = (
            (self.config.controller_token or self.config.current_token())
            if controller
            else self.config.current_token()
        )
        username = (
            (self.config.controller_username or self.config.username)
            if controller
            else self.config.username
        )
        password = (
            (self.config.controller_password or self.config.password)
            if controller
            else self.config.password
        )

        if token:
            headers["Authorization"] = token
        elif username and password:
            creds_str = f"{username}:{password}"
            credentials = base64.b64encode(creds_str.encode()).decode()
            headers["Authorization"] = f"Basic {credentials}"

        if self.config.database:
            headers["database"] = self.config.database

        return headers

    def http_request(
        self,
        url: str,
        method: str = "GET",
        json_data: dict[str, Any] | None = None,
        *,
        timeout_seconds: float | None = None,
    ) -> requests.Response:
        """Make HTTP request with authentication headers and timeout handling"""
        is_controller = url.rstrip("/").startswith(
            self.config.controller_url.rstrip("/") + "/"
        )
        headers = self._create_auth_headers(controller=is_controller)
        timeout = self._request_timeouts(timeout_seconds)

        try:
            if method.upper() == "POST":
                response = requests.post(
                    url,
                    headers=headers,
                    json=json_data,
                    timeout=timeout,
                    verify=True,
                )
            else:
                response = requests.get(
                    url,
                    headers=headers,
                    timeout=timeout,
                    verify=True,
                )
            response.raise_for_status()
            return response
        except requests.exceptions.Timeout:
            logger.error(f"HTTP request timeout for {url}")
            raise
        except Exception as e:
            logger.error(f"HTTP request failed for {url}: {e}")
            raise

    def _request_timeouts(self, timeout_seconds: float | None) -> tuple[float, float]:
        """Cap connection/read thresholds without changing shared configuration.

        HTTP timeouts bound network inactivity, not native cancellation or a
        wall-clock limit against a peer that continuously streams response bytes.
        """
        if budget := deadlines.current():
            remaining = budget.left_ms() / 1000
            if remaining <= 0:
                raise BeforeSubmission("The agent call has no time left for Pinot.")
            timeout_seconds = (
                remaining
                if timeout_seconds is None
                else min(remaining, timeout_seconds)
            )
        if timeout_seconds is None:
            return self.config.connection_timeout, self.config.request_timeout
        if (
            type(timeout_seconds) not in (int, float)
            or not math.isfinite(timeout_seconds)
            or timeout_seconds <= 0
        ):
            raise ValueError("timeout_seconds must be a positive finite number.")
        connect = min(self.config.connection_timeout, timeout_seconds / 2)
        read = min(self.config.request_timeout, timeout_seconds - connect)
        return connect, read

    def get_connection(self):
        """Get or create a reusable connection"""
        try:
            if self._conn is None:
                self._conn = create_connection(self.config)
            else:
                # Test if connection is still alive
                test_connection_query(self._conn)
            return self._conn
        except Exception as e:
            logger.warning(f"Connection test failed, creating new connection: {e}")
            self._conn = create_connection(self.config)
            return self._conn

    def test_connection(self) -> dict[str, Any]:
        """Test connectivity the way the tools use it and return diagnostics.

        Each check runs independently and through the same code path as the tool it
        stands in for — the query check via :meth:`execute_query_with_metadata` (what
        ``read_query`` uses) and the listing check via :meth:`get_tables` (what
        ``list_tables`` uses). An earlier version probed through the pinotdb DB-API
        connection instead, which no tool uses: against a broker whose response
        pinotdb rejects (``check_sufficient_responded``) it reported every check
        failed on a deployment where every tool worked, sending operators to chase
        endpoints and credentials that were fine.

        The DB-API probe is still run, but only as an informational ``dbapi_test``
        signal: it never decides whether the deployment is healthy.
        """
        result: dict[str, Any] = {
            "connection_test": False,
            "query_test": False,
            "tables_test": False,
            "dbapi_test": False,
            "error": None,
            "config": {
                "broker_host": self.config.broker_host,
                "broker_port": self.config.broker_port,
                "broker_scheme": self.config.broker_scheme,
                "controller_url": self.config.controller_url,
                "database": self.config.database,
                "use_msqe": self.config.use_msqe,
                "has_token": bool(self.config.token),
                "has_username": bool(self.config.username),
                "timeout_config": {
                    "connection": self.config.connection_timeout,
                    "request": self.config.request_timeout,
                    "query": self.config.query_timeout,
                },
            },
        }

        failed: list[str] = []

        # Broker query check — the path read_query takes. A successful query also
        # proves the broker connection, so connection_test is derived from it
        # rather than from a separate client the tools never use.
        try:
            execution = self.execute_query_with_metadata(
                "SELECT 1 AS test_column", max_rows=1
            )
            if (
                execution.columns != ["test_column"]
                or execution.rows != [{"test_column": 1}]
                or type(execution.rows[0]["test_column"]) is not int
            ):
                raise ValueError("Pinot did not return the connection probe result.")
            result["query_result"] = execution.rows
            result["connection_test"] = True
            result["query_test"] = True
        except Exception as e:
            logger.error("Connection test: broker query failed: %s", e, exc_info=True)
            failed.append("broker query")

        # Controller listing check — the path list_tables takes.
        try:
            tables = self.get_tables()
            result["tables_test"] = True
            result["tables_count"] = len(tables)
            result["sample_tables"] = tables[:5] if tables else []
        except Exception as e:
            logger.error(
                "Connection test: controller table listing failed: %s", e, exc_info=True
            )
            failed.append("controller table listing")

        # Informational only: some brokers return responses the pinotdb DB-API
        # rejects even though the REST path the tools use works fine.
        try:
            cursor = self.get_connection().cursor()
            cursor.execute("SELECT 1")
            cursor.fetchall()
            result["dbapi_test"] = True
        except Exception as e:
            logger.info(
                "Connection test: optional pinotdb DB-API probe failed "
                "(does not affect any tool): %s",
                e,
            )

        if failed:
            result["error"] = (
                "Pinot connectivity check failed for: "
                + ", ".join(failed)
                + ". Verify endpoints, credentials, and network access; consult "
                "server logs for the correlation detail."
            )

        return result

    def execute_query_http(self, query: str) -> list[dict[str, Any]]:
        """Alternative query execution using HTTP requests directly to broker"""
        broker_url = f"{self.config.broker_scheme}://{self.config.broker_host}:{self.config.broker_port}/{PinotEndpoints.QUERY_SQL}"
        query_id = hashlib.sha256(query.encode()).hexdigest()[:16]
        logger.debug("Executing query via HTTP (query_id=%s)", query_id)

        query_options = f"timeoutMs={self.config.query_timeout * 1000}"
        if self.config.use_msqe:
            query_options += ";useMultistageEngine=true"
        payload = {
            "sql": query,
            "queryOptions": query_options,
        }

        response = self.http_request(broker_url, "POST", payload)
        result_data = response.json()

        # Check for query errors in response
        if result_data.get("exceptions"):
            logger.info(
                "Pinot rejected query syntax or semantics (query_id=%s, errors=%d)",
                query_id,
                len(result_data["exceptions"]),
            )
            raise ValueError(
                "Pinot rejected the SQL query. Check table, column, and function "
                "names, function arguments, and query syntax."
            )

        # Parse the result into pandas-like format
        if "resultTable" in result_data:
            columns = result_data["resultTable"]["dataSchema"]["columnNames"]
            rows = result_data["resultTable"]["rows"]

            # Convert to list of dictionaries
            result = [dict(zip(columns, row, strict=False)) for row in rows]
            logger.debug(f"HTTP query returned {len(result)} rows")
            return result
        else:
            logger.warning("No resultTable in response, returning empty result")
            return []

    def execute_query_with_metadata(
        self,
        query: str,
        max_rows: int = 501,
        *,
        timeout_seconds: float | None = None,
        request_id: str | None = None,
        application_name: str | None = None,
        query_options: ReadQueryOptions | None = None,
    ) -> QueryExecutionResult:
        """Execute bounded read-only SQL once, retaining native evidence.

        Missing execution metadata remains unknown, and partial execution remains
        partial even when rows exist. Complete execution is not proof that the SQL
        covered an entire dataset or that its LIMIT did not omit rows. This path
        never retries or falls back after an ambiguous submission.
        """
        self._request_timeouts(timeout_seconds)
        deadline = (
            time.monotonic() + timeout_seconds if timeout_seconds is not None else None
        )
        statement = self.validate_read_query(query)
        if type(max_rows) is not int or not 1 <= max_rows <= MAX_QUERY_ROWS:
            raise ValueError(f"max_rows must be between 1 and {MAX_QUERY_ROWS}")
        bounded = bound_rows(statement, max_rows)
        self._validate_table_access(bounded.sql)
        overrides = query_options if query_options is not None else ReadQueryOptions()
        multi_stage = (
            self.config.use_msqe
            if overrides.use_multi_stage_engine is None
            else overrides.use_multi_stage_engine
        )
        request_id = request_id if request_id is not None else uuid4().hex
        for value in (request_id, application_name):
            if value is not None and (
                not isinstance(value, str)
                or re.fullmatch(r"[A-Za-z0-9._:-]{1,128}", value) is None
            ):
                raise ValueError(
                    "Query correlation values require 1-128 safe characters."
                )
        remaining = deadline - time.monotonic() if deadline is not None else None
        if remaining is not None and remaining < 0.002:
            raise BeforeSubmission("Query budget expired before submission.")
        headers = self._create_auth_headers()
        with self._connect_for_one_query() as cursor:
            # Session/TLS setup consumes the same call budget as SQL work.
            remaining = deadline - time.monotonic() if deadline is not None else None
            if remaining is not None and remaining < 0.002:
                raise BeforeSubmission("Query budget expired before submission.")
            connect_timeout, read_timeout = self._request_timeouts(remaining)
            # Pinot stops first, so that it can say which part of it did not finish.
            query_timeout = min(
                self.config.query_timeout, read_timeout - min(1, read_timeout / 10)
            )
            options = [
                f"timeoutMs={int(query_timeout * 1000)}",
                f"clientQueryId={request_id}",
                # Pinot 1.6 and later refuse options written in the SQL itself.
                "sqlOptionsMode=REJECT",
            ]
            if deadlines.is_agent():
                # Use the same engine settings as the semantic broker probe.
                options.extend(
                    [
                        "workloadName=agents-internal",
                        "enableNullHandling=false",
                        "useApproximateFunction=false",
                        "enableMaterializedViewRewrite=false",
                        "ignoreMissingSegments=false",
                    ]
                )
            if mixes_up_groups(bounded.select):
                # This turns off the merge that does it.
                options.append("sortAggregateLimitThreshold=1")
            if multi_stage or overrides.use_multi_stage_engine is not None:
                options.append(f"useMultistageEngine={str(multi_stage).lower()}")
            if overrides.auto_rewrite_aggregation_type is not None:
                rewrite = str(overrides.auto_rewrite_aggregation_type).lower()
                options.append(f"autoRewriteAggregationType={rewrite}")
            if overrides.num_groups_limit is not None:
                options.append(f"numGroupsLimit={overrides.num_groups_limit}")
            if application_name is not None:
                options.append(f"applicationName={application_name}")
            sent = None
            if agent_audit.subject() is not None:
                sent = agent_audit.sending(
                    bounded.sql,
                    sorted(referenced_tables(bounded.sql)),
                    options,
                    request_id,
                )
            response = self._post_sql(
                cursor,
                bounded.sql,
                options,
                headers={**headers, "X-Correlation-Id": request_id},
                timeouts=(connect_timeout, read_timeout),
            )
            # BrokerReduceService rejects a nested FROM with this specific message.
            # A 500 alone can be a service failure, even for a nested query.
            if (
                response.status_code == 500
                and not multi_stage
                and needs_multi_stage(bounded.select)
                and response.content.strip()
                == b"Nested query is not supported without gapfill"
            ):
                raise PinotBrokerQueryError([], needs_multi_stage_engine=True)
            response.raise_for_status()
            native = self._decode_answer(response, bounded.sql)
            if sent:
                sent.answered(native)
        if deadline is not None and time.monotonic() >= deadline:
            raise requests.Timeout("Query budget expired before response validation.")
        result = self._project_native_result(native, request_id, bounded, multi_stage)
        if deadline is not None and time.monotonic() >= deadline:
            raise requests.Timeout("Query budget expired during response validation.")
        return result

    def run_generated_query(
        self,
        sql: str,
        *,
        table: str,
        options: Sequence[str],
        timeout_ms: int,
        request_id: str,
    ) -> NativeQueryResult:
        """Run SQL that the server wrote for one table, and return all Pinot says.

        A partial answer and Pinot's own errors are part of the result, because the
        caller decides what they are worth. This never retries.
        """
        self._validate_table_name_access(table)
        connect_timeout: float = self.config.connection_timeout
        read_timeout: float = self.config.request_timeout
        seconds = min(
            timeout_ms / 1000,
            self.config.query_timeout,
            read_timeout - min(1, read_timeout / 10),
        )
        headers = self._create_auth_headers()
        with self._connect_for_one_query() as cursor:
            if budget := deadlines.current():
                seconds = min(seconds, budget.statement_ms / 1000)
                # Client setup consumed part of the call too. Cap the HTTP wait
                # at dispatch even when the broker ignores its own timeout.
                connect_timeout, read_timeout = self._request_timeouts(seconds)
                seconds = min(seconds, budget.left_ms() / 1000)
                if seconds < 0.001:
                    raise BeforeSubmission("The agent call has no time left for Pinot.")
            if self.broker_parameters is not None:
                options = (*options, "workloadName=agents-tenant")
            elif deadlines.is_agent():
                options = (*options, "workloadName=agents-internal")
            sent = agent_audit.sending(sql, (table,), options, request_id)
            response = self._post_sql(
                cursor,
                sql,
                [
                    f"timeoutMs={int(seconds * 1000)}",
                    f"clientQueryId={request_id}",
                    "sqlOptionsMode=REJECT",
                    *options,
                ],
                headers={**headers, "X-Correlation-Id": request_id},
                timeouts=(
                    min(connect_timeout, seconds),
                    min(read_timeout, seconds + 5),
                ),
                parameters=self.broker_parameters,
            )
            response.raise_for_status()
            native = self._decode_answer(response, sql)
            if sent:
                sent.answered(native)
            return native

    @property
    def database(self) -> str:
        """Name the database that the server reads, or nothing for the default one."""
        return self.config.database

    def is_table_visible(self, table_name: str) -> bool:
        """Tell whether the table filter lets this server show a table."""
        return bool(self._filter_tables([table_name]))

    def get_table_definition(self, table_name: str) -> dict[str, Any] | None:
        """Return a table's schema and configs, or None if there is no such table."""
        try:
            definition = self.get_tableconfig_schema_detail(
                table_name, timeout_seconds=_DEFINITION_SECONDS
            )
        except requests.HTTPError as exc:
            response = exc.response
            # The status is 500 then. A 404 can also mean that the address is wrong.
            if (
                response is not None
                and response.status_code in {404, 500}
                and any(text in response.text for text in _NO_TABLE)
            ):
                return None
            raise
        if not isinstance(definition, dict):
            raise requests.exceptions.InvalidJSONError(
                "The controller's answer about a table is not an object."
            )
        return definition

    def _connect_for_one_query(self) -> Any:
        # Let the SDK create and close its own request-local HTTP client.
        # This keeps credentials and options isolated across concurrent calls.
        return connect(
            host=self.config.broker_host,
            port=self.config.broker_port,
            scheme=self.config.broker_scheme,
            path="/query/sql",
            verify_ssl=True,
        )

    @staticmethod
    def _post_sql(
        cursor: Any,
        sql: str,
        options: Sequence[str],
        *,
        headers: dict[str, str],
        timeouts: tuple[float, float],
        parameters: Mapping[str, str] | None = None,
    ) -> Any:
        connect_timeout, read_timeout = timeouts
        url = cursor.url
        if parameters:
            url += ("&" if "?" in url else "?") + urlencode(dict(parameters))
        # Post through the SDK's session, not execute_native(): that formats the SQL
        # with % even without parameters, so '%%' would reach Pinot as '%' and '%('
        # would not reach it at all.
        return cursor.session.post(
            url,
            json={"sql": sql, "queryOptions": ";".join(options)},
            headers=headers,
            # Both httpx (pinotdb 9) and httpx2 (10) accept a tuple in
            # connect, read, write, pool order.
            timeout=(connect_timeout, read_timeout, read_timeout, connect_timeout),
        )

    @staticmethod
    def _decode_answer(response: Any, sql: str) -> NativeQueryResult:
        try:
            return decode_query_response(response.json(), sql=sql)
        except (DataError, ValueError, RecursionError) as exc:
            raise MalformedAnswerError(
                "Pinot returned malformed query execution evidence."
            ) from exc

    @staticmethod
    def _project_native_result(
        native: NativeQueryResult,
        request_id: str,
        bounded: BoundedQuery,
        multi_stage: bool,
    ) -> QueryExecutionResult:
        """Project SDK evidence into a bounded, payload-safe MCP response."""
        if native.exceptions:
            wrong_engine = not multi_stage and (
                needs_multi_stage(bounded.select)
                # Before 1.6, about SELECT x ... GROUP BY x HAVING COUNT(*) > 1. With an
                # aggregation in SELECT, a column is missing from GROUP BY.
                or (
                    "Failed to find SELECT expression" in str(native.exceptions)
                    and bounded.select.args.get("group") is not None
                    and not selects_aggregation(bounded.select)
                )
            )
            raise PinotBrokerQueryError(
                native.exceptions, needs_multi_stage_engine=wrong_engine
            )
        if (
            not multi_stage
            and needs_multi_stage(bounded.select)
            and "stageStats" not in native.query_statistics
        ):
            # If no segment can have matching rows, the single-stage engine returns the
            # result of the subquery instead of its usual error.
            raise PinotBrokerQueryError([], needs_multi_stage_engine=True)
        if len(native.rows) > bounded.row_limit:
            raise ValueError("Pinot exceeded the bounded query row limit.")
        if len(set(native.columns)) != len(native.columns):
            raise ValueError("Use unique SQL column aliases for the MCP row objects.")
        metadata = native.metadata
        native_id = metadata.native_query_id
        if native_id is not None and (
            len(str(native_id)) > 128 or any(ord(char) < 32 for char in str(native_id))
        ):
            raise ValueError("Pinot returned malformed query execution evidence.")
        safe_reasons = sorted(
            {
                _EARLY_TERMINATION_REASONS.get(reason, "UNRECOGNIZED_NATIVE_REASON")
                for reason in metadata.early_termination_reasons
            }
        )
        # The SDK retains full statistics; agent context gets a bounded projection.
        statistics = {}
        for key, value in native.query_statistics.items():
            if key in _QUERY_STAT_FIELDS:
                if type(value) not in (int, float) or not math.isfinite(value):
                    raise ValueError(
                        "Pinot returned malformed query execution evidence."
                    )
                statistics[key] = value
        # The agent contract withholds rows when the broker reports actual
        # loss, even for a key-ordered group or a successful short page.
        agent = deadlines.is_agent()
        missed = agent and bool(native.query_statistics.get("numSegmentsPrunedInvalid"))
        trimming = None if multi_stage else group_trimming(bounded.select)
        if native.query_statistics.get("groupsTrimmed") is True and (
            multi_stage or trimming or agent
        ):
            trimming = "reported"
        # One type for each column, or none: a type is never guessed.
        types = list(native.column_types or ())
        if len(types) != len(native.columns) or not all(
            isinstance(kind, str) and kind for kind in types
        ):
            types = []
        return QueryExecutionResult(
            columns=native.columns,
            column_types=types,
            rows=[dict(zip(native.columns, row, strict=True)) for row in native.rows],
            metadata=QueryExecutionMetadata(
                completeness="partial" if missed else metadata.completeness,
                request_id=request_id,
                native_query_id=metadata.native_query_id,
                query_sha256=metadata.query_sha256,
                servers_queried=metadata.servers_queried,
                servers_responded=metadata.servers_responded,
                partial_result=True if missed else metadata.partial_result,
                execution_limit_reached=metadata.execution_limit_reached,
                execution_limit_flags=metadata.execution_limit_flags,
                early_termination_reasons=safe_reasons,
                row_limit_reached=len(native.rows) >= bounded.row_limit,
                native_stats=statistics,
                unknown_reasons=metadata.unknown_reasons,
            ),
            single_row=len(native.rows) == 1 and returns_one_row(bounded.select),
            offset_ignored=not multi_stage and ignores_offset(bounded.select),
            group_trimming=trimming,
        )

    def execute_query(
        self,
        query: str,
        params: dict[str, Any] | None = None,
        max_rows: int = 501,
    ) -> list[dict[str, Any]]:
        statement = self.validate_read_query(query)
        if max_rows < 1 or max_rows > MAX_QUERY_ROWS:
            raise ValueError(f"max_rows must be between 1 and {MAX_QUERY_ROWS}")
        query = bound_rows(statement, max_rows).sql
        query_id = hashlib.sha256(query.encode()).hexdigest()[:16]
        logger.debug(
            "Executing bounded query (query_id=%s, max_rows=%d)", query_id, max_rows
        )

        # Validate table access authorization
        self._validate_table_access(query)

        # Use HTTP as primary method since it works reliably with authenticated clusters
        try:
            return self.execute_query_http(query)
        except requests.exceptions.ReadTimeout as e:
            # A read timeout can occur after Pinot accepted and executed the query.
            # Do not immediately duplicate that work through a second transport.
            logger.warning(
                "HTTP query timed out after submission (query_id=%s); not retrying "
                "through PinotDB: %s",
                query_id,
                type(e).__name__,
            )
            raise
        except requests.exceptions.ConnectionError as e:
            logger.warning(
                "HTTP connection failed before a response (query_id=%s); trying "
                "PinotDB fallback: %s",
                query_id,
                e,
            )
            try:
                return self.execute_query_pinotdb(query, params, max_rows=max_rows)
            except Exception as pinotdb_error:
                logger.error(
                    "Both query transports failed (query_id=%s): http=%s pinotdb=%s",
                    query_id,
                    type(e).__name__,
                    type(pinotdb_error).__name__,
                )
                raise

    def validate_read_query(self, query: str) -> str:
        """Return SQL the read-query tool accepts, as written but without comments."""
        if not isinstance(query, str):
            raise ValueError("read-query requires a SQL string")
        return read_statement(query)

    def preprocess_query(self, query: str) -> str:
        """Preprocess query by removing database prefix and adding timeout options"""
        # Remove database prefix if present
        if self.config.database and f"{self.config.database}." in query:
            query = query.replace(f"{self.config.database}.", "")
            logger.debug("Removed configured database prefix from query")

        # Add query timeout hint if not present
        if "SET timeoutMs" not in query.upper() and "OPTION" not in query.upper():
            timeout_ms = self.config.query_timeout * 1000  # Convert to milliseconds
            if query.strip().endswith(";"):
                query = query.rstrip(";")
            query = f"{query} OPTION(timeoutMs={timeout_ms})"
            logger.debug(f"Added timeout option: {timeout_ms}ms")

        return query

    def execute_query_pinotdb(
        self,
        query: str,
        params: dict[str, Any] | None = None,
        max_rows: int = 501,
    ) -> list[dict[str, Any]]:
        """Original pinotdb-based query execution"""
        query_id = hashlib.sha256(query.encode()).hexdigest()[:16]
        logger.debug("Executing query via PinotDB (query_id=%s)", query_id)
        try:
            current_conn = self.get_connection()
            curs = current_conn.cursor()

            query = self.preprocess_query(query)
            curs.execute(query)

            # Get only the bounded page. Avoid pandas/fetchall, which materialized
            # arbitrarily large query results in the MCP process.
            columns = [item[0] for item in curs.description] if curs.description else []
            rows = curs.fetchmany(max_rows)
            result = [dict(zip(columns, row, strict=False)) for row in rows]
            logger.debug(
                "Query executed successfully (query_id=%s, rows=%d)",
                query_id,
                len(result),
            )
            return result

        except Exception as e:
            logger.error(
                "Query execution failed (query_id=%s): %s", query_id, e, exc_info=True
            )
            # Reset connection on error
            self._conn = None
            raise

    def _matches_patterns(self, table: str, patterns: list[str]) -> bool:
        """Check if a table, with or without its database, matches any pattern.

        A name without a database belongs to the server's own database. A pattern
        without one covers only that database, unless it starts with ``*``.
        """
        own_database = self.config.database or DEFAULT_DATABASE
        database, _, name = table.rpartition(".")
        database = database or own_database
        full_name = f"{database}.{name}"

        def matches(pattern: str) -> bool:
            if "." in pattern:
                return fnmatch(full_name, pattern)
            covers_database = database == own_database or pattern.startswith("*")
            return covers_database and fnmatch(name, pattern)

        return any(matches(pattern) for pattern in patterns)

    def _is_table_filtering_enabled(self) -> bool:
        """Check if table filtering is configured and enabled.

        Returns:
            bool: True if filtering is enabled (included_tables is configured),
                  False otherwise (None, empty list, or any falsy value)
        """
        return bool(self._included_tables)

    def _extract_sql_table_names(self, query: str) -> list[str]:
        """List the tables a query reads, those of other databases as database.table."""
        own_database = f"{self.config.database or DEFAULT_DATABASE}."
        return sorted(
            {name.removeprefix(own_database) for name in referenced_tables(query)}
        )

    def _validate_table_name_access(
        self, table_name: str, component_name: str = "table name"
    ) -> None:
        """Validate that a table name is allowed by filtering rules.

        Args:
            table_name: Table name to validate

        Raises:
            ValueError: If table is not in included_tables filter
        """
        validate_pinot_path_component(table_name, component_name)
        included = self._included_tables
        if not included:
            return

        if not self._matches_patterns(table_name, included):
            allowed = ", ".join(included)
            raise ValueError(
                f"Access denied to table '{table_name}'. Allowed tables: {allowed}"
            )

    def _encode_authorized_path_component(
        self, value: str, component_name: str = "table name"
    ) -> str:
        """Apply table filtering and encode a name as one controller URL segment."""
        self._validate_table_name_access(value, component_name)
        return encode_pinot_path_component(value, component_name)

    def _extract_and_validate_name_from_json(self, json_str: str, key: str) -> None:
        """Extract and validate table/schema name from JSON.

        Args:
            json_str: JSON string containing table or schema name
            key: JSON key to extract ("tableName" or "schemaName")

        Raises:
            ValueError: If name extraction fails or access is denied
        """
        try:
            data = json.loads(json_str)
            name = data.get(key)
            if not name:
                raise ValueError(f"Missing required field '{key}' in JSON")
            component_name = "schema name" if key == "schemaName" else "table name"
            self._validate_table_name_access(name, component_name)
        except json.JSONDecodeError as e:
            raise ValueError(f"Invalid JSON: {e}") from e

    def _validate_table_access(self, query: str) -> None:
        """Validate that query only accesses allowed tables.

        Args:
            query: SQL query string to validate

        Raises:
            ValueError: If query references tables not in included_tables filter
        """
        included = self._included_tables
        if not included:
            return

        table_names = self._extract_sql_table_names(query)

        if not table_names:
            return

        unauthorized_tables = [
            table
            for table in table_names
            if not self._matches_patterns(table, included)
        ]

        if unauthorized_tables:
            allowed = ", ".join(included)
            unauthorized = ", ".join(unauthorized_tables)
            raise ValueError(
                f"Query references unauthorized tables: {unauthorized}. "
                f"Allowed tables: {allowed}"
            )

    def _filter_tables(self, tables: list[str]) -> list[str]:
        """Filter tables based on included_tables configuration."""
        included = self._included_tables
        if not tables or not included:
            return tables

        return [t for t in tables if self._matches_patterns(t, included)]

    def get_tables(self, params: dict[str, Any] | None = None) -> list[str]:
        url = f"{self.config.controller_url}/{PinotEndpoints.TABLES}"
        logger.debug(f"Fetching tables from: {url}")
        response = self.http_request(url)
        tables = response.json()["tables"]
        logger.debug(f"Successfully fetched {len(tables)} tables")
        return self._filter_tables(tables)

    def get_table_detail(
        self,
        tableName: str,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        table_path = self._encode_authorized_path_component(tableName)
        endpoint = PinotEndpoints.TABLE_SIZE.format(table_path)
        url = f"{self.config.controller_url}/{endpoint}"
        logger.debug(f"Fetching table details for {tableName} from: {url}")
        response = self.http_request(url)
        return response.json()

    def get_segment_metadata_detail(
        self,
        tableName: str,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        table_path = self._encode_authorized_path_component(tableName)
        endpoint = PinotEndpoints.SEGMENT_METADATA.format(table_path)
        url = f"{self.config.controller_url}/{endpoint}"
        logger.debug(f"Fetching segment metadata for {tableName} from: {url}")
        response = self.http_request(url)
        return response.json()

    def get_segments(
        self,
        tableName: str,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        table_path = self._encode_authorized_path_component(tableName)
        endpoint = PinotEndpoints.SEGMENTS.format(table_path)
        url = f"{self.config.controller_url}/{endpoint}"
        logger.debug(f"Fetching segments for {tableName} from: {url}")
        response = self.http_request(url)
        return response.json()

    def get_segment_columns(
        self, tableName: str, part: str, columns: list[str]
    ) -> tuple[Any, Any]:
        """Return the segment list of one part, and what its segments say of columns.

        ``part`` is OFFLINE or REALTIME. A controller can answer for the segments of
        only one server, so up to ``MAX_SINGLE_SEGMENTS`` listed segments that it
        leaves out are read one by one. Raises ValueError, without naming a segment,
        if more are left out or one of them can't be read.
        """
        self._validate_table_name_access(tableName)
        path = encode_pinot_path_component(f"{tableName}_{part}", "physical table name")
        base = self.config.controller_url
        listed = self.http_request(f"{base}/{PinotEndpoints.SEGMENTS.format(path)}")
        listed.raise_for_status()
        query = urlencode([("columns", column) for column in columns])
        metadata = self.http_request(
            f"{base}/{PinotEndpoints.SEGMENT_METADATA.format(path)}?{query}"
        )
        metadata.raise_for_status()
        segments, found = listed.json(), metadata.json()
        unusable = f"the segment list or metadata of {tableName}_{part} is not valid"
        try:
            names = dict.fromkeys(
                name for item in segments for name in item.get(part, ())
            )
            missing = [name for name in names if name not in found]
        except (AttributeError, TypeError):
            raise ValueError(unusable) from None
        if not isinstance(found, dict):
            raise ValueError(unusable)
        if len(missing) > MAX_SINGLE_SEGMENTS:
            raise ValueError(
                f"the controller leaves out {len(missing)} segments of "
                f"{tableName}_{part}, more than the {MAX_SINGLE_SEGMENTS} that are "
                "read one by one"
            )
        for name in missing:
            found[name] = self._one_segment(path, name, query, unusable)
        return segments, found

    def _one_segment(self, path: str, name: str, query: str, unusable: str) -> Any:
        """Read the metadata of one segment, and keep its name out of logs and errors.

        This doesn't go through ``http_request``, which logs the address of a failure.
        """
        try:
            segment = encode_pinot_path_component(name, "segment name")
            response = requests.get(
                f"{self.config.controller_url}/segments/{path}/{segment}/metadata"
                f"?{query}",
                headers=self._create_auth_headers(controller=True),
                timeout=self._request_timeouts(None),
                verify=True,
            )
            response.raise_for_status()
            return response.json()
        except (requests.RequestException, TypeError, ValueError):
            raise ValueError(unusable) from None

    def get_index_column_detail(
        self,
        tableName: str,
        segmentName: str,
        params: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        self._validate_table_name_access(tableName)
        segment_path = encode_pinot_path_component(segmentName, "segment name")
        for type_suffix in ["REALTIME", "OFFLINE"]:
            table_path = encode_pinot_path_component(
                f"{tableName}_{type_suffix}", "physical table name"
            )
            endpoint = PinotEndpoints.SEGMENT_DETAIL.format(table_path, segment_path)
            url = f"{self.config.controller_url}/{endpoint}"
            logger.debug(f"Trying to fetch index column details from: {url}")
            try:
                response = self.http_request(url)
                return response.json()
            except Exception as e:
                error_msg = (
                    f"Failed to fetch index column details for "
                    f"{tableName}_{type_suffix}/{segmentName}: {e}"
                )
                logger.error(error_msg)
                continue
        raise ValueError("Index column detail not found")

    def get_tableconfig_schema_detail(
        self,
        tableName: str,
        params: dict[str, Any] | None = None,
        *,
        timeout_seconds: float | None = None,
    ) -> dict[str, Any]:
        table_path = self._encode_authorized_path_component(tableName)
        endpoint = PinotEndpoints.TABLE_CONFIG.format(table_path)
        url = f"{self.config.controller_url}/{endpoint}"
        logger.debug(f"Fetching table config for {tableName} from: {url}")
        response = self.http_request(url, timeout_seconds=timeout_seconds)
        return response.json()

    def create_schema(
        self,
        schemaJson: str,
        override: bool = False,
        force: bool = False,
    ) -> dict[str, Any]:
        self._extract_and_validate_name_from_json(schemaJson, "schemaName")
        url = f"{self.config.controller_url}/{PinotEndpoints.SCHEMAS}"
        params = {"override": str(override).lower(), "force": str(force).lower()}
        headers = self._create_auth_headers(controller=True)
        headers["Content-Type"] = "application/json"
        response = requests.post(
            url,
            headers=headers,
            params=params,
            data=schemaJson,
            timeout=(self.config.connection_timeout, self.config.request_timeout),
            verify=True,
        )
        response.raise_for_status()
        try:
            return response.json()
        except requests.exceptions.JSONDecodeError:
            return {
                "status": "success",
                "message": "Schema creation request processed.",
                "response_body": response.text,
            }

    def update_schema(
        self,
        schemaName: str,
        schemaJson: str,
        reload: bool = False,
        force: bool = False,
    ) -> dict[str, Any]:
        schema_path = self._encode_authorized_path_component(schemaName, "schema name")
        url = f"{self.config.controller_url}/{PinotEndpoints.SCHEMAS}/{schema_path}"
        params = {"reload": str(reload).lower(), "force": str(force).lower()}
        headers = self._create_auth_headers(controller=True)
        headers["Content-Type"] = "application/json"
        response = requests.put(
            url,
            headers=headers,
            params=params,
            data=schemaJson,
            timeout=(self.config.connection_timeout, self.config.request_timeout),
            verify=True,
        )
        response.raise_for_status()
        try:
            return response.json()
        except requests.exceptions.JSONDecodeError:
            return {
                "status": "success",
                "message": "Schema update request processed.",
                "response_body": response.text,
            }

    def get_schema(self, schemaName: str) -> dict[str, Any]:
        schema_path = self._encode_authorized_path_component(schemaName, "schema name")
        url = f"{self.config.controller_url}/{PinotEndpoints.SCHEMAS}/{schema_path}"
        headers = self._create_auth_headers(controller=True)
        response = requests.get(
            url,
            headers=headers,
            timeout=(self.config.connection_timeout, self.config.request_timeout),
            verify=True,
        )
        response.raise_for_status()
        return response.json()

    def create_table_config(
        self,
        tableConfigJson: str,
        validationTypesToSkip: str | None = None,
    ) -> dict[str, Any]:
        self._extract_and_validate_name_from_json(tableConfigJson, "tableName")
        url = f"{self.config.controller_url}/{PinotEndpoints.TABLES}"
        params: dict[str, str] = {}
        if validationTypesToSkip:
            params["validationTypesToSkip"] = validationTypesToSkip
        headers = self._create_auth_headers(controller=True)
        headers["Content-Type"] = "application/json"
        response = requests.post(
            url,
            headers=headers,
            params=params,
            data=tableConfigJson,
            timeout=(self.config.connection_timeout, self.config.request_timeout),
            verify=True,
        )
        response.raise_for_status()
        try:
            return response.json()
        except requests.exceptions.JSONDecodeError:
            return {
                "status": "success",
                "message": "Table config creation request processed.",
                "response_body": response.text,
            }

    def validate_table_config(
        self,
        table_config_json: str,
        validation_types_to_skip: list[str] | None = None,
    ) -> dict[str, Any]:
        """Ask Pinot to validate a table config without mutating cluster state."""
        self._extract_and_validate_name_from_json(table_config_json, "tableName")
        url = f"{self.config.controller_url}/tableConfigs/validate"
        params: dict[str, str] = {}
        if validation_types_to_skip:
            params["validationTypesToSkip"] = ",".join(validation_types_to_skip)
        headers = self._create_auth_headers(controller=True)
        response = requests.post(
            url,
            headers=headers,
            params=params,
            data=table_config_json,
            timeout=(self.config.connection_timeout, self.config.request_timeout),
            verify=True,
        )
        response.raise_for_status()
        return response.json()

    def update_table_config(
        self,
        tableName: str,
        tableConfigJson: str,
        validationTypesToSkip: str | None = None,
    ) -> dict[str, Any]:
        table_path = self._encode_authorized_path_component(tableName)
        url = f"{self.config.controller_url}/{PinotEndpoints.TABLES}/{table_path}"
        params: dict[str, str] = {}
        if validationTypesToSkip:
            params["validationTypesToSkip"] = validationTypesToSkip
        headers = self._create_auth_headers(controller=True)
        headers["Content-Type"] = "application/json"
        response = requests.put(
            url,
            headers=headers,
            params=params,
            data=tableConfigJson,
            timeout=(self.config.connection_timeout, self.config.request_timeout),
            verify=True,
        )
        response.raise_for_status()
        try:
            return response.json()
        except requests.exceptions.JSONDecodeError:
            return {
                "status": "success",
                "message": "Table config update request processed.",
                "response_body": response.text,
            }

    def get_table_config(
        self,
        tableName: str,
        tableType: str | None = None,
    ) -> dict[str, Any]:
        table_path = self._encode_authorized_path_component(tableName)
        url = f"{self.config.controller_url}/{PinotEndpoints.TABLES}/{table_path}"
        params: dict[str, str] = {}
        if tableType:
            params["type"] = tableType
        headers = self._create_auth_headers(controller=True)
        response = requests.get(
            url,
            headers=headers,
            params=params,
            timeout=(self.config.connection_timeout, self.config.request_timeout),
            verify=True,
        )
        response.raise_for_status()
        raw_response = response.json()
        if tableType and tableType.upper() in raw_response:
            return raw_response[tableType.upper()]
        if not tableType and ("OFFLINE" in raw_response or "REALTIME" in raw_response):
            return raw_response
        return raw_response
