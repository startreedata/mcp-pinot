from dataclasses import replace
import hashlib
import json
import logging
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
import requests

from mcp_pinot.config import PinotConfig
from mcp_pinot.incidents import IncidentProfile, IncidentService
from mcp_pinot.models import QueryExecutionResult, QueryResult, ReadQueryOptions
from mcp_pinot.pinot_client import (
    PinotBrokerQueryError,
    PinotClient,
    get_auth_credentials,
)
from mcp_pinot.semantic.deadlines import agent_budget


@pytest.fixture
def mock_pinot_config():
    """Fixture to create a mock PinotConfig."""
    return PinotConfig(
        controller_url="http://localhost:9000",
        broker_host="localhost",
        broker_port=8000,
        broker_scheme="http",
        username=None,
        password=None,
        token=None,
        database="",
        use_msqe=False,
        request_timeout=60,
        connection_timeout=60,
        query_timeout=60,
        included_tables=None,
    )


@pytest.fixture
def mock_connection():
    """Fixture to mock the Pinot connection."""
    with patch("mcp_pinot.pinot_client.create_connection") as mock_connect:
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.description = [("id",), ("name",)]
        mock_cursor.fetchall.return_value = [(1, "Test 1"), (2, "Test 2")]
        mock_cursor.fetchmany.return_value = [(1, "Test 1"), (2, "Test 2")]
        mock_conn.cursor.return_value = mock_cursor
        mock_connect.return_value = mock_conn
        yield mock_conn


@pytest.fixture
def mock_requests():
    """Fixture to mock the requests module."""
    with patch("mcp_pinot.pinot_client.requests") as mock_req:
        mock_req.Timeout = requests.Timeout
        mock_req.exceptions = requests.exceptions
        mock_response = MagicMock()
        mock_response.json.return_value = {"tables": ["table1", "table2"]}
        mock_response.raise_for_status.return_value = None
        mock_req.get.return_value = mock_response
        mock_req.post.return_value = mock_response
        mock_req.put.return_value = mock_response
        yield mock_req


@pytest.fixture(autouse=True)
def mock_native_http(monkeypatch, broker_http):
    """Use the real SDK with a request-local HTTPX mock transport."""
    state = SimpleNamespace(
        requests=[],
        error=None,
        clients=[],
        setup_hook=None,
        status=200,
        text=None,
        headers=None,
        payload={
            "resultTable": {
                "dataSchema": {
                    "columnNames": ["test_column"],
                    "columnDataTypes": ["INT"],
                },
                "rows": [[1]],
            }
        },
    )
    original_client = broker_http.Client

    def handle(request):
        state.requests.append(request)
        if state.error is not None:
            raise state.error
        if state.text is not None:
            return broker_http.Response(
                state.status, text=state.text, headers=state.headers
            )
        return broker_http.Response(state.status, json=state.payload)

    class NativeTestClient(original_client):
        def __init__(self, **kwargs):
            state.clients.append(kwargs.copy())
            if state.setup_hook is not None:
                state.setup_hook()
            super().__init__(transport=broker_http.MockTransport(handle), **kwargs)

    monkeypatch.setattr(broker_http, "Client", NativeTestClient)
    return state


class TestPinotClient:
    """Test the PinotClient class"""

    def test_pinot_client_init(self, mock_pinot_config):
        """Test that PinotClient initializes correctly."""
        pinot = PinotClient(mock_pinot_config)
        assert pinot.config == mock_pinot_config
        assert isinstance(pinot.insights, list)
        assert len(pinot.insights) == 0
        assert pinot._conn is None

    def test_create_auth_headers_no_auth(self, mock_pinot_config):
        """Test auth headers creation with no authentication."""
        pinot = PinotClient(mock_pinot_config)
        headers = pinot._create_auth_headers()

        assert headers["accept"] == "application/json"
        assert headers["Content-Type"] == "application/json"
        assert "Authorization" not in headers

    def test_create_auth_headers_with_token(self, mock_pinot_config):
        """Test auth headers creation with token authentication."""
        mock_pinot_config.token = "Bearer test_token"
        pinot = PinotClient(mock_pinot_config)
        headers = pinot._create_auth_headers()

        assert headers["Authorization"] == "Bearer test_token"

    def test_create_auth_headers_rereads_token_file(self, mock_pinot_config, tmp_path):
        """Broker and controller headers each carry the current token file."""
        token_file = tmp_path / "token"
        mock_pinot_config.token = "Bearer stale"
        mock_pinot_config.token_filename = str(token_file)
        pinot = PinotClient(mock_pinot_config)

        token_file.write_text("broker")
        assert pinot._create_auth_headers()["Authorization"] == "Bearer broker"
        token_file.write_text("controller")
        assert (
            pinot._create_auth_headers(controller=True)["Authorization"]
            == "Bearer controller"
        )

    def test_get_auth_credentials_rereads_token_file(self, mock_pinot_config, tmp_path):
        """pinotdb credentials carry the current token file contents."""
        token_file = tmp_path / "token"
        token_file.write_text("rotated")
        mock_pinot_config.token = "Bearer stale"
        mock_pinot_config.token_filename = str(token_file)

        assert get_auth_credentials(mock_pinot_config) == ("", "Bearer rotated")

    def test_create_auth_headers_with_username_password(self, mock_pinot_config):
        """Test auth headers creation with username/password authentication."""
        mock_pinot_config.username = "test_user"
        mock_pinot_config.password = "test_pass"
        pinot = PinotClient(mock_pinot_config)
        headers = pinot._create_auth_headers()

        assert headers["Authorization"].startswith("Basic ")
        # Decode and verify the basic auth
        import base64

        decoded = base64.b64decode(headers["Authorization"][6:]).decode()
        assert decoded == "test_user:test_pass"

    def test_create_auth_headers_separates_broker_and_controller_credentials(
        self, mock_pinot_config
    ):
        """Controller credentials must never leak into broker requests."""
        mock_pinot_config.token = "Bearer broker-token"
        mock_pinot_config.controller_token = "Bearer controller-token"
        pinot = PinotClient(mock_pinot_config)

        broker_headers = pinot._create_auth_headers(controller=False)
        controller_headers = pinot._create_auth_headers(controller=True)

        assert broker_headers["Authorization"] == "Bearer broker-token"
        assert controller_headers["Authorization"] == "Bearer controller-token"

    def test_login_in_controller_url_goes_before_a_token_file(
        self, mock_pinot_config, tmp_path
    ):
        """The controller gets the login of its URL, and the broker still the token."""
        token_file = tmp_path / "token"
        token_file.write_text("rotated")
        config = replace(
            mock_pinot_config,
            controller_url="http://admin:s3cr3t@controller:9000",
            token="Bearer stale",
            token_filename=str(token_file),
        )
        pinot = PinotClient(config)

        broker_headers = pinot._create_auth_headers()
        controller_headers = pinot._create_auth_headers(controller=True)

        assert broker_headers["Authorization"] == "Bearer rotated"
        assert controller_headers["Authorization"] == "Basic YWRtaW46czNjcjN0"

    def test_login_in_controller_url_is_sent_and_not_logged(
        self, mock_pinot_config, caplog
    ):
        """A URL with a user and a password works, and no log line shows these."""
        url = "http://admin:s3cr3t@controller:9000"
        pinot = PinotClient(replace(mock_pinot_config, controller_url=url))
        sent = []

        def refuse(url, headers, **_):
            sent.append(headers["Authorization"])
            response = requests.Response()
            response.status_code, response.url = 401, url
            return response

        with (
            patch("mcp_pinot.pinot_client.requests.get", side_effect=refuse),
            caplog.at_level(logging.DEBUG, logger="mcp-pinot"),
        ):
            with pytest.raises(requests.HTTPError) as failed:
                pinot.get_tables()
            with pytest.raises(ValueError, match="not found"):
                pinot.get_index_column_detail("events", "segment_1")

        assert set(sent) == {"Basic YWRtaW46czNjcjN0"}
        assert "HTTP request failed for http://controller:9000/tables" in caplog.text
        for text in (caplog.text, str(failed.value)):
            assert "admin" not in text
            assert "s3cr3t" not in text

    def test_create_auth_headers_with_database(self, mock_pinot_config):
        """Test auth headers creation with database."""
        mock_pinot_config.database = "test_db"
        pinot = PinotClient(mock_pinot_config)
        headers = pinot._create_auth_headers()

        assert headers["database"] == "test_db"

    def test_http_request_get(self, mock_pinot_config, mock_requests):
        """Test HTTP GET request."""
        pinot = PinotClient(mock_pinot_config)
        response = pinot.http_request("http://test.com/api")

        mock_requests.get.assert_called_once()
        assert response == mock_requests.get.return_value

    def test_http_request_post(self, mock_pinot_config, mock_requests):
        """Test HTTP POST request."""
        pinot = PinotClient(mock_pinot_config)
        data = {"test": "data"}
        response = pinot.http_request("http://test.com/api", "POST", data)

        mock_requests.post.assert_called_once()
        assert response == mock_requests.post.return_value

    def test_get_connection_creates_new(self, mock_pinot_config, mock_connection):
        """Test get_connection creates new connection when none exists."""
        pinot = PinotClient(mock_pinot_config)
        conn = pinot.get_connection()

        assert conn == mock_connection
        assert pinot._conn == mock_connection

    def test_get_connection_reuses_existing(self, mock_pinot_config, mock_connection):
        """Test get_connection reuses existing connection."""
        pinot = PinotClient(mock_pinot_config)
        pinot._conn = mock_connection

        conn = pinot.get_connection()
        assert conn == mock_connection

    def test_get_connection_creates_new_on_error(self, mock_pinot_config):
        """Test get_connection creates new connection when existing fails."""
        with patch("mcp_pinot.pinot_client.create_connection") as mock_create:
            with patch("mcp_pinot.pinot_client.test_connection_query") as mock_test:
                # Mock connection that will fail the test
                mock_conn = MagicMock()
                mock_create.return_value = mock_conn

                # Make test_connection_query fail to trigger new connection creation
                mock_test.side_effect = Exception("Connection test failed")

                pinot = PinotClient(mock_pinot_config)
                pinot._conn = MagicMock()  # Set existing connection that will fail test

                conn = pinot.get_connection()
                assert conn == mock_conn
                assert pinot._conn == mock_conn
                # Should have called create_connection once to create new connection
                mock_create.assert_called_once()

    def test_test_connection_success(
        self, mock_pinot_config, mock_connection, mock_requests
    ):
        """Test successful connection test."""
        pinot = PinotClient(mock_pinot_config)
        mock_requests.post.return_value.json.return_value = {
            "resultTable": {
                "dataSchema": {
                    "columnNames": ["test_column"],
                    "columnDataTypes": ["INT"],
                },
                "rows": [[1]],
            }
        }

        # Mock get_tables to return some tables
        with patch.object(pinot, "get_tables") as mock_get_tables:
            mock_get_tables.return_value = ["table1", "table2"]

            result = pinot.test_connection()

            assert result["connection_test"] is True
            assert result["query_test"] is True
            assert result["tables_test"] is True
            assert result["dbapi_test"] is True
            assert result["error"] is None
            assert result["tables_count"] == 2

    def test_test_connection_reports_healthy_when_only_dbapi_probe_fails(
        self, mock_pinot_config, mock_requests
    ):
        """A pinotdb incompatibility must not be reported as a dead deployment.

        Regression test for the diagnostic that claimed every check failed on a
        working StarTree deployment: pinotdb rejected the broker's response to
        `SELECT 1` (check_sufficient_responded) while every tool, which goes over
        the broker's REST endpoint, worked.
        """
        pinot = PinotClient(mock_pinot_config)

        with (
            patch.object(pinot, "execute_query_with_metadata") as mock_query,
            patch.object(pinot, "get_tables") as mock_tables,
            patch.object(pinot, "get_connection") as mock_conn,
        ):
            mock_query.return_value = QueryExecutionResult(
                columns=["test_column"], rows=[{"test_column": 1}]
            )
            mock_tables.return_value = ["table1"]
            mock_conn.side_effect = Exception("pinotdb: Query")

            result = pinot.test_connection()

        assert result["query_test"] is True
        assert result["connection_test"] is True
        assert result["tables_test"] is True
        assert result["dbapi_test"] is False
        assert result["error"] is None, "a DB-API-only failure must not report an error"

    def test_test_connection_probes_the_path_read_query_uses(
        self, mock_pinot_config, mock_requests
    ):
        """The query check uses the same strict HTTP path as read_query."""
        pinot = PinotClient(mock_pinot_config)

        with (
            patch.object(pinot, "execute_query_with_metadata") as mock_query,
            patch.object(pinot, "get_tables", return_value=[]),
            patch.object(pinot, "get_connection", side_effect=Exception("unused")),
        ):
            mock_query.return_value = QueryExecutionResult(
                columns=["test_column"], rows=[{"test_column": 1}]
            )
            result = pinot.test_connection()

        assert mock_query.call_count == 1
        assert "SELECT 1" in mock_query.call_args.args[0].upper()
        assert result["query_result"] == [{"test_column": 1}]

    def test_connection_does_not_report_legacy_fallback_as_http_success(
        self, mock_pinot_config, mock_native_http, mock_connection, broker_http
    ):
        pinot = PinotClient(mock_pinot_config)
        mock_native_http.error = broker_http.ConnectError("HTTP unavailable")
        with (
            patch.object(
                pinot, "execute_query", return_value=[{"test_column": 1}]
            ) as legacy_query,
            patch.object(pinot, "get_tables", return_value=[]),
        ):
            result = pinot.test_connection()
        assert result["query_test"] is False
        assert result["connection_test"] is False
        assert result["dbapi_test"] is True
        assert "broker query" in result["error"]
        legacy_query.assert_not_called()
        assert len(mock_native_http.requests) == 1

    @pytest.mark.parametrize("rows", [[], [[0]]])
    def test_connection_requires_the_actual_probe_result(
        self, mock_pinot_config, mock_native_http, rows
    ):
        mock_native_http.payload = {
            "resultTable": {
                "dataSchema": {
                    "columnNames": ["test_column"],
                    "columnDataTypes": ["INT"],
                },
                "rows": rows,
            }
        }
        pinot = PinotClient(mock_pinot_config)
        with (
            patch.object(pinot, "get_tables", return_value=[]),
            patch.object(pinot, "get_connection", side_effect=Exception("unused")),
        ):
            result = pinot.test_connection()
        assert result["query_test"] is False
        assert result["connection_test"] is False

    def test_test_connection_failure(self, mock_pinot_config):
        """Both required checks failing is reported, without leaking detail."""
        pinot = PinotClient(mock_pinot_config)

        with (
            patch.object(pinot, "execute_query_with_metadata") as mock_query,
            patch.object(pinot, "get_tables") as mock_tables,
            patch.object(pinot, "get_connection") as mock_conn,
        ):
            mock_query.side_effect = Exception("Connection failed")
            mock_tables.side_effect = Exception("Connection failed")
            mock_conn.side_effect = Exception("Connection failed")

            result = pinot.test_connection()

            assert result["connection_test"] is False
            assert result["query_test"] is False
            assert result["tables_test"] is False
            assert result["dbapi_test"] is False
            assert "connectivity check failed" in result["error"]
            assert "broker query" in result["error"]
            assert "controller table listing" in result["error"]
            assert "Connection failed" not in result["error"]

    def test_test_connection_names_only_the_failed_check(
        self, mock_pinot_config, mock_requests
    ):
        """A half-broken deployment says which half."""
        pinot = PinotClient(mock_pinot_config)

        with (
            patch.object(
                pinot,
                "execute_query_with_metadata",
                return_value=QueryExecutionResult(
                    columns=["test_column"], rows=[{"test_column": 1}]
                ),
            ),
            patch.object(pinot, "get_tables", side_effect=Exception("controller down")),
            patch.object(pinot, "get_connection", side_effect=Exception("unused")),
        ):
            result = pinot.test_connection()

        assert result["query_test"] is True
        assert result["tables_test"] is False
        assert "controller table listing" in result["error"]
        assert "broker query" not in result["error"]

    def test_execute_query_http_success(self, mock_pinot_config, mock_requests):
        """Test successful HTTP query execution."""
        pinot = PinotClient(mock_pinot_config)

        # Mock HTTP response
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "resultTable": {
                "dataSchema": {"columnNames": ["id", "name"]},
                "rows": [[1, "Test 1"], [2, "Test 2"]],
            }
        }
        mock_requests.post.return_value = mock_response

        result = pinot.execute_query_http("SELECT * FROM test_table")

        assert len(result) == 2
        assert result[0]["id"] == 1
        assert result[0]["name"] == "Test 1"
        assert result[1]["id"] == 2
        assert result[1]["name"] == "Test 2"

    def test_execute_query_http_with_exceptions(self, mock_pinot_config, mock_requests):
        """Test HTTP query execution with exceptions in response."""
        pinot = PinotClient(mock_pinot_config)

        # Mock HTTP response with exceptions
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "exceptions": ["Query error: Table not found"]
        }
        mock_requests.post.return_value = mock_response

        with pytest.raises(ValueError, match="Pinot rejected the SQL query"):
            pinot.execute_query_http("SELECT * FROM nonexistent_table")

    def test_execute_query_http_no_result_table(self, mock_pinot_config, mock_requests):
        """Test HTTP query execution with no result table."""
        pinot = PinotClient(mock_pinot_config)

        # Mock HTTP response without resultTable
        mock_response = MagicMock()
        mock_response.json.return_value = {"status": "success"}
        mock_requests.post.return_value = mock_response

        result = pinot.execute_query_http("SELECT * FROM test_table")
        assert result == []

    def test_execute_query_http_fallback_to_pinotdb(
        self, mock_pinot_config, mock_connection
    ):
        """Test execute_query falls back to PinotDB when HTTP fails."""
        pinot = PinotClient(mock_pinot_config)

        # Mock HTTP request to fail
        with patch.object(pinot, "http_request") as mock_http_request:
            mock_http_request.side_effect = requests.ConnectionError("HTTP failed")

            # Mock PinotDB execution
            with patch.object(pinot, "execute_query_pinotdb") as mock_pinotdb:
                mock_pinotdb.return_value = [{"id": 1, "name": "Test"}]

                result = pinot.execute_query("SELECT * FROM test_table")

                assert result == [{"id": 1, "name": "Test"}]
                mock_pinotdb.assert_called_once()

    def test_execute_query_both_methods_fail(self, mock_pinot_config):
        """Test execute_query when both HTTP and PinotDB fail."""
        pinot = PinotClient(mock_pinot_config)

        with patch.object(pinot, "http_request") as mock_http_request:
            mock_http_request.side_effect = requests.ConnectionError("HTTP failed")

            with patch.object(pinot, "execute_query_pinotdb") as mock_pinotdb:
                mock_pinotdb.side_effect = Exception("PinotDB failed")

                # The actual exception raised is the last one (PinotDB failed)
                with pytest.raises(Exception, match="PinotDB failed"):
                    pinot.execute_query("SELECT * FROM test_table")

    def test_execute_query_does_not_duplicate_after_timeout(self, mock_pinot_config):
        """Ambiguous timeouts must not launch the same query on a fallback transport."""
        pinot = PinotClient(mock_pinot_config)
        with (
            patch.object(
                pinot,
                "execute_query_http",
                side_effect=requests.ReadTimeout("timed out"),
            ),
            patch.object(pinot, "execute_query_pinotdb") as mock_pinotdb,
        ):
            with pytest.raises(requests.ReadTimeout):
                pinot.execute_query("SELECT * FROM test_table")
        mock_pinotdb.assert_not_called()

    def test_execute_query_applies_upstream_row_bound(
        self, mock_pinot_config, mock_requests
    ):
        """The MCP fetch bound is part of SQL sent to Pinot, not a local slice."""
        pinot = PinotClient(mock_pinot_config)
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "resultTable": {
                "dataSchema": {"columnNames": ["id"]},
                "rows": [[1]],
            }
        }
        mock_requests.post.return_value = mock_response

        pinot.execute_query("SELECT id FROM test_table", max_rows=23)

        assert mock_requests.post.call_args.kwargs["json"]["sql"].endswith("LIMIT 23")

    def test_preprocess_query_removes_database_prefix(self, mock_pinot_config):
        """Test query preprocessing removes database prefix."""
        mock_pinot_config.database = "test_db"
        pinot = PinotClient(mock_pinot_config)

        query = "SELECT * FROM test_db.my_table"
        processed = pinot.preprocess_query(query)

        assert "test_db." not in processed
        assert "my_table" in processed

    def test_preprocess_query_does_not_log_sql(self, mock_pinot_config, caplog):
        """Query text may contain sensitive literals and must stay out of logs."""
        mock_pinot_config.database = "test_db"
        pinot = PinotClient(mock_pinot_config)
        query = "SELECT * FROM test_db.my_table WHERE secret = 'do-not-log'"

        with caplog.at_level(logging.DEBUG, logger="mcp_pinot.pinot_client"):
            pinot.preprocess_query(query)

        assert "do-not-log" not in caplog.text
        assert query not in caplog.text

    def test_preprocess_query_adds_timeout(self, mock_pinot_config):
        """Test query preprocessing adds timeout option."""
        pinot = PinotClient(mock_pinot_config)

        query = "SELECT * FROM my_table"
        processed = pinot.preprocess_query(query)

        assert "OPTION(timeoutMs=60000)" in processed

    def test_preprocess_query_preserves_existing_timeout(self, mock_pinot_config):
        """Test query preprocessing preserves existing timeout."""
        pinot = PinotClient(mock_pinot_config)

        query = "SELECT * FROM my_table OPTION(timeoutMs=30000)"
        processed = pinot.preprocess_query(query)

        assert processed == query  # Should not be modified

    def test_execute_query_pinotdb_success(self, mock_pinot_config, mock_connection):
        """Test successful PinotDB query execution."""
        pinot = PinotClient(mock_pinot_config)

        with patch.object(pinot, "get_connection") as mock_get_conn:
            mock_get_conn.return_value = mock_connection

            result = pinot.execute_query_pinotdb("SELECT * FROM test_table")

            assert len(result) == 2
            assert result[0]["id"] == 1
            assert result[0]["name"] == "Test 1"

    def test_execute_query_pinotdb_error_resets_connection(self, mock_pinot_config):
        """Test PinotDB query execution resets connection on error."""
        pinot = PinotClient(mock_pinot_config)
        pinot._conn = MagicMock()

        with patch.object(pinot, "get_connection") as mock_get_conn:
            mock_get_conn.side_effect = Exception("Connection failed")

            with pytest.raises(Exception, match="Connection failed"):
                pinot.execute_query_pinotdb("SELECT * FROM test_table")

            assert pinot._conn is None

    def test_get_tables(self, mock_pinot_config, mock_requests):
        """Test get_tables method."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {"tables": ["table1", "table2"]}
        mock_requests.get.return_value = mock_response

        tables = pinot.get_tables()

        assert tables == ["table1", "table2"]
        mock_requests.get.assert_called_once()

    def test_get_table_detail(self, mock_pinot_config, mock_requests):
        """Test get_table_detail method."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {"tableName": "test_table", "columnCount": 5}
        mock_requests.get.return_value = mock_response

        detail = pinot.get_table_detail("test_table")

        assert detail["tableName"] == "test_table"
        assert detail["columnCount"] == 5

    def test_get_segments(self, mock_pinot_config, mock_requests):
        """Test get_segments method."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {"segments": ["segment1", "segment2"]}
        mock_requests.get.return_value = mock_response

        segments = pinot.get_segments("test_table")

        assert segments["segments"] == ["segment1", "segment2"]

    def test_get_segment_metadata_detail(self, mock_pinot_config, mock_requests):
        """Test get_segment_metadata_detail method."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {"metadata": "test_metadata"}
        mock_requests.get.return_value = mock_response

        metadata = pinot.get_segment_metadata_detail("test_table")

        assert metadata["metadata"] == "test_metadata"

    def test_get_index_column_detail_success(self, mock_pinot_config, mock_requests):
        """Test get_index_column_detail method with success."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {"indexes": ["index1", "index2"]}
        mock_requests.get.return_value = mock_response

        detail = pinot.get_index_column_detail("test_table", "segment1")

        assert detail["indexes"] == ["index1", "index2"]

    def test_get_index_column_detail_not_found(self, mock_pinot_config, mock_requests):
        """Test get_index_column_detail method when not found."""
        pinot = PinotClient(mock_pinot_config)

        mock_requests.get.side_effect = Exception("Not found")

        with pytest.raises(ValueError, match="Index column detail not found"):
            pinot.get_index_column_detail("test_table", "segment1")

    def test_get_tableconfig_schema_detail(self, mock_pinot_config, mock_requests):
        """Test get_tableconfig_schema_detail method."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {"config": "test_config"}
        mock_requests.get.return_value = mock_response

        config = pinot.get_tableconfig_schema_detail("test_table")

        assert config["config"] == "test_config"

    def test_create_schema(self, mock_pinot_config, mock_requests):
        """Test create_schema method."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {"status": "created"}
        mock_requests.post.return_value = mock_response

        schema_json = '{"schemaName": "test", "dimensionFieldSpecs": []}'
        result = pinot.create_schema(schema_json)

        assert result["status"] == "created"

    def test_update_schema(self, mock_pinot_config, mock_requests):
        """Test update_schema method."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {"status": "updated"}
        mock_requests.put.return_value = mock_response

        schema_json = '{"schemaName": "test", "dimensionFieldSpecs": []}'
        result = pinot.update_schema("test", schema_json)

        assert result["status"] == "updated"

    def test_get_schema(self, mock_pinot_config, mock_requests):
        """Test get_schema method."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {"schema": "test_schema"}
        mock_requests.get.return_value = mock_response

        schema = pinot.get_schema("test")

        assert schema["schema"] == "test_schema"

    def test_create_table_config(self, mock_pinot_config, mock_requests):
        """Test create_table_config method."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {"status": "created"}
        mock_requests.post.return_value = mock_response

        config_json = '{"tableName": "test", "tableType": "OFFLINE"}'
        result = pinot.create_table_config(config_json)

        assert result["status"] == "created"

    def test_update_table_config(self, mock_pinot_config, mock_requests):
        """Test update_table_config method."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {"status": "updated"}
        mock_requests.put.return_value = mock_response

        config_json = '{"tableName": "test", "tableType": "OFFLINE"}'
        result = pinot.update_table_config("test", config_json)

        assert result["status"] == "updated"

    def test_get_table_config(self, mock_pinot_config, mock_requests):
        """Test get_table_config method."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {"OFFLINE": {"config": "test"}}
        mock_requests.get.return_value = mock_response

        config = pinot.get_table_config("test", "OFFLINE")

        assert config["config"] == "test"

    def test_get_table_config_no_type(self, mock_pinot_config, mock_requests):
        """Test get_table_config method without table type."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {"OFFLINE": {"config": "test"}}
        mock_requests.get.return_value = mock_response

        config = pinot.get_table_config("test")

        assert "OFFLINE" in config
        assert config["OFFLINE"]["config"] == "test"

    def test_is_table_filtering_enabled_with_none(self, mock_pinot_config):
        """Test _is_table_filtering_enabled returns False with None."""
        mock_pinot_config.included_tables = None
        pinot = PinotClient(mock_pinot_config)

        assert pinot._is_table_filtering_enabled() is False

    def test_is_table_filtering_enabled_with_empty_list(self, mock_pinot_config):
        """Test _is_table_filtering_enabled returns False with empty list."""
        mock_pinot_config.included_tables = []
        pinot = PinotClient(mock_pinot_config)

        assert pinot._is_table_filtering_enabled() is False

    def test_is_table_filtering_enabled_with_patterns(self, mock_pinot_config):
        """Test _is_table_filtering_enabled returns True with patterns."""
        mock_pinot_config.included_tables = ["table1", "table2*"]
        pinot = PinotClient(mock_pinot_config)

        assert pinot._is_table_filtering_enabled() is True

    def test_filter_tables_no_filter_configured(self, mock_pinot_config):
        """Test that _filter_tables returns all tables when no filter configured."""
        pinot = PinotClient(mock_pinot_config)
        tables = ["table1", "table2", "table3"]

        result = pinot._filter_tables(tables)

        assert result == tables

    def test_filter_tables_with_patterns(self, mock_pinot_config):
        """Test that _filter_tables applies patterns correctly."""
        mock_pinot_config.included_tables = ["prod_*", "important_table"]
        pinot = PinotClient(mock_pinot_config)
        tables = ["prod_users", "prod_orders", "dev_users", "important_table"]

        result = pinot._filter_tables(tables)

        assert result == ["prod_users", "prod_orders", "important_table"]

    def test_filter_tables_excludes_non_matching(self, mock_pinot_config):
        """Test that _filter_tables excludes tables not in the filter."""
        mock_pinot_config.included_tables = ["allowed_table"]
        pinot = PinotClient(mock_pinot_config)
        tables = ["allowed_table", "excluded_table", "another_excluded"]

        result = pinot._filter_tables(tables)

        assert result == ["allowed_table"]
        assert "excluded_table" not in result
        assert "another_excluded" not in result

    def test_filter_tables_empty_list(self, mock_pinot_config):
        """Test that _filter_tables handles empty table list."""
        mock_pinot_config.included_tables = ["prod_*"]
        pinot = PinotClient(mock_pinot_config)

        result = pinot._filter_tables([])

        assert result == []

    def test_get_tables_with_filtering(self, mock_pinot_config, mock_requests):
        """Test that get_tables applies filtering when configured."""
        mock_pinot_config.included_tables = ["prod_*"]
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {
            "tables": ["prod_users", "prod_orders", "dev_users"]
        }
        mock_requests.get.return_value = mock_response

        tables = pinot.get_tables()

        assert tables == ["prod_users", "prod_orders"]
        assert "dev_users" not in tables

    def test_get_tables_filter_can_leave_out_the_own_database(
        self, mock_pinot_config, mock_requests
    ):
        mock_pinot_config.database = "db1"
        mock_pinot_config.included_tables = ["events", "db1.users"]
        # Pinot lists the tables of a named database with its name.
        mock_requests.get.return_value.json.return_value = {
            "tables": ["db1.events", "db1.users", "db1.orders"]
        }

        tables = PinotClient(mock_pinot_config).get_tables()

        assert tables == ["db1.events", "db1.users"]

    def test_execute_query_blocks_unauthorized_table_in_from(
        self, mock_pinot_config, mock_requests
    ):
        """Test execute_query blocks unauthorized table in FROM clause."""
        mock_pinot_config.included_tables = ["allowed_table", "another_allowed"]
        pinot = PinotClient(mock_pinot_config)

        # Mock the HTTP response
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "resultTable": {
                "dataSchema": {"columnNames": ["col1"]},
                "rows": [["data"]],
            }
        }
        mock_requests.post.return_value = mock_response

        # Query with unauthorized table should raise ValueError
        with pytest.raises(ValueError, match="unauthorized tables"):
            pinot.execute_query("SELECT * FROM unauthorized_table")

    def test_execute_query_blocks_unauthorized_table_in_join(
        self, mock_pinot_config, mock_requests
    ):
        """Test execute_query blocks unauthorized table in JOIN clause."""
        mock_pinot_config.included_tables = ["allowed_table"]
        pinot = PinotClient(mock_pinot_config)

        # Mock the HTTP response
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "resultTable": {
                "dataSchema": {"columnNames": ["col1"]},
                "rows": [["data"]],
            }
        }
        mock_requests.post.return_value = mock_response

        # Query joining unauthorized table should raise ValueError
        query = """
            SELECT a.*, b.name
            FROM allowed_table a
            JOIN unauthorized_table b ON a.id = b.id
        """
        with pytest.raises(ValueError, match="unauthorized tables"):
            pinot.execute_query(query)

    def test_execute_query_allows_authorized_tables(
        self, mock_pinot_config, mock_requests
    ):
        """Test that execute_query allows queries with authorized tables."""
        mock_pinot_config.included_tables = ["table1", "table2"]
        pinot = PinotClient(mock_pinot_config)

        # Mock the HTTP response
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "resultTable": {
                "dataSchema": {"columnNames": ["col1"]},
                "rows": [["data"]],
            }
        }
        mock_requests.post.return_value = mock_response

        # Query with authorized tables should succeed
        result = pinot.execute_query(
            "SELECT * FROM table1 JOIN table2 ON table1.id = table2.id"
        )

        assert result == [{"col1": "data"}]

    def test_execute_query_allows_all_when_no_filter(
        self, mock_pinot_config, mock_requests
    ):
        """Test that execute_query allows any table when filtering is not configured."""
        mock_pinot_config.included_tables = None
        pinot = PinotClient(mock_pinot_config)

        # Mock the HTTP response
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "resultTable": {
                "dataSchema": {"columnNames": ["col1"]},
                "rows": [["data"]],
            }
        }
        mock_requests.post.return_value = mock_response

        # Should allow any table when no filter configured
        result = pinot.execute_query("SELECT * FROM any_table_name")

        assert result == [{"col1": "data"}]

    def test_execute_query_rejects_non_select_when_no_filter(
        self, mock_pinot_config, mock_requests
    ):
        """Test execute_query rejects write statements even without table filtering."""
        mock_pinot_config.included_tables = None
        pinot = PinotClient(mock_pinot_config)

        with pytest.raises(ValueError, match="Only read-only SELECT queries"):
            pinot.execute_query("DELETE FROM any_table_name WHERE id = 1")

        mock_requests.post.assert_not_called()

    def test_execute_query_rejects_stacked_statement(
        self, mock_pinot_config, mock_requests
    ):
        """Test execute_query rejects stacked statements after a SELECT."""
        pinot = PinotClient(mock_pinot_config)

        with pytest.raises(
            ValueError, match="Only a single read-only SELECT statement"
        ):
            pinot.execute_query("SELECT * FROM test_table; DROP TABLE test_table")

        mock_requests.post.assert_not_called()

    def test_execute_query_rejects_obfuscated_destructive_keyword(
        self, mock_pinot_config, mock_requests
    ):
        """Test execute_query rejects destructive keywords hidden by comments."""
        pinot = PinotClient(mock_pinot_config)

        with pytest.raises(
            ValueError, match="Only a single read-only SELECT statement"
        ):
            pinot.execute_query("SELECT * FROM test_table; DR/**/OP TABLE test_table")

        mock_requests.post.assert_not_called()

    def test_execute_query_rejects_prohibited_keyword_in_cte(
        self, mock_pinot_config, mock_requests
    ):
        """Test execute_query rejects write operations embedded in a WITH query."""
        pinot = PinotClient(mock_pinot_config)

        with pytest.raises(ValueError, match="prohibited keyword UPDATE"):
            pinot.execute_query(
                "WITH cte AS (UPDATE test_table SET name = 'x') SELECT * FROM cte"
            )

        mock_requests.post.assert_not_called()

    def test_execute_query_rejects_with_without_top_level_select(
        self, mock_pinot_config, mock_requests
    ):
        """Test WITH queries must resolve to a top-level SELECT."""
        pinot = PinotClient(mock_pinot_config)

        with pytest.raises(ValueError, match="WITH queries must resolve"):
            pinot.execute_query("WITH cte AS (SELECT * FROM test_table) VALUES (1)")

        mock_requests.post.assert_not_called()

    def test_execute_query_allows_trailing_semicolon_comments_and_string_semicolons(
        self, mock_pinot_config, mock_requests
    ):
        """Test read-only validation keeps string semicolons and strips comments."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {
            "resultTable": {
                "dataSchema": {"columnNames": ["literal"]},
                "rows": [["; DROP TABLE test_table"]],
            }
        }
        mock_requests.post.return_value = mock_response

        result = pinot.execute_query(
            "/* leading */ SELECT '; DROP TABLE test_table' AS literal FROM test_table;"
        )

        assert result == [{"literal": "; DROP TABLE test_table"}]
        assert mock_requests.post.call_args.kwargs["json"]["sql"] == (
            "SELECT '; DROP TABLE test_table' AS literal FROM test_table LIMIT 501"
        )

    def test_execute_query_allows_with_select(self, mock_pinot_config, mock_requests):
        """Test read-only validation allows WITH queries that resolve to SELECT."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {
            "resultTable": {
                "dataSchema": {"columnNames": ["col1"]},
                "rows": [["data"]],
            }
        }
        mock_requests.post.return_value = mock_response

        result = pinot.execute_query(
            "WITH cte AS (SELECT * FROM test_table) SELECT * FROM cte"
        )

        assert result == [{"col1": "data"}]
        assert mock_requests.post.call_args.kwargs["json"]["sql"] == (
            "WITH cte AS (SELECT * FROM test_table) SELECT * FROM cte LIMIT 501"
        )

    def test_execute_query_allows_order_by_desc(self, mock_pinot_config, mock_requests):
        """Test DESC sort direction is accepted in read-only SELECT queries."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {
            "resultTable": {
                "dataSchema": {"columnNames": ["col1"]},
                "rows": [["data"]],
            }
        }
        mock_requests.post.return_value = mock_response

        result = pinot.execute_query(
            "SELECT * FROM test_table ORDER BY created_at DESC LIMIT 10"
        )

        assert result == [{"col1": "data"}]
        assert mock_requests.post.call_args.kwargs["json"]["sql"] == (
            "SELECT * FROM test_table ORDER BY created_at DESC LIMIT 10"
        )

    def test_execute_query_rejects_trailing_pinot_option(
        self, mock_pinot_config, mock_requests
    ):
        """Callers cannot override server-controlled Pinot execution options."""
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {
            "resultTable": {
                "dataSchema": {"columnNames": ["col1"]},
                "rows": [["data"]],
            }
        }
        mock_requests.post.return_value = mock_response

        with pytest.raises(ValueError, match="server-controlled"):
            pinot.execute_query("SELECT * FROM test_table OPTION(timeoutMs=30000)")
        mock_requests.post.assert_not_called()

    @pytest.mark.parametrize("query", ["SELECT FROM", "SELECT X'0G' FROM test_table"])
    def test_execute_query_rejects_invalid_select_syntax(
        self, mock_pinot_config, mock_requests, query
    ):
        """Test parser validation rejects malformed SELECT syntax."""
        pinot = PinotClient(mock_pinot_config)

        with pytest.raises(ValueError, match="Only valid read-only SELECT"):
            pinot.execute_query(query)

        mock_requests.post.assert_not_called()

    def test_execute_query_blocks_multiple_unauthorized_tables(
        self, mock_pinot_config, mock_requests
    ):
        """Test that execute_query reports all unauthorized tables in error message."""
        mock_pinot_config.included_tables = ["allowed_table"]
        pinot = PinotClient(mock_pinot_config)

        # Mock the HTTP response
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "resultTable": {
                "dataSchema": {"columnNames": ["col1"]},
                "rows": [["data"]],
            }
        }
        mock_requests.post.return_value = mock_response

        # Query with multiple unauthorized tables
        query = """
            SELECT * FROM unauthorized1
            JOIN unauthorized2 ON unauthorized1.id = unauthorized2.id
        """
        with pytest.raises(ValueError, match="unauthorized tables"):
            pinot.execute_query(query)

    def test_execute_query_blocks_unauthorized_table_in_subquery(
        self, mock_pinot_config, mock_requests
    ):
        """Test execute_query blocks unauthorized table in subquery."""
        mock_pinot_config.included_tables = ["allowed_table"]
        pinot = PinotClient(mock_pinot_config)

        # Mock the HTTP response
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "resultTable": {
                "dataSchema": {"columnNames": ["col1"]},
                "rows": [["data"]],
            }
        }
        mock_requests.post.return_value = mock_response

        # Query with unauthorized table in subquery should raise ValueError
        query = """
            SELECT * FROM allowed_table
            WHERE id IN (SELECT id FROM unauthorized_table WHERE active = 1)
        """
        with pytest.raises(ValueError, match="unauthorized tables"):
            pinot.execute_query(query)

    def test_execute_query_allows_authorized_table_in_subquery(
        self, mock_pinot_config, mock_requests
    ):
        """Test that execute_query allows queries with authorized table in subquery."""
        mock_pinot_config.included_tables = ["allowed_table", "another_allowed"]
        pinot = PinotClient(mock_pinot_config)

        # Mock the HTTP response
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "resultTable": {
                "dataSchema": {"columnNames": ["col1"]},
                "rows": [["data"]],
            }
        }
        mock_requests.post.return_value = mock_response

        # Query with authorized tables in subquery should succeed
        query = """
            SELECT * FROM allowed_table
            WHERE id IN (SELECT id FROM another_allowed WHERE active = 1)
        """
        result = pinot.execute_query(query)

        assert result == [{"col1": "data"}]

    def test_extract_table_names_comma_separated(self, mock_pinot_config):
        """Test extracting table names from comma-separated tables in FROM"""
        pinot = PinotClient(mock_pinot_config)
        query = "SELECT * FROM table1, table2, table3"

        result = pinot._extract_sql_table_names(query)

        assert set(result) == {"table1", "table2", "table3"}

    def test_extract_table_names_with_cte(self, mock_pinot_config):
        """Test extracting table names from WITH clause (CTE)"""
        pinot = PinotClient(mock_pinot_config)
        query = "WITH cte AS (SELECT * FROM unauthorized_table) SELECT * FROM cte"

        result = pinot._extract_sql_table_names(query)

        assert result == ["unauthorized_table"]

    @pytest.mark.parametrize(
        "query,expected",
        [
            (
                "WITH cte AS (SELECT * FROM allowed_table) "
                'SELECT * FROM "observability"."cte"',
                {"allowed_table", "observability.cte"},
            ),
            (
                "WITH cte AS (SELECT * FROM allowed_table) SELECT * FROM cte "
                "JOIN (WITH cte AS (SELECT * FROM forbidden_table) "
                "SELECT * FROM cte) nested ON 1 = 1",
                {"allowed_table", "forbidden_table"},
            ),
            (
                "WITH cte AS (SELECT * FROM allowed_table) "
                "SELECT * FROM (SELECT * FROM forbidden_table AS cte) nested",
                {"allowed_table", "forbidden_table"},
            ),
        ],
    )
    def test_extract_table_names_preserves_scoped_physical_sources(
        self, mock_pinot_config, query, expected
    ):
        pinot = PinotClient(mock_pinot_config)
        assert set(pinot._extract_sql_table_names(query)) == expected

    def test_extract_table_names_nested_subquery(self, mock_pinot_config):
        """Test extracting table names from nested subquery"""
        pinot = PinotClient(mock_pinot_config)
        query = "SELECT * FROM (SELECT * FROM unauthorized_table) AS subq"

        result = pinot._extract_sql_table_names(query)

        assert "unauthorized_table" in result

    def test_extract_table_names_different_join_types(self, mock_pinot_config):
        """Test extracting table names from different JOIN types"""
        pinot = PinotClient(mock_pinot_config)
        queries = [
            "SELECT * FROM t1 LEFT JOIN t2 ON t1.id = t2.id",
            "SELECT * FROM t1 RIGHT JOIN t2 ON t1.id = t2.id",
            "SELECT * FROM t1 INNER JOIN t2 ON t1.id = t2.id",
            "SELECT * FROM t1 OUTER JOIN t2 ON t1.id = t2.id",
            "SELECT * FROM t1 CROSS JOIN t2",
        ]

        for query in queries:
            result = pinot._extract_sql_table_names(query)
            assert set(result) == {"t1", "t2"}, f"Failed for query: {query}"

    def test_extract_table_names_union_query(self, mock_pinot_config):
        """Test extracting table names from UNION query"""
        pinot = PinotClient(mock_pinot_config)
        query = "SELECT * FROM table1 UNION SELECT * FROM table2"

        result = pinot._extract_sql_table_names(query)

        assert set(result) == {"table1", "table2"}

    def test_extract_table_names_multiple_schemas(self, mock_pinot_config):
        """Test extracting table names with schema prefix"""
        pinot = PinotClient(mock_pinot_config)
        query = "SELECT * FROM database.schema.table_name"

        result = pinot._extract_sql_table_names(query)

        assert result == ["database.schema.table_name"]

    def test_lookup_uses_default_database_for_unqualified_names(
        self, mock_pinot_config
    ):
        mock_pinot_config.database = "analytics"
        pinot = PinotClient(mock_pinot_config)
        query = "SELECT LOOKUP('users', 'name', 'id', id) FROM analytics.events"

        assert pinot._extract_sql_table_names(query) == ["default.users", "events"]

    @pytest.mark.parametrize(
        "database,source,pattern,allowed",
        [
            ("", "events", "events", True),
            ("", "default.events", "events", True),
            ("", "events", "default.events", True),
            ("", "other.events", "events", False),
            ("", "other.events", "other.events", True),
            ("", "other.events", "other.*", True),
            ("", "other.events", "*", True),
            ("", "other.events", "*events", True),
            ("", "prod_db.events", "prod_*", False),
            ("", "prod_db.prod_events", "prod_*", False),
            ("", "prod_db.events", "prod_*.events", True),
            ("db1", "events", "events", True),
            ("db1", "db1.events", "events", True),
            ("db1", "events", "db1.*", True),
            ("db1", "events", "db1*", False),
            ("db1", "events", "default.events", False),
            ("db1", "default.events", "events", False),
            ("db1", "default.events", "default.events", True),
        ],
    )
    def test_table_filter_takes_the_database_into_account(
        self, mock_pinot_config, database, source, pattern, allowed
    ):
        mock_pinot_config.database = database
        mock_pinot_config.included_tables = [pattern]
        pinot = PinotClient(mock_pinot_config)
        query = f"SELECT id FROM {source}"  # noqa: S608

        assert pinot._filter_tables([source]) == ([source] if allowed else [])
        if allowed:
            pinot._validate_table_access(query)
            pinot._validate_table_name_access(source)
        else:
            with pytest.raises(ValueError, match="unauthorized tables"):
                pinot._validate_table_access(query)
            with pytest.raises(ValueError, match="Access denied to table"):
                pinot._validate_table_name_access(source)

    @pytest.mark.parametrize(
        ("method", "arguments"),
        [
            ("get_table_detail", ["NAME"]),
            ("get_segments", ["NAME"]),
            ("get_segment_metadata_detail", ["NAME"]),
            ("get_index_column_detail", ["NAME", "segment"]),
            ("get_tableconfig_schema_detail", ["NAME"]),
            ("get_table_config", ["NAME"]),
            ("update_table_config", ["NAME", "{}"]),
            ("create_table_config", ['{"tableName": "NAME"}']),
            ("validate_table_config", ['{"tableName": "NAME"}']),
            ("get_schema", ["NAME"]),
            ("update_schema", ["NAME", "{}"]),
            ("create_schema", ['{"schemaName": "NAME"}']),
        ],
    )
    def test_table_tools_take_the_database_into_account(
        self, mock_pinot_config, mock_requests, method, arguments
    ):
        mock_pinot_config.database = "db1"
        mock_pinot_config.included_tables = ["prod_*"]
        tool = getattr(PinotClient(mock_pinot_config), method)

        with pytest.raises(ValueError, match="Access denied to table"):
            tool(*(value.replace("NAME", "prod_db.prod_events") for value in arguments))
        assert mock_requests.mock_calls == []

        tool(*(value.replace("NAME", "db1.prod_events") for value in arguments))
        assert mock_requests.mock_calls != []

    def test_extract_table_names_removes_comments(self, mock_pinot_config):
        """Test that SQL comments are removed before extraction"""
        pinot = PinotClient(mock_pinot_config)
        query = """
            -- This is a comment with FROM fake_table
            SELECT * FROM real_table
            /* Multi-line comment
               FROM another_fake_table */
        """

        result = pinot._extract_sql_table_names(query)

        assert "real_table" in result
        assert "fake_table" not in result
        assert "another_fake_table" not in result

    def test_extract_table_names_case_insensitive(self, mock_pinot_config):
        """Test that FROM and JOIN keywords are case insensitive"""
        pinot = PinotClient(mock_pinot_config)
        queries = [
            "select * from table1",
            "SELECT * FROM table2",
            "SeLeCt * FrOm table3",
            "SELECT * from table4 join table5",
        ]

        results = []
        for query in queries:
            results.extend(pinot._extract_sql_table_names(query))

        assert "table1" in results
        assert "table2" in results
        assert "table3" in results
        assert "table4" in results
        assert "table5" in results

    def test_extract_table_names_double_quoted(self, mock_pinot_config):
        """Test extracting table names with double quotes"""
        pinot = PinotClient(mock_pinot_config)
        queries = [
            'SELECT * FROM "table_name"',
            'SELECT * FROM "table with spaces"',
            'SELECT * FROM t1 JOIN "quoted_table" ON t1.id = quoted_table.id',
        ]

        result1 = pinot._extract_sql_table_names(queries[0])
        assert "table_name" in result1

        result2 = pinot._extract_sql_table_names(queries[1])
        assert "table with spaces" in result2

        result3 = pinot._extract_sql_table_names(queries[2])
        assert "t1" in result3
        assert "quoted_table" in result3

    def test_extract_table_names_backtick_quoted(self, mock_pinot_config):
        """Reject syntax that the existing read-query Trino parser rejects."""
        pinot = PinotClient(mock_pinot_config)
        queries = [
            "SELECT * FROM `table_name`",
            "SELECT * FROM `table with spaces`",
            "SELECT * FROM t1 JOIN `quoted_table` ON t1.id = quoted_table.id",
        ]

        for query in queries:
            with pytest.raises(ValueError):
                pinot._extract_sql_table_names(query)
            with pytest.raises(ValueError):
                pinot.validate_read_query(query)

    def test_extract_table_names_mixed_quoted_unquoted(self, mock_pinot_config):
        """Test extracting mix of quoted and unquoted table names"""
        pinot = PinotClient(mock_pinot_config)
        query = 'SELECT * FROM normal_table, "quoted table", "another_table"'

        result = pinot._extract_sql_table_names(query)

        assert "normal_table" in result
        assert "quoted table" in result
        assert "another_table" in result

    def test_validate_table_name_access_integration(
        self, mock_pinot_config, mock_requests
    ):
        """Test _validate_table_name_access integration with table operations"""
        mock_pinot_config.included_tables = ["allowed_table"]
        pinot = PinotClient(mock_pinot_config)

        # Blocks unauthorized table
        with pytest.raises(ValueError, match="Access denied to table"):
            pinot.get_table_detail("unauthorized_table")

        # Allows authorized table
        mock_response = MagicMock()
        mock_response.json.return_value = {"tableName": "allowed_table"}
        mock_requests.get.return_value = mock_response

        result = pinot.get_table_detail("allowed_table")
        assert result == {"tableName": "allowed_table"}

    def test_table_operations_allow_all_when_no_filter(
        self, mock_pinot_config, mock_requests
    ):
        """Test that table operations allow any table when filtering not configured"""
        mock_pinot_config.included_tables = None
        pinot = PinotClient(mock_pinot_config)

        mock_response = MagicMock()
        mock_response.json.return_value = {"tableName": "any_table"}
        mock_requests.get.return_value = mock_response

        # Should not raise - no filtering configured
        result = pinot.get_table_detail("any_table_name")
        assert result == {"tableName": "any_table"}

    def test_create_schema_validates_schema_name_from_json(
        self, mock_pinot_config, mock_requests
    ):
        """Test that create_schema validates schema name extracted from JSON"""
        mock_pinot_config.included_tables = ["prod_*"]
        pinot = PinotClient(mock_pinot_config)

        # Should block unauthorized schema
        with pytest.raises(ValueError, match="Access denied to table"):
            pinot.create_schema('{"schemaName": "dev_unauthorized"}')

        # Should allow authorized schema
        mock_response = MagicMock()
        mock_response.json.return_value = {"status": "success"}
        mock_requests.post.return_value = mock_response

        result = pinot.create_schema('{"schemaName": "prod_authorized"}')
        assert result == {"status": "success"}

    def test_create_table_config_validates_table_name_from_json(
        self, mock_pinot_config, mock_requests
    ):
        """Test that create_table_config validates table name extracted from JSON"""
        mock_pinot_config.included_tables = ["prod_*"]
        pinot = PinotClient(mock_pinot_config)

        # Should block unauthorized table
        with pytest.raises(ValueError, match="Access denied to table"):
            pinot.create_table_config('{"tableName": "dev_unauthorized"}')

        # Should allow authorized table
        mock_response = MagicMock()
        mock_response.json.return_value = {"status": "success"}
        mock_requests.post.return_value = mock_response

        result = pinot.create_table_config('{"tableName": "prod_authorized"}')
        assert result == {"status": "success"}

    def test_extract_table_names_excludes_join_keywords(self, mock_pinot_config):
        """Actual JOIN keywords are not physical table sources."""
        pinot = PinotClient(mock_pinot_config)
        join_keywords = ["LEFT", "RIGHT", "INNER", "OUTER", "CROSS", "FULL"]

        for keyword in join_keywords:
            query = (
                f"SELECT table1.id, table2.name FROM table1 {keyword} JOIN table2 "  # noqa: S608
                "ON table1.id = table2.id"
            )
            result = pinot._extract_sql_table_names(query)
            assert set(result) == {"table1", "table2"}

    def test_reload_table_filters_success(self, mock_pinot_config, tmp_path):
        """Test successful reload of table filters."""
        # Create a temporary filter file
        filter_file = tmp_path / "filters.yaml"
        filter_file.write_text("included_tables:\n  - table1\n  - table2\n")

        mock_pinot_config.table_filter_file = str(filter_file)
        mock_pinot_config.included_tables = ["old_table"]
        pinot = PinotClient(mock_pinot_config)

        # Reload with new filters
        result = pinot.reload_table_filters(dry_run=False)

        assert result["status"] == "success"
        assert result["applied"] is True
        assert result["previous_filter_count"] == 1
        assert result["new_filter_count"] == 2
        assert result["previous_filters"] == ["old_table"]
        assert set(result["new_filters"]) == {"table1", "table2"}
        assert pinot._included_tables == ["table1", "table2"]

    def test_reload_table_filters_dry_run_does_not_mutate(
        self, mock_pinot_config, tmp_path
    ):
        """A dry run validates the candidate file but preserves active filters."""
        filter_file = tmp_path / "filters.yaml"
        filter_file.write_text("included_tables:\n  - candidate_*\n")

        mock_pinot_config.table_filter_file = str(filter_file)
        mock_pinot_config.included_tables = ["active_*"]
        pinot = PinotClient(mock_pinot_config)

        result = pinot.reload_table_filters(dry_run=True)

        assert result["status"] == "preview"
        assert result["applied"] is False
        assert result["previous_filters"] == ["active_*"]
        assert result["new_filters"] == ["candidate_*"]
        assert pinot._included_tables == ["active_*"]

    def test_reload_table_filters_rejects_candidate_changed_after_preview(
        self, mock_pinot_config, tmp_path
    ):
        filter_file = tmp_path / "filters.yaml"
        filter_file.write_text("included_tables:\n  - changed_*\n")
        mock_pinot_config.table_filter_file = str(filter_file)
        mock_pinot_config.included_tables = ["active_*"]
        pinot = PinotClient(mock_pinot_config)

        with pytest.raises(ValueError, match="changed after preview"):
            pinot.reload_table_filters(
                dry_run=False,
                expected_filters=["previewed_*"],
                require_expected=True,
            )

        assert pinot._included_tables == ["active_*"]

    def test_reload_table_filters_no_file_configured(self, mock_pinot_config):
        """Test reload fails when no filter file is configured."""
        mock_pinot_config.table_filter_file = None
        pinot = PinotClient(mock_pinot_config)

        with pytest.raises(ValueError, match="No table filter file configured"):
            pinot.reload_table_filters()

    def test_reload_table_filters_file_not_found(self, mock_pinot_config):
        """Test reload fails when filter file doesn't exist."""
        mock_pinot_config.table_filter_file = "/nonexistent/file.yaml"
        pinot = PinotClient(mock_pinot_config)

        with pytest.raises(FileNotFoundError):
            pinot.reload_table_filters()

    def test_reload_table_filters_empty_list_fails_closed(
        self, mock_pinot_config, tmp_path
    ):
        """An accidental empty list fails without changing the old policy."""
        # Create filter file with empty list
        filter_file = tmp_path / "filters.yaml"
        filter_file.write_text("included_tables: []\n")

        mock_pinot_config.table_filter_file = str(filter_file)
        mock_pinot_config.included_tables = ["table1", "table2"]
        pinot = PinotClient(mock_pinot_config)

        with pytest.raises(ValueError, match="allow_all: true"):
            pinot.reload_table_filters()
        assert pinot._included_tables == ["table1", "table2"]

    def test_reload_table_filters_from_none_to_filters(
        self, mock_pinot_config, tmp_path
    ):
        """Test reload from no filters to having filters."""
        filter_file = tmp_path / "filters.yaml"
        filter_file.write_text("included_tables:\n  - prod_*\n")

        mock_pinot_config.table_filter_file = str(filter_file)
        mock_pinot_config.included_tables = None
        pinot = PinotClient(mock_pinot_config)

        result = pinot.reload_table_filters(dry_run=False)

        assert result["status"] == "success"
        assert result["previous_filter_count"] == 0
        assert result["new_filter_count"] == 1
        assert result["previous_filters"] is None
        assert result["new_filters"] == ["prod_*"]


@pytest.fixture
def native_query_response(mock_native_http):
    response = {
        "resultTable": {
            "dataSchema": {"columnNames": ["id"], "columnDataTypes": ["LONG"]},
            "rows": [[7]],
        },
        "exceptions": [],
        "numServersQueried": 2,
        "numServersResponded": 2,
        "numGroupsLimitReached": False,
        "requestId": 123,
        "timeUsedMs": 9,
        "numDocsScanned": 13,
    }
    mock_native_http.payload = response
    return response


class TestQueryExecutionEvidence:
    """The evidence path must not turn missing or partial execution into success."""

    @pytest.mark.parametrize(
        "table,allowed,complete",
        [
            ("events", "events", True),
            ("observability.events", "observability.events", True),
            ("observability.events", "events", False),
            ("observability.events", "observability", False),
            ("checkout-events", "checkout-events", True),
            ("123events", "123events", True),
            ("observability.checkout-events", "*.checkout-events", True),
            ("123-observability.123events", "123-observability.*", True),
            ("observability.checkout-events", "observability", False),
        ],
    )
    def test_incident_query_applies_actual_table_allowlist_before_native_submission(
        self,
        mock_pinot_config,
        mock_native_http,
        native_query_response,
        table,
        allowed,
        complete,
    ):
        mock_pinot_config.included_tables = [allowed]
        columns = ["service", "version", "zone", "errorClass", "count"]
        native_query_response["resultTable"] = {
            "dataSchema": {
                "columnNames": columns,
                "columnDataTypes": ["STRING"] * 4 + ["LONG"],
            },
            "rows": [],
        }
        investigations = IncidentService(
            {
                "demo": IncidentProfile(
                    table=table,
                    tenant_value="tenant-a",
                    authorized_principals=["alice"],
                )
            },
            PinotClient(mock_pinot_config).execute_query_with_metadata,
            wall_clock=lambda: 1000,
        )
        run = investigations.begin("demo", "api", 100, 200, 300, principal="alice")
        evidence = investigations.query(run.run_id, "incident", principal="alice")
        assert evidence.complete is complete
        assert len(mock_native_http.requests) == int(complete)
        if complete:
            assert evidence.columns == columns
            assert evidence.error is None
            submitted = json.loads(mock_native_http.requests[0].content)
            assert evidence.sql == submitted["sql"]
        else:
            assert evidence.error == "Query execution failed: ValueError"

    def test_bounded_request_preserves_evidence_and_correlation(
        self, mock_pinot_config, mock_native_http, native_query_response
    ):
        client = PinotClient(mock_pinot_config)
        native_query_response["stageStats"] = {"1": {"private": "detail"}}
        native_query_response["serverStats"] = "private-server"
        result = client.execute_query_with_metadata(
            "SELECT id FROM test_table",
            max_rows=7,
            request_id="run-123",
            application_name="incident-reader",
        )

        payload = json.loads(mock_native_http.requests[0].content)
        assert payload["sql"] == "SELECT id FROM test_table LIMIT 7"
        assert "clientQueryId=run-123" in payload["queryOptions"]
        assert "applicationName=incident-reader" in payload["queryOptions"]
        assert len(mock_native_http.requests) == 1
        assert result.columns == ["id"]
        assert result.rows == [{"id": 7}]
        assert result.metadata.completeness == "complete"
        assert result.metadata.request_id == "run-123"
        assert result.metadata.native_query_id == 123
        assert (
            result.metadata.query_sha256
            == hashlib.sha256(payload["sql"].encode()).hexdigest()
        )
        assert result.metadata.native_stats == {"timeUsedMs": 9, "numDocsScanned": 13}
        assert "private" not in result.model_dump_json()

    def test_complete_empty_result_retains_schema(
        self, mock_pinot_config, native_query_response
    ):
        native_query_response["resultTable"]["rows"] = []
        result = PinotClient(mock_pinot_config).execute_query_with_metadata(
            "SELECT id FROM test_table WHERE id < 0"
        )
        assert result.columns == ["id"]
        assert result.rows == []
        assert result.metadata.completeness == "complete"
        assert result.metadata.row_limit_reached is False

    @pytest.mark.parametrize(
        "field,value",
        [
            ("numServersResponded", 1),
            ("numGroupsLimitReached", True),
            ("partialResult", True),
            ("isPartialResult", True),
        ],
    )
    def test_partial_execution_keeps_rows_but_never_complete(
        self, mock_pinot_config, native_query_response, field, value
    ):
        native_query_response[field] = value
        result = PinotClient(mock_pinot_config).execute_query_with_metadata(
            "SELECT id FROM test_table"
        )
        assert result.rows == [{"id": 7}]
        assert result.metadata.completeness == "partial"

    @pytest.mark.parametrize(
        "field,value",
        [
            ("maxRowsInJoinReached", True),
            ("maxRowsInWindowReached", True),
            ("mseLiteLeafStageLimitReached", True),
            ("maxRowsInDistinctReached", True),
            ("maxRowsWithoutChangeInDistinctReached", True),
            ("maxExecutionTimeInDistinctReached", True),
            ("earlyTerminationReasons", ["DISTINCT_MAX_EXECUTION_TIME"]),
        ],
    )
    @pytest.mark.parametrize("aggregate_partial_flag", [None, False])
    def test_native_mse_limits_override_absent_or_false_partial_flag(
        self,
        mock_pinot_config,
        native_query_response,
        field,
        value,
        aggregate_partial_flag,
    ):
        native_query_response[field] = value
        if aggregate_partial_flag is not None:
            native_query_response["partialResult"] = aggregate_partial_flag
        result = PinotClient(mock_pinot_config).execute_query_with_metadata(
            "SELECT id FROM test_table"
        )
        assert result.rows == [{"id": 7}]
        assert result.metadata.completeness == "partial"
        assert result.metadata.execution_limit_reached is True
        if field == "earlyTerminationReasons":
            assert result.metadata.early_termination_reasons == value
        else:
            assert result.metadata.execution_limit_flags[field] is True

    def test_unknown_early_termination_reason_is_partial_without_echoing_payload(
        self, mock_pinot_config, native_query_response
    ):
        native_query_response["earlyTerminationReasons"] = ["private server detail"]
        result = PinotClient(mock_pinot_config).execute_query_with_metadata(
            "SELECT id FROM test_table"
        )
        assert result.metadata.completeness == "partial"
        assert result.metadata.early_termination_reasons == [
            "UNRECOGNIZED_NATIVE_REASON"
        ]
        assert "private server detail" not in result.model_dump_json()

    def test_sdk_unknown_evidence_survives_projection(
        self, mock_pinot_config, native_query_response
    ):
        native_query_response.pop("numGroupsLimitReached")
        result = PinotClient(mock_pinot_config).execute_query_with_metadata(
            "SELECT id FROM test_table"
        )
        assert result.rows == [{"id": 7}]
        assert result.metadata.completeness == "unknown"
        assert "group_limit_metadata_missing" in result.metadata.unknown_reasons

    def test_row_bound_is_not_execution_completeness(
        self, mock_pinot_config, mock_native_http, native_query_response
    ):
        result = PinotClient(mock_pinot_config).execute_query_with_metadata(
            "SELECT id FROM test_table LIMIT 1", max_rows=7
        )
        assert json.loads(mock_native_http.requests[0].content)["sql"].endswith(
            "LIMIT 1"
        )
        assert result.metadata.row_limit_reached is True
        assert result.metadata.completeness == "complete"

    @pytest.mark.parametrize("duplicate_aliases", [False, True])
    def test_mcp_rejects_lossy_or_unbounded_projection(
        self, mock_pinot_config, native_query_response, duplicate_aliases
    ):
        if duplicate_aliases:
            native_query_response["resultTable"] = {
                "dataSchema": {
                    "columnNames": ["id", "id"],
                    "columnDataTypes": ["LONG", "LONG"],
                },
                "rows": [[7, 8]],
            }
            message = "unique SQL column aliases"
        else:
            native_query_response["resultTable"]["rows"] = [[7], [8]]
            message = "bounded query row limit"
        with pytest.raises(ValueError, match=message):
            PinotClient(mock_pinot_config).execute_query_with_metadata(
                "SELECT id FROM test_table", max_rows=1
            )

    def test_sdk_decoder_error_is_sanitized(
        self, mock_pinot_config, native_query_response
    ):
        native_query_response["resultTable"]["rows"] = [[7, "private"]]
        with pytest.raises(ValueError, match="malformed query execution") as error:
            PinotClient(mock_pinot_config).execute_query_with_metadata(
                "SELECT id FROM test_table"
            )
        assert "private" not in str(error.value)

    @pytest.mark.filterwarnings("error::FutureWarning")
    def test_sdk_request_preserves_broker_auth_database_and_tls(
        self, mock_pinot_config, mock_native_http, native_query_response
    ):
        mock_pinot_config.token = "Bearer broker-token"
        mock_pinot_config.controller_token = "Bearer controller-token"
        mock_pinot_config.database = "incident_db"
        mock_pinot_config.use_msqe = True
        PinotClient(mock_pinot_config).execute_query_with_metadata(
            "SELECT id FROM test_table", request_id="sdk-request"
        )
        request = mock_native_http.requests[0]
        assert request.headers["authorization"] == "Bearer broker-token"
        assert request.headers["database"] == "incident_db"
        assert request.headers["x-correlation-id"] == "sdk-request"
        assert mock_native_http.clients[0]["verify"] is True
        assert "useMultistageEngine=true" in json.loads(request.content)["queryOptions"]

    def test_row_bound_preserves_pinot_hash_inputs(
        self, mock_pinot_config, mock_native_http, native_query_response
    ):
        # Pinot hashes '4142' as two bytes (AB), but TO_UTF8('4142') as four.
        query = (
            "SELECT MD5('4142'), SHA('4142'), SHA256('4142'), SHA512('4142'), "
            "MD5(TO_UTF8('4142')), SHA256(payload) "
            "FROM (SELECT payload FROM test_table LIMIT 9) AS src"
        )
        mock_pinot_config.included_tables = ["test_table"]
        mock_pinot_config.use_msqe = True
        PinotClient(mock_pinot_config).execute_query_with_metadata(
            f"{query} LIMIT 20", max_rows=5
        )
        assert json.loads(mock_native_http.requests[0].content)["sql"] == (
            f"{query} LIMIT 5"
        )

    @pytest.mark.parametrize(
        "query",
        [
            "SELECT id FROM test_table WHERE name LIKE '50\\%x%%'",
            "SELECT id FROM test_table WHERE name = '%%x'",
            "SELECT id FROM test_table WHERE name = '%(a%'",
            "SELECT id FROM test_table WHERE name = '%s'",
            "SELECT SUBSTRING(name, 1, 3) FROM test_table WHERE ts > NOW() - 1000",
        ],
    )
    def test_sql_reaches_pinot_as_written(
        self, mock_pinot_config, mock_native_http, native_query_response, query
    ):
        result = PinotClient(mock_pinot_config).execute_query_with_metadata(
            query, max_rows=5
        )

        sent = json.loads(mock_native_http.requests[0].content)["sql"]
        assert sent == f"{query} LIMIT 5"
        assert result.metadata.query_sha256 == hashlib.sha256(sent.encode()).hexdigest()

    @pytest.mark.parametrize(
        ("query", "rows", "single_row"),
        [
            ("SELECT COUNT(*) FROM test_table LIMIT 1", [[7]], True),
            ("SELECT COUNT(*) FROM test_table LIMIT 0", [], False),
            ("SELECT id FROM test_table LIMIT 1", [[7]], False),
            # A scalar plugin can share a prefix with a built-in aggregate.
            ("SELECT COUNT_TOKENS(message) FROM test_table LIMIT 2", [[1], [2]], False),
        ],
    )
    def test_result_says_whether_the_query_has_one_row(
        self, mock_pinot_config, native_query_response, query, rows, single_row
    ):
        native_query_response["resultTable"]["rows"] = rows

        result = PinotClient(mock_pinot_config).execute_query_with_metadata(query)

        assert result.metadata.row_limit_reached is True
        assert result.single_row is single_row

    @pytest.mark.parametrize(
        ("query", "multi_stage", "groups_trimmed", "trimming"),
        [
            ("SELECT COUNT(*) FROM test_table GROUP BY id", False, False, "unordered"),
            ("SELECT COUNT(*) FROM test_table GROUP BY id", False, True, "reported"),
            ("SELECT COUNT(*) FROM test_table GROUP BY id", True, False, None),
            ("SELECT COUNT(*) FROM test_table GROUP BY id", True, True, "reported"),
            # Pinot also reports groups that could not have reached the result.
            ("SELECT id FROM test_table GROUP BY id ORDER BY id", False, True, None),
        ],
    )
    def test_result_says_how_groups_can_have_been_dropped(
        self,
        mock_pinot_config,
        native_query_response,
        query,
        multi_stage,
        groups_trimmed,
        trimming,
    ):
        mock_pinot_config.use_msqe = multi_stage
        native_query_response["groupsTrimmed"] = groups_trimmed

        result = PinotClient(mock_pinot_config).execute_query_with_metadata(query)

        assert result.group_trimming == trimming

    @pytest.mark.parametrize(
        ("server_default", "override", "ignored"),
        [
            (False, None, True),
            (True, None, False),
            (True, False, True),
            (False, True, False),
        ],
    )
    def test_result_says_whether_the_engine_ignored_the_offset(
        self,
        mock_pinot_config,
        native_query_response,
        server_default,
        override,
        ignored,
    ):
        mock_pinot_config.use_msqe = server_default

        result = PinotClient(mock_pinot_config).execute_query_with_metadata(
            "SELECT id FROM test_table GROUP BY id ORDER BY id LIMIT 5 OFFSET 5",
            query_options=ReadQueryOptions(use_multi_stage_engine=override),
        )

        assert result.offset_ignored is ignored

    @pytest.mark.parametrize("multi_stage", [False, True])
    def test_groups_that_pinot_can_mix_up_need_an_option(
        self, mock_pinot_config, mock_native_http, native_query_response, multi_stage
    ):
        mock_pinot_config.use_msqe = multi_stage
        client = PinotClient(mock_pinot_config)
        for query in (
            "SELECT COUNT(*) AS id FROM test_table GROUP BY a, DAY(b)",
            "SELECT COUNT(*) AS id FROM test_table GROUP BY MONTH(b), DAY(b)",
        ):
            client.execute_query_with_metadata(query)

        one_expression, two_expressions = (
            json.loads(request.content)["queryOptions"].split(";")
            for request in mock_native_http.requests
        )
        assert "sortAggregateLimitThreshold=1" not in one_expression
        assert "sortAggregateLimitThreshold=1" in two_expressions

    @pytest.mark.parametrize(
        ("query", "message", "multi_stage", "needed"),
        [
            ("SELECT RANK() OVER (ORDER BY id) FROM t", "Unsupported", False, True),
            ("SELECT RANK() OVER (ORDER BY id) FROM t", "Unsupported", True, False),
            ("SELECT UNKNOWN(id) FROM t", "Unsupported", False, False),
            # Pinot 1.5 says the same about all of these.
            (
                "SELECT id FROM t GROUP BY id HAVING COUNT(*) > 1",
                "Failed to find SELECT expression: id in the GROUP-BY clause",
                False,
                True,
            ),
            (
                "SELECT id FROM t HAVING COUNT(*) > 1",
                "Failed to find SELECT expression: id in the GROUP-BY clause",
                False,
                False,
            ),
            (
                "SELECT id, COUNT(*) + a AS n FROM t GROUP BY id",
                "Failed to find SELECT expression: a in the GROUP-BY clause",
                False,
                False,
            ),
        ],
    )
    def test_error_says_whether_the_query_needs_the_multi_stage_engine(
        self,
        mock_pinot_config,
        native_query_response,
        query,
        message,
        multi_stage,
        needed,
    ):
        mock_pinot_config.use_msqe = multi_stage
        native_query_response["exceptions"] = [{"errorCode": 700, "message": message}]

        with pytest.raises(PinotBrokerQueryError) as error:
            PinotClient(mock_pinot_config).execute_query_with_metadata(query)

        assert error.value.needs_multi_stage_engine is needed

    def test_subquery_that_the_single_stage_engine_fails_on_needs_the_other_one(
        self, mock_pinot_config, mock_native_http, broker_http
    ):
        mock_native_http.status = 500
        mock_native_http.text = "Nested query is not supported without gapfill"
        # Python cannot decode the body with this charset.
        mock_native_http.headers = {"Content-Type": "text/plain; charset=utf-16"}
        query = "SELECT COUNT(*) FROM (SELECT id FROM test_table GROUP BY id)"
        client = PinotClient(mock_pinot_config)

        with pytest.raises(PinotBrokerQueryError) as error:
            client.execute_query_with_metadata(query)
        assert error.value.needs_multi_stage_engine is True

        with pytest.raises(broker_http.HTTPStatusError):
            client.execute_query_with_metadata(
                query, query_options=ReadQueryOptions(use_multi_stage_engine=True)
            )
        mock_native_http.status = 403
        with pytest.raises(broker_http.HTTPStatusError):
            client.execute_query_with_metadata(query)

    @pytest.mark.parametrize(
        "body",
        ["", "Gateway failure", '{"exceptions":[{"errorCode":250}]}'],
    )
    def test_subquery_does_not_hide_broker_failures(
        self, mock_pinot_config, mock_native_http, broker_http, body
    ):
        mock_native_http.status = 500
        mock_native_http.text = body
        query = "SELECT COUNT(*) FROM (SELECT id FROM test_table GROUP BY id)"
        with pytest.raises(broker_http.HTTPStatusError) as error:
            PinotClient(mock_pinot_config).execute_query_with_metadata(query)
        assert error.value.response.text == body
        assert len(mock_native_http.requests) == 1

    @pytest.mark.parametrize(
        ("query", "multi_stage", "statistics", "answered"),
        [
            ("SELECT COUNT(*) FROM (SELECT DISTINCT id FROM t)", False, {}, False),
            (
                "SELECT COUNT(*) FROM (SELECT DISTINCT id FROM t)",
                False,
                # Only the multi-stage engine sends these.
                {"stageStats": {}},
                True,
            ),
            ("SELECT COUNT(*) FROM (SELECT DISTINCT id FROM t)", True, {}, True),
            ("SELECT id FROM (SELECT GAPFILL(id, 1) AS id FROM t)", False, {}, True),
        ],
    )
    def test_result_of_a_subquery_is_not_the_answer(
        self,
        mock_pinot_config,
        native_query_response,
        query,
        multi_stage,
        statistics,
        answered,
    ):
        mock_pinot_config.use_msqe = multi_stage
        # Pinot says this without an error if no segment can have matching rows.
        native_query_response["resultTable"]["rows"] = []
        native_query_response |= statistics
        client = PinotClient(mock_pinot_config)

        if answered:
            assert client.execute_query_with_metadata(query).rows == []
        else:
            with pytest.raises(PinotBrokerQueryError) as error:
                client.execute_query_with_metadata(query)
            assert error.value.needs_multi_stage_engine is True

    def test_query_options_override_only_the_current_request(
        self, mock_pinot_config, mock_native_http, native_query_response
    ):
        mock_pinot_config.use_msqe = True
        client = PinotClient(mock_pinot_config)
        query = "SELECT id FROM test_table"
        client.execute_query_with_metadata(
            query,
            max_rows=20,
            request_id="with-options",
            query_options=ReadQueryOptions(
                use_multi_stage_engine=False,
                auto_rewrite_aggregation_type=True,
                num_groups_limit=90_000,
            ),
        )
        client.execute_query_with_metadata(query, request_id="without-options")

        with_options, without_options = [
            json.loads(request.content) for request in mock_native_http.requests
        ]
        assert with_options["sql"].endswith("LIMIT 20")
        assert set(with_options["queryOptions"].split(";")) == {
            "timeoutMs=59000",
            "clientQueryId=with-options",
            "sqlOptionsMode=REJECT",
            "useMultistageEngine=false",
            "autoRewriteAggregationType=true",
            "numGroupsLimit=90000",
        }
        assert set(without_options["queryOptions"].split(";")) == {
            "timeoutMs=59000",
            "clientQueryId=without-options",
            "sqlOptionsMode=REJECT",
            "useMultistageEngine=true",
        }

    def test_agent_grouping_uses_the_null_setting_of_its_probe(
        self, mock_pinot_config, mock_native_http, native_query_response
    ):
        client = PinotClient(mock_pinot_config)
        query = "SELECT id, COUNT(*) FROM test_table GROUP BY id LIMIT 20"
        with agent_budget():
            client.execute_query_with_metadata(query)
        client.execute_query_with_metadata(query)
        governed, usual = [
            json.loads(request.content)["queryOptions"].split(";")
            for request in mock_native_http.requests
        ]
        assert governed.count("enableNullHandling=false") == 1
        assert not any(option.startswith("enableNullHandling=") for option in usual)

    def test_group_limit_applies_only_to_the_current_request(
        self, mock_pinot_config, mock_native_http, native_query_response
    ):
        client = PinotClient(mock_pinot_config)
        query = "SELECT id FROM test_table"
        client.execute_query_with_metadata(
            query, query_options=ReadQueryOptions(num_groups_limit=1_000_001)
        )
        client.execute_query_with_metadata(query)

        with_limit, without_limit = [
            json.loads(request.content)["queryOptions"].split(";")
            for request in mock_native_http.requests
        ]
        assert with_limit.count("numGroupsLimit=1000001") == 1
        assert all(not option.startswith("numGroupsLimit=") for option in without_limit)

    @pytest.mark.parametrize("value", ["broken", True, {"private": "detail"}])
    def test_displayed_statistics_keep_numeric_validation(
        self, mock_pinot_config, native_query_response, value
    ):
        native_query_response["numDocsScanned"] = value
        with pytest.raises(ValueError, match="malformed query execution"):
            PinotClient(mock_pinot_config).execute_query_with_metadata(
                "SELECT id FROM test_table"
            )

    def test_native_errors_stay_sanitized(
        self, mock_pinot_config, native_query_response
    ):
        native_query_response["exceptions"] = [
            {"errorCode": 700, "message": "sensitive-server-detail"},
            {"errorCode": 710},
            {"errorCode": 700},
            {"errorCode": "711"},
            {"errorCode": True},
            {"errorCode": 2**31},
            {"message": "private-query-text"},
        ]
        with pytest.raises(
            PinotBrokerQueryError, match="Pinot rejected the SQL query"
        ) as error:
            PinotClient(mock_pinot_config).execute_query_with_metadata(
                "SELECT id FROM test_table"
            )
        assert error.value.broker_error_codes == (700, 710)
        assert error.value.needs_multi_stage_engine is False
        assert "sensitive-server-detail" not in str(error.value)

    @pytest.mark.parametrize("status", [403, 500, 503])
    def test_http_failure_keeps_its_status(
        self, mock_pinot_config, mock_native_http, broker_http, status
    ):
        mock_native_http.status = status
        mock_native_http.text = "private-host"

        with pytest.raises(broker_http.HTTPStatusError) as error:
            PinotClient(mock_pinot_config).execute_query_with_metadata(
                "SELECT id FROM test_table"
            )

        assert error.value.response.status_code == status
        assert len(mock_native_http.requests) == 1

    def test_reply_that_is_not_json_is_sanitized(
        self, mock_pinot_config, mock_native_http
    ):
        mock_native_http.text = "<html>private-host</html>"

        with pytest.raises(ValueError, match="malformed query execution") as error:
            PinotClient(mock_pinot_config).execute_query_with_metadata(
                "SELECT id FROM test_table"
            )

        assert "private-host" not in str(error.value)

    @pytest.mark.parametrize(
        "query",
        [
            "SELECT id FROM private_table",
            "SELECT id FROM allowed_table CROSS APPLY private_table",
            "SELECT id FROM other.allowed_table",
            "SELECT LOOKUP('private_table', 'name', 'id', id) FROM allowed_table",
            "SELECT LOOKUP(name, 'name', 'id', id) FROM allowed_table",
            pytest.param(
                "SELECT id FROM allowed_table "
                "WHERE IN_SUBQUERY(id, 'SELECT ID_SET(id) FROM private_table') = 1",
                id="excluded-subquery-table",
            ),
            "DROP TABLE allowed_table",
            "SELECT id FROM allowed_table; SELECT 1",
            "SELECT id FROM allowed_table OPTION(timeoutMs=600000)",
        ],
    )
    def test_evidence_path_preserves_read_and_table_authorization(
        self, mock_pinot_config, mock_native_http, query
    ):
        mock_pinot_config.included_tables = ["allowed_table"]
        with pytest.raises(ValueError):
            PinotClient(mock_pinot_config).execute_query_with_metadata(
                query,
                query_options=ReadQueryOptions(auto_rewrite_aggregation_type=True),
            )
        assert mock_native_http.requests == []

    @pytest.mark.parametrize("included_tables", [None, ["events", "users"]])
    @pytest.mark.parametrize(
        ("query", "multi_stage"),
        [
            ("WITH lookup(a) AS (VALUES (1)) SELECT a FROM lookup", True),
            ("SELECT LOOKUP('users', 'name', 'id', id) FROM events", False),
            pytest.param(
                "SELECT id FROM events "
                "WHERE IN_SUBQUERY(id, 'SELECT ID_SET(id) FROM users') = 1",
                False,
                id="included-subquery-table",
            ),
        ],
    )
    def test_query_with_allowed_tables_is_sent_as_written(
        self,
        mock_pinot_config,
        mock_native_http,
        native_query_response,
        included_tables,
        query,
        multi_stage,
    ):
        mock_pinot_config.included_tables = included_tables
        mock_pinot_config.use_msqe = multi_stage

        PinotClient(mock_pinot_config).execute_query_with_metadata(query, max_rows=7)

        payload = json.loads(mock_native_http.requests[0].content)
        assert payload["sql"] == f"{query} LIMIT 7"

    @pytest.mark.parametrize(
        "query",
        [
            "SELECT id FROM other.events",
            "SELECT LOOKUP(CONCAT('us', 'ers'), 'name', 'id', id) FROM events",
            "SELECT id FROM events WHERE IN_SUBQUERY(id, name) = 1",
        ],
    )
    def test_tables_are_not_checked_without_a_filter(
        self, mock_pinot_config, mock_native_http, native_query_response, query
    ):
        PinotClient(mock_pinot_config).execute_query_with_metadata(query, max_rows=7)

        payload = json.loads(mock_native_http.requests[0].content)
        assert payload["sql"] == f"{query} LIMIT 7"

    def test_request_budget_caps_every_threshold_without_changing_config(
        self, mock_pinot_config, mock_native_http, native_query_response
    ):
        with patch("mcp_pinot.pinot_client.time.monotonic", return_value=10):
            PinotClient(mock_pinot_config).execute_query_with_metadata(
                "SELECT id FROM test_table", timeout_seconds=10
            )
        request = mock_native_http.requests[0]
        assert request.extensions["timeout"] == {
            "connect": 5,
            "read": 5,
            "write": 5,
            "pool": 5,
        }
        # Pinot gets a little less, so that its own report still arrives.
        assert "timeoutMs=4500" in json.loads(request.content)["queryOptions"]
        assert mock_pinot_config.connection_timeout == 60
        assert mock_pinot_config.request_timeout == 60
        assert mock_pinot_config.query_timeout == 60

    def test_expired_budget_does_not_submit(self, mock_pinot_config, mock_native_http):
        with (
            patch("mcp_pinot.pinot_client.time.monotonic", side_effect=[10, 13]),
            pytest.raises(requests.Timeout, match="before submission"),
        ):
            PinotClient(mock_pinot_config).execute_query_with_metadata(
                "SELECT id FROM test_table", timeout_seconds=2
            )
        assert mock_native_http.requests == []

    @pytest.mark.parametrize("setup_elapsed", [4.0, 11.0])
    def test_client_setup_consumes_the_submission_budget(
        self, mock_pinot_config, mock_native_http, native_query_response, setup_elapsed
    ):
        now = [10.0]
        mock_native_http.setup_hook = lambda: now.__setitem__(0, 10.0 + setup_elapsed)
        with patch("mcp_pinot.pinot_client.time.monotonic", side_effect=lambda: now[0]):
            if setup_elapsed > 10:
                with pytest.raises(requests.Timeout, match="before submission"):
                    PinotClient(mock_pinot_config).execute_query_with_metadata(
                        "SELECT id FROM test_table", timeout_seconds=10
                    )
                assert mock_native_http.requests == []
            else:
                PinotClient(mock_pinot_config).execute_query_with_metadata(
                    "SELECT id FROM test_table", timeout_seconds=10
                )
                request = mock_native_http.requests[0]
                assert request.extensions["timeout"] == {
                    "connect": 3,
                    "read": 3,
                    "write": 3,
                    "pool": 3,
                }
                assert "timeoutMs=2700" in json.loads(request.content)["queryOptions"]

    @pytest.mark.parametrize("native_id", ["bad\nid", "x" * 129])
    def test_sdk_ids_still_obey_mcp_presentation_bounds(
        self, mock_pinot_config, native_query_response, native_id
    ):
        native_query_response["requestId"] = native_id
        with pytest.raises(ValueError, match="malformed query execution"):
            PinotClient(mock_pinot_config).execute_query_with_metadata(
                "SELECT id FROM test_table"
            )

    def test_late_response_is_not_promoted(self, mock_pinot_config, mock_native_http):
        with (
            patch(
                "mcp_pinot.pinot_client.time.monotonic", side_effect=[10, 10, 10, 12]
            ),
            pytest.raises(requests.Timeout, match="before response validation"),
        ):
            PinotClient(mock_pinot_config).execute_query_with_metadata(
                "SELECT id FROM test_table", timeout_seconds=1
            )
        assert len(mock_native_http.requests) == 1

    @pytest.mark.parametrize("error_type", ["ReadTimeout", "ConnectError"])
    def test_ambiguous_http_failure_never_retries_or_falls_back(
        self, mock_pinot_config, mock_native_http, broker_http, error_type
    ):
        client = PinotClient(mock_pinot_config)
        error = getattr(broker_http, error_type)("transport failure")
        mock_native_http.error = error
        with (
            patch.object(client, "execute_query_pinotdb") as fallback,
            pytest.raises(type(error)),
        ):
            client.execute_query_with_metadata("SELECT id FROM test_table")
        assert len(mock_native_http.requests) == 1
        fallback.assert_not_called()

    @pytest.mark.parametrize("timeout", [0, -1, float("inf"), float("nan"), True])
    def test_invalid_budget_is_rejected_before_http(
        self, mock_pinot_config, mock_native_http, timeout
    ):
        with pytest.raises(ValueError, match="positive finite"):
            PinotClient(mock_pinot_config).execute_query_with_metadata(
                "SELECT id FROM test_table", timeout_seconds=timeout
            )
        assert mock_native_http.requests == []

    def test_legacy_page_constructor_has_unknown_metadata(self):
        result = QueryResult(
            rows=[], row_count=0, total_rows=0, offset=0, has_more=False
        )
        assert result.metadata.completeness == "unknown"
