import base64
import io
import logging
import os
import sys
import tempfile
import threading
import time
from typing import ClassVar
from unittest.mock import patch

import pytest

from mcp_pinot.config import (
    AUDIT_LOGGER,
    DEFAULT_OAUTH_SCOPES,
    OAuthConfig,
    ServerConfig,
    _load_table_filters,
    _load_token_file,
    _parse_broker_url,
    _parse_oauth_scopes,
    _parse_table_filter_config,
    _read_token_from_file,
    _token_file_rereads,
    load_oauth_config,
    load_pinot_config,
    load_server_config,
    load_static_scopes,
    setup_logging,
)

_OAUTH_SCOPES = [
    "openid",
    "profile",
    "email",
    "pinot:read",
    "pinot:write",
    "pinot:admin",
]


class TestParseBrokerUrl:
    """Test the _parse_broker_url function"""

    def test_parse_full_url(self):
        """Test parsing a full URL with all components"""
        host, port, scheme = _parse_broker_url("https://broker.example.com:8443")
        assert host == "broker.example.com"
        assert port == 8443
        assert scheme == "https"

    def test_parse_url_without_port(self):
        """Test parsing URL without explicit port uses defaults"""
        host, port, scheme = _parse_broker_url("https://broker.example.com")
        assert host == "broker.example.com"
        assert port == 443  # Default for https
        assert scheme == "https"

        host, port, scheme = _parse_broker_url("http://broker.example.com")
        assert host == "broker.example.com"
        assert port == 80  # Default for http
        assert scheme == "http"

    def test_parse_localhost_url(self):
        """Test parsing localhost URLs"""
        host, port, scheme = _parse_broker_url("http://localhost:8099")
        assert host == "localhost"
        assert port == 8099
        assert scheme == "http"

    def test_parse_invalid_url(self):
        """Test parsing invalid URL falls back to defaults"""
        host, port, scheme = _parse_broker_url("invalid-url")
        assert host == "localhost"
        assert port == 80
        assert scheme == "http"

    def test_parse_url_with_path(self):
        """Test parsing URL with path ignores the path"""
        host, port, scheme = _parse_broker_url(
            "https://broker.example.com:8443/some/path"
        )
        assert host == "broker.example.com"
        assert port == 8443
        assert scheme == "https"

    def test_parse_url_does_not_log_the_password(self, caplog):
        """Test that the warning about a URL shows only its address"""
        with caplog.at_level("WARNING", logger="mcp-pinot"):
            _parse_broker_url("http://admin:s3/cr3t@broker.example.com:80x")
        assert "'http://broker.example.com:80x'" in caplog.text
        assert "admin" not in caplog.text
        assert "s3" not in caplog.text
        assert "cr3t" not in caplog.text


class TestLoadPinotConfig:
    """Test the load_pinot_config function"""

    def test_individual_configs_only(self):
        """Test loading config with only individual broker configs"""
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
            "PINOT_BROKER_HOST": "broker.example.com",
            "PINOT_BROKER_PORT": "8099",
            "PINOT_BROKER_SCHEME": "http",
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()
                assert config.broker_host == "broker.example.com"
                assert config.broker_port == 8099
                assert config.broker_scheme == "http"

    def test_broker_url_only(self):
        """Test loading config with only PINOT_BROKER_URL"""
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
            "PINOT_BROKER_URL": "https://broker.example.com:8443",
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()
                assert config.broker_host == "broker.example.com"
                assert config.broker_port == 8443
                assert config.broker_scheme == "https"

    def test_broker_url_with_individual_overrides(self):
        """Test that individual configs override URL values"""
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
            "PINOT_BROKER_URL": "https://broker.example.com:8443",
            "PINOT_BROKER_HOST": "override.example.com",
            "PINOT_BROKER_PORT": "9000",
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()
                assert config.broker_host == "override.example.com"
                assert config.broker_port == 9000
                assert config.broker_scheme == "https"  # From URL, not overridden

    def test_broker_url_with_scheme_override(self):
        """Test that PINOT_BROKER_SCHEME overrides URL scheme"""
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
            "PINOT_BROKER_URL": "https://broker.example.com:8443",
            "PINOT_BROKER_SCHEME": "http",
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()
                assert config.broker_host == "broker.example.com"
                assert config.broker_port == 8443
                assert config.broker_scheme == "http"  # Overridden

    def test_no_broker_config(self):
        """Test default values when no broker config is provided"""
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()
                assert config.controller_url == "http://controller:9000"
                assert config.broker_host == "localhost"
                assert config.broker_port == 8000
                assert config.broker_scheme == "http"

    def test_quickstart_defaults(self):
        """Test that quickstart defaults are used when no config is provided"""
        env_vars = {}  # No config at all

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()
                assert config.controller_url == "http://localhost:9000"
                assert config.broker_host == "localhost"
                assert config.broker_port == 8000
                assert config.broker_scheme == "http"

    def test_controller_login_keeps_requests_encoding(self):
        from requests import Request

        url = "http://demo:caf%C3%A9@localhost:9000"
        with patch("mcp_pinot.config.load_dotenv"):
            with patch.dict(os.environ, {"PINOT_CONTROLLER_URL": url}, clear=True):
                config = load_pinot_config()
        expected = Request("GET", url).prepare().headers["Authorization"]
        assert config.controller_token == expected

    @pytest.mark.parametrize(
        ("url", "address", "login"),
        [
            ("http://admin:s3cr3t@host:9000", "http://host:9000", "admin:s3cr3t"),
            ("https://admin:p%40ss@host/pinot", "https://host/pinot", "admin:p@ss"),
            ("http://:token@host", "http://host", ":token"),
            ("http://admin:@host/of/me@x", "http://host/of/me@x", "admin:"),
            ("http://admin:s3cr3t@[::1]:9000", "http://[::1]:9000", "admin:s3cr3t"),
            # These should be written with codes such as %40, but aren't always.
            ("http://admin:p@ss@host:9000", "http://host:9000", "admin:p@ss"),
            ("http://admin:s/3#cr?@host:9000", "http://host:9000", "admin:s/3#cr?"),
            ("admin:s3cr3t@host:9000", "host:9000", "admin:s3cr3t"),
            # Without a password there is nothing to log in with.
            ("http://admin@host:9000", "http://host:9000", None),
            ("http://:@host:9000", "http://host:9000", None),
            # Every request adds a slash of its own, and Pinot doesn't take two.
            ("http://admin:s3cr3t@host:9000/", "http://host:9000", "admin:s3cr3t"),
            ("http://host/pinot//", "http://host/pinot", None),
        ],
    )
    def test_login_in_controller_url_becomes_a_header(self, url, address, login):
        """Test that the URL, which messages show, has no user and no password"""
        env_vars = {"PINOT_CONTROLLER_URL": url, "PINOT_CONTROLLER_TOKEN": "Bearer x"}
        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()
        assert config.controller_url == address
        kind, _, content = (config.controller_token or "").partition(" ")
        if login is None:
            assert (kind, content) == ("Bearer", "x")
        else:
            assert (kind, base64.b64decode(content).decode()) == ("Basic", login)

    @pytest.mark.parametrize(
        "url",
        [
            "http://host/of/me@host",
            "http://host/of:8/me@host",
            "http://host:9000/of/me@host",
            "http://host:9000?of=a:b@host",
            "http://host?of=a:b@host",
            "http://[::1]/of/me@host",
            "http://[::1]:9000/of/me@host",
            "host:9000/of/me@host",
        ],
    )
    def test_controller_url_without_a_login_stays_as_it_is(self, url):
        """Test that an @ behind the address isn't taken for the end of a login"""
        env_vars = {"PINOT_CONTROLLER_URL": url, "PINOT_CONTROLLER_TOKEN": "Bearer x"}
        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()
        assert config.controller_url == url
        assert config.controller_token == "Bearer x"

    def test_broker_url_default_ports(self):
        """Test that URL parsing uses correct default ports"""
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
            "PINOT_BROKER_URL": "http://broker.example.com",  # No port specified
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()
                assert config.broker_host == "broker.example.com"
                assert config.broker_port == 80  # Default for http
                assert config.broker_scheme == "http"

        # Test HTTPS default
        env_vars["PINOT_BROKER_URL"] = "https://broker.example.com"
        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()
                assert config.broker_port == 443  # Default for https

    def test_all_config_fields_present(self):
        """Test that all expected config fields are present"""
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
            "PINOT_BROKER_URL": "https://broker.example.com:8443",
            "PINOT_USERNAME": "testuser",
            "PINOT_PASSWORD": "testpass",
            "PINOT_TOKEN": "testtoken",
            "PINOT_DATABASE": "testdb",
            "PINOT_USE_MSQE": "true",
            "PINOT_REQUEST_TIMEOUT": "30",
            "PINOT_CONNECTION_TIMEOUT": "20",
            "PINOT_QUERY_TIMEOUT": "40",
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()
                assert config.controller_url == "http://controller:9000"
                assert config.broker_host == "broker.example.com"
                assert config.broker_port == 8443
                assert config.broker_scheme == "https"
                assert config.username == "testuser"
                assert config.password == "testpass"
                assert config.token == "testtoken"
                assert config.database == "testdb"
                assert config.use_msqe is True
                assert config.request_timeout == 30
                assert config.connection_timeout == 20
                assert config.query_timeout == 40


class TestServerConfig:
    """Test the ServerConfig class and load_server_config function"""

    def test_server_config_defaults(self):
        """Test ServerConfig default values"""
        config = ServerConfig()
        assert config.transport == "stdio"
        assert config.host == "127.0.0.1"
        assert config.port == 8080
        assert config.ssl_keyfile is None
        assert config.ssl_certfile is None
        assert config.oauth_enabled is False

    def test_server_config_custom_values(self):
        """Test ServerConfig with custom values"""
        config = ServerConfig(
            transport="http",
            host="127.0.0.1",
            port=9090,
            ssl_keyfile="/path/to/key.pem",
            ssl_certfile="/path/to/cert.pem",
            oauth_enabled=True,
        )
        assert config.transport == "http"
        assert config.host == "127.0.0.1"
        assert config.port == 9090
        assert config.ssl_keyfile == "/path/to/key.pem"
        assert config.ssl_certfile == "/path/to/cert.pem"
        assert config.oauth_enabled is True


class TestLoadServerConfig:
    """Test the load_server_config function"""

    def test_load_server_config_defaults(self):
        """Test loading server config with default values"""
        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, {}, clear=True):
                config = load_server_config()
                assert config.transport == "stdio"
                assert config.host == "127.0.0.1"
                assert config.port == 8080
                assert config.ssl_keyfile is None
                assert config.ssl_certfile is None
                assert config.oauth_enabled is False

    def test_load_server_config_from_env(self):
        """Test loading server config from environment variables"""
        env_vars = {
            "MCP_TRANSPORT": "http",
            "MCP_HOST": "192.168.1.100",
            "MCP_PORT": "9999",
            "MCP_SSL_KEYFILE": "/etc/ssl/private/server.key",
            "MCP_SSL_CERTFILE": "/etc/ssl/certs/server.crt",
            "OAUTH_ENABLED": "true",
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_server_config()
                assert config.transport == "http"
                assert config.host == "192.168.1.100"
                assert config.port == 9999
                assert config.ssl_keyfile == "/etc/ssl/private/server.key"
                assert config.ssl_certfile == "/etc/ssl/certs/server.crt"
                assert config.oauth_enabled is True

    def test_load_server_config_transport_case_insensitive(self):
        """Test that transport value is converted to lowercase"""
        env_vars = {"MCP_TRANSPORT": "HTTP"}

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_server_config()
                assert config.transport == "http"

    def test_load_server_config_partial_env(self):
        """Test loading server config with only some env vars set"""
        env_vars = {"MCP_TRANSPORT": "http", "MCP_PORT": "3000"}

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_server_config()
                assert config.transport == "http"
                assert config.host == "127.0.0.1"  # default
                assert config.port == 3000
                assert config.ssl_keyfile is None  # default
                assert config.ssl_certfile is None  # default
                assert config.oauth_enabled is False  # default

    def test_load_server_config_invalid_port(self):
        """Test that invalid port values raise ValueError"""
        env_vars = {"MCP_PORT": "not_a_number"}

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                with pytest.raises(ValueError):
                    load_server_config()

    def test_load_server_config_oauth_enabled(self):
        """Test loading server config with OAuth enabled"""
        env_vars = {"OAUTH_ENABLED": "true"}

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_server_config()
                assert config.oauth_enabled is True

    def test_load_server_config_all_transport_types(self):
        """Test all valid transport types"""
        for transport in ["stdio", "http", "streamable-http"]:
            env_vars = {"MCP_TRANSPORT": transport}

            with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
                with patch.dict(os.environ, env_vars, clear=True):
                    config = load_server_config()
                    assert config.transport == transport


class TestOAuthConfig:
    """Test the OAuthConfig class and load_oauth_config function"""

    def test_oauth_config_defaults(self):
        """Test OAuthConfig default values"""
        config = OAuthConfig(
            client_id="test_client",
            client_secret="test_secret",
            base_url="http://localhost:8000",
            upstream_authorization_endpoint="http://auth.example.com/authorize",
            upstream_token_endpoint="http://auth.example.com/token",
            jwks_uri="http://auth.example.com/.well-known/jwks.json",
            issuer="http://auth.example.com",
            audience="http://localhost:8000/mcp",
        )
        assert config.client_id == "test_client"
        assert config.client_secret == "test_secret"
        assert config.base_url == "http://localhost:8000"
        assert (
            config.upstream_authorization_endpoint
            == "http://auth.example.com/authorize"
        )
        assert config.upstream_token_endpoint == "http://auth.example.com/token"
        assert config.jwks_uri == "http://auth.example.com/.well-known/jwks.json"
        assert config.issuer == "http://auth.example.com"
        assert config.audience == "http://localhost:8000/mcp"
        assert config.extra_authorize_params is None

    def test_oauth_config_with_audience(self):
        """Test OAuthConfig with audience"""
        config = OAuthConfig(
            client_id="test_client",
            client_secret="test_secret",
            base_url="http://localhost:8000",
            upstream_authorization_endpoint="http://auth.example.com/authorize",
            upstream_token_endpoint="http://auth.example.com/token",
            jwks_uri="http://auth.example.com/.well-known/jwks.json",
            issuer="http://auth.example.com",
            audience="test_audience",
        )
        assert config.audience == "test_audience"

    def test_oauth_config_with_extra_params(self):
        """Test OAuthConfig with extra authorization parameters"""
        extra_params = {"scope": "read write", "response_type": "code"}
        config = OAuthConfig(
            client_id="test_client",
            client_secret="test_secret",
            base_url="http://localhost:8000",
            upstream_authorization_endpoint="http://auth.example.com/authorize",
            upstream_token_endpoint="http://auth.example.com/token",
            jwks_uri="http://auth.example.com/.well-known/jwks.json",
            issuer="http://auth.example.com",
            extra_authorize_params=extra_params,
            audience="http://localhost:8000/mcp",
        )
        assert config.extra_authorize_params == extra_params


class TestLoadOAuthConfig:
    """Test the load_oauth_config function"""

    def test_load_oauth_config_defaults(self):
        """Test loading OAuth config with default values"""
        env_vars = {
            "OAUTH_CLIENT_ID": "test_client",
            "OAUTH_CLIENT_SECRET": "test_secret",
            "OAUTH_BASE_URL": "http://localhost:8000",
            "OAUTH_AUTHORIZATION_ENDPOINT": "https://auth.example.com/authorize",
            "OAUTH_TOKEN_ENDPOINT": "https://auth.example.com/token",
            "OAUTH_JWKS_URI": "https://auth.example.com/.well-known/jwks.json",
            "OAUTH_ISSUER": "https://auth.example.com",
            "OAUTH_AUDIENCE": "http://localhost:8000/mcp",
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_oauth_config()
                assert config.client_id == "test_client"
                assert config.client_secret == "test_secret"
                assert config.base_url == "http://localhost:8000"
                assert (
                    config.upstream_authorization_endpoint
                    == "https://auth.example.com/authorize"
                )
                assert (
                    config.upstream_token_endpoint == "https://auth.example.com/token"
                )
                assert (
                    config.jwks_uri == "https://auth.example.com/.well-known/jwks.json"
                )
                assert config.issuer == "https://auth.example.com"
                assert config.audience == "http://localhost:8000/mcp"
                assert config.extra_authorize_params is None

    def test_load_oauth_config_with_audience(self):
        """Test loading OAuth config with audience"""
        env_vars = {
            "OAUTH_CLIENT_ID": "test_client",
            "OAUTH_CLIENT_SECRET": "test_secret",
            "OAUTH_BASE_URL": "http://localhost:8000",
            "OAUTH_AUTHORIZATION_ENDPOINT": "https://auth.example.com/authorize",
            "OAUTH_TOKEN_ENDPOINT": "https://auth.example.com/token",
            "OAUTH_JWKS_URI": "https://auth.example.com/.well-known/jwks.json",
            "OAUTH_ISSUER": "https://auth.example.com",
            "OAUTH_AUDIENCE": "http://localhost:8000/mcp",
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_oauth_config()
                assert config.audience == "http://localhost:8000/mcp"

    def test_load_oauth_config_with_extra_params(self):
        """Test loading OAuth config with extra authorization parameters"""
        env_vars = {
            "OAUTH_CLIENT_ID": "test_client",
            "OAUTH_CLIENT_SECRET": "test_secret",
            "OAUTH_BASE_URL": "http://localhost:8000",
            "OAUTH_AUTHORIZATION_ENDPOINT": "https://auth.example.com/authorize",
            "OAUTH_TOKEN_ENDPOINT": "https://auth.example.com/token",
            "OAUTH_JWKS_URI": "https://auth.example.com/.well-known/jwks.json",
            "OAUTH_ISSUER": "https://auth.example.com",
            "OAUTH_AUDIENCE": "http://localhost:8000/mcp",
            "OAUTH_EXTRA_AUTH_PARAMS": (
                '{"scope": "read write", "response_type": "code"}'
            ),
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_oauth_config()
                assert config.extra_authorize_params == {
                    "scope": "read write",
                    "response_type": "code",
                }

    def test_load_oauth_config_invalid_extra_params(self):
        """Test loading OAuth config with invalid extra authorization parameters"""
        env_vars = {
            "OAUTH_CLIENT_ID": "test_client",
            "OAUTH_CLIENT_SECRET": "test_secret",
            "OAUTH_BASE_URL": "http://localhost:8000",
            "OAUTH_AUTHORIZATION_ENDPOINT": "https://auth.example.com/authorize",
            "OAUTH_TOKEN_ENDPOINT": "https://auth.example.com/token",
            "OAUTH_JWKS_URI": "https://auth.example.com/.well-known/jwks.json",
            "OAUTH_ISSUER": "https://auth.example.com",
            "OAUTH_AUDIENCE": "http://localhost:8000/mcp",
            "OAUTH_EXTRA_AUTH_PARAMS": "invalid_json",
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_oauth_config()
                assert config.extra_authorize_params is None

    def test_load_oauth_config_extra_params_not_dict(self):
        """Test loading OAuth config with extra params that are not a dict"""
        env_vars = {
            "OAUTH_CLIENT_ID": "test_client",
            "OAUTH_CLIENT_SECRET": "test_secret",
            "OAUTH_BASE_URL": "http://localhost:8000",
            "OAUTH_AUTHORIZATION_ENDPOINT": "https://auth.example.com/authorize",
            "OAUTH_TOKEN_ENDPOINT": "https://auth.example.com/token",
            "OAUTH_JWKS_URI": "https://auth.example.com/.well-known/jwks.json",
            "OAUTH_ISSUER": "https://auth.example.com",
            "OAUTH_AUDIENCE": "http://localhost:8000/mcp",
            "OAUTH_EXTRA_AUTH_PARAMS": '"not_a_dict"',
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_oauth_config()
                assert config.extra_authorize_params is None


class TestParseOAuthScopes:
    """Test the _parse_oauth_scopes helper"""

    def test_unset_returns_default(self):
        assert _parse_oauth_scopes(None) == DEFAULT_OAUTH_SCOPES

    def test_blank_returns_default(self):
        assert _parse_oauth_scopes("   ") == DEFAULT_OAUTH_SCOPES

    def test_space_separated(self):
        assert _parse_oauth_scopes("openid email") == ["openid", "email"]

    def test_comma_separated(self):
        assert _parse_oauth_scopes("openid, profile, email") == [
            "openid",
            "profile",
            "email",
        ]

    def test_mixed_separators_and_extra_whitespace(self):
        assert _parse_oauth_scopes(" openid , profile  email ") == [
            "openid",
            "profile",
            "email",
        ]

    def test_returns_a_copy_not_the_default_list(self):
        # Mutating the result must not corrupt the module-level default.
        result = _parse_oauth_scopes(None)
        result.append("offline_access")
        assert DEFAULT_OAUTH_SCOPES == _OAUTH_SCOPES


class TestLoadOAuthConfigScopes:
    """Test OAUTH_SCOPES handling in load_oauth_config"""

    _base_env: ClassVar[dict[str, str]] = {
        "OAUTH_CLIENT_ID": "test_client",
        "OAUTH_CLIENT_SECRET": "test_secret",
        "OAUTH_BASE_URL": "http://localhost:8000",
        "OAUTH_AUTHORIZATION_ENDPOINT": "https://auth.example.com/authorize",
        "OAUTH_TOKEN_ENDPOINT": "https://auth.example.com/token",
        "OAUTH_JWKS_URI": "https://auth.example.com/.well-known/jwks.json",
        "OAUTH_ISSUER": "https://auth.example.com",
        "OAUTH_AUDIENCE": "http://localhost:8000/mcp",
    }

    def test_default_scopes_when_unset(self):
        """Default scopes keep scopes_supported non-empty (fastmcp#1716)."""
        with patch("mcp_pinot.config.load_dotenv"):
            with patch.dict(os.environ, dict(self._base_env), clear=True):
                config = load_oauth_config()
                assert config.scopes == _OAUTH_SCOPES

    def test_custom_scopes_from_env(self):
        env_vars = {**self._base_env, "OAUTH_SCOPES": "openid pinot:read"}
        with patch("mcp_pinot.config.load_dotenv"):
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_oauth_config()
                assert config.scopes == ["openid", "pinot:read"]

    def test_required_scopes_default_none(self):
        """required_scopes is unset by default (advertised != enforced)."""
        with patch("mcp_pinot.config.load_dotenv"):
            with patch.dict(os.environ, dict(self._base_env), clear=True):
                config = load_oauth_config()
                assert config.required_scopes is None

    def test_required_scopes_from_env(self):
        env_vars = {
            **self._base_env,
            "OAUTH_REQUIRED_SCOPES": "pinot:read, pinot:admin",
        }
        with patch("mcp_pinot.config.load_dotenv"):
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_oauth_config()
                assert config.required_scopes == ["pinot:read", "pinot:admin"]


class TestReadTokenFromFile:
    """Test the _read_token_from_file function"""

    def test_read_token_from_valid_file(self):
        """Test reading token from a valid file"""
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            f.write("test_token_123")
            temp_file = f.name

        try:
            token = _read_token_from_file(temp_file)
            assert token == "Bearer test_token_123"
        finally:
            os.unlink(temp_file)

    def test_read_token_from_file_with_whitespace(self):
        """Test reading token from file with leading/trailing whitespace"""
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            f.write("  \n  test_token_123  \n  ")
            temp_file = f.name

        try:
            token = _read_token_from_file(temp_file)
            assert token == "Bearer test_token_123"
        finally:
            os.unlink(temp_file)

    def test_read_token_from_nonexistent_file(self):
        """Test reading token from non-existent file"""
        token = _read_token_from_file("/nonexistent/file/path")
        assert token is None

    def test_read_token_from_directory(self):
        """Test reading token from directory (should fail)"""
        with tempfile.TemporaryDirectory() as temp_dir:
            token = _read_token_from_file(temp_dir)
            assert token is None

    def test_read_token_from_empty_file(self):
        """Test reading token from empty file"""
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            f.write("")
            temp_file = f.name

        try:
            token = _read_token_from_file(temp_file)
            assert token is None
        finally:
            os.unlink(temp_file)

    def test_read_token_from_file_with_only_whitespace(self):
        """Test reading token from file with only whitespace"""
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            f.write("   \n\t  \n  ")
            temp_file = f.name

        try:
            token = _read_token_from_file(temp_file)
            assert token is None
        finally:
            os.unlink(temp_file)

    @pytest.mark.skipif(
        sys.platform == "win32",
        reason="chmod 0o000 does not deny read access on Windows",
    )
    def test_read_token_from_file_permission_denied(self):
        """Test reading token from file with no read permission"""
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            f.write("test_token")
            temp_file = f.name

        try:
            # Remove read permission
            os.chmod(temp_file, 0o000)
            token = _read_token_from_file(temp_file)
            assert token is None
        finally:
            # Restore permissions for cleanup
            os.chmod(temp_file, 0o644)
            os.unlink(temp_file)

    def test_read_token_from_file_rejects_non_printable_ascii(self, tmp_path):
        """Token files holding anything but printable ASCII are rejected"""
        token_file = tmp_path / "token"
        for content in ("old.jwt\nnew.jwt", "a\rb", "a\x00b", "a\tb", "tok\u00e9n"):
            token_file.write_text(content, encoding="utf-8")
            assert _read_token_from_file(str(token_file)) is None

    def test_read_token_from_file_logs_reason_without_file_content(self, tmp_path):
        """A rejected file is logged by reason, never with bytes from the file"""
        token_file = tmp_path / "token"
        token_file.write_bytes(b"secret\xe9token")
        with patch("mcp_pinot.config.logger") as mock_logger:
            assert _read_token_from_file(str(token_file)) is None
        mock_logger.log.assert_called_once_with(
            logging.ERROR, f"Token file is not UTF-8: {token_file}"
        )


class TestLoadPinotConfigTokenFilename:
    """Test token filename functionality in load_pinot_config"""

    def test_token_filename_only(self):
        """Test loading config with only token filename"""
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            f.write("test_token_from_file")
            temp_file = f.name

        try:
            env_vars = {
                "PINOT_CONTROLLER_URL": "http://controller:9000",
                "PINOT_TOKEN_FILENAME": temp_file,
            }

            with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
                with patch.dict(os.environ, env_vars, clear=True):
                    config = load_pinot_config()
                    assert config.token == "Bearer test_token_from_file"
        finally:
            os.unlink(temp_file)

    def test_token_filename_with_direct_token(self):
        """Test that direct token takes precedence over token filename"""
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            f.write("token_from_file")
            temp_file = f.name

        try:
            env_vars = {
                "PINOT_CONTROLLER_URL": "http://controller:9000",
                "PINOT_TOKEN": "direct_token",
                "PINOT_TOKEN_FILENAME": temp_file,
            }

            with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
                with patch.dict(os.environ, env_vars, clear=True):
                    config = load_pinot_config()
                    assert config.token == "direct_token"

            # The file is not re-read, even after it changes
            with open(temp_file, "w", encoding="utf-8") as f:
                f.write("rotated")
            assert config.token_filename is None
            assert config.current_token() == "direct_token"
        finally:
            os.unlink(temp_file)

    def test_token_filename_nonexistent_file(self):
        """Test loading config with non-existent token file"""
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
            "PINOT_TOKEN_FILENAME": "/nonexistent/file/path",
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()
                assert config.token is None

    def test_token_filename_empty_file(self):
        """Test loading config with empty token file"""
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            f.write("")
            temp_file = f.name

        try:
            env_vars = {
                "PINOT_CONTROLLER_URL": "http://controller:9000",
                "PINOT_TOKEN_FILENAME": temp_file,
            }

            with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
                with patch.dict(os.environ, env_vars, clear=True):
                    config = load_pinot_config()
                    assert config.token is None
        finally:
            os.unlink(temp_file)

    def test_token_filename_with_username_password(self):
        """Test that token filename works alongside username/password"""
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            f.write("token_from_file")
            temp_file = f.name

        try:
            env_vars = {
                "PINOT_CONTROLLER_URL": "http://controller:9000",
                "PINOT_USERNAME": "testuser",
                "PINOT_PASSWORD": "testpass",
                "PINOT_TOKEN_FILENAME": temp_file,
            }

            with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
                with patch.dict(os.environ, env_vars, clear=True):
                    config = load_pinot_config()
                    assert config.token == "Bearer token_from_file"
                    assert config.username == "testuser"
                    assert config.password == "testpass"
        finally:
            os.unlink(temp_file)

    def test_no_token_config(self):
        """Test loading config with no token configuration"""
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()
                assert config.token is None

    def test_token_filename_with_bearer_prefix(self):
        """Test that Bearer prefix is not added if already present"""
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as f:
            f.write("Bearer existing_token")
            temp_file = f.name

        try:
            env_vars = {
                "PINOT_CONTROLLER_URL": "http://controller:9000",
                "PINOT_TOKEN_FILENAME": temp_file,
            }

            with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
                with patch.dict(os.environ, env_vars, clear=True):
                    config = load_pinot_config()
                    assert config.token == "Bearer existing_token"
        finally:
            os.unlink(temp_file)

    def test_token_filename_field_present(self):
        """Test that token_filename environment variable is processed correctly"""
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
            "PINOT_TOKEN_FILENAME": "/some/file/path",
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()
                # Token should be None since the file doesn't exist
                assert config.token is None
                assert config.token_filename is None

    def test_token_filename_picks_up_rotated_token(self, tmp_path):
        """A rotated token file is re-read instead of serving the startup token"""
        token_file = tmp_path / "token"
        token_file.write_text("first")
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
            "PINOT_TOKEN_FILENAME": str(token_file),
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()

        assert config.current_token() == "Bearer first"
        token_file.write_text("second")
        assert config.current_token() == "Bearer second"
        token_file.unlink()
        assert config.current_token() == "Bearer second"

    def test_token_file_failures_are_logged_once_and_keep_the_last_token(
        self, tmp_path
    ):
        """Each failure reason is logged once per outage, never with the token"""
        token_file = tmp_path / "token"
        token_file.write_text("good")
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
            "PINOT_TOKEN_FILENAME": str(token_file),
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()

        with patch("mcp_pinot.config.logger") as mock_logger:
            token_file.unlink()
            for _ in range(3):
                assert config.current_token() == "Bearer good"
            token_file.write_text("old.jwt\nnew.jwt")
            for _ in range(3):
                assert config.current_token() == "Bearer good"
            token_file.write_text("")
            assert config.current_token() == "Bearer good"
            token_file.unlink()  # A reason already logged in this outage
            assert config.current_token() == "Bearer good"
            token_file.write_text("next")
            for _ in range(3):
                assert config.current_token() == "Bearer next"
            token_file.unlink()
            assert config.current_token() == "Bearer next"

        assert [c.args for c in mock_logger.log.call_args_list] == [
            (logging.ERROR, f"Token file not found: {token_file}"),
            (
                logging.ERROR,
                f"Token file holds characters other than printable ASCII: {token_file}",
            ),
            (logging.WARNING, f"Token file is empty: {token_file}"),
            (logging.ERROR, f"Token file not found: {token_file}"),
        ]
        assert mock_logger.warning.call_count == 2  # Keeping the current token
        assert mock_logger.info.call_count == 1  # Readable again
        logged = str(mock_logger.mock_calls)
        assert "old.jwt" not in logged and "new.jwt" not in logged

    def test_token_file_rereads_run_one_at_a_time_without_waiting(self, tmp_path):
        """A call made during a re-read returns the current token at once"""
        token_file = tmp_path / "token"
        token_file.write_text("first")
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
            "PINOT_TOKEN_FILENAME": str(token_file),
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()

        reads: list[str] = []
        paused, resume = threading.Event(), threading.Event()

        def slow_load(path: str):
            reads.append(path)
            result = _load_token_file(path)
            if len(reads) == 1:
                paused.set()
                resume.wait(5)
            return result

        token_file.write_text("old")
        with patch("mcp_pinot.config._load_token_file", side_effect=slow_load):
            reader = threading.Thread(target=config.current_token)
            reader.start()
            try:
                assert paused.wait(5)
                token_file.write_text("new")
                started = time.monotonic()
                assert config.current_token() == "Bearer first"
                assert time.monotonic() - started < 1
            finally:
                resume.set()
                reader.join(5)
        assert reads == [str(token_file)]  # The second call did not read
        assert config.token == "Bearer old"  # Result of the re-read that ran
        assert config.current_token() == "Bearer new"

    def test_stalled_token_file_reread_is_reported_once_per_stall(self, tmp_path):
        """A re-read past the threshold is reported once, then when it ends"""
        token_file = tmp_path / "token"
        token_file.write_text("first")
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
            "PINOT_TOKEN_FILENAME": str(token_file),
        }

        with patch("mcp_pinot.config.load_dotenv"):  # Disable .env loading
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()

        def calls_during_reread(count: int) -> list[str | None]:
            """Call current_token() from another thread while a re-read runs"""
            results: list[str | None] = []
            caller = threading.Thread(
                target=lambda: results.extend(
                    config.current_token() for _ in range(count)
                )
            )
            assert _token_file_rereads.try_start(str(token_file))
            try:
                caller.start()
                caller.join(timeout=5)
                return list(results)  # Snapshot before the re-read ends
            finally:
                _token_file_rereads.finish()

        with patch("mcp_pinot.config.logger") as mock_logger:
            assert calls_during_reread(2) == ["Bearer first"] * 2  # Under 30s
            assert mock_logger.warning.call_count == 0
            assert mock_logger.info.call_count == 0
            with patch.object(_token_file_rereads, "stall_seconds", 0.0):
                assert calls_during_reread(2) == ["Bearer first"] * 2
                assert calls_during_reread(2) == ["Bearer first"] * 2

        stalled = (
            f"Re-reading token file {token_file} has not finished after 0s; "
            "keeping the current token"
        )
        finished = f"Stalled re-read of token file {token_file} has finished"
        assert [c.args for c in mock_logger.warning.call_args_list] == [
            (stalled,),
            (stalled,),
        ]
        assert [c.args for c in mock_logger.info.call_args_list] == [
            (finished,),
            (finished,),
        ]


class TestParseTableFilterConfig:
    """Test the _parse_table_filter_config function"""

    def test_valid_yaml_with_tables(self):
        """Test parsing valid YAML with table list"""
        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".yaml") as f:
            f.write("included_tables:\n  - table1\n  - table2\n  - table3")
            temp_file = f.name

        try:
            config = _parse_table_filter_config(temp_file)
            assert config is not None
            assert "included_tables" in config
            assert config["included_tables"] == ["table1", "table2", "table3"]
        finally:
            os.unlink(temp_file)


class TestLoadTableFilters:
    """Test the _load_table_filters function"""

    def test_none_path_returns_none(self):
        """Test that None path returns None"""
        result = _load_table_filters(None)
        assert result is None

    def test_empty_table_list_fails_closed(self):
        """An accidental empty allow-list cannot silently expose every table."""
        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".yaml") as f:
            f.write("included_tables: []")
            temp_file = f.name

        try:
            with pytest.raises(ValueError, match="allow_all: true"):
                _load_table_filters(temp_file)
        finally:
            os.unlink(temp_file)

    def test_explicit_allow_all_returns_none(self):
        """Operators can deliberately opt into unrestricted table discovery."""
        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".yaml") as f:
            f.write("allow_all: true\nincluded_tables: []")
            temp_file = f.name

        try:
            assert _load_table_filters(temp_file) is None
        finally:
            os.unlink(temp_file)

    def test_included_tables_take_precedence_over_allow_all_with_warning(self, caplog):
        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".yaml") as f:
            f.write("allow_all: true\nincluded_tables:\n  - prod_*\n")
            temp_file = f.name

        try:
            with caplog.at_level("WARNING", logger="mcp-pinot"):
                assert _load_table_filters(temp_file) == ["prod_*"]
            assert "takes precedence" in caplog.text
        finally:
            os.unlink(temp_file)

    def test_valid_table_list_returns_list(self):
        """Test that valid table list is returned"""
        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".yaml") as f:
            f.write("included_tables:\n  - table1\n  - table2\n  - table3")
            temp_file = f.name

        try:
            result = _load_table_filters(temp_file)
            assert result == ["table1", "table2", "table3"]
        finally:
            os.unlink(temp_file)

    def test_nonexistent_file_raises_exception(self):
        """Test that nonexistent filter file raises FileNotFoundError"""
        nonexistent_path = "/path/to/nonexistent/filter.yaml"
        with pytest.raises(
            FileNotFoundError, match=r"Table filter file not found.*filter.yaml"
        ):
            _load_table_filters(nonexistent_path)


class TestApplicationLoggingAndStaticScopes:
    def test_setup_logging_configures_application_logger(self):
        import logging

        with patch.dict(os.environ, {"MCP_LOG_LEVEL": "DEBUG"}, clear=False):
            setup_logging()
        app_logger = logging.getLogger("mcp-pinot")
        assert app_logger.level == logging.DEBUG
        assert any(
            getattr(handler, "_mcp_pinot_handler", False)
            for handler in app_logger.handlers
        )

    @pytest.mark.parametrize("level", ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"])
    def test_audit_records_are_kept_once_at_every_level(self, level, monkeypatch):
        app = logging.getLogger("mcp-pinot")
        audit = logging.getLogger(AUDIT_LOGGER)
        host_out, app_out = io.StringIO(), io.StringIO()
        host = logging.StreamHandler(host_out)
        host.setLevel(logging.ERROR)
        monkeypatch.setattr(app, "handlers", [host])
        monkeypatch.setattr(app, "propagate", app.propagate)
        monkeypatch.setattr(sys, "stderr", app_out)
        monkeypatch.setenv("MCP_LOG_LEVEL", level)
        before = app.level, audit.level
        try:
            setup_logging()
            setup_logging()  # Adds no second handler
            audit.info("audit-info")
            audit.warning("audit-full")
            other = logging.getLogger("mcp-pinot.other")
            for number in (10, 20, 30, 40, 50):
                app.log(number, "app-%d", number)
                # A child with its own level doesn't get around the chosen one.
                with patch.object(other, "level", logging.DEBUG):
                    other.log(number, "other-%d", number)
        finally:
            app.setLevel(before[0])
            audit.setLevel(before[1])

        lines = app_out.getvalue().splitlines()
        shown = [n for n in (10, 20, 30, 40, 50) if n >= getattr(logging, level)]
        assert [line.split()[-1] for line in lines] == [
            "audit-info",
            "audit-full",
            *(f"{name}-{n}" for n in shown for name in ("app", "other")),
        ]
        assert lines[0].endswith(" mcp-pinot.audit INFO audit-info")
        # The host's handler keeps its own level, for audit records too.
        assert host.level == logging.ERROR
        assert "audit" not in host_out.getvalue()
        assert "app-50" in host_out.getvalue()

    def test_setup_logging_rejects_invalid_level(self):
        with patch.dict(os.environ, {"MCP_LOG_LEVEL": "VERBOSE"}, clear=False):
            with pytest.raises(ValueError, match="MCP_LOG_LEVEL"):
                setup_logging()

    def test_static_scopes_default_and_read_only(self):
        with patch.dict(os.environ, {}, clear=True):
            assert load_static_scopes() == [
                "pinot:read",
                "pinot:write",
                "pinot:admin",
            ]
        with patch.dict(os.environ, {"MCP_STATIC_SCOPES": "pinot:read"}, clear=True):
            assert load_static_scopes() == ["pinot:read"]

    def test_static_scopes_reject_unknown_values(self):
        with patch.dict(
            os.environ, {"MCP_STATIC_SCOPES": "pinot:read root"}, clear=True
        ):
            with pytest.raises(ValueError, match="unsupported scopes"):
                load_static_scopes()


class TestLoadPinotConfigWithTableFilters:
    """Test table filter integration with load_pinot_config"""

    def test_no_filter_file_configured(self):
        """Test that config loads without filter file"""
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
        }

        with patch("mcp_pinot.config.load_dotenv"):
            with patch.dict(os.environ, env_vars, clear=True):
                config = load_pinot_config()
                assert config.included_tables is None

    def test_filter_file_with_tables(self):
        """Test that table filters are loaded from file"""
        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".yaml") as f:
            f.write("included_tables:\n  - table1\n  - table2")
            temp_file = f.name

        try:
            env_vars = {
                "PINOT_CONTROLLER_URL": "http://controller:9000",
                "PINOT_TABLE_FILTER_FILE": temp_file,
            }

            with patch("mcp_pinot.config.load_dotenv"):
                with patch.dict(os.environ, env_vars, clear=True):
                    config = load_pinot_config()
                    assert config.included_tables == ["table1", "table2"]
        finally:
            os.unlink(temp_file)

    def test_nonexistent_filter_file_raises_exception(self):
        """Test that nonexistent filter file raises FileNotFoundError"""
        env_vars = {
            "PINOT_CONTROLLER_URL": "http://controller:9000",
            "PINOT_TABLE_FILTER_FILE": "/path/to/nonexistent/filter.yaml",
        }

        with patch("mcp_pinot.config.load_dotenv"):
            with patch.dict(os.environ, env_vars, clear=True):
                with pytest.raises(
                    FileNotFoundError,
                    match=r"Table filter file not found.*nonexistent/filter.yaml",
                ):
                    load_pinot_config()
