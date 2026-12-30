import base64
from dataclasses import dataclass, field
import json
import logging
import os
import re
import sys
import threading
import time
from urllib.parse import unquote, urlparse

from dotenv import find_dotenv, load_dotenv
import yaml

AUDIT_LOGGER = "mcp-pinot.audit"


def _keeps_record(record: logging.LogRecord) -> bool:
    """Pass every audit record, and others at the application's level or above."""
    level = logging.getLogger("mcp-pinot").level
    return record.name == AUDIT_LOGGER or record.levelno >= level


def setup_logging() -> None:
    """Configure the application logger without replacing host/framework handlers.

    Agent audit records are written at every MCP_LOG_LEVEL. Their child logger has its
    own level and no handler, so they reach the application handler once.
    """
    level_name = os.getenv("MCP_LOG_LEVEL", "INFO").strip().upper()
    level = logging.getLevelNamesMapping().get(level_name)
    if not isinstance(level, int):
        raise ValueError(
            "MCP_LOG_LEVEL must be DEBUG, INFO, WARNING, ERROR, or CRITICAL."
        )

    app_logger = logging.getLogger("mcp-pinot")
    handler = next(
        (
            existing
            for existing in app_logger.handlers
            if getattr(existing, "_mcp_pinot_handler", False)
        ),
        None,
    )
    if handler is None:
        handler = logging.StreamHandler(sys.stderr)
        handler._mcp_pinot_handler = True  # type: ignore[attr-defined]
        app_logger.addHandler(handler)
    # The filter applies the level, since a handler's level would drop audit records.
    handler.setLevel(logging.NOTSET)
    handler.addFilter(_keeps_record)
    handler.setFormatter(
        logging.Formatter(
            "%(asctime)s %(name)s %(levelname)s %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
    )
    app_logger.setLevel(level)
    app_logger.propagate = False
    logging.getLogger(AUDIT_LOGGER).setLevel(logging.INFO)


def get_logger(name: str = "mcp-pinot") -> logging.Logger:
    """Get a logger instance."""
    return logging.getLogger(name)


# Create a default logger for this module
logger = get_logger()


class _TokenFileRereads:
    """Lets one token-file re-read run at a time without making callers wait.

    A caller that cannot start a re-read keeps the current token, so a slow file
    never queues requests, and re-reads apply one at a time, so the cached token
    never moves back to an older read. A re-read still running after
    ``stall_seconds`` is reported once, and again when it finishes, because
    callers would otherwise keep the current token with no sign that the file
    is no longer being read.
    """

    stall_seconds = 30.0

    def __init__(self) -> None:
        self._lock = threading.Lock()  # Held for the whole re-read
        self._state_lock = threading.Lock()  # Guards the fields below
        self._started: float | None = None
        self._filename = ""
        self._stall_reported = False

    def try_start(self, token_filename: str) -> bool:
        """Start a re-read of token_filename, or return False if one is running."""
        if self._lock.acquire(blocking=False):
            with self._state_lock:
                self._started = time.monotonic()
                self._filename = token_filename
                self._stall_reported = False
            return True
        with self._state_lock:
            stalled = (
                self._started is not None
                and not self._stall_reported
                and time.monotonic() - self._started >= self.stall_seconds
            )
            if stalled:
                self._stall_reported = True
            filename = self._filename
        if stalled:
            logger.warning(
                f"Re-reading token file {filename} has not finished after "
                f"{self.stall_seconds:g}s; keeping the current token"
            )
        return False

    def finish(self) -> None:
        """End the re-read begun by a successful try_start()."""
        with self._state_lock:
            stall_reported, filename = self._stall_reported, self._filename
            self._started = None
        self._lock.release()
        if stall_reported:
            logger.info(f"Stalled re-read of token file {filename} has finished")


_token_file_rereads = _TokenFileRereads()


# The user and the password in a URL. The second form is for a password with a character
# that ends the address, such as a slash. What is before that must not look like a host
# and its port, because then the @ is in the path of a URL without a password.
_LOGIN = re.compile(r"([^/?#:]*://)?([^/?#]*|[^/?#:\[]*:(?!\d*[/?#]).*)@")


def _split_login(url: str) -> tuple[str, str | None]:
    """Take the user and the password out of a URL, since messages and logs show it.

    They come back as the header that they stand for.
    """
    found = _LOGIN.match(url)
    if not found:
        return url, None
    address = (found[1] or "") + url[found.end() :]
    user, colon, password = map(unquote, found[2].partition(":"))
    if not colon or not (user or password):
        return address, None
    credentials = f"{user}:{password}"
    try:
        # Preserve Requests' Basic encoding for existing controller URLs.
        raw = credentials.encode("latin-1")
    except UnicodeEncodeError:
        raw = credentials.encode("utf-8")
    login = base64.b64encode(raw).decode()
    return address, f"Basic {login}"


@dataclass
class PinotConfig:
    """Configuration container for Pinot connection settings"""

    controller_url: str
    broker_host: str
    broker_port: int
    broker_scheme: str
    username: str | None
    password: str | None
    token: str | None
    database: str
    use_msqe: bool
    request_timeout: int = 60
    connection_timeout: int = 60
    query_timeout: int = 60
    included_tables: list[str] | None = None
    table_filter_file: str | None = None
    controller_username: str | None = None
    controller_password: str | None = None
    controller_token: str | None = None
    # Set only when the token came from PINOT_TOKEN_FILENAME. The file is
    # re-read as requests are made, so rotated tokens (e.g. projected
    # Kubernetes service account tokens) are picked up.
    token_filename: str | None = None
    # Token-file failure messages logged since the last successful read.
    _token_file_failures: set[str] = field(
        default_factory=set, init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        # The login of a URL goes before all other credentials, as it does in requests.
        address, login = _split_login(self.controller_url)
        self.controller_url = address.rstrip("/")
        self.controller_token = login or self.controller_token

    def current_token(self) -> str | None:
        """Return the Pinot token, re-reading token_filename if one is set.

        While token_filename is set, the file is the source of truth: each
        successful read replaces ``token`` (including a value assigned in code),
        so a rotated file takes effect on the next call. If the file cannot be
        read or holds an invalid token, the current token is kept. Each failure
        reason is logged once until a read succeeds again, which is logged at
        info level, so a broken file does not log on every request. A call that
        finds another thread re-reading the file returns the current token
        without waiting.
        """
        if not self.token_filename:
            return self.token
        if not _token_file_rereads.try_start(self.token_filename):
            return self.token
        try:
            fresh, level, message = _load_token_file(self.token_filename)
            if fresh:
                if self._token_file_failures:
                    self._token_file_failures.clear()
                    logger.info(f"Token file is readable again: {self.token_filename}")
                self.token = fresh
            elif message not in self._token_file_failures:
                logger.log(level, message)
                if not self._token_file_failures:
                    logger.warning(
                        f"Keeping the current token until {self.token_filename} "
                        "can be read again"
                    )
                self._token_file_failures.add(message)
            return self.token
        finally:
            _token_file_rereads.finish()


@dataclass
class ServerConfig:
    """Configuration container for MCP server transport settings"""

    transport: str = "stdio"
    host: str = "127.0.0.1"
    port: int = 8080
    ssl_keyfile: str | None = None
    ssl_certfile: str | None = None
    oauth_enabled: bool = False
    path: str = "/mcp"
    # Name of the active auth provider (see mcp_pinot.auth). None disables auth.
    auth_provider: str | None = None
    # Exact HTTP Host authorities accepted at the MCP endpoint. Wildcards are not
    # supported; include both hostname and hostname:port when clients use both.
    allowed_hosts: tuple[str, ...] = ("127.0.0.1", "127.0.0.1:8080")
    # Exact browser Origin values accepted at the MCP endpoint. An empty tuple
    # rejects requests that send Origin while allowing clients that omit it.
    allowed_origins: tuple[str, ...] = ()
    # A semantic model file, or a folder of them. None leaves the semantic tools out.
    semantic_models: str | None = None
    # The evidence of scheduled replays, and the target whose evidence counts here.
    semantic_replay_state: str | None = None
    semantic_replay_target: str | None = None
    # Hold back a verified query without a match this recent. None means no limit.
    semantic_replay_max_age_hours: int | None = None
    # A file that notes on which day each verified query last answered.
    semantic_usage: str | None = None
    # The opt-in agent profile: None is off, "default" is on without a policy file,
    # and anything else is the path of its server-owned policy file.
    agent_profile: str | None = None


# Default OAuth scopes advertised in the server's discovery metadata
# (scopes_supported) and requested by clients. Without a non-empty
# scopes_supported, the mcp-remote bridge (Claude Desktop) treats every scope as
# invalid and refuses to start the OAuth flow. See fastmcp#1716.
DEFAULT_OAUTH_SCOPES = [
    "openid",
    "profile",
    "email",
    "pinot:read",
    "pinot:write",
    "pinot:admin",
]
# Scopes of the opt-in agent profile (see mcp_pinot.agent_profile). They can be
# granted like the others, but no default grants them, and only that profile checks
# them: pinot:semantic for the semantic tools, pinot:sql for its SQL tool.
AGENT_SEMANTIC_SCOPE = "pinot:semantic"
AGENT_SQL_SCOPE = "pinot:sql"
PINOT_AUTHORIZATION_SCOPES = frozenset(
    {"pinot:read", "pinot:write", "pinot:admin", AGENT_SEMANTIC_SCOPE, AGENT_SQL_SCOPE}
)


@dataclass
class OAuthConfig:
    """Configuration container for OAuth authentication settings"""

    client_id: str
    client_secret: str
    base_url: str
    upstream_authorization_endpoint: str
    upstream_token_endpoint: str
    jwks_uri: str
    issuer: str
    audience: str
    extra_authorize_params: dict[str, str] | None = None
    scopes: list[str] | None = None  # advertised OAuth scope catalog
    required_scopes: list[str] | None = None  # optional global baseline scopes
    # Pinot authorization scopes granted to every principal this provider
    # authenticates. Most OIDC providers issue a fixed scope catalog and cannot
    # mint resource-specific scopes such as pinot:read, so without a grant the
    # per-tool scope checks would reject every call from a valid user. Narrow this
    # to ["pinot:read"] for a read-only deployment.
    granted_scopes: list[str] | None = None


def _parse_broker_url(broker_url: str) -> tuple[str, int, str]:
    """Parse broker URL and return (host, port, scheme)"""
    broker_url, _ = _split_login(broker_url)
    try:
        parsed = urlparse(broker_url)

        # Check if we got valid components
        if not parsed.scheme and not parsed.netloc:
            raise ValueError(f"Invalid URL format: {broker_url}")

        host = parsed.hostname or "localhost"
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        scheme = parsed.scheme or "http"
        return host, port, scheme
    except Exception as e:
        logger.warning(
            f"Failed to parse PINOT_BROKER_URL '{broker_url}': {e}. Using defaults."
        )
        return "localhost", 80, "http"


def _load_token_file(token_filename: str) -> tuple[str | None, int, str]:
    """Read a token file without logging.

    Returns ``(token, level, message)``. On success, token carries a ``Bearer ``
    prefix and message is a debug note. Otherwise token is None, and level and
    message describe why: the file is missing, not a regular file, unreadable,
    not UTF-8, empty, or holds anything other than printable ASCII (such as a
    line break or tab). Messages never include file content.
    """
    try:
        if not os.path.exists(token_filename):
            return None, logging.ERROR, f"Token file not found: {token_filename}"

        if not os.path.isfile(token_filename):
            return None, logging.ERROR, f"Token path is not a file: {token_filename}"

        with open(token_filename, encoding="utf-8") as f:
            token = f.read().strip()

        if not token:
            return None, logging.WARNING, f"Token file is empty: {token_filename}"

        # Tokens are printable ASCII. HTTP clients reject header values with
        # control characters such as line breaks, and their errors echo the
        # value, which would put the token in logs and tool error responses.
        if not (token.isascii() and token.isprintable()):
            return (
                None,
                logging.ERROR,
                "Token file holds characters other than printable ASCII: "
                f"{token_filename}",
            )

        # Add Bearer prefix if not already present
        if not token.startswith("Bearer "):
            token = f"Bearer {token}"

        return (
            token,
            logging.DEBUG,
            f"Successfully read token from file: {token_filename}",
        )

    except PermissionError:
        return (
            None,
            logging.ERROR,
            f"Permission denied reading token file: {token_filename}",
        )
    except UnicodeDecodeError:
        # The decoder's own message quotes the offending byte from the file.
        return None, logging.ERROR, f"Token file is not UTF-8: {token_filename}"
    except Exception as e:
        return (
            None,
            logging.ERROR,
            f"Failed to read token from file {token_filename}: {e}",
        )


def _read_token_from_file(token_filename: str) -> str | None:
    """Read token from file and return it, handling errors gracefully.

    Logs the outcome of :func:`_load_token_file`, so a rejected file logs its
    reason at warning/error level and returns None.
    """
    token, level, message = _load_token_file(token_filename)
    logger.log(level, message)
    return token


def _validate_filter_file_path(filter_file_path: str | None) -> bool:
    """Validate that the filter file path exists and is accessible.

    Args:
        filter_file_path: Path to the filter file

    Returns:
        bool: True if valid, False if no path specified

    Raises:
        FileNotFoundError: If filter file path is configured but file doesn't exist
    """
    if not filter_file_path:
        logger.debug("No table filter file specified")
        return False

    if not os.path.exists(filter_file_path):
        raise FileNotFoundError(
            f"Table filter file not found: {filter_file_path}. "
            f"Please check PINOT_TABLE_FILTER_FILE configuration."
        )

    return True


def _parse_table_filter_config(filter_file_path: str) -> dict:
    """Parse YAML configuration from filter file.

    Args:
        filter_file_path: Path to the YAML filter file

    Returns:
        dict: Parsed and structurally valid configuration.
    """
    try:
        with open(filter_file_path, encoding="utf-8") as file:
            config = yaml.safe_load(file)

        if not isinstance(config, dict):
            raise ValueError("Table filter YAML must contain an object at the root.")

        return config

    except yaml.YAMLError as e:
        raise ValueError(f"Invalid table filter YAML in {filter_file_path}.") from e
    except OSError as e:
        raise OSError(f"Failed to read table filter file {filter_file_path}.") from e


def _load_table_filters(filter_file_path: str | None) -> list[str] | None:
    """Load table filters from YAML configuration file.

    Args:
        filter_file_path: Path to YAML file containing table filters

    Returns:
        list[str] | None: List of included table names, or None if not configured.
                         Returns None (no filtering) if the list is empty.
    """
    if not filter_file_path or not _validate_filter_file_path(filter_file_path):
        return None

    config = _parse_table_filter_config(filter_file_path)

    included_tables = config.get("included_tables")
    allow_all = config.get("allow_all", False)
    if not isinstance(allow_all, bool):
        raise ValueError("'allow_all' must be true or false when provided.")

    if included_tables is None or included_tables == []:
        if not allow_all:
            raise ValueError(
                "Table filter configuration would allow every table. Set "
                "'allow_all: true' explicitly, or provide a non-empty "
                "'included_tables' list."
            )
        logger.warning("Table filter explicitly configured to allow all tables.")
        return None

    if not isinstance(included_tables, list) or not all(
        isinstance(pattern, str) for pattern in included_tables
    ):
        raise ValueError("'included_tables' must be a list of strings.")
    if allow_all:
        logger.warning(
            "Both allow_all=true and included_tables are configured; the explicit "
            "included_tables allow-list takes precedence."
        )
    if len(included_tables) > 1000:
        raise ValueError("'included_tables' may contain at most 1000 patterns.")
    for pattern in included_tables:
        if not pattern or len(pattern) > 256 or any(ord(char) < 32 for char in pattern):
            raise ValueError(
                "Each table-filter pattern must contain 1-256 printable characters."
            )

    table_count = len(included_tables)
    logger.info(f"{table_count} table(s) available after filtering.")

    return included_tables


def reload_table_filters_from_file(file_path: str) -> list[str] | None:
    """Public API for reloading table filters from a YAML file.

    This function validates the file exists, parses the YAML configuration,
    and returns the updated filter list. Designed for hot-reloading filters
    without restarting the server.

    Args:
        file_path: Path to YAML filter file

    Returns:
        list[str] | None: New filter list, or None if empty/not configured

    Raises:
        FileNotFoundError: If the filter file doesn't exist
        yaml.YAMLError: If the YAML is invalid
    """
    return _load_table_filters(file_path)


def load_pinot_config() -> PinotConfig:
    """Load and return Pinot configuration from environment variables"""
    load_dotenv(dotenv_path=find_dotenv(usecwd=True), override=False)

    # Get the broker URL if provided
    broker_url = os.getenv("PINOT_BROKER_URL")

    # Parse defaults from URL if provided
    if broker_url:
        url_host, url_port, url_scheme = _parse_broker_url(broker_url)
    else:
        # Default to Pinot quickstart values
        url_host, url_port, url_scheme = "localhost", 8000, "http"

    # Get individual broker configs with URL as fallback
    broker_host = os.getenv("PINOT_BROKER_HOST", url_host)
    broker_port = int(os.getenv("PINOT_BROKER_PORT", str(url_port)))
    broker_scheme = os.getenv("PINOT_BROKER_SCHEME", url_scheme)

    # Issue warnings if individual configs override URL values
    if broker_url:
        if (
            os.getenv("PINOT_BROKER_HOST")
            and os.getenv("PINOT_BROKER_HOST") != url_host
        ):
            logger.warning(
                f"PINOT_BROKER_HOST='{broker_host}' overrides host "
                f"'{url_host}' from PINOT_BROKER_URL"
            )
        broker_port_env = os.getenv("PINOT_BROKER_PORT")
        if broker_port_env and int(broker_port_env) != url_port:
            logger.warning(
                f"PINOT_BROKER_PORT='{broker_port}' overrides port "
                f"'{url_port}' from PINOT_BROKER_URL"
            )
        if (
            os.getenv("PINOT_BROKER_SCHEME")
            and os.getenv("PINOT_BROKER_SCHEME") != url_scheme
        ):
            logger.warning(
                f"PINOT_BROKER_SCHEME='{broker_scheme}' overrides scheme "
                f"'{url_scheme}' from PINOT_BROKER_URL"
            )

    # Load token, prioritizing direct token over token file
    token = os.getenv("PINOT_TOKEN")
    token_filename = os.getenv("PINOT_TOKEN_FILENAME")

    # If no direct token but token filename is provided, read from file. Keep
    # the filename only when it yielded a token, so requests re-read it later.
    if token:
        token_filename = None
    elif token_filename:
        token = _read_token_from_file(token_filename)
        if token is None:
            logger.warning(
                f"Failed to read token from {token_filename}, continuing without token"
            )
            token_filename = None

    # Load table filters from YAML file if configured
    filter_file_path = os.getenv("PINOT_TABLE_FILTER_FILE")
    included_tables = _load_table_filters(filter_file_path)

    return PinotConfig(
        controller_url=os.getenv("PINOT_CONTROLLER_URL", "http://localhost:9000"),
        broker_host=broker_host,
        broker_port=broker_port,
        broker_scheme=broker_scheme,
        username=os.getenv("PINOT_USERNAME"),
        password=os.getenv("PINOT_PASSWORD"),
        token=token,
        database=os.getenv("PINOT_DATABASE", ""),
        use_msqe=os.getenv("PINOT_USE_MSQE", "false").lower() == "true",
        request_timeout=int(os.getenv("PINOT_REQUEST_TIMEOUT", "60")),
        connection_timeout=int(os.getenv("PINOT_CONNECTION_TIMEOUT", "60")),
        query_timeout=int(os.getenv("PINOT_QUERY_TIMEOUT", "60")),
        included_tables=included_tables,
        table_filter_file=filter_file_path,
        controller_username=os.getenv("PINOT_CONTROLLER_USERNAME"),
        controller_password=os.getenv("PINOT_CONTROLLER_PASSWORD"),
        controller_token=os.getenv("PINOT_CONTROLLER_TOKEN"),
        token_filename=token_filename,
    )


def _resolve_auth_provider() -> str | None:
    """Resolve the active auth provider name from the environment.

    Honors ``AUTH_PROVIDER`` when set; otherwise falls back to the legacy
    ``OAUTH_ENABLED`` flag ('true' -> 'oauth') for backward compatibility.
    """
    explicit = os.getenv("AUTH_PROVIDER")
    if explicit and explicit.strip():
        return explicit.strip().lower()
    if os.getenv("OAUTH_ENABLED", "false").lower() == "true":
        return "oauth"
    return None


def _parse_http_allowlist(raw: str | None) -> tuple[str, ...]:
    """Parse a comma-separated exact-match HTTP allowlist."""
    if raw is None:
        return ()
    return tuple(value.strip() for value in raw.split(",") if value.strip())


def _default_allowed_hosts(host: str, port: int) -> tuple[str, ...]:
    """Return safe exact Host defaults for a concrete bind address.

    Wildcard bind addresses do not identify a public authority, so deployments
    using them must explicitly set MCP_ALLOWED_HOSTS.
    """
    normalized_host = host.strip()
    if normalized_host in {"0.0.0.0", "::", "[::]"}:
        return ()
    authority_host = (
        f"[{normalized_host}]"
        if ":" in normalized_host and not normalized_host.startswith("[")
        else normalized_host
    )
    return (authority_host, f"{authority_host}:{port}")


def load_server_config() -> ServerConfig:
    """Load and return MCP server configuration from environment variables"""
    load_dotenv(dotenv_path=find_dotenv(usecwd=True), override=False)

    host = os.getenv("MCP_HOST", "127.0.0.1")
    port = int(os.getenv("MCP_PORT", "8080"))
    allowed_hosts_raw = os.getenv("MCP_ALLOWED_HOSTS")
    allowed_hosts = (
        _default_allowed_hosts(host, port)
        if allowed_hosts_raw is None
        else _parse_http_allowlist(allowed_hosts_raw)
    )

    return ServerConfig(
        transport=os.getenv("MCP_TRANSPORT", "stdio").lower(),
        host=host,
        port=port,
        ssl_keyfile=os.getenv("MCP_SSL_KEYFILE"),
        ssl_certfile=os.getenv("MCP_SSL_CERTFILE"),
        oauth_enabled=os.getenv("OAUTH_ENABLED", "false").lower() == "true",
        path=os.getenv("MCP_PATH", "/mcp"),
        auth_provider=_resolve_auth_provider(),
        allowed_hosts=allowed_hosts,
        allowed_origins=_parse_http_allowlist(os.getenv("MCP_ALLOWED_ORIGINS")),
        semantic_models=os.getenv("MCP_SEMANTIC_MODELS", "").strip() or None,
        semantic_replay_state=os.getenv("MCP_SEMANTIC_REPLAY_STATE", "").strip()
        or None,
        semantic_replay_target=os.getenv("MCP_SEMANTIC_REPLAY_TARGET", "").strip()
        or None,
        semantic_usage=os.getenv("MCP_SEMANTIC_USAGE", "").strip() or None,
        agent_profile=os.getenv("MCP_AGENT_PROFILE", "").strip() or None,
    )


def _parse_oauth_scopes(raw: str | None) -> list[str]:
    """Parse OAUTH_SCOPES (space- or comma-separated) into a list of scopes.

    Falls back to DEFAULT_OAUTH_SCOPES when unset/empty so the server always
    advertises a non-empty scopes_supported in its OAuth discovery metadata.
    """
    if not raw or not raw.strip():
        return list(DEFAULT_OAUTH_SCOPES)
    scopes = [scope.strip() for scope in raw.replace(",", " ").split()]
    return [scope for scope in scopes if scope] or list(DEFAULT_OAUTH_SCOPES)


def _parse_optional_scopes(raw: str | None) -> list[str] | None:
    """Parse OAUTH_REQUIRED_SCOPES (space/comma-separated) into a list, or None.

    Returns None when unset/empty so the JWT verifier does NOT enforce scopes by
    default — OIDC scopes like 'profile'/'email' rarely appear on access tokens, so
    enforcing them would reject otherwise-valid tokens. This is distinct from
    OAUTH_SCOPES, which is only *advertised* (scopes_supported), never enforced.
    """
    if not raw or not raw.strip():
        return None
    scopes = [scope.strip() for scope in raw.replace(",", " ").split()]
    return [scope for scope in scopes if scope] or None


def _parse_pinot_scopes(raw: str | None, env_name: str) -> list[str]:
    """Parse a Pinot-authorization scope list, validating every entry.

    Shared by ``MCP_STATIC_SCOPES`` and ``OAUTH_GRANTED_SCOPES``: both name the
    Pinot scopes a principal is granted, so both reject anything outside
    :data:`PINOT_AUTHORIZATION_SCOPES` rather than silently granting nothing.
    Falls back to the full set when unset/empty.
    """
    if not raw or not raw.strip():
        return ["pinot:read", "pinot:write", "pinot:admin"]
    scopes = list(dict.fromkeys(raw.replace(",", " ").split()))
    invalid = sorted(set(scopes) - PINOT_AUTHORIZATION_SCOPES)
    if invalid:
        raise ValueError(
            f"{env_name} contains unsupported scopes: " + ", ".join(invalid)
        )
    if not scopes:
        raise ValueError(f"{env_name} must grant at least one Pinot scope.")
    return scopes


def load_static_token() -> str:
    """Return the shared bearer secret for the ``static`` auth provider.

    Raises ``ValueError`` when ``MCP_STATIC_TOKEN`` is unset/empty so a
    misconfigured ``AUTH_PROVIDER=static`` deployment fails at startup rather
    than accepting requests it cannot authenticate.
    """
    load_dotenv(dotenv_path=find_dotenv(usecwd=True), override=False)
    token = os.getenv("MCP_STATIC_TOKEN", "").strip()
    if not token:
        raise ValueError(
            "AUTH_PROVIDER=static requires MCP_STATIC_TOKEN to be set to a "
            "non-empty shared secret."
        )
    return token


def load_static_scopes() -> list[str]:
    """Return explicit scopes granted to the shared static service principal."""
    return _parse_pinot_scopes(os.getenv("MCP_STATIC_SCOPES"), "MCP_STATIC_SCOPES")


def load_oauth_config() -> OAuthConfig:
    """Load and return OAuth configuration from environment variables"""
    load_dotenv(dotenv_path=find_dotenv(usecwd=True), override=False)

    # Parse extra authorization parameters from environment variables
    # Format: OAUTH_EXTRA_AUTH_PARAMS='{"param1": "value1", "param2": "value2"}'
    extra_authorize_params = None
    extra_params_str = os.getenv("OAUTH_EXTRA_AUTH_PARAMS")
    if extra_params_str:
        try:
            extra_authorize_params = json.loads(extra_params_str)
            if not isinstance(extra_authorize_params, dict):
                logger.warning(
                    "OAUTH_EXTRA_AUTH_PARAMS must be a JSON object. Ignoring."
                )
                extra_authorize_params = None
        except (json.JSONDecodeError, ValueError) as e:
            logger.warning(f"Invalid OAUTH_EXTRA_AUTH_PARAMS JSON: {e}. Ignoring.")
            extra_authorize_params = None

    values = {
        "client_id": os.getenv("OAUTH_CLIENT_ID", "").strip(),
        "client_secret": os.getenv("OAUTH_CLIENT_SECRET", "").strip(),
        "base_url": os.getenv("OAUTH_BASE_URL", "").strip(),
        "upstream_authorization_endpoint": os.getenv(
            "OAUTH_AUTHORIZATION_ENDPOINT", ""
        ).strip(),
        "upstream_token_endpoint": os.getenv("OAUTH_TOKEN_ENDPOINT", "").strip(),
        "jwks_uri": os.getenv("OAUTH_JWKS_URI", "").strip(),
        "issuer": os.getenv("OAUTH_ISSUER", "").strip(),
        "audience": os.getenv("OAUTH_AUDIENCE", "").strip(),
    }
    # OAUTH_AUDIENCE is optional: when unset, build_oauth_auth() defaults it to the
    # canonical MCP resource URI, which is what RFC 9728 metadata advertises.
    missing = [
        name for name, value in values.items() if not value and name != "audience"
    ]
    if missing:
        env_by_field = {
            "client_id": "OAUTH_CLIENT_ID",
            "client_secret": "OAUTH_CLIENT_SECRET",
            "base_url": "OAUTH_BASE_URL",
            "upstream_authorization_endpoint": "OAUTH_AUTHORIZATION_ENDPOINT",
            "upstream_token_endpoint": "OAUTH_TOKEN_ENDPOINT",
            "jwks_uri": "OAUTH_JWKS_URI",
            "issuer": "OAUTH_ISSUER",
        }
        env_names = ", ".join(env_by_field[name] for name in missing)
        raise ValueError(f"OAuth configuration is incomplete; missing: {env_names}.")

    for name in (
        "base_url",
        "upstream_authorization_endpoint",
        "upstream_token_endpoint",
        "jwks_uri",
        "issuer",
    ):
        parsed = urlparse(values[name])
        loopback = parsed.hostname in {"localhost", "127.0.0.1", "::1"}
        if not parsed.scheme or not parsed.netloc:
            raise ValueError(f"OAuth {name} must be an absolute URL.")
        if parsed.scheme != "https" and not (parsed.scheme == "http" and loopback):
            raise ValueError(
                f"OAuth {name} must use HTTPS (HTTP is allowed only for loopback)."
            )

    return OAuthConfig(
        **values,
        extra_authorize_params=extra_authorize_params,
        scopes=_parse_oauth_scopes(os.getenv("OAUTH_SCOPES")),
        required_scopes=_parse_optional_scopes(os.getenv("OAUTH_REQUIRED_SCOPES")),
        granted_scopes=_parse_pinot_scopes(
            os.getenv("OAUTH_GRANTED_SCOPES"), "OAUTH_GRANTED_SCOPES"
        ),
    )
