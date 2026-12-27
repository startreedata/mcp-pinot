"""Load a built benchmark into a Pinot on this machine.

It only adds: a table that the controller already has is left as it is, and reported.
The ledger of the top-ten trap goes in as one segment per half.
"""

from collections.abc import Iterator
import json
from pathlib import Path
import re

import requests

from . import data, ledger, pulse

TABLES = (data.ORDERS, data.CUSTOMERS, pulse.TABLE, ledger.TABLE)


# No part of a given URL is sent: an origin is one of these, plus the port as a number.
_ORIGINS = {
    ("http", "localhost"): "http://127.0.0.1",
    ("http", "127.0.0.1"): "http://127.0.0.1",
    ("http", "[::1]"): "http://[::1]",
    ("https", "localhost"): "https://127.0.0.1",
    ("https", "127.0.0.1"): "https://127.0.0.1",
    ("https", "[::1]"): "https://[::1]",
}
_CONTROLLER = re.compile(r"(https?)://(localhost|127\.0\.0\.1|\[::1\]):([0-9]{1,5})/?")


def _base(url: str) -> str:
    """The loopback origin that a controller URL names."""
    match = _CONTROLLER.fullmatch(url)
    port = int(match[3]) if match else 0
    if not match or not 1 <= port <= 65535:
        raise ValueError(
            "the controller has to be http or https on localhost, 127.0.0.1 or "
            "[::1] (loopback), with a port from 1 to 65535 and nothing else"
        )
    return f"{_ORIGINS[match[1], match[2]]}:{port}"


def segments(table: str, lines: list[bytes]) -> Iterator[bytes]:
    """The content of each segment of a table."""
    if table != ledger.TABLE:
        yield b"\n".join(lines)
        return
    for half in ledger.HALVES:
        yield b"\n".join(x for x in lines if json.loads(x)["region"] == half)


def load(built: Path, controller: str) -> list[str]:
    """Create and fill the tables that are missing. Returns a line for each table."""
    base = _base(controller)
    session = requests.Session()
    session.trust_env = False

    def send(path: str, **kwargs) -> None:
        answer = session.post(
            f"{base}/{path}", timeout=120, allow_redirects=False, **kwargs
        )
        if not 200 <= answer.status_code < 300:
            raise ValueError(f"{path}: HTTP {answer.status_code} {answer.text[:300]}")

    found = session.get(f"{base}/tables", timeout=60, allow_redirects=False)
    if not 200 <= found.status_code < 300:
        raise ValueError(f"tables: HTTP {found.status_code}")
    known = set(found.json()["tables"])
    said = []
    for table in TABLES:
        if table in known:
            said.append(f"{table}: already there, left as it is")
            continue
        spec = json.loads((built / f"data/{table}.table.json").read_bytes())
        lines = (built / f"data/{table}.jsonl").read_bytes().splitlines()
        send("schemas", json=spec["schema"])
        send("tables", json=spec["tableConfig"])
        for number, content in enumerate(segments(table, lines)):
            send(
                "ingestFromFile",
                params={
                    "tableNameWithType": f"{table}_OFFLINE",
                    "batchConfigMapStr": '{"inputFormat": "json"}',
                },
                files={"file": (f"{table}_{number}.json", content)},
            )
        said.append(f"{table}: {len(lines)} rows sent")
    return said
