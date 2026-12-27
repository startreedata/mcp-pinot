"""Load a built benchmark into a Pinot on this machine.

It only adds: a table that the controller already has is left as it is, and reported.
The ledger of the top-ten trap goes in as one segment per half.
"""

from collections.abc import Iterator
import ipaddress
import json
from pathlib import Path
from urllib.parse import urlsplit

import requests

from . import data, ledger, pulse

TABLES = (data.ORDERS, data.CUSTOMERS, pulse.TABLE, ledger.TABLE)


def _local(url: str) -> bool:
    host = urlsplit(url).hostname or ""
    try:
        return host == "localhost" or ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def segments(table: str, lines: list[bytes]) -> Iterator[bytes]:
    """The content of each segment of a table."""
    if table != ledger.TABLE:
        yield b"\n".join(lines)
        return
    for half in ledger.HALVES:
        yield b"\n".join(x for x in lines if json.loads(x)["region"] == half)


def load(built: Path, controller: str) -> list[str]:
    """Create and fill the tables that are missing. Returns a line for each table."""
    if not _local(controller):
        raise ValueError("the controller has to be on localhost or loopback")
    base = controller.rstrip("/")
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
