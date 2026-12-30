"""Time anchors for the agent profile. A replay pins bounds, not the rows in them."""

from dataclasses import dataclass, field
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import stat
import time
from typing import Annotated

from pydantic import Field

from .semantic.model import Model

# Without a key file, a restart or a change of worker invalidates outstanding handles.
# No identity, SQL or model content is stored in a handle or in a shared cache.
_KEY = secrets.token_bytes(32)
_LIFETIME = 600
ReplayToken = Annotated[
    str,
    Field(
        max_length=128,
        description=(
            "Pass the as_of token from an earlier answer for this dataset to reuse "
            "its time bounds within ten minutes. Leave it out for a new answer."
        ),
    ),
]


def load_replay_key(path: str) -> bytes:
    """Read a signing key that replicas share: 32 bytes as 64 hex digits.

    Raises ``ValueError``, without the content, for a file that can't be used.
    """
    try:
        info = os.stat(path)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"The as_of key path is not a file: {path}")
        # Group read is allowed, for secrets mounted for the server's group.
        if os.name == "posix" and info.st_mode & 0o027:
            raise ValueError(
                f"The as_of key must not be group-writable or open to others: {path}"
            )
        with Path(path).open("rb") as stream:
            data = stream.read(66)
    except OSError as error:
        raise ValueError(f"The as_of key file can't be read: {path}") from error
    if not re.fullmatch(rb"[0-9a-fA-F]{64}\n?", data):
        raise ValueError(f"The as_of key file must hold exactly 64 hex digits: {path}")
    return bytes.fromhex(data.decode())


@dataclass(frozen=True, slots=True)
class Replay:
    """Scope a time anchor to an already authorised caller and model.

    ``binding`` names the tenant binding of a tenant caller, so that a token never
    crosses tenants, even for the same principal. It is empty for internal callers.
    """

    principal: str
    audience: str
    model: Model
    binding: str = ""
    key: bytes = field(default=_KEY, repr=False)

    def _signature(self, payload: str) -> str:
        context = json.dumps(
            [
                "psm.as_of/v1",
                self.principal,
                self.audience,
                self.binding,
                self.model.id,
                self.model.version,
                self.model.hash,
                payload,
            ],
            separators=(",", ":"),
        )
        return hmac.digest(self.key, context.encode(), "sha256").hex()

    def issue(self, instant: str) -> str:
        payload = f"{int(time.time()) + _LIFETIME}/{instant}"
        return f"{payload}/{self._signature(payload)}"

    def resolve(self, token: str) -> str | None:
        """The caller must still check that the data covers the requested time."""
        payload, _, signature = token.rpartition("/")
        if not signature.isascii() or not hmac.compare_digest(
            self._signature(payload), signature
        ):
            return None
        expires, _, instant = payload.partition("/")
        return instant if time.time() < int(expires) else None
