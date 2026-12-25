"""Time anchors for the agent profile. A replay pins bounds, not the rows in them."""

from dataclasses import dataclass
import hmac
import json
import secrets
import time
from typing import Annotated

from pydantic import Field

from .semantic.model import Model

# A restart or a change of worker invalidates outstanding handles. No identity, SQL
# or model content is stored in a handle or needs to be looked up in a shared cache.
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
        return hmac.digest(_KEY, context.encode(), "sha256").hex()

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
