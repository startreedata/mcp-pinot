"""On which day each verified query last gave an answer, for its owner's review.

This is opt-in. The file has ids of models and queries with a day, and nothing about
who asked or what for. Each server process writes it at most once a day per query, and
an answer never waits for it or fails because of it.
"""

from collections.abc import Mapping
from datetime import date
import json
import logging
from pathlib import Path
from threading import Lock
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, StringConstraints

from .replays import StateError, instant, locked, replace_file

logger = logging.getLogger("mcp-pinot.semantic")

FORMAT = "pinot.semantic.usage/v1"
_MOST_BYTES = 4_000_000
_Day = Annotated[str, StringConstraints(pattern=r"^\d{4}-\d\d-\d\d$")]


class Usage(BaseModel):
    """Since when use is noted, and the last day of each query, by model and id."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    format: Literal["pinot.semantic.usage/v1"] = "pinot.semantic.usage/v1"
    since: _Day
    last_used: dict[str, dict[str, _Day]]


def read_usage(path: Path) -> Usage:
    """Read a file of use. Raises StateError if it isn't one."""
    try:
        with path.open("rb") as file:
            data = file.read(_MOST_BYTES + 1)
        found = Usage.model_validate_json(data)
        for day in [
            found.since,
            *(d for q in found.last_used.values() for d in q.values()),
        ]:
            date.fromisoformat(day)
    except OSError as error:
        why = error.strerror or type(error).__name__
        raise StateError(f"the usage file can't be read: {why}") from None
    except ValueError:
        raise StateError(f"the usage file isn't of the format {FORMAT}") from None
    return found


class UsageLog:
    """Notes the use of verified queries in a file that several servers can share."""

    def __init__(self, path: Path) -> None:
        """Start the file if there is none. Raises StateError if it can't be used."""
        self._path = path
        self._noted: dict[tuple[str, str], str] = {}
        self._lock = Lock()
        self._trouble = ""
        try:
            with locked(path):
                if path.exists():
                    read_usage(path)
                else:
                    self._write(Usage(since=instant()[:10], last_used={}))
        except OSError as error:
            why = error.strerror or type(error).__name__
            raise StateError(f"the usage file can't be written: {why}") from None

    def note(self, model: str, query: str) -> None:
        """Note that a query answered today. It gives up rather than wait or raise."""
        key, today = (model, query), instant()[:10]
        if self._noted.get(key) == today or not self._lock.acquire(blocking=False):
            return
        try:
            with locked(self._path, wait=False):
                usage = read_usage(self._path)
                last = {name: dict(days) for name, days in usage.last_used.items()}
                days = last.setdefault(model, {})
                if days.get(query, "") < today:
                    days[query] = today
                    self._write(usage.model_copy(update={"last_used": last}))
            self._noted[key] = today
            self._trouble = ""
        except BlockingIOError:
            pass  # Another server writes now. The next answer tries again.
        except (OSError, ValueError) as error:
            if str(error) != self._trouble:
                self._trouble = str(error)
                logger.warning("The use of verified queries isn't noted: %s", error)
        finally:
            self._lock.release()

    def _write(self, usage: Usage) -> None:
        text = json.dumps(usage.model_dump(), indent=2, sort_keys=True) + "\n"
        if len(text.encode("utf-8")) > _MOST_BYTES:
            raise StateError(f"the usage file would exceed {_MOST_BYTES} bytes")
        replace_file(self._path, text)


def last_day(usage: Usage, model: str, query: str) -> str | None:
    """Tell when a query last answered, or None if it didn't since the file began."""
    days: Mapping[str, str] = usage.last_used.get(model, {})
    return days.get(query)
