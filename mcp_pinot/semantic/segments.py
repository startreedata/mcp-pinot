"""Advisory cardinality of dimension columns, as the segments had it at sync time.

Only counts are kept: no segment names, times, values or other metadata. They count the
rows of every tenant and change with every new segment, so nothing is admitted, bounded
or compared for drift because of them.
"""

from collections.abc import Mapping, Sequence
from typing import Any, Protocol, runtime_checkable

_MOST_SEGMENTS = 10_000


@runtime_checkable
class SegmentSource(Protocol):
    """A client that can read the segment metadata of a table."""

    def get_segment_columns(
        self, tableName: str, part: str, columns: list[str]
    ) -> tuple[Any, Any]:
        """Return the segment list and column metadata for one part of the table."""


def part_stats(
    source: SegmentSource, table: str, part: str, columns: Sequence[str]
) -> dict[str, Any]:
    """Sum up one part of a table. Raises ValueError unless every segment is complete.

    ``part`` is offline or realtime.
    """
    wrong = f"the {part} segment metadata of {table} is incomplete or not valid"
    listed, metadata = source.get_segment_columns(table, part.upper(), [*columns])
    try:
        names = [name for item in listed for name in item.get(part.upper(), ())]
        # Each listed segment once, and no other, such as one that was just replaced.
        if (
            not 0 < len(names) <= _MOST_SEGMENTS
            or len(set(names)) != len(names)
            or set(names) != metadata.keys()
        ):
            raise ValueError(wrong)
        seen: dict[str, list[int]] = {column: [] for column in columns}
        for segment in metadata.values():
            found = {
                item["fieldSpec"]["name"]: item["cardinality"]
                for item in segment["columns"]
            }
            if len(found) != len(segment["columns"]):
                raise ValueError(wrong)
            for column, counts in seen.items():
                count = found[column]
                if type(count) is not int or count < 0:
                    raise ValueError(wrong)
                counts.append(count)
    except (AttributeError, KeyError, TypeError):
        raise ValueError(wrong) from None
    return {
        "segments": len(metadata),
        "columns": {
            column: {"max_per_segment": max(counts), "sum": sum(counts)}
            for column, counts in seen.items()
        },
    }


def snapshot(
    source: SegmentSource,
    table: str,
    parts: Sequence[str],
    columns: Sequence[str],
) -> Mapping[str, Any]:
    """Write the advisory entry of a lock for the parts of a table."""
    found = {part: part_stats(source, table, part, columns) for part in parts}
    return {"advisory": True, "parts": found}
