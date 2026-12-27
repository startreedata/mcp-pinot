"""Column types of governed SQL, and the adapter for the legacy read_query."""

from typing import Any

import pytest
from semantic_pinot import events_model, events_pinot, serve
from test_agent_answers import GOOD, ask, execution, write

from mcp_pinot.agent_answers import legacy_answer, render_answer, sql_answer
from mcp_pinot.models import QueryExecutionMetadata, QueryResult, QueryVerdict
from mcp_pinot.pinot_client import PinotClient
from mcp_pinot.sql_text import bound_rows


class NativeClient:
    """Project the broker's response with the real client."""

    database = ""

    def __init__(self) -> None:
        self.pinot = events_pinot()

    def is_table_visible(self, table_name: str) -> bool:
        return self.pinot.is_table_visible(table_name)

    def execute_query_with_metadata(self, query: str, **options: Any):
        request_id = options["request_id"]
        native = self.pinot.run_generated_query(
            query, table="events", options=[], timeout_ms=1000, request_id=request_id
        )
        bounded = bound_rows(query, options["max_rows"])
        return PinotClient._project_native_result(native, request_id, bounded, False)


def test_column_types_are_the_ones_that_the_broker_reports() -> None:
    client = NativeClient()
    answer = sql_answer(write(GOOD), client, serve(client.pinot, events_model()))
    [column] = answer["columns"]
    assert column["name"] == "total"
    assert column["type"] in {"LONG", "DOUBLE"}
    assert answer["provenance"]["author"] == "caller"
    # Its time is what the SQL says, and no anchor to replay.
    assert set(answer["time"]) == {"start", "end", "zone", "text"}
    assert "as_of" not in answer


@pytest.mark.parametrize("types", [[], ["LONG", "STRING"]])
def test_types_are_left_out_when_not_one_for_each_column(types) -> None:
    result = execution([[1]]).model_copy(update={"column_types": types})
    answer, _ = ask(GOOD, result)
    assert answer["columns"] == [{"name": "total"}]


def legacy(**changes: Any) -> QueryResult:
    fields: dict[str, Any] = {
        "verdict": QueryVerdict(status="complete", reason=None),
        "columns": ["city", "n"],
        "rows": [{"n": 7, "city": "Oslo"}],
        "row_count": 1,
        "total_rows": 1,
        "offset": 0,
        "has_more": False,
        "metadata": QueryExecutionMetadata(completeness="complete", request_id="r1"),
    }
    return QueryResult(**(fields | changes))


def test_the_legacy_adapter_keeps_a_whole_answer() -> None:
    answer = legacy_answer(legacy())
    assert (answer["contract"], answer["verdict"]) == ("psm.result/v1", "complete")
    assert answer["tier"] == "legacy_sql"
    assert answer["columns"] == [{"name": "city"}, {"name": "n"}]
    assert answer["rows"] == [["Oslo", 7]]
    assert answer["provenance"] == {"author": "caller", "request_id": "r1"}
    assert not {"time", "as_of"} & answer.keys()
    assert "not checked against a model" in render_answer(answer)


@pytest.mark.parametrize(
    "changes",
    [
        {"verdict": QueryVerdict(status="truncated", reason="MORE_ROWS")},
        {"verdict": QueryVerdict(status="partial", reason="GROUP_TRIMMING")},
        {"verdict": QueryVerdict()},
        {"metadata": QueryExecutionMetadata(completeness="unknown")},
        {"offset": 1},
        {"has_more": True},
        {"truncated": True},
        {"total_rows": 2},
        {"rows": [{"city": "Oslo"}]},
    ],
)
def test_the_legacy_adapter_drops_rows_that_are_not_proven_whole(changes) -> None:
    answer = legacy_answer(legacy(**changes))
    assert (answer["verdict"], answer["answered"]) == ("incomplete", False)
    assert not {"rows", "columns", "row_count"} & answer.keys()
    assert "Oslo" not in render_answer(answer)
