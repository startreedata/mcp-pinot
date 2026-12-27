"""A total that the host writes from the evidence, never from the model's words."""

from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from test_semantic_answer_checks import DAILY, TOTAL, ask

from mcp_pinot.agent_answers import single_total

WANT: dict[str, Any] = {
    "dataset": "events",
    "metric": "event_count",
    "start": datetime.fromisoformat("2026-10-30T00:00:00-04:00"),
    "end": datetime.fromisoformat("2026-11-06T00:00:00-05:00"),
}


def answer(request: dict[str, Any] = TOTAL, **more: Any) -> dict[str, Any]:
    return ask(**{k: v for k, v in request.items() if k != "dataset"} | more)


def test_a_complete_total_is_written_with_its_caveats() -> None:
    whole = answer()
    text = single_total(whole | {"notices": ["May still be loading."]}, **WANT)
    assert text is not None
    assert text.startswith(f"event_count: {whole['rows'][0][0]}, 2026-10-30 to")
    assert "Always applied: Bots are left out." in text
    assert "Note: May still be loading." in text
    assert "Source: events@" in text


def test_daily_rows_and_one_of_them_are_not_a_total() -> None:
    daily = answer(DAILY)
    assert single_total(daily, **WANT) is None
    one = daily | {"rows": daily["rows"][:1], "row_count": 1}
    assert single_total(one, **WANT) is None


@pytest.mark.parametrize(
    "changes",
    [
        {"dataset": "other"},
        {"metric": "other"},
        {"start": datetime.fromisoformat("2026-10-31T00:00:00-04:00")},
        {"end": datetime.fromisoformat("2026-11-06T00:00:00-04:00")},
    ],
)
def test_another_question_gets_no_total(changes: dict[str, Any]) -> None:
    assert single_total(answer(), **WANT | changes) is None


def test_a_filtered_total_is_not_the_total() -> None:
    filtered = answer(filters=[{"dimension": "city", "values": ["Oslo"]}])
    assert single_total(filtered, **WANT) is None


@pytest.mark.parametrize(
    "changes",
    [
        {"verdict": "truncated"},
        {"verdict": "incomplete"},
        {"rows": [[None]]},
        {"rows": [[float("nan")]]},
        {"rows": [["many"]]},
        {"rows": []},
    ],
)
def test_an_unproven_number_is_not_written(changes: dict[str, Any]) -> None:
    assert single_total(answer() | changes, **WANT) is None


def test_time_that_the_data_does_not_cover_gets_no_total() -> None:
    whole = answer()
    time = whole["time"] | {"data_through": "2026-11-05T12:00:00-05:00"}
    assert single_total(whole | {"time": time}, **WANT) is None


def test_total_matches_the_requested_instant_when_clocks_turn_back():
    start = datetime.fromisoformat("2026-11-01T00:00:00-04:00")
    end = datetime.fromisoformat("2026-11-01T01:00:00-05:00")
    whole = answer(time={"start": start.isoformat(), "end": end.isoformat()})
    zone = ZoneInfo("America/New_York")
    wanted = WANT | {"start": start.astimezone(zone), "end": end.astimezone(zone)}
    assert single_total(whole, **wanted) is not None
    assert (
        single_total(whole, **(wanted | {"end": wanted["end"].replace(fold=0)})) is None
    )
    assert single_total(whole, **(wanted | {"end": end.replace(tzinfo=None)})) is None
