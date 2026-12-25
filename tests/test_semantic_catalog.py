"""Questions, names and values as users write them, and what the layer makes of them."""

from collections import Counter
from datetime import datetime, timedelta
from difflib import SequenceMatcher
from itertools import islice, permutations
import json
import re
from zoneinfo import ZoneInfo

import pytest
import requests
from semantic_pinot import (
    DAY,
    END,
    EPOCH,
    FakePinot,
    events,
    events_model,
    events_pinot,
    events_table,
    ms,
    serve,
    table,
)

from mcp_pinot.semantic.request import (
    DescribeRequest,
    FindRequest,
    LookupRequest,
    QueryRequest,
)
from mcp_pinot.semantic.service import Service
from mcp_pinot.semantic.terms import closest, fold, words

WEEK = {"last": 7, "unit": "day"}
NOON = ms("2026-11-01T12:00:00")
NAME = {"id": "name", "column": "name", "lookup": True}
EVENTS = [row for row in events() if not row["is_bot"]]


def between(start, end):
    """Take the events of some time, which is in UTC here, as they are counted."""
    return [row for row in EVENTS if ms(start) <= row["ts"] < ms(end)]


# The last seven complete days in New York, where the clocks change on the second one.
WEEK_ROWS = between("2026-10-31T04:00:00", "2026-11-07T05:00:00")


def number_of(**wanted):
    """Count the events of that week that have one of some values in each column."""
    return sum(
        all(row[column] in values for column, values in wanted.items())
        for row in WEEK_ROWS
    )


@pytest.fixture(scope="module")
def pinot():
    """Hold the events for models that only read them."""
    return events_pinot()


@pytest.fixture(scope="module")
def service(pinot):
    """Serve the events with their model."""
    return serve(pinot)


def small(
    rows, *dimensions, columns=None, metrics=None, nulls=True, pinot=None, **more
):
    """Serve a few rows of one day, or numbers of rows by name, and count them."""
    if isinstance(rows, dict):
        rows = [{"name": name} for name, count in rows.items() for _ in range(count)]
    pinot = pinot or FakePinot()
    time = {"ts": {"dataType": "LONG", "format": "1:MILLISECONDS:EPOCH"}}
    definition = table(
        "events", columns or {"name": "STRING"}, metrics, time, nulls=nulls
    )
    pinot.add(definition, [{"ts": NOON + i} | row for i, row in enumerate(rows)])
    model = events_model(
        dataset={"table": "events", "time": {"column": "ts"}},
        dimensions=dimensions or [NAME],
        measures=[{"id": "all_events", "aggregation": "count"}],
        metrics=[{"id": "event_count", "measure": "all_events", "description": "All."}],
    )
    model["dataset"]["time"]["complete_through"] = "clock"
    return serve(pinot, model | more, now=NOON + DAY)


def several(datasets, **changes):
    """Serve tables without rows, each with metrics by name and description."""
    pinot, models = FakePinot(), []
    for name, metrics in datasets.items():
        pinot.definitions[name] = events_table(name)
        model = events_model(id=name, **changes)
        model["dataset"]["table"] = name
        model["metrics"] = [
            {"id": metric, "measure": "all_events", "description": text}
            for metric, text in metrics.items()
        ]
        models.append(model)
    return pinot, serve(pinot, *models)


def without(*columns):
    """Start the stand-in with events that lost some columns."""
    pinot, definition = FakePinot(), events_table()
    for kind in ("dimensionFieldSpecs", "metricFieldSpecs"):
        specs = definition["schema"][kind]
        definition["schema"][kind] = [s for s in specs if s["name"] not in columns]
    pinot.add(definition, events())
    return pinot


def find(service, query="", dataset=""):
    return service.find_metrics(FindRequest(query=query, dataset=dataset)).content


def describe(service, dataset="events"):
    return service.describe_dataset(DescribeRequest(dataset=dataset)).content


def look(service, dimension, **request):
    asked = {"dataset": "events", "dimension": dimension, **request}
    return service.lookup_values(LookupRequest.model_validate(asked)).content


def ask(service, *metrics, **request):
    asked = {"dataset": "events", "metrics": metrics, "time": {"range": WEEK}}
    request = QueryRequest.model_validate(asked | request)
    return service.query_metrics(request).content


def example(service, question):
    """Return the one call that is offered for a question."""
    calls = find(service, question).get("follow_ups", [])
    assert len(calls) == 1
    return calls[0]


def send(service, call):
    """Send a call that an answer offers, as it is."""
    kinds = {"query_metrics": QueryRequest, "lookup_values": LookupRequest}
    request = kinds[call["tool"]].model_validate(call["arguments"])
    return getattr(service, call["tool"])(request).content


def notes(answer):
    return " ".join(answer.get("notices", []))


def codes(answer):
    """List what is wrong with a request, or open in it."""
    reasons = answer.get("refusal", {}).get("reasons", [])
    items = answer.get("clarification", {}).get("open_items", [])
    return [item["code"] for item in [*reasons, *items]]


# Words.


@pytest.mark.parametrize(
    "names",
    [
        ("active_users", "Active Users", "active-user", "  ACTIVE   USER?"),
        ("pageViews", "PageViews", "pageviews", "PAGEVIEW"),
        ("Straßen", "STRASSEN"),
        ("cities", "city", "City"),
        ("cars", "car"),
        ("avg_delay", "average delays", "Avg. Delay"),
        ("Cafe\u0301s", "café"),
        ("p95_latency", "P95 latency"),
        ("\uff33\uff21\uff2c\uff25\uff33", "sales"),
        ("売上_合計", "売上 合計", "売上・合計"),
        ("searches", "search"),
        ("boxes", "box"),
        ("movies", "movie"),
        ("SKUs", "sku"),
        ("ads", "ad"),
    ],
)
def test_case_marks_and_plural_make_no_other_name(names):
    assert len({words(name) for name in names}) == 1


@pytest.mark.parametrize(
    ("text", "found"),
    [
        ("revenue/active_user", ("revenue", "active", "user")),
        ("utm_source2, p95", ("utm", "source2", "p95")),
        ("Fußball über 5 km", ("fussball", "über", "5", "km")),
        ("\u0131s\u0131_1", ("\u0131s\u0131", "1")),
        # There are no spaces between these words, so each character counts.
        ("上海 訂單", ("上", "海", "訂", "單")),
        ("business status", ("business", "status")),
        # The "n't" of a short form is a word of its own, and other ends are none.
        ("wasn't, can't, WON\u2019T", ("was", "not", "can", "not", "will", "not")),
        ("today's or we\u2019ve", ("today", "or", "we")),
        ("d'utilisateurs, dell'ordine", ("d", "utilisateur", "dell", "ordine")),
        (" _-?! ", ()),
        ("", ()),
    ],
)
def test_a_name_is_split_into_words(text, found):
    assert words(text) == found


@pytest.mark.parametrize(
    ("text", "codes"),
    [
        ("Delta and US", ["US"]),
        ("IT, ME or USA", ["IT", "ME", "USA"]),
        ("USの売上", ["US"]),
        ("\uff35\uff33", ["US"]),
        ("Did it help us?", []),
        ("Us and I", []),
        # Nothing stands out if all is in capitals.
        ("SHOW US THE SALES", []),
        ("DIDN'T IT HELP US", []),
    ],
)
def test_a_short_word_in_capitals_is_a_code(text, codes):
    assert [word.said for word in words(text) if word.is_code] == codes


@pytest.mark.parametrize(
    ("stored", "written", "same"),
    [
        ("Straße", "STRASSE", True),
        ("Café", "cafe\u0301", True),
        ("New York", " new\n york ", True),
        ("\uff35\uff33", "us", True),
        ("Café", "Cafe", False),
        ("\u0131rmak", "irmak", False),
        ("a_b", "a b", False),
        ("7", "07", False),
    ],
)
def test_only_case_and_spaces_make_no_other_value(stored, written, same):
    assert (fold(stored) == fold(written)) is same


@pytest.mark.parametrize(
    ("text", "choices", "found"),
    [
        ("ois", ["web", "ios", "android"], ["ios"]),
        ("web serch", ["web", "mail", "Web Search"], ["Web Search", "web"]),
        ("berl", ["Bern", "Berlin", "Oslo"], ["Berlin", "Bern"]),
        ("revenue", ["review", "avenue"], ["avenue"]),
        ("ab", ["abc", "abcdefgh"], ["abc"]),
        ("xyz", ["web", "ios"], []),
        ("", ["web"], []),
        ("web", [], []),
    ],
)
def test_texts_that_look_alike_come_best_first(text, choices, found):
    assert closest(text, choices) == found


def test_no_more_texts_that_look_alike_are_listed_than_asked_for():
    assert closest("item 1", [f"item {n}" for n in range(9)], 2) == ["item 1", "item 0"]


def test_many_texts_with_the_same_letters_do_not_hide_one_that_looks_alike():
    others = ["".join(digits) for digits in islice(permutations("9876543210"), 300)]
    assert closest("0123456789", [*others, "0123456700"]) == ["0123456700"]


def test_a_typing_error_in_a_long_text_does_not_matter():
    stored = "".join(str(number) for number in range(100, 400))
    assert closest(stored.replace("250", "2x0"), [stored]) == [stored]


def test_a_long_text_is_only_compared_exactly_with_the_best_choices(monkeypatch):
    """This takes long, and all long texts in one language have the same letters."""
    exact, compared = SequenceMatcher.ratio, []

    def ratio(matcher):
        compared.append(matcher.a)
        return exact(matcher)

    monkeypatch.setattr(SequenceMatcher, "ratio", ratio)
    title = "how to choose the best shoes for a long run in summer, and in winter, too"
    titles = [f"{title}, part {n:04d}" for n in range(1000)]
    assert closest(titles[765].replace("shoes", "sheos"), titles)[0] == titles[765]
    assert 0 < len(compared) < 300


# Questions.


@pytest.mark.parametrize(
    ("question", "metric"),
    [
        ("event_count", "event_count"),
        ("How many EVENTS were there yesterday?", "event_count"),
        ("Revenue!", "revenue"),
        ("show me the total sale, please", "revenue"),
        ("duration, average", "avg_duration"),
        ("active-user per week", "active_users"),
        ("highest score", "best_score"),
        ("web share", "web_share"),
    ],
)
def test_the_metric_that_a_question_is_about_comes_first(service, question, metric):
    found = find(service, question)
    [dataset] = found["datasets"]
    assert dataset["metrics"][0]["id"] == metric
    assert "matches" in dataset["metrics"][0]
    assert "not_matched" not in dataset
    assert found["verdict"] == "COMPLETE. 1 dataset."


@pytest.mark.parametrize(
    ("question", "counted"),
    [
        ("How many events were there?", {}),
        ("events on mobile", {"platform": ["ios", "android"]}),
        ("Web events from ENGLAND", {"country": ["GB"], "platform": ["web"]}),
        ("Events on the android platform", {"platform": ["android"]}),
        ("events on ios and android", {"platform": ["ios", "android"]}),
        ("What's the number of events?", {}),
    ],
)
def test_the_example_for_a_question_can_be_sent(service, question, counted):
    call = example(service, question)
    assert send(service, call)["rows"] == [[number_of(**counted)]]


@pytest.mark.parametrize("question", ["events by nation", "Top 5 countries by events"])
def test_the_example_splits_by_the_dimension_of_the_question(service, question):
    rows = send(service, example(service, question))["rows"]
    assert dict(rows) == Counter(row["country"] for row in WEEK_ROWS)


def test_there_is_no_example_for_more_dimensions_than_a_request_may_have(service):
    call = example(service, "events by platform, country and city")
    assert call["arguments"]["dimensions"] == ["platform", "country", "city"]
    assert codes(send(service, call)) == []
    found = find(service, "events by platform, country, city and level")
    assert "follow_ups" not in found


@pytest.mark.parametrize(
    ("question", "metrics"),
    [
        ("sales by country", ["revenue"]),
        ("revenue and active users by country", ["revenue", "active_users"]),
        ("revenue per user", ["revenue_per_user"]),
        # The metric has another name, but this has both of its parts.
        ("revenue per active user", ["revenue", "active_users"]),
        ("average duration by platform", ["avg_duration"]),
    ],
)
def test_the_example_has_the_metrics_of_the_question(service, question, metrics):
    assert example(service, question)["arguments"]["metrics"] == metrics


def test_a_word_of_a_metric_is_no_filter(service):
    answer = send(service, example(service, "What is the web share?"))
    share = number_of(platform=["web"]) / len(WEEK_ROWS)
    assert answer["rows"] == [[pytest.approx(share)]]


def test_the_name_of_a_dimension_is_no_value_of_another():
    dimensions = [
        {"id": "carrier", "column": "name"},
        {"id": "reason", "column": "code", "value_aliases": {"carrier": "A"}},
    ]
    service = small([], *dimensions, columns={"name": "STRING", "code": "STRING"})
    call = example(service, "event count by carrier")
    assert call["arguments"]["dimensions"] == ["carrier"]
    assert "filters" not in call["arguments"]


def test_a_short_word_in_a_question_is_no_filter():
    country = {"id": "country", "column": "name", "values": ["US", "IN", "IT"]}
    call = example(small([], country), "Show us the event count in it")
    assert "filters" not in call["arguments"]


def test_a_code_in_a_question_is_a_filter():
    codes = {"values": ["US", "GB"], "value_aliases": {"UK": "GB"}}
    service = small([], {"id": "country", "column": "name", **codes})
    call = example(service, "event count in the US and the UK")
    assert call["arguments"]["filters"] == [
        {"dimension": "country", "values": ["US", "UK"]}
    ]


@pytest.mark.parametrize(
    ("kind", "values", "question"),
    [
        ("INT", [1, 2, 100], "event count of the last 100 days"),
        ("STRING", ["day", "night"], "event count per day"),
    ],
)
def test_the_time_in_a_question_is_no_filter(kind, values, question):
    part = {"id": "part", "column": "part", "values": values}
    call = example(small([], part, columns={"part": kind}), question)
    assert "filters" not in call["arguments"]


def test_there_is_no_example_that_splits_by_exact_times(pinot):
    model = events_model(dimensions=[{"id": "moment", "column": "stamp"}])
    model["dataset"].pop("default_filters")
    model["measures"], model["metrics"] = model["measures"][:1], model["metrics"][:1]
    service = serve(pinot, model)
    assert "follow_ups" in find(service, "events")
    assert "follow_ups" not in find(service, "events by moment")


@pytest.mark.parametrize(
    "changes",
    [
        {"policy": {"max_time_range": "P3D"}},
        {"dimensions": [{"id": "nation", "column": "level"}]},
    ],
)
def test_the_example_fits_the_limits_of_the_model(pinot, changes):
    model = events_model(**changes)
    model["dataset"].pop("default_filters")
    model["measures"] = [{"id": "all_events", "aggregation": "count"}]
    model["metrics"] = model["metrics"][:1]
    service = serve(pinot, model)
    answer = send(service, example(service, "events by nation"))
    assert codes(answer) == []
    assert answer["status"] == "complete"


def test_the_example_covers_the_default_range_of_the_model(pinot):
    model, three_weeks = events_model(), {"last": 3, "unit": "week"}
    model["dataset"]["time"]["default_range"] = three_weeks
    call = example(serve(pinot, model), "sales")
    assert call["arguments"]["time"] == {"range": three_weeks}
    model["dataset"].pop("time")
    assert "time" not in example(serve(pinot, model), "sales")["arguments"]


@pytest.mark.parametrize(
    ("question", "unknown"),
    [
        ("revenue by shoe size", ["shoe", "size"]),
        ("profit by country", ["profit"]),
        ("events in Canada", ["Canada"]),
        ("events in the UK or in IT", ["UK", "IT"]),
        ("events by is_bot", ["bot"]),
    ],
)
def test_words_that_nothing_stands_for_are_named(service, question, unknown):
    found = find(service, question)
    assert found["datasets"][0]["not_matched"] == unknown
    assert "follow_ups" not in found


def test_a_word_that_only_a_description_has_finds_a_metric_but_no_request(service):
    found = find(service, "How many dollars did we make?")
    assert found["verdict"] == "COMPLETE. 1 dataset."
    [dataset] = found["datasets"]
    said = "'dollars' is only in the description of revenue."
    assert dataset["partly_matched"] == said
    assert dataset["metrics"][0]["id"] == "revenue"
    assert "follow_ups" not in found


def test_a_thing_that_a_metric_is_not_does_not_match_it(pinot):
    model = events_model()
    revenue = model["metrics"][1]
    revenue |= {"anti_synonyms": ["profit", "sales tax"], "description": "Profit? No."}
    service = serve(pinot, model)
    for question in ("profit by country", "sales tax by country"):
        [dataset] = find(service, question)["datasets"]
        entry = next(item for item in dataset["metrics"] if item["id"] == "revenue")
        assert entry["not_the_same_as"] == ["profit", "sales tax"]
        assert "matches" not in entry
    assert example(service, "sales by country")["arguments"]["metrics"] == ["revenue"]


@pytest.mark.parametrize("question", ["margin", "weather in Rome", "売上"])
def test_a_question_that_matches_nothing_is_said_to_match_nothing(service, question):
    found = find(service, question)
    assert "No metric matches" in found["verdict"]
    assert "these are all datasets" in notes(found)
    assert "checked queries before you tell the user that it isn't" in notes(found)
    [dataset] = found["datasets"]
    assert dataset["id"] == "events"
    assert "not_matched" not in dataset
    assert "follow_ups" not in found


@pytest.mark.parametrize("question", ["", "  ", "?!"])
def test_without_a_question_all_is_listed(service, question):
    found = find(service, question)
    [dataset] = found["datasets"]
    assert len(dataset["metrics"]) == len(events_model()["metrics"])
    assert found["verdict"] == "COMPLETE. 1 dataset."
    assert "notices" not in found
    assert "not_matched" not in dataset


def test_a_name_of_two_metrics_is_named_as_open(pinot):
    service = serve(pinot, events_model(), events_model(id="visits"))
    found = find(service, "duration by platform")
    for name in ("events", "visits"):
        said = f"In {name}, 'duration' can mean avg_duration, p95_duration. Ask"
        assert said in notes(found)
    assert "follow_ups" not in found


def test_a_shared_name_with_a_default_is_not_open(pinot):
    model = events_model()
    model["metrics"][3] |= {"synonyms": [], "default_for": ["duration"]}
    found = find(serve(pinot, model), "duration by platform")
    assert "Ask the user" not in notes(found)
    assert "p95_duration" in found["follow_ups"][0]["arguments"]["metrics"]


def test_the_example_has_only_the_default_for_a_shared_name(pinot):
    model = events_model()
    model["metrics"][3] |= {"synonyms": [], "default_for": ["duration"]}
    call = example(serve(pinot, model), "duration by platform")
    assert call["arguments"]["metrics"] == ["p95_duration"]


@pytest.mark.parametrize(
    ("question", "word"),
    [
        ("Why did revenue drop?", "Why"),
        ("What caused the drop in sales?", "caused"),
        ("Forecast the revenue of July", "Forecast"),
        ("Predicted events by country", "Predicted"),
        ("What will revenue be?", "will"),
        ("revenue of next month", "next"),
        ("the next three events", None),
        ("How did revenue change?", None),
    ],
)
def test_causes_and_the_future_are_said_to_be_beyond_the_data(service, question, word):
    said = notes(find(service, question))
    assert (f"can't answer '{word}'" in said) if word else ("can't answer" not in said)


@pytest.mark.parametrize(
    ("question", "hidden", "said"),
    [
        ("Why is the event count so low?", False, "'Why', beyond what is in trigger"),
        ("Why is the event count so low?", True, "'Why'"),
        ("What will be the reason for the event count?", False, "'will'"),
    ],
)
def test_the_dimension_that_has_the_cause_is_named(question, hidden, said):
    trigger = {"id": "trigger", "column": "name", "synonyms": ["reason"]}
    trigger |= {"description": "What caused it.", "hidden": hidden}
    service = small([], NAME, trigger)
    assert notes(find(service, question)).endswith(f"They can't answer {said}.")


@pytest.mark.parametrize(
    ("of", "said"),
    [
        ("of our orders", "'Why'"),
        ("of our returns", "'Why', beyond what is in return_reason"),
        # Both fit equally well.
        ("", "'Why', beyond what is in return_reason"),
    ],
)
def test_the_cause_is_in_a_dataset_that_fits_best(of, said):
    pinot, models = FakePinot(), []
    for name in ("orders", "returns"):
        pinot.definitions[name] = events_table(name)
        models.append(events_model(id=name))
        models[-1]["dataset"]["table"] = name
    models[1]["dimensions"].append({"id": "return_reason", "column": "city"})
    found = find(serve(pinot, *models), f"Why did the revenue {of} drop?")
    assert f"They can't answer {said}." in notes(found)


def test_a_dimension_can_be_named_like_a_cause():
    reason = {"id": "reason", "column": "name", "values": ["storm", "ice"]}
    found = find(small({"storm": 1}, reason), "event count by reason")
    [call] = found["follow_ups"]
    assert call["arguments"]["dimensions"] == ["reason"]
    assert "above all its time" in call["why"]
    assert "can't answer" not in notes(found)


@pytest.mark.parametrize(
    ("question", "verdict"),
    [
        ("event count by reason", "COMPLETE. 1 dataset."),
        ("What was the reason?", "COMPLETE. No metric matches the question."),
    ],
)
def test_a_part_of_the_name_of_a_dimension_is_not_beyond_the_data(question, verdict):
    reason = {"id": "cancellation_reason", "column": "name"}
    found = find(small({"storm": 1}, reason), question)
    assert found["verdict"] == verdict
    [dataset] = found["datasets"]
    said = "'reason' is only part of a name of cancellation_reason."
    assert dataset["partly_matched"] == said
    assert "can't answer" not in notes(found)
    found = find(small({"storm": 1}, NAME, reason | {"hidden": True}), question)
    assert "cancellation" not in json.dumps(found)
    assert "can't answer 'reason'" in notes(found)


def test_the_dimensions_of_all_datasets_that_match_are_in_the_data(pinot):
    visits = events_model(id="visits")
    visits["metrics"] = visits["metrics"][:1]
    visits["dimensions"].append({"id": "reason_for_leaving", "column": "city"})
    service = serve(pinot, events_model(), visits)
    found = find(service, "revenue and events by reason")
    assert [item["id"] for item in found["datasets"]] == ["events", "visits"]
    assert "can't answer" not in notes(found)


@pytest.mark.parametrize("word", ["reason", "will"])
def test_a_word_in_a_description_is_no_data(word):
    _, service = several({"app": {"signups": "People who will stay for a reason."}})
    assert f"can't answer '{word}'" in notes(find(service, f"signups {word}"))


@pytest.mark.parametrize(
    "question",
    [
        "売上",
        "売上 by country",
        "先週の売上は\uff1f",
        "上周的收入是多少",
    ],
)
def test_names_are_found_in_languages_without_spaces(pinot, question):
    model = events_model()
    model["metrics"][1]["synonyms"] = ["売上", "收入"]
    found = find(serve(pinot, model), question)
    assert found["datasets"][0]["metrics"][0]["id"] == "revenue"
    assert "No metric matches" not in found["verdict"]


# Several datasets, and long ones.

LOYAL = {
    "id": "loyal_people",
    "question": "Where do the most loyal people live?",
    "description": "Countries by their events.",
    "parameters": [
        {"name": "place", "dimension": "country", "description": "One or several."},
        {"name": "least", "type": "integer", "minimum": 1, "maximum": 5000},
    ],
    "sql": (
        'SELECT "country" AS "country", COUNT(*) AS "events" FROM "events" '
        'WHERE {{time_range}} AND {{default_filters}} AND "country" IN ({{place}}) '
        'AND "user_id" >= {{least}} '
        'GROUP BY "country" ORDER BY "country" LIMIT {{limit}}'
    ),
    "verified": {"by": "growth-data", "at": "2026-11-01"},
}
CITIES = {
    "id": "top_cities",
    "question": "Which cities have the most events?",
    "parameters": [{"name": "place", "dimension": "country", "required": False}],
    "request": {"metrics": ["event_count"], "dimensions": ["city"], "limit": 10},
    "verified": {"by": "web-team", "at": "2026-11-02"},
}


def test_verified_queries_come_with_the_closest_one_first(pinot):
    model = events_model(verified_queries=[LOYAL, CITIES])
    [dataset] = find(serve(pinot, model), "events by city")["datasets"]
    assert dataset["verified_queries"] == [
        {
            "id": "top_cities",
            "question": "Which cities have the most events?",
            "parameters": ["place"],
        },
        {
            "id": "loyal_people",
            "question": "Where do the most loyal people live?",
            "parameters": ["place", "least"],
        },
    ]


def test_the_question_of_a_verified_query_finds_it(pinot):
    people = {"id": "people", "measure": "all_events", "description": "Employees."}
    staff = events_model(id="staff", metrics=[people])
    model = events_model(verified_queries=[CITIES, LOYAL])
    service = serve(pinot, staff, model)
    found = find(service, LOYAL["question"])
    first = found["datasets"][0]
    assert first["id"] == "events"
    assert first["verified_queries"][0]["id"] == "loyal_people"


SHOP = {
    "accounts": {"signups": "New accounts."},
    "billing": {"paid_signups": "Accounts that pay."},
    "support": {"tickets": "Questions about paid accounts."},
}


def test_the_dataset_that_knows_most_of_a_question_comes_first():
    _, service = several(SHOP)
    found = find(service, "paid signups by country")
    assert [item["id"] for item in found["datasets"]] == [
        "billing",
        "accounts",
        "support",
    ]
    assert found["verdict"] == "COMPLETE. 3 datasets."
    assert "not_matched" not in found["datasets"][0]
    assert found["datasets"][1]["not_matched"] == ["paid"]
    [call] = found["follow_ups"]
    assert call["arguments"]["dataset"] == "billing"
    assert call["arguments"]["metrics"] == ["paid_signups"]


def test_datasets_that_match_equally_well_are_asked_about():
    new, orders = {"signups": "New people."}, {"orders": "All orders."}
    _, service = several({"app": new, "mail": new, "shop": orders})
    found = find(service, "signups by country")
    assert found["notices"] == [
        "app, mail match the question equally well. Ask the user which dataset is "
        "meant."
    ]
    assert "follow_ups" not in found
    [call] = find(service, "signups by country", dataset="mail")["follow_ups"]
    assert call["arguments"]["dataset"] == "mail"


@pytest.mark.parametrize(
    ("question", "meant"),
    [
        ("weekly revenue", "visits"),
        ("What was our revenue yesterday?", "visits"),
        ("revenue in 2026", "visits"),
        ("revenue over time", "visits"),
        ("revenue in that time", "visits"),
        # The other one has a column of months.
        ("revenue this month", ""),
        ("revenue by country", ""),
    ],
)
def test_a_question_about_a_time_is_for_a_dataset_that_has_one(question, meant):
    pinot, models = FakePinot(), []
    for name in ("bills", "visits"):
        pinot.definitions[name] = events_table(name)
        models.append(events_model(id=name))
        models[-1]["dataset"]["table"] = name
    models[0]["dataset"].pop("time")
    models[0]["dimensions"].append({"id": "billing_month", "column": "city"})
    found = find(serve(pinot, *models), question)
    assert ("bills, visits match the question equally" in notes(found)) == (not meant)
    calls = [call["arguments"]["dataset"] for call in found.get("follow_ups", [])]
    assert calls == ([meant] if meant else [])


@pytest.mark.parametrize(
    ("question", "app", "mail"),
    [
        # Each has another half of the question.
        ("signups and orders", ["signups"], ["orders"]),
        # Both know the words, but only one has a metric with this name.
        ("paid signups", ["signups", "paid_orders"], ["paid_signups"]),
        ("mail signups", ["signups"], ["signups"]),
        # No metric is named.
        ("country", ["signups"], ["signups"]),
        ("", ["signups"], ["signups"]),
    ],
)
def test_other_datasets_are_not_equally_good(question, app, mail):
    _, service = several(
        {
            "app": dict.fromkeys(app, "In the app."),
            "mail": dict.fromkeys(mail, "By letter."),
        }
    )
    assert "equally" not in notes(find(service, question))


def test_the_metric_of_a_question_counts_more_than_its_dimensions():
    pinot, models = FakePinot(), []
    for name, metric in (("web", "signups"), ("shop", "paid_signups")):
        pinot.definitions[name] = events_table(name)
        model = events_model(id=name)
        model["dataset"]["table"] = name
        model["measures"] = [{"id": "all_events", "aggregation": "count"}]
        model["metrics"] = [
            {"id": metric, "measure": "all_events", "description": "People."}
        ]
        models.append(model)
    del models[1]["dimensions"][1:]
    found = find(serve(pinot, *models), "paid signups by country, city and level")
    assert [item["id"] for item in found["datasets"]] == ["shop", "web"]


def test_datasets_that_a_question_is_not_about_are_only_named():
    _, service = several(SHOP)
    found = find(service, "tickets")
    assert [item["id"] for item in found["datasets"]] == ["support"]
    about = "One row for each event that a user caused."
    assert found["other_datasets"] == [
        {"id": "accounts", "description": about},
        {"id": "billing", "description": about},
    ]


def test_a_question_can_be_about_one_dataset():
    _, service = several(SHOP)
    found = find(service, "signups", dataset="billing")
    assert [item["id"] for item in found["datasets"]] == ["billing"]
    assert "other_datasets" not in found
    assert codes(find(service, "signups", dataset="shipping")) == [
        "NOT_FOUND_OR_NOT_PERMITTED"
    ]


@pytest.mark.parametrize("question", ["billing", "support tickets"])
def test_the_name_of_a_dataset_is_known(question):
    _, service = several(SHOP)
    found = find(service, question)
    assert "isn't modeled" not in notes(found)
    assert "not_matched" not in found["datasets"][0]


def test_one_dataset_without_a_match_is_not_called_all_of_them():
    _, service = several(SHOP)
    found = find(service, "tickets", dataset="billing")
    assert "these are all datasets" not in notes(found)


def test_a_table_that_is_filtered_out_is_like_one_without_a_model():
    pinot, service = several(SHOP)
    pinot.hidden.add("billing")
    for question in ("paid signups", "tickets", "", "nothing"):
        assert "billing" not in json.dumps(find(service, question))
    for tell in (
        lambda name: find(service, "signups", dataset=name),
        lambda name: describe(service, name),
        lambda name: look(service, "country", dataset=name),
        lambda name: ask(service, "paid_signups", dataset=name),
    ):
        answer = json.dumps(tell("billing"))
        assert "There are: accounts, support." in answer
        assert answer == json.dumps(tell("nowhere")).replace("nowhere", "billing")
    for text in (service.guide(), service.pointer()):
        assert text.startswith("accounts, support have")


def test_without_any_table_to_see_no_dataset_is_named():
    pinot, service = several(SHOP)
    pinot.hidden.update(SHOP)
    for question in ("", "signups"):
        found = find(service, question)
        assert found["verdict"] == "COMPLETE. No dataset is available here."
        assert "notices" not in found
    assert "There are" not in json.dumps(describe(service, "billing"))
    assert service.guide() == service.pointer() == ""


@pytest.mark.parametrize("question", ["", "signups", "special 42", "nothing like it"])
def test_many_long_models_are_cut_and_the_rest_is_counted(question):
    models = {
        f"set_{number}": {"signups": "s" * 600, f"special_{number}": "Some " * 120}
        for number in range(60)
    }
    _, service = several(models, description="About it. " * 58)
    result = service.find_metrics(FindRequest(query=question))
    found = result.content
    listed = [item["id"] for item in found["datasets"]]
    named = [item["id"] for item in found["other_datasets"]]
    assert listed and named
    assert len({*listed, *named}) + found["more_datasets"] == 60
    assert len(result.text) < 30_000
    assert f"and {found['more_datasets']} more" in result.text
    assert f"leaves out {found['more_datasets']} datasets" in notes(found)
    assert "these are all datasets" not in notes(found)
    if "42" in question:
        assert listed[0] == "set_42"


def wide(pinot, metrics=0, dimensions=0, verified_queries=0, lost=0):
    """Write a model with many long parts besides those of the events."""
    model = events_model()
    model["metrics"] += [
        {"id": f"count_{n}", "measure": "all_events", "description": "Long. " * 25}
        for n in range(metrics)
    ]
    model["dimensions"] += [
        {"id": f"part_{n}", "column": "city", "description": "Long. " * 25}
        | {"synonyms": [f"{'long ' * 18}{n}"]}
        for n in range(dimensions)
    ]
    model["verified_queries"] = [
        CITIES | {"id": f"query_{n}", "question": "Long? " * 25}
        for n in range(verified_queries)
    ]
    for n in range(lost):
        measure = {"id": f"lost_{n}", "aggregation": "sum", "column": f"{'x' * 60}_{n}"}
        model["measures"].append(measure)
        model["metrics"].append(
            {"id": f"lost_{n}", "measure": f"lost_{n}", "description": "Lost."}
        )
    return serve(pinot, model)


@pytest.mark.parametrize(
    ("kind", "size", "most"),
    [("metrics", 100, 108), ("dimensions", 100, 104), ("verified_queries", 100, 100)],
)
def test_long_parts_of_a_model_are_cut_and_the_rest_is_counted(pinot, kind, size, most):
    service = wide(pinot, **{kind: size})
    for dataset in (
        find(service, "revenue by country")["datasets"][0],
        describe(service)["dataset"],
    ):
        assert 0 < len(dataset[kind]) < most
        assert len(dataset[kind]) + dataset[f"more_{kind}"] == most


def test_the_parts_that_a_question_is_about_are_not_cut_off(pinot):
    model = events_model()
    model["metrics"][:0] = [
        {"id": f"count_{n}", "measure": "all_events", "description": "Long. " * 25}
        for n in range(100)
    ]
    model["dimensions"][:0] = [
        {"id": f"part_{n}", "column": "city", "synonyms": [f"{'long ' * 8}{n}"]}
        for n in range(100)
    ]
    [dataset] = find(serve(pinot, model), "revenue by country")["datasets"]
    assert dataset["metrics"][0]["id"] == "revenue"
    assert dataset["dimensions"][0]["id"] == "country"


@pytest.mark.parametrize("parts", [{"metrics": 100, "dimensions": 100}, {"lost": 250}])
def test_a_dataset_with_very_many_parts_is_still_found(pinot, parts):
    found = find(wide(pinot, **parts), "revenue by country")
    assert "datasets" in found
    assert found["datasets"][0]["metrics"][0]["id"] == "revenue"


# What can't be used now.


def test_model_files_that_cannot_be_used_are_counted(tmp_path):
    (tmp_path / "good.json").write_text(json.dumps(events_model()))
    (tmp_path / "typo.yaml").write_text("format: pinot.semantic/v0\nmetric: []\n")
    (tmp_path / "broken.yaml").write_text("{")
    service = Service.load(tmp_path, events_pinot())
    found = find(service, "sales")
    assert found["datasets"][0]["metrics"][0]["id"] == "revenue"
    assert "2 model files can't be used" in notes(found)
    assert "semantic validate" in notes(found)
    (tmp_path / "typo.yaml").unlink()
    found = find(Service.load(tmp_path, events_pinot()), "weather")
    assert "1 model file can't be used" in notes(found)


def test_drafts_are_not_found(pinot):
    draft = events_model(id="new_events", status="draft")
    service = serve(pinot, draft, events_model())
    assert "new_events" not in json.dumps(find(service, "new events"))
    assert codes(describe(service, "new_events")) == ["NOT_FOUND_OR_NOT_PERMITTED"]


def test_metrics_are_found_while_the_controller_does_not_answer():
    pinot = FakePinot(definitions={"events": requests.ConnectionError("no route")})
    found = find(serve(pinot), "sales by country")
    assert found["datasets"][0]["metrics"][0]["id"] == "revenue"
    assert notes(found) == (
        "Pinot's controller doesn't answer right now, so it isn't checked whether "
        "events still fits its table."
    )
    assert found["follow_ups"][0]["arguments"]["metrics"] == ["revenue"]


def alike(count):
    """Serve a number of tables that all have the same metric."""
    return several({f"set_{n}": {"signups": "New accounts."} for n in range(count)})


def failed(status):
    """Make the error of the client for an answer with this status."""
    response = requests.Response()
    response.status_code = status
    return requests.HTTPError(f"{status} Client Error", response=response)


def test_a_controller_that_does_not_answer_is_asked_once(monkeypatch):
    pinot, service = alike(3)
    asked = []

    def fail(name):
        asked.append(name)
        raise requests.Timeout

    monkeypatch.setattr(pinot, "get_table_definition", fail)
    found = find(service, "signups")
    assert len(found["datasets"]) == 3
    assert "whether set_0, set_1, set_2 still fit their tables." in notes(found)
    assert asked == ["set_0"]


@pytest.mark.parametrize(
    ("error", "said"),
    [
        (failed(403), "answers with HTTP 403"),
        (failed(500), "answers with HTTP 500"),
        (
            requests.exceptions.JSONDecodeError("Expecting value", "<html>", 0),
            "gives an answer that can't be read",
        ),
    ],
)
def test_the_other_tables_are_checked_if_one_can_not_be_read(error, said):
    pinot, service = alike(4)
    pinot.definitions |= {"set_0": error, "set_1": None, "set_2": error}
    found = find(service)
    assert found["notices"] == [
        f"Pinot's controller {said}, so it isn't checked whether set_0, set_2 still "
        "fit their tables."
    ]
    gone = [item["id"] for item in found["datasets"] if "unavailable" in item]
    assert gone == ["set_1"]


def test_a_search_does_not_wait_long_for_a_slow_controller(monkeypatch):
    pinot, service = alike(5)
    hand = [0.0]
    monkeypatch.setattr("time.monotonic", lambda: hand[0])
    read = pinot.get_table_definition

    def slowly(name):
        hand[0] += 4
        return read(name)

    monkeypatch.setattr(pinot, "get_table_definition", slowly)
    found = find(service)
    assert hand == [12]
    assert notes(found) == (
        "Reading the definitions took too long, so it isn't checked whether set_3, "
        "set_4 still fit their tables."
    )
    # What was read is kept, so the next search gets further.
    assert "notices" not in find(service)


def test_metrics_that_lost_their_column_are_marked_with_the_reason():
    model = events_model(verified_queries=[CITIES, LOYAL])
    model["dimensions"].append({"id": "inner", "column": "gone", "hidden": True})
    service = serve(without("amount", "city"), model)
    for dataset in (
        find(service, "revenue per user by city")["datasets"][0],
        describe(service)["dataset"],
    ):
        gone = {item["id"]: item["reason"] for item in dataset["unavailable"]}
        assert {*gone} == {"city", "revenue", "revenue_per_user", "top_cities"}
        assert "no column amount" in gone["revenue"]
        assert "no column city" in gone["city"]
        left = [item["id"] for item in dataset["metrics"] + dataset["dimensions"]]
        left += [item["id"] for item in dataset["verified_queries"]]
        assert "loyal_people" in left
        assert not {*gone} & {*left}


def test_what_cannot_be_computed_now_is_not_offered():
    service = serve(without("amount"))
    assert "follow_ups" not in find(service, "revenue by country")


def test_a_name_is_not_open_if_only_one_of_its_metrics_can_be_used(pinot):
    model = events_model()
    model["measures"][3]["column"] = "gone"
    service = serve(pinot, model)
    assert "avg_duration" in describe(service)["dataset"]["unavailable"][0]["id"]
    assert "Ask the user" not in notes(find(service, "duration by country"))


def test_a_model_without_its_table_says_so():
    service = serve(FakePinot())
    [dataset] = find(service, "revenue")["datasets"]
    [gone] = dataset["unavailable"]
    assert "no table events" in gone["reason"]
    assert "metrics" not in dataset
    for answer in (describe(service), look(service, "country"), ask(service, "sales")):
        assert codes(answer) == ["STALE_MODEL"]
        assert answer["refusal"]["retry"] == "do_not_retry"


# The description of a dataset.


@pytest.fixture(scope="module")
def described(pinot):
    """Describe a model that has a bit of everything."""
    model = events_model(
        verified_queries=[LOYAL, CITIES],
        rules=[
            {"id": "late", "text": "Phones send their events late."},
            {"id": "tax", "text": "No tax.", "applies_to": ["revenue", "is_bot"]},
            {"id": "bots", "text": "Bots tell.", "applies_to": ["is_bot"]},
        ],
        policy={
            "max_time_range": "P60D",
            "grain_limits": {"5m": "PT6H"},
            "max_rows": 500,
            "max_groups": 2000,
        },
    )
    model["dataset"]["time"]["default_range"] = {"last": 2, "unit": "week"}
    model["metrics"] += [
        {
            "id": "phone_events",
            "expression": "event_count - web_events",
            "description": "Events from elsewhere.",
        },
        {
            "id": "sales_and_more",
            "expression": "revenue + best_score",
            "description": "Not a sum.",
            "default_for": ["more"],
        },
    ]
    return describe(serve(pinot, model))["dataset"]


def test_a_dataset_comes_with_its_origin_and_rules(described):
    facts = ["id", "table", "version", "owner", "description"]
    assert [described[key] for key in facts] == [
        "events",
        "events",
        "1.0.0",
        "growth-data",
        "One row for each event that a user caused.",
    ]
    assert described["always_applied"] == ["Bots are left out."]
    # Nothing names a hidden dimension, and a rule that is only about one is left out.
    assert described["rules"] == [
        {"text": "Phones send their events late."},
        {"text": "No tax.", "applies_to": ["revenue"]},
    ]
    assert described["limits"] == {"max_rows": 500, "max_groups": 2000}


@pytest.mark.parametrize(
    ("metric", "formula", "adds_up"),
    [
        ("event_count", "number of rows", True),
        ("revenue", "sum of amount, times 0.01", True),
        ("avg_duration", "average duration_ms", False),
        ("p95_duration", "estimated percentile 95 of duration_ms", False),
        ("active_users", "estimated number of different user_id", False),
        (
            "web_share",
            "number of rows where platform = web, divided by the number of rows",
            False,
        ),
        ("revenue_per_user", "revenue / active_users", False),
        ("best_score", "largest score", False),
        (
            "phone_events",
            "event_count - web_events, where web_events is the number of rows where "
            "platform = web",
            True,
        ),
        ("sales_and_more", "revenue + best_score", False),
    ],
)
def test_a_metric_says_how_it_is_computed(described, metric, formula, adds_up):
    [entry] = [item for item in described["metrics"] if item["id"] == metric]
    assert (entry["formula"], entry["adds_up"]) == (formula, adds_up)


def test_a_metric_says_what_it_means(described):
    entries = {item.pop("id"): item for item in map(dict, described["metrics"])}
    assert [*entries][:2] == ["event_count", "revenue"]
    assert entries["revenue"] == {
        "unit": "USD",
        "description": "Revenue in US dollars.",
        "formula": "sum of amount, times 0.01",
        "synonyms": ["sales"],
        "not_the_same_as": ["profit"],
        "adds_up": True,
    }
    assert entries["sales_and_more"]["synonyms"] == ["more"]


def test_a_ratio_says_how_to_read_it_before_any_result(service):
    for result in (
        service.find_metrics(FindRequest(query="web share")),
        service.describe_dataset(DescribeRequest(dataset="events")),
    ):
        assert "- web_share; unit: ratio, 0.05 is 5 %; " in result.text


@pytest.mark.parametrize(
    ("scale", "written"),
    [
        (0.001, "0.001"),
        (60, "60"),
        (1048576, "1048576"),
        (0.0166666667, "0.0166666667"),
    ],
)
def test_a_formula_has_the_whole_scale(pinot, scale, written):
    model = events_model()
    model["metrics"][1]["scale"] = scale
    metrics = describe(serve(pinot, model))["dataset"]["metrics"]
    assert metrics[1]["formula"] == f"sum of amount, times {written}"


def test_a_dimension_says_what_it_holds(described):
    assert described["dimensions"] == [
        {
            "id": "platform",
            "description": "Where the event comes from.",
            "holds": "text",
            "values": ["web", "ios", "android"],
            "other_names_for_values": {"mobile": ["ios", "android"]},
            "null_label": "unknown",
        },
        {
            "id": "country",
            "synonyms": ["nation"],
            "holds": "text",
            "other_names_for_values": {"England": ["GB"]},
            "lookup": True,
        },
        {"id": "city", "holds": "text"},
        {"id": "level", "holds": "numbers"},
    ]


def test_columns_of_other_types_say_what_they_hold(pinot):
    dimensions = [
        {"id": "bot", "column": "is_bot"},
        {"id": "created", "column": "stamp"},
        {"id": "score", "column": "score"},
    ]
    model = events_model(dimensions=[*events_model()["dimensions"], *dimensions])
    found = describe(serve(pinot, model))["dataset"]["dimensions"]
    kinds = {item["id"]: item["holds"] for item in found}
    assert [kinds[name] for name in ("bot", "created", "score")] == [
        "true or false",
        "times",
        "numbers",
    ]


def test_a_dataset_says_which_times_can_be_asked_for(described):
    time = described["time"]
    assert time["zone"] == "America/New_York"
    assert time["longest_range"] == "60 days"
    assert time["longest_range_by_grain"] == {
        "5m": "6 hours",
        "15m": "3 days",
        "hour": "14 days",
        "day": "60 days",
        "week": "60 days",
        "month": "60 days",
    }
    assert "2 week" in time["default_range"]
    times = [ms(time[key]) for key in ("data_from", "data_through", "now")]
    stored = [row["ts"] for row in events()]
    assert times == [min(stored), max(stored) + 1, END]
    assert time["data_through"].endswith("-05:00")
    assert time["data_from"].endswith("-04:00")


def test_a_column_of_days_has_no_smaller_grain(pinot):
    model = events_model()
    model["dataset"]["time"] = {"column": "day", "range_required": False}
    time = describe(serve(pinot, model))["dataset"]["time"]
    assert [*time["longest_range_by_grain"]] == ["day", "week", "month"]
    assert time["range"] == "optional"
    assert time["data_from"] == "2026-10-25T00:00:00Z"


def test_a_table_without_a_time_column_has_no_times(pinot):
    model = events_model()
    model["dataset"].pop("time")
    assert "time" not in describe(serve(pinot, model))["dataset"]


def test_verified_queries_say_which_values_they_need(described):
    loyal, cities = described["verified_queries"]
    assert loyal == {
        "id": "loyal_people",
        "question": "Where do the most loyal people live?",
        "description": "Countries by their events.",
        "parameters": [
            {"name": "place", "description": "One or several."}
            | {"dimension": "country"},
            {"name": "least", "type": "integer", "minimum": 1, "maximum": 5000},
        ],
        "verified": "by growth-data on 2026-11-01",
    }
    # The limits of whole numbers have no decimal point.
    assert '"minimum": 1, "maximum": 5000}' in json.dumps(loyal)
    assert cities["parameters"] == [
        {"name": "place", "dimension": "country", "optional": True}
    ]


def test_hidden_dimensions_and_measures_are_not_described(described):
    text = json.dumps(described)
    assert "is_bot" not in text
    assert "users_exact" not in text
    assert "durations_p95" not in text


def test_a_formula_does_not_name_a_hidden_dimension(pinot):
    model = events_model()
    model["measures"][0]["filters"] = [{"dimension": "is_bot", "values": [False]}]
    answer = describe(serve(pinot, model))
    assert "is_bot" not in json.dumps(answer["dataset"])


@pytest.mark.parametrize("name", ["events", "EVENTS", "event"])
def test_a_dataset_is_found_by_the_spelling_of_its_name(service, name):
    assert describe(service, name)["dataset"]["id"] == "events"


def test_a_dataset_is_found_by_its_table_if_that_has_one_model():
    pinot = FakePinot()
    models = []
    for name, stored in (("views", "pageViews"), ("a", "clicks"), ("b", "clicks")):
        pinot.definitions[stored] = events_table(stored)
        models.append(events_model(id=name))
        models[-1]["dataset"]["table"] = stored
    service = serve(pinot, *models)
    for name in ("pageViews", "PAGEVIEWS"):
        assert describe(service, name)["dataset"]["id"] == "views"
    [reason] = describe(service, "clicks")["refusal"]["reasons"]
    assert reason["code"] == "NOT_FOUND_OR_NOT_PERMITTED"
    assert "a, b, views" in reason["message"]


def test_definitions_are_shown_while_pinot_does_not_answer():
    pinot = events_pinot()

    def fail(sql, payload):
        raise requests.ConnectionError("no route")

    pinot.tamper = fail
    answer = describe(serve(pinot))
    assert "isn't known now" in notes(answer)
    assert answer["dataset"]["time"]["zone"] == "America/New_York"
    assert "data_through" not in answer["dataset"]["time"]
    assert answer["dataset"]["metrics"][1]["id"] == "revenue"


def test_an_empty_table_is_said_to_have_no_rows():
    pinot = FakePinot()
    pinot.add(events_table(), [])
    answer = describe(serve(pinot))
    assert "data_through" not in answer["dataset"]["time"] or "no rows" in notes(answer)


def test_a_long_list_of_values_says_how_many_are_left_out(pinot):
    values = [f"value_{n}" for n in range(300)]
    city = {"id": "city", "column": "city", "values": values}
    model = events_model(dimensions=[events_model()["dimensions"][0], city])
    model["measures"], model["metrics"] = model["measures"][:1], model["metrics"][:1]
    [entry] = describe(serve(pinot, model))["dataset"]["dimensions"]
    shown = entry["values"]
    assert 100 < len(shown) < 300 and shown == values[: len(shown)]
    assert entry["more_values"] == 300 - len(shown)


@pytest.mark.parametrize(
    ("tell", "parts"),
    [
        (
            lambda service: find(service)["datasets"][0],
            {"values": [f"value_{n}" for n in range(30)]},
        ),
        (
            lambda service: describe(service)["dataset"],
            {"value_aliases": {f"name {n}": f"value_{n}" for n in range(70)}},
        ),
    ],
)
def test_no_list_is_cut_without_a_word(tell, parts):
    service = small([], {"id": "name", "column": "name", **parts})
    [entry] = tell(service)["dimensions"]
    [size] = [len(part) for part in parts.values()]
    listed = entry.get("values", entry.get("other_names_for_values"))
    more = [entry[key] for key in entry if key.startswith("more_")]
    assert len(listed) + sum(more) == size


def test_one_long_dimension_does_not_push_out_the_others(pinot):
    values = [f"{'x' * 120}_{n}" for n in range(100)]
    long = {"id": "page", "column": "city", "values": values}
    model = events_model()
    model["dimensions"].insert(0, long)
    found = describe(serve(pinot, model))["dataset"]
    assert "country" in [item["id"] for item in found.get("dimensions", [])]


# Values with their rows.


def rows_by(column, rows=WEEK_ROWS, label=None):
    """Count rows by value, the most common first, and None as it is labelled."""
    counts = Counter(row[column] for row in rows)
    order = sorted(counts, key=lambda value: (-counts[value], value or "null"))
    return [[label if value is None else value, counts[value]] for value in order]


def test_values_are_listed_with_their_rows_the_most_common_first(service):
    answer = look(service, "country")
    assert answer["rows"] == rows_by("country")
    assert answer["verdict"] == "COMPLETE. 6 rows."
    assert answer["always_applied"] == ["Bots are left out."]
    assert "follow_ups" not in answer


def test_rows_without_a_value_are_listed_under_their_label(service):
    assert look(service, "platform")["rows"] == rows_by("platform", label="unknown")


@pytest.mark.parametrize(
    ("time", "start", "end"),
    [
        ({"last": 1, "unit": "day"}, "2026-11-06T05:00:00", "2026-11-07T05:00:00"),
        ({"last": 1, "unit": "week"}, "2026-10-26T04:00:00", "2026-11-02T05:00:00"),
        (
            {"start": "2026-11-01", "end": "2026-11-02"},
            "2026-11-01T04:00:00",
            "2026-11-02T05:00:00",
        ),
        (
            {"start": "2026-11-01T06:00:00Z", "end": "2026-11-01T09:00:00Z"},
            "2026-11-01T06:00:00",
            "2026-11-01T09:00:00",
        ),
        ({"to_date": "month"}, "2026-11-01T04:00:00", "2026-11-08T00:00:00"),
    ],
)
def test_values_are_counted_in_the_time_that_is_asked_for(service, time, start, end):
    answer = look(service, "country", time=time)
    assert answer["rows"] == rows_by("country", between(start, end))
    assert ms(answer["time"]["start"]) == ms(start)


@pytest.mark.parametrize(
    ("request_", "is_said"),
    [
        ({}, True),
        ({"search": "Eng"}, True),
        ({"time": {"last": 7, "unit": "day"}}, False),
        # This says for each value whether it exists at any time.
        ({"values": ["US"]}, False),
    ],
)
def test_a_list_for_a_time_that_nobody_asked_for_says_so(service, request_, is_said):
    said = notes(look(service, "country", **request_))
    assert ("Values without rows in this time are left out." in said) == is_said


@pytest.mark.parametrize("ages", [[], [0], [3], [3, 0], [9], [9, 3], [9, 3, 0]])
def test_a_list_says_if_values_are_left_out_and_if_older_rows_can_have_them(ages):
    now = NOON + DAY
    rows = [{"name": f"{days} days old", "ts": now - days * DAY} for days in ages]
    answer = look(small(rows), "name")
    assert ("are left out" in notes(answer)) == (answer["row_count"] < len(ages))
    assert ("look further back" in notes(answer)) == (9 in ages)


@pytest.mark.parametrize("limit", [1, 5, 6, 7])
def test_a_list_says_whether_it_has_all_values(service, limit):
    answer = look(service, "country", limit=limit)
    assert answer["rows"] == rows_by("country")[:limit]
    assert answer["status"] == ("truncated" if limit < 6 else "complete")
    assert ("next_step" in answer) is (limit < 6)
    if limit < 6:
        first = f"first {limit} rows" if limit > 1 else "first row"
        assert first in answer["verdict"]
        assert "limit" in answer["next_step"]


@pytest.mark.parametrize("search", ["", "Ber"])
def test_a_lookup_list_respects_the_row_limit_of_the_dataset(search):
    names = {"Berlin": 3, "Bern": 2, "Bergen": 2}
    service = small(names, policy={"max_rows": 2})
    answer = look(service, "name", search=search)
    assert answer["status"] == "truncated"
    assert answer["rows"] == [["Berlin", 3], ["Bergen", 2]]
    assert "same number of rows" in notes(answer)
    assert "raise limit" not in answer["next_step"]
    step = look(service, "name", search=search, limit=1)["next_step"]
    assert "raise limit to up to 2," in step


@pytest.mark.parametrize("values", [["Berlin", "Bern"], ["both"]])
def test_a_lookup_limits_rows_after_expanding_the_requested_values(values):
    dimension = NAME | {"value_aliases": {"both": ["Berlin", "Bern"]}}
    names = {"Berlin": 3, "Bern": 2}
    service = small(names, dimension, policy={"max_rows": 1})
    answer = look(service, "name", values=values)
    assert answer["status"] == "truncated"
    assert answer["verdict"].startswith("TRUNCATED")
    assert answer["total_rows"] == 2
    assert [row[2:] for row in answer["rows"]] == [["Berlin", 3]]
    assert "values" in answer["next_step"]
    assert look(service, "name", values=["Bern"])["status"] == "complete"


@pytest.mark.parametrize(("limit", "is_top"), [(1, True), (2, False), (3, True)])
def test_a_list_says_if_it_ends_between_equally_common_values(limit, is_top):
    stored = {"Bern": 4, "Oslo": 2, "Rome": 2, "Wien": 1}
    answer = look(small(stored), "name", limit=limit)
    assert ("answers a top" in answer["verdict"]) == is_top
    note = "At least one more value has the same number of rows as the last one shown."
    assert (note in notes(answer)) == (not is_top)


def test_a_lookup_of_a_day_without_data_offers_the_last_complete_one(pinot):
    service = serve(pinot, now=END + 3 * DAY)
    answer = look(service, "country", time={"to_date": "day"})
    assert codes(answer) == ["DATA_NOT_READY"]
    [call] = answer["follow_ups"]
    last = between("2026-11-06T05:00:00", "2026-11-07T05:00:00")
    assert send(service, call)["rows"] == rows_by("country", last)
    time = {"start": "2026-11-09", "end": "2026-11-10"}
    answer = look(service, "country", time=time)
    assert codes(answer) == ["DATA_NOT_READY"]
    assert "follow_ups" not in answer


def test_time_is_optional_if_the_model_says_so(pinot):
    model = events_model()
    model["dataset"]["time"]["range_required"] = False
    service = serve(pinot, model)
    answer = look(service, "country")
    assert answer["rows"] == rows_by("country", EVENTS)
    assert "left out" not in notes(answer)
    model["dataset"].pop("time")
    service = serve(pinot, model)
    assert look(service, "country")["rows"] == rows_by("country", EVENTS)


def test_the_default_time_is_no_longer_than_the_model_allows(pinot):
    service = serve(pinot, events_model(policy={"max_time_range": "P2D"}))
    last = between("2026-11-05T05:00:00", "2026-11-07T05:00:00")
    assert look(service, "country")["rows"] == rows_by("country", last)


def test_the_default_time_fits_a_limit_of_some_hours(pinot):
    service = serve(pinot, events_model(policy={"max_time_range": "PT12H"}))
    assert codes(look(service, "country")) == []


@pytest.mark.parametrize(
    ("asked", "wanted"),
    [
        ("US", [["exact", "US"], ["other spelling", "us"]]),
        ("Us", [["other spelling", "US"], ["other spelling", "us"]]),
        ("de", [["other case", "DE"]]),
        ("England", [["other name", "GB"]]),
        ("ENGLAND", [["other name", "GB"]]),
    ],
)
def test_a_lookup_says_how_a_value_is_stored(service, asked, wanted):
    answer = look(service, "country", values=[asked])
    names = [column["name"] for column in answer["columns"]]
    assert names == ["asked for", "match", "country", "rows"]
    assert answer["rows"] == [
        [asked, how, stored, number_of(country=[stored])] for how, stored in wanted
    ]
    assert answer["verdict"] == "COMPLETE. 1 of 1 values exist."


def test_a_value_that_only_the_model_has_is_known_and_has_no_rows():
    dimension = NAME | {"values": ["web", "tv"], "value_aliases": {"telly": "tv"}}
    answer = look(small({"web": 2}, dimension), "name", values=["tv", "TV", "telly"])
    assert answer["rows"] == [
        ["tv", "exact", "tv", 0],
        ["TV", "other case", "tv", 0],
        ["telly", "other name", "tv", 0],
    ]
    assert answer["verdict"] == "COMPLETE. 0 of 3 values exist."
    assert notes(answer).count("No row has 'tv'.") == 1


def test_a_name_for_several_values_is_looked_up_as_all_of_them(service):
    assert look(service, "platform", values=["mobile"])["rows"] == [
        ["mobile", "other name", name, number_of(platform=[name])]
        for name in ("ios", "android")
    ]


def test_a_value_that_is_not_stored_is_answered_with_similar_ones():
    service = small({"Berlin": 3, "Oslo": 2}, NAME | {"value_aliases": {"Rome": "RM"}})
    answer = look(service, "name", values=["Paris", "Berlim", "Oslo"])
    assert answer["rows"] == [
        ["Oslo", "exact", "Oslo", 2],
        ["Paris", "not found", None, None],
        ["Berlim", "not found", None, None],
        ["Berlim", "similar", "Berlin", 3],
    ]
    assert answer["verdict"] == "COMPLETE. 1 of 3 values exist."
    answer = look(service, "name", values=["Romee"])
    assert "'Romee' looks like Rome" in notes(answer)


def test_similar_values_are_found_for_the_sixth_value_or_it_is_said():
    service = small({"Berlin": 3})
    answer = look(service, "name", values=[*"vwxyz", "Berlim"])
    assert ["Berlim", "similar", "Berlin", 3] in answer["rows"] or notes(answer)


def test_only_some_of_many_unknown_values_are_compared_and_that_is_said():
    service, asked = small({"shop 10": 1}), [f"shop {n}" for n in range(20, 31)]
    few = look(service, "name", values=asked[:10])
    assert "were compared" not in notes(few)
    many = look(service, "name", values=asked)
    assert "Not all stored values were compared with 'shop 30'" in notes(many)
    lines = [[text, "not found", None, None] for text in asked]
    assert all(line in many["rows"] for line in lines)


def test_similar_values_are_only_shown_if_callers_may_list_them():
    service = small({"Berlin": 3}, {"id": "name", "column": "name"})
    assert look(service, "name", values=["Berlim", "BERLIN"])["rows"] == [
        ["BERLIN", "other case", "Berlin", 3],
        ["Berlim", "not found", None, None],
    ]


def test_a_value_without_rows_in_the_time_exists_all_the_same():
    old = {"name": "Oslo", "ts": NOON - 30 * DAY}
    service = small([old, {"name": "Rome"}])
    assert look(service, "name", values=["oslo"])["rows"] == [
        ["oslo", "other case", "Oslo", 0]
    ]
    assert look(service, "name")["rows"] == [["Rome", 1]]


@pytest.mark.parametrize("asked", ["null", "NULL", "unknown"])
def test_rows_without_a_value_can_be_looked_up(service, asked):
    [row] = look(service, "platform", values=[asked])["rows"]
    assert row[:3] == [asked, "no value", None]


@pytest.mark.parametrize("old_missing", [True, False])
def test_a_lookup_checks_whether_any_row_is_missing_a_value(old_missing):
    rows = [{"name": "Rome"}]
    if old_missing:
        rows.append({"name": None, "ts": NOON - 30 * DAY})
    answer = look(small(rows), "name", values=["null"])
    assert answer["rows"] == [["null", "no value", None, 0]]
    assert answer["verdict"] == f"COMPLETE. {int(old_missing)} of 1 values exist."


@pytest.mark.parametrize(("ago", "exist"), [(0, 1), (30, 1), (None, 0)])
def test_a_label_like_the_default_also_stands_for_older_rows_without_a_value(
    ago, exist
):
    rows = [{"name": "Rome"}]
    if ago is not None:
        rows.append({"name": None, "ts": NOON - ago * DAY})
    columns = {"name": {"dataType": "STRING", "defaultNullValue": "unknown"}}
    service = small(rows, NAME | {"null_label": "unknown"}, columns=columns)
    answer = look(service, "name", values=["unknown"])
    assert answer["verdict"] == f"COMPLETE. {exist} of 1 values exist."
    # Once it is found, it isn't said to be unknown.
    assert (answer["rows"][0][1] == "exact") == bool(exist)


@pytest.mark.parametrize(
    ("asked", "wanted", "exist"),
    [
        ("Unknown", [["exact", "Unknown", 3]], 1),
        ("UNKNOWN", [["other spelling", "Unknown", 3]], 1),
        # This is what Pinot stores for a missing value, so no row has it as a value.
        (
            "unknown",
            [
                ["other spelling", "Unknown", 3],
                ["not found", None, None],
                ["similar", "Unknown", 3],
            ],
            0,
        ),
    ],
)
def test_a_value_that_is_written_almost_like_the_default_exists(asked, wanted, exist):
    rows = [*[{"name": "Unknown"}] * 3, {"name": None}]
    columns = {"name": {"dataType": "STRING", "defaultNullValue": "unknown"}}
    answer = look(small(rows, columns=columns), "name", values=[asked])
    assert answer["rows"] == [[asked, *line] for line in wanted]
    assert answer["verdict"] == f"COMPLETE. {exist} of 1 values exist."


def test_it_is_said_if_older_rows_were_not_checked_for_a_missing_value():
    service = small([{"name": "Rome"}])

    def time_out(sql, payload):
        if '"name" = ' in sql and '"ts"' not in sql:
            payload["exceptions"] = [{"errorCode": 250, "message": "Too slow"}]

    service.source.pinot.tamper = time_out
    answer = look(service, "name", values=["null"])
    assert answer["verdict"].endswith("1 could not be checked.")
    assert "Every row in this range has a value for name. It could" in notes(answer)


def test_rows_without_a_value_are_counted_when_they_are_looked_up(service):
    [row] = look(service, "platform", values=["null"])["rows"]
    assert row[3] == number_of(platform=[None])


@pytest.mark.parametrize(
    ("search", "found"),
    [
        ("new", {"New York": 3, "new-ish": 1, "NEWS": 2}),
        ("  New Y ", {"New York": 3}),
        ("it's", {"It's here": 1}),
        ("50% o", {"50% off": 2}),
        ("a_b", {"a_b_c": 1}),
        ("Caf\u00c9", {"café au lait": 1}),
        ("york", {}),
        ("50%", {"50% off": 2}),
        ("C:\\d", {"C:\\data": 4}),
    ],
)
def test_a_search_finds_the_values_that_start_with_a_text(search, found):
    stored = {
        "New York": 3,
        "new-ish": 1,
        "NEWS": 2,
        "It's here": 1,
        "50% off": 2,
        "500 of": 1,
        "a_b_c": 1,
        "axb": 1,
        "café au lait": 1,
        "C:\\data": 4,
    }
    answer = look(small(stored), "name", search=search)
    assert dict(answer["rows"]) == found
    assert answer["status"] == "complete"


def test_a_search_also_finds_other_names(service):
    answer = look(service, "platform", search="MOB")
    assert answer["rows"] == []
    assert answer["assumptions"] == ["'mobile' stands for ios, android."]
    assert answer["verdict"] == (
        "COMPLETE. No value here starts with 'MOB', but another name does: 'mobile' "
        "stands for ios, android."
    )


def test_a_search_names_values_and_other_names():
    names = {"Southwest": "WN", "South African": "SA", "Souvenir": "SV"}
    service = small({"WN": 2, "SOUL": 1}, NAME | {"value_aliases": names})
    assert look(service, "name", search="south")["verdict"].endswith(
        "but other names do: 'Southwest' stands for WN, 'South African' stands for SA."
    )
    answer = look(service, "name", search="sou")
    assert (answer["verdict"], answer["rows"]) == ("COMPLETE. 1 row.", [["SOUL", 1]])
    assert len(answer["assumptions"]) == 3
    assert look(service, "name", search="oslo")["verdict"] == "COMPLETE. No rows match."


def test_a_search_also_finds_the_label_for_missing_values(service):
    answer = look(service, "platform", search="unkn")
    assert answer["rows"] == [["unknown", number_of(platform=[None])]]


@pytest.mark.parametrize(
    ("dimension", "request_", "code"),
    [
        ("country", {"search": "US"}, "PARAMETER_INVALID"),
        ("country", {"search": "   "}, "PARAMETER_INVALID"),
        ("country", {"search": "France", "values": ["FR"]}, "PARAMETER_INVALID"),
        ("country", {"time": {"last": 99, "unit": "day"}}, "TIME_RANGE_TOO_LARGE"),
        ("city", {}, "VALUE_EXPOSURE_DISABLED"),
        ("city", {"search": "city_"}, "VALUE_EXPOSURE_DISABLED"),
        ("level", {"values": ["two"]}, "PARAMETER_INVALID"),
        ("is_bot", {"values": ["true"]}, "DIMENSION_NOT_MODELED"),
        ("shoe_size", {}, "DIMENSION_NOT_MODELED"),
    ],
)
def test_lookups_that_make_no_sense_are_refused(service, dimension, request_, code):
    answer = look(service, dimension, **request_)
    assert codes(answer) == [code]
    assert "rows" not in answer


def test_values_of_a_column_of_times_are_refused(pinot):
    model = events_model()
    model["dimensions"].append({"id": "created", "column": "stamp", "lookup": True})
    service = serve(pinot, model)
    for request in ({}, {"values": ["2026-11-01"]}):
        assert codes(look(service, "created", **request)) == ["PARAMETER_INVALID"]


def test_the_text_for_missing_values_is_not_similar_to_anything():
    answer = look(small({None: 2, "Oslo": 1}), "name", values=["nulll"])
    assert answer["rows"] == [["nulll", "not found", None, None]]
    assert "looks like" not in notes(answer)


def test_values_that_are_not_listed_can_still_be_checked(service):
    answer = look(service, "city", values=["CITY_07", "city_99"])
    assert answer["rows"] == [
        ["CITY_07", "other case", "city_07", number_of(city=["city_07"])],
        ["city_99", "not found", None, None],
    ]


def test_numbers_and_booleans_have_values_too():
    rows = [
        {"level": 2, "score": 0.5, "flag": True},
        {"level": 2, "score": 0.5, "flag": True},
        {"level": -1, "score": 3.0, "flag": False},
        {"level": None, "score": None, "flag": True},
    ]
    kinds = {"level": "LONG", "score": "DOUBLE", "flag": "BOOLEAN"}
    dimensions = [{"id": name, "column": name, "lookup": True} for name in kinds]
    service = small(rows, *dimensions, columns=kinds)
    assert look(service, "level")["rows"] == [[2, 2], [None, 1], [-1, 1]]
    assert look(service, "score")["rows"] == [[0.5, 2], [None, 1], [3.0, 1]]
    assert look(service, "flag")["rows"] == [[True, 3], [False, 1]]
    assert look(service, "level", values=["2", -1])["rows"] == [
        ["2", "exact", 2, 2],
        ["-1", "exact", -1, 1],
    ]
    assert look(service, "score", values=["3"])["rows"] == [["3", "exact", 3.0, 1]]
    assert look(service, "flag", values=[True])["rows"] == [["true", "exact", True, 3]]
    [reason] = look(service, "level", search="200")["refusal"]["reasons"]
    assert reason["message"] == "level holds numbers. Use values instead of search."


def test_a_number_that_is_not_stored_does_not_exist():
    level = {"id": "level", "column": "level", "lookup": True}
    service = small([{"level": 1}], level, columns={"level": "INT"})
    answer = look(service, "level", values=["99"])
    assert answer["verdict"] == "COMPLETE. 0 of 1 values exist."


def test_a_number_can_be_written_with_other_digits():
    price = {"id": "price", "column": "price"}
    service = small([{"price": 1.1}] * 3, price, columns={"price": "BIG_DECIMAL"})
    [row] = look(service, "price", values=["1.10"])["rows"]
    assert row[3] == 3


DEFAULTS = [
    ({"flag": "BOOLEAN"}, {}, False),
    ({}, {"flag": "INT"}, 0),
    ({"flag": {"dataType": "STRING", "defaultNullValue": "n/a"}}, {}, "n/a"),
]


@pytest.mark.parametrize(("columns", "metrics", "default"), DEFAULTS)
def test_a_lookup_counts_the_rows_that_have_the_value(columns, metrics, default):
    rows = [{"flag": default}] * 2 + [{"flag": None}] * 4
    flag = {"id": "flag", "column": "flag", "lookup": True}
    service = small(rows, flag, columns=columns, metrics=metrics)
    [row] = look(service, "flag", values=[default])["rows"]
    assert row == [row[0], "exact", default, 2]


@pytest.mark.parametrize("nulls", [True, False])
@pytest.mark.parametrize(("columns", "metrics", "default"), DEFAULTS)
def test_a_list_says_if_rows_without_a_value_count_along(
    columns, metrics, default, nulls
):
    rows = [{"flag": default}] * 2 + [{"flag": None}] * 4
    flag = {"id": "flag", "column": "flag", "lookup": True}
    service = small(rows, flag, columns=columns, metrics=metrics, nulls=nulls)
    answer = look(service, "flag")
    assert [None, 4] in answer["rows"] or "missing value" in notes(answer)


def test_a_label_that_is_also_stored_stays_apart_from_the_value():
    service = small({"unknown": 3, None: 5}, NAME | {"null_label": "unknown"})
    assert look(service, "name")["rows"] == [[None, 5], ["unknown", 3]]


@pytest.mark.parametrize(
    ("label", "nulls", "rows"), [({}, True, 1), ({}, False, 3), ("null_label", True, 3)]
)
def test_a_text_is_also_the_missing_value_if_nothing_else_tells(label, nulls, rows):
    columns = {"name": {"dataType": "STRING", "defaultNullValue": "a"}}
    stored = [{"name": name} for name in ("a", None, None, "b")]
    dimension = NAME | ({label: "a"} if label else {})
    service = small(stored, dimension, columns=columns, nulls=nulls)
    answer = look(service, "name", values=["a", "b"])
    assert answer["rows"] == [["a", "exact", "a", rows], ["b", "exact", "b", 1]]
    assert ("stores a missing value as 'a'" in notes(answer)) == (rows == 3)


def test_a_column_can_have_the_name_of_what_a_lookup_counts():
    for column in ("rows", "value"):
        dimension = {"id": "size", "column": column, "lookup": True}
        rows = [{column: text} for text in ("big", "small", "big")]
        service = small(rows, dimension, columns={column: "STRING"})
        assert look(service, "size")["rows"] == [["big", 2], ["small", 1]]
        sql = service.source.pinot.queries[-1].sql
        assert f'SELECT "{column}", COUNT(*) AS "row count"' in sql


def test_a_stored_value_that_the_model_does_not_list_exists():
    service = small({"web": 3, "tv": 4}, NAME | {"values": ["web", "ios"]})
    assert look(service, "name")["rows"] == [["tv", 4], ["web", 3]]
    answer = look(service, "name", values=["tv"])
    assert answer["rows"] == [["tv", "exact", "tv", 4]]


# Lookups of many or long values.


@pytest.fixture(scope="module")
def many():
    """Serve a dimension with more values than the layer compares one by one."""
    names = [f"shop {n:05d}" for n in range(10_500)]
    return small(dict.fromkeys([*names, "zurich", "shop zebra", "Oslo"], 1))


def test_the_first_of_very_many_values_are_listed(many):
    answer = look(many, "name", limit=200)
    assert answer["status"] == "truncated"
    assert len(answer["rows"]) == 200
    assert look(many, "name", search="shop 0123")["rows"] == [
        [f"shop 0123{n}", 1] for n in range(10)
    ]


def test_similar_values_are_found_among_very_many(many):
    assert look(many, "name", values=["Zurihc"])["rows"] == [
        ["Zurihc", "not found", None, None],
        ["Zurihc", "similar", "zurich", 1],
    ]


def test_a_value_among_very_many_may_have_similar_ones_that_were_not_found(many):
    asked = ask(many, "event_count", filters={"name": ["Kurich"]})
    [item] = asked["clarification"]["open_items"]
    assert "so similar ones may exist. Ask the user" in item["question"]
    found = look(many, "name", values=["Kurich"])
    assert "Not all stored values were compared with 'Kurich'" in notes(found)


def test_a_common_start_does_not_hide_similar_values(many):
    answer = look(many, "name", values=["shop zebr"])
    assert ["shop zebr", "similar", "shop zebra", 1] in answer["rows"]


def test_similar_values_are_found_if_the_broker_lowers_a_limit():
    pinot = FakePinot(lowers_limit_to=100)
    names = [f"shop {n}" for n in range(200)]
    service = small(dict.fromkeys([*names, "zurich"], 1), pinot=pinot)
    answer = look(service, "name", values=["zurihc"])
    assert ["zurihc", "similar", "zurich", 1] in answer["rows"]


def test_similar_values_are_only_looked_for_for_a_while(monkeypatch):
    """It is all computing, so the other requests would have to wait."""
    hand = [1000.0]

    def slowly(text, choices, limit=5):
        hand[0] += 0.75 * len(choices)
        return closest(text, choices, limit)

    monkeypatch.setattr("time.monotonic", lambda: hand[0])
    monkeypatch.setattr("mcp_pinot.semantic.source.closest", slowly)
    rows = [{"name": name, "code": name} for name in ("Berlin", "Oslo")]
    code = {"id": "code", "column": "code", "lookup": True}
    service = small(rows, NAME, code, columns={"name": "STRING", "code": "STRING"})
    filters = [
        {"dimension": "name", "values": ["Berlim", "Rome"]},
        {"dimension": "code", "values": ["Olso"]},
    ]
    for _ in range(2):
        answer = ask(service, "event_count", filters=filters)
        first, second, third = answer["clarification"]["open_items"]
        assert first["choices"] == [{"value": "Berlin"}]
        assert "Nothing stored looks like it. Ask the user." in second["question"]
        assert "Not all stored values were compared with it" in third["question"]
        assert "choices" not in third
    asked = [query.sql for query in service.source.pinot.queries]
    assert not any("code" in sql and "WHERE" not in sql for sql in asked)


def test_an_unknown_value_is_known_without_a_look_at_the_whole_table():
    service = small({"Berlin": 3, "Oslo": 2})

    def time_out(sql, payload):
        if sql.startswith("SELECT DISTINCT") and "WHERE" not in sql:
            payload["exceptions"] = [{"errorCode": 250, "message": "Too slow"}]

    service.source.pinot.tamper = time_out
    asked = ask(service, "event_count", filters={"name": ["Berlim"]})
    [item] = asked["clarification"]["open_items"]
    assert item["code"] == "VALUE_NOT_FOUND"
    assert "Not all stored values were compared with it" in item["question"]
    found = look(service, "name", values=["Oslo", "Berlim"])
    assert found["rows"] == [
        ["Oslo", "exact", "Oslo", 2],
        ["Berlim", "not found", None, None],
    ]
    assert "Not all stored values were compared with 'Berlim'" in notes(found)


@pytest.mark.parametrize(
    ("kind", "request_", "advice", "instead"),
    [
        (str, {}, "search", {"search": "1001"}),
        (str, {"search": "100"}, "a longer search", {"search": "1001"}),
        (int, {}, "values to check some of them", {"values": ["10011"]}),
    ],
)
@pytest.mark.parametrize(
    ("more", "or_time"),
    [({}, ", or a shorter time"), ({"dataset": {"table": "events"}}, "")],
    ids=["with a time column", "without one"],
)
def test_too_many_values_to_count_come_with_advice_that_works(
    kind, request_, advice, instead, more, or_time
):
    rows = [{"name": kind(10_000 + n)} for n in range(30)]
    columns = {"name": {str: "STRING", int: "INT"}[kind]}
    service = small(rows, columns=columns, policy={"max_groups": 10}, **more)
    answer = look(service, "name", **request_)
    assert codes(answer) == ["GROUP_BUDGET_EXCEEDED"]
    [reason] = answer["refusal"]["reasons"]
    assert reason["message"].endswith(f"to count them all. Use {advice}{or_time}.")
    assert look(service, "name", **instead)["status"] == "complete"


@pytest.mark.parametrize(
    ("error", "verdict"),
    [(250, "INCOMPLETE CHECK_TIMEOUT"), (190, "REFUSED STALE_MODEL")],
)
def test_a_lookup_that_pinot_did_not_finish_has_no_rows(error, verdict):
    service = small({"Oslo": 2})

    def fail(sql, payload):
        if "EXPLAIN" not in sql:
            payload["exceptions"] = [{"errorCode": error, "message": "No answer"}]

    service.source.pinot.tamper = fail
    for request in ({}, {"values": ["Oslo"]}, {"search": "osl"}):
        answer = look(service, "name", **request)
        assert answer["verdict"].startswith(verdict)
        assert "rows" not in answer


@pytest.mark.parametrize(
    ("part", "request_"),
    [("COUNT(*) DESC", {}), ('"level" = 3', {"values": ["3"]})],
    ids=["a list", "a value"],
)
def test_a_count_that_pinot_did_not_finish_has_no_rows(part, request_):
    level = {"id": "level", "column": "level", "values": [1, 2]}
    service = small([{"level": 1}], level, columns={"level": "INT"})

    def time_out(sql, payload):
        if part in sql and '"ts"' in sql and "EXPLAIN" not in sql:
            payload["exceptions"] = [{"errorCode": 250, "message": "Too slow"}]

    service.source.pinot.tamper = time_out
    answers = [look(service, "level", **request_)]
    if request_:
        answers += [ask(service, "event_count", filters={"level": ["3"]})]
    for answer in answers:
        assert answer["verdict"].startswith("INCOMPLETE TIMEOUT")
        assert "rows" not in answer


@pytest.mark.parametrize("values", [None, [1, 3]], ids=["no list", "a list"])
def test_a_value_that_could_not_be_looked_for_everywhere_is_not_said_to_exist(values):
    level = {"id": "level", "column": "level", "lookup": True} | (
        {"values": values} if values else {}
    )
    service = small([{"level": 1}], level, columns={"level": "INT"})

    def time_out(sql, payload):
        if '"level" = 3' in sql and '"ts"' not in sql:
            payload["exceptions"] = [{"errorCode": 250, "message": "Too slow"}]

    service.source.pinot.tamper = time_out
    answer = look(service, "level", values=["1", "3"])
    how = "exact" if values else "unchecked"
    assert answer["rows"] == [["1", "exact", 1, 1], ["3", how, 3, 0]]
    verdict = "COMPLETE. 1 of 2 values exist. 1 could not be checked."
    assert answer["verdict"] == verdict
    assert "No row in this range has 3. It could not be checked" in notes(answer)
    asked = ask(service, "event_count", filters={"level": ["3"]})
    assert asked["rows"] == [[0]]


def test_a_list_of_values_in_another_form_is_not_used():
    service = small({"Oslo": 2})

    def widen(sql, payload):
        if "DISTINCT" in sql:
            rows = [[*row, 1] for row in payload["resultTable"]["rows"]]
            schema = {
                "columnNames": ["name", "n"],
                "columnDataTypes": ["STRING", "INT"],
            }
            payload["resultTable"] = {"dataSchema": schema, "rows": rows}

    service.source.pinot.tamper = widen
    answer = ask(service, "event_count", filters={"name": ["Oslo"]})
    assert answer["incomplete"]["code"] == "UNVERIFIABLE_RESPONSE"
    assert "rows" not in answer


def swap_the_columns(names, types, rows):
    for items in (names, types, *rows):
        items.reverse()


def lose_the_counts(names, types, rows):
    for items in (names, types, *rows):
        items.pop()


def empty_a_count(names, types, rows):
    rows[0][-1] = None


def split_a_row(names, types, rows):
    types[-1] = "DOUBLE"
    rows[0][-1] = 1.5


def repeat_the_rows(names, types, rows):
    rows += [[*row] for row in rows]


@pytest.mark.parametrize(
    "change",
    [swap_the_columns, lose_the_counts, empty_a_count, split_a_row, repeat_the_rows],
)
def test_counts_of_values_in_another_form_are_not_shown(change):
    service = small({"Oslo": 2, "Rome": 1})

    def spoil(sql, payload):
        if "GROUP BY" in sql and "EXPLAIN" not in sql:
            answer = payload["resultTable"]
            schema = answer["dataSchema"]
            change(schema["columnNames"], schema["columnDataTypes"], answer["rows"])

    service.source.pinot.tamper = spoil
    answer = look(service, "name")
    assert answer["incomplete"]["code"] == "UNVERIFIABLE_RESPONSE"
    assert "rows" not in answer


def test_a_list_that_the_broker_cuts_is_not_complete():
    names = dict.fromkeys([f"shop {n}" for n in range(150)], 1)
    service = small(names, pinot=FakePinot(lowers_limit_to=100))
    assert look(service, "name", limit=200)["status"] == "truncated"


def tagged(others, **more):
    """Serve a column with several values per row.

    As in Pinot, a grouped query also returns the other values of the rows it finds.
    """
    kind = {"dataType": "STRING", "singleValueField": False}
    service = small({"zebu": 2}, columns={"name": kind}, **more)

    def add(sql, payload):
        if "GROUP BY" in sql and "EXPLAIN" not in sql:
            rows = [*others, *payload["resultTable"]["rows"]]
            payload["resultTable"]["rows"] = rows[: int(sql.split()[-1])]

    service.source.pinot.tamper = add
    return service


def test_other_values_of_the_same_rows_are_left_out():
    service = tagged([["ox", 5], ["zebra", 3]])
    assert look(service, "name", search="zeb")["rows"] == [["zebra", 3], ["zebu", 2]]
    assert look(service, "name", values=["zebu"])["rows"] == [
        ["zebu", "exact", "zebu", 2]
    ]
    [entry] = describe(service)["dataset"]["dimensions"]
    assert entry["several_per_row"] is True


def test_a_search_counts_all_rows_of_a_value_that_came_with_another():
    # Three rows have Straße, but Pinot finds only the one that also has Strasse.
    service, counts = tagged([]), []

    def answer(sql, payload):
        if "GROUP BY" in sql and "EXPLAIN" not in sql:
            counts.append(1 if "LIKE" in sql else 3)
            rows = [["Straße", counts[-1]], ["Strasse", 1], ["Road", counts[-1]]]
            payload["resultTable"]["rows"] = rows

    service.source.pinot.tamper = answer
    found = look(service, "name", search="strass")
    assert found["rows"] == [["Straße", 3], ["Strasse", 1]]
    assert found["status"] == "complete"
    assert counts == [1, 3]
    # Pinot finds every row with a value that is written like the search.
    assert look(service, "name", search="road")["rows"] == [["Road", 1]]
    assert counts == [1, 3, 1]


@pytest.mark.parametrize(
    ("request_", "untrue"),
    [({"values": ["zebu"]}, [["zebu", "exact", "zebu", 0]]), ({"search": "zeb"}, [])],
)
def test_many_other_values_of_the_same_rows_hide_none(request_, untrue):
    service = tagged([[f"tag {n}", 3] for n in range(60)], policy={"max_groups": 50})
    answer = look(service, "name", **request_)
    assert (answer["status"], answer["rows"]) != ("complete", untrue)


def test_the_verdict_says_if_rows_with_long_values_are_cut():
    names = [f"{'long ' * 48}{n}" for n in range(50)]
    answer = look(small(dict.fromkeys(names, 1)), "name", values=names)
    assert len(answer["rows"]) < 50
    assert answer["status"] == "truncated"
    assert "COMPLETE" not in answer["verdict"]


def test_the_next_step_of_a_long_list_can_be_taken(many):
    step = look(many, "name", limit=200)["next_step"]
    assert "dimensions" not in step
    assert "search" in step


def test_a_list_is_not_complete_if_a_search_skipped_a_value():
    service = small({"\u0130stanbul": 3, "Istres": 2, "istria": 1})
    answer = look(service, "name", search="ist", limit=1)
    assert answer["status"] == "truncated"


def test_a_refused_value_is_named_by_its_place(service):
    answer = look(service, "level", values=["1", "1", "x"])
    assert "values[2]" in answer["refusal"]["reasons"][0]["message"]


# Values in filters.


@pytest.mark.parametrize(
    ("dimension", "value", "stored", "said"),
    [
        ("country", "US", ["US"], ""),
        ("country", "de", ["DE"], "'de' was read as 'DE'"),
        ("country", "england", ["GB"], "'england' stands for GB"),
        ("country", "Null", [None], "'Null' stands for the rows without a value"),
        ("platform", "WEB", ["web"], "'WEB' was read as 'web'"),
        ("platform", "Mobile", ["ios", "android"], "stands for ios, android"),
        ("platform", "unknown", [None], "'unknown' stands for the rows without a"),
        ("city", "City_07", ["city_07"], "'City_07' was read as 'city_07'"),
    ],
)
def test_a_filter_takes_a_value_as_it_is_stored(
    service, dimension, value, stored, said
):
    answer = ask(service, "event_count", filters={dimension: [value]})
    assert answer["rows"] == [[number_of(**{dimension: stored})]]
    assert said in " ".join(answer.get("assumptions", []))
    assert ("assumptions" in answer) is bool(said)


def test_a_filter_says_that_other_spellings_are_left_out(service):
    answer = ask(service, "event_count", filters={"country": ["US"]})
    assert "other spellings of 'US', such as 'us'" in notes(answer)
    both = ask(service, "event_count", filters={"country": ["US", "us", "DE"]})
    assert both["rows"] == [[number_of(country=["US", "us", "DE"])]]


@pytest.mark.parametrize("listed", [None, ["DE"], ["US", "DE"], ["US", "us", "DE"]])
def test_a_list_in_the_model_hides_no_spelling(listed):
    dimension = NAME | ({"values": listed} if listed else {})
    service = small({"US": 5, "us": 3, "DE": 2}, dimension)
    answer = ask(service, "event_count", filters={"name": ["us"]})
    assert answer["rows"] == [[3]]
    assert "other spellings of 'us', such as 'US'" in notes(answer)
    is_new = listed is not None and "us" not in listed
    assert ("The model doesn't list us" in notes(answer)) == is_new
    assert look(service, "name", values=["us"])["rows"] == [
        ["us", "exact", "us", 3],
        ["us", "other spelling", "US", 5],
    ]
    answer = ask(service, "event_count", filters={"name": ["Us"]})
    assert codes(answer) == ["AMBIGUOUS_VALUE"]


@pytest.mark.parametrize("op", ["ne", "not_in"])
def test_a_notice_is_right_if_a_spelling_is_left_out(service, op):
    filters = [{"dimension": "country", "op": op, "values": ["us"]}]
    answer = ask(service, "event_count", filters=filters)
    assert answer["rows"] == [[len(WEEK_ROWS) - number_of(country=["us"])]]
    assert "'US'" in notes(answer)
    assert "not included" not in notes(answer)


def test_all_that_a_name_stands_for_can_be_left_out(service):
    filters = [{"dimension": "platform", "op": "not_in", "values": ["mobile", "null"]}]
    answer = ask(service, "event_count", filters=filters)
    assert answer["rows"] == [[number_of(platform=["web"])]]


@pytest.mark.parametrize("values", [["null", "DE"], ["DE", "null"]])
def test_rows_without_a_value_can_be_asked_for_next_to_values(service, values):
    answer = ask(service, "event_count", filters={"country": values})
    assert answer["rows"] == [[number_of(country=[None, "DE"])]]


def test_a_value_with_two_spellings_is_asked_about(service):
    answer = ask(service, "event_count", filters={"country": ["DE", "Us"]})
    assert codes(answer) == ["AMBIGUOUS_VALUE"]
    [item] = answer["clarification"]["open_items"]
    assert item["field"] == "filters[0].values[1]"
    assert [choice["value"] for choice in item["choices"]] == ["US", "us"]
    counts = [send(service, call)["rows"] for call in answer["follow_ups"]]
    assert counts == [[[number_of(country=["DE", name])]] for name in ("US", "us")]


@pytest.mark.parametrize(
    ("dimension", "choices", "says"),
    [
        (NAME, ["Berlin", "Bern"], "Is one of these meant?"),
        (
            {"id": "name", "column": "name", "values": ["Oslo", "Berlin"]},
            ["Berlin"],
            "Is one of these meant?",
        ),
        ({"id": "name", "column": "name"}, [], "Ask the user for the spelling"),
    ],
)
def test_a_value_that_is_not_stored_is_asked_about(dimension, choices, says):
    service = small({"Bern": 1, "Berlin": 2, "Oslo": 3}, dimension)
    answer = ask(service, "event_count", filters={"name": ["Oslo", "Berln"]})
    assert codes(answer) == ["VALUE_NOT_FOUND"]
    assert "rows" not in answer
    [item] = answer["clarification"]["open_items"]
    assert item["field"] == "filters[0].values[1]"
    assert says in item["question"]
    assert [choice["value"] for choice in item.get("choices", [])] == choices
    if choices:
        assert send(service, answer["follow_ups"][0])["rows"] == [[5]]


@pytest.mark.parametrize(
    ("lookup", "value", "choices", "advice"),
    [
        (True, "San Francisco", ["SAN"], "Is one of these meant?"),
        (True, "Texas", [], "Ask the user, unless this tells you how to write it."),
        (False, "Texas", [], "Ask the user, unless this tells you how to write it."),
    ],
)
def test_a_question_about_a_value_says_what_the_dimension_holds(
    lookup, value, choices, advice
):
    more = {"lookup": lookup, "description": "Code of the airport."}
    service = small({"SAN": 1, "SFO": 2}, NAME | more)
    answer = ask(service, "event_count", filters={"name": [value]})
    [item] = answer["clarification"]["open_items"]
    assert item["question"] == (
        f"name has no value '{value}'. Its description: Code of the airport. {advice}"
    )
    assert [choice["value"] for choice in item.get("choices", [])] == choices


def test_a_code_is_offered_with_its_name():
    names = {"any": ["A", "B"], "airline": "A", "carrier": "A", "weather": "B"}
    dimension = NAME | {"values": ["A", "B", "C"], "value_aliases": names}
    service = small({"A": 1, "B": 2}, dimension)
    answer = ask(service, "event_count", filters={"name": ["storm"]})
    [item] = answer["clarification"]["open_items"]
    assert item["choices"] == [
        {"value": "A", "description": "airline"},
        {"value": "B", "description": "weather"},
        {"value": "C"},
    ]


def explained(answer, name):
    """List what the notices of an answer say about the values of a dimension."""
    return [text for text in answer["notices"] if text.startswith(f"{name}: ")]


@pytest.mark.parametrize(
    ("value", "names", "note"),
    [
        ("DL", ["Delta", "Delta Air Lines"], "DL is Delta."),
        ("W", ["WEST"], "W is WEST."),
        ("200", ["ok"], "200 is ok."),
        ("m", ["male"], "m is male."),
        ("", ["blank"], "'' is blank."),
        ("US", ["USA", "United States"], "US is United States."),
        ("US", ["USA"], ""),
        ("web", ["browser"], ""),
        ("GERMANY", ["DE"], ""),
    ],
)
def test_an_answer_explains_the_codes_in_it(value, names, note):
    aliases = dict.fromkeys(names, value)
    service = small({value: 2, "rest": 1}, NAME | {"value_aliases": aliases})
    expected = [f"name: {note}"] if note else []
    for answer in (
        ask(service, "event_count", dimensions=["name"]),
        look(service, "name"),
        look(service, "name", values=["rest", value]),
    ):
        assert explained(answer, "name") == expected
    for answer in (
        ask(service, "event_count", filters={"name": [value]}),
        look(service, "name", values=["rest", names[0]]),
        look(service, "name", search="rest"),
    ):
        assert explained(answer, "name") == []


@pytest.mark.parametrize(
    ("homes", "works", "left_out"),
    [(20, 0, []), (17, 3, []), (21, 0, [1]), (17, 4, [7]), (11, 11, [1, 1])],
)
def test_an_answer_explains_up_to_twenty_codes(homes, works, left_out):
    stored = {
        "home": [f"H{number}" for number in range(homes)],
        "work": [f"W{number}" for number in range(works)],
    }
    dimensions = [
        {
            "id": name,
            "column": name,
            "value_aliases": {f"city {code}": code for code in codes},
        }
        for name, codes in stored.items()
    ]
    rows = [{name: code} for name, codes in stored.items() for code in codes]
    service = small(rows, *dimensions, columns=dict.fromkeys(stored, "STRING"))
    answer = ask(service, "event_count", dimensions=[*stored])
    [note] = explained(answer, "home")
    assert note.startswith("home: H0 is city H0, H1 is city H1, ")
    assert note.count(" is city ") == homes + works - sum(left_out)
    assert [int(count) for count in re.findall(r"and (\d+) more", note)] == left_out


def test_a_number_that_the_model_does_not_list_is_asked_about():
    level = {"id": "level", "column": "level", "values": [1, 2]}
    service = small([{"level": 1}], level, columns={"level": "INT"})
    answer = ask(service, "event_count", filters={"level": [1, 9]})
    assert codes(answer) == ["VALUE_NOT_FOUND"]
    assert "'9'" in answer["clarification"]["open_items"][0]["question"]
    assert send(service, answer["follow_ups"][0])["rows"] == [[1]]


def test_a_few_known_values_are_all_offered():
    service = small({"web": 1}, NAME | {"values": ["web", "ios"]})
    answer = ask(service, "event_count", filters={"name": ["fridge"]})
    [item] = answer["clarification"]["open_items"]
    assert [choice["value"] for choice in item["choices"]] == ["web", "ios"]


def test_a_name_that_looks_like_the_value_is_offered():
    service = small({"FL": 2, "DL": 1}, NAME | {"value_aliases": {"Tranquil": "FL"}})
    answer = ask(service, "event_count", filters={"name": ["Tranqil"]})
    [call] = answer["follow_ups"]
    assert "Tranquil" in call["why"]
    assert send(service, call)["rows"] == [[2]]


def test_every_value_that_is_not_stored_is_named():
    service = small({"Oslo": 1})
    unknown = [f"town {n}" for n in range(15)]
    answer = ask(service, "event_count", filters={"name": ["Oslo", *unknown]})
    items = answer["clarification"]["open_items"]
    assert {item["code"] for item in items} == {"VALUE_NOT_FOUND"}
    text = " ".join(item["question"] for item in items)
    assert all(f"'{name}'" in text for name in unknown)
    assert "Oslo" not in text


def test_a_number_that_the_model_does_not_list_is_used_if_it_is_stored():
    dimension = {"id": "level", "column": "level", "values": [1, 2]}
    rows = [{"level": level} for level in (1, 3, 3)]
    service = small(rows, dimension, columns={"level": "INT"})
    answer = ask(service, "event_count", filters={"level": [1, 3]})
    assert answer["rows"] == [[3]]
    assert "doesn't list 3 as a value of level, but there are rows" in notes(answer)


def test_a_filter_for_more_values_than_fit_is_repeated_as_it_was_sent():
    # Each shop is stored in upper and in lower case, and has one name.
    names = {f"no. {n}": [f"shop {n}", f"SHOP {n}"] for n in range(300)}
    stored = [spelling for spellings in names.values() for spelling in spellings]
    service = small(dict.fromkeys(stored, 1), NAME | {"value_aliases": names})
    answer = ask(service, "event_count", filters={"name": [*names]})
    assert answer["rows"] == [[600]]
    [sent] = answer["request"]["filters"]
    assert sent["values"] == [*names]


@pytest.mark.parametrize(
    ("target", "count", "said"),
    [
        ("Oslo", 2, ""),
        ("Rome", 0, "No row has Rome."),
        # The text null can't be asked for in any other way.
        ("null", 3, ""),
    ],
)
def test_another_name_means_the_same_in_the_request_of_its_answer(target, count, said):
    kind = {"dataType": "STRING", "defaultNullValue": ""}
    dimension = NAME | {"value_aliases": {"The Capital": target}}
    service = small({"Oslo": 2, "null": 3, None: 4}, dimension, columns={"name": kind})
    first = ask(service, "event_count", filters={"name": ["The Capital"]})
    again = ask(service, **first["request"])
    assert first["rows"] == again["rows"] == [[count]]
    assert said in notes(first) and said in notes(again)


def test_a_value_that_is_too_long_for_a_filter_is_repeated_as_it_was_sent():
    page = "x" * 1025
    service = small({page: 2}, NAME | {"value_aliases": {"home": page}})
    answer = ask(service, "event_count", filters={"name": ["home"]})
    assert answer["rows"] == [[2]]
    [sent] = answer["request"]["filters"]
    assert sent["values"] == ["home"]


def test_a_long_value_can_be_used_in_every_way():
    page = "https://www.example.com/" + "a-long-path/" * 83
    service = small({page: 2, "Oslo": 1})
    assert look(service, "name", values=[page])["rows"] == [[page, "exact", page, 2]]
    assert look(service, "name", search=page[:-1])["rows"] == [[page, 2]]
    answer = ask(service, "event_count", filters={"name": [page.replace("com", "org")]})
    [call] = answer["follow_ups"]
    assert send(service, call)["rows"] == [[2]]


def test_a_value_that_is_too_long_for_a_filter_is_not_offered_in_one():
    service = small({"x" * 1010: 2, "x" * 1025: 1})
    answer = ask(service, "event_count", filters={"name": ["x" * 1000]})
    [item] = answer["clarification"]["open_items"]
    assert sorted(len(choice["value"]) for choice in item["choices"]) == [1010, 1025]
    [call] = answer["follow_ups"]
    assert send(service, call)["rows"] == [[2]]


def test_hundreds_of_values_fit_into_a_filter():
    names = [f"shop {n:04d}" for n in range(1007)]
    service = small(dict.fromkeys(names, 1))
    parts = [names[:500], names[500:1000]]
    for part in parts:
        answer = ask(service, "event_count", filters={"name": part})
        assert answer["rows"] == [[500]]
    filters = [{"dimension": "name", "op": "not_in", "values": part} for part in parts]
    assert ask(service, "event_count", filters=filters)["rows"] == [[7]]


def test_the_case_of_many_values_does_not_matter():
    names = [f"shop {n}" for n in range(25)]
    service = small(dict.fromkeys(names, 1))
    answer = ask(service, "event_count", filters={"name": [*map(str.upper, names)]})
    assert codes(answer) == []
    assert answer["rows"] == [[25]]


def test_a_name_that_is_also_stored_is_the_stored_value():
    dimension = NAME | {"value_aliases": {"France": "FR"}}
    service = small({"France": 2, "FR": 3}, dimension)
    answer = ask(service, "event_count", filters={"name": ["france"]})
    assert answer["rows"] == [[2]]
    assert "is a stored value of name" in notes(answer)
    answer = look(service, "name", values=["France", "FR"])
    assert [row[1:] for row in answer["rows"]] == [
        ["exact", "France", 2],
        ["exact", "FR", 3],
    ]


def test_a_name_may_be_the_value_in_another_case():
    service = small({"web": 2, "ios": 1}, NAME | {"value_aliases": {"Web": "web"}})
    answer = ask(service, "event_count", filters={"name": ["WEB"]})
    assert answer["rows"] == [[2]]
    assert "stored value" not in notes(answer)


@pytest.mark.parametrize("default", ["null", ""])
@pytest.mark.parametrize("parts", [{}, {"values": ["Oslo", "NULL"]}])
@pytest.mark.parametrize(
    ("asked", "count", "stored"),
    [("null", 2, None), ("NULL", 3, "NULL"), ("Null", 3, "NULL"), ("Oslo", 1, "Oslo")],
)
def test_null_is_no_text_but_any_other_spelling_of_it_can_be_one(
    default, parts, asked, count, stored
):
    kind = {"dataType": "STRING", "defaultNullValue": default}
    names = {"NULL": 3, None: 2, "Oslo": 1}
    service = small(names, NAME | parts, columns={"name": kind})
    answer = ask(service, "event_count", filters={"name": [asked]})
    assert answer["rows"] == [[count]]
    assert ("has the text 'NULL' as a value" in notes(answer)) == (stored == "NULL")
    assert ask(service, **answer["request"])["rows"] == answer["rows"]
    [row] = look(service, "name", values=[asked])["rows"]
    assert row[2:] == [stored, count]


def test_a_text_is_asked_about_if_null_has_several_other_spellings():
    service = small({"NULL": 3, "nUlL": 1, None: 2})
    answer = ask(service, "event_count", filters={"name": ["Null"]})
    assert codes(answer) == ["AMBIGUOUS_VALUE"]
    counts = [send(service, call)["rows"] for call in answer["follow_ups"]]
    assert counts == [[[3]], [[1]]]


@pytest.mark.parametrize(
    ("asked", "is_answered"), [("NULL", True), ("null", False), ("nUlL", False)]
)
def test_null_can_be_a_text_where_nothing_tells_a_missing_value(asked, is_answered):
    kind = {"dataType": "STRING", "defaultNullValue": ""}
    names = {"NULL": 3, None: 2} if is_answered else {"Oslo": 1, None: 2}
    service = small(names, columns={"name": kind}, nulls=False)
    answer = ask(service, "event_count", filters={"name": [asked]})
    assert (answer.get("rows") == [[3]]) == is_answered
    assert "write null" not in notes(answer)
    assert ("can't be told from" in str(answer.get("refusal"))) != is_answered


@pytest.mark.parametrize(
    ("label", "asked", "count"),
    [
        # Rows that have this text are other rows than those without a value.
        (None, "n/a", 3),
        (None, "null", 5),
        ("(none)", "n/a", 3),
        ("(none)", "(none)", 5),
        # Unless the owner gives both of them the same name.
        ("N/A", "n/a", 8),
        ("N/A", "null", 5),
    ],
)
def test_a_label_may_look_like_the_text_for_missing_values(label, asked, count):
    kind = {"dataType": "STRING", "defaultNullValue": "n/a"}
    dimension = NAME | ({"null_label": label} if label else {})
    service = small({"n/a": 3, None: 5}, dimension, columns={"name": kind})
    answer = ask(service, "event_count", filters={"name": [asked]})
    assert answer["rows"] == [[count]]


def test_a_value_from_another_time_counts_as_zero_and_is_no_question():
    old = {"name": "Oslo", "ts": NOON - 30 * DAY}
    service = small([old, {"name": "Rome"}])
    answer = ask(service, "event_count", filters={"name": ["Oslo"]})
    assert answer["rows"] == [[0]]
    assert "No row matches" in notes(answer)


def test_a_value_from_another_time_is_not_read_as_another_spelling():
    old = {"name": "US", "ts": NOON - 30 * DAY}
    service = small([old, {"name": "us"}])
    answer = ask(service, "event_count", filters={"name": ["US"]})
    assert answer["rows"] == [[0]]
    assert "other spellings of 'US', such as 'us'" in notes(answer)


@pytest.mark.parametrize(
    "value", ["7", "007", "1e3", "true", "", "Côte d'Ivoire", "a\\b", '"', "50%", "_"]
)
def test_a_text_counts_only_as_itself(value):
    stored = ["7", "007", "7.0", "1e3", "1000", "true", "TRUE!", "", "Côte d'Ivoire"]
    stored += ["a\\b", "ab", '"', "'", "50%", "50", "500", "_", "-", "%"]
    service = small(dict(zip(stored, range(1, 20), strict=True)))
    answer = ask(service, "event_count", filters={"name": [value]})
    assert answer["rows"] == [[stored.index(value) + 1]]
    assert "assumptions" not in answer


@pytest.mark.parametrize(
    ("stored", "asked"),
    [
        ("Côte d'Ivoire", "CÔTE D'IVOIRE"),
        ("50% off", "50% OFF"),
        ("a_b", "A_B"),
        ("Up 50%", "UP 50%"),
        ("a\\b", "A\\B"),
    ],
)
def test_the_case_of_a_text_with_marks_does_not_matter(stored, asked):
    service = small({stored: 3, "axb": 1})
    answer = ask(service, "event_count", filters={"name": [asked]})
    assert answer.get("rows") == [[3]]


def test_numbers_are_taken_for_texts_and_texts_for_numbers():
    rows = [{"name": "7", "level": 1}] * 2 + [{"name": "x", "level": 7}]
    kinds = {"name": "STRING", "level": "INT"}
    level = {"id": "level", "column": "level"}
    service = small(rows, NAME, level, columns=kinds)
    assert ask(service, "event_count", filters={"name": 7})["rows"] == [[2]]
    assert ask(service, "event_count", filters={"level": "7"})["rows"] == [[1]]
    answer = ask(service, "event_count", filters={"level": ["7.5"]})
    assert codes(answer) == ["PARAMETER_INVALID"]


def test_a_number_that_is_not_stored_is_no_mistake(service):
    # Nobody can tell a wrong number from one that no row has now.
    answer = ask(service, "event_count", filters={"level": [99]})
    assert (answer["status"], answer["rows"]) == ("complete", [[0]])
    assert "No row matches" in notes(answer)


@pytest.mark.parametrize(
    ("columns", "metrics", "default"),
    [
        *DEFAULTS[:2],
        DEFAULTS[2],
    ],
)
def test_a_filter_on_the_default_leaves_out_rows_without_a_value(
    columns, metrics, default
):
    rows = [{"flag": default}] * 2 + [{"flag": None}] * 4
    flag = {"id": "flag", "column": "flag"}
    service = small(rows, flag, columns=columns, metrics=metrics)
    assert ask(service, "event_count", filters={"flag": [default]})["rows"] == [[2]]
    assert ask(service, "event_count", filters={"flag": ["null"]})["rows"] == [[4]]


@pytest.mark.parametrize(("columns", "metrics", "default"), DEFAULTS)
def test_without_null_vectors_nobody_can_ask_for_missing_values(
    columns, metrics, default
):
    rows = [{"flag": default}] * 2 + [{"flag": None}] * 4
    flag = {"id": "flag", "column": "flag"}
    service = small(rows, flag, columns=columns, metrics=metrics, nulls=False)
    answer = ask(service, "event_count", filters={"flag": [default]})
    assert answer["rows"] == [[6]]
    assert "stores a missing value as" in notes(answer)
    for refused in (
        ask(service, "event_count", filters={"flag": ["null"]}),
        look(service, "flag", values=["null"]),
    ):
        assert codes(refused) == ["PARAMETER_INVALID"]


def test_a_name_for_a_value_that_no_row_has_is_no_question():
    dimension = NAME | {"value_aliases": {"Scotland": "SC", "Wales": "WA"}}
    service = small({"WA": 2}, dimension)
    answer = ask(service, "event_count", filters={"name": ["Scotland", "Wales"]})
    assert answer["rows"] == [[2]]
    assert "No row has SC" in notes(answer)


@pytest.mark.parametrize(
    ("stored", "targets"),
    [
        ({"WA": 2}, "SC"),
        ({"sc": 5, "WA": 2}, ["SC", "WA"]),
    ],
)
def test_a_name_says_which_of_its_values_no_row_has(stored, targets):
    service = small(stored, NAME | {"value_aliases": {"Britain": targets}})
    answer = ask(service, "event_count", filters={"name": ["Britain"]})
    assert "No row has SC" in notes(answer)


def test_more_spellings_than_can_be_listed_are_not_checked():
    service = small({"Oslo": 2})
    service.source.pinot.tamper = lambda sql, payload: (
        payload["resultTable"].update(rows=[[f"town {n}"] for n in range(10_001)])
        if "DISTINCT" in sql
        else None
    )
    answer = ask(service, "event_count", filters={"name": ["Oslo"]})
    assert answer["rows"] == [[2]]
    assert "too many values to check" in notes(answer)
    listed = small({"Oslo": 2}, NAME | {"values": ["Rome"]})
    listed.source.pinot.tamper = service.source.pinot.tamper
    answer = ask(listed, "event_count", filters={"name": ["Oslo"]})
    assert "too many values to check" in notes(answer)
    assert "there are rows with it" not in notes(answer)


def test_a_value_can_be_checked_on_a_broker_that_refuses_high_limits():
    service = small({"Oslo": 2})

    def refuse(sql, payload):
        limit = int(sql.split()[-1])
        if limit > 5000:
            text = f"Value for 'LIMIT' ({limit}) exceeds maximum allowed value of 5000"
            payload["exceptions"] = [{"errorCode": 150, "message": text}]

    service.source.pinot.tamper = refuse
    assert ask(service, "event_count", dimensions=["name"])["rows"] == [["Oslo", 2]]
    answer = ask(service, "event_count", filters={"name": ["Oslo"]})
    assert answer.get("rows") == [[2]]


def test_a_slow_look_at_the_whole_table_is_no_reason_for_a_shorter_range():
    service = small({"Oslo": 2})

    def time_out(sql, payload):
        if "DISTINCT" in sql and '"ts"' not in sql:
            payload["exceptions"] = [{"errorCode": 250, "message": "Too slow"}]

    service.source.pinot.tamper = time_out
    assert ask(service, "event_count", filters={"name": ["Oslo"]})["rows"] == [[2]]
    answer = ask(service, "event_count", filters={"name": ["Oslo", "Paris"]})
    assert answer["status"] == "complete" or "shorter range" not in answer["next_step"]


def test_the_values_in_the_time_are_read_before_all_others():
    old = {"name": "Oslo", "ts": NOON - 30 * DAY}
    service = small([old, {"name": "Rome"}])
    ask(service, "event_count", filters={"name": ["Rome"]})
    lists = [q.sql for q in service.source.pinot.queries if "DISTINCT" in q.sql]
    assert len(lists) == 1
    assert '"ts" >=' in lists[0]


@pytest.mark.parametrize(
    ("op", "keep"),
    [
        ("gt", lambda level: level > 2),
        ("gte", lambda level: level >= 2),
        ("lt", lambda level: level < 2),
        ("lte", lambda level: level <= 2),
    ],
)
def test_a_range_of_numbers_leaves_out_rows_without_one(service, op, keep):
    levels = [row["level"] for row in WEEK_ROWS if row["level"] is not None]
    filters = [{"dimension": "level", "op": op, "values": ["2"]}]
    answer = ask(service, "event_count", filters=filters)
    assert 0 < len(levels) < len(WEEK_ROWS)
    assert answer["rows"] == [[sum(map(keep, levels))]]


@pytest.mark.parametrize(
    ("dimension", "values", "says"),
    [
        ("country", ["DE"], "country holds text. Use in or not_in"),
        ("level", [1, 2], "takes one value"),
        ("level", ["two"], "'two' is not a"),
    ],
)
def test_a_range_needs_one_number_or_time(service, dimension, values, says):
    filters = [{"dimension": dimension, "op": "gt", "values": values}]
    answer = ask(service, "event_count", filters=filters)
    assert codes(answer) == ["PARAMETER_INVALID"]
    assert says in answer["refusal"]["reasons"][0]["message"]


def created(date, op="gte"):
    """Write a filter on the time at which the events were created."""
    return {"dimension": "created", "op": op, "values": [date]}


@pytest.mark.parametrize(
    ("zone", "start"),
    [
        # Without one, it is the zone of the model, New York.
        ({}, "2026-11-03T05:00:00"),
        ({"zone": "UTC"}, "2026-11-03T00:00:00"),
        ({"zone": "Asia/Tokyo"}, "2026-11-02T15:00:00"),
    ],
)
@pytest.mark.parametrize("has_range", [True, False])
def test_a_date_in_a_filter_is_a_day_in_the_zone_of_the_request(
    pinot, has_range, zone, start
):
    model = events_model()
    model["dimensions"].append({"id": "created", "column": "stamp"})
    model["dataset"]["time"]["range_required"] = has_range
    week = {"start": "2026-10-31T04:00:00Z", "end": "2026-11-07T05:00:00Z"}
    time = {"range": week if has_range else {}} | zone
    filters = [created("2026-11-03")]
    answer = ask(serve(pinot, model), "event_count", time=time, filters=filters)
    rows = WEEK_ROWS if has_range else EVENTS
    assert answer["rows"] == [[sum(row["stamp"] >= ms(start) for row in rows)]]


@pytest.mark.parametrize(
    ("zone", "start"),
    [("", "2026-11-03T00:00:00"), ("Asia/Tokyo", "2026-11-02T15:00:00")],
)
def test_dates_have_a_zone_if_the_dataset_has_no_time(pinot, zone, start):
    model = events_model()
    model["dimensions"].append({"id": "created", "column": "stamp"})
    model["dataset"]["time"] = None
    time, filters = {"zone": zone}, [created("2026-11-03")]
    answer = ask(serve(pinot, model), "event_count", time=time, filters=filters)
    assert answer["rows"] == [[sum(row["stamp"] >= ms(start) for row in EVENTS)]]


@pytest.mark.parametrize("time", [{"column": "ts"}, None])
@pytest.mark.parametrize("range_", [WEEK, {}])
def test_a_zone_that_does_not_exist_is_refused_once(pinot, time, range_):
    model = events_model()
    model["dataset"]["time"] = time and time | {"range_required": bool(range_)}
    asked = {"zone": "Mars/Phobos", "range": range_}
    answer = ask(serve(pinot, model), "event_count", time=asked)
    reasons = [item["message"] for item in answer["refusal"]["reasons"]]
    assert sum("'Mars/Phobos' is not a time zone" in text for text in reasons) == 1


def test_a_date_in_a_model_is_a_day_in_the_zone_of_its_dataset(pinot):
    model = events_model()
    model["dimensions"].append({"id": "created", "column": "stamp"})
    old = created("2026-11-05", "lt") | {"id": "old", "text": "Only older events."}
    model["dataset"]["default_filters"].append(old)
    late = {"id": "late", "aggregation": "count", "filters": [created("2026-11-03")]}
    model["measures"].append(late)
    model["metrics"].append({"id": "days", "measure": "late", "description": "Days."})
    time = {"range": WEEK, "zone": "Asia/Tokyo"}
    answer = ask(serve(pinot, model), "days", time=time)
    start, end = ms("2026-11-03T05:00:00"), ms("2026-11-05T05:00:00")
    assert answer["rows"] == [[sum(start <= row["stamp"] < end for row in WEEK_ROWS)]]


@pytest.mark.parametrize("op", ["eq", "in", "ne", "not_in"])
def test_a_time_in_a_filter_is_one_instant_whatever_its_offset(pinot, op):
    model = events_model()
    model["dimensions"].append({"id": "created", "column": "stamp"})
    at = WEEK_ROWS[5]["stamp"]
    said = (EPOCH + timedelta(milliseconds=at)).isoformat(timespec="milliseconds")
    utc = said.replace("+00:00", "Z")
    india = datetime.fromisoformat(said).astimezone(ZoneInfo("Asia/Kolkata"))
    same = sum(row["stamp"] == at for row in WEEK_ROWS)
    count = same if op in {"eq", "in"} else len(WEEK_ROWS) - same
    for text in (utc, india.isoformat(timespec="milliseconds")):
        filters = [{"dimension": "created", "op": op, "values": [text]}]
        answer = ask(serve(pinot, model), "event_count", filters=filters)
        assert answer["rows"] == [[count]]


# Names in requests.


@pytest.mark.parametrize(
    ("name", "metric"),
    [
        ("Sales", "revenue"),
        ("event-count", "event_count"),
        ("ACTIVE USERS", "active_users"),
        ("User", "active_users"),
        ("Average durations", "avg_duration"),
    ],
)
def test_a_metric_can_be_asked_for_by_its_other_names(service, name, metric):
    answer = ask(service, name)
    assert [column["name"] for column in answer["columns"]] == [metric]
    assert answer["rows"] == ask(service, metric)["rows"]
    assert answer["assumptions"] == [f"'{name}' was read as {metric}."]


@pytest.mark.parametrize("name", ["nation", "Countries", "COUNTRY"])
def test_a_dimension_can_be_asked_for_by_its_other_names(service, name):
    answer = ask(service, "event_count", dimensions=[name])
    assert answer["columns"][0]["name"] == "country"
    assert dict(answer["rows"]) == Counter(row["country"] for row in WEEK_ROWS)
    assert answer["assumptions"] == [f"'{name}' was read as the dimension country."]
    assert look(service, name)["rows"] == rows_by("country")


def test_the_choices_for_a_name_of_two_metrics_work(service):
    answer = ask(service, "event_count", "duration", dimensions=["platform"])
    assert answer["status"] == "needs_clarification"
    assert "rows" not in answer
    [item] = answer["clarification"]["open_items"]
    assert (item["code"], item["field"]) == ("AMBIGUOUS_METRIC", "metrics[1]")
    ids = [choice["value"] for choice in item["choices"]]
    assert ids == ["avg_duration", "p95_duration"]
    assert all(choice["description"] for choice in item["choices"])
    for metric, call in zip(ids, answer["follow_ups"], strict=True):
        assert metric in call["why"]
        columns = [column["name"] for column in send(service, call)["columns"]]
        assert columns == ["platform", "event_count", metric]


def test_a_choice_for_a_metric_counts_wherever_the_request_names_it(service):
    more = {"having": {"metric": "duration", "op": "gt", "value": 0}}
    asked = {"dimensions": ["level"], "order_by": ["duration"], **more}
    # The second choice takes both metrics, so there the word alone would be open.
    answer = ask(service, "duration", "avg_duration", **asked)
    for call, metric in zip(
        answer["follow_ups"], ["avg_duration", "p95_duration"], strict=True
    ):
        assert call["arguments"]["having"][0]["metric"] == metric
        found = send(service, call)
        assert found["sorted_by"].startswith(f"{metric} desc")
        assert len(found["rows"]) == len({row["level"] for row in WEEK_ROWS})


def test_the_choices_for_a_name_of_two_dimensions_work():
    rows = [{"home": "Oslo", "work": "Rome"}, {"home": "Oslo", "work": "Oslo"}]
    dimensions = [
        {"id": name, "column": name, "synonyms": ["place"], "lookup": True}
        for name in ("home", "work")
    ]
    kinds = {"home": "STRING", "work": "STRING"}
    service = small(rows, *dimensions, columns=kinds)
    counts = {"home": [["Oslo", 2]], "work": [["Oslo", 1], ["Rome", 1]]}
    for answer in (
        look(service, "place"),
        ask(service, "event_count", dimensions=["place"]),
    ):
        assert codes(answer) == ["AMBIGUOUS_DIMENSION"]
        tables = [send(service, call)["rows"] for call in answer["follow_ups"]]
        assert tables == [*counts.values()]


@pytest.mark.parametrize(
    ("metric", "order", "first"),
    [
        ("revenue", "place", ""),
        ("place", {"dimension": "place"}, ""),
        ("place", "place", "event_count desc, "),
        ("place", {"metric": "place"}, "event_count desc, "),
    ],
)
def test_a_choice_for_a_dimension_leaves_a_metric_with_the_same_name(
    pinot, metric, order, first
):
    model = events_model()
    for item in (*model["dimensions"][1:3], model["metrics"][0]):
        item["synonyms"] = ["place"]
    service = serve(pinot, model)
    answer = ask(service, metric, dimensions=["place", "platform"], order_by=[order])
    found = [send(service, call)["sorted_by"] for call in answer["follow_ups"]]
    assert found == [f"{first}platform", f"{first}country, platform"]


def test_a_shared_name_is_read_as_its_default_and_the_others_are_named(pinot):
    model = events_model()
    model["metrics"][3] |= {"synonyms": [], "default_for": ["duration"]}
    service = serve(pinot, model)
    answer = ask(service, "Duration")
    assert answer["columns"][0]["name"] == "p95_duration"
    [said] = answer["assumptions"]
    assert "read as p95_duration" in said
    assert "could also mean avg_duration" in said


@pytest.mark.parametrize(
    ("name", "says"),
    [
        ("reveneu", "The nearest are revenue"),
        ("slaes", "The nearest are revenue"),
        ("active", "The nearest are active_users"),
        ("Profits", "It is not the same as revenue"),
        ("-revenue", "The nearest are revenue"),
        ("shoe size", "It has event_count, revenue, avg_duration, p95_duration"),
        ("???", "It has event_count, revenue"),
    ],
)
def test_a_metric_that_does_not_exist_is_not_guessed(service, name, says):
    answer = ask(service, name)
    assert codes(answer) == ["METRIC_NOT_MODELED"]
    [reason] = answer["refusal"]["reasons"]
    assert says in reason["message"]
    assert f"'{name}'" in reason["message"]
    assert answer["refusal"]["retry"] == "fix_request"


@pytest.mark.parametrize(
    ("name", "says"),
    [
        ("contry", "It has platform, country, city, level."),
        ("is_bot", "It has platform, country, city, level."),
        ("!city", "It has platform, country, city, level."),
        ("City !=", "It has platform, country, city, level."),
        ("~ nation", "It has platform, country, city, level."),
        ("day", "set time.grain"),
        ("time_bucket", "set time.grain"),
    ],
)
def test_a_dimension_that_does_not_exist_is_not_guessed(service, name, says):
    for answer in (
        ask(service, "event_count", dimensions=[name]),
        ask(service, "event_count", filters={name: ["true"]}),
    ):
        assert codes(answer) == ["DIMENSION_NOT_MODELED"]
        assert says in answer["refusal"]["reasons"][0]["message"]


@pytest.mark.parametrize(
    ("metric", "dimension", "names"),
    [
        ("event_count, Sales", "country", "['event_count', 'Sales']"),
        ("revenue", "platform,nation", "['platform', 'nation']"),
    ],
)
def test_several_names_in_one_text_get_the_advice_to_send_a_list(
    service, metric, dimension, names
):
    answer = ask(service, metric, dimensions=[dimension])
    [reason] = answer["refusal"]["reasons"]
    assert reason["message"].endswith(
        f"Send a list with one name in each item: {names}."
    )


def test_a_comma_alone_makes_no_list(service):
    for answer in (
        ask(service, "sales, without tax"),
        ask(service, "event_count", dimensions=["country, please"]),
        ask(service, "event_count", filters={"platform, country": ["web"]}),
    ):
        assert "Send a list" not in answer["refusal"]["reasons"][0]["message"]


def test_a_model_without_dimensions_for_callers_says_only_that():
    service = small({"Oslo": 1}, NAME | {"lookup": False, "hidden": True})
    [reason] = look(service, "name")["refusal"]["reasons"]
    assert reason["message"] == "events has no dimension 'name'."


def test_a_name_in_the_model_can_have_a_sign(pinot):
    model = events_model()
    model["metrics"][0]["synonyms"] = ["Events 65+"]
    assert "rows" in ask(serve(pinot, model), "events 65+")


def test_a_long_list_of_names_is_cut_and_counted(pinot):
    model = events_model()
    model["metrics"] += [
        {"id": f"count_{n}", "measure": "all_events", "description": "Again."}
        for n in range(20)
    ]
    [reason] = ask(serve(pinot, model), "weather")["refusal"]["reasons"]
    assert reason["message"].endswith("count_3 and 16 more.")


def test_parts_that_lost_their_column_are_refused_and_the_others_work():
    service = serve(without("amount", "country"))
    for answer in (
        ask(service, "sales"),
        ask(service, "event_count", dimensions=["nation"]),
        look(service, "country", values=["DE"]),
    ):
        assert codes(answer) == ["STALE_MODEL"]
        assert "no column" in answer["refusal"]["reasons"][0]["message"]
        assert answer["refusal"]["retry"] == "do_not_retry"
    assert ask(service, "event_count")["rows"] == [[len(WEEK_ROWS)]]


def test_a_refusal_lists_only_what_can_be_used():
    service = serve(without("amount", "city"))
    for answer, lost in (
        (ask(service, "weather"), "revenue"),
        (ask(service, "event_count", dimensions=["shoe size"]), "city"),
    ):
        assert lost not in answer["refusal"]["reasons"][0]["message"]


def test_every_choice_for_a_name_can_be_computed(pinot):
    model = events_model()
    model["measures"][3]["column"] = "gone"
    service = serve(pinot, model)
    answer = ask(service, "duration")
    calls = [send(service, call) for call in answer.get("follow_ups", [])]
    assert [codes(result) for result in [answer, *calls] if "rows" not in result] == []


def test_an_order_can_use_another_name_than_the_metrics(service):
    answer = ask(
        service, "revenue", dimensions=["country"], order_by=[{"metric": "sales"}]
    )
    assert codes(answer) == []


def test_all_problems_of_a_request_come_at_once(service):
    answer = ask(
        service,
        "duration",
        "weather",
        dimensions=["contry"],
        filters={"country": ["Us", "Norway"], "level": ["x"]},
        time={},
    )
    assert codes(answer) == [
        "METRIC_NOT_MODELED",
        "DIMENSION_NOT_MODELED",
        "PARAMETER_INVALID",
        "AMBIGUOUS_METRIC",
        "TIME_RANGE_REQUIRED",
        "AMBIGUOUS_VALUE",
        "VALUE_NOT_FOUND",
    ]
    assert answer["status"] == "refused"
    assert "follow_ups" not in answer


def test_a_long_name_with_line_breaks_is_shown_on_one_short_line(service):
    name = "a\n\n# b " + "c" * 90
    [reason] = ask(service, name)["refusal"]["reasons"]
    assert "\n" not in reason["message"]
    assert "c" * 60 not in reason["message"]
