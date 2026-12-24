"""Which parts of a model a question names, and which request that suggests."""

from pathlib import Path
from typing import Any

import pytest

from mcp_pinot.semantic.catalog import brief, example, match
from mcp_pinot.semantic.loader import load_models
from mcp_pinot.semantic.model import Model
from mcp_pinot.semantic.terms import words

AIRLINE = Path(__file__).parent.parent / "examples/semantic_models/airline_stats.yaml"


@pytest.fixture(scope="module")
def airline() -> Model:
    [model] = load_models(AIRLINE).models.values()
    return model


@pytest.fixture(scope="module")
def shop() -> Model:
    """A model with names that share words."""
    states = {"synonyms": ["state"], "values": ["California", "Texas"]}
    revenue = {"measure": "amounts", "description": "Money."}
    return Model.model_validate(
        {
            "format": "pinot.semantic/v0",
            "id": "shop",
            "version": "1.0.0",
            "status": "approved",
            "owner": "sales",
            "description": "Orders of a shop.",
            "dataset": {"table": "orders"},
            "dimensions": [
                {
                    "id": "status",
                    "column": "status",
                    "values": ["new", "paid", "returned", "in transit"],
                },
                {"id": "origin_state", "column": "origin", **states},
                {"id": "dest_state", "column": "dest", **states},
                {"id": "user_id", "column": "user_id", "synonyms": ["user"]},
                {
                    "id": "customer_type",
                    "column": "type",
                    "values": ["new customers", "old customers"],
                },
            ],
            "measures": [
                {"id": "lines", "aggregation": "count"},
                {"id": "amounts", "aggregation": "sum", "column": "amount"},
                {"id": "people", "aggregation": "distinct_count", "column": "user_id"},
            ],
            "metrics": [
                {"id": "orders", "measure": "lines", "description": "All orders."},
                {
                    "id": "gross_revenue",
                    **revenue,
                    "synonyms": ["revenue", "sales"],
                    "anti_synonyms": ["profit"],
                },
                {
                    "id": "net_revenue",
                    **revenue,
                    "synonyms": ["revenue"],
                    "default_for": ["revenue"],
                },
                {
                    "id": "active_users",
                    "measure": "people",
                    "synonyms": ["users"],
                    "description": "Different people with an order.",
                },
                {
                    "id": "new_customers",
                    "measure": "people",
                    "description": "People with a first order.",
                },
                {
                    "id": "gross_profit",
                    "measure": "amounts",
                    "synonyms": ["margin"],
                    "description": "What is left.",
                    "anti_synonyms": ["net margin"],
                },
            ],
        }
    )


@pytest.fixture(scope="module")
def trips() -> Model:
    """A model without a time, with a longest trip, and codes and years as values."""
    return Model.model_validate(
        {
            "format": "pinot.semantic/v0",
            "id": "trips",
            "version": "1.0.0",
            "status": "approved",
            "owner": "drivers",
            "description": "One row per trip.",
            "dataset": {"table": "rides_2025"},
            "dimensions": [
                {"id": "city", "column": "city", "values": ["NY", "LA", "Rome"]},
                {"id": "shift", "column": "shift", "values": ["day", "night"]},
                {"id": "fiscal_year", "column": "fy", "values": [2023, 2024]},
            ],
            "measures": [
                {"id": "rows", "aggregation": "count"},
                {"id": "mean", "aggregation": "avg", "column": "miles"},
                {"id": "most", "aggregation": "max", "column": "miles"},
                {"id": "least", "aggregation": "min", "column": "miles"},
            ],
            "metrics": [
                {"id": "trips", "measure": "rows", "description": "All trips."},
                {
                    "id": "avg_distance",
                    "measure": "mean",
                    "synonyms": ["distance", "trip length"],
                    "description": "Average miles of a trip.",
                },
                {
                    "id": "max_distance",
                    "measure": "most",
                    "synonyms": ["longest trip"],
                    "description": "Miles of the largest trip.",
                },
                {
                    "id": "min_distance",
                    "measure": "least",
                    "description": "Miles of the smallest trip.",
                },
            ],
            "verified_queries": [
                {
                    "id": "shortest_distance",
                    "question": "What was the shortest distance?",
                    "request": {"metrics": ["min_distance"]},
                    "verified": {"by": "drivers", "at": "2026-12-01"},
                }
            ],
        }
    )


def ask(model: Model, text: str) -> dict[str, Any] | None:
    """Return the suggested request, without its dataset and time."""
    question = words(text)
    request = example(model, None, match(model, question), question)
    if request is None:
        return None
    return {
        name: value
        for name, value in request.items()
        if name not in {"dataset", "time"}
    }


def described(model: Model, text: str) -> dict[str, Any]:
    """Return what is said about the model for a question."""
    question = words(text)
    return brief(model, None, match(model, question), question)


def lost(model: Model, text: str) -> list[str]:
    """List the words of a question that match nothing in the model."""
    return described(model, text).get("not_matched", [])


def split(metrics: str, by: str = "", **filters: list[str]) -> dict[str, Any]:
    """Write a request in short."""
    conditions = [
        {"dimension": name, "values": values} for name, values in filters.items()
    ]
    request = {
        "metrics": metrics.split(),
        "dimensions": by.split(),
        "filters": conditions,
    }
    return {name: value for name, value in request.items() if value}


@pytest.mark.parametrize(
    ("question", "expected"),
    [
        ("cancellation rate by carrier", split("cancellation_rate", "carrier")),
        ("average arrival delay by airline", split("avg_arrival_delay", "carrier")),
        (
            "how many flights did Delta and United have last week?",
            split("total_flights", carrier=["Delta", "United"]),
        ),
        (
            "which carrier has the most cancelled flights",
            split("cancelled_flights", "carrier"),
        ),
        ("how many canceled flights last week", split("cancelled_flights")),
        ("how many late arrivals did we have", split("late_flights")),
        ("share of late arrivals by airline", split("late_arrival_rate", "carrier")),
    ],
)
def test_a_question_becomes_a_request(airline, question, expected):
    assert ask(airline, question) == expected


@pytest.mark.parametrize(
    ("question", "expected"),
    [
        (
            "Which airlines had the longest arrival delays?",
            split("avg_arrival_delay", "carrier"),
        ),
        (
            "worst airlines by arrival delay",
            split("avg_arrival_delay", "carrier"),
        ),
        (
            "highest average arrival delay by airline",
            split("avg_arrival_delay", "carrier"),
        ),
        ("total flights", split("total_flights")),
        ("total number of aircraft", split("aircraft")),
        (
            "How many flights did Delta have in total?",
            split("total_flights", carrier=["Delta"]),
        ),
        (
            "total cancellations and average arrival delay",
            split("cancelled_flights avg_arrival_delay"),
        ),
        (
            "How many flights did Delta make last week?",
            split("total_flights", carrier=["Delta"]),
        ),
        (
            "Can you break down the cancelled flights by airline?",
            split("cancelled_flights", "carrier"),
        ),
        (
            "Compare the cancellation rate of Delta vs United",
            split("cancellation_rate", "carrier", carrier=["Delta", "United"]),
        ),
        ("mean arrival delay by airline", split("avg_arrival_delay", "carrier")),
        ("What is the average cancellation rate?", split("cancellation_rate")),
        (
            "cancellation rate over time by airline",
            split("cancellation_rate", "carrier"),
        ),
        ("flights at the same time last year", split("total_flights")),
        (
            "How many flights did Delta have in that time?",
            split("total_flights", carrier=["Delta"]),
        ),
        ("How many flights were there this time last year?", split("total_flights")),
        ("flights of all time", split("total_flights")),
        ("flights by time", split("total_flights")),
        ("flights across time", split("total_flights")),
        ("flights through time", split("total_flights")),
        ("flights over time out of each origin", split("total_flights", "origin")),
        ("How many times did we have cancellations?", split("cancelled_flights")),
        ("flights in the first week and the last 2 months", split("total_flights")),
        ("flights in the last one week", split("total_flights")),
        ("airlines by flights, highest first", split("total_flights", "carrier")),
        ("top 10 airlines by flights", split("total_flights", "carrier")),
        ("flights over 30 days", split("total_flights")),
        ("Compare flights between weeks", split("total_flights")),
        ("Were there more flights than last week?", split("total_flights")),
        ("more flights in 2014 than 2013", split("total_flights")),
        ("only the top 5 airlines by flights", split("total_flights", "carrier")),
        ("cancellations that we've had", split("cancelled_flights")),
    ],
)
def test_a_word_that_changes_nothing_is_left_out(airline, question, expected):
    assert lost(airline, question) == []
    assert ask(airline, question) == expected


@pytest.mark.parametrize(
    "question",
    [
        "Which day had the highest cancellation rate?",
        "What day had the highest cancellation rate?",
        "highest daily cancellation rate",
        "highest cancellation rate by reason",
    ],
)
def test_days_and_parts_of_a_name_can_be_ranked(airline, question):
    assert lost(airline, question) == []


@pytest.mark.parametrize(
    ("question", "unknown"),
    [
        ("What was the longest arrival delay last week?", ["longest"]),
        ("shortest departure delay of Delta", ["shortest"]),
        ("What was the highest cancellation rate?", ["highest"]),
        ("Which airline is the best?", ["best"]),
        ("What was the total arrival delay last week?", ["total"]),
        ("average arrival delay and sum of the departure delays", ["sum"]),
        ("total arrival delay and number of flights", ["total"]),
        ("number of flights and total arrival delay", ["total"]),
        ("average number of flights per day", ["average"]),
        ("mean number of cancellations by airline", ["mean"]),
        # Each airline has a longest delay of its own, which isn't its average.
        ("longest arrival delay by airline", ["longest"]),
        ("For each airline, what was the longest arrival delay?", ["longest"]),
        ("How many flights were on time?", ["time"]),
        ("total time of all flights", ["time"]),
        ("flights by time of day", ["time"]),
        ("flights that time out", ["time"]),
        ("flights that time out of all flights", ["time"]),
        ("What was the first flight of Delta?", ["first"]),
        ("When was the last flight?", ["last"]),
        ("flights after the first one", ["first"]),
        ("Which airline flew for the first time?", ["flew", "first", "time"]),
        # With a limit, these are only some of the flights or of the airlines.
        ("How many flights were more than 60 minutes late?", ["60"]),
        ("flights of less than an hour", ["hour"]),
        ("flights over 2 hours", ["2", "hours"]),
        ("flights between two and four hours", ["two", "four", "hours"]),
        ("airlines with at least 3 cancelled flights", ["3"]),
        ("airlines with only 2 flights", ["2"]),
        ("airlines with 5 or more flights", ["5"]),
        ("airlines with 3 or less flights", ["3"]),
        ("airlines with more than 2000 flights", ["2000"]),
        ("airlines with less than 2000 flights", ["2000"]),
        ("airlines with at least 2000 flights", ["2000"]),
        ("airlines with at most 2000 flights", ["2000"]),
        # These belong into the time of the request.
        ("flights in January on a Monday", ["January", "Monday"]),
    ],
)
def test_a_word_that_asks_for_another_number_is_named(airline, question, unknown):
    assert lost(airline, question) == unknown
    assert ask(airline, question) is None


def test_a_part_of_the_name_of_a_metric_tells_whether_it_adds_up(shop, trips):
    assert lost(shop, "total profit") == []
    assert lost(trips, "Which city had the most total length?") == ["total"]


def test_the_longest_of_something_can_be_a_metric(trips):
    assert ask(trips, "longest trip by city") == split("max_distance", "city")
    assert ask(trips, "highest max distance") == split("max_distance")
    assert lost(trips, "lowest max distance") == ["lowest"]
    # The average is called distance, but the longest one is a metric of its own.
    for question in ("longest distance", "Which city had the longest distance?"):
        assert described(trips, question)["metrics"][0]["id"] == "max_distance"
        assert ask(trips, question) is None


def test_the_words_of_a_verified_query_are_known_if_it_asks_about_the_same(trips):
    assert lost(trips, "What was the shortest distance?") == []
    assert lost(trips, "What was the shortest trip?") == ["shortest"]


@pytest.mark.parametrize(
    ("question", "expected"),
    [
        ("trips in NY and LA", split("trips", city=["NY", "LA"])),
        ("trips at night", split("trips", shift=["night"])),
        ("trips in 2023", split("trips", fiscal_year=["2023"])),
        ("top 1000 cities by trips", split("trips", "city")),
        (
            "Compare the trips in NY vs Rome",
            split("trips", "city", city=["NY", "Rome"]),
        ),
        (
            "Compare trips and distance in Rome",
            split("trips avg_distance", city=["Rome"]),
        ),
        ("How many trips happened in Rome?", split("trips", city=["Rome"])),
    ],
)
def test_codes_and_years_are_values_and_other_numbers_are_not(
    trips, question, expected
):
    assert ask(trips, question) == expected


@pytest.mark.parametrize(
    ("question", "unknown"),
    [
        ("trips in ny", ["ny"]),
        ("trips in the US or ME", ["US", "ME"]),
        # The caller can't add a time to the request, so there is no example without it.
        ("trips in 1999", ["1999"]),
        ("trips last week", ["week"]),
        ("trips per day", ["day"]),
        ("trips over time", ["time"]),
        ("How many trips did we have in that time?", ["time"]),
    ],
)
def test_a_code_or_a_time_that_nothing_stands_for_is_named(trips, question, unknown):
    assert lost(trips, question) == unknown
    assert ask(trips, question) is None


def test_a_word_in_a_description_or_a_part_of_a_name_is_named_apart(shop):
    found = described(shop, "orders of people by id in Canada")
    assert found["not_matched"] == ["Canada"]
    assert found["partly_matched"] == (
        "'people' is only in the description of active_users, new_customers. "
        "'id' is only part of a name of user_id."
    )
    assert ask(shop, "orders of people") is None
    assert ask(shop, "orders by id") is None


@pytest.mark.parametrize(
    ("question", "metric", "named", "told"),
    [
        (
            "What share of flights gets cancelled?",
            "cancellation_rate",
            [],
            ["share", "flights", "cancelled"],
        ),
        (
            "How many flights weren't cancelled?",
            "flown_flights",
            ["flights"],
            ["not", "cancelled"],
        ),
        # The words in the names count more if others have as many of all.
        ("late arrivals", "late_flights", ["late", "arrivals"], []),
        (
            "How many flights were cancelled?",
            "cancelled_flights",
            ["flights", "cancelled"],
            [],
        ),
        # A whole name counts more than a word of another one.
        ("aircraft per cancellation reason", "aircraft", ["aircraft"], []),
    ],
)
def test_the_metric_that_has_most_of_the_question_comes_first(
    airline, question, metric, named, told
):
    first = described(airline, question)["metrics"][0]
    assert first["id"] == metric
    assert first.get("matches", []) == named
    assert first.get("matches_in_description", []) == told


@pytest.mark.parametrize("by", ["user", "status and user"])
def test_what_to_split_by_makes_no_other_metric_come_first(shop, by):
    # The active users are "different people with an order", so they have both words.
    metrics = described(shop, f"cheap orders by {by}")["metrics"]
    assert [item["id"] for item in metrics[:2]] == ["orders", "active_users"]


def test_what_is_counted_is_not_what_to_split_by(shop):
    metrics = described(shop, "By user, how many customer types are there?")["metrics"]
    assert metrics[0]["id"] == "new_customers"


@pytest.mark.parametrize(
    ("question", "expected"),
    [
        ("revenue by user", split("net_revenue", "user_id")),
        ("how many users", split("active_users")),
        ("how many new customers", split("new_customers")),
        (
            "revenue from new customers",
            split("net_revenue", customer_type=["new customers"]),
        ),
        (
            "revenue by origin state for returned and paid orders",
            split("net_revenue orders", "origin_state", status=["returned", "paid"]),
        ),
        ("orders in transit", split("orders", status=["in transit"])),
        ("gross profit", split("gross_profit")),
        ("sales and revenue by status", split("gross_revenue net_revenue", "status")),
        # The words before "users" tell whether they are counted or split by.
        ("revenue by status and user", split("net_revenue", "status user_id")),
        ("top 10 users by revenue", split("net_revenue", "user_id")),
        (
            "revenue and number of users by status",
            split("net_revenue active_users", "status"),
        ),
        (
            "revenue and number of new customers",
            split("net_revenue new_customers"),
        ),
    ],
)
def test_the_longest_name_counts(shop, question, expected):
    assert ask(shop, question) == expected


@pytest.mark.parametrize(
    ("question", "words_with_several"),
    [
        ("revenue by state", {"state": ["origin_state", "dest_state"]}),
        ("sales in California", {"California": ["origin_state", "dest_state"]}),
    ],
)
def test_a_name_with_two_meanings_is_asked_back(shop, question, words_with_several):
    assert match(shop, words(question)).several == words_with_several
    assert ask(shop, question) is None


@pytest.mark.parametrize(
    "question",
    [
        "net margin",
        "users by country",
        "orders excluding returned",
        "orders that weren't returned",
        "status",
        # Are these split by user, or also counted?
        "revenue and users by status",
    ],
)
def test_no_request_for_a_question_that_the_model_only_half_knows(shop, question):
    assert ask(shop, question) is None


def test_the_order_of_the_answer_is_the_order_of_the_question(shop):
    question = words("margin and orders and revenue and how many users and sales")
    assert match(shop, question).ids("metrics") == [
        "gross_profit",
        "orders",
        "net_revenue",
        "active_users",
        "gross_revenue",
    ]


def test_a_request_has_no_more_parts_than_the_server_takes(shop):
    five = "orders, revenue, sales, margin and number of users"
    request = ask(shop, five)
    assert request
    assert len(request["metrics"]) == 5
    assert ask(shop, f"{five} and number of new customers") is None
