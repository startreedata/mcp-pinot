"""Group and memory limits of governed SQL, checked before the SQL is sent."""

from typing import Any

import pytest
from semantic_pinot import (
    FakePinot,
    events,
    events_model,
    events_pinot,
    events_table,
    serve,
)
from test_agent_answers import GOOD, ask, execution
from test_semantic_limits import reasons, run, sent, start

from mcp_pinot.semantic import deadlines
from mcp_pinot.semantic.request import QueryRequest

# Templates for ``ask``, which fills in the conditions. No caller's text goes into them.
_WHERE = "WHERE {range} AND {bots}"
BY_CITY = (
    f"SELECT city, COUNT(*) AS n FROM events {_WHERE} "  # noqa: S608
    "GROUP BY city ORDER BY city LIMIT 5"
)
USERS = GOOD.replace("SUM(amount)", "COUNT(DISTINCT user_id)").replace(
    " LIMIT", " AND user_id IS NOT NULL LIMIT"
)


def _is_group_probe(sql: str) -> bool:
    return sql.startswith("SELECT") and "COUNT(*)\nFROM" in sql


@pytest.mark.parametrize("key", ["rows", '"rows"', "key_1"])
def test_group_columns_named_like_probe_output(key: str) -> None:
    name = key.strip('"')
    definition = events_table()
    definition["schema"]["dimensionFieldSpecs"].append(
        {"name": name, "dataType": "STRING"}
    )
    pinot = FakePinot()
    pinot.add(definition, [row | {name: row["city"]} for row in events()])
    sql = BY_CITY.replace("city, COUNT", f"{key}, COUNT").replace(
        "GROUP BY city ORDER BY city", f"GROUP BY {key} ORDER BY {key}"
    )
    model = events_model(policy={"max_groups": 10})
    answer, client = ask(sql, model=model, pinot=pinot)
    assert not client.calls
    assert answer["reasons"][0]["code"] == "GROUP_BUDGET_EXCEEDED"
    assert f"SELECT {key}, COUNT(*)\nFROM" in pinot.queries[-1].sql


@pytest.mark.parametrize(
    "sql",
    [
        BY_CITY,
        BY_CITY.replace("GROUP BY city ORDER BY city", "GROUP BY 1 ORDER BY 1"),
        f"SELECT DISTINCT city FROM events {_WHERE} ORDER BY city LIMIT 5",  # noqa: S608
        f"SELECT DATETRUNC('hour', ts) AS h, COUNT(*) AS n FROM events {_WHERE} "  # noqa: S608
        "GROUP BY DATETRUNC('hour', ts) ORDER BY DATETRUNC('hour', ts) LIMIT 5",
    ],
)
def test_too_many_groups_are_refused_before_the_answer_query(sql: str) -> None:
    pinot = events_pinot()
    model = events_model(policy={"max_groups": 10})
    answer, client = ask(sql, model=model, pinot=pinot)
    assert not client.calls
    assert answer["verdict"] == "refused" and "rows" not in answer
    assert answer["reasons"][0]["code"] == "GROUP_BUDGET_EXCEEDED"
    assert answer["cost"]["queries"] == len(pinot.queries) == 2
    assert answer["cost"]["answer_query_sent"] is False
    assert answer["cost"]["prediction"]["class"] == "D"
    probe = pinot.queries[-1]
    assert "LIMIT 11" in probe.sql and "numGroupsLimit=21" in probe.options
    assert 0 < probe.timeout_ms <= 4000


def test_an_alias_in_another_case_does_not_replace_a_group_column() -> None:
    sql = (
        f"SELECT is_bot AS CITY, COUNT(*) AS n FROM events {_WHERE} "  # noqa: S608
        "GROUP BY is_bot, city ORDER BY is_bot, city LIMIT 5"
    )
    pinot = events_pinot()
    model = events_model(policy={"max_groups": 10})
    answer, client = ask(sql, model=model, pinot=pinot)
    assert not client.calls
    assert answer["reasons"][0]["code"] == "GROUP_BUDGET_EXCEEDED"
    assert "GROUP BY is_bot, city\n" in pinot.queries[-1].sql


def test_groups_that_fit_run_with_a_limit_as_backstop() -> None:
    rows = execution([["city_00", 1]], ["city", "n"])
    answer, client = ask(BY_CITY, rows)
    assert answer["verdict"] == "complete"
    [call] = client.calls
    assert call["options"].num_groups_limit == 20_001
    assert answer["cost"]["queries"] == 3  # EXPLAIN, the probe and the answer.
    assert answer["cost"]["answer_query_sent"] is True


@pytest.mark.parametrize(
    "sql",
    [
        GOOD.replace("SELECT ", "SELECT DISTINCT "),
        USERS.replace("SELECT ", "SELECT DISTINCT "),
        BY_CITY.replace("SELECT ", "SELECT DISTINCT "),
        GOOD.replace("SELECT ", "SELECT DISTINCT city, "),
        BY_CITY.replace("GROUP BY city ORDER BY city", "GROUP BY 2 ORDER BY 2"),
    ],
)
def test_mixed_up_aggregates_and_groups_are_refused_cleanly(sql: str) -> None:
    pinot = events_pinot()
    answer, client = ask(sql, pinot=pinot)
    assert not client.calls
    assert answer["verdict"] == "refused"
    assert answer["reasons"][0]["code"] == "INVALID_REQUEST"
    assert not any(_is_group_probe(query.sql) for query in pinot.queries)


@pytest.mark.parametrize("condition", ["city = 'city_01'", "'city_01' = city"])
def test_group_probe_counts_simple_equality_in_either_order(condition: str) -> None:
    sql = BY_CITY.replace("{bots}", "{bots} AND " + condition)
    pinot = events_pinot()
    model = events_model(policy={"max_groups": 1})
    answer, client = ask(
        sql, execution([["city_01", 1]], ["city", "n"]), model=model, pinot=pinot
    )
    assert client.calls and answer["verdict"] == "complete"
    assert "\"city\" = 'city_01'" in pinot.queries[-1].sql


def test_probe_uses_the_plain_conditions_of_the_sql() -> None:
    sql = BY_CITY.replace("{bots}", "{bots} AND city IN ('city_01', 'city_02')")
    pinot = events_pinot()
    model = events_model(policy={"max_groups": 2})
    answer, client = ask(
        sql, execution([["city_01", 1]], ["city", "n"]), model=model, pinot=pinot
    )
    assert client.calls and answer["verdict"] == "complete"
    assert "\"city\" IN ('city_01', 'city_02')" in pinot.queries[-1].sql


@pytest.mark.parametrize(
    "sql",
    [
        USERS,
        BY_CITY.replace("COUNT(*)", "DISTINCTCOUNT(user_id)").replace(
            " GROUP BY", " AND user_id IS NOT NULL GROUP BY"
        ),
    ],
)
def test_exact_distinct_memory_is_bounded(sql: str) -> None:
    model = events_model(policy={"max_sketch_state_bytes": 1024})
    answer, client = ask(sql, model=model)
    assert not client.calls
    assert answer["reasons"][0]["code"] == "SKETCH_STATE_EXCEEDED"
    assert answer["cost"]["answer_query_sent"] is False


def test_distinct_count_of_an_expression_is_refused_without_a_probe() -> None:
    sql = USERS.replace("DISTINCT user_id", "DISTINCT ABS(amount)").replace(
        " LIMIT", " AND amount IS NOT NULL LIMIT"
    )
    pinot = events_pinot()
    answer, client = ask(sql, pinot=pinot)
    assert not client.calls and not any("values_1" in q.sql for q in pinot.queries)
    assert answer["reasons"][0]["code"] == "SKETCH_STATE_EXCEEDED"


@pytest.mark.parametrize("function", ["SUM", "AVG"])
def test_distinct_sums_and_averages_are_refused_unsent(function: str) -> None:
    aggregate = f"{function}(DISTINCT user_id)"
    sql = USERS.replace("COUNT(DISTINCT user_id)", aggregate)
    pinot = events_pinot()
    model = events_model(policy={"max_sketch_state_bytes": 1024})
    answer, client = ask(sql, model=model, pinot=pinot)
    assert not client.calls and not pinot.queries
    assert answer["reasons"][0]["code"] == "SKETCH_STATE_EXCEEDED"
    assert answer["executed"] is False
    assert answer["cost"] == {
        "queries": 0,
        "answer_query_sent": False,
        "prediction": {"class": "D", "limit": "SKETCH_STATE_EXCEEDED"},
    }

    verified, service = start(
        f'{function}(DISTINCT "user_id") AS "u"',
        'AND "user_id" > 0',
        policy={"max_sketch_state_bytes": 1024},
    )
    assert reasons(run(service)) == ["SKETCH_STATE_EXCEEDED"]
    assert not sent(verified, 'AS "u"')


def test_exact_distinct_is_class_c_despite_a_filter_index() -> None:
    model = events_model(policy={"allowed_cost_classes": ["A", "B"]})
    pinot = events_pinot(
        tableIndexConfig={"nullHandlingEnabled": True, "invertedIndexColumns": ["city"]}
    )
    sql = USERS.replace(" LIMIT", " AND city = 'city_01' LIMIT")
    answer, client = ask(sql, model=model, pinot=pinot)
    assert answer["reasons"][0]["code"] == "COST_CLASS_NOT_ALLOWED"
    assert not client.calls and not pinot.queries


_TREE = {
    "dimensionsSplitOrder": ["platform", "city", "is_bot", "ts"],
    "functionColumnPairs": ["SUM__amount", "COUNT__*"],
}
_LARGE = "SUM(amount) FILTER (WHERE amount > 0)"


def _covered(
    *indexed: str, tree: dict[str, Any] = _TREE
) -> tuple[FakePinot, dict[str, Any]]:
    """Make events with a star-tree, and a model that allows no class C."""
    pinot = events_pinot(
        tableIndexConfig={
            "nullHandlingEnabled": True,
            "invertedIndexColumns": list(indexed),
            "starTreeIndexConfigs": [tree],
        }
    )
    model = events_model(policy={"allowed_cost_classes": ["A", "B"]})
    model["dataset"]["default_filters"] = []
    return pinot, model


def _by_platform(total: str) -> str:
    return (
        f"SELECT platform, {total} AS total, COUNT(*) AS n FROM events "  # noqa: S608
        "WHERE {range} AND city = 'city_01' "
        "GROUP BY platform ORDER BY platform LIMIT 5"
    )


@pytest.mark.parametrize("indexed", [(), ("city",)])
@pytest.mark.parametrize(
    "total",
    [
        _LARGE,
        "SUM(amount) FILTER (WHERE amount IS NOT NULL)",
        f"ABS({_LARGE})",
        f"{_LARGE} / COUNT(*)",
    ],
)
def test_partly_covered_sql_is_refused_unsent(
    total: str, indexed: tuple[str, ...]
) -> None:
    pinot, model = _covered(*indexed)
    answer, client = ask(_by_platform(total), model=model, pinot=pinot)
    assert answer["reasons"][0]["code"] == "COST_CLASS_NOT_ALLOWED"
    assert "class C" in answer["reasons"][0]["message"]
    assert not client.calls and not pinot.queries


@pytest.mark.parametrize("other", ["COUNT(1)", "SUM((amount))"])
def test_partly_covered_with_an_equivalent_pair_is_refused_unsent(other: str) -> None:
    pinot, model = _covered("city")
    sql = _by_platform(_LARGE).replace("COUNT(*)", other)
    answer, client = ask(sql, model=model, pinot=pinot)
    assert answer["reasons"][0]["code"] == "COST_CLASS_NOT_ALLOWED"
    assert not client.calls and not pinot.queries


@pytest.mark.parametrize(
    "total", ["SUM(amount)", "SUM(amount) FILTER (WHERE city = 'city_01')"]
)
def test_covered_sql_is_still_sent(total: str) -> None:
    pinot, model = _covered("city")
    rows = execution([["web", 100, 3]], ["platform", "total", "n"])
    answer, client = ask(_by_platform(total), rows, model=model, pinot=pinot)
    assert len(client.calls) == 1
    assert answer["cost"]["prediction"]["class"] == "A"


def test_indexed_sql_without_a_tree_is_still_class_b() -> None:
    pinot, model = _covered("country")
    sql = _by_platform("SUM(amount)").replace("city = 'city_01'", "country = 'US'")
    rows = execution([["web", 100, 3]], ["platform", "total", "n"])
    answer, client = ask(sql, rows, model=model, pinot=pinot)
    assert len(client.calls) == 1
    assert answer["cost"]["prediction"]["class"] == "B"


@pytest.mark.parametrize("own", ["", '"events".'])
@pytest.mark.parametrize(
    ("total", "status"),
    [
        ('SUM("amount") FILTER (WHERE "amount" > 0) AS "total"', "refused"),
        ('COUNT(*) FILTER (WHERE "city" = \'city_01\') AS "total"', "complete"),
    ],
)
def test_partly_covered_verified_query_is_refused_unsent(
    own: str, total: str, status: str
) -> None:
    pinot, model = _covered("city")
    sql = (
        f'SELECT {own}"platform", {total}, COUNT(*) AS "n"\nFROM "events"\n'
        f"WHERE {{{{time_range}}}} AND {own}\"city\" = 'city_01'\n"
        f'GROUP BY {own}"platform"\nORDER BY {own}"platform"\nLIMIT {{{{limit}}}}'
    )
    query = {
        "id": "asked",
        "question": "How much was it?",
        "verified": {"by": "growth-data", "at": "2026-10-01"},
        "sql": sql,
    }
    content = run(serve(pinot, model | {"verified_queries": [query]}))
    assert content["status"] == status
    assert sent(pinot, 'AS "total"') is (status == "complete")
    if status == "refused":
        assert reasons(content) == ["COST_CLASS_NOT_ALLOWED"]


@pytest.mark.parametrize(
    ("total", "status"),
    [
        ('PERCENTILETDIGEST("amount", 95, 200)', "refused"),
        ('PERCENTILETDIGEST("amount", 95, 100)', "complete"),
        ('DISTINCTCOUNTHLL("user_id", 10)', "refused"),
        ('DISTINCTCOUNTHLL("user_id")', "refused"),
        ('DISTINCTCOUNTHLL("user_id", 12)', "complete"),
    ],
)
def test_verified_sketch_with_other_parameters_is_refused_unsent(
    total: str, status: str
) -> None:
    pairs = [
        ("amount", "PERCENTILETDIGEST", {"compressionFactor": "100"}),
        ("user_id", "DISTINCTCOUNTHLL", {"log2m": "12"}),
    ]
    tree = _TREE | {
        "dimensionsSplitOrder": [*_TREE["dimensionsSplitOrder"], "amount", "user_id"],
        "aggregationConfigs": [
            {
                "columnName": name,
                "aggregationFunction": function,
                "functionParameters": parameters,
            }
            for name, function, parameters in pairs
        ],
    }
    pinot, model = _covered("city", tree=tree)
    # Leaves out the stored defaults, as verified SQL has to.
    column = total.split('"')[1]
    query = {
        "id": "asked",
        "question": "How much was it?",
        "verified": {"by": "growth-data", "at": "2026-10-01"},
        "sql": (
            f'SELECT {total} FILTER (WHERE "city" = \'city_01\' AND "{column}" > 0) '
            'AS "total", '
            'COUNT(*) AS "n"\nFROM "events"\n'
            "WHERE {{time_range}} AND \"city\" = 'city_01'\nLIMIT {{limit}}"
        ),
    }
    content = run(serve(pinot, model | {"verified_queries": [query]}))
    assert content["status"] == status
    assert sent(pinot, 'AS "total"') is (status == "complete")
    if status == "refused":
        assert reasons(content) == ["COST_CLASS_NOT_ALLOWED"]


@pytest.mark.parametrize("time", [{}, {"grain": "hour"}])
@pytest.mark.parametrize(
    ("metric", "status"), [("revenue", "refused"), ("event_count", "complete")]
)
def test_partly_covered_metric_is_refused_unsent(
    metric: str, status: str, time: dict[str, str]
) -> None:
    pinot, model = _covered("city")
    request = QueryRequest.model_validate(
        {
            "dataset": "events",
            "metrics": [metric],
            "dimensions": ["platform"],
            "filters": [{"dimension": "city", "values": ["city_01"]}],
            "time": {"range": {"last": 1, "unit": "day"}, **time},
        }
    )
    with deadlines.agent_budget():
        content = serve(pinot, model).query_metrics(request).content
    assert content["status"] == status
    assert sent(pinot, 'AS "platform"') is (status == "complete")
    if status == "refused":
        assert reasons(content) == ["COST_CLASS_NOT_ALLOWED"]


def test_a_failed_probe_stops_the_answer_query() -> None:
    pinot = events_pinot()

    def tamper(sql: str, payload: dict[str, Any]) -> None:
        if _is_group_probe(sql):
            payload["partialResult"] = True

    pinot.tamper = tamper
    answer, client = ask(BY_CITY, pinot=pinot)
    assert not client.calls
    assert answer["verdict"] == "incomplete"
    assert answer["reasons"][0]["code"] == "PARTIAL_RESULT"
    assert answer["cost"]["queries"] == 2


def test_probes_stop_at_the_deadline_of_the_caller() -> None:
    pinot = events_pinot()
    answer, client = ask(BY_CITY, pinot=pinot, remaining=lambda: 100)
    assert not client.calls and not pinot.queries
    assert answer["verdict"] == "incomplete"
