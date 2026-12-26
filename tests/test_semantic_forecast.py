"""Tests for the cost forecast of a query from the table config."""

from typing import Any

import pytest

from mcp_pinot.semantic.forecast import predict
from mcp_pinot.semantic.physical import Table, read_table

_SCHEMA = {
    "schemaName": "t",
    "dimensionFieldSpecs": [
        {"name": "city", "dataType": "STRING"},
        {"name": "country", "dataType": "STRING"},
        {"name": "age", "dataType": "INT"},
    ],
    "metricFieldSpecs": [{"name": "amount", "dataType": "DOUBLE"}],
    "dateTimeFieldSpecs": [
        {"name": "ts", "dataType": "LONG", "format": "1:MILLISECONDS:EPOCH"}
    ],
}


def _config(**extra: Any) -> dict[str, Any]:
    trees = [
        {
            "dimensionsSplitOrder": ["city", "country", "age"],
            "functionColumnPairs": ["SUM__amount", "COUNT__*"],
        }
    ]
    index = {"starTreeIndexConfigs": trees, **extra.pop("index", {})}
    return {"tableIndexConfig": index, **extra}


def _table(offline: bool = True, realtime: bool = False, **extra: Any) -> Table:
    payload: dict[str, Any] = {"schema": _SCHEMA}
    if offline:
        payload["offline"] = _config(**extra)
    if realtime:
        payload["realtime"] = _config(**extra)
    table = read_table("t", payload)
    assert table is not None
    return table


_SUM = "SELECT city, SUM(amount), COUNT(*) FROM t WHERE country = 'US' "


def test_offline_star_tree_is_class_a() -> None:
    result = predict(
        _SUM + "AND age >= 3 AND city IN ('a', 'b') GROUP BY city", _table()
    )
    assert result == {
        "class": "A",
        "star_tree": {"predicted": "all_segments_in_range", "why_not": []},
    }


def test_forecast_resolves_only_unambiguous_column_spellings() -> None:
    sql = "SELECT City, SUM(AMOUNT) FROM t WHERE COUNTRY = 'US' GROUP BY CITY"
    table = _table(index={"invertedIndexColumns": ["country"]})
    assert predict(sql, table)["class"] == "A"
    columns = {**table.columns, "Country": table.columns["country"]}
    ambiguous = Table("t", columns, False, False, table.parts)
    assert predict(sql, ambiguous)["class"] == "C"


def test_order_by_also_needs_its_aggregates_in_the_tree() -> None:
    sql = "SELECT city, COUNT(*) AS n FROM t GROUP BY city ORDER BY "
    table = _table()
    assert predict(sql + "n DESC, 1, city, SUM(amount)", table)["class"] == "A"
    result = predict(sql + "SUM(age) DESC", table)
    assert result["class"] == "C"
    assert any("SUM__age" in why for why in result["star_tree"]["why_not"])


def test_time_range_needs_a_dictionary_and_can_only_drop_a_range_predicate():
    config = {"segmentsConfig": {"timeColumnName": "ts"}}
    table = _table(**config)
    sql = "SELECT SUM(amount) FROM t WHERE ts >= 10 AND ts < 20"
    assert (
        predict(sql, table)["star_tree"]["predicted"] == "segments_wholly_inside_range"
    )
    assert predict(sql + " GROUP BY ts", table)["class"] == "C"
    assert predict(sql + " AND ts = 15", table)["class"] == "C"
    raw = _table(**config, index={"noDictionaryColumns": ["ts"]})
    assert predict(sql, raw)["star_tree"]["predicted"] == "none"
    raw = _table(**config, index={"noDictionaryConfig": {"ts": "LZ4"}})
    assert predict(sql, raw)["star_tree"]["predicted"] == "none"


def test_realtime_part_only_has_completed_segments() -> None:
    result = predict(_SUM + "GROUP BY city", _table(realtime=True))
    assert result["class"] == "A"
    assert result["star_tree"]["predicted"] == "completed_segments"


def test_one_part_without_tree_is_mixed_and_not_a() -> None:
    table = _table(realtime=True)
    parts = {**table.parts, "realtime": {"indexes": {}, "star_trees": []}}
    object.__setattr__(table, "parts", parts)
    result = predict(_SUM + "GROUP BY city", table)
    assert result["class"] == "C"
    assert result["star_tree"]["predicted"] == "mixed"
    assert any(why.startswith("realtime:") for why in result["star_tree"]["why_not"])


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT DISTINCTCOUNT(city) FROM t",
        "SELECT COUNT(DISTINCT city) FROM t",
        "SELECT COUNT(city) FROM t",
        "SELECT AVG(amount) FROM t",
        "SELECT SUM(amount) FROM t WHERE ts > 5",
        "SELECT SUM(amount) FROM t WHERE age = 'x'",
        "SELECT SUM(amount) FROM t WHERE city = 'a' OR city = 'b'",
        "SELECT SUM(amount) FROM t WHERE city LIKE 'a%'",
        "SELECT SUM(amount) FROM t GROUP BY UPPER(city)",
        "SELECT city, SUM(amount) FROM t",
        "SELECT SUM(amount) FROM other",
        "SELECT SUM(amount) FROM t HAVING SUM(amount) > 1",
        "SELECT SUM(amount) FROM t a JOIN t b ON a.city = b.city",
        "SELECT SUM(amount) FILTER (WHERE ts > 1) FROM t",
        "not sql at all",
        "",
    ],
)
def test_unsupported_shapes_are_not_a(sql: str) -> None:
    result = predict(sql, _table())
    assert result["class"] in {"B", "C"}
    assert result["star_tree"]["predicted"] == "none"
    assert result["star_tree"]["why_not"]


def test_filter_clause_needs_dimension_coverage() -> None:
    good = "SELECT SUM(amount) FILTER (WHERE city = 'a') FROM t"
    assert predict(good, _table())["class"] == "A"


def test_upsert_and_raw_dimension_are_not_a() -> None:
    upsert = _table(upsertConfig={"mode": "FULL"})
    assert predict(_SUM + "GROUP BY city", upsert)["class"] != "A"
    raw = _table(index={"noDictionaryColumns": ["city"]})
    result = predict(_SUM + "GROUP BY city", raw)
    assert result["class"] != "A"
    assert any("no dictionary" in why for why in result["star_tree"]["why_not"])


def test_filter_index_makes_class_b() -> None:
    table = _table(index={"invertedIndexColumns": ["country"]})
    result = predict("SELECT SUM(amount) FROM t WHERE country = 'US'", table)
    assert result["class"] == "A"
    result = predict("SELECT SUM(age) FROM t WHERE country = 'US'", table)
    assert result["class"] == "B"
    assert result["star_tree"]["why_not"]


@pytest.mark.parametrize(
    "count",
    [
        "COUNT(DISTINCT age)",
        "DISTINCTCOUNT(age)",
        "distinct_count(age)",
        "C_OUNT(DISTINCT age)",
        '"COUNT"(DISTINCT age)',
        "DISTINCTCOUNTBITMAP(age)",
        "DISTINCTCOUNT(age) FILTER (WHERE city = 'a')",
    ],
)
def test_exact_distinct_count_is_class_c_despite_an_index(count: str) -> None:
    table = _table(index={"invertedIndexColumns": ["country"]})
    result = predict(f"SELECT {count} FROM t WHERE country = 'US'", table)  # noqa: S608
    assert result["class"] == "C"
    assert result["star_tree"]["predicted"] == "none"


def test_per_column_settings_take_precedence_over_index_lists() -> None:
    table = _table(
        index={
            "bloomFilterColumns": ["city", "country"],
            "bloomFilterConfigs": {"country": {"disabled": True}, "age": {}},
        }
    )
    sql = "SELECT SUM(age) FROM t WHERE "
    assert predict(sql + "country = 'US'", table)["class"] == "C"
    assert predict(sql + "city = 'Atlanta'", table)["class"] == "B"
    assert predict(sql + "age = 42", table)["class"] == "B"


def test_missing_or_malformed_config_is_class_c() -> None:
    for payload in (
        {
            "schema": _SCHEMA,
            "offline": {"tableIndexConfig": {"invertedIndexColumns": 5}},
        },
        {
            "schema": _SCHEMA,
            "offline": {
                "tableIndexConfig": {"starTreeIndexConfigs": [1, {"x": None}]},
                "fieldConfigList": [None, "x", {"name": 3}],
            },
        },
    ):
        table = read_table("t", payload)
        assert table is not None
        assert predict("SELECT SUM(amount) FROM t", table)["class"] == "C"
    bare = Table("t", {}, False, False)
    assert predict("SELECT COUNT(*) FROM t", bare)["class"] == "C"


def test_table_keeps_sanitized_indexes_only() -> None:
    table = _table(index={"invertedIndexColumns": ["city"]}, secret="x")
    part = table.parts["offline"]
    assert part["indexes"]["city"] == ["inverted"]
    assert "secret" not in repr(part)
    assert "parts" not in repr(table)
