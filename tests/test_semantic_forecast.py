"""Tests for the cost forecast of a query from the table config."""

from typing import Any

import pytest

from mcp_pinot.semantic.forecast import predict
from mcp_pinot.semantic.physical import Table, read_table
from mcp_pinot.tenant import bind_predicate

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


_INDEXED = {"invertedIndexColumns": ["country"]}
_US = " FROM t WHERE country = 'US'"
_PAIRS = ("SUM__amount", "COUNT__*")
_LARGE = "SUM(amount) FILTER (WHERE amount > 0)"


def _tree(dimensions: list[str], *pairs: str) -> dict[str, Any]:
    return {"dimensionsSplitOrder": dimensions, "functionColumnPairs": list(pairs)}


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT city, {_LARGE}, COUNT(*){_US} GROUP BY city",
        # Pinot reads the groups on their own, even if every aggregate has a FILTER.
        f"SELECT city, {_LARGE}{_US} GROUP BY city",
        f"SELECT {_LARGE}, COUNT(*){_US}",
        f"SELECT {_LARGE}, COUNT(1){_US}",
        f"SELECT {_LARGE}, COUNT(('yes')){_US}",
        f"SELECT {_LARGE}, COUNT(false){_US}",
        f"SELECT {_LARGE}, COUNT(-1){_US}",
        f"SELECT {_LARGE}, SUM((amount)){_US}",
        f"SELECT city{_US} GROUP BY city ORDER BY {_LARGE} DESC LIMIT 5",
        f"SELECT city{_US} GROUP BY city HAVING {_LARGE} > 100",
        # Only the first FILTER can use the tree. The second OR spans two columns.
        (
            "SELECT SUM(amount) FILTER (WHERE (city = 'x' OR city = 'y') AND age > 2), "
            "COUNT(*) FILTER (WHERE city = 'x' OR city = 'y' AND age > 2)" + _US
        ),
        f"SELECT {_LARGE}, COUNT(*) FILTER (WHERE age = 3){_US}",
        # What compiled metrics write to leave out missing values.
        "SELECT SUM(amount) FILTER (WHERE amount IS NOT NULL), COUNT(*)" + _US,
        "SELECT SUM(amount) FILTER (WHERE amount <> 0), COUNT(*)" + _US,
        "SELECT COUNT(*) FILTER (WHERE city LIKE 'a%'), COUNT(*)" + _US,
        "SELECT COUNT(*) FILTER (WHERE city = 'a' OR age = 3), COUNT(*)" + _US,
        "SELECT SUM(age) FILTER (WHERE city = 'a'), COUNT(*)" + _US,
        "SELECT PERCENTILETDIGEST(age, 95) FILTER (WHERE age > 3), COUNT(*)" + _US,
        # Shapes that the forecast doesn't trust with class A.
        f"SELECT {_LARGE} / COUNT(*){_US}",
        f"SELECT ABS({_LARGE}), COUNT(*){_US}",
        f"SELECT COUNT(*){_US} HAVING {_LARGE} > 5",
        f"SELECT city, COUNT(*){_US} GROUP BY city ORDER BY {_LARGE}",
        f"SELECT city AS c, {_LARGE}{_US} GROUP BY 1",
        f"SELECT UPPER(city) AS c, {_LARGE}{_US} GROUP BY c",
        f"SELECT {_LARGE}, COUNT(*){_US} AND city <> 'a'",
        f"SELECT {_LARGE}, COUNT(*){_US} AND NOT city IN ('a', 'b')",
        f"SELECT {_LARGE}, COUNT(*){_US} AND (city = 'a' OR city = 'b')",
        f"SELECT {_LARGE}, COUNT(*){_US} AND age > ABS(3)",
        f"SELECT x.city, {_LARGE} FROM t x WHERE x.country = 'US' GROUP BY x.city",  # noqa: S608
    ],
)
def test_filtered_aggregate_outside_the_tree_is_mixed_despite_an_index(
    sql: str,
) -> None:
    result = predict(sql, _table(index=_INDEXED))
    assert result["class"] == "C"
    assert result["star_tree"]["predicted"] == "mixed"
    assert any("a filtered aggregate" in why for why in result["star_tree"]["why_not"])


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT {_LARGE}{_US}",
        "SELECT SUM(age), COUNT(*) FILTER (WHERE city = 'a')" + _US,
        f"SELECT {_LARGE}, COUNT(*){_US} AND city LIKE 'a%'",
        f"SELECT {_LARGE}, COUNT(*){_US} AND ts > 5",
        # Pinot may use the tree for this, but the forecast doesn't rely on it.
        "SELECT COUNT(*) FILTER (WHERE city <> 'a'), COUNT(*)" + _US,
        "SELECT COUNT(*) FILTER (WHERE city = 'a'), COUNT(age)" + _US,
        f"SELECT COUNT(*){_US} HAVING COUNT(*) > 5",
    ],
)
def test_index_still_makes_class_b_if_the_query_is_not_mixed(sql: str) -> None:
    result = predict(sql, _table(index=_INDEXED))
    assert result["class"] == "B"
    assert result["star_tree"]["predicted"] == "none"


def test_each_filter_can_use_a_tree_of_its_own() -> None:
    cities = _tree(["country", "city"], "SUM__amount")
    ages = _tree(["country", "age"], "COUNT__*")
    both = _table(index={**_INDEXED, "starTreeIndexConfigs": [cities, ages]})
    total = "SUM(amount) FILTER (WHERE city = 'a')"
    sql = f"SELECT {total}, COUNT(*) FILTER (WHERE age = 3){_US}"
    assert predict(sql, both)["class"] == "A"
    for tree in (cities, ages):
        one = _table(index={**_INDEXED, "starTreeIndexConfigs": [tree]})
        result = predict(sql, one)
        assert (result["class"], result["star_tree"]["predicted"]) == ("C", "mixed")
    # Aggregates with the same FILTER, or with none, are read from one tree.
    for same in ("", " FILTER (WHERE country = 'US')"):
        result = predict(f"SELECT SUM(amount){same}, COUNT(*){same}{_US}", both)
        assert (result["class"], result["star_tree"]["predicted"]) == ("B", "none")
    # The common condition has to be in the tree of every FILTER.
    result = predict(sql + " AND city = 'a'", both)
    assert (result["class"], result["star_tree"]["predicted"]) == ("C", "mixed")


def _sketched(function: str, **parameters: Any) -> Table:
    """Make a table whose tree has COUNT(*) and one sketch of age."""
    pair = {
        "columnName": "age",
        "aggregationFunction": function,
        "functionParameters": parameters,
    }
    tree = _tree(["city", "country"], "COUNT__*") | {"aggregationConfigs": [pair]}
    return _table(index={**_INDEXED, "starTreeIndexConfigs": [tree]})


_HLL, _TDIGEST = "DISTINCTCOUNTHLL", "PERCENTILETDIGEST"
_THETA = "DISTINCTCOUNTTHETASKETCH"


@pytest.mark.parametrize(
    ("call", "function", "parameters", "matches"),
    [
        ("DISTINCTCOUNTHLL(age, 12)", _HLL, {"log2m": 12}, True),
        ("DISTINCTCOUNTHLL(age, 12)", _HLL, {"log2m": "12"}, True),
        ("DISTINCTCOUNTRAWHLL(age, 12)", _HLL, {"log2m": "12"}, True),
        ("DISTINCTCOUNTHLL(age, 10)", _HLL, {"log2m": 12}, False),
        ("DISTINCTCOUNTHLL(age, 12)", _HLL, {}, False),
        ("DISTINCTCOUNTHLL(age, 8)", _HLL, {}, True),
        ("DISTINCTCOUNTHLL(age)", _HLL, {}, False),
        ("DISTINCTCOUNTHLL(age)", _HLL, {"log2m": 8}, False),
        ("DISTINCTCOUNTHLL(age)", _HLL, {"log2m": 12}, False),
        ("PERCENTILETDIGEST(age, 95)", _TDIGEST, {}, True),
        ("PERCENTILETDIGEST(age, 95)", _TDIGEST, {"compressionFactor": "100"}, True),
        ("PERCENTILETDIGEST(age, 95, 100)", _TDIGEST, {}, True),
        ("PERCENTILETDIGEST(age, 95, 200)", _TDIGEST, {}, False),
        ("PERCENTILETDIGEST(age, 95)", _TDIGEST, {"compressionFactor": 200}, False),
        ("PERCENTILETDIGEST95(age)", _TDIGEST, {}, True),
        ("PERCENTILETDIGEST95(age, 200)", _TDIGEST, {"compressionFactor": 200}, True),
        ("PERCENTILERAWTDIGEST95(age, 200)", _TDIGEST, {}, False),
        ("PERCENTILETDIGEST(age, 95, ABS(100))", _TDIGEST, {}, False),
        ("DISTINCTCOUNTHLLPLUS(age)", "DISTINCTCOUNTHLLPLUS", {"p": 14}, True),
        ("DISTINCTCOUNTHLLPLUS(age, 12)", "DISTINCTCOUNTHLLPLUS", {}, False),
        ("DISTINCTCOUNTULL(age, 12)", "DISTINCTCOUNTULL", {}, True),
        ("DISTINCTCOUNTULL(age, 14)", "DISTINCTCOUNTULL", {}, False),
        ("PERCENTILEEST(age, 95)", "PERCENTILEEST", {}, True),
        ("DISTINCTCOUNTTHETASKETCH(age)", _THETA, {}, True),
        ("DISTINCTCOUNTTHETASKETCH(age)", _THETA, {"nominalEntries": 4096}, False),
        ("DISTINCTCOUNTTHETASKETCH(age, 'nominalEntries=65536')", _THETA, {}, False),
    ],
)
def test_filtered_sketch_needs_a_pair_with_its_parameters(
    call: str, function: str, parameters: dict[str, Any], matches: bool
) -> None:
    sql = f"SELECT {call} FILTER (WHERE city = 'a'), COUNT(*){_US}"
    result = predict(sql, _sketched(function, **parameters))
    expected = ("B", "none") if matches else ("C", "mixed")
    assert (result["class"], result["star_tree"]["predicted"]) == expected
    why = " ".join(result["star_tree"]["why_not"])
    assert (f"no {function}__age pair" in why) is not matches


@pytest.mark.parametrize(
    ("call", "kind"),
    [
        ("DISTINCTCOUNTHLL(age, 12)", "C"),
        # The tree doesn't serve this one either, so the whole query scans.
        ("DISTINCTCOUNTHLL(age, 10)", "B"),
        # A broker whose default is 12 would use the tree.
        ("DISTINCTCOUNTHLL(age)", "C"),
    ],
)
def test_sketch_without_a_filter_beside_an_uncovered_one(call: str, kind: str) -> None:
    sql = f"SELECT {call}, COUNT(*) FILTER (WHERE age > 3){_US}"
    assert predict(sql, _sketched(_HLL, log2m=12))["class"] == kind


@pytest.mark.parametrize(
    "same",
    [
        "city = 'a'",
        "\"city\" = 'a'",
        "CITY = 'a'",
        "t.\"City\" = 'a'",
        "((city = 'a'))",
    ],
)
def test_equal_filters_need_one_tree_however_they_are_written(same: str) -> None:
    trees = [
        _tree(["city", "country"], "SUM__amount"),
        _tree(["city", "country"], "COUNT__*"),
    ]
    split = _table(index={**_INDEXED, "starTreeIndexConfigs": trees})
    joined = _table(
        index={
            **_INDEXED,
            "starTreeIndexConfigs": [_tree(["city", "country"], *_PAIRS)],
        }
    )
    sql = (
        f"SELECT SUM(amount) FILTER (WHERE city = 'a' AND country = 'US'), "
        f"COUNT(*) FILTER (WHERE {same} AND \"country\" = 'US'){_US}"
    )
    result = predict(sql, split)
    assert (result["class"], result["star_tree"]["predicted"]) == ("B", "none")
    assert predict(sql, joined)["class"] == "A"
    # Another value is another FILTER, which can use a tree of its own.
    assert predict(sql.replace("'a'", "'b'", 1), split)["class"] == "A"


@pytest.mark.parametrize(
    ("first", "second", "kind"),
    [
        ("age > 3", "age > 03", "B"),
        ("age > 3", "age > (3)", "B"),
        ("age > 3", "age > 4", "A"),
        ("city = '3'", "city = '03'", "A"),
    ],
)
def test_filter_identity_with_literals(first: str, second: str, kind: str) -> None:
    trees = [_tree(["city", "country", "age"], pair) for pair in _PAIRS]
    split = _table(index={**_INDEXED, "starTreeIndexConfigs": trees})
    sql = (
        f"SELECT SUM(amount) FILTER (WHERE {first}), "
        f"COUNT(*) FILTER (WHERE {second}){_US}"
    )
    assert predict(sql, split)["class"] == kind


def test_one_mixed_part_makes_the_table_class_c() -> None:
    table = _table(realtime=True, index=_INDEXED)
    wide = _tree(["city", "country", "amount"], "SUM__amount", "COUNT__*")
    covered = _table(index={**_INDEXED, "starTreeIndexConfigs": [wide]})
    sql = f"SELECT {_LARGE}, COUNT(*){_US}"
    assert predict(sql, covered)["class"] == "A"
    bare = {**table.parts["realtime"], "star_trees": []}
    for realtime in (covered.parts["offline"], bare):
        parts = {"offline": table.parts["offline"], "realtime": realtime}
        object.__setattr__(table, "parts", parts)
        result = predict(sql, table)
        assert (result["class"], result["star_tree"]["predicted"]) == ("C", "mixed")
    # Parts that differ without a mixed FILTER keep their class.
    result = predict("SELECT COUNT(*)" + _US, table)
    assert (result["class"], result["star_tree"]["predicted"]) == ("B", "mixed")


def test_tenant_predicate_keeps_a_mixed_query_class_c() -> None:
    table = _table(index=_INDEXED)
    for aggregate, kind in ((_LARGE, "C"), ("SUM(amount)", "A")):
        sql = f"SELECT {aggregate}, COUNT(*) FROM t WHERE city = 'a'"  # noqa: S608
        bound = bind_predicate(sql, "t", "country = 'US'")
        assert "country" in bound
        assert predict(bound, table)["class"] == kind


@pytest.mark.parametrize("bounds", ["ts >= 10 AND ts < 20", "ts > 10 AND ts <= 20"])
def test_time_range_outside_the_tree_does_not_hide_a_mixed_query(bounds: str) -> None:
    config = {"segmentsConfig": {"timeColumnName": "ts"}, "index": _INDEXED}
    for aggregate in (_LARGE, "COUNT(*) FILTER (WHERE ts > 15)"):
        sql = f"SELECT {aggregate}, COUNT(*){_US} AND {bounds}"
        result = predict(sql, _table(**config))
        assert (result["class"], result["star_tree"]["predicted"]) == ("C", "mixed")


def test_a_column_named_like_an_aggregate_is_only_a_column() -> None:
    schema = {
        **_SCHEMA,
        "metricFieldSpecs": [{"name": "count", "dataType": "DOUBLE"}],
    }
    config = _config(index={**_INDEXED})
    table = read_table("t", {"schema": schema, "offline": config})
    assert table is not None
    result = predict(f'SELECT SUM("count"){_US}', table)
    assert result["class"] == "B"
    assert result["star_tree"]["why_not"] == [
        "offline: the star-tree has no SUM__count pair"
    ]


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
