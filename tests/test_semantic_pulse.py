"""Checks for the synthetic product analytics subset of the benchmark."""

from contextlib import closing
import sqlite3

from examples.semantic_benchmark.pulse import _load, _sql_reference, entries, events
from examples.semantic_benchmark.pulse.catalog import CAP, PURPOSES
import pytest

from mcp_pinot.semantic.evaluation import Expect, problems_of


def test_product_analytics_reference():
    cases = entries()
    assert [case.id for case in cases] == [f"pulse.q{i:02}" for i in range(1, 32)]
    answers = {case.id: case.expect["rows"] for case in cases}
    assert answers["pulse.q01"] == [[768]]  # Excludes the event exactly at the end.
    assert answers["pulse.q04"] == [[6]]  # The marker with value zero counts too.
    assert answers["pulse.q06"] == [[92, 164636]]
    assert answers["pulse.q25"] == [[5000]]
    assert answers["pulse.q27"] == [[77, 151]]


def test_the_gold_agrees_with_the_templates_sql_without_sharing_it():
    """Two readings of each question: plain Python (the gold) and the template SQL."""
    with closing(sqlite3.connect(":memory:")) as db:
        _load(db, events())
        for case, purpose in zip(entries(), PURPOSES.values(), strict=True):
            result = db.execute(_sql_reference(purpose))
            rows = [list(row) for row in result.fetchall()]
            assert len(rows) <= CAP
            assert [spec[0] for spec in result.description] == case.expect["columns"]
            want = case.expect["rows"]
            assert len(want) == min(len(rows), purpose.top or len(rows))
            for got, line in zip(rows, want, strict=False):
                assert got == pytest.approx(line, abs=1e-9), case.id


def test_averages_accept_four_decimals():
    averaged = {
        case.id: case.expect["tolerance"]
        for case in entries()
        if any(name.startswith("mean_") for name in case.expect["columns"])
    }
    assert averaged
    assert set(averaged.values()) == {0.0005}


@pytest.mark.parametrize(
    ("column", "value", "passes"),
    [
        # A single-segment load on a real Pinot gave these two estimates.
        ("p50", 250.3472222, True),
        ("p95", 449.6875, True),
        ("p99", 450.5, True),
        ("p99", 449.5, True),
        ("p99", 450.500001, False),
        ("p99", 449.499999, False),
        ("events", 202, False),
        ("events", 200, False),
        ("events", 201.0, False),
        ("platform", "Web", False),
    ],
)
def test_only_percentiles_have_half_a_millisecond(column, value, passes):
    expect = Expect(**next(c.expect for c in entries() if c.id == "pulse.q22"))
    rows = [list(row) for row in expect.rows]
    web = next(row for row in rows if row[0] == "web")
    assert web == ["web", 250.0, 450.0, 450.0, 201]
    web[expect.columns.index(column)] = value
    result = {
        "status": expect.status,
        "columns": [{"name": name} for name in expect.columns],
        "rows": rows,
        "row_count": len(rows),
    }
    assert (not problems_of(expect, result)) is passes
