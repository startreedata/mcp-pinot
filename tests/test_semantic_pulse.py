"""Checks for the synthetic product analytics subset of the benchmark."""

from contextlib import closing
import sqlite3

from examples.semantic_benchmark.pulse import _answer, entries
from examples.semantic_benchmark.pulse.catalog import CAP
import pytest


def test_product_analytics_reference():
    cases = entries()
    assert [case.id for case in cases] == [f"pulse.q{i:02}" for i in range(1, 32)]
    answers = {case.id: case.expect["rows"] for case in cases}
    assert answers["pulse.q01"] == [[768]]  # Excludes the event exactly at the end.
    assert answers["pulse.q04"] == [[6]]  # The marker with value zero counts too.
    assert answers["pulse.q06"] == [[92, 164636]]
    assert answers["pulse.q25"] == [[5000]]
    assert answers["pulse.q27"] == [[77, 151]]


def test_reference_detects_overflow_before_taking_the_top_five():
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE events (id INTEGER PRIMARY KEY)")
        db.executemany("INSERT INTO events VALUES (?)", ((i,) for i in range(CAP + 1)))
        with pytest.raises(ValueError, match="Incomplete reference"):
            _answer(db, "SELECT id FROM events ORDER BY id LIMIT 257", top=5)
