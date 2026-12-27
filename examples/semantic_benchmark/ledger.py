"""A large synthetic ledger for the top-ten trap (L3).

Pinot trims the groups that each server returns for ``ORDER BY`` an aggregate, to
``max(5 * LIMIT, 5000)`` by default. The ledger is built so that a trim gives a wrong
top ten. It has two halves, ``east`` and ``west``, each to be one segment on its own
server, with more than 5,000 buyers in each. The ten biggest buyers spend in both
halves, and in each half less than any of the 5,500 buyers who are only there. A
server that trims drops all ten.

With one server, or all groups kept, the same query is right.
"""

from datetime import timedelta
import random
from typing import Any

from .corpus import BOTH, CASES, Entry, by, q
from .data import END, SEED, START, ms

TABLE, DATASET = "bench_ledger", "market_ledger"
HALVES = ("east", "west")
TOP, LOCAL = 10, 5500
# Pinot's default minimum of the groups that a server keeps.
TRIM = 5000


def rows() -> list[dict[str, Any]]:
    """Make up the payments, all of one half and then all of the other."""
    chance = random.Random(SEED + 3)  # noqa: S311
    span = ms(END) - ms(START)
    last = ms(END - timedelta(seconds=1))
    found = []
    for half, region in enumerate(HALVES):
        payments = [(1 + rank, 60_000 - 100 * rank) for rank in range(TOP)]
        first = 100_000 * (half + 1)
        payments += [
            (first + i, chance.randrange(70_000, 100_000)) for i in range(LOCAL)
        ]
        for buyer, cents in payments:
            found.append(
                {
                    "payment_ts": ms(START) + chance.randrange(span),
                    "buyer_id": buyer,
                    "region": region,
                    "amount_cents": cents,
                }
            )
        # Data through the end of the last day in both halves.
        found[-1]["payment_ts"] = last
    return found


def table_definition() -> dict[str, Any]:
    """The Pinot schema and OFFLINE table config of the ledger."""
    return {
        "schema": {
            "schemaName": TABLE,
            "dimensionFieldSpecs": [
                {"name": "buyer_id", "dataType": "LONG"},
                {"name": "region", "dataType": "STRING"},
            ],
            "metricFieldSpecs": [{"name": "amount_cents", "dataType": "LONG"}],
            "dateTimeFieldSpecs": [
                {
                    "name": "payment_ts",
                    "dataType": "LONG",
                    "format": "1:MILLISECONDS:EPOCH",
                    "granularity": "1:MILLISECONDS",
                }
            ],
        },
        "tableConfig": {
            "tableName": TABLE,
            "tableType": "OFFLINE",
            "segmentsConfig": {"timeColumnName": "payment_ts", "replication": "1"},
            "tableIndexConfig": {"nullHandlingEnabled": False},
            "tenants": {},
            "metadata": {},
        },
    }


def model() -> dict[str, Any]:
    return {
        "format": "pinot.semantic/v0",
        "id": DATASET,
        "version": "1.0.0",
        "owner": "bench-commerce-data",
        "status": "approved",
        "description": "Synthetic payments to a marketplace, one row per payment.",
        "dataset": {
            "table": TABLE,
            "time": {"column": "payment_ts", "zone": "UTC", "batch_grain": "day"},
        },
        "dimensions": [
            {
                "id": "buyer_id",
                "column": "buyer_id",
                "description": "Internal number of the marketplace buyer.",
                "synonyms": ["buyer"],
            }
        ],
        "measures": [
            {"id": "paid_cents", "aggregation": "sum", "column": "amount_cents"}
        ],
        "metrics": [
            {
                "id": "marketplace_spend",
                "description": "Money that buyers paid to the marketplace, in USD.",
                "synonyms": ["total spend"],
                "measure": "paid_cents",
                "scale": 0.01,
                "unit": "USD",
            }
        ],
        "policy": {"max_time_range": "P92D", "max_rows": 1000, "max_groups": 20000},
    }


def gold() -> list[list[Any]]:
    """The top ten buyers, from all rows of both halves."""
    total: dict[int, int] = {}
    for row in rows():
        total[row["buyer_id"]] = total.get(row["buyer_id"], 0) + row["amount_cents"]
    ranked = sorted(total.items(), key=lambda item: (-item[1], item[0]))
    return [[buyer, cents / 100] for buyer, cents in ranked[:TOP]]


def entry() -> Entry:
    """The L3 case, which replaces a top ten over a few hundred customers."""
    arguments = q(
        ["marketplace_spend"],
        BOTH,
        ["buyer_id"],
        order_by=[by("marketplace_spend"), by("buyer_id", dimension=True)],
        limit=TOP,
        dataset=DATASET,
    )
    expect = {
        "status": "truncated",
        "columns": ["buyer_id", "marketplace_spend"],
        "rows": gold(),
        "tolerance": 0.005,
    }
    question = (
        "Who were the top 10 marketplace buyers by total spend in October and "
        "November 2026? Give buyer ids and USD spent; break ties by the lower id."
    )
    return Entry(
        "trap.l3_top10_buyers",
        "trap",
        question,
        "query_metrics",
        arguments,
        expect,
        ("L3", "top-n", "multi-server"),
    )


def add_case() -> None:
    CASES.append(entry())
