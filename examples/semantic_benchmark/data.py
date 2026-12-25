"""The fixed, synthetic data of the benchmark.

Two tables, made up from a seeded generator so that every checkout has the same rows:

- ``bench_orders``: one row per order of two synthetic tenants, ``alpha`` and ``beta``,
  from 2026-10-01 to 2026-12-01 UTC. It spans the end of daylight saving time in New
  York (2026-11-01) and has rows exactly on day boundaries.
- ``bench_customers``: one row per customer, for the join cases. It has no time.

Nothing here comes from a customer or a partner. The values are chosen to make the
traps of the design reachable: missing values stored as defaults, a dirty lower-case
country, test orders that a default filter removes, empty groups and a group whose
ratio has no denominator.
"""

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
import random
from typing import Any

SEED = 20261218
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
START = datetime(2026, 10, 1, tzinfo=UTC)
END = datetime(2026, 12, 1, tzinfo=UTC)
ORDERS, CUSTOMERS = "bench_orders", "bench_customers"
TENANTS = ("alpha", "beta")

# Column types, in the form the controller reports them.
ORDER_DIMENSIONS = {
    "order_id": "LONG",
    "tenant": "STRING",
    "customer_id": "LONG",
    "channel": "STRING",
    "country": "STRING",
    "category": "STRING",
    "status": "STRING",
    "warehouse": "STRING",
    "customer_email": "STRING",
    "is_test": "BOOLEAN",
}
ORDER_METRICS = {
    "amount_cents": "LONG",
    "discount_cents": "LONG",
    "refund_cents": "LONG",
    "items": "INT",
    "delivery_days": "INT",
    "rating": "INT",
}
ORDER_TIMES = {"order_ts": {"dataType": "LONG", "format": "1:MILLISECONDS:EPOCH"}}
CUSTOMER_DIMENSIONS = {
    "customer_id": "LONG",
    "tenant": "STRING",
    "tier": "STRING",
    "region": "STRING",
}
CUSTOMER_METRICS: dict[str, str] = {}
CUSTOMER_TIMES = {"signup_ts": {"dataType": "LONG", "format": "1:MILLISECONDS:EPOCH"}}

_PRICES = {
    "books": (800, 6000),
    "electronics": (4000, 90000),
    "grocery": (1500, 12000),
    "toys": (1000, 15000),
    "apparel": (2000, 25000),
}
_COUNTRIES = {
    "alpha": ["US", "US", "US", "DE", "DE", "IN", "GB"],
    "beta": ["US", "US", "DE", "BR", "BR", "IN"],
}


def ms(at: datetime) -> int:
    """Milliseconds since 1970 of an aware time."""
    return (at - EPOCH) // timedelta(milliseconds=1)


def at(text: str) -> datetime:
    """Read an ISO time, in UTC unless it says otherwise."""
    found = datetime.fromisoformat(text)
    return found if found.tzinfo else found.replace(tzinfo=UTC)


def customers() -> list[dict[str, Any]]:
    """Make up the customers of both tenants, the same ones each time."""
    chance = random.Random(SEED + 1)  # noqa: S311
    rows = []
    for tenant, first, count in (("alpha", 1001, 150), ("beta", 2001, 120)):
        for customer in range(first, first + count):
            signed = START - timedelta(days=chance.randrange(0, 400))
            rows.append(
                {
                    "customer_id": customer,
                    "tenant": tenant,
                    "tier": chance.choice(["gold", "silver", "silver", "bronze"] * 2),
                    "region": chance.choice(["NA", "NA", "EMEA", "APAC"]),
                    "signup_ts": ms(signed),
                }
            )
    return rows


def _boundaries() -> list[datetime]:
    """Times exactly on, and just before, day boundaries in UTC and New York."""
    return [
        at("2026-11-15T00:00:00"),
        at("2026-11-15T23:59:59.999"),
        at("2026-11-16T00:00:00"),
        at("2026-11-01T04:00:00"),  # midnight in New York, before the change
        at("2026-11-01T05:30:00"),  # the repeated hour in New York
        at("2026-11-01T06:30:00"),
        at("2026-11-02T04:59:59.999"),  # last moment of the 25-hour day
        at("2026-11-02T05:00:00"),  # first moment of the next New York day
        at("2026-11-10T18:29:59.999"),  # just before midnight in Kolkata
        at("2026-11-10T18:30:00"),  # midnight in Kolkata
    ]


def orders() -> list[dict[str, Any]]:
    """Make up the orders. None stands for a missing value."""
    chance = random.Random(SEED)  # noqa: S311
    span = ms(END) - ms(START)
    times = sorted(ms(START) + chance.randrange(span) for _ in range(2400))
    times = sorted(times + [ms(moment) for moment in _boundaries()])
    by_tenant = {
        "alpha": list(range(1001, 1141)),  # ten alpha customers never order
        "beta": list(range(2001, 2111)),
    }
    rows = []
    for index, stamp in enumerate(times):
        tenant = "alpha" if chance.random() < 0.6 else "beta"
        category = chance.choice(sorted(_PRICES))
        low, high = _PRICES[category]
        amount = chance.randrange(low, high)
        status = chance.choices(
            ["delivered", "shipped", "returned", "cancelled"], [70, 10, 8, 12]
        )[0]
        channel = chance.choices(["web", "ios", "android", None], [45, 25, 20, 10])[0]
        country = chance.choice(_COUNTRIES[tenant])
        if country == "US" and chance.random() < 0.04:
            country = "us"  # a dirty value, written by an old client
        discounted = chance.random() < 0.3
        discount = amount * chance.randrange(5, 26) // 100 if discounted else 0
        delivered = status in {"delivered", "returned"}
        customer = chance.choice(by_tenant[tenant])
        row = {
            "order_ts": stamp,
            "order_id": 500_000 + index,
            "tenant": tenant,
            "customer_id": customer,
            "channel": channel,
            "country": country,
            "category": category,
            "status": status,
            "warehouse": chance.choice(["north", "south", "west"]),
            "customer_email": f"customer{customer}@example.invalid",
            "is_test": chance.random() < 0.03,
            "amount_cents": amount,
            "discount_cents": discount,
            "refund_cents": amount - discount if status == "returned" else 0,
            "items": chance.randrange(1, 6),
            "delivery_days": chance.randrange(1, 10) if delivered else None,
            "rating": chance.randrange(1, 6)
            if delivered and chance.random() < 0.4
            else None,
        }
        rows.append(_shaped(row))
    return rows


def _shaped(row: dict[str, Any]) -> dict[str, Any]:
    """Make the rows that some traps need, whatever the generator drew."""
    day = datetime.fromtimestamp(row["order_ts"] / 1000, UTC).date().isoformat()
    # No android order from Germany on 2026-11-10, so that a group is empty.
    if day == "2026-11-10" and row["channel"] == "android" and row["country"] == "DE":
        row["channel"] = "ios"
    # Every android order of 2026-11-20 is still on its way, so its return rate has no
    # denominator.
    if day == "2026-11-20" and row["channel"] == "android":
        row |= {"status": "shipped", "refund_cents": 0}
        row |= {"delivery_days": None, "rating": None}
    return row


def tables() -> list[tuple[str, list[dict[str, Any]]]]:
    """Each table, with its rows."""
    return [(ORDERS, orders()), (CUSTOMERS, customers())]


def definition(name: str) -> Mapping[str, Any]:
    """The column types of a table, by kind, as data.json describes them."""
    if name == ORDERS:
        return {
            "dimensions": ORDER_DIMENSIONS,
            "metrics": ORDER_METRICS,
            "times": ORDER_TIMES,
        }
    return {
        "dimensions": CUSTOMER_DIMENSIONS,
        "metrics": CUSTOMER_METRICS,
        "times": CUSTOMER_TIMES,
    }


def pinot_schema(name: str) -> dict[str, Any]:
    """The Pinot schema of a table, to load the rows into a real Pinot."""
    parts = definition(name)

    def specs(columns: Mapping[str, Any], **more: Any) -> list[dict[str, Any]]:
        return [
            {"name": column, **more}
            | (spec if isinstance(spec, dict) else {"dataType": spec})
            for column, spec in columns.items()
        ]

    return {
        "schemaName": name,
        "enableColumnBasedNullHandling": True,
        "dimensionFieldSpecs": specs(parts["dimensions"]),
        "metricFieldSpecs": specs(parts["metrics"]),
        "dateTimeFieldSpecs": specs(parts["times"], granularity="1:MILLISECONDS"),
    }


def pinot_table_config(name: str) -> dict[str, Any]:
    """An OFFLINE table config with null vectors."""
    time_column = next(iter(definition(name)["times"]))
    return {
        "tableName": name,
        "tableType": "OFFLINE",
        "segmentsConfig": {"timeColumnName": time_column, "replication": "1"},
        "tableIndexConfig": {"nullHandlingEnabled": True},
        "tenants": {},
        "metadata": {},
    }
