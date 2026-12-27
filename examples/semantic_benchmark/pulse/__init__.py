"""Generate the synthetic Pulse subset for the semantic benchmark.

The numbered purposes inform these new questions, SQL and rows. No external
examples, answers or partner data are shipped. Template coverage is by design.
"""

import json
import sqlite3
from typing import Any

from ..corpus import Entry
from . import reference
from .catalog import CAP, END, HOUR, PURPOSES, START, TABLE, Purpose, ms

IDS = ["event_id", "session_id", "user_id", "account_id"]
METRICS = ["sale_cents", "items", "points", "duration_ms", "scroll_pct"]
TEXT = [
    "action_name",
    "page_path",
    "platform",
    "country",
    "channel",
    "properties",
    "profile",
]
# The Pinot table projects these properties at ingestion. The SQL reference
# extracts them independently from the raw payloads.
ATTRIBUTES = ["plan_name", "variant", "trial", "device", "page_group", "fault"]
TRAITS = ["industry", "stage", "loyalty"]
# Durations are whole milliseconds, and Pinot's t-digest estimate of a percentile
# moves with the segment layout. Half a millisecond still rounds to the exact rank.
PERCENTILE_TOLERANCE_MS = 0.5


def encode(value: Any) -> bytes:
    return (
        json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
    ).encode()


def table_definition() -> dict[str, Any]:
    """Schema and table config for a disposable OFFLINE QuickStart table."""
    dimensions = dict.fromkeys([*IDS, "minute_ms"], "LONG")
    dimensions.update(dict.fromkeys(TEXT + ATTRIBUTES + TRAITS, "STRING"))
    dimensions.update(
        dict.fromkeys(("has_marker", "express", "risk_pct", "cart_cents"), "INT")
    )
    schema = {
        "schemaName": TABLE,
        "dimensionFieldSpecs": [
            {"name": name, "dataType": kind} for name, kind in dimensions.items()
        ],
        "metricFieldSpecs": [{"name": name, "dataType": "LONG"} for name in METRICS],
        "dateTimeFieldSpecs": [
            {
                "name": "event_ms",
                "dataType": "LONG",
                "format": "1:MILLISECONDS:EPOCH",
                "granularity": "1:MILLISECONDS",
            }
        ],
    }
    config = {
        "tableName": TABLE,
        "tableType": "OFFLINE",
        "segmentsConfig": {"timeColumnName": "event_ms", "replication": "1"},
        "tableIndexConfig": {"nullHandlingEnabled": False},
        "tenants": {},
        "metadata": {},
    }
    return {"tableName": TABLE, "schema": schema, "offline": config}


def events() -> list[dict[str, Any]]:
    """One row per hour, a denser final hour and a sentinel at the exclusive end."""
    times = [ms(START) + i * 3_600_000 for i in range(168)]
    times.extend(ms(HOUR) + 1_000 + 6_000 * i for i in range(600))
    times.append(ms(END))
    rows = []
    for i, stamp in enumerate(times):
        session = i // 4 + 1
        user = (session - 1) % 77 + 1
        platform = ("web", "ios", "android")[session % 3]
        basket = 500 + (i * 337) % 16_000
        flags = ["save", "express"] if session % 5 else ["save"]
        props = {
            "plan_name": ("starter", "plus", "business", "pro")[user % 4],
            "variant": "AB"[user // 4 % 2],
            "trial": ("plum", "pear", "fig")[user % 3],
            "device": f"model-{user % 19:02d}",
            "flags": flags,
            "cart_cents": basket,
        }
        if i % 9 == 0:
            props["fault"] = "declined" if i % 27 == 0 else "timeout"
        if i % 131 == 0:
            props["marker"] = i
        if i % 7:
            props["page_group"] = ("home", "search", "detail", "cart")[i % 4]
        traits = {
            "industry": ("energy", "food", "health")[user % 3],
            "stage": ("new", "returning", "steady")[user // 3 % 3],
            "loyalty": ("oak", "ash", "elm")[user // 2 % 3],
            "risk_pct": user * 17 % 100,
        }
        rows.append(
            {
                "event_id": i + 1,
                "session_id": session,
                "user_id": user,
                "account_id": user % 11 + 1,
                "event_ms": stamp,
                "minute_ms": stamp // 60_000 * 60_000,
                "action_name": "checkout"
                if "fault" in props
                else ("open", "search", "view", "checkout")[i % 4],
                "page_path": f"/view/{i % 13}",
                "platform": platform,
                "country": ("CA", "GB", "DE", "JP")[user % 4],
                "channel": ("email", "direct", "search", "social")[user // 4 % 4],
                "sale_cents": basket if i % 4 == 3 and "fault" not in props else 0,
                "items": 1 + i % 5,
                "points": i * 7 % 101,
                "scroll_pct": i * 3 % 101,
                "duration_ms": 50 + 25 * (i % 17),
                "properties": encode(props).decode().strip(),
                "profile": encode(traits).decode().strip(),
                **{key: props.get(key, "unknown") for key in ATTRIBUTES},
                "fault": props.get("fault", "none"),
                "has_marker": int("marker" in props),
                "express": int("express" in flags),
                "cart_cents": basket,
                **traits,
            }
        )
    return rows


def model() -> dict[str, Any]:
    """The approved status enables local replay of this synthetic fixture only."""
    return {
        "format": "pinot.semantic/v0",
        "id": TABLE,
        "version": "1.0.0",
        "owner": "synthetic-fixture",
        "status": "approved",
        "description": "Synthetic product events for local conformance checks only.",
        "dataset": {"table": TABLE, "time": {"column": "event_ms", "zone": "UTC"}},
        "dimensions": [
            {"id": name, "column": name}
            for name in ("platform", "account_id", "action_name", "country")
        ],
        "measures": [{"id": "event_rows", "aggregation": "count"}],
        "metrics": [
            {"id": "events", "measure": "event_rows", "description": "Event count."}
        ],
        "verified_queries": [
            {
                "id": f"q{i:02}",
                "question": purpose.title,
                "verified": {"by": "synthetic-fixture-tests", "at": END},
                "sql": purpose.sql(template=True),
            }
            for i, purpose in PURPOSES.items()
        ],
        "policy": {"max_groups": CAP, "max_rows": CAP},
    }


def _load(db: sqlite3.Connection, rows: list[dict[str, Any]]) -> None:
    """Only the base event and JSON payloads are visible to the reference SQL."""
    columns = ["event_ms", *IDS, *METRICS, *TEXT]
    fields = ", ".join(
        f"{c} {'TEXT' if c in TEXT else 'INTEGER'} NOT NULL" for c in columns
    )
    db.execute(f"CREATE TABLE raw_events ({fields}, PRIMARY KEY (event_id)) STRICT")
    slots = ", ".join(":" + c for c in columns)
    db.executemany(f"INSERT INTO raw_events VALUES ({slots})", rows)  # noqa: S608
    db.execute("""
        CREATE VIEW pulse_events AS SELECT *,
          event_ms / 60000 * 60000 AS minute_ms,
          properties ->> '$.plan_name' AS plan_name,
          properties ->> '$.variant' AS variant,
          properties ->> '$.trial' AS trial,
          properties ->> '$.device' AS device,
          properties ->> '$.cart_cents' AS cart_cents,
          COALESCE(properties ->> '$.page_group', 'unknown') AS page_group,
          COALESCE(properties ->> '$.fault', 'none') AS fault,
          json_type(properties, '$.marker') IS NOT NULL AS has_marker,
          EXISTS (SELECT 1 FROM json_each(properties, '$.flags')
                  WHERE value = 'express') AS express,
          profile ->> '$.industry' AS industry,
          profile ->> '$.stage' AS stage,
          profile ->> '$.loyalty' AS loyalty,
          profile ->> '$.risk_pct' AS risk_pct
        FROM raw_events
    """)


def _sql_reference(purpose: Purpose) -> str:
    """The template's query on SQLite, to cross-check the gold of ``reference``."""
    # SQLite TOTAL mirrors Pinot SUM's double output. The integer cents fit exactly.
    sql = purpose.sql().replace("SUM(", "TOTAL(")
    if "PERCENTILETDIGEST" not in sql:
        return sql.replace("MAX(event_ms)", "CAST(MAX(event_ms) AS REAL)")
    # The oracle computes exact nearest ranks. It never estimates with a sketch.
    return f"""WITH ranked AS (
        SELECT platform, duration_ms,
               ROW_NUMBER() OVER (
                   PARTITION BY platform ORDER BY duration_ms, event_id
               ) AS r,
               COUNT(*) OVER (PARTITION BY platform) AS n
        FROM pulse_events
        WHERE event_ms >= {ms(purpose.start)} AND event_ms < {ms(END)}
    )
    SELECT platform,
           MIN(CASE WHEN 100*r >= 50*n THEN duration_ms END) * 1.0 AS p50,
           MIN(CASE WHEN 100*r >= 95*n THEN duration_ms END) * 1.0 AS p95,
           MIN(CASE WHEN 100*r >= 99*n THEN duration_ms END) * 1.0 AS p99,
           COUNT(*) AS events
    FROM ranked GROUP BY platform ORDER BY platform LIMIT {CAP + 1}"""  # noqa: S608


def _answer(db: sqlite3.Connection, sql: str, top: int) -> dict[str, Any]:
    result = db.execute(sql)
    rows = [list(row) for row in result.fetchmany(CAP + 1)]
    if len(rows) > CAP:
        raise ValueError(f"Incomplete reference answer: more than {CAP} rows")
    if not rows:
        raise ValueError("Empty reference answer")
    return {
        "status": "truncated" if top and len(rows) > top else "complete",
        "columns": [spec[0] for spec in result.description],
        "rows": rows[:top] if top else rows,
        "ordered": True,
        "tolerance": 1e-10 if "AVG(" in sql else 0,
    }


def _gold(number: int, purpose: Purpose, decoded: list) -> dict[str, Any]:
    window = [e for e in decoded if ms(purpose.start) <= e["event_ms"] < ms(END)]
    columns, rows = reference.answer(number, window, ms(END))
    if len(rows) > CAP or not rows:
        raise ValueError(f"Pulse Q{number} has {len(rows)} reference rows")
    # The scorer applies a tolerance to fractional gold only, so counts and names
    # stay exact. Q22's only fractional cells are its percentiles.
    if number == 22:
        tolerance = PERCENTILE_TOLERANCE_MS
    elif any(name.startswith("mean_") for name in columns):
        # As for the other averages and shares: an agent writes four decimals.
        tolerance = 0.0005
    else:
        tolerance = 0
    return {
        "status": "truncated"
        if purpose.top and len(rows) > purpose.top
        else "complete",
        "columns": columns,
        "rows": rows[: purpose.top] if purpose.top else rows,
        "ordered": True,
        "tolerance": tolerance,
    }


def entries() -> list[Entry]:
    """Compute the 31 product analytics answers without the compiler or its SQL."""
    decoded = reference.decode(events())
    cases = []
    for number, purpose in PURPOSES.items():
        name = f"q{number:02}"
        cases.append(
            Entry(
                id=f"pulse.{name}",
                category="pulse",
                question=purpose.question,
                tool="run_verified_query",
                arguments={
                    "dataset": TABLE,
                    "id": name,
                    "time": {"start": purpose.start, "end": END},
                    "limit": purpose.top or CAP,
                },
                expect=_gold(number, purpose, decoded),
                tags=("template",),
                gold_sql=purpose.sql(),
                notes=f"Pulse Q{number}, synthetic reconstruction, unreviewed.",
            )
        )
    return cases
