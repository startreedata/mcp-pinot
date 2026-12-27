"""The semantic layer on a real Pinot, against numbers computed from the raw rows.

This needs Pinot's batch quickstart, and adds five small tables to it:

    MCP_PINOT_QUICKSTART=1 pytest tests/test_semantic_quickstart.py
"""

from collections import defaultdict
import hashlib
import json
import os
from pathlib import Path
import random
import re
import sys
import time

from examples.semantic_benchmark import build, data, ledger, pulse
from fastmcp import Client
from fastmcp.client.transports import StdioTransport
from fastmcp.exceptions import ToolError
import pytest
import requests
from semantic_pinot import END, events_model, events_table, serve
from test_semantic_random import METRICS, ROWS, a_world, check

from mcp_pinot.config import PinotConfig
from mcp_pinot.pinot_client import PinotClient
from mcp_pinot.semantic import evaluation
from mcp_pinot.semantic.cli import main
from mcp_pinot.semantic.loader import load_models
from mcp_pinot.semantic.request import QueryRequest, VerifiedRequest
from mcp_pinot.semantic.service import Service

pytestmark = pytest.mark.skipif(
    not os.environ.get("MCP_PINOT_QUICKSTART"), reason="needs Pinot's quickstart"
)

ROOT = Path(__file__).parent.parent
MODELS = str(ROOT / "examples" / "semantic_models")
CONTROLLER = os.environ.get("PINOT_CONTROLLER_URL", "http://localhost:9000")
BROKER = os.environ.get("PINOT_BROKER_URL", "http://localhost:8000")
# The last seven days in airlineStats, 2014-01-25 to 2014-01-31.
WEEK = range(16095, 16102)
# A reused QuickStart can have older fixtures with the same row count.
_FIXTURE = hashlib.sha256(json.dumps(ROWS, sort_keys=True).encode()).hexdigest()[:12]
TABLES = {
    True: f"semantic_events_{_FIXTURE}",
    False: f"semantic_events_plain_{_FIXTURE}",
}


def sql(statement: str, *, use_tree: bool = True) -> list[list]:
    """Send a statement straight to the broker."""
    payload = {"sql": statement}
    if not use_tree:
        payload["queryOptions"] = "useMultistageEngine=false;useStarTree=false"
    answer = requests.post(f"{BROKER}/query/sql", json=payload, timeout=60)
    answer.raise_for_status()
    content = answer.json()
    assert not content["exceptions"], content
    return content["resultTable"]["rows"]


@pytest.fixture(scope="module")
def pinot():
    host, port = BROKER.split("://")[1].split(":")
    return PinotClient(
        PinotConfig(
            controller_url=CONTROLLER,
            broker_host=host,
            broker_port=int(port),
            broker_scheme=BROKER.split("://")[0],
            username=None,
            password=None,
            token=None,
            database="",
            use_msqe=True,
        )
    )


@pytest.fixture(scope="module")
def flights():
    """Read all of airlineStats, with None for what Pinot stores as missing."""
    columns = [
        *("DaysSinceEpoch", "Carrier", "Origin", "Dest", "TailNum", "Cancelled"),
        *("CancellationCode", "Diverted", "DepTime", "DepDelay", "ArrDelay"),
        *("ArrDel15", "Distance", "DistanceGroup"),
    ]
    rows = sql(f'SELECT "{'", "'.join(columns)}" FROM "airlineStats" LIMIT 100000')  # noqa: S608
    assert len(rows) == 9746
    missing = {-(2**31), "null"}
    return [
        {
            name: None if cell in missing else cell
            for name, cell in zip(columns, row, strict=True)
        }
        for row in rows
    ]


@pytest.fixture(scope="module")
def tables():
    """Create the table of the random events, with and without null vectors."""
    rows = [json.dumps(row).encode() for row in ROWS]
    for nulls, name in TABLES.items():
        definition = events_table(name, nulls=nulls)
        config = {"tableType": "OFFLINE", "tenants": {}, "metadata": {}}
        config |= definition["offline"]
        config["segmentsConfig"]["replication"] = "1"
        ensure_table(definition["schema"], config, rows)
    return TABLES


def ensure_table(schema: dict, config: dict, rows: list[bytes]) -> None:
    """Load a fresh fixture once, then wait until all rows reach the broker."""
    name = schema["schemaName"]
    known = requests.get(f"{CONTROLLER}/tables", timeout=60).json()["tables"]
    if name not in known:
        schemas = requests.get(f"{CONTROLLER}/schemas", timeout=60)
        schemas.raise_for_status()
        assert name not in schemas.json(), f"Refusing to replace existing schema {name}"
        load(schema, config, rows)
    deadline = time.monotonic() + 90
    # A table without its segments counts nothing, or isn't known to the broker.
    while True:
        content = requests.post(
            f"{BROKER}/query/sql",
            json={"sql": f'SELECT COUNT(*) FROM "{name}"'},  # noqa: S608
            timeout=60,
        ).json()
        if not content["exceptions"]:
            [[count]] = content["resultTable"]["rows"]
            assert count <= len(rows), f"{name} has rows of something else"
            if count == len(rows):
                return
        assert time.monotonic() < deadline, f"{name} doesn't get its rows"
        time.sleep(1)


def load(schema: dict, config: dict, rows: list[bytes]) -> None:
    name = schema["schemaName"]
    for path, content in (("schemas", schema), ("tables", config)):
        answer = requests.post(f"{CONTROLLER}/{path}", json=content, timeout=60)
        assert answer.ok, answer.text
    # Several segments, so that Pinot has something to merge.
    for part in range(3):
        lines = b"\n".join(rows[part::3])
        answer = requests.post(
            f"{CONTROLLER}/ingestFromFile",
            params={
                "tableNameWithType": f"{name}_OFFLINE",
                "batchConfigMapStr": '{"inputFormat": "json"}',
            },
            files={"file": (f"{name}_{part}.json", lines)},
            timeout=120,
        )
        assert answer.ok, answer.text


@pytest.fixture(scope="module")
def benchmark(tmp_path_factory) -> Path:
    folder = tmp_path_factory.mktemp("benchmark")
    files = build.write(folder)
    for name in (data.ORDERS, data.CUSTOMERS, pulse.TABLE, ledger.TABLE):
        spec = json.loads(files[f"data/{name}.table.json"])
        rows = files[f"data/{name}.jsonl"].splitlines()
        ensure_table(spec["schema"], spec["tableConfig"], rows)
    return folder


@pytest.mark.parametrize("scope", sorted(build.SCOPES))
def test_benchmark_replay_on_pinot(pinot, benchmark, scope):
    """Replay the fixed scope's cases, including calls after clarification."""
    models = load_models(benchmark / "models" / scope)
    assert not models.problems, models.problems
    service = Service(models, pinot, now=lambda: data.ms(data.END) + 23 * 86_400_000)
    corpus, _ = evaluation.load_cases(benchmark / "replay" / f"{scope}.json")
    assert evaluation.check(service, corpus) == []


def mean(values: list) -> float:
    return sum(values) / len(values)


def week_by_carrier(flights: list[dict]) -> dict[str, dict[str, float]]:
    """Compute the example's metrics for each airline in the last seven days."""
    groups = defaultdict(list)
    for flight in flights:
        if flight["DaysSinceEpoch"] in WEEK:
            groups[flight["Carrier"]].append(flight)
    found = {}
    for carrier, rows in groups.items():

        def held(column: str, rows: list[dict] = rows) -> list:
            return [row[column] for row in rows if row[column] is not None]

        cancelled = sum(row["Cancelled"] == 1 for row in rows)
        found[carrier] = {
            "total_flights": len(rows),
            "cancelled_flights": cancelled,
            "flown_flights": len(rows) - cancelled,
            "cancellation_rate": cancelled / len(rows),
            "late_flights": sum(held("ArrDel15")),
            "late_arrival_rate": mean(held("ArrDel15")),
            "avg_arrival_delay": mean(held("ArrDelay")),
            "avg_departure_delay": mean(held("DepDelay")),
            "aircraft": len(set(held("TailNum"))),
        }
    return found


def test_the_guide_shows_what_the_command_prints(pinot, capsys):
    guide = (ROOT / "docs" / "semantic-layer.md").read_text(encoding="utf-8")
    command = r"```bash\nmcp-pinot semantic query \S+ '(.*?)'\n```\n\n```text\n(.*?)```"
    [(request, output)] = re.findall(command, guide, re.DOTALL)
    assert main(["query", MODELS, request], pinot) == 0
    assert capsys.readouterr().out == output


def test_the_rules_of_the_example_are_true(flights):
    for flight in flights:
        is_cancelled = flight["Cancelled"] == 1
        has_arrived = not is_cancelled and flight["Diverted"] == 0
        never_left = is_cancelled and flight["DepTime"] is None
        assert (flight["ArrDelay"] is not None) == has_arrived
        assert (flight["DepDelay"] is None) == never_left
        assert (flight["CancellationCode"] is not None) == is_cancelled


def test_the_example_model_fits_its_table(pinot, capsys):
    assert main(["validate", MODELS], pinot) == 0
    assert "no errors" in capsys.readouterr().out


def test_compile_predicts_the_tree_on_whole_days(pinot, capsys):
    request = {"metrics": ["total_flights"], "time": {"last": 7, "unit": "day"}}
    assert main(["compile", MODELS, json.dumps(request), "--json"], pinot) == 0
    plan = json.loads(capsys.readouterr().out)
    assert plan["cost"]["answer_query_sent"] is False
    tree = plan["cost"]["prediction"]["star_tree"]
    assert tree["predicted"] == "segments_wholly_inside_range"
    statement = plan["plan"]["sql"]
    assert any(
        "FILTER_STARTREE_INDEX" in row[0]
        for row in sql("EXPLAIN PLAN FOR " + statement)
    )
    assert sql(statement) == sql(statement, use_tree=False) == [[2157]]


def test_the_checked_in_cases_match_quickstart(pinot):
    cases = ROOT / "examples" / "semantic_eval" / "airline_stats.json"
    assert main(["eval", MODELS, str(cases)], pinot) == 0


def test_a_draft_reads_as_a_model(pinot, tmp_path):
    draft = tmp_path / "flights.yaml"
    assert main(["init", "airlineStats", "--output", str(draft)], pinot) == 0
    assert main(["validate", "--offline", str(draft)], pinot) == 0


@pytest.mark.asyncio
async def test_agent_replays_a_locked_answer_and_checks_sql(pinot, tmp_path, flights):
    lock = tmp_path / "approved.lock"
    assert main(["sync", MODELS, "--lock", str(lock)], pinot) == 0
    policy = tmp_path / "agent.json"
    policy.write_text('{"local":{"datasets":["*"],"sql":true}}', encoding="utf-8")
    transport = StdioTransport(
        sys.executable,
        [
            "-m",
            "mcp_pinot.server",
            "--semantic-models",
            MODELS,
            "--semantic-lock",
            str(lock),
            "--agent-profile",
            str(policy),
        ],
        env={
            **os.environ,
            "MCP_TRANSPORT": "stdio",
            "PINOT_CONTROLLER_URL": CONTROLLER,
            "PINOT_BROKER_URL": BROKER,
        },
        cwd=str(ROOT),
    )
    async with Client(transport, timeout=30, init_timeout=30) as client:

        async def ask(tool, **arguments):
            result = await client.call_tool(tool, arguments)
            answer = result.structured_content
            assert answer["contract"] == "psm.result/v1"
            assert answer["status"] == answer["verdict"]
            assert answer["tool"] == tool
            if answer.get("as_of"):
                assert answer["as_of"] in result.content[0].text
            return answer

        assert {item.name for item in await client.list_tools()} == {
            "whoami",
            "find_metrics",
            "describe_dataset",
            "lookup_values",
            "query_metrics",
            "run_verified_query",
            "read_query",
        }
        assert (await ask("whoami"))["status"] == "complete"
        week = {"last": 7, "unit": "day"}
        request = {
            "dataset": "airline_stats",
            "metrics": ["total_flights"],
            "time": week,
        }
        actual = await ask("query_metrics", **request)
        expected = [[sum(row["DaysSinceEpoch"] in WEEK for row in flights)]]
        assert actual["rows"] == expected == [[2157]]
        replay = await ask("query_metrics", **request, as_of=actual["as_of"])
        assert replay["rows"] == expected
        verified = await ask(
            "run_verified_query",
            dataset="airline_stats",
            time=week,
            id="busiest_routes",
            parameters={"carrier": "DL"},
            as_of=actual["as_of"],
        )
        assert verified["rows"]
        denied = await ask("query_metrics", **request, as_of="2014-02-03T00:00:00Z")
        assert denied["status"] == "refused" and "rows" not in denied
        assert denied["reasons"][0]["code"] == "INVALID_HANDLE"
        query = (
            'SELECT COUNT(*) AS "flights" FROM "airlineStats" '
            'WHERE "DaysSinceEpoch" >= 16095 AND "DaysSinceEpoch" < 16102'
        )
        answer = await ask("read_query", query=query + " LIMIT 1")
        assert answer["rows"] == expected
        refused = await ask("read_query", query=query)
        assert refused["status"] == "refused" and "rows" not in refused


@pytest.mark.asyncio
async def test_a_client_gets_the_numbers_of_the_rows(flights):
    """Start the server as a client does, and use every tool of the layer."""
    wanted = week_by_carrier(flights)
    server = StdioTransport(
        sys.executable,
        ["-m", "mcp_pinot.server", "--semantic-models", MODELS],
        env={
            **os.environ,
            "MCP_TRANSPORT": "stdio",
            "PINOT_CONTROLLER_URL": CONTROLLER,
            "PINOT_BROKER_URL": BROKER,
        },
        cwd=str(ROOT),
    )
    async with Client(server, timeout=60, init_timeout=60) as client:

        async def ask(tool: str, **arguments) -> dict:
            result = await client.call_tool(tool, arguments)
            return result.structured_content

        found = await ask("find_metrics", query="average arrival delay by airline")
        [call] = [item["arguments"] for item in found["follow_ups"]]
        assert call["metrics"] == ["avg_arrival_delay"]
        assert (await ask("query_metrics", **call))["status"] == "complete"

        week = {"range": {"last": 7, "unit": "day"}}
        names = list(wanted["DL"])
        for some in (names[:4], names[4:]):
            answer = await ask(
                "query_metrics",
                dataset="airline_stats",
                metrics=some,
                dimensions=["airline"],
                time=week,
            )
            assert answer["status"] == "complete"
            assert {row[0]: row[1:] for row in answer["rows"]} == {
                carrier: pytest.approx([numbers[name] for name in some])
                for carrier, numbers in wanted.items()
            }

        values = await ask(
            "lookup_values",
            dataset="airline_stats",
            dimension="carrier",
            values=["Delta"],
            time=week["range"],
        )
        assert values["rows"][0][-1] == wanted["DL"]["total_flights"]

        routes = defaultdict(int)
        for flight in flights:
            if flight["Carrier"] == "DL" and flight["DaysSinceEpoch"] in WEEK:
                routes[flight["Origin"], flight["Dest"]] += 1
        busiest = await ask(
            "run_verified_query",
            dataset="airline_stats",
            id="busiest_routes",
            parameters={"carrier": "Delta"},
            time=week["range"],
        )
        assert (busiest["status"], busiest["total_rows"]) == ("truncated", len(routes))
        counts = sorted(routes.values(), reverse=True)
        assert [row[2] for row in busiest["rows"]] == counts[:10]
        assert all(routes[origin, dest] == n for origin, dest, n in busiest["rows"])

        # The same question in SQL: first as it is easily written, then with care.
        naive = 'SELECT AVG("ArrDelay") FROM "airlineStats"'
        careful = (
            f'{naive} WHERE "DaysSinceEpoch" >= 16095 AND "DaysSinceEpoch" < 16102 '
            'AND "ArrDelay" > -2147483648'
        )
        assert sql(naive)[0][0] < -(10**8)
        with pytest.raises(ToolError, match="SEMANTIC_MODEL_MISMATCH"):
            await ask("read_query", query=naive)
        [row] = (await ask("read_query", query=careful))["rows"]
        total = await ask(
            "query_metrics",
            dataset="airline_stats",
            metrics=["avg_arrival_delay"],
            time=week,
        )
        assert total["rows"][0] == pytest.approx([*row.values()])


# Some numbers of the week, each with SQL that gives it and SQL that seems to.
NUMBERS = {
    "how late the late flights are": (
        lambda delays: mean([delay for delay in delays if (delay or 0) > 0]),
        [
            'AVG("ArrDelay") FROM {week} AND "ArrDelay" > 0',
            'AVG("ArrDelay") FILTER (WHERE "ArrDelay" > 0) FROM {week}',
            'AVG(CASE WHEN "ArrDelay" > 0 THEN "ArrDelay" END) FROM {week}',
            'AVG(CASE WHEN "ArrDelay" > 0 THEN "ArrDelay" ELSE NULL END) FROM {week}',
            'AVG(1.0 * CASE WHEN "ArrDelay" > 0 THEN "ArrDelay" END) FROM {week}',
            'SUM(CASE WHEN "ArrDelay" > 0 THEN "ArrDelay" END) * 1.0 / '
            'COUNT(CASE WHEN "ArrDelay" > 0 THEN 1 END) FROM {week}',
        ],
    ),
    "how many flights arrived": (
        lambda delays: sum(delay is not None for delay in delays),
        [
            'COUNT(*) FROM {week} AND "ArrDelay" <> -2147483648',
            'COUNT(*) FROM {week} AND "ArrDelay" IS NOT NULL',
            'COUNT("ArrDelay") FROM {week}',
            'SUM(CASE WHEN "ArrDelay" IS NULL THEN 0 ELSE 1 END) FROM {week}',
            'SUM(CASE WHEN "ArrDelay" <> -2147483648 THEN 1 ELSE 0 END) FROM {week}',
        ],
    ),
    "the mean with a zero for each missing delay": (
        lambda delays: mean([delay or 0 for delay in delays]),
        [
            'AVG(COALESCE("ArrDelay", 0)) FROM {week}',
            'AVG(CASE WHEN "ArrDelay" IS NULL THEN 0 ELSE "ArrDelay" END) FROM {week}',
            'AVG(CASE WHEN "ArrDelay" = -2147483648 THEN 0 ELSE "ArrDelay" END) '
            "FROM {week}",
        ],
    ),
}


@pytest.mark.parametrize("question", NUMBERS)
def test_sql_comes_back_only_if_an_engine_gets_its_number_wrong(
    pinot, flights, question
):
    service = Service(load_models(Path(MODELS)), pinot)
    compute, statements = NUMBERS[question]
    delays = [row["ArrDelay"] for row in flights if row["DaysSinceEpoch"] in WEEK]
    week = f'"airlineStats" WHERE "DaysSinceEpoch" >= {WEEK[0]}'
    seen = set()
    for statement in statements:
        query = "SELECT " + statement.format(week=week)
        numbers = []
        for engine in (True, False):
            numbers += sql(f"SET useMultistageEngine = {engine}; {query}")
        is_right = numbers == [[pytest.approx(compute(delays))]] * 2
        for engine in (True, False):
            assert (service.objections(query, engine) == []) == is_right, query
        seen.add(is_right)
    assert seen == {True, False}


@pytest.mark.parametrize("seed", range(12))
def test_random_questions_agree_with_plain_python(seed, pinot, tables):
    chance = random.Random(seed)  # noqa: S311
    world = a_world(chance)
    service = world.service(pinot, tables[world.nulls], exact=True)
    known = [name for name in METRICS if name != "p95_duration"]
    asked = sum(check(chance, world, service, known) for _ in range(40))
    assert asked > 10


def test_estimates_are_close(pinot, tables):
    model = events_model()
    model["dataset"] |= {"table": tables[True], "default_filters": []}
    service = serve(pinot, model, now=END + 1)
    answer = service.query_metrics(
        QueryRequest.model_validate(
            {
                "dataset": "events",
                "metrics": ["active_users", "p95_duration"],
                "dimensions": ["platform"],
                "time": {"range": {"start": "2026-10-20", "end": "2026-11-08"}},
            }
        )
    ).content
    assert len(answer["approximation"]) == 2
    assert len(answer["rows"]) == 4
    start = END - 19 * 24 * 3_600_000
    for platform, users, slowest in answer["rows"]:
        rows = [
            row
            for row in ROWS
            if (row["platform"] or "unknown") == platform and row["ts"] >= start
        ]
        exact = len({row["user_id"] for row in rows} - {None})
        assert users == pytest.approx(exact, rel=0.06)
        durations = [row["duration_ms"] for row in rows if row["duration_ms"]]
        below = sum(duration < slowest for duration in durations) / len(durations)
        assert below == pytest.approx(0.95, abs=0.01)


def test_verified_ratios_and_filtered_fallbacks(pinot, tables):
    # Pinot turns division by zero into a finite long under ROUND, and uses
    # -Infinity for an empty MAX even as the first argument of COALESCE.
    query = {
        "id": "ratios",
        "question": "Which ratios have a value?",
        "verified": {"by": "growth-data", "at": "2026-10-01"},
        "parameters": [{"name": "x", "type": "number", "minimum": -5, "maximum": 5}],
        "sql": """
            SELECT ROUND(2.0 / (ABS(MAX("level")) + 1), 1) AS "compound",
                   ROUND(1.0 / ROUND(ABS(MAX("level")), 5), 1) AS "rounded",
                   ROUND(1.0 / (MAX("level") - {{x}}), 1) AS "difference",
                   COALESCE(MAX("level"),
                            MAX("level") FILTER (WHERE "city" = 'Rome')) AS "used",
                   COALESCE(MAX("level") FILTER (WHERE "city" = 'Rome'),
                            MAX("level")) AS "empty",
                   COALESCE(MAX("level"),
                            ROUND(1.0 / (MAX("level") + 1), 1)) AS "unused",
                   COALESCE(NULLIF(COUNT(*), COUNT(*)), MAX("level")) AS "fallback",
                   CASE WHEN COUNT(*) = 0
                        THEN MAXLONG("level") FILTER (WHERE "city" = 'Rome')
                        ELSE 2147483647 END AS "boundary",
                   CASE WHEN COUNT(*) > 0
                        THEN ROUND(0.0 * COUNT(*) / (MAX("level") + 1), 1)
                        ELSE 0 END AS "selected",
                   IFNOTFINITE(STDDEV_SAMP("level") FILTER (WHERE "city" = 'Rome'),
                               -1) AS "sample_fallback",
                   IFNOTFINITE(1.0, ROUND(VAR_SAMP("level")
                               FILTER (WHERE "city" = 'Rome'), 1)) AS "finite",
                   IFNOTFINITE(MAX("score") FILTER (WHERE "city" = 'Rome'), 0)
                       AS "missing_score",
                   ISFINITE(MAX("score")) AS "has_score",
                   CASE WHEN CAST(COUNT(*) AS STRING) <> '0'
                        THEN ROUND(MAX("level") FILTER (WHERE "city" = 'Rome'), 1)
                        ELSE 0 END AS "text",
                   ROUND(COUNT(*) / GREATEST(MAX("level") + 1, 0), 1) AS "greatest",
                   ROUND(COUNT(*) / COALESCE(NULLIF(MAX("level") + 1, 0.0), 1), 1)
                        AS "one",
                   MAX(TIMESTAMPDIFF(HOUR, "ts", TIMESTAMPADD(DAY, 1, "ts")))
                        AS "hours"
            FROM "events_table"
            WHERE {{time_range}} AND "level" = -1
            LIMIT {{limit}}
        """.replace('"events_table"', f'"{tables[False]}"'),
    }
    model = events_model(verified_queries=[query])
    model["dataset"] |= {"table": tables[False], "default_filters": []}
    service = serve(pinot, model, now=END + 1)
    request = VerifiedRequest.model_validate(
        {
            "dataset": "events",
            "id": "ratios",
            "time": {"last": 7, "unit": "day"},
            "parameters": {"x": -1},
        }
    )
    result = service.run_verified_query(request).content
    assert result["status"] == "complete", result
    count = result["rows"][0][-2]
    assert count > 0
    first = [1, None, None, -1, None, -1, -1, 2**31 - 1, None, -1, 1, 0, 1]
    assert result["rows"] == [[*first, None, None, count, 24]]


@pytest.mark.parametrize(("comparison", "expected"), [("=", -(2**31)), ("<>", None)])
def test_verified_case_marker(pinot, tables, comparison, expected):
    # The same stored INT marker should survive only as an explicit empty result.
    query = {
        "id": "levels",
        "question": "What was the highest level?",
        "verified": {"by": "growth-data", "at": "2026-10-01"},
        "sql": """
            SELECT CASE WHEN COUNT(*) > 0 THEN MAX("level")
                        ELSE -2147483648 END AS "top", COUNT(*) AS "n"
            FROM "events_table"
            WHERE {{time_range}} AND "level" = -2147483648 AND "city" OP 'nowhere'
            LIMIT {{limit}}
        """.replace('"events_table"', f'"{tables[False]}"').replace(
            " OP ", f" {comparison} "
        ),
    }
    model = events_model(verified_queries=[query])
    model["dataset"] |= {"table": tables[False], "default_filters": []}
    service = serve(pinot, model, now=END + 1)
    request = VerifiedRequest.model_validate(
        {"dataset": "events", "id": "levels", "time": {"last": 7, "unit": "day"}}
    )
    result = service.run_verified_query(request).content
    assert result["status"] == "complete", result
    [[value, count]] = result["rows"]
    assert (count == 0) is (comparison == "=")
    assert value == expected
