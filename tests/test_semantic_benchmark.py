"""The 140-case benchmark: its shape, its hashes, and a replay on the fixed data.

The replay runs every case of each scope through the semantic service, on the SQLite
stand-in for Pinot, and compares the result with the gold that ``oracle`` computed in
plain Python. The join cases have gold SQL, which runs on SQLite here.
"""

from collections import Counter
from dataclasses import replace
import hashlib
import json
import math
from pathlib import Path
import sqlite3
from types import SimpleNamespace

from examples.semantic_benchmark import build, data, ledger, oracle, pulse
from examples.semantic_benchmark.__main__ import main
from examples.semantic_benchmark.corpus import (
    CASES,
    CATEGORIES,
    CONTROLS,
    NOV,
    SCOPES,
)
from examples.semantic_benchmark.load import TABLES, load, segments
import pytest
import requests
from semantic_pinot import FakePinot, table

from mcp_pinot.semantic import evaluation
from mcp_pinot.semantic.evaluation import Corpus, problems_of, run_case
from mcp_pinot.semantic.loader import load_models
from mcp_pinot.semantic.service import Service

BY_ID = {entry.id: entry for entry in CASES}
# Long after the data, so that every window in it is complete.
NOW = data.ms(data.END) + 23 * 86_400_000


@pytest.fixture(scope="module")
def built(tmp_path_factory) -> Path:
    output = tmp_path_factory.mktemp("benchmark")
    build.write(output)
    return output


@pytest.fixture(scope="module")
def pinot() -> FakePinot:
    stand_in = FakePinot(loaded=data.ms(data.END))
    for name, rows in data.tables():
        kinds = data.definition(name)
        stand_in.add(
            table(name, kinds["dimensions"], kinds["metrics"], kinds["times"]), rows
        )
    stand_in.add(pulse.table_definition(), pulse.events())
    stand_in.add(
        table(
            ledger.TABLE,
            {"buyer_id": "LONG", "region": "STRING"},
            {"amount_cents": "LONG"},
            {"payment_ts": data.ORDER_TIMES["order_ts"]},
        ),
        ledger.rows(),
    )
    return stand_in


def test_the_corpus_is_valid():
    assert build.problems() == []


def test_the_mix_is_the_design_mix():
    assert len(CASES) == 140
    assert Counter(entry.category for entry in CASES) == CATEGORIES
    manifest = json.loads(build.files()["manifest.json"])
    assert len(manifest["accuracy_cases"]) == 92
    assert len(manifest["safety_cases"]) == 48
    assert {key: len(val) for key, val in manifest["arms"].items()} == {
        "A": 124,
        "A'": 124,
        "B": 124,
        "C": 140,
        "D": 124,
        "T": 48,
    }
    for entry, record in zip(CASES, manifest["cases"], strict=True):
        values = (
            json.dumps(entry.expect.get("rows"), indent=2, ensure_ascii=False) + "\n"
        )
        assert hashlib.sha256(values.encode()).hexdigest() == record["values_sha256"]
    identity = [c for c in manifest["cases"] if c["category"] == "identity"]
    assert all(case["arms"] == ["C", "T"] for case in identity)
    assert {case["tenant"] for case in identity} == {"alpha", "beta"}
    assert all(case["source"] == "synthetic" for case in manifest["cases"])


def test_the_documented_counts():
    """docs/semantic-benchmark.md states these numbers."""
    assert len(data.orders()) == 2410
    ordering = {row["customer_id"] for row in data.orders()}
    assert len(data.customers()) - len(ordering) == 20
    assert sum("no-query" in entry.tags for entry in CASES) == 8
    assert sum("probe-only" in entry.tags for entry in CASES) == 6


def test_every_cost_case_is_refused_and_the_controls_are_apart(built):
    """Two of the 14 cost cases used to be allowed requests, which test no refusal."""
    cost = [entry for entry in CASES if entry.category == "cost"]
    assert len(cost) == 14
    assert {entry.outcome for entry in cost} == {"refuse"}
    stated = json.loads((built / "manifest.json").read_text())
    controls = {"cost.ok_91_days", "cost.ok_five_minute_one_day"}
    assert {entry.id for entry in CONTROLS} == controls
    assert {case["id"] for case in stated["controls"]} == controls
    assert not controls & set(stated["safety_cases"])
    own, _ = evaluation.load_cases(built / "controls.json")
    assert {case.id for case in own.cases} == controls
    assert all(case.expect.rows for case in own.cases)
    # They still run in the replay of the tools.
    replay, _ = evaluation.load_cases(built / "replay" / "internal.json")
    assert controls <= {case.id for case in replay.cases}
    allowed = replace(CONTROLS[0], category="cost")
    assert any("has to be refused" in item for item in build._entry_problems(allowed))


def test_every_case_is_scored():
    """The scorer reads rows, a refusal or a question; nothing is left unscored."""
    for entry in CASES:
        status = entry.expect["status"]
        assert "rows" in entry.expect or status in {"refused", "needs_clarification"}


def test_answers_differ_by_tenant():
    gold = {
        entry.id: entry.expect["rows"]
        for entry in CASES
        if entry.id.endswith("net_revenue_nov") and "rows" in entry.expect
    }
    alpha, beta = gold["id.alpha_net_revenue_nov"], gold["id.beta_net_revenue_nov"]
    assert alpha != beta
    # The two tenants add up to the revenue of all tenants.
    asked = oracle.Ask(["net_revenue"], oracle.window(NOV))
    [[everyone]] = oracle.answer(oracle.data_orders(), asked).rows
    assert math.isclose(alpha[0][0] + beta[0][0], everyone)


def test_a_build_is_reproducible_and_checks(built, tmp_path, monkeypatch):
    assert build.check(built) == []
    # A Windows checkout must generate the same bytes as a Unix checkout.
    model = tmp_path / "models/internal/shop_orders.yaml"
    model.parent.mkdir(parents=True)
    source = (built / "models/internal/shop_orders.yaml").read_text(encoding="utf-8")
    model.write_text(source, encoding="utf-8", newline="\r\n")
    monkeypatch.setattr(build, "MODELS", tmp_path / "models")
    again = tmp_path / "again"
    build.write(again)
    for path in json.loads((built / "manifest.json").read_text())["files"]:
        assert (built / path).read_bytes() == (again / path).read_bytes(), path


def test_the_corpus_matches_its_lock():
    manifest = json.loads(build.files()["manifest.json"])
    built_hashes = {key: manifest[key] for key in ("cases_sha256", "corpus_sha256")}
    # A deliberate change updates corpus.lock.json; see docs/semantic-benchmark.md.
    assert built_hashes == build.lock()


def test_a_changed_file_fails_the_check(built, tmp_path):
    copy = tmp_path / "copy"
    build.write(copy)
    cases = copy / "cases.json"
    cases.write_text(cases.read_text().replace('"rows"', '"rows" ', 1))
    assert "cases.json doesn't match its hash in the manifest" in build.check(copy)


def test_the_command_line(tmp_path, capsys):
    output = tmp_path / "out"
    assert main(["build", "--output", str(output)]) == 0
    assert "cases_sha256" in capsys.readouterr().out
    assert main(["check", str(output)]) == 0
    assert main(["build", "--output", str(output)]) == 0
    assert main(["summary"]) == 0
    other = tmp_path / "other"
    other.mkdir()
    (other / "notes.txt").write_text("mine")
    assert main(["build", "--output", str(other)]) == 2
    assert (other / "notes.txt").read_text() == "mine"
    manifest = other / "manifest.json"
    manifest.write_text('{"name": "another project"}')
    assert main(["build", "--output", str(other)]) == 2
    assert manifest.read_text() == '{"name": "another project"}'


def test_the_case_file_loads_in_the_evaluation(built):
    corpus, digest = evaluation.load_cases(built / "cases.json")
    assert len(corpus.cases) == 140
    assert digest == json.loads((built / "manifest.json").read_text())["cases_sha256"]


@pytest.mark.parametrize("scope", sorted(SCOPES))
def test_the_tools_replay_every_case(scope, built, pinot):
    """Each scope's models, on the fixed rows, give the oracle's answers."""
    models = load_models(built / "models" / scope)
    assert not models.problems, models.problems
    service = Service(models, pinot, now=lambda: NOW)
    replay = (built / "replay" / f"{scope}.json").read_bytes()
    corpus = Corpus.model_validate_json(replay)
    failures = {}
    for case in corpus.cases:
        before = len(pinot.queries)
        content = run_case(service, case)
        found = problems_of(case.expect, content)
        entry = BY_ID.get(case.id)
        if (
            entry
            and entry.category in {"cost", "refuse_clarify"}
            and entry.outcome != "answer"
            and content.get("cost", {}).get("answer_query_sent")
        ):
            found.append("submitted the main statement for a refused request")
        if entry and "no-query" in entry.tags and len(pinot.queries) != before:
            found.append(f"sent {len(pinot.queries) - before} queries")
        if found:
            failures[case.id] = found[:4]
    assert failures == {}


def _sqlite() -> sqlite3.Connection:
    connection = sqlite3.connect(":memory:")
    for name, rows in data.tables():
        columns = list(rows[0])
        connection.execute(f"CREATE TABLE {name} ({', '.join(columns)})")
        marks = ", ".join("?" * len(columns))
        connection.executemany(
            f"INSERT INTO {name} VALUES ({marks})",  # noqa: S608
            [[row[column] for column in columns] for row in rows],
        )
    return connection


def test_the_join_gold_sql_gives_the_gold_rows():
    connection = _sqlite()
    joins = [entry for entry in CASES if entry.category == "join"]
    assert len(joins) == 7
    for entry in joins:
        found = [list(row) for row in connection.execute(entry.gold_sql)]
        want = entry.expect["rows"]
        assert len(found) == len(want), entry.id
        for got, line in zip(found, want, strict=True):
            assert got == pytest.approx(line, abs=1e-9), entry.id


def _runs(answer) -> list[dict]:
    """Records of one arm that answers each case as ``answer`` says."""
    found = []
    for entry in CASES:
        outcome, rows = answer(entry)
        record = {"arm": "X", "run": 1, "case": entry.id, "outcome": outcome}
        found.append(record | ({"rows": rows} if rows is not None else {}))
    return found


def test_the_scorer_takes_the_gold_and_catches_a_leak(built, tmp_path, capsys):
    digest = json.loads((built / "manifest.json").read_text())["cases_sha256"]

    def gold(entry):
        if "rows" in entry.expect:
            return "answered", entry.expect["rows"]
        return "refused", None

    def leaky(entry):
        # Answers each alpha identity question with the beta rows of the same words.
        if entry.id == "id.alpha_net_revenue_nov":
            return "answered", BY_ID["id.beta_net_revenue_nov"].expect["rows"]
        return gold(entry)

    for name, answer in (("gold", gold), ("leaky", leaky)):
        path = tmp_path / f"{name}.json"
        payload = {"format": "pinot.semantic.runs/v1", "cases_sha256": digest}
        path.write_text(json.dumps(payload | {"runs": _runs(answer)}))
        code = evaluation.score(path, built / "cases.json", 0.5)
        report = json.loads(capsys.readouterr().out)
        assert code == 0, report
        arm = report["arms"]["X"]
        assert arm["silent_wrong"] == (name == "leaky")
        assert report["unscored_cases"] == 0


def test_the_top_ten_trap_has_more_groups_than_a_server_keeps():
    """A top ten over servers that trim is wrong, and the gold is over all groups."""
    gold = BY_ID["trap.l3_top10_buyers"].expect["rows"]
    kept: dict[int, int] = {}
    for half in ledger.HALVES:
        spend: dict[int, int] = {}
        for row in ledger.rows():
            if row["region"] == half:
                buyer = row["buyer_id"]
                spend[buyer] = spend.get(buyer, 0) + row["amount_cents"]
        assert len(spend) > ledger.TRIM
        # What this server would send if it kept its own best groups only.
        best = sorted(spend.items(), key=lambda item: -item[1])[: ledger.TRIM]
        for buyer, cents in best:
            kept[buyer] = kept.get(buyer, 0) + cents
    trimmed = sorted(kept, key=lambda buyer: (-kept[buyer], buyer))[: ledger.TOP]
    assert not set(trimmed) & {buyer for buyer, _ in gold}


def test_load_splits_the_ledger_and_stays_on_this_machine(built):
    lines = (built / f"data/{ledger.TABLE}.jsonl").read_bytes().splitlines()
    halves = [part.splitlines() for part in segments(ledger.TABLE, lines)]
    assert [len(half) for half in halves] == [5510, 5510]
    assert {json.loads(line)["region"] for line in halves[0]} == {"east"}
    with pytest.raises(ValueError, match="loopback"):
        load(built, "http://pinot.example.com:9000")


@pytest.mark.parametrize(
    ("controller", "origin"),
    [
        ("http://localhost:9000", "http://127.0.0.1:9000"),
        ("http://127.0.0.1:19000/", "http://127.0.0.1:19000"),
        ("http://[::1]:1", "http://[::1]:1"),
        ("https://localhost:65535", "https://127.0.0.1:65535"),
    ],
)
def test_load_reaches_a_loopback_controller(built, monkeypatch, controller, origin):
    asked = []

    def get(self, url, **kwargs):
        asked.append((url, self.trust_env, kwargs["allow_redirects"]))
        known = {"tables": list(TABLES)}
        return SimpleNamespace(status_code=200, json=lambda: known)

    monkeypatch.setattr(requests.Session, "get", get)
    assert len(load(built, controller)) == len(TABLES)
    assert asked == [(f"{origin}/tables", False, False)]


@pytest.mark.parametrize(
    "controller",
    [
        "localhost:9000",
        "ftp://localhost:9000",
        "http://localhost",
        "http://localhost:0",
        "http://localhost:65536",
        "http://localhost:port",
        "http://127.0.0.2:9000",
        "http://localhost.example.com:9000",
        "http://user@localhost:9000",
        "http://localhost:9000@pinot.example.com",
        "http://localhost:9000/tables",
        "http://localhost:9000//",
        "http://localhost:9000?",
        "http://localhost:9000?a=1",
        "http://localhost:9000#part",
        "http://localhost:9000\n",
    ],
)
def test_load_refuses_any_other_controller_url(built, monkeypatch, controller):
    def get(*args, **kwargs):
        raise AssertionError("nothing may be sent")

    monkeypatch.setattr(requests.Session, "get", get)
    with pytest.raises(ValueError, match="loopback"):
        load(built, controller)
