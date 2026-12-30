"""The offline authoring helper, with synthetic models and a simulated endpoint."""

import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from scripts import semantic_author as author
import yaml

from mcp_pinot.semantic.loader import load_models


def proposal(**extra):
    return {
        "psm": "pinot.semantic/v0",
        "id": "orders",
        "version": "1.0.0",
        "status": "approved",
        "owner": "team",
        "description": "Synthetic orders.",
        "dataset": {"table": "orders"},
        "dimensions": [
            {"id": "region", "column": "region", "value_exposure": "live_lookup"}
        ],
        "measures": [{"id": "orders", "aggregation": "count"}],
        "metrics": [{"id": "order_count", "measure": "orders", "description": "All."}],
        **extra,
    }


def unresolved(document):
    return {item["at"]: item["was"] for item in document.get(author.UNRESOLVED, [])}


def run(tmp_path, document, name="draft.yaml"):
    source = tmp_path / "source.yaml"
    source.write_text(yaml.safe_dump(document), encoding="utf-8")
    output = tmp_path / name
    return author.main(["migrate", str(source), "--output", str(output)]), output


@pytest.mark.parametrize("name", ["draft.yaml", "draft.json", "draft.JSON"])
def test_a_clean_draft_loads_unapproved_and_is_never_overwritten(tmp_path, name):
    code, output = run(tmp_path, proposal(), name)
    assert code == 0
    model = load_models(output).models[name]
    assert model.status == "draft"
    assert model.policy.read_query == "refuse"
    assert model.dimension["region"].lookup

    before = output.read_bytes()
    assert run(tmp_path, proposal(), name)[0] == 1
    assert output.read_bytes() == before


@pytest.mark.parametrize(
    ("name", "value", "expected"),
    [
        ("draft.yaml", "x" * 1034, 2),  # Indentation takes the draft over the limit.
        ("draft.json", "东" * 185, 0),  # Escaping the text would overstate its size.
    ],
)
def test_migration_checks_the_size_of_the_file_as_written(
    tmp_path, name, value, expected
):
    allowed = [f"{i}{value}" for i in range(1000)]
    dimension = {
        "id": "region",
        "column": "region",
        "value_exposure": "enumerated",
        "values": {"kind": "enumerated", "allowed": allowed},
    }
    source = tmp_path / "source.json"
    text = json.dumps(proposal(dimensions=[dimension]), ensure_ascii=False)
    source.write_text(text, encoding="utf-8")
    draft = tmp_path / name

    code = author.main(["migrate", str(source), "--output", str(draft)])

    assert code == expected
    assert bool(load_models(draft).models) == (code == 0)


def test_controls_without_a_place_are_kept_and_the_draft_does_not_load(tmp_path):
    controls = proposal(
        dataset={"table": "orders", "retention": "P30D"},
        columns={
            "secret_id": {
                "sensitivity": "restricted",
                "usable": ["measure"],
                "literal_logging": "scrub",
            }
        },
        measures=[{"id": "orders", "aggregation": "count", "min_cost_class": "C"}],
        policy={"read_query": "allow", "audiences": {"tenant": {}}},
    )
    code, output = run(tmp_path, controls)
    assert code == 2
    document = yaml.safe_load(output.read_text(encoding="utf-8"))
    assert unresolved(document) == {
        "dataset.retention": "P30D",
        "columns.secret_id.usable": ["measure"],
        "columns.secret_id.literal_logging": "scrub",
        "measures.orders.min_cost_class": "C",
        "policy.read_query": "allow",
        "policy.audiences": {"tenant": {}},
    }
    assert document["policy"]["read_query"] == "refuse"
    assert not load_models(output).models


def test_a_filter_with_value_and_values_loses_neither():
    condition = {"dimension": "region", "value": "a", "values": ["b"]}
    document, _ = author.convert(
        proposal(
            measures=[{"id": "orders", "aggregation": "count", "filter": condition}]
        )
    )
    assert document["measures"][0]["filters"][0]["values"] == ["b"]
    assert unresolved(document) == {"measures.orders.filter.value": "a"}


def test_narrowed_exposure_and_dropped_multi_value_are_said():
    document, notes = author.convert(
        proposal(
            columns={"Region": {"sensitivity": "internal"}},
            dimensions=[
                {"id": "region", "column": "region", "value_exposure": "live_lookup"},
                {
                    "id": "tags",
                    "column": "tags",
                    "usage": "filter_only",
                    "multi_value": True,
                },
            ],
        )
    )
    assert "lookup" not in document["dimensions"][0]
    assert any("live_lookup was narrowed to none" in note for note in notes)
    assert any(note.startswith("dimensions.tags.multi_value") for note in notes)


def test_the_migration_guide_example_stays_blocked_until_the_owner_decides(
    tmp_path, capsys
):
    guide = Path(__file__).parents[1] / "docs" / "semantic-migration.md"
    example = guide.read_text(encoding="utf-8").split("```yaml\n")[1].split("```")[0]

    code, output = run(tmp_path, yaml.safe_load(example))

    assert code == 2
    document = yaml.safe_load(output.read_text(encoding="utf-8"))
    assert set(unresolved(document)) == {
        "columns.ArrDelay.usable",
        "measures.arrival_delay.default_value",
        "measures.longest_arrival_delay.default_value",
        "policy.audiences",
    }
    printed = capsys.readouterr().out
    problems = [line for line in printed.splitlines() if line.startswith("PROBLEM")]
    assert len(problems) == 1
    assert "measures[longest_arrival_delay]: max returns a stored value" in problems[0]
    assert "docs/semantic-migration.md" in printed

    # The owner's choice in the guide: keep the column closed, without the maximum.
    del document[author.UNRESOLVED]
    document["columns"]["ArrDelay"]["usable"] = True
    document["measures"] = document["measures"][:1]
    document["metrics"] = document["metrics"][:1]
    output.write_text(yaml.safe_dump(document), encoding="utf-8")
    model = load_models(output).models[output.name]
    assert model.status == "draft"
    assert model.tag("ArrDelay").is_closed


@pytest.mark.parametrize(
    "extra",
    [
        {"dataset": {"table": "orders", "tenant": {"dimension": "account"}}},
        {"verified_queries": [{"id": "q", "sql": "SELECT 1 WHERE {{tenant}}"}]},
    ],
)
def test_a_model_for_one_tenant_is_not_migrated(tmp_path, extra, capsys):
    code, output = run(tmp_path, proposal(**extra))
    assert code == 1
    assert not output.exists()
    assert "docs/semantic-migration.md" in capsys.readouterr().err


@pytest.mark.parametrize("suffix", ["yaml", "json"])
def test_describe_sends_names_only_and_keeps_the_model(tmp_path, monkeypatch, suffix):
    document, _ = author.convert(
        proposal(
            columns={
                "card": {"sensitivity": "restricted"},
                "region": {"sensitivity": "internal"},
            },
            dimensions=[{"id": "region", "column": "region"}],
            measures=[
                {"id": "orders", "aggregation": "count"},
                {
                    "id": "carded",
                    "aggregation": "count",
                    "filter": {"dimension": "card", "value": "x"},
                },
            ],
            metrics=[
                {"id": "order_count", "measure": "orders", "description": "SEKRIT"},
                {"id": "carded_count", "measure": "carded", "description": "Carded."},
            ],
        )
    )
    document["dimensions"].append({"id": "card", "column": "card", "hidden": True})
    source = tmp_path / "model.json"
    source.write_text(json.dumps(document), encoding="utf-8")
    before = source.read_bytes()
    sent = []

    def answer(endpoint, name, items, timeout):
        sent.extend(items)
        found = {"kind": "metric", "id": "order_count", "description": "Two\nlines"}
        invented = {"kind": "metric", "id": "invented", "description": "No."}
        return json.dumps({"items": [{**found, "expression": "1"}, invented]})

    monkeypatch.setattr(author, "ask", answer)
    output = tmp_path / f"suggestions.{suffix}"
    args = ["describe", str(source), "--output", str(output), "--model", "local"]
    assert author.main([*args, "--endpoint", "http://127.0.0.1:4000/v1"]) == 0
    assert {item["id"] for item in sent} == {"order_count", "region"}
    assert "SEKRIT" not in json.dumps(sent)
    parse = json.loads if suffix == "json" else yaml.safe_load
    written = parse(output.read_text(encoding="utf-8"))
    assert written["reviewed"] is False
    assert written["suggestions"] == [
        {
            "kind": "metric",
            "id": "order_count",
            "description": "Two lines",
            "synonyms": [],
        }
    ]
    assert source.read_bytes() == before


def connection(monkeypatch, status=200, body=b""):
    """Stand in for HTTPConnection, so that nothing goes on the network."""
    made = MagicMock()
    response = made.return_value.getresponse.return_value
    response.status = status
    response.read.return_value = body
    monkeypatch.setattr(author.http.client, "HTTPConnection", made)
    return made


def test_the_request_goes_to_the_fixed_local_url(monkeypatch):
    answer = {"choices": [{"message": {"content": "text"}}]}
    made = connection(monkeypatch, body=json.dumps(answer).encode())
    monkeypatch.setenv("http_proxy", "http://proxy.invalid:8080")

    assert author.ask("http://127.0.0.1:4000/v1", "local", [], 7) == "text"

    made.assert_called_once_with("127.0.0.1", 4000, timeout=7)
    made.return_value.set_tunnel.assert_not_called()
    method, path, body, headers = made.return_value.request.call_args.args
    assert (method, path) == ("POST", "/v1/chat/completions")
    assert json.loads(body)["model"] == "local"
    assert headers == {"Content-Type": "application/json"}
    made.return_value.close.assert_called_once_with()


def test_a_redirect_is_not_followed(monkeypatch):
    made = connection(monkeypatch, status=307)
    with pytest.raises(author.Refused, match="307"):
        author.ask("http://127.0.0.1:4000/v1", "local", [], 1)
    made.assert_called_once()
    made.return_value.request.assert_called_once()


@pytest.mark.parametrize(
    "endpoint",
    [
        "http://localhost:4000/v1",
        "http://10.0.0.1:4000/v1",
        "http://example.com:4000/v1",
        "http://127.0.0.2:4000/v1",
        "http://[::1]:4000/v1",
        "https://127.0.0.1:4000/v1",
        "http://user@127.0.0.1:4000/v1",
        "http://127.0.0.1/v1",
        "http://127.0.0.1:4001/v1",
        "http://127.0.0.1:4000",
        "http://127.0.0.1:4000/v1/",
        "http://127.0.0.1:4000/v1/chat/completions",
        "http://127.0.0.1:4000/other",
        "http://127.0.0.1:4000/v1?next=1",
        "http://127.0.0.1:4000/v1#part",
    ],
)
def test_no_other_endpoint_is_asked(endpoint, tmp_path, monkeypatch, capsys):
    made = connection(monkeypatch)
    with pytest.raises(author.Refused):
        author.ask(endpoint, "local", [], 1)

    output = tmp_path / "suggestions.yaml"
    args = ["describe", str(tmp_path / "model.json"), "--output", str(output)]
    assert author.main([*args, "--model", "local", "--endpoint", endpoint]) == 1

    assert "has to be exactly" in capsys.readouterr().err
    assert not output.exists()
    made.assert_not_called()
