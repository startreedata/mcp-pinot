"""A server with a lock compares each definition that it reads again with it."""

import copy
import json
from pathlib import Path

import pytest
import requests
from semantic_pinot import END, FakePinot, events, events_model, events_table

from mcp_pinot import server
from mcp_pinot.agent_profile import AgentProfile, Grant, Policy
from mcp_pinot.agent_sql import Refusal, check
from mcp_pinot.semantic.loader import load_models
from mcp_pinot.semantic.locks import lock_text, write_lock
from mcp_pinot.semantic.quarantine import load_selectively
from mcp_pinot.semantic.request import (
    DescribeRequest,
    FindRequest,
    QueryRequest,
    VerifiedRequest,
)

WEEK = {"start": "2026-10-31", "end": "2026-11-07"}
BY_CITY = {
    "id": "by_city",
    "question": "How many events per city?",
    "sql": (
        'SELECT "city" AS "city", COUNT(*) AS "events" FROM "events" '
        "WHERE {{time_range}} AND {{default_filters}} "
        'GROUP BY "city" ORDER BY "city" LIMIT {{limit}}'
    ),
    "verified": {"by": "owner", "at": "2026-12-01"},
}
RAW = "SELECT COUNT(*) FROM events LIMIT 1"
RAW_BOUNDED = (
    'SELECT COUNT(*) AS "found" FROM events '
    "WHERE ts >= 1793419200000 AND ts < 1794027600000 "
    "AND is_bot = false AND is_bot IS NOT NULL LIMIT 1"
)


@pytest.fixture
def site(tmp_path: Path, monkeypatch):
    monkeypatch.setattr("mcp_pinot.semantic.service.clock.time_ns", lambda: END * 10**6)
    pinot = FakePinot()
    pinot.add(events_table(), events())
    definition = pinot.definitions["events"]
    definition["offline"].setdefault("tableIndexConfig", {})["invertedIndexColumns"] = [
        "city"
    ]
    monkeypatch.setattr(server, "pinot_client", pinot)
    folder = tmp_path / "models"
    folder.mkdir()
    # SQL is open by the policy of the first model, and only a lock closes it.
    for name in ("events", "mobile"):
        model = events_model(
            id=name, verified_queries=[BY_CITY], policy={"read_query": "allow"}
        )
        (folder / f"{name}.json").write_text(json.dumps(model), "utf-8")
    lock = tmp_path / "semantic.lock"
    write_lock(lock, lock_text(folder, pinot), folder)
    return pinot, folder, lock


def change(pinot: FakePinot, service, edit) -> dict:
    """Change the table, and let the server read its definition again."""
    before = pinot.definitions["events"]
    after = copy.deepcopy(before)
    edit(after)
    pinot.definitions["events"] = after
    expire(service)
    return before


def restore(pinot: FakePinot, service, definition: dict) -> None:
    pinot.definitions["events"] = definition
    expire(service)


def expire(service) -> None:
    for name in service.entries:
        service.source.facts.expire(name)


def retype(column: str, kind: str):
    def edit(definition):
        for specs in definition["schema"].values():
            for spec in specs if isinstance(specs, list) else []:
                if spec["name"] == column:
                    spec["dataType"] = kind

    return edit


def count(service, dataset="events", **more):
    request = QueryRequest(dataset=dataset, metrics=["event_count"], time=WEEK, **more)
    return service.query_metrics(request).content


def verified(service, dataset="events"):
    request = VerifiedRequest(dataset=dataset, id="by_city", time=WEEK)
    return service.run_verified_query(request).content


def codes(content) -> list[str]:
    found = content.get("refusal", content)
    return [item["code"] for item in found.get("reasons", [])]


def granted(service):
    """Give a caller one of the two models of the table, as governed SQL needs."""
    profile = AgentProfile(service, service.source.pinot, Policy(), allow_local=True)
    return profile.scoped(Grant(frozenset({"events"}), sql=True), "sub:alice")


@pytest.mark.parametrize("selective", [False, True])
def test_a_changed_type_holds_what_depends_on_it_until_it_is_back(site, selective):
    pinot, folder, lock = site
    if selective:
        service = load_selectively(load_models(folder), lock, pinot)
    else:
        service = server._load_semantic_models(str(folder), lock)
    # The server keeps what it checked at the start.
    lock.unlink()
    assert verified(service)["status"] == "complete"
    assert service.objections(RAW) == []

    old = change(pinot, service, retype("city", "INT"))
    pinot.queries.clear()
    assert codes(verified(service)) == ["STALE_MODEL"]
    assert codes(count(service, dimensions=["city"])) != []
    assert pinot.queries == []
    assert count(service)["status"] == "complete"
    described = service.describe_dataset(DescribeRequest(dataset="events")).content
    assert "city" in json.dumps(described["dataset"]["unavailable"])
    found = service.find_metrics(FindRequest()).content["datasets"]
    assert all("verified_queries" not in dataset for dataset in found)
    assert "differs from its lock" in service.objections(RAW)[0]
    assert "events isn't open to SQL" in service.pointer()

    restore(pinot, service, old)
    assert verified(service)["status"] == "complete"
    assert service.objections(RAW) == []


@pytest.mark.parametrize(
    "edit",
    [
        retype("ts", "TIMESTAMP"),
        retype("is_bot", "STRING"),
        lambda it: it["offline"].update(routing={"segmentPrunerTypes": ["time"]}),
    ],
    ids=["time", "default_filter", "routing"],
)
def test_what_every_answer_depends_on_holds_the_whole_model(site, edit):
    pinot, folder, lock = site
    # Routing is only compared if the lock has it.
    pinot.definitions["events"]["offline"]["routing"] = {
        "instanceSelectorType": "replicaGroup"
    }
    write_lock(lock, lock_text(folder, pinot), folder)
    service = server._load_semantic_models(str(folder), lock)
    assert count(service)["status"] == "complete"
    change(pinot, service, edit)
    pinot.queries.clear()
    for dataset in ("events", "mobile"):
        assert codes(count(service, dataset)) == ["STALE_MODEL"]
        assert codes(verified(service, dataset)) == ["STALE_MODEL"]
    assert pinot.queries == []


def test_a_hold_reads_no_more_definitions_and_outlasts_an_outage(site, monkeypatch):
    pinot, folder, lock = site
    service = server._load_semantic_models(str(folder), lock)
    change(pinot, service, retype("ts", "TIMESTAMP"))
    read, calls = pinot.get_table_definition, []

    def counted(name):
        calls.append(name)
        return read(name)

    monkeypatch.setattr(pinot, "get_table_definition", counted)
    for _ in range(3):
        assert codes(count(service)) == ["STALE_MODEL"]
    assert len(calls) == 1

    def down(name):
        raise requests.ConnectionError("down")

    monkeypatch.setattr(pinot, "get_table_definition", down)
    expire(service)
    assert service.objections(RAW)
    assert codes(count(service)) == ["STALE_MODEL"]


def drop_index(definition):
    del definition["offline"]["tableIndexConfig"]["invertedIndexColumns"]


def test_a_lost_index_is_forecast_again_and_holds_nothing(site):
    pinot, folder, lock = site
    for name in ("events", "mobile"):
        model = events_model(id=name, policy={"allowed_cost_classes": ["A", "B"]})
        (folder / f"{name}.json").write_text(json.dumps(model), "utf-8")
    write_lock(lock, lock_text(folder, pinot), folder)
    service = server._load_semantic_models(str(folder), lock)
    filters = [{"dimension": "city", "op": "eq", "values": ["city_01"]}]
    assert count(service, filters=filters)["status"] == "complete"

    change(pinot, service, drop_index)

    refused = count(service, filters=filters)
    assert codes(refused) == ["COST_CLASS_NOT_ALLOWED"]
    assert not service.source.holds.get("events")


@pytest.mark.parametrize("outage", [False, True])
@pytest.mark.parametrize("already_lost", [False, True])
def test_one_expiry_forecasts_siblings_and_copies_again(
    site, monkeypatch, outage, already_lost
):
    pinot, folder, lock = site
    config = pinot.definitions["events"]["offline"]["tableIndexConfig"]
    config["invertedIndexColumns"] = ["city", "country"]
    for name in ("events", "mobile"):
        model = events_model(
            id=name,
            verified_queries=[BY_CITY],
            policy={"allowed_cost_classes": ["A", "B"]},
        )
        (folder / f"{name}.json").write_text(json.dumps(model), "utf-8")
    write_lock(lock, lock_text(folder, pinot), folder)
    service = server._load_semantic_models(str(folder), lock)
    profile = AgentProfile(service, pinot, Policy(), allow_local=True)
    scoped = profile.scoped(Grant(frozenset({"events"}), sql=True), "sub:alice")
    filters = [{"dimension": "city", "op": "eq", "values": ["city_01"]}]
    others = ((service, "mobile"), (scoped, "events"))

    def index(*columns):
        def edit(definition):
            config = definition["offline"]["tableIndexConfig"]
            config["invertedIndexColumns"] = list(columns)

        return edit

    if already_lost:
        # Another index is gone before anything is bound.
        change(pinot, service, index("city"))
    for it, name in ((service, "events"), *others):
        assert count(it, name, filters=filters)["status"] == "complete"

    after = copy.deepcopy(pinot.definitions["events"])
    index("country")(after)
    pinot.definitions["events"] = after
    only(service)
    assert codes(count(service, filters=filters)) == ["COST_CLASS_NOT_ALLOWED"]

    if outage:

        def down(name):
            raise requests.ConnectionError("down")

        monkeypatch.setattr(pinot, "get_table_definition", down)
    pinot.queries.clear()
    for it, name in others:
        if outage:
            with pytest.raises(requests.ConnectionError):
                count(it, name, filters=filters)
        else:
            assert codes(count(it, name, filters=filters)) == ["COST_CLASS_NOT_ALLOWED"]
        assert not it.source.held(name)
    assert pinot.queries == []
    assert service.objections(RAW) == []


def test_the_copies_of_the_agent_profile_are_held_too(site):
    pinot, folder, lock = site
    service = server._load_semantic_models(str(folder), lock)
    scoped = granted(service)
    assert verified(scoped)["status"] == "complete"
    assert check(RAW_BOUNDED, pinot, scoped)

    change(pinot, scoped, retype("city", "INT"))

    assert codes(verified(scoped)) == ["STALE_MODEL"]
    with pytest.raises(Refusal) as refused:
        check(RAW_BOUNDED, pinot, scoped)
    assert [reason.code for reason in refused.value.reasons] == ["STALE_MODEL"]


@pytest.mark.parametrize(
    ("column", "kind", "metrics_left"),
    [("ts", "TIMESTAMP", False), ("city", "INT", True)],
    ids=["whole", "partial"],
)
def test_discovery_keeps_a_known_hold_without_the_table(
    site, monkeypatch, column, kind, metrics_left
):
    pinot, folder, lock = site
    service = server._load_semantic_models(str(folder), lock)
    # One caller only shows what is there, so that the other one has read nothing.
    [before] = granted(service).find_metrics(FindRequest()).content["datasets"]
    scoped = granted(service)
    asked = FindRequest(query="event count by city")
    change(pinot, service, retype(column, kind))
    assert codes(verified(service)) == ["STALE_MODEL"]

    def down(name):
        raise requests.ConnectionError("down")

    monkeypatch.setattr(pinot, "get_table_definition", down)
    [found] = scoped.find_metrics(FindRequest()).content["datasets"]
    assert found.get("metrics", []) == (before["metrics"] if metrics_left else [])
    assert "verified_queries" not in found
    assert "city" not in [item["id"] for item in found.get("dimensions", [])]
    answer = scoped.find_metrics(asked).content
    assert "city" not in json.dumps(answer.get("next_step", ""))
    assert "by_city" not in json.dumps(answer)


def test_an_exact_count_in_sql_sees_a_change_before_the_refresh(site):
    pinot, folder, lock = site
    service = server._load_semantic_models(str(folder), lock)
    scoped = granted(service)
    sql = RAW_BOUNDED.replace("COUNT(*)", "COUNT(DISTINCT city)").replace(
        "LIMIT", "AND city <> 'null' LIMIT"
    )
    assert check(sql, pinot, scoped)
    definition = copy.deepcopy(pinot.definitions["events"])
    retype("city", "INT")(definition)
    pinot.definitions["events"] = definition

    with pytest.raises(Refusal) as refused:
        check(sql, pinot, scoped)
    assert [reason.code for reason in refused.value.reasons] == ["STALE_MODEL"]


def test_without_a_lock_a_usable_change_holds_nothing(site):
    pinot, folder, _ = site
    service = server._load_semantic_models(str(folder))
    change(pinot, service, retype("city", "INT"))
    assert verified(service)["status"] == "complete"
    assert service.objections(RAW) == []


def only(service, name="events"):
    """Let one model read its definition again, as staggered expiry does."""
    service.source.facts.expire(name)


def counted_reads(pinot, monkeypatch) -> list[str]:
    read, calls = pinot.get_table_definition, []

    def counted(name):
        calls.append(name)
        return read(name)

    monkeypatch.setattr(pinot, "get_table_definition", counted)
    return calls


def warm(service):
    profile = AgentProfile(service, service.source.pinot, Policy(), allow_local=True)
    scoped = profile.scoped(Grant(frozenset({"events"}), sql=True), "sub:alice")
    for it, name in ((service, "events"), (service, "mobile"), (scoped, "events")):
        assert verified(it, name)["status"] == "complete"
    return profile, scoped


def test_one_expiry_holds_every_sibling_and_copy_and_recovers(site, monkeypatch):
    pinot, folder, lock = site
    service = server._load_semantic_models(str(folder), lock)
    profile, scoped = warm(service)
    before = pinot.definitions["events"]
    after = copy.deepcopy(before)
    retype("ts", "TIMESTAMP")(after)
    pinot.definitions["events"] = after
    calls = counted_reads(pinot, monkeypatch)

    only(service)
    assert codes(count(service)) == ["STALE_MODEL"]
    later = profile.scoped(Grant(frozenset({"mobile"})), "sub:bob")
    for it, name in ((service, "mobile"), (scoped, "events"), (later, "mobile")):
        assert "isn't open to SQL" in it.pointer()
        found = it.find_metrics(FindRequest()).content["datasets"]
        assert all("verified_queries" not in dataset for dataset in found)
        assert codes(verified(it, name)) == ["STALE_MODEL"]
        assert codes(count(it, name)) == ["STALE_MODEL"]
        assert it.objections(RAW)
    with pytest.raises(Refusal):
        check(RAW_BOUNDED, pinot, scoped)
    # One read for each binding, and none for the calls after it.
    assert len(calls) == 4

    pinot.definitions["events"] = before
    only(service)
    calls.clear()
    for it, name in ((service, "events"), (service, "mobile"), (scoped, "events")):
        assert verified(it, name)["status"] == "complete"
        assert verified(it, name)["status"] == "complete"
        assert it.objections(RAW) == []
    assert check(RAW_BOUNDED, pinot, scoped)
    assert len(calls) == 3


def test_a_copy_that_sees_drift_first_holds_the_others(site):
    pinot, folder, lock = site
    service = server._load_semantic_models(str(folder), lock)
    _, scoped = warm(service)
    after = copy.deepcopy(pinot.definitions["events"])
    retype("city", "INT")(after)
    pinot.definitions["events"] = after

    only(scoped)

    assert codes(verified(scoped)) == ["STALE_MODEL"]
    for name in ("events", "mobile"):
        assert codes(verified(service, name)) == ["STALE_MODEL"]
        assert count(service, name)["status"] == "complete"


def test_an_outage_keeps_the_shared_hold_and_no_drifted_binding(site, monkeypatch):
    pinot, folder, lock = site
    service = server._load_semantic_models(str(folder), lock)
    warm(service)
    before = pinot.definitions["events"]
    after = copy.deepcopy(before)
    retype("ts", "TIMESTAMP")(after)
    pinot.definitions["events"] = after
    only(service)
    assert codes(count(service)) == ["STALE_MODEL"]

    read, calls = pinot.get_table_definition, []

    def down(name):
        calls.append(name)
        raise requests.ConnectionError("down")

    monkeypatch.setattr(pinot, "get_table_definition", down)
    for _ in range(3):
        assert codes(count(service, "mobile")) == ["STALE_MODEL"]
    assert len(calls) == 1

    # The table is back, but what was bound while it was held isn't used again.
    monkeypatch.setattr(pinot, "get_table_definition", read)
    only(service, "mobile")
    assert codes(count(service, "mobile")) == ["STALE_MODEL"]
    pinot.definitions["events"] = before
    only(service, "mobile")
    assert count(service, "mobile")["status"] == "complete"
    monkeypatch.setattr(pinot, "get_table_definition", down)
    pinot.queries.clear()
    with pytest.raises(requests.ConnectionError):
        service.source.open(
            service.entries["events"].model, service.entries["events"].templates
        )
    assert pinot.queries == []


def test_another_client_keeps_its_own_verdict(site):
    pinot, folder, lock = site
    service = server._load_semantic_models(str(folder), lock)
    assert count(service)["status"] == "complete"
    other = FakePinot()
    other.add(events_table(), events())
    other.definitions["events"] = copy.deepcopy(pinot.definitions["events"])
    change(pinot, service, retype("ts", "TIMESTAMP"))
    assert codes(count(service)) == ["STALE_MODEL"]
    assert service.source.lock.verdict(other, "events") is None


def test_a_slow_read_cannot_pair_its_old_table_with_a_newer_verdict(site, monkeypatch):
    pinot, folder, lock = site
    service = server._load_semantic_models(str(folder), lock)
    warm(service)
    expire(service)
    original = pinot.get_table_definition

    def delayed(name):
        changed = copy.deepcopy(original(name))
        retype("city", "INT")(changed)
        # A faster sibling already saw the original STRING definition again.
        monkeypatch.setattr(pinot, "get_table_definition", original)
        assert verified(service, "mobile")["status"] == "complete"
        return changed

    monkeypatch.setattr(pinot, "get_table_definition", delayed)
    slow = service.session("events")
    assert slow.bound.problem or slow.bound.table.columns["city"].type == "STRING"
    assert verified(service)["status"] == "complete"
    assert service.session("events").bound.table.columns["city"].type == "STRING"
