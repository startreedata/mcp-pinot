"""Checks of local version evidence and the broker's native response contract."""

from dataclasses import replace
import json
import time

import httpx
from pinotdb.native import decode_query_response
import pytest
from semantic_pinot import DAY, events_table, ms
from test_agent_tenants import ISSUER, KEY, VALUES, Broker, World, config

from mcp_pinot import tenant_proof as proof
from mcp_pinot.config import PinotConfig
from mcp_pinot.tenant import TenantError, load_tenancy


def test_inventory_covers_the_exact_live_route(tmp_path):
    config = PinotConfig(
        "https://control:9000", "broker", 8099, "https", None, None, None, "", False
    )
    path = tmp_path / "inventory.json"
    broker = "https://broker:8099"
    current = {
        "distribution": "startree",
        "observed_at": int(time.time()),
        "controller": {"url": config.controller_url, "version": "0.20.0"},
        "brokers": {broker: "0.20.1"},
    }
    path.write_text(json.dumps(current))
    assert proof.read_versions(config, "startree", path)["broker"] == "0.20.1"
    for change in (
        {"distribution": "pinot"},
        {"observed_at": current["observed_at"] - 60},
        {"controller": {"url": "https://another:9000", "version": "0.20.0"}},
        {"brokers": {"https://standby:8099": "0.20.0"}},
        {"brokers": {broker: "0.20.0", "https://other:8099": "0.19.0"}},
    ):
        path.write_text(json.dumps(current | change))
        with pytest.raises(ValueError):
            proof.read_versions(config, "startree", path)


def test_proof_uses_epoch_units_and_requires_a_physical_scalar_key():
    start = ms("2026-10-10")
    window = proof.Window("day", DAY, (start, start + DAY))
    data = events_table()
    clause = window.condition("events", data, "user_id", "LONG")
    assert clause == f'"day" >= {start // DAY} AND "day" < {start // DAY + 1}'
    with pytest.raises(ValueError, match="scalar"):
        window.condition("events", data, "user_id", "STRING")
    with pytest.raises(ValueError, match="physical"):
        window.condition("events", {"schema": data["schema"]}, "user_id", "LONG")
    for field in data["schema"]["dimensionFieldSpecs"]:
        if field["name"] == "user_id":
            field["singleValueField"] = False
    with pytest.raises(ValueError, match="scalar"):
        window.condition("events", data, "user_id", "LONG")


def native(value=7, **extra):
    return decode_query_response(
        {
            "exceptions": [],
            "numServersQueried": 2,
            "numServersResponded": 2,
            "numGroupsLimitReached": False,
            "partialResult": False,
            "rlsFiltersApplied": True,
            "resultTable": {
                "dataSchema": {"columnNames": ["rows"], "columnDataTypes": ["LONG"]},
                "rows": [[value]],
            },
        }
        | extra
    )


def test_canary_counts_must_be_exact_and_complete():
    assert proof.count(native(2**53 + 1)) == 2**53 + 1
    for flags in (
        {"partialResult": True},
        {"numServersResponded": 1},
        {"numGroupsLimitReached": True},
        {"numSegmentsPrunedInvalid": 1},
        {"numGroupsLimitReached": None},
    ):
        assert proof.count(native(**flags)) is None


def test_pruned_count_is_only_evidence_of_empty_input():
    no_servers = {
        "numServersQueried": 0,
        "numServersResponded": 0,
        "rlsFiltersApplied": False,
    }
    sql = 'SELECT COUNT(*) AS "rows" FROM "events" WHERE "user_id" = 2 LIMIT 1'
    empty = native(0, **no_servers)
    assert proof.empty_input(empty, sql)
    assert proof.count(empty) is None
    assert proof.count(empty, crossed=True) == 0
    assert not proof.empty_input(empty, sql.replace("COUNT(*)", "user_id"))
    assert not proof.empty_input(native(1, **no_servers), sql)
    assert not proof.empty_input(native(0, rlsFiltersApplied=False), sql)


def test_probes_require_the_specific_broker_errors():
    request = httpx.Request("POST", "https://broker.test/query/sql")
    for status, code, expected in (
        (400, "RLS_PARAM_MISSING", True),
        (400, "RLS_PARAM_INVALID", False),
        (429, "RLS_PARAM_MISSING", False),
    ):
        response = httpx.Response(status, request=request, json={"code": code})
        with pytest.raises(httpx.HTTPStatusError) as failure:
            response.raise_for_status()
        assert proof.missing_parameter(failure.value) is expected
    for code, message, expected in (
        (700, "Query options are not allowed in the SQL for this request", True),
        (700, "Unknown query option", False),
        (250, "Timeout", False),
    ):
        response = decode_query_response(
            {"exceptions": [{"errorCode": code, "message": message}]}
        )
        assert proof.rejected_set(response) is expected


def test_a_group_limit_needs_the_flag_and_a_control_with_two_groups():
    two = native(resultTable=grouped(2))
    flagged = native(numGroupsLimitReached=True, resultTable=grouped(1))
    assert proof.group_limit_reported(two, flagged)
    # The broker ignored the option, or nothing could have been dropped.
    assert not proof.group_limit_reported(two, native(resultTable=grouped(2)))
    assert not proof.group_limit_reported(
        native(resultTable=grouped(1)), native(numGroupsLimitReached=True)
    )
    assert not proof.group_limit_reported(flagged, flagged)
    assert not proof.group_limit_reported(two, None)


def test_a_capped_or_incomplete_result_is_not_all_rows():
    assert proof.all_rows_returned(native(resultTable=grouped(3)), 3)
    assert not proof.all_rows_returned(native(resultTable=grouped(2)), 3)
    for flags in ({"partialResult": True}, {"numServersResponded": 1}):
        assert not proof.all_rows_returned(native(resultTable=grouped(3), **flags), 3)


def grouped(rows):
    return {
        "dataSchema": {"columnNames": ["key"], "columnDataTypes": ["LONG"]},
        "rows": [[index] for index in range(rows)],
    }


class IgnoresGroupLimit(Broker):
    def run_generated_query(self, sql, *, options, **kwargs):
        kept = [item for item in options if not item.startswith("numGroupsLimit")]
        return super().run_generated_query(sql, options=kept, **kwargs)


def capped_world(tmp_path, lowers_limit_to=None, broker=Broker):
    def make(world, tenant, parameters):
        world.own[tenant.name].lowers_limit_to = lowers_limit_to
        return broker(world.own[tenant.name], parameters)

    return World(tmp_path, acme=make)


@pytest.mark.parametrize(
    ("changes", "says"),
    [
        ({"broker": IgnoresGroupLimit}, "numGroupsLimit=1 wasn't flagged"),
        # A broker response limit of max_rows returns one row too few.
        ({"lowers_limit_to": 1000}, "LIMIT 1001 didn't return 1001"),
    ],
)
def test_a_failed_capacity_canary_stops_all_tenants(tmp_path, changes, says):
    world = capped_world(tmp_path, **changes)
    tenancy = world.tenancy()
    report = tenancy.guard.prove()
    assert report.state == "failed"
    assert [says in failure for failure in report.failures] == [True]
    assert not any(tenancy.guard.serving(name) for name in VALUES)


def test_capacity_is_checked_again_on_renewal(tmp_path):
    world = World(tmp_path)
    tenancy = world.tenancy()
    assert tenancy.guard.prove().state == "passed"
    world.own["acme"].lowers_limit_to = 1000
    assert tenancy.guard.prove().state == "failed"
    assert not tenancy.guard.serving("globex")


def test_a_default_group_column_needs_no_plain_name(tmp_path):
    world = World(tmp_path)
    entry = world.service.entries["events"]
    dataset = entry.model.dataset
    time = dataset.time.model_copy(update={"column": "event-time"})
    model = entry.model.model_copy(
        update={"dataset": dataset.model_copy(update={"time": time})}
    )
    world.service.entries["events"] = replace(entry, model=model)
    assert world.tenancy().capacity["events"] == proof.Capacity(1000, "event-time")


def test_the_group_column_can_be_named(tmp_path):
    world = World(tmp_path)
    content = config()
    content["proof"]["group_by"] = {"events": "platform"}
    world.path.write_text(json.dumps(content))
    tenancy = world.tenancy()
    assert tenancy.guard.prove().state == "passed"
    assert tenancy.capacity["events"] == proof.Capacity(1000, "platform")
    for wrong in ({"events": "account_id"}, {"events": 'a"b'}, {"other": "ts"}):
        content["proof"]["group_by"] = wrong
        world.path.write_text(json.dumps(content))
        with pytest.raises(TenantError, match=r"proof\.group_by"):
            world.tenancy()


def test_a_model_without_a_time_column_stops_startup_with_the_reason(tmp_path):
    world = World(tmp_path)
    model = world.service.entries["events"].model
    dataset = model.dataset.model_copy(update={"time": None})
    with pytest.raises(TenantError, match=r"proof\.windows: .*model time column"):
        load_tenancy(
            str(world.path),
            {"events": model.model_copy(update={"dataset": dataset})},
            {ISSUER},
            world.internal,
            connect=world.connect,
            versions=lambda: world.versions,
            environ={"AUDIT_KEY": KEY},
        )
