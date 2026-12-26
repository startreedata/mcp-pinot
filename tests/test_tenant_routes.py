"""Pinned brokers of tenant mode: every one is proved, or no tenant is served."""

from collections.abc import Mapping
import json
import time
from typing import Any

import pytest
from test_agent_tenants import (
    ISSUER,
    KEY,
    VALUES,
    Broker,
    World,
    config,
    pinot_client,
)

from mcp_pinot import tenant_proof as proof
from mcp_pinot.tenant import TenantError, load_tenancy

# The first is the configured broker of ``pinot_client``.
ROUTES = ["http://broker:8099", "http://broker-1:8099"]
CREDENTIALS = {f"PINOT_TENANT_{name.upper()}": f"Bearer {name}" for name in VALUES}


def pinned(world: World, endpoints: Any = ROUTES, **broker: Any) -> str:
    content = config()
    content["broker"] |= {"endpoints": endpoints, **broker}
    world.path.write_text(json.dumps(content), encoding="utf-8")
    return str(world.path)


def load(world: World, path: str, **changes: Any) -> Any:
    models = {name: e.model for name, e in world.service.entries.items()}
    return load_tenancy(
        path,
        models,
        {ISSUER},
        changes.pop("internal", world.internal),
        environ={"AUDIT_KEY": KEY, **CREDENTIALS},
        **changes,
    )


class Fleet:
    """One stand-in broker per route and tenant, some of which don't filter."""

    def __init__(self, world: World) -> None:
        self.world = world
        self.broken: set[tuple[str, str]] = set()
        self.made: dict[tuple[str, str], list[Broker]] = {}
        self.versions = {"controller": "0.20.0"} | {
            f"broker {route}": "0.20.0" for route in ROUTES
        }

    def connect(self, route: str, tenant: Any, parameters: Mapping[str, str]) -> Broker:
        unfiltered = (route, tenant.name) in self.broken
        pinot = self.world.internal if unfiltered else self.world.own[tenant.name]
        broker = Broker(pinot, parameters)
        self.made.setdefault((route, tenant.name), []).append(broker)
        return broker

    def tenancy(self) -> Any:
        return load(
            self.world,
            pinned(self.world),
            connect_route=self.connect,
            versions=lambda: self.versions,
        )


def ask(client: Any) -> None:
    client.run_generated_query(
        'SELECT COUNT(*) AS "rows" FROM "events" LIMIT 1',
        table="events",
        options=(),
        timeout_ms=1000,
        request_id="request-1",
    )


def test_every_route_is_proved_and_takes_its_turn(tmp_path: Any) -> None:
    fleet = Fleet(World(tmp_path))
    tenancy = fleet.tenancy()
    report = tenancy.guard.prove()
    assert report.state == "passed", report.failures
    assert set(fleet.made) == {(route, name) for route in ROUTES for name in VALUES}
    fleet.made.clear()
    client = tenancy.client("acme")
    for _ in range(4):
        ask(client)
    assert [len(fleet.made[route, "acme"][0].sent) for route in ROUTES] == [2, 2]


@pytest.mark.parametrize("canary", ["acme", "globex"])
def test_a_canary_failing_on_one_route_stops_all_tenants(
    tmp_path: Any, canary: str
) -> None:
    fleet = Fleet(World(tmp_path))
    tenancy = fleet.tenancy()
    assert tenancy.guard.prove().state == "passed"
    # A later renewal, with one member that no longer filters.
    fleet.broken.add((ROUTES[1], canary))
    report = tenancy.guard.prove()
    assert report.state == "failed"
    assert any(f"via {ROUTES[1]}" in failure for failure in report.failures)
    assert not any(tenancy.guard.serving(name) for name in VALUES)
    fleet.broken.clear()
    assert tenancy.guard.prove().state == "passed"


def test_a_tenant_failing_on_one_route_stays_off(tmp_path: Any) -> None:
    fleet = Fleet(World(tmp_path))
    fleet.broken.add((ROUTES[1], "initech"))
    report = fleet.tenancy().guard.prove()
    assert report.state == "passed" and report.tenants == {"acme", "globex"}


@pytest.mark.parametrize("seen", [None, "0.19.3"])
def test_every_route_needs_a_version_at_the_floor(
    tmp_path: Any, seen: str | None
) -> None:
    fleet = Fleet(World(tmp_path))
    if seen is None:
        del fleet.versions[f"broker {ROUTES[1]}"]
    else:
        fleet.versions[f"broker {ROUTES[1]}"] = seen
    report = fleet.tenancy().guard.prove()
    assert report.state == "failed" and ROUTES[1] in report.failures[0]


def test_the_inventory_covers_exactly_the_pinned_routes(tmp_path: Any) -> None:
    path = tmp_path / "inventory.json"
    settings = pinot_client().config
    current = {
        "distribution": "startree",
        "observed_at": int(time.time()),
        "controller": {"url": settings.controller_url, "version": "0.20.0"},
        "brokers": dict.fromkeys(ROUTES, "0.20.0"),
    }

    def read() -> dict[str, str]:
        return proof.read_versions(settings, "startree", path, tuple(ROUTES))

    path.write_text(json.dumps(current))
    assert {f"broker {route}" for route in ROUTES} <= set(read())
    for change in (
        {"observed_at": current["observed_at"] - 60},
        {"brokers": {ROUTES[0]: "0.20.0"}},
        {"brokers": current["brokers"] | {"http://broker-2:8099": "0.20.0"}},
    ):
        path.write_text(json.dumps(current | change))
        with pytest.raises(ValueError):
            read()


def test_real_clients_reach_the_pinned_brokers(tmp_path: Any) -> None:
    world = World(tmp_path)
    path = pinned(world, version_file=str(tmp_path / "inventory.json"))
    tenancy = load(world, path, internal=pinot_client())
    clients = tenancy.client("acme").broker.brokers
    assert [
        f"{c.config.broker_scheme}://{c.config.broker_host}:{c.config.broker_port}"
        for c in clients
    ] == ROUTES
    assert all(c.config.token == "Bearer acme" for c in clients)
    assert all(c.broker_parameters == {"tenant_id": "4242"} for c in clients)


@pytest.mark.parametrize(
    "endpoints",
    [
        [],
        "http://broker:8099",
        ["http://broker"],
        ["http://user@broker:8099"],
        ["http://broker:8099/query"],
        ["http://Broker:8099"],
        ["http://broker:70000"],
        ["http://broker:8099", "http://broker:8099"],
    ],
)
def test_an_unclear_list_of_brokers_stops_the_server(
    tmp_path: Any, endpoints: Any
) -> None:
    world = World(tmp_path)
    with pytest.raises(TenantError, match=r"broker\.endpoints"):
        load(world, pinned(world, endpoints), versions=dict)


def test_the_reference_broker_must_be_pinned(tmp_path: Any) -> None:
    world = World(tmp_path)
    with pytest.raises(TenantError, match="configured broker"):
        load(world, pinned(world, ROUTES[1:]), internal=pinot_client())


def test_one_connect_cannot_stand_for_several_brokers(tmp_path: Any) -> None:
    world = World(tmp_path)
    with pytest.raises(TenantError, match="single connect"):
        load(world, pinned(world), connect=world.connect, versions=dict)
