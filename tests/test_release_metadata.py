"""Release metadata and published MCP contract consistency checks.

These tests deliberately inspect source files without importing ``mcp_pinot.server``.
Importing the server loads deployment configuration and is unnecessary for checking
release metadata or static tool registration.
"""

from __future__ import annotations

import ast
import json
from pathlib import Path
import re
import tomllib

from packaging.requirements import Requirement
from packaging.version import Version
from scripts.prepare_registry_metadata import prepare_metadata
import yaml

ROOT = Path(__file__).resolve().parents[1]

EXPECTED_TOOL_NAMES = {
    "test_connection",
    "reload_table_filters",
    "read_query",
    "begin_investigation",
    "query_incident",
    "get_trace",
    "finish_investigation",
    "find_metrics",
    "describe_dataset",
    "lookup_values",
    "query_metrics",
    "run_verified_query",
    "list_tables",
    "get_table_size",
    "list_segments",
    "get_segment_index_metadata",
    "list_segment_metadata",
    "create_schema",
    "update_schema",
    "get_schema",
    "create_table_config",
    "update_table_config",
    "get_table_config",
}

REMOVED_TOOL_NAMES = {
    "table_details",
    "segment_list",
    "index_column_details",
    "segment_metadata_details",
}


def _json(path: str) -> dict:
    return json.loads((ROOT / path).read_text(encoding="utf-8"))


def _project_version() -> str:
    data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    return data["project"]["version"]


def _chart_versions() -> tuple[str, str]:
    text = (ROOT / "helm/mcp-pinot/Chart.yaml").read_text(encoding="utf-8")

    def value(key: str) -> str:
        match = re.search(rf'(?m)^{key}:\s*["\']?([^"\'\s]+)', text)
        assert match, f"Chart.yaml is missing {key}"
        return match.group(1)

    return value("version"), value("appVersion")


def _registered_tool_names() -> set[str]:
    tree = ast.parse(
        (ROOT / "mcp_pinot/server.py").read_text(encoding="utf-8"),
        filename="mcp_pinot/server.py",
    )
    names: set[str] = set()

    for node in tree.body:
        if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        for decorator in node.decorator_list:
            if not isinstance(decorator, ast.Call):
                continue
            target = decorator.func
            if not (
                isinstance(target, ast.Attribute)
                and isinstance(target.value, ast.Name)
                and target.value.id == "mcp"
                and target.attr == "tool"
            ):
                continue

            explicit_name = next(
                (
                    keyword.value.value
                    for keyword in decorator.keywords
                    if keyword.arg == "name"
                    and isinstance(keyword.value, ast.Constant)
                    and isinstance(keyword.value.value, str)
                ),
                None,
            )
            names.add(explicit_name or node.name)

    return names


def _tool_auth_contract() -> dict[str, str]:
    tree = ast.parse(
        (ROOT / "mcp_pinot/server.py").read_text(encoding="utf-8"),
        filename="mcp_pinot/server.py",
    )
    contract: dict[str, str] = {}
    for node in tree.body:
        if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        for decorator in node.decorator_list:
            if not isinstance(decorator, ast.Call):
                continue
            target = decorator.func
            if not (
                isinstance(target, ast.Attribute)
                and isinstance(target.value, ast.Name)
                and target.value.id == "mcp"
                and target.attr == "tool"
            ):
                continue
            auth = next(
                (
                    keyword.value
                    for keyword in decorator.keywords
                    if keyword.arg == "auth"
                ),
                None,
            )
            assert isinstance(auth, ast.Name), f"{node.name} must declare auth"
            contract[node.name] = auth.id
    return contract


def test_release_versions_are_aligned() -> None:
    version = _project_version()
    manifest = _json("manifest.json")
    registry = _json("server.json")
    chart_version, chart_app_version = _chart_versions()
    lock = tomllib.loads((ROOT / "uv.lock").read_text(encoding="utf-8"))
    locked_project = next(
        package for package in lock["package"] if package["name"] == "mcp-pinot-server"
    )

    assert re.fullmatch(r"\d+\.\d+\.\d+(?:[-+][A-Za-z0-9.-]+)?", version)
    assert manifest["manifest_version"] == "0.4"
    assert manifest["version"] == version
    assert registry["version"] == version
    versioned_packages = [
        package for package in registry["packages"] if package["registryType"] != "oci"
    ]
    assert {package["version"] for package in versioned_packages} == {
        str(Version(version))
    }
    oci_packages = [
        package for package in registry["packages"] if package["registryType"] == "oci"
    ]
    assert oci_packages
    assert all(
        package["identifier"].endswith(f":{version}") for package in oci_packages
    )
    assert chart_version == version
    assert chart_app_version == version
    assert Version(locked_project["version"]) == Version(version)


def test_mcp_2_dependency_contract_is_declared_and_locked() -> None:
    """Prevent a permissive range from leaving release artifacts on MCP 1.x."""
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    requirements = {
        requirement.name: requirement
        for dependency in project["project"]["dependencies"]
        if (requirement := Requirement(dependency)).name in {"mcp", "fastmcp"}
    }
    lock = tomllib.loads((ROOT / "uv.lock").read_text(encoding="utf-8"))
    locked_versions = {
        package["name"]: Version(package["version"])
        for package in lock["package"]
        if package["name"] in {"mcp", "fastmcp"}
    }

    assert requirements.keys() == {"mcp", "fastmcp"}
    assert locked_versions.keys() == {"mcp", "fastmcp"}
    assert locked_versions["mcp"].major == 2
    assert locked_versions["fastmcp"].major == 4
    for name in requirements:
        assert locked_versions[name] in requirements[name].specifier


def test_manifest_tools_match_static_server_contract() -> None:
    manifest = _json("manifest.json")
    tools = manifest["tools"]
    manifest_names = {tool["name"] for tool in tools}

    assert len(manifest_names) == len(tools), "manifest tool names must be unique"
    assert manifest_names == EXPECTED_TOOL_NAMES
    assert _registered_tool_names() == EXPECTED_TOOL_NAMES
    assert manifest_names.isdisjoint(REMOVED_TOOL_NAMES)

    for tool in tools:
        assert re.fullmatch(r"[a-z][a-z0-9_]*", tool["name"])
        assert tool["description"].strip().endswith(".")


def test_the_wheel_has_every_package() -> None:
    data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    folders = {path.parent for path in (ROOT / "mcp_pinot").rglob("*.py")}
    names = {".".join(folder.relative_to(ROOT).parts) for folder in folders}
    assert set(data["tool"]["setuptools"]["packages"]) == names


def test_every_tool_declares_least_privilege_authorization() -> None:
    contract = _tool_auth_contract()
    assert contract["reload_table_filters"] == "_ADMIN_AUTH"
    assert contract["create_schema"] == "_WRITE_AUTH"
    assert contract["update_schema"] == "_WRITE_AUTH"
    assert contract["create_table_config"] == "_WRITE_AUTH"
    assert contract["update_table_config"] == "_WRITE_AUTH"
    for name in EXPECTED_TOOL_NAMES - {
        "reload_table_filters",
        "create_schema",
        "update_schema",
        "create_table_config",
        "update_table_config",
    }:
        assert contract[name] == "_READ_AUTH"


def test_container_entrypoint_does_not_shell_expand_dotenv() -> None:
    script = (ROOT / "run.sh").read_text(encoding="utf-8")
    assert "load_dotenv" in script
    assert not re.search(r"(?m)^\s*(?:source|\.)\s+", script)
    assert "export $(" not in script
    assert "xargs" not in script


def test_registry_and_release_metadata_are_publishable_and_pinned() -> None:
    dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    workflow = (ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
    manifest = _json("manifest.json")
    registry = _json("server.json")
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))

    assert 1 <= len(registry["description"]) <= 100
    for package in registry["packages"]:
        if package["registryType"] == "oci":
            assert "registryBaseUrl" not in package
            assert "version" not in package
    assert (
        'LABEL io.modelcontextprotocol.server.name="io.github.startreedata/mcp-pinot"'
        in dockerfile
    )
    assert "${{ steps.release_version.outputs.version }}" in workflow
    assert "ghcr.io/${{ github.repository }}:${{ github.ref_name }}" not in workflow
    assert "/mcpb/main/" not in manifest["$schema"]
    assert re.search(r"/mcpb/[0-9a-f]{40}/", manifest["$schema"])
    requirements = {Requirement(dep) for dep in project["project"]["dependencies"]}
    assert Requirement("pinotdb>=9.2.1,<11") in requirements
    assert '"4.0.0"' not in (ROOT / "mcp_pinot/__init__.py").read_text(encoding="utf-8")


def test_pre_releases_are_never_published_to_the_mcp_registry() -> None:
    # The registry marks the highest semver as latest, so publishing 5.0.0-beta.1
    # made the beta the default version over 4.1.0.
    workflow = yaml.safe_load(
        (ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
    )
    jobs = workflow["jobs"]
    assert "!contains(github.ref_name, '-')" in jobs["publish-mcp-registry"]["if"]

    # The skip is expected for a pre-release, so the summary must not fail on it.
    skipped_ok = (
        "needs.publish-mcp-registry.result == 'skipped' "
        "&& contains(github.ref_name, '-')"
    )
    notify = {step["name"]: step["if"] for step in jobs["notify"]["steps"]}
    assert skipped_ok in notify["Notify on success"]
    assert skipped_ok in notify["Notify on failure"]

    manual = (ROOT / ".github/workflows/publish-mcp-registry.yml").read_text(
        encoding="utf-8"
    )
    assert re.search(r"v\*-\*\)[^\n]*exit 1", manual)


def _publisher_pin(workflow_text: str) -> tuple[str, str]:
    version = re.search(
        r"releases/download/(v[0-9.]+)/mcp-publisher_linux_amd64", workflow_text
    )
    digest = re.search(r"([0-9a-f]{64})  mcp-publisher\.tar\.gz", workflow_text)
    assert version and digest
    return version.group(1), digest.group(1)


def test_registry_status_workflow_runs_as_the_repository() -> None:
    # The registry grants io.github.startreedata/* to this repository's OIDC
    # identity; a personal login gets the org namespace only for org owners.
    text = (ROOT / ".github/workflows/mcp-registry-status.yml").read_text(
        encoding="utf-8"
    )
    workflow = yaml.safe_load(text)
    # PyYAML reads the bare `on` key as True.
    assert set(workflow.get("on", workflow.get(True))) == {"workflow_dispatch"}
    assert workflow["jobs"]["set-status"]["permissions"]["id-token"] == "write"
    assert "mcp-publisher login github-oidc" in text

    release = (ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
    assert _publisher_pin(text) == _publisher_pin(release)


def test_registry_metadata_preparation_uses_canonical_oci_references(tmp_path) -> None:
    metadata_path = tmp_path / "server.json"
    metadata_path.write_text(
        json.dumps(
            {
                "version": "4.0.0",
                "packages": [
                    {
                        "registryType": "pypi",
                        "identifier": "mcp-pinot-server",
                        "version": "4.0.0",
                    },
                    {
                        "registryType": "oci",
                        "registryBaseUrl": "https://ghcr.io",
                        "identifier": "ghcr.io/startreedata/mcp-pinot:4.0.0",
                        "version": "4.0.0",
                    },
                ],
            }
        ),
        encoding="utf-8",
    )

    prepare_metadata(metadata_path, "v5.0.0-beta.1")

    prepared = json.loads(metadata_path.read_text(encoding="utf-8"))
    assert prepared["version"] == "5.0.0-beta.1"
    assert prepared["packages"][0]["version"] == "5.0.0b1"
    assert prepared["packages"][1] == {
        "registryType": "oci",
        "identifier": "ghcr.io/startreedata/mcp-pinot:5.0.0-beta.1",
    }
