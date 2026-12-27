"""Arm A is the legacy tools of mcp-pinot 6.4.0, whatever this checkout serves.

``arm_a.lock.json`` pins the release's commit and one SHA-256 over its ``mcp_pinot``
sources. Arm A's sessions run with that package first on the path, and this module
says which package a process really loaded. See "Arm A" in docs/semantic-experiment.md.
"""

import hashlib
import json
from pathlib import Path

LOCK = Path(__file__).with_name("arm_a.lock.json")
AGENT = Path(__file__).with_name("agent.py")
# The manifest artifact with the package that prepare ran on, for the other arms.
CANDIDATE = "candidate_package_sha256"


def lock() -> dict[str, str]:
    return json.loads(LOCK.read_text(encoding="utf-8"))


def _source(path: Path) -> str:
    # The same on a checkout that converts line endings.
    data = path.read_bytes().replace(b"\r\n", b"\n")
    return hashlib.sha256(data).hexdigest()


def package_sha(package: Path) -> str:
    """One SHA-256 over the path and content of every Python file of a package."""
    lines = sorted(
        f"{path.relative_to(package).as_posix()}\0{_source(path)}\n"
        for path in package.rglob("*.py")
    )
    return hashlib.sha256("".join(lines).encode()).hexdigest()


def agent_sha() -> str:
    """The SHA-256 of the runner, which holds the agent's instructions."""
    return _source(AGENT)


def loaded() -> tuple[Path, str]:
    """The mcp_pinot folder of this process, and its SHA-256."""
    import mcp_pinot

    folder = Path(str(mcp_pinot.__file__)).parent
    return folder, package_sha(folder)


def stamp(sha: str) -> str:
    """What an answers file's ``runner`` says about the package of its sessions."""
    return f"mcp_pinot={sha[:16]}"


def ran_on(runner: str | None, sha: str) -> bool:
    return stamp(sha) in (runner or "").split()


def ran_on_pin(runner: str | None) -> bool:
    return ran_on(runner, lock()["package_sha256"])
