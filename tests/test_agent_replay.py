"""A replay can be shared across questions, but only for this caller and model."""

from dataclasses import replace
import os
from pathlib import Path
from unittest.mock import patch

import pytest
from semantic_pinot import events_model

from mcp_pinot.agent_replay import Replay, load_replay_key
from mcp_pinot.semantic.model import Model


def _key_file(path: Path, content: bytes, mode: int = 0o600) -> str:
    path.write_bytes(content)
    path.chmod(mode)
    return str(path)


def test_workers_share_tokens_only_with_the_same_key(tmp_path: Path):
    model = Model.model_validate(events_model())
    path = _key_file(tmp_path / "key", b"ab" * 32 + b"\n")
    first = Replay("analyst", "token", model, "tenant-a", load_replay_key(path))
    second = replace(first, key=load_replay_key(path))
    token = first.issue("2026-06-09T08:20:30Z")

    assert second.resolve(token) == "2026-06-09T08:20:30Z"
    assert replace(second, binding="tenant-b").resolve(token) is None
    assert replace(second, key=bytes(32)).resolve(token) is None
    # Without a key file, a worker keeps to its own process key.
    assert Replay("analyst", "token", model, "tenant-a").resolve(token) is None
    assert "key" not in repr(first)


@pytest.mark.parametrize(
    "content",
    [b"", b"ab" * 31, b"ab" * 33, b"zz" * 32, b"ab" * 32 + b"\n\n", b"\xff" * 32],
)
def test_a_malformed_key_is_refused_without_its_content(tmp_path: Path, content: bytes):
    path = _key_file(tmp_path / "key", content)
    with pytest.raises(ValueError, match="exactly 64 hex digits") as refused:
        load_replay_key(path)
    assert str(refused.value).endswith(path)


def test_a_key_path_must_be_a_readable_file(tmp_path: Path):
    with pytest.raises(ValueError, match="can't be read"):
        load_replay_key(str(tmp_path / "missing"))
    with pytest.raises(ValueError, match="not a file"):
        load_replay_key(str(tmp_path))


@pytest.mark.skipif(os.name != "posix", reason="POSIX file modes")
def test_a_key_file_open_to_others_is_refused(tmp_path: Path):
    path = tmp_path / "key"
    for mode in (0o644, 0o620):
        with pytest.raises(ValueError, match="open to others"):
            load_replay_key(_key_file(path, b"ab" * 32, mode))
    assert load_replay_key(_key_file(path, b"ab" * 32, 0o440)) == bytes.fromhex(
        "ab" * 32
    )


def test_replay_is_scoped_and_expires():
    model = Model.model_validate(events_model())
    scope = Replay("analyst", "internal", model)
    instant = "2026-06-09T08:20:30.501+05:30"
    with patch("mcp_pinot.agent_replay.time.time", return_value=1000) as now:
        token = scope.issue(instant)
        now.return_value = 1599
        assert scope.resolve(token) == instant
        assert scope.resolve(instant) is None
        assert replace(scope, principal="other").resolve(token) is None
        assert replace(scope, audience="another").resolve(token) is None
        for change in ({"version": "2.1.9"}, {"id": "other"}):
            updated = model.model_copy(update=change)
            assert replace(scope, model=updated).resolve(token) is None
        now.return_value = 1600
        assert scope.resolve(token) is None
