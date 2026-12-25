"""A replay can be shared across questions, but only for this caller and model."""

from dataclasses import replace
from unittest.mock import patch

from semantic_pinot import events_model

from mcp_pinot.agent_replay import Replay
from mcp_pinot.semantic.model import Model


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
