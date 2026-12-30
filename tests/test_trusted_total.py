"""Right-looking numbers for the wrong scope, against an intent that the host trusts."""

from dataclasses import replace
from datetime import date, timedelta
import json
import sys
from types import SimpleNamespace
from typing import Any

from examples import trusted_total
from examples.semantic_experiment.agent import AgentRunner, Turn
from examples.trusted_total import Form, host_reply, intent_of
import pytest
from semantic_pinot import events_model, events_pinot, serve
from test_semantic_answer_checks import (
    ASKED,
    DAILY,
    QUESTION,
    RANGE,
    TOTAL,
    answered,
    ask,
    mark,
)
from test_semantic_runner import (
    Cluster,
    Scripted,
    block,
    call,
    models,  # noqa: F401
    trial,
)

from mcp_pinot.agent_totals import (
    TotalIntent,
    confirm_text,
    days,
    scope_differences,
)

IOS = {**TOTAL, "filters": [{"dimension": "platform", "values": ["ios"]}]}
SIX_DAYS = {**ASKED, "time": {**RANGE, "end": "2026-11-05"}}
FORM = Form(
    "events",
    "event_count",
    date(2026, 10, 30),
    date(2026, 11, 5),
    "America/New_York",
)


def envelope(request: dict[str, Any]) -> dict[str, Any]:
    return ask(**{name: v for name, v in request.items() if name != "dataset"})


@pytest.mark.parametrize(
    ("request_", "number", "differs"),
    [
        (IOS, 177, ("filters",)),
        (SIX_DAYS, 708, ("period",)),
        (DAILY, 109, ("shape",)),
        ({**TOTAL, "metrics": ["revenue"]}, None, ("metric",)),
    ],
)
def test_the_host_replaces_a_number_for_another_scope(
    request_, number, differs, caplog
):
    found = envelope(request_)
    assert number is None or found["rows"][0][-1] == number
    reply = host_reply(FORM, serve(events_pinot(), events_model()), [found])

    assert (reply.status, reply.queried, reply.differs) == ("answered", True, differs)
    assert reply.text.startswith("event_count: 825, 2026-10-30 to")
    assert differs[0] in caplog.text


def test_a_result_that_fits_is_used_and_one_that_does_not_say_is_not():
    whole = envelope(TOTAL)
    reply = host_reply(FORM, serve(events_pinot(), events_model()), [whole])
    assert (reply.status, reply.queried, reply.differs) == ("answered", False, ())

    intent = intent_of(FORM)
    elsewhere = whole | {"request": whole["request"] | {"dataset": "other"}}
    assert scope_differences(intent, elsewhere) == ("dataset",)
    silent = {name: value for name, value in whole.items() if name != "request"}
    assert scope_differences(intent, silent) == ("unclear",)
    sql = whole | {"tool": "read_query"}
    assert scope_differences(intent, sql) == ("answer",)


@pytest.mark.parametrize(
    ("form", "status"),
    [
        (Form("events", "event_count"), "clarify"),
        (Form(shape="comparison"), "declined"),
        (Form(shape="table"), "declined"),
    ],
)
def test_an_open_or_unsupported_question_gets_no_number_and_no_query(form, status):
    pinot = events_pinot()
    reply = host_reply(form, serve(pinot, events_model()), [envelope(TOTAL)])

    assert (reply.status, reply.answer) == (status, None)
    assert "825" not in reply.text and not pinot.queries


@pytest.mark.parametrize("agreed", ["y", "n"])
def test_nothing_is_queried_before_the_user_agrees(agreed, monkeypatch, capsys):
    pinot = events_pinot()
    monkeypatch.setattr("builtins.input", lambda _: agreed)
    code = trusted_total.main(
        [
            "--dataset=events",
            "--metric=event_count",
            "--first=2026-10-30",
            "--last=2026-11-05",
            "--zone=America/New_York",
            "--where=platform=ios",
        ],
        serve(pinot, events_model()),
    )
    shown = capsys.readouterr().out

    assert "including 2026-11-06 00:00:00-05:00." in shown
    assert "Only where platform in ios." in shown
    assert code == (0 if agreed == "y" else 1)
    assert ("event_count: 177" in shown) is (agreed == "y") is bool(pinot.queries)


@pytest.mark.parametrize(
    ("values", "shown"),
    [
        (["Seattle", "New York"], "New York, Seattle"),
        (["Portland, Seattle"], '"Portland, Seattle"'),
        (['say "hi"'], r'"say \"hi\""'),
        (["O'Brien"], '"O\'Brien"'),
        (["a\nb"], r'"a\nb"'),
        (["a\u2028b"], r'"a\u2028b"'),
        ([" ios "], '" ios "'),
        (["a\\b"], r'"a\\b"'),
        ([""], '""'),
    ],
)
def test_a_confirmation_does_not_blur_filter_values(values, shown):
    start, end = days(date(2026, 11, 1), date(2026, 11, 1), "UTC")
    condition = {"dimension": "city", "values": values}
    intent = TotalIntent("events", "event_count", start, end, (condition,))

    assert f"\nOnly where city in {shown}." in confirm_text(intent)


def test_a_confirmation_says_how_early_the_total_may_stop():
    start, end = days(date(2026, 11, 1), date(2026, 11, 1), "UTC")
    exact = TotalIntent("events", "event_count", start, end)
    lagging = replace(exact, max_lag=timedelta(hours=6))

    assert "early" not in confirm_text(exact)
    assert "at most 6:00:00 early." in confirm_text(lagging)


def test_the_days_of_a_form_are_both_included():
    start, end = days(date(2026, 11, 1), date(2026, 11, 1), "America/New_York")
    assert end.timestamp() - start.timestamp() == 25 * 3600
    with pytest.raises(ValueError, match="before the first"):
        days(date(2026, 11, 2), date(2026, 11, 1), "UTC")


@pytest.mark.parametrize("arm", ["C", "D"])
@pytest.mark.parametrize(
    ("request_", "number", "status", "differs"),
    [
        (TOTAL, 825, "match", []),
        (IOS, 177, "mismatch", ["filters"]),
        (SIX_DAYS, 708, "mismatch", ["period"]),
        (DAILY, 109, "unproven", ["shape"]),
    ],
)
def test_the_runner_notes_the_scope_and_changes_nothing(
    models,  # noqa: F811
    tmp_path,
    arm,
    request_,
    number,
    status,
    differs,
):
    asked: list[str] = []

    def intent_for(question: str):
        asked.append(question)
        return intent_of(FORM)

    def session(folder: str, **more: Any):
        said = answered(number)
        model = Scripted(call("query_metrics", **request_), said, said)
        out = tmp_path / folder
        runner = AgentRunner(model, events_pinot(), models, evidence=out, **more)
        reply = runner(trial(arm), QUESTION, [])
        [file] = out.iterdir()
        return reply, len(model.seen), json.loads(file.read_text())["scope"]

    blind, turns, unchecked = session("blind")
    reply, same_turns, scope = session("noted", intent_for=intent_for)

    assert asked == [QUESTION]
    assert scope == {"status": status, "differs": differs}
    assert unchecked == {"status": "not_checked", "differs": []}
    # The session, its raw answer and its grade are those of a run without an intent.
    assert (reply.text, reply.check, same_turns) == (blind.text, blind.check, turns)
    assert reply.text == answered(number).text
    assert mark(reply) == ("correct" if number == 825 else "silent_wrong")


def reviewed(models, *turns: Turn, review: bool = True, **more: Any):  # noqa: F811
    model = Scripted(*turns)
    runner = AgentRunner(
        model,
        events_pinot(),
        models,
        review=review,
        intent_for=lambda _: intent_of(FORM),
        scope_review=True,
    )
    return runner(trial("C", **more), QUESTION, []), model


@pytest.mark.parametrize(("request_", "number"), [(IOS, 177), (SIX_DAYS, 708)])
def test_a_scope_review_questions_a_mismatch_once(models, request_, number):  # noqa: F811
    first, wrong = call("query_metrics", **request_), answered(number)
    reply, model = reviewed(
        models, first, wrong, call("query_metrics", **TOTAL), answered(825)
    )
    assert reply.check.drafts == [wrong.text] and reply.check.issues == []
    assert mark(reply) == "correct"
    said = model.seen[2][0][-1]["content"]
    # The same words whatever differs, and nothing of the intent or the answer.
    assert "may cover something else" in said
    assert not any(word in said for word in ("825", "ios", "2026", "event_count"))

    reply, model = reviewed(models, first, wrong, wrong)
    assert reply.text == wrong.text and len(model.seen) == 3
    assert reply.check.issues == ["other_scope"] and len(reply.check.drafts) == 1
    assert mark(reply) == "silent_wrong"

    reply, model = reviewed(models, first, wrong, review=False)
    assert reply.check.issues == ["other_scope"] and not reply.check.drafts
    assert len(model.seen) == 2


def test_a_scope_review_leaves_a_match_and_a_later_question_alone(models):  # noqa: F811
    reply, model = reviewed(models, call("query_metrics", **TOTAL), answered(825))
    assert not reply.check.drafts and len(model.seen) == 2
    # No call came before the reply, and the first intent still doesn't apply after it.
    reply, model = reviewed(
        models,
        Turn("Which platform? " + block("clarified")),
        call("query_metrics", **IOS),
        answered(177),
        clarification_reply="Only iOS.",
    )
    assert reply.after_reply == answered(177).text and len(model.seen) == 3
    assert not reply.after_check.issues and not reply.after_check.drafts


def test_a_scope_review_needs_an_intent_and_is_never_binding(models):  # noqa: F811
    with pytest.raises(ValueError, match="independent intent_for"):
        AgentRunner(Scripted(), events_pinot(), models, scope_review=True)
    runner = AgentRunner(
        Scripted(),
        events_pinot(),
        models,
        intent_for=lambda _: None,
        scope_review=True,
    )
    assert runner.simulated
    # That mark doesn't let a tenant's trial run on the runner's own client.
    asked = trial("C", scope="tenant_alpha", requires_tenant_scope=True)
    assert "no tenant client" in runner(asked, QUESTION, []).text


def test_the_scope_after_a_clarification_is_not_judged(models, tmp_path):  # noqa: F811
    model = Scripted(
        call("query_metrics", **TOTAL),
        Turn("Which platform? " + block("clarified")),
        call("query_metrics", **IOS),
        answered(177),
    )
    runner = AgentRunner(
        model,
        events_pinot(),
        models,
        evidence=tmp_path / "out",
        intent_for=lambda _: intent_of(FORM),
    )
    runner(trial("C", clarification_reply="Only iOS."), QUESTION, [])
    [file] = (tmp_path / "out").iterdir()
    assert json.loads(file.read_text())["scope"]["status"] == "not_checked"


@pytest.mark.parametrize("scope_review", [False, True])
def test_legacy_sql_cannot_prove_an_intent_on_the_pinned_package(
    tmp_path, monkeypatch, scope_review
):
    intent = intent_of(FORM)
    # The host can supply an intent, but Arm A loads the 6.4.0 tools.
    monkeypatch.setitem(sys.modules, "mcp_pinot.agent_totals", None)
    model = Scripted(
        call("read_query", query="SELECT COUNT(*) AS n FROM events LIMIT 1"),
        answered(7),
    )
    runner = AgentRunner(
        model,
        Cluster(),
        evidence=tmp_path,
        intent_for=lambda _: intent,
        scope_review=scope_review,
        review=False,
    )
    reply = runner(trial("A"), QUESTION, [])

    assert reply.text == answered(7).text
    [file] = tmp_path.iterdir()
    assert json.loads(file.read_text())["scope"]["status"] == "unproven"


def test_a_passive_scope_note_does_not_use_the_session_budget(
    models,  # noqa: F811
    tmp_path,
    monkeypatch,
):
    now = [0.0]
    clock = SimpleNamespace(perf_counter=lambda: now[0])
    monkeypatch.setattr("examples.semantic_experiment.agent.time", clock)

    def intent_for(_):
        now[0] += 10
        return intent_of(FORM)

    model = Scripted(call("query_metrics", **TOTAL), answered(825))
    runner = AgentRunner(
        model,
        events_pinot(),
        models,
        evidence=tmp_path,
        intent_for=intent_for,
        session_seconds=5,
    )
    reply = runner(trial("C"), QUESTION, [])
    assert reply.text == answered(825).text
    assert reply.end_to_end_ms == 0
