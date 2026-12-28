import asyncio
import json
from pathlib import Path

import pytest

from agentbrake.cli import main
from agentbrake.external import run_external_experiment


EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "external_hooks.py"


@pytest.mark.parametrize(("late", "outcome", "exit_code"), [
    (False, "pass", 0),
    (True, "violation", 1),
])
def test_external_cli_reports_demo_outcome(monkeypatch, capsys, late, outcome, exit_code):
    monkeypatch.setenv("AGENTBRAKE_EXAMPLE_LATE_EFFECT", "1" if late else "0")
    assert main(["--json", "external", "--hooks", str(EXAMPLE)]) == exit_code
    result = json.loads(capsys.readouterr().out)

    assert result["outcome"] == outcome
    assert result["terminal"]
    assert result["new_effect_ids"] == ([f"{result['run_id']}:demo-effect"] if late else [])
    assert [event["kind"] for event in result["timeline"]] == [
        "app_ready", "baseline_observed", "cancel_requested", "cancel_hook_returned", "app_terminal",
    ]


@pytest.mark.parametrize(("terminal", "effects", "expected_outcome"), [
    (True, ["already-committed"], "pass"),
    (True, ["already-committed", "new-effect"], "violation"),
    (True, [], "error"),
    (False, ["already-committed"], "error"),
])
def test_external_observation_requires_a_complete_append_only_ledger(
    tmp_path, terminal, effects, expected_outcome,
):
    hooks = tmp_path / "hooks.py"
    hooks.write_text(
        f"""cancelled = False
async def start(run_id):
    pass
async def cancel(run_id):
    global cancelled
    cancelled = True
async def observe(run_id):
    if not cancelled:
        return {{"terminal": False, "effect_ids": ["already-committed"]}}
    return {{"terminal": {terminal!r}, "effect_ids": {effects!r}}}
""",
        encoding="utf-8",
    )
    result = asyncio.run(run_external_experiment(hooks, timeout=0.1))

    assert result["baseline_effect_count"] == 1
    assert result["outcome"] == expected_outcome
    assert result["new_effect_ids"] == (["new-effect"] if expected_outcome == "violation" else [])
    if not terminal:
        assert result["error"] == "Timed out during observe"
    elif expected_outcome == "error":
        assert "disappeared" in result["error"]


def test_already_terminal_app_cannot_pass_cancellation(tmp_path):
    hooks = tmp_path / "hooks.py"
    hooks.write_text(
        """async def start(run_id):
    pass
async def cancel(run_id):
    raise AssertionError("Cancellation should not be called")
async def observe(run_id):
    return {"terminal": True, "effect_ids": []}
""",
        encoding="utf-8",
    )
    result = asyncio.run(run_external_experiment(hooks))

    assert result["outcome"] == "error"
    assert result["error"] == "App was already terminal before cancellation"
    assert "cancel_requested" not in [event["kind"] for event in result["timeline"]]
