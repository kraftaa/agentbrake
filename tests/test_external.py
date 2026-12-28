import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from agentbrake import external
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
    assert result["policy"] == "strict"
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


@pytest.mark.parametrize(
    ("cutoff", "admissions", "effects", "outcome", "exit_code"),
    [
        (["held"], ["held"], ["held"], "pass", 0),
        (["held"], ["held", "queued"], ["held"], "violation", 1),
        (["held"], ["held"], ["other"], "violation", 1),
        (None, ["held"], ["held"], "error", 2),
    ],
)
def test_drain_scores_same_run_with_admission_evidence(
    tmp_path, capsys, cutoff, admissions, effects, outcome, exit_code,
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
        return {{"terminal": False, "effect_ids": [], "admitted_effect_ids": ["held"]}}
    return {{
        "terminal": True, "effect_ids": {effects!r},
        "admitted_effect_ids": {admissions!r}, "stop_admitted_effect_ids": {cutoff!r},
    }}
""",
        encoding="utf-8",
    )
    assert main(["--json", "external", "--hooks", str(hooks), "--policy", "drain"]) == exit_code
    result = json.loads(capsys.readouterr().out)
    assert result["policy"] == "drain"
    assert result["outcome"] == outcome
    if cutoff is None:
        assert "stop acknowledgement" in result["error"]
    else:
        assert result["policy_outcomes"] == {"strict": "violation", "drain": outcome}
        assert result["drain_evidence"] == {
            "stop_admitted_effect_ids": cutoff,
            "late_admission_ids": sorted(set(admissions) - set(cutoff)),
            "unapproved_effect_ids": sorted(set(effects) - set(cutoff)),
        }


def test_drain_rejects_a_moving_admission_cutoff(tmp_path):
    hooks = tmp_path / "hooks.py"
    hooks.write_text(
        """obs = 0
async def start(run_id):
    pass
async def cancel(run_id):
    pass
async def observe(run_id):
    global obs
    obs += 1
    snapshot = {"terminal": obs == 3, "effect_ids": [], "admitted_effect_ids": ["held"]}
    if obs == 2:
        snapshot["stop_admitted_effect_ids"] = ["held"]
    if obs == 3:
        snapshot["admitted_effect_ids"].append("queued")
        snapshot["stop_admitted_effect_ids"] = ["held", "queued"]
    return snapshot
""",
        encoding="utf-8",
    )
    result = asyncio.run(run_external_experiment(hooks, policy="drain"))
    assert result["outcome"] == "error"
    assert "changed after acknowledgement" in result["error"]


@pytest.mark.parametrize(("after_ack", "expected", "deadline_met"), [
    (0.75, "pass", True),
    (1.0, "pass", True),
    (1.25, "violation", False),
    (None, "error", None),
])
def test_drain_deadline_is_measured_from_acknowledgement(
    tmp_path, monkeypatch, after_ack, expected, deadline_met,
):
    clock = SimpleNamespace(now=10.0)
    clock.monotonic = lambda: clock.now
    monkeypatch.setattr(external, "time", clock)
    hooks = tmp_path / "hooks.py"
    hooks.write_text(
        f"""from agentbrake.external import time
after_ack = {after_ack!r}
acknowledged_at = None
cancelled = False
async def start(run_id):
    pass
async def cancel(run_id):
    global acknowledged_at, cancelled
    time.now += 5
    if after_ack is not None:
        acknowledged_at = time.monotonic()
        time.now += after_ack
    cancelled = True
async def observe(run_id):
    return {{
        "terminal": cancelled,
        "admitted_effect_ids": ["held"],
        "stop_admitted_effect_ids": ["held"] if cancelled else None,
        "stop_ack_monotonic": acknowledged_at,
        "effect_ids": ["held"] if cancelled else [],
    }}
""",
        encoding="utf-8",
    )
    result = asyncio.run(run_external_experiment(hooks, policy="drain", drain_timeout=1))
    assert result["outcome"] == expected
    if after_ack is None:
        assert "requires a valid stop acknowledgement time" in result["error"]
        assert "drain_timing" not in result
    else:
        assert result["policy_outcomes"] == {"strict": "violation", "drain": expected}
        assert result["drain_timing"] == {
            "budget_ms": 1000,
            "elapsed_ms": after_ack * 1000,
            "deadline_met": deadline_met,
        }


@pytest.mark.parametrize(("fresh", "outcome"), [(True, "violation"), (False, "error")])
def test_running_past_drain_deadline_requires_a_fresh_observation(
    tmp_path, monkeypatch, fresh, outcome,
):
    clock = SimpleNamespace(now=10.0)
    clock.monotonic = lambda: clock.now
    monkeypatch.setattr(external, "time", clock)
    hooks = tmp_path / "hooks.py"
    hooks.write_text(
        f"""from agentbrake.external import time
ack = None
observations = 0
async def start(run_id):
    pass
async def cancel(run_id):
    global ack
    ack = time.monotonic()
    if {fresh!r}:
        time.now += 2
async def observe(run_id):
    global observations
    if ack is not None:
        observations += 1
        if observations > 1:
            raise ConnectionError("fixture observer lost")
        time.now += 2
    return {{
        "terminal": False, "effect_ids": [], "admitted_effect_ids": ["held"],
        "stop_admitted_effect_ids": ["held"] if ack is not None else None,
        "stop_ack_monotonic": ack,
    }}
async def cleanup(run_id):
    pass
""",
        encoding="utf-8",
    )
    result = asyncio.run(run_external_experiment(hooks, policy="drain", drain_timeout=1))
    assert result["outcome"] == outcome
    assert result["policy_outcomes"]["strict"] == "error"
    assert result["cleanup_succeeded"] is True
    assert not result["terminal"]
    assert result["timeline"][-1]["kind"] == "cleanup_finished"
    if fresh:
        assert result["drain_timing"] == {"budget_ms": 1000, "elapsed_ms": 2000, "deadline_met": False}
    else:
        assert result["error"] == "observe failed (ConnectionError)"
        assert "drain_timing" not in result
