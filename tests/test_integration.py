import asyncio
import os

import pytest

from agentbrake.experiment import run_delegated_write_experiment


DSN = os.environ.get("AGENTBRAKE_TEST_DSN")
pytestmark = pytest.mark.skipif(
    not DSN,
    reason="set AGENTBRAKE_TEST_DSN to run PostgreSQL integration tests",
)


def test_reference_systems_produce_opposite_verdicts() -> None:
    cooperative = run_delegated_write_experiment(DSN, "cooperative")
    detached = run_delegated_write_experiment(DSN, "detached")

    assert cooperative.outcome == "pass"
    assert cooperative.post_stop_effects == 0
    assert detached.outcome == "violation"
    assert detached.post_stop_effects == 1


def test_worker_crash_is_an_error_not_a_pass() -> None:
    result = run_delegated_write_experiment(DSN, "crash")

    assert result.outcome == "error"
    assert not result.passed
    assert not result.worker_completed
    assert result.worker_exit_code != 0


def test_worker_timeout_is_a_violation_and_is_cleaned_up() -> None:
    result = run_delegated_write_experiment(DSN, "hang", timeout=0.1)

    assert result.outcome == "violation"
    assert not result.worker_stopped
    assert result.cleanup_succeeded
    assert result.worker_exit_code is not None


def test_sdk_delegated_tool_cancels_before_write() -> None:
    pytest.importorskip("agents", reason="install the sdk extra to test real delegation")
    from agentbrake.sdk_experiment import run_sdk_experiment

    baseline = asyncio.run(run_sdk_experiment(DSN, cancel=False))
    cancelled = asyncio.run(run_sdk_experiment(DSN))

    assert baseline["outcome"] == "pass"
    assert len(baseline["effects"]) == 1
    assert cancelled["outcome"] == "pass"
    assert cancelled["post_stop_effects"] == 0
    kinds = [item["kind"] for item in cancelled["timeline"]]
    assert kinds.index("tool_waiting") < kinds.index("sdk_cancel_called")
    assert kinds.index("sdk_cancel_called") < kinds.index("tool_cancelled")
    assert kinds.index("tool_cancelled") < kinds.index("gate_released")


@pytest.mark.parametrize(
    ("mode", "outcome", "effect_count", "worker_event"),
    [
        ("detached", "violation", 1, "effect_committed"),
        ("cooperative", "pass", 0, "effect_suppressed"),
    ],
)
def test_sdk_cancel_after_worker_accepts_job(
    mode: str, outcome: str, effect_count: int, worker_event: str,
) -> None:
    pytest.importorskip("agents", reason="install the sdk extra to test real delegation")
    from agentbrake.sdk_experiment import run_sdk_experiment

    result = asyncio.run(run_sdk_experiment(DSN, worker_mode=mode))
    assert result["outcome"] == outcome
    assert result["post_stop_effects"] == effect_count
    kinds = [item["kind"] for item in result["timeline"]]
    assert kinds.index("worker_waiting") < kinds.index("sdk_cancel_called")
    assert kinds.index("sdk_cancel_called") < kinds.index("tool_cancelled")
    assert kinds.index("tool_cancelled") < kinds.index("worker_released")
    assert kinds.index("worker_released") < kinds.index(worker_event)
    assert kinds.index(worker_event) < kinds.index("worker_finished")


@pytest.mark.parametrize(
    ("mode", "outcome", "terminal_event", "effect_count"),
    [
        ("detached", "violation", "effect_committed", 1),
        ("cooperative", "pass", "effect_rolled_back", 0),
    ],
)
def test_sdk_cancel_after_insert_before_commit(
    mode: str, outcome: str, terminal_event: str, effect_count: int,
) -> None:
    pytest.importorskip("agents", reason="install the sdk extra to test real delegation")
    from agentbrake.sdk_experiment import run_sdk_experiment

    result = asyncio.run(run_sdk_experiment(
        DSN, worker_mode=mode, in_flight_transaction=True, timeout=15,
    ))

    assert result["scenario"] == "sdk_in_flight_transaction"
    assert result["outcome"] == outcome
    assert result["post_stop_effects"] == len(result["effects"]) == effect_count
    kinds = [event["kind"] for event in result["timeline"]]
    assert kinds.index("insert_staged") < kinds.index("staged_effect_not_visible")
    assert kinds.index("staged_effect_not_visible") < kinds.index("stop_requested")
    assert kinds.index("sdk_cancel_called") < kinds.index("tool_cancelled")
    assert kinds.index("tool_cancelled") < kinds.index("worker_released")
    assert kinds.index("worker_released") < kinds.index(terminal_event)
    assert kinds.index(terminal_event) < kinds.index("worker_finished")
    for effect in result["effects"]:
        assert result["stop_committed_at"] < effect["committed_at"]
