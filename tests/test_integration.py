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
