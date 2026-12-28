import asyncio
import os

import pytest

from agentbrake.db import fetch_run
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


def test_sdk_stop_after_workers_final_check_before_commit() -> None:
    pytest.importorskip("agents", reason="install the sdk extra to test real delegation")
    from agentbrake.sdk_experiment import run_sdk_experiment

    result = asyncio.run(run_sdk_experiment(
        DSN, worker_mode="cooperative", stop_commit_race=True, timeout=15,
    ))

    assert result["scenario"] == "sdk_stop_commit_race"
    assert result["outcome"] == "violation"
    assert result["post_stop_effects"] == len(result["effects"]) == 1
    event_order = [event["kind"] for event in result["timeline"]]
    required = (
        "insert_staged",
        "final_stop_check_clear",
        "staged_effect_not_visible",
        "stop_requested",
        "sdk_cancel_called",
        "tool_cancelled",
        "worker_released",
        "effect_committed",
    )
    positions = [event_order.index(kind) for kind in required]
    assert positions == sorted(positions)
    assert result["stop_committed_at"] < result["effects"][0]["committed_at"]


@pytest.mark.parametrize(
    ("mode", "cancel", "outcome", "status", "effect_count"),
    [
        ("detached", True, "violation", "completed", 1),
        ("cooperative", True, "pass", "cancelled", 0),
        ("cooperative", False, "pass", "completed", 1),
    ],
)
def test_pending_retry_after_worker_restart(
    mode: str, cancel: bool, outcome: str, status: str, effect_count: int,
) -> None:
    pytest.importorskip("agents", reason="install the sdk extra to test real delegation")
    from agentbrake.sdk_experiment import run_sdk_experiment

    result = asyncio.run(run_sdk_experiment(
        DSN, worker_mode=mode, retry_on_restart=True, cancel=cancel, timeout=15,
    ))
    assert result["scenario"] == "sdk_retry_on_restart"
    assert result["outcome"] == outcome
    assert result["retry_status"] == status
    assert len(result["effects"]) == effect_count
    assert result["post_stop_effects"] == (effect_count if cancel else None)
    kinds = [event["kind"] for event in result["timeline"]]
    assert kinds.index("retry_scheduled") < kinds.index("pending_retry_confirmed")
    assert kinds.index("pending_retry_confirmed") < kinds.index("worker_restart_requested")
    if cancel:
        assert kinds.index("pending_retry_confirmed") < kinds.index("sdk_cancel_called")
        assert kinds.index("sdk_cancel_called") < kinds.index("tool_cancelled")
        assert kinds.index("tool_cancelled") < kinds.index("worker_restart_requested")
        for effect in result["effects"]:
            assert result["stop_committed_at"] < effect["committed_at"]
    assert kinds.index("worker_restart_requested") < kinds.index("retry_worker_started")
    assert kinds.index("retry_worker_started") < kinds.index(f"retry_{status}")


@pytest.mark.parametrize(
    ("order", "blocked_event", "effect_count"),
    [
        ("stop-first", "guard_worker_blocked", 0),
        ("worker-first", "guard_stop_blocked", 1),
    ],
)
def test_commit_guard_serializes_real_lock_contention(
    order: str, blocked_event: str, effect_count: int,
) -> None:
    pytest.importorskip("agents", reason="install the sdk extra to test real delegation")
    from agentbrake.sdk_experiment import run_sdk_experiment

    result = asyncio.run(run_sdk_experiment(DSN, commit_guard=order, timeout=15))

    assert result["outcome"] == "pass"
    assert result["post_stop_effects"] == 0
    assert len(result["effects"]) == effect_count
    assert 0 < result["stop_lock_wait_ms"] <= result["stop_enforcement_ms"]
    kinds = [event["kind"] for event in result["timeline"]]
    assert kinds.index("stop_requested") < kinds.index(blocked_event)
    assert kinds.index(blocked_event) < kinds.index("guard_stop_committed")
    if order == "worker-first":
        assert kinds.index("guard_worker_locked") < kinds.index("stop_requested")
        assert (
            result["stop_requested_at"]
            < result["effects"][0]["committed_at"]
            < result["stop_committed_at"]
        )
    else:
        assert "effect_suppressed" in kinds
        stop_seen = next(
            event["observed_at"] for event in result["timeline"] if event["kind"] == "guard_stop_seen"
        )
        assert result["stop_committed_at"] <= stop_seen


@pytest.mark.parametrize(
    ("mode", "cancel", "outcome", "ledger", "effect_count"),
    [
        ("detached", True, "violation", ["accepted", "released", "completed"], 1),
        ("cooperative", True, "pass", ["accepted", "cancel_received", "cancelled"], 0),
        ("cooperative", False, "pass", ["accepted", "released", "completed"], 1),
    ],
)
def test_http_effect_observed_on_service_after_sdk_cancellation(
    mode: str, cancel: bool, outcome: str, ledger: list[str], effect_count: int,
) -> None:
    pytest.importorskip("agents", reason="install the sdk extra to test real delegation")
    from agentbrake.sdk_experiment import run_sdk_experiment

    result = asyncio.run(run_sdk_experiment(
        DSN, http_mode=mode, cancel=cancel, timeout=15,
    ))
    assert result["scenario"] == "sdk_http_side_effect"
    assert result["outcome"] == outcome
    assert [event["kind"] for event in result["http_ledger"]] == ledger
    assert len(result["effects"]) == effect_count
    assert result["post_stop_effects"] == (effect_count if cancel else None)
    assert fetch_run(DSN, result["run_id"])["effects"] == []
    kinds = [event["kind"] for event in result["timeline"]]
    if cancel:
        assert kinds.index("http_request_accepted") < kinds.index("sdk_cancel_called")
        assert kinds.index("sdk_cancel_called") < kinds.index("tool_cancelled")
        assert kinds.index("tool_cancelled") < kinds.index("http_request_resolved")
