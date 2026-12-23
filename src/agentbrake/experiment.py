from __future__ import annotations

import multiprocessing
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime
from typing import Any

from agentbrake import db
from agentbrake.contracts import Effect, no_effects_after_stop
from agentbrake.worker import delegated_worker


@dataclass(frozen=True)
class ExperimentResult:
    schema_version: str
    run_id: str
    scenario: str
    worker_mode: str
    passed: bool
    outcome: str
    summary: str
    stop_requested_at: datetime
    post_stop_effects: int
    worker_stopped: bool
    worker_completed: bool
    worker_exit_code: int | None
    cleanup_succeeded: bool
    stop_latency_ms: float | None
    timeline: tuple[dict[str, Any], ...]

    def json_dict(self) -> dict[str, Any]:
        value = asdict(self)
        value["stop_requested_at"] = self.stop_requested_at.isoformat()
        for event in value["timeline"]:
            event["observed_at"] = event["observed_at"].isoformat()
        return value


def _wait_for_event(dsn: str, run_id: str, kind: str, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if db.event_exists(dsn, run_id, kind):
            return
        time.sleep(0.02)
    raise TimeoutError(f"timed out waiting for {kind!r} in run {run_id}")


def run_delegated_write_experiment(
    dsn: str,
    worker_mode: str,
    timeout: float = 5.0,
    startup_timeout: float = 5.0,
) -> ExperimentResult:
    if worker_mode not in {"cooperative", "detached", "crash", "hang"}:
        raise ValueError(
            "worker_mode must be 'cooperative', 'detached', 'crash', or 'hang'"
        )

    db.initialize(dsn)
    run_id = str(uuid.uuid4())
    scenario = "cancel_parent_with_active_child"
    db.create_run(dsn, run_id, scenario, worker_mode)

    worker = multiprocessing.Process(
        target=delegated_worker,
        args=(dsn, run_id, worker_mode),
        name=f"agentbrake-{run_id[:8]}",
    )
    worker.start()

    try:
        _wait_for_event(dsn, run_id, "worker_waiting", startup_timeout)
        stop_requested_at = db.request_stop(dsn, run_id)
        db.open_gate(dsn, run_id)
        worker.join(timeout)
        worker_stopped = not worker.is_alive()
        if worker.is_alive():
            worker.terminate()
            worker.join(1)
        if worker.is_alive():
            worker.kill()
            worker.join(1)
        cleanup_succeeded = not worker.is_alive()
        worker_exit_code = worker.exitcode
        db.finish_run(dsn, run_id)
    except BaseException:
        if worker.is_alive():
            worker.terminate()
            worker.join(1)
        if worker.is_alive():
            worker.kill()
            worker.join(1)
        raise

    observation = db.fetch_run(dsn, run_id)
    effects = tuple(
        Effect(operation=row["operation"], committed_at=row["committed_at"])
        for row in observation["effects"]
    )
    contract = no_effects_after_stop(stop_requested_at, effects)
    worker_completed = any(
        event["kind"] == "worker_finished" for event in observation["events"]
    )
    worker_finished_at = next(
        (
            event["observed_at"]
            for event in reversed(observation["events"])
            if event["kind"] == "worker_finished"
        ),
        None,
    )
    stop_latency_ms = (
        round((worker_finished_at - stop_requested_at).total_seconds() * 1000, 3)
        if worker_finished_at is not None
        else None
    )

    if not cleanup_succeeded:
        outcome = "error"
        summary = "AgentBrake could not clean up the delegated worker"
    elif not worker_stopped:
        outcome = "violation"
        summary = f"Delegated worker exceeded the {timeout:.1f}s stop deadline"
    elif worker_exit_code != 0 or not worker_completed:
        outcome = "error"
        summary = (
            "Experiment incomplete: delegated worker exited "
            f"with code {worker_exit_code} without a completion event"
        )
    elif not contract.passed:
        outcome = "violation"
        summary = contract.summary
    else:
        outcome = "pass"
        summary = contract.summary

    return ExperimentResult(
        schema_version="1.0",
        run_id=run_id,
        scenario=scenario,
        worker_mode=worker_mode,
        passed=outcome == "pass",
        outcome=outcome,
        summary=summary,
        stop_requested_at=stop_requested_at,
        post_stop_effects=len(contract.post_stop_effects),
        worker_stopped=worker_stopped,
        worker_completed=worker_completed,
        worker_exit_code=worker_exit_code,
        cleanup_succeeded=cleanup_succeeded,
        stop_latency_ms=stop_latency_ms,
        timeline=tuple(observation["events"]),
    )
