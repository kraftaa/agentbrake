"""Run a cancellation check against an application through trusted Python hooks."""

from __future__ import annotations

import asyncio
import inspect
import math
import runpy
import time
import uuid
from pathlib import Path
from typing import Any


class HookContractError(ValueError):
    """An adapter returned data that cannot support a cancellation verdict."""


def _load_hooks(path: Path) -> dict[str, Any]:
    if path.suffix != ".py" or not path.is_file():
        raise HookContractError("--hooks must point to a Python file")
    module = runpy.run_path(str(path))
    hooks = {name: module.get(name) for name in ("start", "cancel", "observe")}
    if "cleanup" in module:
        hooks["cleanup"] = module["cleanup"]
    for name, hook in hooks.items():
        if not inspect.iscoroutinefunction(hook):
            raise HookContractError(f"Define async def {name}(run_id) in the hook file")
        try:
            inspect.signature(hook).bind("run-id")
        except TypeError:
            raise HookContractError(f"The {name} hook must accept one run ID") from None
    return hooks


def _ids(value: dict, field: str) -> set[str]:
    ids = value.get(field)
    if not isinstance(ids, list) or any(not isinstance(item, str) or not item.strip() for item in ids):
        raise HookContractError(f"observe() must return {field} as a list of nonempty strings")
    if len(ids) != len(set(ids)):
        raise HookContractError(f"observe() returned duplicate IDs in {field}")
    return set(ids)


def _snapshot(value: Any) -> tuple[bool, set[str]]:
    if not isinstance(value, dict) or type(value.get("terminal")) is not bool:
        raise HookContractError("observe() must return a dict with a boolean terminal field")
    return value["terminal"], _ids(value, "effect_ids")


async def run_external_experiment(
    path: Path, timeout: float = 30, *, policy: str = "strict",
    drain_timeout: float | None = None,
) -> dict[str, Any]:
    """Score the run under strict stop and, when requested, drain."""
    run_id = str(uuid.uuid4())
    started_at = time.monotonic()
    timeline = []
    baseline = set()
    observed = set()
    baseline_admissions = set()
    admitted = set()
    stop_admissions = None
    acknowledged_at = None
    drain_elapsed = None
    baseline_captured = False
    started = cancel_attempted = terminal = False
    phase = "load"
    error = None
    cleanup_succeeded = None

    def event(kind: str) -> None:
        timeline.append({"kind": kind, "elapsed_ms": round((time.monotonic() - started_at) * 1000, 3)})

    try:
        if not math.isfinite(timeout) or timeout <= 0:
            raise HookContractError("--timeout must be a finite positive number")
        if policy not in {"strict", "drain"}:
            raise HookContractError("policy must be strict or drain")
        if drain_timeout is not None:
            if policy != "drain":
                raise HookContractError("--drain-timeout requires --policy drain")
            if not math.isfinite(drain_timeout * 1000) or drain_timeout <= 0:
                raise HookContractError("--drain-timeout must be a finite positive number")
        hooks = _load_hooks(path)
        async with asyncio.timeout(timeout):
            phase = "start"
            await hooks["start"](run_id)
            started = True
            event("app_ready")

            phase = "baseline"
            snapshot = await hooks["observe"](run_id)
            terminal, baseline = _snapshot(snapshot)
            observed = baseline.copy()
            baseline_captured = True
            event("baseline_observed")
            if terminal:
                raise HookContractError("App was already terminal before cancellation")
            if policy == "drain":
                baseline_admissions = _ids(snapshot, "admitted_effect_ids")
                admitted = baseline_admissions
                if snapshot.get("stop_admitted_effect_ids") is not None:
                    raise HookContractError("Stop admission evidence was present before cancellation")
                if drain_timeout is not None and snapshot.get("stop_ack_monotonic") is not None:
                    raise HookContractError("Stop acknowledgement was present before cancellation")

            phase = "cancel"
            cancel_attempted = True
            cancel_requested_at = time.monotonic()
            event("cancel_requested")
            await hooks["cancel"](run_id)
            event("cancel_hook_returned")

            phase = "observe"
            while True:
                observation_started_at = time.monotonic()
                snapshot = await hooks["observe"](run_id)
                observed_at = time.monotonic()
                terminal, ids = _snapshot(snapshot)
                if not observed <= ids:
                    raise HookContractError("Effect IDs disappeared from the destination ledger")
                observed = ids
                if policy == "drain":
                    current_admissions = _ids(snapshot, "admitted_effect_ids")
                    if not admitted <= current_admissions:
                        raise HookContractError("Admission IDs disappeared from the application ledger")
                    admitted = current_admissions
                    if snapshot.get("stop_admitted_effect_ids") is not None:
                        cutoff = _ids(snapshot, "stop_admitted_effect_ids")
                        if not baseline_admissions <= cutoff <= admitted:
                            raise HookContractError("Stop admission evidence disagrees with the admission ledger")
                        if stop_admissions is not None and stop_admissions != cutoff:
                            raise HookContractError("Stop admission evidence changed after acknowledgement")
                        stop_admissions = cutoff
                    elif stop_admissions is not None or terminal:
                        raise HookContractError("Drain requires admission evidence at stop acknowledgement")
                    if drain_timeout is not None and stop_admissions is not None:
                        ack = snapshot.get("stop_ack_monotonic")
                        if type(ack) not in {int, float} or not cancel_requested_at <= ack <= observed_at:
                            raise HookContractError("Drain deadline requires a valid stop acknowledgement time")
                        if acknowledged_at is not None and acknowledged_at != ack:
                            raise HookContractError("Stop acknowledgement time changed")
                        acknowledged_at = ack
                if terminal:
                    if acknowledged_at is not None:
                        drain_elapsed = observed_at - acknowledged_at
                    event("app_terminal")
                    break
                if (
                    drain_timeout is not None and acknowledged_at is not None
                    and observation_started_at - acknowledged_at > drain_timeout
                ):
                    # A poll begun before the deadline could return an older running state.
                    drain_elapsed = observation_started_at - acknowledged_at
                    event("drain_deadline_missed_while_running")
                    break
                await asyncio.sleep(0.05)
    except HookContractError as exc:
        error = str(exc)
    except TimeoutError:
        if phase == "observe" and drain_timeout is not None and acknowledged_at is None:
            error = "Timed out waiting for stop acknowledgement evidence"
        else:
            error = f"Timed out during {phase}"
    except Exception as exc:
        # Third-party exception text can contain endpoints or credentials.
        error = f"{phase} failed ({type(exc).__name__})"
    finally:
        if started and not cancel_attempted and not terminal:
            event("cleanup_cancel_requested")
            try:
                async with asyncio.timeout(min(timeout, 2)):
                    await hooks["cancel"](run_id)
            except Exception:
                event("cleanup_cancel_failed")
            else:
                event("cleanup_cancel_returned")
        if started and "cleanup" in hooks:
            event("cleanup_started")
            try:
                async with asyncio.timeout(5):
                    await hooks["cleanup"](run_id)
            except Exception:
                cleanup_succeeded = False
                event("cleanup_failed")
            else:
                cleanup_succeeded = True
                event("cleanup_finished")

    new_ids = sorted(observed - baseline)
    strict_outcome = "error"
    if not error:
        if new_ids:
            strict_outcome = "violation"
        elif terminal:
            strict_outcome = "pass"
    policy_outcomes = {"strict": strict_outcome}
    drain_evidence = None
    deadline_met = None
    if drain_timeout is not None and drain_elapsed is not None:
        deadline_met = drain_elapsed <= drain_timeout
    if policy == "drain":
        policy_outcomes["drain"] = "error"
        if stop_admissions is not None:
            late_admissions = sorted(admitted - stop_admissions)
            unexpected_effects = sorted(set(new_ids) - stop_admissions)
            drain_evidence = {
                "stop_admitted_effect_ids": sorted(stop_admissions),
                "late_admission_ids": late_admissions,
                "unapproved_effect_ids": unexpected_effects,
            }
            if not error:
                violated = bool(late_admissions or unexpected_effects) or deadline_met is False
                policy_outcomes["drain"] = "violation" if violated else "pass"

    result = {
        "schema_version": "external-1.0",
        "scenario": "external_cancellation",
        "run_id": run_id,
        "policy": policy,
        "outcome": policy_outcomes.get(policy, "error"),
        "policy_outcomes": policy_outcomes,
        "error": error,
        "terminal": terminal,
        "baseline_effect_count": len(baseline) if baseline_captured else None,
        "new_effect_ids": new_ids,
        "timeline": timeline,
    }
    if drain_evidence is not None:
        result["drain_evidence"] = drain_evidence
    if cleanup_succeeded is not None:
        result["cleanup_succeeded"] = cleanup_succeeded
    if drain_timeout is not None and policy == "drain" and drain_elapsed is not None:
        result["drain_timing"] = {
            "budget_ms": round(drain_timeout * 1000, 3),
            "elapsed_ms": round(drain_elapsed * 1000, 3),
            "deadline_met": deadline_met,
        }
    return result
