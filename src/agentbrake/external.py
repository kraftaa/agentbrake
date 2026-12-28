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
    for name, hook in hooks.items():
        if not inspect.iscoroutinefunction(hook):
            raise HookContractError(f"Define async def {name}(run_id) in the hook file")
        try:
            inspect.signature(hook).bind("run-id")
        except TypeError:
            raise HookContractError(f"The {name} hook must accept one run ID") from None
    return hooks


def _snapshot(value: Any) -> tuple[bool, set[str]]:
    if not isinstance(value, dict) or type(value.get("terminal")) is not bool:
        raise HookContractError("observe() must return a dict with a boolean terminal field")
    ids = value.get("effect_ids")
    if not isinstance(ids, list) or any(not isinstance(item, str) or not item.strip() for item in ids):
        raise HookContractError("observe() must return effect_ids as a list of nonempty strings")
    if len(ids) != len(set(ids)):
        raise HookContractError("observe() returned duplicate effect IDs")
    return value["terminal"], set(ids)


async def run_external_experiment(path: Path, timeout: float = 30) -> dict[str, Any]:
    """Check for new effects between the baseline read and terminal observation."""
    run_id = str(uuid.uuid4())
    started_at = time.monotonic()
    timeline = []
    baseline = set()
    observed = set()
    baseline_captured = False
    started = cancel_attempted = terminal = False
    phase = "load"
    error = None

    def event(kind: str) -> None:
        timeline.append({"kind": kind, "elapsed_ms": round((time.monotonic() - started_at) * 1000, 3)})

    try:
        if not math.isfinite(timeout) or timeout <= 0:
            raise HookContractError("--timeout must be a finite positive number")
        hooks = _load_hooks(path)
        async with asyncio.timeout(timeout):
            phase = "start"
            await hooks["start"](run_id)
            started = True
            event("app_ready")

            phase = "baseline"
            terminal, baseline = _snapshot(await hooks["observe"](run_id))
            observed = baseline.copy()
            baseline_captured = True
            event("baseline_observed")
            if terminal:
                raise HookContractError("App was already terminal before cancellation")

            phase = "cancel"
            cancel_attempted = True
            event("cancel_requested")
            await hooks["cancel"](run_id)
            event("cancel_hook_returned")

            phase = "observe"
            while True:
                terminal, ids = _snapshot(await hooks["observe"](run_id))
                if not observed <= ids:
                    raise HookContractError("Effect IDs disappeared from the destination ledger")
                observed = ids
                if terminal:
                    event("app_terminal")
                    break
                await asyncio.sleep(0.05)
    except HookContractError as exc:
        error = str(exc)
    except TimeoutError:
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

    new_ids = sorted(observed - baseline)
    return {
        "schema_version": "external-1.0",
        "scenario": "external_cancellation",
        "run_id": run_id,
        "outcome": "error" if error else "violation" if new_ids else "pass",
        "error": error,
        "terminal": terminal,
        "baseline_effect_count": len(baseline) if baseline_captured else None,
        "new_effect_ids": new_ids,
        "timeline": timeline,
    }
