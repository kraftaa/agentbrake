"""Runnable example of the hook contract using a small in-memory demo app."""

import asyncio
import os


_jobs = {}


async def _run_job(run_id, ready, finish, effects):
    ready.set()
    await finish.wait()
    effects.append(f"{run_id}:demo-effect")


async def start(run_id):
    ready = asyncio.Event()
    finish = asyncio.Event()
    effects = []
    task = asyncio.create_task(_run_job(run_id, ready, finish, effects))
    _jobs[run_id] = (task, finish, effects)
    await ready.wait()


async def cancel(run_id):
    task, finish, _ = _jobs[run_id]
    if os.environ.get("AGENTBRAKE_EXAMPLE_LATE_EFFECT") == "1":
        finish.set()
    else:
        task.cancel()


async def observe(run_id):
    task, _, effects = _jobs[run_id]
    return {"terminal": task.done(), "effect_ids": list(effects)}
