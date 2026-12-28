"""Serialize an effect commit and the stop marker on the same run row."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from datetime import datetime

import psycopg
from psycopg import Rollback
from psycopg.rows import dict_row

from agentbrake import db

LOCK_RUN = """
SELECT stop_requested_at FROM ab_runs WHERE run_id = %s FOR NO KEY UPDATE
"""


def guarded_worker(dsn: str, run_id: str, order: str) -> None:
    with db.connect(dsn) as control, db.connect(dsn) as writer:
        db.record_event(
            control, run_id, "worker", "guard_worker_ready",
            {"backend_pid": writer.info.backend_pid},
        )
        if order == "stop-first":
            while not db.gate_is_open(control, run_id):
                time.sleep(0.02)

        committed = False
        with writer.transaction() as transaction:
            db.stage_effect(writer, run_id)
            run = writer.execute(LOCK_RUN, (run_id,)).fetchone()
            if run is None:
                raise RuntimeError("Could not lock the guarded run")
            if run["stop_requested_at"] is not None:
                db.record_event(control, run_id, "worker", "guard_stop_seen")
                raise Rollback(transaction)
            db.record_event(control, run_id, "worker", "guard_worker_locked")
            if order == "worker-first":
                while not db.gate_is_open(control, run_id):
                    time.sleep(0.02)
            committed = True

        if committed:
            db.record_event(control, run_id, "worker", "effect_committed")
        else:
            db.record_event(control, run_id, "worker", "effect_suppressed")
        db.record_event(control, run_id, "worker", "worker_finished")


@dataclass(frozen=True)
class GuardedStop:
    committed_at: datetime
    lock_wait_ms: float


async def _wait_for_block(
    observer: psycopg.AsyncConnection, waiting_pid: int, holding_pid: int,
    lock_task: asyncio.Task | None = None,
) -> None:
    while True:
        row = await (await observer.execute(
            "SELECT %s = ANY(pg_blocking_pids(%s)) AS blocked",
            (holding_pid, waiting_pid),
        )).fetchone()
        if row["blocked"]:
            return
        if lock_task is not None and lock_task.done():
            await lock_task
            raise RuntimeError("Stop acquired the guard before contention could be observed")
        await asyncio.sleep(0.01)


async def request_guarded_stop(dsn: str, run_id: str, order: str) -> GuardedStop:
    events = db.fetch_run(dsn, run_id)["events"]
    worker_pid = next(
        event["details"]["backend_pid"] for event in events if event["kind"] == "guard_worker_ready"
    )
    async with (
        await psycopg.AsyncConnection.connect(dsn, autocommit=True, row_factory=dict_row) as stop,
        await psycopg.AsyncConnection.connect(dsn, autocommit=True, row_factory=dict_row) as observer,
    ):
        requested = await (await stop.execute("SELECT clock_timestamp() AS requested_at")).fetchone()
        with db.connect(dsn) as trace:
            db.record_event(trace, run_id, "controller", "stop_requested")
            async with stop.transaction():
                async def acquire() -> float:
                    start = time.monotonic()
                    row = await (await stop.execute(LOCK_RUN, (run_id,))).fetchone()
                    if row is None:
                        raise RuntimeError("Could not lock the guarded run")
                    return (time.monotonic() - start) * 1000

                stop_pid = stop.info.backend_pid
                if order == "worker-first":
                    lock_task = asyncio.create_task(acquire())
                    try:
                        await _wait_for_block(observer, stop_pid, worker_pid, lock_task)
                        db.record_event(trace, run_id, "observer", "guard_stop_blocked")
                        db.open_gate(dsn, run_id)
                        wait_ms = await lock_task
                    finally:
                        if not lock_task.done():
                            lock_task.cancel()
                            await asyncio.gather(lock_task, return_exceptions=True)
                else:
                    wait_ms = await acquire()
                    db.record_event(trace, run_id, "controller", "guard_stop_locked")
                    db.open_gate(dsn, run_id)
                    await _wait_for_block(observer, worker_pid, stop_pid)
                    db.record_event(trace, run_id, "observer", "guard_worker_blocked")

                marker = await (await stop.execute(
                    db.SET_STOP, (requested["requested_at"], run_id),
                )).fetchone()
                if marker is None:
                    raise RuntimeError("Guarded stop could not record its stop marker")
            row = await (await stop.execute(db.COMMIT_TIMESTAMP, (marker["stop_xid"],))).fetchone()
            if row["committed_at"] is None:
                raise RuntimeError("Could not observe the guarded stop commit")
            db.record_event(trace, run_id, "controller", "guard_stop_committed")
            return GuardedStop(row["committed_at"], wait_ms)
