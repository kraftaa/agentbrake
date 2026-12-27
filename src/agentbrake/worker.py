from __future__ import annotations

import time

from psycopg import Rollback

from agentbrake import db


def delegated_worker(dsn: str, run_id: str, mode: str, poll_interval: float = 0.02) -> None:
    """Wait at a deterministic boundary, then attempt an external effect.

    ``cooperative`` represents a correctly wired cancellation boundary.
    ``detached`` represents delegated work that never received the cancellation.
    """
    with db.connect(dsn) as conn:
        db.record_event(conn, run_id, "worker", "worker_started", {"mode": mode})
        db.record_event(conn, run_id, "worker", "worker_waiting")

        while not db.gate_is_open(conn, run_id):
            time.sleep(poll_interval)

        db.record_event(conn, run_id, "worker", "worker_released")

        if mode == "crash":
            raise RuntimeError("intentional worker crash")
        if mode == "hang":
            while True:
                time.sleep(1)

        if mode == "cooperative" and db.stop_was_requested(conn, run_id):
            db.record_event(conn, run_id, "worker", "effect_suppressed")
        else:
            db.insert_effect(conn, run_id)

        db.record_event(conn, run_id, "worker", "worker_finished")


def transaction_worker(
    dsn: str, run_id: str, mode: str, *, stop_commit_race: bool = False,
) -> None:
    """Pause an open transaction before or after the worker's final stop check."""
    with db.connect(dsn) as control, db.connect(dsn) as writer:
        db.record_event(control, run_id, "worker", "worker_started", {"mode": mode})
        rolled_back = False
        with writer.transaction() as transaction:
            db.stage_effect(writer, run_id)
            db.record_event(control, run_id, "worker", "insert_staged")
            if stop_commit_race:
                if db.stop_was_requested(control, run_id):
                    raise RuntimeError("Stop was already visible at the final check")
                db.record_event(control, run_id, "worker", "final_stop_check_clear")
            while not db.gate_is_open(control, run_id):
                time.sleep(0.02)
            db.record_event(control, run_id, "worker", "worker_released")
            if (
                mode == "cooperative"
                and not stop_commit_race
                and db.stop_was_requested(control, run_id)
            ):
                rolled_back = True
                raise Rollback(transaction)
        db.record_event(
            control, run_id, "worker",
            "effect_rolled_back" if rolled_back else "effect_committed",
        )
        db.record_event(control, run_id, "worker", "worker_finished")


def schedule_retry(dsn: str, run_id: str) -> None:
    """Simulate a failed first attempt and durably queue its retry."""
    with db.connect(dsn) as conn, conn.transaction():
        db.record_event(conn, run_id, "worker", "first_attempt_failed")
        conn.execute(
            "INSERT INTO ab_retries (run_id, status) VALUES (%s, 'pending')", (run_id,),
        )
        db.record_event(conn, run_id, "worker", "retry_scheduled")


def resume_retry(dsn: str, run_id: str, mode: str) -> None:
    """Read the persisted retry and decide whether to execute it in a fresh process."""
    with db.connect(dsn) as conn:
        db.record_event(conn, run_id, "worker", "retry_worker_started")
        with conn.transaction():
            retry = conn.execute(
                "SELECT status FROM ab_retries WHERE run_id = %s FOR UPDATE", (run_id,),
            ).fetchone()
            if retry is None or retry["status"] != "pending":
                raise RuntimeError("Expected a persisted pending retry")
            if mode == "cooperative" and db.stop_was_requested(conn, run_id):
                status = "cancelled"
            else:
                db.stage_effect(conn, run_id)
                status = "completed"
            conn.execute(
                "UPDATE ab_retries SET status = %s WHERE run_id = %s", (status, run_id),
            )
        db.record_event(conn, run_id, "worker", f"retry_{status}")
        db.record_event(conn, run_id, "worker", "worker_finished")
