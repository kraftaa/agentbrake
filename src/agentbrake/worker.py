from __future__ import annotations

import time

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
