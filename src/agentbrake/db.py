from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import psycopg
from psycopg.rows import dict_row

SCHEMA = """
CREATE TABLE IF NOT EXISTS ab_runs (
    run_id text PRIMARY KEY,
    scenario text NOT NULL,
    worker_mode text NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    stop_requested_at timestamptz,
    stop_xid text,
    finished_at timestamptz
);

CREATE TABLE IF NOT EXISTS ab_gates (
    run_id text NOT NULL REFERENCES ab_runs(run_id) ON DELETE CASCADE,
    gate_name text NOT NULL,
    is_open boolean NOT NULL DEFAULT false,
    PRIMARY KEY (run_id, gate_name)
);

CREATE TABLE IF NOT EXISTS ab_events (
    sequence_id bigserial PRIMARY KEY,
    run_id text NOT NULL REFERENCES ab_runs(run_id) ON DELETE CASCADE,
    actor text NOT NULL,
    kind text NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    details jsonb NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS ab_effects (
    effect_id bigserial PRIMARY KEY,
    run_id text NOT NULL REFERENCES ab_runs(run_id) ON DELETE CASCADE,
    operation text NOT NULL,
    payload jsonb NOT NULL DEFAULT '{}'::jsonb
);

ALTER TABLE ab_runs ADD COLUMN IF NOT EXISTS stop_xid text;

CREATE TABLE IF NOT EXISTS ab_retries (
    run_id text PRIMARY KEY REFERENCES ab_runs(run_id) ON DELETE CASCADE,
    status text NOT NULL CHECK (status IN ('pending', 'completed', 'cancelled'))
);
"""


def connect(dsn: str) -> psycopg.Connection[Any]:
    return psycopg.connect(dsn, autocommit=True, row_factory=dict_row)


def initialize(dsn: str) -> None:
    with connect(dsn) as conn:
        setting = conn.execute("SHOW track_commit_timestamp").fetchone()
        if setting["track_commit_timestamp"] != "on":
            raise RuntimeError(
                "PostgreSQL track_commit_timestamp must be enabled; "
                "use the supplied Compose service or set it in postgresql.conf"
            )
        conn.execute(SCHEMA)


def create_run(dsn: str, run_id: str, scenario: str, worker_mode: str) -> None:
    with connect(dsn) as conn:
        conn.execute(
            "INSERT INTO ab_runs (run_id, scenario, worker_mode) VALUES (%s, %s, %s)",
            (run_id, scenario, worker_mode),
        )
        conn.execute(
            "INSERT INTO ab_gates (run_id, gate_name) VALUES (%s, 'effect')",
            (run_id,),
        )
        record_event(conn, run_id, "controller", "run_started")


def record_event(
    conn: psycopg.Connection[Any],
    run_id: str,
    actor: str,
    kind: str,
    details: dict[str, Any] | None = None,
) -> None:
    conn.execute(
        "INSERT INTO ab_events (run_id, actor, kind, details) VALUES (%s, %s, %s, %s)",
        (run_id, actor, kind, json.dumps(details or {})),
    )


def request_stop(dsn: str, run_id: str) -> datetime:
    with connect(dsn) as conn:
        with conn.transaction():
            row = conn.execute(
                """
                UPDATE ab_runs
                SET stop_requested_at = clock_timestamp(),
                    stop_xid = pg_current_xact_id()::text
                WHERE run_id = %s AND stop_requested_at IS NULL
                RETURNING stop_xid
                """,
                (run_id,),
            ).fetchone()
            if row is None:
                raise RuntimeError(f"run {run_id} was already stopped or does not exist")
            record_event(conn, run_id, "controller", "stop_requested")

        committed = conn.execute(
            "SELECT pg_xact_commit_timestamp(%s::xid) AS committed_at",
            (row["stop_xid"],),
        ).fetchone()
        if committed["committed_at"] is None:
            raise RuntimeError("could not observe the stop transaction commit timestamp")
        return committed["committed_at"]


def open_gate(dsn: str, run_id: str) -> None:
    with connect(dsn) as conn:
        conn.execute(
            "UPDATE ab_gates SET is_open = true WHERE run_id = %s AND gate_name = 'effect'",
            (run_id,),
        )
        record_event(conn, run_id, "controller", "gate_opened")


def finish_run(dsn: str, run_id: str) -> None:
    with connect(dsn) as conn:
        conn.execute(
            "UPDATE ab_runs SET finished_at = clock_timestamp() WHERE run_id = %s",
            (run_id,),
        )
        record_event(conn, run_id, "controller", "run_finished")


def event_exists(dsn: str, run_id: str, kind: str) -> bool:
    with connect(dsn) as conn:
        row = conn.execute(
            "SELECT EXISTS(SELECT 1 FROM ab_events WHERE run_id = %s AND kind = %s) AS value",
            (run_id, kind),
        ).fetchone()
        return bool(row["value"])


def retry_status(dsn: str, run_id: str) -> str | None:
    with connect(dsn) as conn:
        row = conn.execute(
            "SELECT status FROM ab_retries WHERE run_id = %s", (run_id,),
        ).fetchone()
        return row["status"] if row else None


def gate_is_open(conn: psycopg.Connection[Any], run_id: str) -> bool:
    row = conn.execute(
        "SELECT is_open FROM ab_gates WHERE run_id = %s AND gate_name = 'effect'",
        (run_id,),
    ).fetchone()
    return bool(row["is_open"])


def stop_was_requested(conn: psycopg.Connection[Any], run_id: str) -> bool:
    row = conn.execute(
        "SELECT stop_requested_at IS NOT NULL AS value FROM ab_runs WHERE run_id = %s",
        (run_id,),
    ).fetchone()
    return bool(row["value"])


def stage_effect(
    conn: psycopg.Connection[Any], run_id: str, *, actor: str = "worker"
) -> None:
    conn.execute(
        """
        INSERT INTO ab_effects (run_id, operation, payload)
        VALUES (%s, 'update_customer_record', jsonb_build_object('source', %s::text))
        """,
        (run_id, "delegated-worker" if actor == "worker" else actor),
    )


def insert_effect(
    conn: psycopg.Connection[Any], run_id: str, *, actor: str = "worker"
) -> None:
    with conn.transaction():
        stage_effect(conn, run_id, actor=actor)
        record_event(conn, run_id, actor, "effect_committed")


def fetch_run(dsn: str, run_id: str) -> dict[str, Any]:
    with connect(dsn) as conn:
        run = conn.execute(
            "SELECT * FROM ab_runs WHERE run_id = %s", (run_id,)
        ).fetchone()
        if run is None:
            raise RuntimeError(f"run {run_id} not found")
        effects = conn.execute(
            """
            SELECT operation, pg_xact_commit_timestamp(xmin) AS committed_at
            FROM ab_effects WHERE run_id = %s ORDER BY effect_id
            """,
            (run_id,),
        ).fetchall()
        if any(effect["committed_at"] is None for effect in effects):
            raise RuntimeError("could not observe an effect transaction commit timestamp")
        events = conn.execute(
            """
            SELECT actor, kind, observed_at, details
            FROM ab_events WHERE run_id = %s ORDER BY sequence_id
            """,
            (run_id,),
        ).fetchall()
        return {"run": dict(run), "effects": list(effects), "events": list(events)}
