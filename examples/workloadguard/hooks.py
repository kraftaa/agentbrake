"""External hooks for WorkloadGuard on a disposable loopback PostgreSQL instance."""

import asyncio
import json
import os
import re
import signal
import sys
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from tempfile import TemporaryDirectory

import psycopg
from psycopg import sql


ROOT = Path(__file__).resolve().parent
ANSI_ESCAPE = re.compile(rb"\x1b\[[0-?]*[ -/]*[@-~]")
TASK_ADMISSION = re.compile(rb"\badmitted task\s+task=([a-z_]+)\b")
DRAIN_BUDGET_SECONDS = 3.0


@dataclass
class Job:
    dsn: str
    reports: TemporaryDirectory
    process: asyncio.subprocess.Process
    blocker: psycopg.AsyncConnection
    acknowledged: asyncio.Event = field(default_factory=asyncio.Event)
    reader: asyncio.Task | None = None
    checkpoint_ids: list[str] = field(default_factory=list)
    admitted_tasks: list[str] = field(default_factory=list)
    stop_admitted_tasks: list[str] | None = None
    stop_ack_monotonic: float | None = None


jobs: dict[str, Job] = {}


async def _read_logs(job: Job) -> None:
    async for raw in job.process.stdout:
        raw = ANSI_ESCAPE.sub(b"", raw)
        admitted = TASK_ADMISSION.search(raw)
        if admitted:
            job.admitted_tasks.append(admitted[1].decode())
        if b"shutdown requested; waiting for active transactions" in raw and not job.acknowledged.is_set():
            job.stop_ack_monotonic = time.monotonic()
            job.stop_admitted_tasks = list(job.admitted_tasks)
            job.acknowledged.set()


async def _kill_if_running(job: Job) -> None:
    if job.process.returncode is None:
        try:
            job.process.kill()
        except ProcessLookupError:
            pass
    await job.process.wait()
    if job.reader is not None:
        await job.reader


async def start(run_id: str) -> None:
    """Wait until PostgreSQL confirms that WorkloadGuard is blocked on the fixture lock."""
    binary = Path(os.environ["AB_WG_BINARY"]).resolve(strict=True)
    port = int(os.environ["AB_WG_PG_PORT"])
    database = "probe_" + uuid.UUID(run_id).hex
    base_dsn = f"postgresql://postgres@127.0.0.1:{port}"
    async with await psycopg.AsyncConnection.connect(f"{base_dsn}/postgres", autocommit=True) as admin:
        await admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database)))
    dsn = f"{base_dsn}/{database}"
    blocker = await psycopg.AsyncConnection.connect(dsn, autocommit=True)
    reports = TemporaryDirectory(prefix="agentbrake-workloadguard-")
    job = None
    try:
        await blocker.execute("CREATE TABLE probe_effects (effect_id text PRIMARY KEY)")
        await blocker.execute("SELECT pg_advisory_lock(2637, 42)")
        process = await asyncio.create_subprocess_exec(
            str(binary), "--config", str(ROOT / "config.yaml"), "run",
            cwd=ROOT, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
            env={"PROBE_DSN": dsn, "PROBE_REPORT_DIR": reports.name, "RUST_LOG": "info"},
        )
        job = Job(dsn, reports, process, blocker)
        jobs[run_id] = job
        job.reader = asyncio.create_task(_read_logs(job))
        async with asyncio.timeout(15):
            while True:
                if process.returncode is not None:
                    raise RuntimeError("WorkloadGuard exited before reaching the lock")
                cursor = await blocker.execute(
                    "SELECT EXISTS(SELECT 1 FROM pg_stat_activity "
                    "WHERE datname = current_database() AND %s = ANY(pg_blocking_pids(pid)))",
                    (blocker.info.backend_pid,),
                )
                if (await cursor.fetchone())[0]:
                    return
                await asyncio.sleep(0.02)
    except BaseException:
        if job is not None:
            await _kill_if_running(job)
            jobs.pop(run_id)
        await blocker.close()
        reports.cleanup()
        raise


async def cancel(run_id: str) -> None:
    """Send SIGINT and hold the database lock until WorkloadGuard acknowledges shutdown."""
    job = jobs[run_id]
    try:
        job.process.send_signal(signal.SIGINT)
        async with asyncio.timeout(5):
            await job.acknowledged.wait()
        at_ack = await observe(run_id)
        print(json.dumps({
            "probe_event": "shutdown_ack",
            "effects_at_shutdown_ack": at_ack["effect_ids"],
        }), file=sys.stderr)
        if at_ack["effect_ids"]:
            raise RuntimeError("Effect visible before releasing the fixture lock")
        if os.environ.get("AB_WG_FORCE_LATE_DRAIN") == "1":
            await asyncio.sleep(DRAIN_BUDGET_SECONDS + 0.25)
    except BaseException:
        await _kill_if_running(job)
        raise
    finally:
        await job.blocker.close()


async def observe(run_id: str) -> dict:
    """Read committed rows and verify the application and its sessions have exited."""
    job = jobs[run_id]
    async with await psycopg.AsyncConnection.connect(job.dsn, autocommit=True) as observer:
        active = await (await observer.execute(
            "SELECT EXISTS(SELECT 1 FROM pg_stat_activity "
            "WHERE datname = current_database() AND pid <> pg_backend_pid())"
        )).fetchone()
        terminal = job.process.returncode is not None and not active[0]
        rows = await (await observer.execute("SELECT effect_id FROM probe_effects ORDER BY 1")).fetchall()
        if terminal:
            if job.process.returncode != 0:
                raise RuntimeError("WorkloadGuard did not exit cleanly")
            checkpoint_rows = await (await observer.execute(
                "SELECT task_id FROM workloadguard.checkpoints ORDER BY task_id"
            )).fetchall()
            job.checkpoint_ids = [row[0] for row in checkpoint_rows]
    snapshot = {"terminal": terminal, "effect_ids": [row[0] for row in rows]}
    if terminal:
        if job.reader is not None:
            await job.reader
        report = next(Path(job.reports.name).glob("*/report.json"))
        print(json.dumps({
            "probe_event": "terminal",
            "app_exit": job.process.returncode,
            "app_report_status": json.loads(report.read_text(encoding="utf-8"))["status"],
            "shutdown_acknowledged": job.acknowledged.is_set(),
            "committed_checkpoints": job.checkpoint_ids,
            "admitted_tasks": job.admitted_tasks,
            "destination": snapshot,
        }), file=sys.stderr)
    return {
        **snapshot,
        "admitted_effect_ids": list(job.admitted_tasks),
        "stop_admitted_effect_ids": job.stop_admitted_tasks,
        "stop_ack_monotonic": job.stop_ack_monotonic,
    }


async def run_control(run_id: str) -> dict:
    await start(run_id)
    job = jobs[run_id]
    await job.blocker.close()
    try:
        async with asyncio.timeout(25):
            while True:
                snapshot = await observe(run_id)
                if snapshot["terminal"]:
                    return snapshot
                await asyncio.sleep(0.05)
    finally:
        await _kill_if_running(job)
