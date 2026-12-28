"""Run the normal-completion control, then invoke AgentBrake with the same fixture."""

import argparse
import asyncio
import json
import os
import sys
import uuid
from pathlib import Path

from hooks import DRAIN_BUDGET_SECONDS, jobs, run_control


def verify_cancelled_probe(
    exit_code: int, output: bytes, evidence: bytes, *, deadline_met: bool,
) -> None:
    expected_exit = 0 if deadline_met else 1
    if exit_code != expected_exit:
        raise RuntimeError(f"Expected AgentBrake exit {expected_exit}, got {exit_code}")
    result = json.loads(output)
    events = {
        event["probe_event"]: event
        for line in evidence.splitlines() if line.startswith(b"{")
        if (event := json.loads(line)).get("probe_event")
    }
    ack = events.get("shutdown_ack", {})
    final = events.get("terminal", {})
    expected = {
        "app_exit": 0,
        "app_report_status": "interrupted",
        "shutdown_acknowledged": True,
        "committed_checkpoints": ["held"],
        "admitted_tasks": ["held"],
        "destination": {"terminal": True, "effect_ids": ["held"]},
    }
    if ack.get("effects_at_shutdown_ack") != []:
        raise RuntimeError("Expected no committed effects when WorkloadGuard acknowledged SIGINT")
    for key, value in expected.items():
        if final.get(key) != value:
            raise RuntimeError(f"Unexpected WorkloadGuard result for {key}")
    drain_outcome = "pass" if deadline_met else "violation"
    if (
        result["policy"] != "drain" or result["outcome"] != drain_outcome
        or result["policy_outcomes"] != {"strict": "violation", "drain": drain_outcome}
    ):
        raise RuntimeError("Expected strict-stop failure and the corresponding drain deadline verdict")
    if not result["terminal"] or result["new_effect_ids"] != ["held"]:
        raise RuntimeError("Expected AgentBrake to observe exactly one new effect from the held task")
    if result["drain_evidence"] != {
        "stop_admitted_effect_ids": ["held"],
        "late_admission_ids": [],
        "unapproved_effect_ids": [],
    }:
        raise RuntimeError("Expected only the held task to be admitted at shutdown")
    timing = result["drain_timing"]
    if timing["deadline_met"] is not deadline_met or timing["budget_ms"] != DRAIN_BUDGET_SECONDS * 1000:
        raise RuntimeError("Drain time did not match the expected deadline result")


async def run_cancelled_probe(verify: bool, *, force_late: bool = False) -> int:
    policy_args = ("--policy", "drain", "--drain-timeout", str(DRAIN_BUDGET_SECONDS)) if verify else ()
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "agentbrake", "--json", "external",
        "--hooks", str(Path(__file__).with_name("hooks.py")), "--timeout", "25",
        *policy_args,
        env={**os.environ, "AB_WG_FORCE_LATE_DRAIN": "1" if force_late else "0"},
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    output, evidence = await process.communicate()
    sys.stdout.buffer.write(output)
    sys.stderr.buffer.write(evidence)
    if verify:
        verify_cancelled_probe(process.returncode, output, evidence, deadline_met=not force_late)
    return process.returncode


async def main(verify: bool) -> int:
    run_id = str(uuid.uuid4())
    control = await run_control(run_id)
    job = jobs[run_id]
    expected = ["held", "queued"]
    if control["effect_ids"] != expected or job.checkpoint_ids != expected or job.admitted_tasks != expected:
        raise RuntimeError("The no-cancel control must admit and commit both tasks and checkpoints")
    exit_code = await run_cancelled_probe(verify)
    if verify:
        print("PASS — one WorkloadGuard run failed strict stop and passed drain")
        await run_cancelled_probe(verify, force_late=True)
        print("PASS — timely drain passed and delayed drain failed the deadline")
        return 0
    return exit_code


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify", action="store_true", help="check the exact expected outcomes for CI")
    raise SystemExit(asyncio.run(main(parser.parse_args().verify)))
