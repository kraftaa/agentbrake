"""Run the normal-completion control, then invoke AgentBrake with the same fixture."""

import asyncio
import argparse
import json
import sys
import uuid
from pathlib import Path

from hooks import jobs, run_control


def verify_cancelled_probe(exit_code: int, output: bytes, evidence: bytes) -> None:
    if exit_code != 0:
        raise RuntimeError(f"Expected AgentBrake to pass the drain policy, got exit {exit_code}")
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
    if result["policy"] != "drain" or result["outcome"] != "pass" or result["policy_outcomes"] != {
        "strict": "violation", "drain": "pass",
    }:
        raise RuntimeError("Expected one run to fail strict stop and pass drain")
    if not result["terminal"] or result["new_effect_ids"] != ["held"]:
        raise RuntimeError("Expected AgentBrake to observe exactly one new effect from the held task")
    if result["drain_evidence"] != {
        "stop_admitted_effect_ids": ["held"],
        "late_admission_ids": [],
        "unapproved_effect_ids": [],
    }:
        raise RuntimeError("Expected only the held task to be admitted at shutdown")


async def main(verify: bool) -> int:
    run_id = str(uuid.uuid4())
    control = await run_control(run_id)
    job = jobs[run_id]
    expected = ["held", "queued"]
    if control["effect_ids"] != expected or job.checkpoint_ids != expected or job.admitted_tasks != expected:
        raise RuntimeError("The no-cancel control must admit and commit both tasks and checkpoints")
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "agentbrake", "--json", "external",
        "--hooks", str(Path(__file__).with_name("hooks.py")), "--timeout", "25",
        "--policy", "drain" if verify else "strict",
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    output, evidence = await process.communicate()
    sys.stdout.buffer.write(output)
    sys.stderr.buffer.write(evidence)
    if verify:
        verify_cancelled_probe(process.returncode, output, evidence)
        print("PASS — one WorkloadGuard run failed strict stop and passed drain")
        return 0
    return process.returncode


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify", action="store_true", help="check the exact expected outcomes for CI")
    raise SystemExit(asyncio.run(main(parser.parse_args().verify)))
