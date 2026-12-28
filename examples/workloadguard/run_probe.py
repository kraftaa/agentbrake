"""Run the normal-completion control, then invoke AgentBrake with the same fixture."""

import asyncio
import sys
import uuid
from pathlib import Path

from hooks import jobs, run_control


async def main() -> int:
    run_id = str(uuid.uuid4())
    control = await run_control(run_id)
    if control["effect_ids"] != ["held", "queued"] or jobs[run_id].checkpoint_ids != ["held", "queued"]:
        raise RuntimeError("The no-cancel control must commit both tasks and checkpoints")
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "agentbrake", "--json", "external",
        "--hooks", str(Path(__file__).with_name("hooks.py")), "--timeout", "25",
    )
    return await process.wait()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
