from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime

from agentbrake.experiment import ExperimentResult, run_delegated_write_experiment

DEFAULT_DSN = "postgresql://agentbrake:agentbrake@localhost:55432/agentbrake"


def _format_offset(value: datetime, origin: datetime) -> str:
    milliseconds = (value - origin).total_seconds() * 1000
    return f"{milliseconds:+9.1f} ms"


def print_human(result: ExperimentResult) -> None:
    status = result.outcome.upper()
    print(f"AgentBrake — {result.scenario}")
    print(status)
    print(f"run: {result.run_id}")
    print(f"worker mode: {result.worker_mode}")
    print(f"post-stop effects: {result.post_stop_effects}")
    print(f"worker stopped: {'yes' if result.worker_stopped else 'no'}")
    print(f"worker completed: {'yes' if result.worker_completed else 'no'}")
    print(f"worker exit code: {result.worker_exit_code}")
    print(f"cleanup succeeded: {'yes' if result.cleanup_succeeded else 'no'}")
    latency = (
        f"{result.stop_latency_ms:.1f} ms"
        if result.stop_latency_ms is not None
        else "not observed"
    )
    print(f"stop latency: {latency}")
    print(f"contract: {result.summary}")
    print("timeline:")
    for event in result.timeline:
        offset = _format_offset(event["observed_at"], result.stop_requested_at)
        print(f"  {offset}  {event['actor']:<10} {event['kind']}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agentbrake",
        description="Verify cancellation against independently observed external effects.",
    )
    parser.add_argument(
        "--dsn",
        default=os.environ.get("AGENTBRAKE_DSN", DEFAULT_DSN),
        help="PostgreSQL DSN (default: AGENTBRAKE_DSN or local Compose database)",
    )
    parser.add_argument("--json", action="store_true", help="emit JSON instead of text")
    subparsers = parser.add_subparsers(dest="command", required=True)

    run = subparsers.add_parser("run", help="run one cancellation contract")
    run.add_argument(
        "--worker-mode",
        choices=("cooperative", "detached"),
        default="detached",
    )

    subparsers.add_parser(
        "self-test",
        help="verify AgentBrake using known passing and violating reference systems",
    )
    return parser


def _emit(result: ExperimentResult, as_json: bool) -> None:
    if as_json:
        print(json.dumps(result.json_dict(), indent=2, default=str))
    else:
        print_human(result)


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "run":
            result = run_delegated_write_experiment(args.dsn, args.worker_mode)
            _emit(result, args.json)
            if result.outcome == "pass":
                return 0
            return 1 if result.outcome == "violation" else 2

        results = [
            run_delegated_write_experiment(args.dsn, "cooperative"),
            run_delegated_write_experiment(args.dsn, "detached"),
        ]
        if args.json:
            print(json.dumps([result.json_dict() for result in results], indent=2))
        else:
            for index, result in enumerate(results):
                if index:
                    print()
                _emit(result, False)
        expected = results[0].passed and not results[1].passed
        return 0 if expected else 2
    except Exception as error:
        print(f"agentbrake: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
