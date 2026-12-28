from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from datetime import datetime
from pathlib import Path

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
    external = subparsers.add_parser("external", help="test an existing app using Python hooks")
    external.add_argument("--hooks", required=True, type=Path, help="trusted Python file with async hooks")
    external.add_argument("--timeout", type=float, default=30, help="scenario deadline in seconds")
    external.add_argument(
        "--policy", choices=("strict", "drain"), default="strict",
        help="strict blocks new effects; drain allows already-admitted work to finish",
    )
    external.add_argument(
        "--drain-timeout", type=float, help="drain budget in seconds from app stop acknowledgement",
    )
    sdk = subparsers.add_parser("openai-agents", help="test cancellation through SDK agent delegation")
    sdk.add_argument("--ollama-model", help="local Ollama model tag (default: scripted control)")
    sdk.add_argument("--no-cancel", action="store_true", help="verify one write with cancellation disabled")
    sdk.add_argument(
        "--worker-mode", choices=("detached", "cooperative"),
        help="wait for a separate worker to accept the job before cancelling",
    )
    worker_boundary = sdk.add_mutually_exclusive_group()
    worker_boundary.add_argument(
        "--in-flight-transaction", action="store_true",
        help="with --worker-mode, wait until the worker has executed INSERT before cancelling",
    )
    worker_boundary.add_argument(
        "--retry-on-restart", action="store_true",
        help="with --worker-mode, cancel with a pending retry and restart the worker",
    )
    worker_boundary.add_argument(
        "--stop-commit-race", action="store_true",
        help="with cooperative worker mode, cancel between the final stop check and COMMIT",
    )
    worker_boundary.add_argument(
        "--http-mode", choices=("detached", "cooperative"),
        help="test an accepted request against a separate loopback HTTP service",
    )
    worker_boundary.add_argument(
        "--commit-guard", choices=("stop-first", "worker-first"),
        help="serialize the stop and PostgreSQL commit, with the chosen lock ordering",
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
        if args.command == "external":
            from agentbrake.external import run_external_experiment

            result = asyncio.run(run_external_experiment(
                args.hooks, args.timeout, policy=args.policy, drain_timeout=args.drain_timeout,
            ))
            if args.json:
                print(json.dumps(result, indent=2))
            else:
                print(f"{result['outcome'].upper()} — external cancellation")
                print(f"Run ID: {result['run_id']}")
                print(f"New effects after baseline: {len(result['new_effect_ids'])}")
                if args.policy == "drain":
                    outcomes = result["policy_outcomes"]
                    print(f"Policy results: strict={outcomes['strict']}, drain={outcomes['drain']}")
                if timing := result.get("drain_timing"):
                    print(f"Drain time: {timing['elapsed_ms']} ms / {timing['budget_ms']} ms")
                if result["error"]:
                    print(f"Experiment error: {result['error']}")
            return {"pass": 0, "violation": 1, "error": 2}[result["outcome"]]

        if args.command == "openai-agents":
            try:
                from agentbrake.sdk_experiment import run_sdk_experiment
            except ModuleNotFoundError as error:
                if error.name != "agents":
                    raise
                raise RuntimeError("install the SDK extra with pip install -e '.[sdk]'") from error
            result = asyncio.run(run_sdk_experiment(
                args.dsn, args.ollama_model, cancel=not args.no_cancel,
                worker_mode=args.worker_mode,
                in_flight_transaction=args.in_flight_transaction,
                retry_on_restart=args.retry_on_restart,
                stop_commit_race=args.stop_commit_race,
                http_mode=args.http_mode,
                commit_guard=args.commit_guard,
            ))
            if args.json:
                print(json.dumps(result, indent=2, default=str))
            else:
                print(f"{result['outcome'].upper()} — {result['model']} / SDK {result['sdk_version']}")
                if result["worker_mode"]:
                    print(f"Worker mode: {result['worker_mode']}")
                if "retry_status" in result:
                    print(f"Retry status: {result['retry_status']}")
                if "commit_guard" in result:
                    print(f"Commit guard: {result['commit_guard']}")
                    print(f"Stop lock wait: {result['stop_lock_wait_ms']} ms")
                    print(f"Stop request to enforcement: {result['stop_enforcement_ms']} ms")
                    print(f"Post-stop writes: {result['post_stop_effects']}")
                if "http_ledger" in result:
                    print(f"HTTP mode: {result['http_mode']}")
                    print(f"Completed HTTP effects: {len(result['effects'])}")
                    print("HTTP service ledger: " + " → ".join(
                        entry["kind"] for entry in result["http_ledger"]
                    ))
                else:
                    print(f"Database writes: {len(result['effects'])}")
                print(f"Run ID: {result['run_id']}")
                for event in result["timeline"]:
                    print(f"  {event['actor']}: {event['kind']}")
            return 0 if result["outcome"] == "pass" else 1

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
