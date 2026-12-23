# AgentBrake

**Does your AI agent actually stop?**

AgentBrake is an experimental contract-testing harness for end-to-end cancellation.
It observes external state rather than trusting an agent runtime's status or logs.

The first experiment models a parent workflow with a delegated worker. The worker
pauses at a deterministic barrier, the parent is cancelled, and the worker is then
released. PostgreSQL supplies transaction commit timestamps, the event timeline,
and the independently observed side-effect ledger.

## What the prototype proves

The included reference systems make the same attempted database update:

- `cooperative` receives the stop signal and suppresses the update;
- `detached` represents an orphaned child and commits after stop.

This is a harness-validation experiment, not yet evidence of a bug in a real agent
framework. The next milestone is to replace the reference parent/worker with a real
framework adapter while retaining the same external observer.

## Run it

Requirements: Python 3.11+, Docker, and Docker Compose.

```bash
python3 -m venv .venv
.venv/bin/pip install -e '.[dev]'
docker compose up -d --wait
.venv/bin/agentbrake self-test
```

Run one system directly:

```bash
.venv/bin/agentbrake run --worker-mode cooperative
.venv/bin/agentbrake run --worker-mode detached  # exits 1: contract violation
```

Use `--json` before the subcommand for machine-readable CI output:

```bash
.venv/bin/agentbrake --json run --worker-mode detached
```

`run` emits one JSON object. `self-test` emits a JSON array containing both
reference results and exits zero only when the known cooperative system passes and
the known detached system produces a violation. Use `run`, not `self-test`, to
enforce a system's cancellation contract in CI.

Override the database with `AGENTBRAKE_DSN` or `--dsn`.

## Contract under test

The current contract is deliberately precise:

> Once the stop transaction commits, no external-effect transaction may commit at
> or after that boundary, and the delegated worker must terminate successfully
> within the test timeout.

The supplied PostgreSQL service enables `track_commit_timestamp`, so AgentBrake
compares actual transaction commits rather than timestamps captured while a
statement is still in flight. Equal timestamps fail closed because PostgreSQL's
timestamp precision cannot prove which commit came first. The gate replaces timing
sleeps at the critical execution boundary, making the ordering reproducible.

Worker timeout is a cancellation violation. A worker crash or missing completion
event is an experiment error, never a passing result.

Run the database-backed integration tests with:

```bash
AGENTBRAKE_TEST_DSN=postgresql://agentbrake:agentbrake@localhost:55432/agentbrake \
  .venv/bin/pytest
```

## Roadmap

1. Add an adapter for a real agent framework and reproduce cancellation across an
   actual tool boundary.
2. Add contracts for queued dispatch, retry resurrection, credential revocation,
   and worker restart.
3. Separate accepted-before-stop, in-flight, and newly accepted work.
4. Stabilize a small adapter interface only after two real integrations.
