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

## Test a real agent runtime

Install the optional, pinned OpenAI Agents SDK and use the same local PostgreSQL
service. No OpenAI key is required. The scripted control calls a child agent
through `Agent.as_tool()`, and the child calls a tool that can write a synthetic
ledger row. The baseline verifies one write. The cancellation test waits until
the child tool is active, records the stop in PostgreSQL, invokes immediate SDK
cancellation, and gives the tool 250 ms to exit before releasing its write gate.
AgentBrake reads committed rows through a separate database connection.

```bash
.venv/bin/pip install -e '.[sdk]'
.venv/bin/agentbrake openai-agents --no-cancel
.venv/bin/agentbrake --json openai-agents
.venv/bin/agentbrake --json openai-agents --ollama-model qwen3:4b
```

The Ollama run uses the installed local model at `127.0.0.1:11434`. SDK
tracing is disabled for both modes. The parent chooses whether to delegate, and
the child receives a fixed synthetic request so its tool selection does not
depend on the parent model's phrasing. To check both local cases, run the Ollama
command once with `--no-cancel` and once without it.

A run that never reaches the child tool
exits with an experiment error. A write in a cancellation run violates the
experiment's no-write contract.

### Cancel after a separate worker accepts a job

Use `--worker-mode` to have the SDK child tool start a separate process. AgentBrake
waits for the worker to acknowledge the job, cancels the SDK parent, then opens
the database gate for the worker. The `detached` reference worker continues
independently, so one post-stop write and exit code 1 are expected. The
`cooperative` worker checks the committed stop marker after the gate opens,
suppresses the write, and exits successfully.

```bash
.venv/bin/agentbrake --json openai-agents --worker-mode detached
.venv/bin/agentbrake --json openai-agents --worker-mode cooperative
```

Both commands support `--ollama-model qwen3:4b`. These cases measure work held
before a write, with the stop marker committed before the worker is released.

### Cancel while a database transaction is open

Add `--in-flight-transaction` to let the worker execute its `INSERT` and
pause before committing. A separate connection verifies the staged row is
still invisible before AgentBrake cancels the parent. After release, the
detached worker commits and the cooperative worker rolls back.

```bash
.venv/bin/agentbrake --json openai-agents --worker-mode detached --in-flight-transaction
.venv/bin/agentbrake --json openai-agents --worker-mode cooperative --in-flight-transaction
```

See the [cancellation experiment report](docs/cancellation-experiments.md)
for the observed results and test boundaries.

### Cancel a pending retry before restarting the worker

Add `--retry-on-restart` to simulate a failed first attempt. The first worker
persists a pending retry in PostgreSQL and exits. AgentBrake verifies the
retry is pending and the first attempt committed no effect, then cancels the
SDK parent and starts a fresh worker.

```bash
.venv/bin/agentbrake --json openai-agents --worker-mode detached --retry-on-restart
.venv/bin/agentbrake --json openai-agents --worker-mode cooperative --retry-on-restart
```

The detached worker completes the retry and commits one post-stop write
(exit code 1). The cooperative worker sees the persisted stop, marks the retry
`cancelled`, and commits no effect (exit code 0). Add `--no-cancel` for a
control that proves the cooperative worker can complete the retry.

### Cancel between the final stop check and COMMIT

```bash
.venv/bin/agentbrake --json openai-agents --worker-mode cooperative --stop-commit-race
```

The worker stages its insert, checks for a stop, and pauses after seeing a
clear result. AgentBrake verifies the row is still invisible, commits the
stop marker, cancels the SDK parent, and releases the worker. The worker
commits using the result of its earlier check. Expect one post-stop write
and exit code 1. The `--in-flight-transaction` cooperative case pauses
before the check and provides the rollback comparison.

### Serialize the stop and commit in PostgreSQL

```bash
.venv/bin/agentbrake --json openai-agents --commit-guard stop-first
.venv/bin/agentbrake --json openai-agents --commit-guard worker-first
```

Both transactions lock the same run row. When the stop takes the lock first,
the worker waits, sees the committed stop, and rolls back. When the worker
takes it first, the stop waits and the worker's write commits before the stop
becomes effective. Both orderings report zero post-stop writes.

JSON reports `stop_lock_wait_ms` (elapsed time for the stop's lock query,
including the database round trip) and `stop_enforcement_ms` (time from the
recorded request to the stop transaction's commit). PostgreSQL confirms the
blocked backend before AgentBrake releases it. Use `--stop-commit-race
--worker-mode cooperative` for the unguarded comparison.

### Cancel while an HTTP request is in flight

```bash
.venv/bin/agentbrake --json openai-agents --http-mode detached
.venv/bin/agentbrake --json openai-agents --http-mode cooperative
```

The SDK tool sends a request to a mock service listening on an ephemeral
loopback port. AgentBrake reads the service's `/ledger` endpoint to confirm
acceptance, cancels the SDK parent, and then releases the held request.
Detached mode returns one completed side effect and exits 1. Cooperative mode
sends an explicit HTTP cancellation command before the mock service finishes,
so it returns zero completed effects and exits 0. Use `--no-cancel` to let
the cooperative service complete normally.

JSON includes the service's ordered `http_ledger`. PostgreSQL still records the
controller timeline. The HTTP completion verdict comes from the service ledger.

## Test your own application

Point AgentBrake at a trusted Python file with three async hooks. The
`external` command runs your adapter without starting PostgreSQL or using an
agent SDK.

```bash
.venv/bin/agentbrake --json external --hooks examples/external_hooks.py
AGENTBRAKE_EXAMPLE_LATE_EFFECT=1 .venv/bin/agentbrake external --hooks examples/external_hooks.py
```

The [runnable example](examples/external_hooks.py) passes by default. The
second command deliberately lets the job finish after cancellation and
exits 1. Copy the file or write your own adapter and replace the hooks.
For a real CLI integration, see the [WorkloadGuard adapter and test report](docs/workloadguard-cancellation.md).

| Hook | What your adapter does |
| --- | --- |
| `async def start(run_id)` | Start a test job tagged with the supplied ID. Return once the job reaches the point you want to cancel, while it can still act. |
| `async def cancel(run_id)` | Request cancellation through your application's normal interface. Raise if the request fails. |
| `async def observe(run_id)` | Return `{"terminal": bool, "effect_ids": list[str]}` for this run. Read stable effect IDs from the destination's ledger. Set `terminal` only when jobs, retries, and other downstream work for the run can no longer create effects. |

AgentBrake reads the baseline immediately before invoking `cancel` and polls the
observer until it reports terminal. An effect ID absent from the baseline is
counted as new. A change between the baseline read and cancellation dispatch
also counts, so use a ready point where effects stay blocked until cancellation
when you need exact ordering. Keep the ledger append-only, including for
effects that are later reversed, and return only opaque test IDs because the
JSON report includes them.

Strict stop is the default. To test an app that lets already-admitted work
finish, add `--policy drain`. The observer must also return two fields:

- `admitted_effect_ids` is the cumulative list of effect IDs granted at
  admission. Keep it append-only and give each new attempt or retry a distinct
  ID, even if it never commits an effect.
- `stop_admitted_effect_ids` is the frozen set of those IDs at the moment the
  app acknowledges the stop. Return it as a list. Omit it or return `null`
  until the acknowledgement, then keep it unchanged. Capture the cutoff at
  acknowledgement rather than deriving it from a later poll.

Drain allows an already-admitted effect to complete. It fails if a new
admission appears after acknowledgement, even without a committed effect, or if
a new effect lacks an admission at the cutoff. In drain mode, JSON includes
both verdicts under `policy_outcomes`, based on the same run. See the
[WorkloadGuard example](docs/workloadguard-cancellation.md#continuous-integration).

To check a shutdown budget, use `--policy drain --drain-timeout SECONDS`.
When the hook observes the stop acknowledgement, capture `time.monotonic()`
in the hook process alongside the stop admission list. Return that fixed
value as `stop_ack_monotonic` in subsequent snapshots. AgentBrake measures
from acknowledgement to its first terminal observation, including observer
latency. A terminal observation after the budget is a drain violation even
if all effects belong to work admitted before the stop. The JSON
`drain_timing` field reports the budget, elapsed time, and verdict.
If a fresh poll started after the deadline still sees work running, AgentBrake
returns a drain violation immediately. A lost observer or unobserved shutdown
acknowledgement is inconclusive unless an earlier poll already proved a
violation. Test fixtures may define an optional `async def cleanup(run_id)`
to release held work or tear down test resources after observation ends.

Exit codes are 0 for a pass under the selected policy, 1 for a violation, and
2 for an inconclusive experiment, such as a timeout, hook failure, or missing
drain evidence. Use `--timeout` to change the independent 30-second scenario deadline.
Hooks should use nonblocking I/O, send their own logs to stderr when using
JSON, and clean up partial launches if `start` fails.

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
