# Cancellation across agent, worker, transaction, and restart boundaries

AgentBrake ran seven cancellation experiments with OpenAI Agents SDK 0.29.0.
The SDK managed parent and child agent execution. AgentBrake issued immediate
cancellation at a known pause point, then checked the destination's ledger.

| Pause point | What happened after cancellation | Committed rows or completed HTTP effects |
| --- | --- | ---: |
| SDK child tool waiting to write | The child tool acknowledged cancellation before the gate opened. | 0 |
| Separate worker accepted the job | The detached worker continued. The cooperative worker checked the stop marker and suppressed its write. | 1 detached, 0 cooperative |
| Separate worker executed an `INSERT` with its transaction still open | The detached worker committed. The cooperative worker checked the stop marker and rolled back. | 1 detached, 0 cooperative |
| First worker exited with a durable retry pending | A fresh detached worker replayed the retry. A fresh cooperative worker checked the stop marker and marked the retry cancelled. | 1 detached, 0 cooperative |
| Cooperative worker passed its final stop check with the transaction still open | The worker used the earlier result and committed after the stop. | 1 |
| Stop and worker commit take the same PostgreSQL row lock | Stop-first rolls back the write. Worker-first commits the write before the stop takes effect. | 0 stop-first, 1 pre-stop worker-first |
| The HTTP service accepted a request and had yet to complete it | The mock service completed the request after client cancellation. An explicit service-side cancellation suppressed completion in the cooperative case. | 1 detached, 0 cooperative |

The child-tool baseline committed one row with cancellation disabled. The
child-tool and worker-acceptance experiments also reproduced their results with
local Ollama `qwen3:4b`. The transaction experiment used the scripted model.

## Why commit time matters

The worker executes the `INSERT` on its writer connection and records
`insert_staged` on a separate control connection. The observer confirms that
the row is still invisible. AgentBrake commits the stop marker, cancels the
SDK parent, and releases the worker.

In the detached run, the staging marker was recorded about 44 ms before the
stop transaction committed. PostgreSQL recorded the effect commit about 55 ms
after that stop boundary. A test that checked only when the `INSERT` ran
would miss this violation. In the cooperative run, PostgreSQL returned zero
committed rows after rollback.

### Stop after the worker's final check

The race experiment moves the worker's pause to just after the final stop
check. The check returns clear and the staged row stays invisible. AgentBrake
commits the stop marker, cancels the SDK parent, and releases the worker. The
worker commits using its earlier decision, and PostgreSQL records one write
after the stop. When the stop arrives before the same check in the previous
experiment, the cooperative worker rolls back.

This is one forced ordering. It demonstrates the gap between a standalone
stop check and a later commit. The experiment does not estimate how often
that ordering occurs in production.

### Serialize the stop check and the commit

The commit guard holds a per-run row lock from the worker's final stop check
through its transaction end. The stop operation needs the same lock to record
the stop. The tests use `pg_blocking_pids` to verify that the losing
transaction is actually blocked before releasing the winner.

If the stop wins, the worker rolls back its staged write. If the worker
wins, its write can commit after the stop was requested and before the stop
commits. The guard enforces the boundary at the stop transaction's commit.
The report measures the stop's lock-acquisition time and total enforcement
delay. The test deliberately holds the lock, so these measurements describe
the experiment rather than production latency.

## Retry after restart

The first attempt simulates a transient failure and exits after persisting a
pending retry. The controller verifies the queue state and confirms zero
committed effects before cancelling the parent. The replacement starts
after the stop is committed and reads the queue from its own connection. Its
retry status and optional effect commit together.

The control with cancellation disabled completed the retry and committed one
effect. This setup covers a worker process restart with a persisted stop and
retry. It leaves database restarts, mid-transaction crashes, and retries that
race with the stop for separate experiments.

## Reproduce

Use the [local PostgreSQL setup and commands](../README.md#test-a-real-agent-runtime).
The scripted integration tests cover all seven boundaries in GitHub Actions
with PostgreSQL commit tracking enabled. The HTTP fixture uses an in-memory
ledger served by a separate loopback HTTP server. Its result covers requests
that the service already accepted, with completion deliberately held until
after cancellation.
