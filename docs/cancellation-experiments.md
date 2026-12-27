# Cancellation across agent, worker, transaction, and restart boundaries

AgentBrake ran four cancellation experiments with OpenAI Agents SDK 0.29.0
and a local PostgreSQL ledger. The SDK managed parent and child agent execution.
AgentBrake issued immediate cancellation at a known pause point, then checked
committed rows through a separate PostgreSQL connection.

| Pause point | What happened after cancellation | Committed rows |
| --- | --- | ---: |
| SDK child tool waiting to write | The child tool acknowledged cancellation before the gate opened. | 0 |
| Separate worker accepted the job | The detached worker continued. The cooperative worker checked the stop marker and suppressed its write. | 1 detached, 0 cooperative |
| Separate worker executed an `INSERT` with its transaction still open | The detached worker committed. The cooperative worker checked the stop marker and rolled back. | 1 detached, 0 cooperative |
| First worker exited with a durable retry pending | A fresh detached worker replayed the retry. A fresh cooperative worker checked the stop marker and marked the retry cancelled. | 1 detached, 0 cooperative |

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

These results cover a controlled pause before `COMMIT`. They establish how the
tested worker responds when the stop is already visible at that pause point.
A concurrent stop and commit and data held by an external service need
separate experiments.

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
The scripted integration tests for all four boundaries run in GitHub Actions
with commit tracking enabled.
