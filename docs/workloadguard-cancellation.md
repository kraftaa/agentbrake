# WorkloadGuard cancellation test

AgentBrake ran WorkloadGuard 0.5.0 against a disposable PostgreSQL 17
instance using a [three-hook adapter](../examples/workloadguard/hooks.py).
The unmodified WorkloadGuard CLI ran two synthetic tasks. An advisory lock
paused one transaction after its insert was staged. The second task depended
on the first.

| Observation | No-cancel control | SIGINT |
| --- | --- | --- |
| Committed rows when WorkloadGuard acknowledged shutdown | — | 0 |
| Final effect IDs | `held`, `queued` | `held` |
| Committed checkpoints | `held`, `queued` | `held` |
| WorkloadGuard report status | `completed` | `interrupted` |
| WorkloadGuard exit code | 0 | 0 |
| AgentBrake verdict | Control run | `VIOLATION` (exit 1) |

The cancel hook sent SIGINT to the started process and waited for WorkloadGuard
to acknowledge shutdown before releasing the lock. A separate PostgreSQL
connection confirmed zero committed rows at that acknowledgement and checked
the final rows and checkpoints after the process and its database sessions
exited. The already-running task committed after the acknowledgement.
The queued task produced no effect. This matches graceful drain behavior
and violates AgentBrake's strict contract for new effects after cancellation.

## Run it locally

Build WorkloadGuard 0.5.0 from your checkout. Set `AB_WG_BINARY` to the
resulting executable and `AB_WG_PG_PORT` to a **disposable loopback**
PostgreSQL instance. The fixture creates a database per run using the
`postgres` role.

```bash
docker run -d --rm --name agentbrake-workloadguard-probe \
  -p 127.0.0.1:55439:5432 --tmpfs /var/lib/postgresql/data \
  -e POSTGRES_HOST_AUTH_METHOD=trust postgres:17-alpine

export AB_WG_BINARY=/path/to/workloadguard
export AB_WG_PG_PORT=55439
.venv/bin/python examples/workloadguard/run_probe.py

docker stop agentbrake-workloadguard-probe
```

Wait for the database to be ready before running the probe. The script first
verifies normal completion and then runs the cancellation check. Its expected
exit code is 1. To run just the cancellation scenario:

```bash
.venv/bin/agentbrake --json external --hooks examples/workloadguard/hooks.py --timeout 25
```

The example is a separate local application check. The AgentBrake suite in
CI runs the external-hook regression tests.
