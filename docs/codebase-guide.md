# Gofari Codebase Learning Guide

This is a private learning guide for understanding Gofari. Read it actively:
predict first, inspect second, explain third, and verify with tests.

## 1. What Gofari is

Gofari is a PostgreSQL-backed background-job system written in Go.

The intended production flow is:

```text
API receives a job
  -> PostgreSQL stores it as queued
  -> worker claims it with a lease
  -> executor runs the task
  -> worker acknowledges success or failure
  -> API can inspect the final job
```

The repository includes both an in-memory store for unit tests and a
PostgreSQL-backed queue lifecycle. The worker claims and executes registered
tasks from PostgreSQL. The HTTP API is still a placeholder.

## 2. Package map

| Path | Responsibility |
|---|---|
| `jobs/` | Domain data: `Job`, target kinds, and statuses |
| `queue/` | Storage interface used by workers and APIs |
| `queue/memory/` | Thread-safe in-memory implementation of `queue.Store` |
| `postgres/` | PostgreSQL implementation of `queue.Store` |
| `executor/` | Executor interface, registry, classification, and test executors |
| `worker/` | Claims and executes jobs with retries, timeouts, concurrency, and shutdown |
| `internal/config/` | Loads and validates environment configuration |
| `migrations/` | Embedded Goose SQL migrations |
| `cmd/worker/` | Long-running PostgreSQL worker process |
| `cmd/api/` | API entry-point placeholder |
| `cmd/migrate/` | Migration command: `up`, `status`, `down` |
| `docs/PLAN.md` | Product scope and milestone plan |
| `docs/DECISIONS.md` | Detailed design decisions and SQL contracts |

`internal/` packages can be imported only by code inside this module. The
domain packages do not load environment variables; configuration is passed into
them by callers.

## 3. The central domain object

`jobs.Job` is the record that moves through the system. Important fields:

- `ID`: stable UUID for the job.
- `TargetKind`: currently `task` or reserved `workflow`.
- `TargetName`: executor name, such as `test_success`.
- `Payload`: generic JSON input.
- `Status`: lifecycle state.
- `Attempts`: number of claims, incremented when a worker claims.
- `MaxAttempts`: retry limit.
- `RunAt`: earliest time the job may be claimed.
- `LeaseUntil`: expiration time of the current claim.
- `LeaseToken`: unique token for the current claim.
- `WorkerID`: worker holding the current lease.
- `LastError`: most recent failure.
- `Result`: successful JSON result.

The lease token is stale-worker protection. A worker must present the current
token when acknowledging a job. If its lease expired and another worker claimed
the job, the old token is rejected.

## 4. Status lifecycle

```text
queued -> running -> succeeded
                 \-> failed
                 \-> queued       (retry)
                 \-> cancelled

queued -> cancelled
failed -> queued                   (manual retry)
```

The database migration encodes important invariants:

- only `running` jobs have lease fields;
- terminal jobs have `finished_at`;
- results exist only on successful jobs
- cancellation requests exist only on running or cancelled jobs.

## 5. Current PostgreSQL execution flow

Start at `cmd/worker/main.go`.

1. `config.Load()` reads environment variables and validates them.
2. The command opens a PostgreSQL connection pool and creates a `postgres.Store`.
3. `executor.NewRegistry()` creates a name-to-executor map and registers the
   sample `test_success` and `test_fail` executors.
4. `Worker.Run` claims jobs up to the configured concurrency and periodically
   recovers expired leases. When the queue is empty, it polls with jitter.
5. PostgreSQL atomically claims the earliest eligible queued job, increments
   attempts, and records a lease token and worker ID.
6. The runner resolves each target and executes it with a timeout while a
   heartbeat renews the lease and observes cancellation.
7. Success acknowledges a validated JSON result. Permanent failures become
   terminal; retryable failures are rescheduled with capped exponential
   backoff and full jitter.
8. SIGINT/SIGTERM stops new claims. The worker drains in-flight jobs during the
   grace period, then cancels remaining executor contexts and finalizes those
   attempts.

The worker registry stores executors, not workers. A worker is a polling runner;
an executor is the task implementation. `queue/memory` provides matching
lease-and-retry behavior for tests.

## 6. Read each implementation block

### `jobs/status.go`

This file defines `Status` as a named string type. Named types prevent every
string in the program from being treated as a valid job status. The constants
are the allowed lifecycle values.

Question: why is `StatusRunning` safer than passing `"running"` throughout the
code?

### `queue/store.go`

`Store` is the abstraction boundary. The worker depends on this interface, not
on a map or PostgreSQL directly. That allows the memory store to act as a test
double and the PostgreSQL store to provide durable storage.

Each method receives `context.Context` so callers can cancel work and enforce
deadlines. Methods that modify a claimed job receive both its ID and lease
token.

Question: what bug could occur if acknowledgement accepted only a job ID?

### `queue/memory/memory.go`

`Store` contains:

```go
mu   sync.Mutex
jobs map[uuid.UUID]jobs.Job
```

Every map access is protected by `mu`. `Enqueue` normalizes defaults. `Claim`
scans for an eligible queued job and selects deterministically by `RunAt`,
`CreatedAt`, then UUID. It holds the lock while selecting and updating, so two
memory workers cannot claim the same job simultaneously.

`AcknowledgeSuccess` and `AcknowledgeFailure` verify that the job is running and
that the supplied lease token matches. `CancelRequested` immediately cancels a
queued job but only records a request for a running job.

Question: why must a running job be requested for cancellation instead of being
marked cancelled immediately?

### `executor/executor.go`

`Executor` has one method:

```go
Execute(ctx context.Context, job jobs.Job) (json.RawMessage, error)
```

The executor receives context for cooperative cancellation and the complete job
for identity, payload, and attempt information. `TestSuccess` and `TestFail` are
deterministic learning executors.

### `executor/registry.go`

`Registry` maps task names to executor implementations. `Register` rejects empty
names, nil executors, and duplicate names. `Resolve` returns the implementation
for a target name.

Question: why should registration fail on duplicates instead of silently
replacing the old executor?

### `worker/worker.go`

`ProcessOne` is the smallest complete worker operation:

```text
claim -> validate target -> resolve executor -> execute with heartbeat -> acknowledge
```

Workflow targets, missing registries, unknown tasks, invalid results, and
permanent executor errors fail permanently. Other executor errors, panics, and
execution timeouts are retryable unless attempts are exhausted. `Run` manages
bounded concurrent claims, recovery, polling, and graceful shutdown.

### `internal/config/config.go`

`Load` converts environment strings into typed values. `Validate` rejects
missing or unsafe values. The worker uses concurrency, polling, lease, ID, and
database settings.

Worker and database configuration includes:

```text
GOFARI_DATABASE_URL
GOFARI_API_ADDR
GOFARI_WORKER_CONCURRENCY
GOFARI_WORKER_POLL_INTERVAL
GOFARI_WORKER_LEASE_DURATION
GOFARI_WORKER_LEASE_HEARTBEAT
GOFARI_WORKER_EXECUTION_TIMEOUT
GOFARI_WORKER_RECOVERY_INTERVAL
GOFARI_WORKER_RECOVERY_BATCH
GOFARI_WORKER_SHUTDOWN_TIMEOUT
GOFARI_WORKER_ID
GOFARI_RETRY_BASE_DELAY
GOFARI_RETRY_MAX_DELAY
GOFARI_JOB_MAX_RESULT_BYTES
GOFARI_DB_MAX_CONNS
GOFARI_DB_MIN_CONNS
```

### `postgres/store.go`

`postgres.Store` wraps a `pgxpool.Pool`. `Enqueue` starts a transaction,
inserts a JSONB payload, and uses a partial unique index for idempotency.

If the insert succeeds, the new job is returned. If the insert conflicts on an
idempotency key, the existing row is selected. Equal JSON payload and version
means replay; different payload or version returns `queue.ErrConflict`.

The store implements enqueue, retrieval, listing, atomic claiming, lease
heartbeats, guarded success/failure acknowledgement, cancellation, expired-lease
recovery, and manual retry. Retry delays are applied relative to PostgreSQL's
clock.

### `migrations/001_init.sql`

Goose reads the `-- +goose Up` and `-- +goose Down` sections. The migration
creates the `jobs` table, constraints, and indexes. `migrations/embed.go` makes
the SQL available inside the compiled binary.

### `cmd/migrate/main.go`

This command loads configuration, opens a PostgreSQL `database/sql` connection
through pgx's stdlib adapter, sets Goose's embedded filesystem, and runs:

```text
go run ./cmd/migrate up
go run ./cmd/migrate status
go run ./cmd/migrate down
```

Services should not migrate automatically at startup.

## 7. How the current program is used

The worker uses PostgreSQL and runs until SIGINT/SIGTERM. Load the environment,
start PostgreSQL, apply migrations, then start the worker:

```bash
set -a
source .env
set +a
docker compose up -d db
go run ./cmd/migrate up
go run ./cmd/worker
```

The worker registers `test_success` and `test_fail` and waits if no eligible
jobs exist. It does not enqueue demo jobs; producers can enqueue through
`postgres.Store` until the HTTP API is implemented.

The API command currently only validates configuration and prints a placeholder
message.

## 8. Learning workflow

Use the toolkit loop:

```text
retrieve -> read -> predict -> implement -> test -> explain -> review
```

Suggested commands in this repository:

- `/read`: trace one function, one branch, or one job through the code.
- `/explain`: teach back leases, interfaces, contexts, or transactions.
- `/test`: design tests before changing queue or API behavior.
- `/debug`: diagnose a failing test from expected vs actual behavior.
- `/arch`: design the API or worker shutdown sequence.
- `/api`: learn pgx, pgxpool, or Goose through purpose and failure modes.
- `/code-review`: review a change after you identify your own weakest part.
- `/retrieve`: revisit concepts from `learning/`.

Disable inline completions while learning. Try an answer before requesting a
hint. Keep durable discoveries in:

- `learning/concepts.md`
- `learning/mistakes.md`
- `learning/questions.md`
- `learning/review.md`

## 9. Guided questions

Answer these without looking at the implementation first:

1. Why does `queue.Store` improve testability?
2. What is the difference between a worker and an executor?
3. Why is `RunAt` checked during claim?
4. Why is `Attempts` incremented during claim rather than failure?
5. What race does the lease token prevent?
6. Why can a running job not be cancelled by changing only its status?
7. Why does enqueue use a transaction for idempotency replay?
8. Why is JSON semantic equality preferable to raw byte equality?
9. What happens if two workers call `Claim` at the same time?
10. Which major service component is still a placeholder after Milestone 4?

## 10. Exercises

### Exercise A: trace a successful memory job

Set a breakpoint or add temporary logs to follow:

```text
Enqueue -> Claim -> Resolve -> Execute -> AcknowledgeSuccess
```

Record the values of `Status`, `Attempts`, `LeaseToken`, `WorkerID`, and
`FinishedAt` after each step.

### Exercise B: stale acknowledgement

Claim a job, replace its lease token with a random UUID, and call
`AcknowledgeSuccess`. Predict the error before running the test.

### Exercise C: idempotency

Submit two PostgreSQL jobs with the same target and idempotency key. Try the
same payload first, then a different payload. Predict the result and status
code mapping before implementing an API.

### Exercise D: PostgreSQL claim design

Explain how `FOR UPDATE SKIP LOCKED` lets multiple workers claim different jobs
without waiting on each other. Then compare the SQL in
`docs/DECISIONS.md` with `postgres.Store.Claim` and the concurrent-claimer test.

## 11. Current implementation gaps

The next major work is:

1. HTTP API routes, validation, and request IDs.
2. API/worker health, readiness, and metrics endpoints.
3. Operational concerns deferred in `docs/PLAN.md` and `docs/DECISIONS.md`.

Use `docs/PLAN.md` for milestone acceptance criteria and
`docs/DECISIONS.md` as the authoritative behavioral contract.
