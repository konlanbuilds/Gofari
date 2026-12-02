# Gofari

A Postgres-backed background job queue for Go.

See [docs/PLAN.md](docs/PLAN.md) for the product scope, milestones, database
design, failure scenarios, and design review. See
[docs/DECISIONS.md](docs/DECISIONS.md) for the resolved implementation contract,
SQL semantics, API details, and configuration defaults.

Configuration is environment-based (`GOFARI_*`). Copy `.env.example` to `.env`
and load it into your shell (for example `set -a; source .env; set +a`); the
commands do not read `.env` automatically.

The worker uses PostgreSQL. Start the database and apply migrations explicitly
before running it:

```bash
docker compose up -d db
go run ./cmd/migrate up
go run ./cmd/worker
```

Services do not run migrations at startup. The worker runs until interrupted
(Ctrl+C or SIGTERM), processes registered `test_success` and `test_fail` tasks,
and waits if the queue is empty. Enqueue jobs through the queue store until the
HTTP API is implemented.

Milestones 1-4 are implemented, including PostgreSQL persistence, retries,
execution timeouts, panic recovery, bounded concurrency, and graceful shutdown.
The HTTP API remains a placeholder.
