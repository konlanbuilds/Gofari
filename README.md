# Gofari

A Postgres-backed background job queue for Go.

See [docs/PLAN.md](docs/PLAN.md) for the product scope, milestones, database
design, failure scenarios, and design review. See
[docs/DECISIONS.md](docs/DECISIONS.md) for the resolved implementation contract,
SQL semantics, API details, and configuration defaults.

Configuration is environment-based (`GOFARI_*`). Copy `.env.example` to `.env`
and load it into your shell (for example `set -a; source .env; set +a`); the
commands do not read `.env` automatically.

The demo worker uses PostgreSQL. Start the database and apply migrations
explicitly before running it:

```bash
docker compose up -d db
go run ./cmd/migrate up
go run ./cmd/worker
```

Services do not run migrations at startup.

The worker is a finite demo that submits and processes sample jobs for about
10 seconds. Milestones 1-3 are implemented, including PostgreSQL persistence
and integration coverage for idempotent submissions and queue lifecycle
operations. Milestone 4 is next: retry policy, execution timeouts, panic
recovery, and production worker shutdown/concurrency behavior. The HTTP API
remains a placeholder.
