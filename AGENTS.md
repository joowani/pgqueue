# PGQueue

PGQueue is a Rust library for async and cron jobs, backed by PostgreSQL 18 or newer. It is published on crates.io.

## Layout

```text
.
├── pgqueue/
│   ├── dashboard/        # Dashboard's HTML, CSS, and JavaScript, which need no build step
│   ├── examples/         # Runnable examples, including the dashboard
│   ├── migrations/       # Migrations of the `pgqueue` schema, embedded in the crate
│   ├── src/
│   │   ├── job.rs        # Job definitions, options, and cron schedules
│   │   ├── queue.rs      # Enqueueing, notifications, and job state
│   │   ├── worker.rs     # Running of jobs, timeouts, and shutdown
│   │   ├── sweeper.rs    # Cleanup and recovery of lost jobs
│   │   ├── database.rs   # SQL queries
│   │   └── dashboard.rs  # Dashboard server and its JSON API
│   └── tests/            # Integration tests, each with its own database
├── pgqueue-macros/       # `#[pgqueue::job]` and `#[pgqueue::cron]`
└── compose.yaml          # PostgreSQL for the tests, on port 3532
```

## Design

- Jobs are async functions. Workers claim them from the `pgqueue.jobs` table with `FOR UPDATE SKIP LOCKED` and wake up
  through `LISTEN`/`NOTIFY`, so PostgreSQL is the only service that an application needs.
- Delivery is at least once. The sweeper recovers the jobs of workers that stopped, with one worker leading at a time
  through an advisory lock.
- Applications may also write to `pgqueue.jobs` with their own SQL, so the database repeats the limits that the Rust
  code checks.
- A process refuses a database whose migrations it does not know. A release that adds a migration therefore stops older
  processes from connecting, and has to be a breaking one.
- The dashboard and trace links are behind the `dashboard` and `opentelemetry` features.

## Rules

- Name migrations `0002_migration.sql`, `0003_migration.sql`, and so on. Never change one that is in a release on
  crates.io, even if that release was yanked.
- Raise the minor version for a release that adds a migration or breaks the API, while the major version is 0.
- Treat the log lines in `pgqueue/tests/log_contract_test.rs` as public API. Production alerts match them exactly, so
  changing one needs a breaking release.
- Never use the `_test` feature outside this crate's own tests.
- Update `README.md` with every change that users can see. It is also the documentation on crates.io.
- Turn on `synchronous_commit` for the database of a test that checks crash recovery. The one in `compose.yaml` trades
  durability for speed.
- Mark slow tests that need sustained load with `#[ignore]`, so that only `shell/scripts/stress` runs them.

## Commands

- `shell/scripts/test`: Run after changing Rust code, SQL, or the dashboard. `prek` runs it only before a push. It needs
  Docker, takes a filter such as `dedupe`, and fails if less than 90% of the lines are covered.
- `shell/scripts/stress`: Run after changing how jobs are claimed, finished, or recovered. `prek` runs it only before a
  push.
- `shell/scripts/check --clippy-features` and `shell/scripts/check --package`: Run after feature or packaging changes.
  `prek` runs both only before a push.
- `shell/scripts/migrate`: Run to start and set up the development database (e.g., before running an example).
- `shell/scripts/publish --check <version>`: Run to check a version before a release. `.github/workflows/publish.yml`
  publishes it.
