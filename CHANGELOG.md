# Changelog

All notable changes to **Conductor** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.4.1] - 2026-12-27

### Added

- **Payload templates for workflow nodes**: strings of the form
  `$ref:<node>.<dotted.path>` inside a node payload are substituted at
  execution time with the value at that path in the referenced upstream
  node's stored result (dict keys and list indices supported). Resolution is
  per-execution and cached per node; failures (missing node/result/path) go
  through the normal retry/DLQ path. No schema change.

## [0.4.0] - 2026-12-23

### Added

- **Workflow DAGs** — `Workflow`/`WorkflowNode`/`WorkflowStatus` models and
  `TaskQueue.submit_workflow()`, `get_workflow()`, `list_workflows()`,
  `cancel_workflow()`. A workflow is submitted in one transaction: every node
  becomes an ordinary task row (`node_name` = node name, `task_type` =
  `handler` or the node name), dependencies are translated from node names to
  task IDs, and the existing polling/claiming machinery executes the DAG.
  Validation rejects duplicate names, unknown dependencies and full dependency
  cycles (Kahn's algorithm). Independent nodes fan out concurrently.
- **Conditional nodes** — `WorkflowNode.condition` names a registered handler
  invoked with `{workflow_id, node, inputs, payload, upstream}` after the
  node's dependencies are all satisfied. A truthy return runs the node; a falsy
  return **skips** it (marked `cancelled` with `condition '<name>' was false`,
  which satisfies dependents); a raising or unregistered condition handler
  marks the node `blocked` (propagated transitively).
- **Workflow versioning** — `(name, version)` is immutable (`TaskError` on
  duplicate submission); `TaskQueue.next_workflow_version(name)` returns the
  next free version and `list_workflow_versions(name)` returns the history
  newest-first; `submit_workflow(..., version=N)` overrides the version.
- **Dashboard workflows** — `GET /api/workflows`, `GET /api/workflows/{id}`
  (nodes, statuses, DAG edges), `POST /api/workflows/{id}/cancel`, plus React
  workflow list and detail pages with a hand-rolled SVG DAG.
- **gRPC workflow RPCs** — `SubmitWorkflow`, `GetWorkflow`, `ListWorkflows`
  and `CancelWorkflow` on the `ConductorWorker` service (stubs regenerated;
  `.pyi` updated).
- **CLI** — `conductor workflows list|show|cancel`.
- **Observability** — `conductor.workflow.submit`, `conductor.workflow.cancel`
  and `conductor.workflow.node.skip` spans; `conductor_workflows_total{status}`
  counter and `conductor_workflow_duration_seconds` histogram.
- **Schema v8** — `conductor_workflows` table plus `workflow_id`, `node_name`
  and `condition_name` on `conductor_tasks` (DLQ preserves `workflow_id`);
  `SchemaManager` migrates v6→v7→v8 idempotently on PostgreSQL while SQLite and
  MySQL ship the latest shape.
- `examples/13_workflow_dag.py` (parallel fan-out, conditional skip, versioning)
  and a cross-platform `scripts/build_frontend.ps1` alongside the bash script.

### Fixed

- `WorkflowNode.handler` now determines the task type of the generated task
  (falling back to the node name), matching the documented API.
- The worker persists derived workflow statuses (`running`/`completed`/`failed`)
  after terminal task events so `list_workflows(status=...)` and the dashboard
  are accurate; terminal statuses transition exactly once (metrics recorded
  once under concurrent workers).
- `tests/perf/test_benchmarks.py` no longer imports the Unix-only `resource`
  module at import time, so the perf suite collects and runs on Windows (uses
  `GetProcessMemoryInfo` via ctypes there).
- `Worker.get_status()` reports the **bound** gRPC port (useful with
  `grpc_port=0`) and the gRPC integration suite binds an ephemeral port, so it
  no longer fails when another process holds a fixed port.

## [0.3.1] - 2026-09-15

### Fixed

- **Exactly-once claiming (critical).** The poll query applied
  `FOR UPDATE SKIP LOCKED` to a *read-only* statement, so the row locks were
  released as soon as it ended and the task only became `processing` later,
  inside the execution path. Any worker polling in that window received the same
  rows and executed them: **2 workers × 40 tasks produced 45–78 executions**
  (up to 38 duplicate executions) on both PostgreSQL and MySQL/MariaDB, while a
  single worker always produced exactly 40. Polling now claims atomically — the
  row moves to `processing` in the same statement (PostgreSQL and SQLite, using
  a *materialised* CTE) or inside one transaction (MySQL/MariaDB, which has no
  `RETURNING`) — so two workers can never be handed the same task. The worker
  claims at most as many rows as it has free concurrency slots (over-claiming
  would hide work from other workers) and hands the claim back if its circuit
  breaker skips the task.
- **PostgreSQL ignored `LIMIT` while claiming.** With `FOR UPDATE SKIP LOCKED`
  inside an `UPDATE` subquery, PostgreSQL ignores the `LIMIT` for the rows it
  locks and updates: a claim of 10 claimed all 40 pending rows and stranded 30 of
  them in `processing`. The locking read now happens in a materialised CTE
  (`WITH claimed AS MATERIALIZED (…) … FOR UPDATE SKIP LOCKED`), which keeps the
  returned row set and the locked row set identical.
- **MySQL/MariaDB workers could stall on Python 3.11.** `MySqlPool.acquire()`
  wrapped the driver pool in `asyncio.wait_for`; when such a waiter was
  cancelled, `asyncmy`'s pool could consume the wakeup for a released connection
  and leave it in the free list unreachable, so every other waiter parked until
  its own timeout — `DatabaseError: Timed out waiting for a MySQL connection
  (30.0s)` — and the worker stopped making progress (4 out of 4 two-worker runs
  completed 0 of 40 tasks). Isolated with a Conductor-free `asyncmy` reproducer
  on CPython 3.11 (3.12 and newer are unaffected); acquisition is now retried in
  short slices until the configured `pool_timeout` budget is spent, and a fresh
  acquire picks up the stranded connection immediately.
- **Tasks stranded by a dead worker are reclaimed.** Because a claim now marks a
  row `processing` immediately, a worker killed mid-execution would have held
  that row forever. The worker returns such rows to `pending` (throttled, once
  per stale window) when the claim is older than that window *and* its owner is
  gone — no heartbeat row at all, or no heartbeat within the window. A live
  worker executing a slow task keeps its claim. Tune the window with
  `Worker(stale_claim_timeout=…)` (default: `max(3 × heartbeat interval, 30s)`).

### Added

- `QueryBuilder.claim_pending_tasks()` (atomic claim),
  `QueryBuilder.release_claim()` (hand a claimed row back) and
  `QueryBuilder.reclaim_stale_tasks()` (dead-worker recovery), plus the
  `Worker(stale_claim_timeout=…)` setting.
- Regression coverage: `TestExactlyOnceClaim` in
  `tests/integration/test_backend_matrix.py` (concurrent claims never overlap;
  two workers execute each task exactly once; released and stale claims are
  claimable again; a live owner keeps its claim) on every backend, and
  `tests/unit/test_mysql_pool.py` for the pool retry.
- Verified live beyond the test suite: 2 worker **processes** × 40 tasks against
  PostgreSQL 16 and MySQL 8.4 now finish with exactly 40 executions and no
  duplicates (previously 50–78 executions), and Python 3.11 + MySQL now completes
  40/40 in three consecutive runs (previously 0/40 in four).

## [0.3.0] - 2026-09-15

### Added

- **MySQL/MariaDB backend** — new optional extra
  (`pip install "conductor-task-queue[mysql]"`, `asyncmy` driver). Select it with
  a `mysql://user:pass@host:3306/database` DSN (or `mariadb://`); no other
  setting changes. Requires **MySQL 8.0.16+** or **MariaDB 10.6+** (`SELECT
  VERSION()` is validated at `connect()`; an older server is rejected with a
  clear `ConductorConnectionError` instead of a driver syntax error). Like
  PostgreSQL — and unlike SQLite — pending rows are claimed with
  `FOR UPDATE SKIP LOCKED`, so workers scale horizontally; timestamps are stored
  as `DATETIME(6)` in UTC, arrays (`depends_on`) as `JSON` queried with
  `JSON_CONTAINS`, and `ON DUPLICATE KEY UPDATE` replaces `ON CONFLICT` (inserts
  without `RETURNING` detect duplicates through the affected-row count). The
  schema is the current shape (**v6**) on first `connect()` — no migration.
- `conductor/db/ddl/mysql.py` — the MySQL DDL plan. Indexes are embedded as
  `KEY` clauses inside the `CREATE TABLE` statements (MySQL has no
  `CREATE INDEX IF NOT EXISTS`), and every historic migration step is an empty,
  recorded no-op because the backend ships at the latest schema version.
- CI: `mysql` job running the backend parity matrix against real servers —
  MySQL 8.0, MySQL 8.4 and MariaDB 11 (the matrix now lists MySQL alongside
  PostgreSQL and SQLite).
- Server-version guard: `SELECT VERSION()` is validated on `connect()` and a
  server older than MySQL 8.0.16 / MariaDB 10.6 is rejected with a clear
  `ConductorConnectionError` naming the detected version (previously the polling
  query failed later with a raw driver syntax error). `parse_server_version()`
  and `validate_server_version()` handle MariaDB's `5.5.5-` prefix.
- Unit tests for the MySQL dialect, DSN parsing, statement rendering, the DDL
  plan and the version guard (`tests/unit/test_mysql_ddl.py`, extended
  `tests/unit/test_dialect.py`) — they need no server, and the rendering tests
  assert that no PostgreSQL-only construct (`RETURNING`, `$n`, `ON CONFLICT`,
  `ILIKE`, `NULLS LAST`, native arrays) can reach a MySQL connection.
- **Distributed tracing (OpenTelemetry)** — new optional extra
  (`pip install "conductor-task-queue[otel]"`). Spans cover submit, batch
  submit, execute, cancel, DLQ retry/discard, blocked-dependent propagation and
  recurring fires; without the extra every call is a no-op. Enable via
  `Worker(tracing_config=...)`, `TRACING_ENABLED`/`TRACING_EXPORTER`/
  `OTEL_SERVICE_NAME`/`OTEL_EXPORTER_OTLP_ENDPOINT`/`TRACING_SAMPLE_RATIO`, or
  `conductor.observability.setup_tracing`. Requires **schema v6**.
- **Trace context across processes (schema v6)** — `traceparent TEXT` on
  `conductor_tasks` and `conductor_dead_letter`. The submitter persists a W3C
  `traceparent`; the worker extracts it, so a task executed by another process
  is a child of the span that submitted it. Preserved through DLQ retries, and
  carried over gRPC (`TaskRequest.traceparent` / `TaskResponse.traceparent`).
- **Log correlation** — `SpanContextFilter` puts `trace_id`/`span_id` on every
  conductor log record while a span is active.
- `Worker.get_status()` reports `tracing_enabled` / `tracing_exporter`.
- Backend parity test matrix (`tests/integration/test_backend_matrix.py`) —
  26 core flows run against every backend configured in
  `CONDUCTOR_TEST_DATABASE_URLS`; by default that includes a temporary SQLite
  database, so the SQLite leg needs no server. `tests/conftest.py` gained
  `truncate_all()` and a scheme-aware `db_available()`.
- CI: service-free `sqlite` job running the parity matrix against SQLite.

### Changed

- `execute()` now returns `Any` in the connection/pool protocols: PostgreSQL and
  SQLite still return a command tag, while MySQL returns an integer row count.
  Callers pass the result through `SqlDialect.normalize_rowcount()`.
- `QueryBuilder` insert/upsert methods render `RETURNING` only when the dialect
  supports it; `mark_dependents_blocked()` falls back to a locking read plus an
  update on MySQL.

### Fixed

- **`pip install conductor-task-queue` produced an unimportable package** — the
  generated gRPC stubs (`conductor/grpc/conductor_pb2.py`) import
  `google.protobuf`, but only `grpcio` was declared and `grpcio` does not pull
  that distribution in, so a clean install failed at `import conductor` with
  `ModuleNotFoundError: No module named 'google'`. Every dev and CI environment
  hid this because the `dev` extra installs `grpcio-tools` → `protobuf`.
  `protobuf>=7.35.1` (the version `conductor_pb2.py` validates at runtime) is now
  a core dependency. **0.2.0 on PyPI is affected the same way** and cannot be
  imported after a plain install. Guards added: `tests/unit/test_packaging.py`
  (every third-party import under `conductor/` must be declared as a core
  dependency or in an extra; `pyproject.toml`/`setup.py` must declare the same
  requirements; the declared protobuf floor must be ≥ the gencode version) and a
  CI `package` job that builds the artefacts and imports the wheel in bare
  virtualenvs, with and without extras.
- MySQL: `mark_dependents_blocked()` bound its parameters out of order on the
  no-`RETURNING` path (`error_message` precedes the `IN` list textually, but the
  task IDs were passed first), so the `UPDATE` matched no rows — a failed
  dependency was reported as blocked while its dependents stayed `pending`.
  Found by running the parity matrix against a live MySQL 8.4 server; the unit
  test now pins the parameter order.
- Test portability: `tests/integration/test_dlq.py` and
  `tests/integration/test_health.py` used raw PostgreSQL SQL (`$1`, `NOW()`,
  `ON CONFLICT`) in their setup and `tests/unit/test_db_connection.py` assumed
  `execute()` returns a string, so those tests failed on a MySQL DSN. They now
  go through the dialect/`QueryBuilder` and pass on every backend;
  `tests/unit/test_db_schema.py` is skipped, with a reason, on non-PostgreSQL
  backends because its assertions are PostgreSQL catalogue and migration-ladder
  specific.
- **Retries now actually run.** A failed task was marked `retrying` with a
  `scheduled_for` backoff time, but the polling query only selected
  `pending` tasks — so a retryable failure was never re-executed (it stayed
  `retrying` forever) and the DLQ was only reached via `max_retries=0`. The
  polling query now claims `status IN ('pending', 'retrying')` once
  `scheduled_for` has elapsed.
- `TaskQueue.submit_many()` is now genuinely atomic: the batch previously
  inserted through the pool one row at a time, so a mid-batch failure left
  partial data behind.
- `TaskQueue.retry_dlq_task()` no longer leaves the failed `worker_id` and error
  message on the retried task, and its re-insert branch preserves
  `route`/`priority`/`depends_on` instead of resetting them (now matches
  `DeadLetterQueue.retry_task()`).
- SQLite: liveness comparisons use millisecond-resolution `strftime`;
  `datetime('now')` truncates to whole seconds, which made sub-second
  `heartbeat_timeout` values ineffective.

## [0.2.0] - 2026-08-13

### Added

- **Task routing** — tasks are submitted with a `route` (default `"default"`);
  workers poll only the routes they subscribe to via `Worker(routes=[...])` or
  the `ROUTES` env var. `Worker(routes=None)` polls **all** routes (no filter).
- **Priority queues** — tasks carry a `priority` in the range **-100..100**
  (default `0`). The polling query orders by `priority DESC, created_at ASC`,
  so higher-priority tasks are dispatched first even when submitted later.
- **`TaskQueue.list_pending_tasks(limit, offset, route=None)`** — optional route
  filter on the pending-tasks listing.
- **DLQ routing preservation (schema v2)** — `conductor_dead_letter` now stores
  `route`/`priority`, so routed/prioritized tasks keep their routing metadata
  when retried via `DeadLetterQueue.retry_task()` (including re-inserted tasks).
  `SchemaManager` migrates existing v1 databases incrementally to v2.
- **Fail-fast validation** — `submit()`/`submit_many()` validate `priority`
  (int, -100..100) and `route` (non-empty string) up-front, raising `ValueError`
  instead of failing later at the database layer.
- **Recurring (cron) tasks** — `TaskQueue.schedule_recurring(task_type, payload,
  cron_expression, ...)` registers a cron definition; `list_recurring_tasks()`,
  `get_recurring_task()`, `pause_recurring()`, `resume_recurring()`, and
  `delete_recurring_task()` manage them.
- **`RecurringScheduler`** (`conductor/recurring/`) — a daemon that polls due
  definitions and creates one task instance per fire, advancing `next_run_at`
  to the next cron fire (UTC, skipping missed runs). Due definitions are claimed
  with `FOR UPDATE SKIP LOCKED` (safe for multiple schedulers). Can be embedded
  in a worker via `Worker(enable_scheduler=True)` / `CONDUCTOR_ENABLE_SCHEDULER`.
- **`submit_many(scheduled_for=...)`** — shared earliest-pickup time for a batch
  (previously only single `submit()` supported it).
- **Schema v3** — composite `idx_recurring_polling (enabled, next_run_at)` index
  for the scheduler's hot query; `SchemaManager` migrates v2 databases to v3.
- **New dependency** — `croniter>=1.4` for cron expression parsing.
- **Metrics** — `conductor_recurring_fired_total{task_type=...}` counter.
- **gRPC API (polyglot workers)** — a Worker can embed an async `grpc.aio`
  server (`Worker(grpc_enabled=True)` / `GRPC_ENABLED`) exposing the
  `ConductorWorker` service: `ProcessTask` (execute through a registered
  handler; optional `persist=true` records the outcome), `RegisterHandler`
  (idempotent runtime handler registration), and `GetWorkerStatus`.
- **`conductor/grpc/`** — committed generated stubs (`conductor_pb2`,
  `conductor_pb2_grpc`) plus hand-maintained `.pyi` type stubs; regenerate via
  `python scripts/generate_grpc.py`. No `protoc` needed at install.
- **Dependencies** — `grpcio>=1.60` (runtime); `grpcio-tools`, `grpc-stubs`,
  `types-protobuf` (dev).
- **Config** — `GRPC_ENABLED`, `GRPC_PORT` (default 50051),
  `GRPC_MAX_MESSAGE_SIZE` env vars; `Worker(grpc_port, grpc_enabled,
  grpc_max_message_size)`; `get_status()` reports gRPC state.
- **Examples** — `examples/8_grpc_client.py` (Python client) and
  `examples/grpc/` Go/Rust/Node reference stubs.
- **Web dashboard** — a FastAPI app (`conductor/api/`) exposes a JSON API
  (`/api/tasks`, `/api/tasks/{id}`, `/api/tasks/{id}/cancel`, `/api/workers`,
  `/api/metrics`, `/api/dlq` + retry/discard, `/api/health`) and serves a
  built React + Vite frontend (`conductor/web/`) with five screens (Tasks,
  Task details, Workers, Metrics, DLQ). Optional API-key auth
  (`CONDUCTOR_API_KEY` → `X-API-Key` header; unset = open).
- **`TaskStatus.CANCELLED` (schema v4)** — new task status for cancelled
  tasks; `TaskQueue.cancel_task()` cancels pending/retrying tasks only
  (`TaskError` otherwise); `chk_task_status` CHECK rebuilt by the v3→v4
  migration.
- **Dashboard read queries** — non-locking `QueryBuilder.select_tasks()`
  (cross-status, ILIKE search, pagination), `count_tasks()`, and
  `select_all_workers()` for the dashboard (never reuse the locked
  `select_pending_tasks` for reads).
- **`DashboardServer`** (`conductor/api/server.py`) — uvicorn-backed embeddable
  server; standalone via `conductor api [--host --port --api-key --env-file]`
  or embedded in a worker (`Worker(api_enabled=True)` /
  `CONDUCTOR_API_ENABLED` / `CONDUCTOR_API_PORT` / `CONDUCTOR_API_KEY`).
- **Committed frontend bundle** — `conductor/web/dist` is committed and
  packaged (`[tool.setuptools.package-data]`), so no Node.js is needed at
  install; regenerate with `scripts/build_frontend.sh` (CI `frontend` job
  verifies freshness).
- **Dependencies** — `fastapi>=0.110`, `uvicorn>=0.29` (runtime); `httpx`
  (dev).
- **Example** — `examples/9_web_dashboard.py` (standalone dashboard server).
- **Circuit breaker** — a per-task-type, worker-side in-memory breaker
  (`conductor/circuit_breaker/`) that tracks *consecutive* failures: after
  `threshold` failures the circuit trips `CLOSED → OPEN` and the worker
  **skips** execution of that type (tasks stay pending — no false
  failures/DLQ); after `timeout` it becomes `HALF_OPEN` and allows
  `half_open_attempts` probe executions — a probe success closes the circuit,
  all probes failing re-opens it.
- **Models** — `CircuitState` enum, `CircuitBreakerConfig` (frozen dataclass,
  validates via `CircuitBreakerError`), `CircuitBreaker` (state machine with
  injectable clock), `CircuitBreakerRegistry` (per-task-type, with overrides).
- **Worker integration** — `Worker(circuit_breaker_enabled,
  circuit_breaker_config, circuit_breaker_overrides)`; `_execute_task` skips
  open types and records success/failure; `get_status()` reports
  `circuit_breaker_enabled` and `circuit_breaker_open`.
- **Metrics** — `conductor_tasks_rejected_total{task_type=...}` counter and
  `conductor_circuit_breaker_open{task_type=...}` gauge.
- **Config** — `CONDUCTOR_CIRCUIT_BREAKER_ENABLED` / `_THRESHOLD` / `_TIMEOUT` /
  `_HALF_OPEN_ATTEMPTS` env vars; `WorkerSettings` fields; `.env.example`.
- **Example** — `examples/10_circuit_breaker.py` (breaker trip → skip →
  recovery).
- **Task dependencies & chaining** — `TaskQueue.submit(..., depends_on=[...])`
  lets a task reference prerequisite task IDs; the polling query excludes
  tasks with unmet dependencies (they stay pending) until each dependency is
  `completed`/`cancelled`.
- **`TaskStatus.BLOCKED`** — when a dependency fails, its pending dependents
  are marked `blocked` (`dependency '<id>' failed`, terminal, no retry),
  propagating **transitively** (A→B→C) from the worker's failure path.
- **Schema v5** — `depends_on TEXT[]` column on `conductor_tasks` +
  `conductor_dead_letter`, GIN index `idx_tasks_depends_on`, and `blocked`
  added to `chk_task_status`; `SchemaManager` migrates v4 databases.
- **DLQ preservation** — `depends_on` is stored on the dead-letter table and
  restored when a task is retried (schema-v2 route/priority precedent).
- **Dashboard** — task detail shows `depends_on`; `blocked` status filter +
  badge; rebuilt committed `conductor/web/dist`.
- **Example** — `examples/11_task_chaining.py` (chained execution + failure
  propagation).

## [0.1.0] - 2026-07-31

### Added

- **Core task queue** — lightweight, async-native, PostgreSQL-backed task queue with
  exactly-once semantics and idempotent processing. No Redis or external broker.
- **`TaskQueue`** (`conductor/core/queue.py`):
  - `submit()` / `submit_many()` with UUID v4 task IDs, payload, and `RetryPolicy`
  - `get_task()`, `list_pending_tasks()`, `list_completed_tasks()`, `list_failed_tasks()`
  - Retry-policy validation on submit; optional `scheduled_for`, `route`, `priority`
  - DLQ convenience methods: `list_dlq_tasks()`, `get_dlq_task()`, `retry_dlq_task()`,
    `discard_dlq_task()`, `count_dlq_tasks()`
- **`Worker`** (`conductor/core/worker.py`):
  - `@worker.task()` handler decorator with signature validation
  - Atomic task acquisition via `FOR UPDATE SKIP LOCKED`, route filtering, batch polling
  - Concurrency limiting with `asyncio.Semaphore`
  - Heartbeat loop and graceful shutdown (SIGTERM/SIGINT) with in-flight drain
  - `run_once()` for deterministic single-cycle execution; `get_status()` reporting
- **Retry logic** (`conductor/retry/` + `conductor/core/models.py`):
  - `RetryPolicy` with `max_retries`, `initial_delay`, `max_delay`
  - Exponential, linear, and fixed backoff strategies; `calculate_backoff_delay()` helper
  - Retry history in the `conductor_retries` table; `retrying` task status
- **Dead Letter Queue** (`conductor/dlq/dead_letter_queue.py`):
  - `DeadLetterQueue` with `list_tasks()`, `get_task()`, `retry_task()`, `discard_task()`
  - Discard tracking (soft-delete with reason and timestamp)
- **Observability** (`conductor/observability/`):
  - JSON structured logging with `task_id`, `task_type`, `worker_id`, `duration_ms`
  - Prometheus metrics (counters, histograms, gauges) exported over HTTP on `:8000`
  - `/health` endpoint with `healthy` / `degraded` / `unhealthy` status and DB checks
- **CLI & configuration** (`conductor/cli.py`, `conductor/config.py`):
  - `conductor worker [--handlers MODULE]` console script; `python -m conductor`
  - `WorkerSettings.from_env()` mapping all environment variables to worker options
- **Deployment**:
  - `Dockerfile` (python:3.11-slim, non-root, healthcheck), `.dockerignore`
  - `docker-compose.yml` (dev) and `docker-compose.prod.yml` (replicas, pg backup)
  - Kubernetes manifest, systemd unit, `scripts/validate_deploy.py`
- **Documentation**: README overhaul, `docs/` (installation, configuration, API
  reference, deployment, troubleshooting, index), Grafana dashboard + usage README
- **Examples**: five runnable scripts (`examples/`) covering basic queueing, email
  notifications with retry, data-processing pipelines, scheduled cleanup, and error
  handling / idempotency / DLQ recovery
- **Testing**: unit, integration, E2E, and performance suites; GitHub Actions CI
  (`test.yml`: lint + tests against PostgreSQL + Codecov + perf) and release workflow
  (`release.yml`: build, publish to PyPI, GitHub Release)
- **Packaging**: MIT license, `py.typed` marker for downstream type checking

### Fixed

- `RetryPolicy(backoff_strategy="...")` accepted the documented string form but
  crashed in `to_dict()` — the field is now normalized to the enum in
  `__post_init__`, and invalid strategies raise `RetryPolicyError`
- `SchemaManager.rollback()` to v0 kept the `conductor_version` table despite the
  "no tables" contract — it is now dropped (and recreated idempotently by
  `ensure_schema()`)
- DB unit tests failed under `pytest-asyncio` 1.x due to an event-loop scope
  mismatch — aligned via `asyncio_default_test_loop_scope = "session"` and
  session-scoped fixtures; disconnect tests now use private pools so they no longer
  corrupt the shared session fixture
- Multi-worker tests were flaky (one worker could grab the whole poll batch) — made
  deterministic by alternating `run_once()` per submitted task

### Removed

- Nothing (no breaking changes in v0.1).

[0.1.0]: https://github.com/Archangel-77/Conductor/releases/tag/v0.1.0
[0.2.0]: https://github.com/Archangel-77/Conductor/releases/tag/v0.2.0
[0.3.0]: https://github.com/Archangel-77/Conductor/releases/tag/v0.3.0
