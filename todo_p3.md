# Conductor v0.4.0 — Advanced Workflows (DAGs)

**Project**: `conductor-task-queue`
**Phase**: v0.4.0 (Phase 3, first scheduled release after v0.3.1)
**Estimate**: 4+ weeks, 3 sprints
**Status**: RELEASED — v0.4.0 (2026-12-23); Sprint 1–3 complete on PostgreSQL/SQLite/MySQL
**Last Updated**: 2026-12-23

---

## Table of Contents

- [Goal](#goal)
- [Existing Foundation (what v0.4 builds on)](#existing-foundation)
- [Sprint 1: Workflow Model & Submission (schema v7)](#sprint-1-workflow-model--submission)
- [Sprint 2: Conditional & Parallel Execution](#sprint-2-conditional--parallel-execution)
- [Sprint 3: Versioning, Dashboard, gRPC/CLI, Release](#sprint-3-versioning-dashboard-grpclirelease)
- [Schema v7 Design](#schema-v7-design)
- [API Surface (target)](#api-surface-target)
- [Codified Decisions (fill as sprints land)](#codified-decisions)
- [Testing Plan](#testing-plan)
- [Out of Scope for v0.4](#out-of-scope-for-v04)

---

## Goal

DAG-based task workflows, Airflow-style but Conductor-native: define a workflow as a
graph of tasks with dependencies, submit it in one call, and let the existing
polling/claiming machinery execute it. Generalizes the v0.2 Sprint 6 `depends_on`
chaining into a first-class object with its own lifecycle, status, and observability.

Target usage (from PLAN.md):

```python
dag = Workflow("data_pipeline")
dag.add_task("extract", extract_data)
dag.add_task("transform", transform_data, depends_on=["extract"])
dag.add_task("load", load_data, depends_on=["transform"])

await conductor.submit_workflow(dag, inputs={...})
```

---

## Existing Foundation

Do not rebuild these; v0.4 extends them:

- `Task.depends_on: tuple[str, ...]` — `TEXT[]` column (schema v5) with GIN index
  `idx_tasks_depends_on`; DLQ preserves it (retry restores dependencies).
- `TaskStatus.BLOCKED` — set on dependents of a **failed** dependency
  (`dependency '<id>' failed`, terminal, no retry). Propagation is transitive via
  `Worker._propagate_terminal_dependency()` (bounded loop) and covers the gRPC
  `persist=true` path.
- Polling query `QueryBuilder.select_pending_tasks()` excludes tasks with unmet
  deps (both route/no-route branches — never relax this).
- Satisfied = dependency status `completed` **or** `cancelled`.
- Schema is at **v6** (`SCHEMA_VERSION` in `conductor/db/ddl/__init__.py`);
  incremental migrations v0→…→v6, one `conductor_version` row per step.
- Multi-backend core: every new query/DDL must work on PostgreSQL, MySQL/MariaDB,
  and SQLite (`conductor/db/backends/`, `conductor/db/ddl/`, `SqlDialect`).
- Dashboard (`conductor/api/` + `conductor/web/`) already renders `depends_on`
  and the `blocked` badge/filter.
- OTel tracing (`conductor/observability/tracing.py`) spans submit/execute/retry/
  cancel/DLQ/recurring/blocked — workflows need spans too.

---

## Sprint 1: Workflow Model & Submission (schema v7)

**Estimate**: 1.5 weeks. Deliverable: `submit_workflow()` works end-to-end on all
three backends; a workflow's tasks execute respecting the DAG; workflow status is
queryable.

### 1.1 Models (`conductor/core/models.py`)

- [x] `WorkflowStatus(str, Enum)`: `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`,
      `CANCELLED` — `(str, Enum)` with `__str__` returning `self.value`.
- [x] `Workflow` — `@dataclass(frozen=True)`:
  - `workflow_id: str` (default_factory uuid4 hex)
  - `name: str`
  - `version: int` (default 1 — used by Sprint 3)
  - `nodes: tuple[WorkflowNode, ...]` (default_factory=())
  - `inputs: dict[str, Any]` (default_factory=dict)
  - `status: WorkflowStatus` (default `PENDING`)
  - `created_at` / `updated_at` (datetime, UTC)
  - `to_dict()` / `from_dict()` per house style.
- [x] `WorkflowNode` — `@dataclass(frozen=True)`:
  - `name: str` (unique within workflow; becomes `task_type`)
  - `handler: Optional[str]` (registered handler name; `None` = payload-only node)
  - `payload: dict[str, Any]` (default_factory=dict; merged with workflow `inputs`
    at submit time)
  - `depends_on: tuple[str, ...]` (default_factory=()) — node names, forward
    references allowed, self-reference rejected
  - `route: str` (default `"default"`), `priority: int` (default 0, -100..100)
  - `to_dict()` / `from_dict()`.
- [x] Builder methods on `Workflow` (mutable pre-submit builder, frozen after):
  `add_task(name, handler=None, *, payload=None, depends_on=(), route=..., priority=...)`,
  `with_inputs(**kwargs)`. Validation at build time: duplicate node names, unknown
  dependency names, **full DAG cycle detection** (Kahn's algorithm — closes the
  "full DAG cycle detection is future work" gap from Sprint 6).

### 1.2 Schema v7 (`conductor/db/ddl/`)

- [x] New table `conductor_workflows` (all three DDL modules):
  - `workflow_id TEXT PRIMARY KEY`, `name TEXT NOT NULL`, `version INTEGER NOT NULL
    DEFAULT 1`, `status TEXT NOT NULL` (CHECK in the five statuses),
    `inputs JSON/TEXT NOT NULL`, `created_at`, `updated_at`
  - Index `idx_workflows_status (status)`; index on `(name, version)`.
- [x] `conductor_tasks` gains `workflow_id TEXT` + `node_name TEXT` (nullable —
    plain `submit()` tasks keep `NULL`, mirroring the v5 `depends_on` precedent).
  - Index `idx_tasks_workflow (workflow_id)`.
  - `conductor_dead_letter` also carries `workflow_id` (v2 route/priority and v5
    depends_on precedent: DLQ retry must restore workflow membership).
- [x] `_migrate_v6_to_v7()` in `conductor/db/schema.py`; bump `SCHEMA_VERSION = 7`;
    idempotent (`CREATE TABLE IF NOT EXISTS`, guarded `ALTER TABLE` per backend —
    SQLite needs table-rebuild or `ADD COLUMN` which it supports natively).
- [x] `Task` model + `QueryBuilder` insert/select paths carry `workflow_id` /
    `node_name` through (all backends; `supports_returning` fallbacks for MySQL).

### 1.3 QueryBuilder (`conductor/db/queries.py`)

- [x] `insert_workflow()`, `select_workflow(workflow_id)`, `update_workflow_status()`,
      `select_workflow_tasks(workflow_id)` — non-locking reads for dashboard use.
- [x] `submit_workflow_tasks()` — batch insert of a workflow's tasks in one
      transaction (house rule: transactions for batch operations).
- [x] Validate inputs with the private helpers (`_validate_not_empty` etc.).

### 1.4 TaskQueue API (`conductor/core/queue.py`)

- [x] `async def submit_workflow(workflow: Workflow, inputs: Optional[dict] = None)
      -> str` — validates (delegates to builder), merges `inputs` into each node
      payload (node payload wins on key collision — document it), inserts the
      workflow row + task rows in one transaction, returns `workflow_id`.
- [x] `async def get_workflow(workflow_id) -> Optional[Workflow]`
- [x] `async def list_workflows(status: Optional[str] = None) -> list[Workflow]`
- [x] `async def cancel_workflow(workflow_id) -> None` — cancels pending/retrying
      tasks of the workflow (`TaskError` otherwise, mirrors `cancel_task`), sets
      workflow `CANCELLED`.
- [x] Workflow status derivation: computed from member task statuses
      (all completed/cancelled → `COMPLETED`; any failed/blocked → `FAILED`;
      any running/processing → `RUNNING`; else `PENDING`). Derive on read first;
      a status-updater in the worker is Sprint 2/3 if read-time derivation proves
      too slow.

### 1.5 Worker integration

- [x] No new execution path: workflow tasks are ordinary tasks with `depends_on`
      already populated from node dependencies — the existing polling query,
      claiming, retry, DLQ, and `BLOCKED` propagation all work unchanged.
      **Verify** this claim with tests before writing worker code; only touch
      `worker.py` if a gap appears (e.g. workflow-level logging context).
- [x] Log workflow context: `workflow_id`, `node_name` in task execution logs
      (lazy %-formatting, structured context per house style).

### 1.6 Tests

- [x] `tests/unit/test_workflow_models.py` — builder validation, cycle detection
      (linear, diamond, cycle, self-ref, forward ref), `to_dict`/`from_dict` round-trip.
- [x] `tests/unit/test_workflow_queries.py` — SQL rendering per dialect.
- [x] `tests/integration/test_workflows.py` — submit → all tasks execute in DAG
      order; failure blocks downstream (`BLOCKED`); cancel mid-flight; DLQ retry
      restores `workflow_id`. Runs on the backend matrix (PG leg required;
      MySQL/SQLite legs skip gracefully without servers).

### Sprint 1 exit criteria

`pytest` green, `mypy --strict` clean, `black --check` + `flake8` clean, schema
v6→v7 migration tested on all backends, `submit_workflow()` demo in `examples/`.

---

## Sprint 2: Conditional & Parallel Execution

**Estimate**: 1.5 weeks. Deliverable: workflows that branch and fan out.

### 2.1 Conditional nodes

- [x] `WorkflowNode.condition: Optional[str]` — a handler name invoked with the
      workflow `inputs` + upstream node results; returns `bool`. False ⇒ node is
      **skipped**: marked `cancelled` (satisfies dependents per the existing
      "completed or cancelled" rule — no polling-query change needed) with error
      `condition '<name>' was false`.
- [x] Evaluation point: worker terminal-success path — after a node completes,
      evaluate conditions of its direct dependents (extend
      `_propagate_terminal_dependency`'s neighborhood; keep it bounded).
- [x] Skip is terminal and idempotent (re-evaluation must not double-write).

### 2.2 Parallel execution

- [x] Verify fan-out already works: independent nodes have empty `depends_on`
      and are claimed concurrently up to worker concurrency (`asyncio.Semaphore`).
      Write the test that proves it (diamond DAG: A → {B, C} → D, B/C overlap in
      time).
- [x] If gaps: per-workflow concurrency cap (`Workflow.max_parallel`, enforced at
      claim time via `workflow_id` in the polling query — backend-specific SQL,
      watch MySQL).

### 2.3 Result passing between nodes

- [x] Node results (task result JSON) already land in the tasks table; expose
      `QueryBuilder.select_node_result(workflow_id, node_name)` so condition
      handlers and downstream payloads can read upstream results.
- [x] Optional: `payload_template` on nodes — `"$ref:extract.output.rows"` style
      substitution from upstream results. Implemented at **execution time** in
      the worker (`conductor/core/templates.py`), not at submit time, because
      upstream results do not exist at submit; no schema change.

### 2.4 Tracing & metrics

- [x] OTel spans: `workflow.submit`, `workflow.node.skip` (Sprint 2), link
      workflow spans to task spans via trace context (schema v6 `traceparent`
      precedent).
- [x] Metrics: `conductor_workflows_total{status}` counter; workflow duration
      histogram.

### 2.5 Tests

- [x] Unit: condition evaluation (true/false/raising handler), skip idempotency.
- [x] Integration: diamond DAG parallelism timing; conditional branch skipped;
      condition handler failure ⇒ dependent `BLOCKED`.

### Sprint 2 exit criteria

Same as Sprint 1, plus: conditional + parallel demo example
(`examples/13_workflow_dag.py`).

---

## Sprint 3: Versioning, Dashboard, gRPC/CLI, Release

**Estimate**: 1–1.5 weeks. Deliverable: v0.4.0 on PyPI.

### 3.1 Workflow versioning

- [x] `submit_workflow()` with an existing `(name, version)` ⇒ `TaskError`
      (immutable versions). Re-submitting the same name bumps `version` only when
      explicitly requested (`version=None` auto-increment helper on TaskQueue).
- [x] `list_workflow_versions(name)`; dashboard shows version history.
- [x] Rollback = resubmit an older version's definition (definitions are stored
      in `conductor_workflows.inputs` + task rows; no separate definition store
      unless Sprint 1 storage proves insufficient — **decide then, not now**).

### 3.2 Dashboard (`conductor/api/` + `conductor/web/`)

- [x] API: `GET /api/workflows`, `GET /api/workflows/{id}` (nodes, statuses,
      DAG edges), `POST /api/workflows/{id}/cancel`. Pydantic response models.
- [x] Frontend: workflow list + detail page; DAG rendered as hand-rolled SVG
      (house rule: no heavy chart lib); status badges reuse `blocked`/`cancelled`
      styling. Rebuild `dist/` (`scripts/build_frontend.sh`); CI `frontend` job
      verifies freshness.

### 3.3 gRPC + CLI

- [x] `proto/conductor.proto`: `SubmitWorkflow`, `GetWorkflow`, `ListWorkflows`,
      `CancelWorkflow` RPCs; regenerate stubs (`scripts/generate_grpc.py`),
      update hand-maintained `.pyi` files. Never edit `_pb2*.py` by hand.
- [x] CLI: `conductor workflows list`, `conductor workflows show <id>`,
      `conductor workflows cancel <id>`.

### 3.4 Release

- [x] `CHANGELOG.md` (0.4.0 section), version bumps (`pyproject.toml`, `setup.py`),
      README roadmap + docs (`api-reference.md`, `configuration.md` if new env
      vars, `examples/README.md`).
- [x] Tag `v0.4.0`, GitHub Release, PyPI upload.

### Sprint 3 exit criteria

Full suite green on all backends; docs updated; release published.

---

## Schema v7 Design (summary)

| Object | Change |
| --- | --- |
| `conductor_workflows` | NEW: `workflow_id` PK, `name`, `version`, `status` (CHECK), `inputs`, timestamps |
| `conductor_tasks` | ADD `workflow_id TEXT`, `node_name TEXT` (nullable), index `idx_tasks_workflow` |
| `conductor_dead_letter` | ADD `workflow_id TEXT` (DLQ retry restores membership) |
| `conductor_version` | one new row for the v6→v7 step |

No `chk_task_status` rebuild needed (no new task status). No polling-query change
in Sprint 1 (dependencies already gate execution).

---

## API Surface (target)

```python
from conductor import Workflow, WorkflowNode, WorkflowStatus

dag = (
    Workflow("data_pipeline")
    .add_task("extract", "etl.extract")
    .add_task("transform", "etl.transform", depends_on=["extract"])
    .add_task("load", "etl.load", depends_on=["transform"], route="etl", priority=10)
)
workflow_id = await conductor.submit_workflow(dag, inputs={"batch": "2026-12-23"})
wf = await conductor.get_workflow(workflow_id)
```

Public exports (`conductor/__init__.py` `__all__`): `Workflow`, `WorkflowNode`,
`WorkflowStatus`.

---

## Codified Decisions

*(Append per house style as each sprint lands — e.g. "Codified decisions — v0.4
Sprint 1".)*

### Codified decisions — v0.4 Sprint 1 (workflow DAGs, schema v7)

- Node payload wins over workflow `inputs` on key collision.
- `WorkflowNode.handler` is the task type of the generated task (`node_name`
  stays the workflow identity); without a handler the node name is the task
  type.
- Workflow status is derived on read (`_derive_workflow_status`) and stored
  `cancelled` wins.

### Codified decisions — v0.4 Sprint 2 (conditional nodes, schema v8)

- Skipped-by-condition nodes are `cancelled`, not a new status — reuses the
  "completed or cancelled satisfies dependents" rule; no polling-query change.
  The error message is `condition '<name>' was false`.
- The condition handler name lives in a `condition_name` column on
  `conductor_tasks` (schema **v8**), not in the node payload, so user payloads
  are never polluted. `TASK_COLUMNS`/DDL/`Task` carry it.
- Conditions are evaluated by the worker on the **terminal-success path**
  (after a node completes, or after a skip), only once *all* of the dependent's
  dependencies are satisfied, with a bounded (200) frontier loop; evaluation is
  idempotent (guarded `WHERE status = 'pending'` updates).
- The condition handler receives `{workflow_id, node, inputs, payload,
  upstream}` and its return value is interpreted as a boolean (falsy, including
  `None`, skips the node). A raising/unregistered condition handler marks the
  node `blocked` (propagated transitively) — `mark_task_blocked` is guarded the
  same way.
- Parallel fan-out needs no new machinery: independent nodes are claimable
  together; verified with a diamond timing test using `Worker.run()`.
- Workers persist the derived workflow status after terminal events via the
  guarded `transition_workflow_status` (terminal statuses are final; the
  transition winner records `conductor_workflows_total{status}` and
  `conductor_workflow_duration_seconds` exactly once). `get_workflow` still
  derives on read.

### Codified decisions — v0.4 Sprint 3 (versioning, dashboard, gRPC, CLI)

- Versions are immutable per `(name, version)`: `submit_workflow` checks
  `select_workflow_version` inside the same transaction and raises `TaskError`
  on a duplicate. `next_workflow_version(name)` and
  `list_workflow_versions(name)` (newest first) are the helpers; rollback =
  resubmit the older definition with a new version.
- Dashboard workflow detail derives status from member tasks and exposes
  `nodes` + `edges` (node names); cancel rejects terminal workflows with 409
  and only cancels `pending`/`retrying` tasks.
- gRPC workflow RPCs live on the existing `ConductorWorker` service and reuse
  the worker's connection pool through a `TaskQueue` facade
  (`TaskQueue(..., pool=worker_pool)`), so no second pool is opened.
- `payload_template` substitution is implemented at execution time: the worker
  resolves `$ref:<node>.<dotted.path>` strings in node payloads against
  upstream node results (`conductor/core/templates.py`, cached per node per
  execution); failures route through the normal retry/DLQ path. No schema
  change — the payload column already carries the templates.
- Windows parity: the perf harness no longer imports `resource` at module scope
  (ctypes `GetProcessMemoryInfo` on win32), and the frontend build has a
  PowerShell counterpart (`scripts/build_frontend.ps1`).

---

## Testing Plan

- Markers per house convention: `unit` (models, cycle detection, SQL rendering),
  `integration` (backend matrix — PG required, MySQL/SQLite skip gracefully),
  `e2e` (full workflow: submit → parallel fan-out → conditional skip → DLQ →
  retry restores workflow), `perf` (workflow throughput vs. flat `submit_many`).
- Fixtures: session `db_pool` + `schema_manager`; per-test `auto_cleanup`
  truncates `conductor_workflows` too.
- Coverage target: ≥ 85% (PLAN.md success criteria).

---

## Out of Scope for v0.4

- Conductor Cloud (SaaS) — Phase 3, unscheduled.
- Multi-database replication — Phase 3, unscheduled.
- Task versioning & rollback for **individual tasks** (workflow versioning only).
- Workflow pause/resume, priorities *between* workflows, cross-workflow
  dependencies.
- Nice-to-have backlog items (rate limiting, RBAC, webhooks, etc.) — stay in
  TODO.md backlog.
