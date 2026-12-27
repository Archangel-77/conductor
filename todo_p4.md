# Conductor v0.5.0 — Webhooks, Batch Operations & Enablers

**Phase**: v0.5.0 (Phase 4, first release after v0.4.0)
**Status**: PLANNED — not started
**Backends**: PostgreSQL / MySQL / MariaDB / SQLite (all four must stay green)

Derived from the renumbered v0.4 Tracks D/E (webhook callbacks + batch
operations; tenancy/auth/quota enablers) and the TODO.md backlog. Schema
numbering continues from v8 (conditional nodes consumed v8 in v0.4).

---

## Sprint 1: Webhook Notifications (schema v9)

Deliverable: tasks and workflows can fire an HTTP callback on terminal state.

- [ ] New table `conductor_webhooks` (all three DDL modules):
  - `id TEXT PRIMARY KEY`, `event TEXT NOT NULL` (`task.completed`,
    `task.failed`, `task.dlq`, `workflow.completed`, `workflow.failed`),
  - `url TEXT NOT NULL`, `payload_template JSON/TEXT` (optional, same `$ref`
    semantics as node payloads), `secret TEXT` (HMAC signing),
  - `enabled BOOLEAN NOT NULL DEFAULT TRUE`, `created_at`.
  - Index `idx_webhooks_event (event, enabled)`.
- [ ] `TaskQueue.register_webhook(event, url, *, secret=None,
  payload_template=None)` / `list_webhooks()` / `delete_webhook(id)` /
  `pause_webhook(id)` / `resume_webhook(id)` — mirrors the recurring-task API.
- [ ] Delivery: after a terminal status write (task completed/failed/DLQ,
  workflow terminal), the worker enqueues delivery. Fire-and-forget
  `asyncio.create_task` with bounded timeout (default 10s) and 3 retries with
  exponential backoff; delivery failure never fails the task.
- [ ] Signing: `X-Conductor-Signature: sha256=<hmac>` header when a secret is
  set; body is the rendered JSON payload.
- [ ] HTTP client: `aiohttp`? No — keep zero new runtime deps: use
  `urllib.request` in a thread-free `asyncio.to_thread`? **Decide at
  implementation**: prefer `asyncio` + `urllib` via `loop.run_in_executor`
  only if no async client is acceptable; otherwise add `httpx` as an extra
  `webhooks`.
- [ ] OTel: `webhook.deliver` span with `webhook.id`, `webhook.event` attrs.
- [ ] Metrics: `conductor_webhook_deliveries_total{event,result}` counter.
- [ ] Tests: unit (rendering, signing, retry policy) + integration
  (registration, delivery against a local aiohttp test server or a stub
  transport).

### Sprint 1 exit criteria
- All backends green; webhook fires on task completion and workflow failure in
  an e2e test; signature verifiable.

---

## Sprint 2: Batch Operations

Deliverable: bulk submit/cancel with one round trip.

- [ ] `TaskQueue.submit_batch(tasks: list[Task], *, chunk_size=500)` — one
  transaction per chunk; returns list of task IDs. Validates per-task
  constraints up front (priority/route) like `submit_many`.
- [ ] `TaskQueue.cancel_batch(task_ids)` — single `UPDATE ... WHERE task_id
  IN (...)` via dialect-rendered placeholders; returns cancelled count.
- [ ] `TaskQueue.requeue_batch(task_ids)` — `failed`/`cancelled` → `pending`,
  resets attempt counter.
- [ ] gRPC: `SubmitBatch` / `CancelBatch` RPCs on the existing service;
  regenerate stubs + update `.pyi`.
- [ ] CLI: `conductor submit-batch <file.json>`, `conductor cancel-batch`.
- [ ] Tests: unit (SQL rendering per dialect) + integration (chunked submit,
  partial-cancel semantics).

### Sprint 2 exit criteria
- 1000-task batch submits in one call on all backends; cancel_batch is atomic.

---

## Sprint 3: Tenancy / Auth / Quota Enablers (schema v10)

Deliverable: multi-tenant primitives without forcing a tenant model.

- [ ] `tenant_id TEXT` nullable column on `conductor_tasks`,
  `conductor_workflows`, `conductor_dead_letter` (schema v10; nullable keeps
  single-tenant installs untouched — v5 `depends_on` precedent).
- [ ] `TaskQueue.submit(..., tenant_id=...)`; polling queries gain an
  optional tenant filter (index `idx_tasks_tenant (tenant_id, status)`).
- [ ] Quotas: `WorkerSettings.max_tasks_per_tenant` — worker skips claiming
  when a tenant has ≥ N in-flight (count query, throttled).
- [ ] API key auth for the dashboard already exists (v0.2 Sprint 4); extend
  to per-tenant keys: `X-Tenant-Key` maps to `tenant_id`.
- [ ] Docs: multi-tenancy guide in `docs/`.

### Sprint 3 exit criteria
- Two tenants never see each other's tasks; quota enforced; single-tenant
  installs unaffected.

---

## Sprint 4: Release & Docs

- [ ] Multi-region / replication: **docs only** (logical replication notes per
  backend); implementation stays unscheduled.
- [ ] CHANGELOG, api-reference, examples (`14_webhooks.py`, `15_batch.py`).
- [ ] Tag `v0.5.0`, GitHub Release, PyPI upload.

---

## Out of Scope for v0.5

- Conductor Cloud (SaaS) — unscheduled.
- Multi-database replication implementation — docs only.
- Task versioning & rollback for individual tasks.
- Rate limiting, RBAC, weighted fair queuing (backlog).