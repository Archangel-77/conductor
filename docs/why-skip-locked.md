# Why Conductor claims tasks with `FOR UPDATE SKIP LOCKED`

Conductor has no broker. Workers take tasks directly from the same database table the rest of
the application already uses — PostgreSQL, MySQL/MariaDB or SQLite. This note explains how a
task ends up owned by exactly one worker, what the database actually locks, and where the limits
are.

## The problem it solves

A queue with no broker still has to answer one question: when two workers poll the same
`pending` rows at the same moment, which one gets the task?

The obvious implementation is two statements:

1. `SELECT ... FROM conductor_tasks WHERE status = 'pending' LIMIT 10 FOR UPDATE SKIP LOCKED`
2. `UPDATE conductor_tasks SET status = 'processing' WHERE task_id IN (...)`

It looks right and it is not. `FOR UPDATE SKIP LOCKED` only holds a row lock until the end of
the statement (or transaction) that took it. If the `SELECT` runs on its own — autocommit — the
lock is gone the instant the query returns, and the second worker, which was skipping the locked
rows, sees the same `pending` rows again and claims them too.

Conductor shipped that shape up to v0.3.0 and measured the result: **2 workers × 40 tasks
produced 45–78 executions** (up to 38 duplicate executions) on PostgreSQL and on MySQL/MariaDB,
while a single worker always produced exactly 40 (`CHANGELOG.md`, v0.3.1). The fix was to make
claiming one operation that moves the row to `processing` while the lock is still held — the
shape the queue uses today.

## The claim is one statement (PostgreSQL and SQLite)

`QueryBuilder.claim_pending_tasks()` in [`conductor/db/queries.py`](../conductor/db/queries.py)
does the whole claim in one statement:

```sql
WITH claimed AS MATERIALIZED (
    SELECT t.task_id FROM conductor_tasks t
     WHERE t.status IN ('pending', 'retrying')
       AND (t.scheduled_for IS NULL OR t.scheduled_for <= NOW())
       AND <dependencies satisfied>
     ORDER BY t.priority DESC, t.created_at ASC
     LIMIT $1
     FOR UPDATE SKIP LOCKED
)
UPDATE conductor_tasks
   SET status = 'processing',
       worker_id = $2,
       started_at = NOW()
 WHERE task_id IN (SELECT task_id FROM claimed)
RETURNING *
```

Three details carry the guarantee:

- **`FOR UPDATE SKIP LOCKED`** — a worker that finds a row already locked by another in-flight
  claim skips it instead of waiting. That is what lets any number of workers poll the same table
  without queueing behind each other. A backend without row locks (SQLite) simply runs the claim
  under its single-writer lock.
- **Claim and status transition in the same statement** — the row becomes `processing` (with the
  claiming `worker_id` and `started_at`) before the lock is released. There is no window in
  which a second worker can see a row that is already spoken for.
- **`AS MATERIALIZED`** — the locking read lives in a materialised CTE, so the rows that were
  locked and the rows that are updated are the same set. Moving `FOR UPDATE SKIP LOCKED` into
  the `UPDATE`'s subquery is a trap: PostgreSQL then ignores the `LIMIT` for the rows it locks
  and updates (in testing, `LIMIT 10` claimed all 40 pending rows and stranded 30 of them in
  `processing`).

`select_pending_tasks()` still exists, but only as a read: the dashboard, `list_pending_tasks()`
and tests use it. It must never be used to claim.

## MySQL and MariaDB: the same claim in one transaction

MySQL has no `RETURNING`, so the claim takes three steps inside one transaction:

1. `SELECT t.task_id ... LIMIT %s FOR UPDATE SKIP LOCKED` locks the rows;
2. `UPDATE conductor_tasks SET status = 'processing', worker_id = %s, started_at = NOW()
   WHERE status IN ('pending', 'retrying') AND task_id IN (...)` — the status re-check means a
   row completed or cancelled in the meantime is never reported as claimed;
3. `SELECT * ... WHERE worker_id = %s AND status = 'processing' AND task_id IN (...)` returns
   the claimed rows before the transaction commits.

`FOR UPDATE SKIP LOCKED` on InnoDB needs **MySQL 8.0+** (8.0.16+ for the named `CHECK`
constraints) or **MariaDB 10.6+**; 10.5 fails the polling query and is rejected at connect time
with the detected version. A claim can also be aborted as a retryable transaction error
(deadlock, serialisation failure); it is retried up to three times with a short linear backoff
(`_CLAIM_MAX_RETRIES`, `_CLAIM_RETRY_DELAY` in `queries.py`) before the error is raised.

## SQLite: no row locks, one writer

SQLite has no row-level locking and a single writer per database file, so `FOR UPDATE SKIP
LOCKED` is a no-op there and the claim is serialised by the database write lock. That is why
SQLite is a single-process backend: exactly one worker process per database file (see
[Single-process contract](installation.md#single-process-contract)).

## Index and ordering

Eligible rows are ordered by `priority DESC, created_at ASC`, and all three schemas carry
`idx_tasks_polling (status, scheduled_for, priority DESC, created_at)` so the locking read is
index-driven rather than scanning the table.

## A task is claimed, not leased: what happens when a worker dies

Moving the row to `processing` guarantees at-most-one worker *at claim time* — it does not by
itself return the task if the worker dies mid-execution. That is a separate mechanism: workers
send heartbeats, and `reclaim_stale_tasks()` returns a `processing` row to `pending` when its
claim is older than the stale window and its owner is no longer alive (no heartbeat row, or
silent for longer than the window). A live worker running a slow task keeps its claim.

Related: the worker claims at most as many rows as it has free concurrency slots, so one worker
cannot hoard tasks it has no capacity to run, and it hands a claim back with `release_claim()`
when it decides not to run it (for example because a circuit breaker is open).

## How it is tested

`tests/integration/test_backend_matrix.py::TestExactlyOnceClaim` runs the claim from several
"workers" concurrently across the backend matrix and asserts that no task is ever handed out
twice, that the union covers every submitted task once claimed, and that a later poll finds
nothing. `test_released_claim_is_claimable_again` covers `release_claim()`.

## References

- [`conductor/db/queries.py`](../conductor/db/queries.py) — `claim_pending_tasks()`,
  `select_pending_tasks()`, `release_claim()`, `reclaim_stale_tasks()`
- [`conductor/db/backends/`](../conductor/db/backends/) — per-backend `for_update_skip_locked()`
  and `supports_returning`
- [`docs/configuration.md`](configuration.md) — backend-specific notes
- [`docs/deployment.md`](deployment.md) — running workers
- [`CHANGELOG.md`](../CHANGELOG.md) — the v0.3.1 exactly-once claim fix
