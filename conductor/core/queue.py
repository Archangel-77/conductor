"""
Task queue implementation for Conductor.

Provides the public ``TaskQueue`` class for submitting, listing,
and managing tasks in the PostgreSQL-backed task queue.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any, Optional

from croniter import croniter as croniter_cls

from conductor.core.models import (
    DLQTask,
    RecurringTask,
    RetryPolicy,
    Task,
    TaskStatus,
    Workflow,
    WorkflowStatus,
    generate_task_id,
    utc_now,
)
from conductor.db.connection import DatabasePool
from conductor.db.queries import QueryBuilder
from conductor.db.schema import SchemaManager
from conductor.exceptions import TaskError
from conductor.observability import tracing
from conductor.observability.metrics import inc_tasks_submitted, inc_workflows

logger = logging.getLogger("conductor.core.queue")

# ---------------------------------------------------------------------------
# Validation helpers
# ---------------------------------------------------------------------------

PRIORITY_MIN = -100
"""Minimum allowed task priority (matches the DB CHECK constraint)."""

PRIORITY_MAX = 100
"""Maximum allowed task priority (matches the DB CHECK constraint)."""


def _validate_priority(priority: int) -> None:
    """Validate a task priority is an integer within the allowed range.

    Raises:
        ValueError: If ``priority`` is not an int or is outside
                    ``[PRIORITY_MIN, PRIORITY_MAX]``.
    """
    if isinstance(priority, bool) or not isinstance(priority, int):
        raise ValueError("priority must be an integer")
    if not (PRIORITY_MIN <= priority <= PRIORITY_MAX):
        raise ValueError(
            f"priority must be between {PRIORITY_MIN} and {PRIORITY_MAX} " f"(got {priority})"
        )


def _validate_route(route: str) -> None:
    """Validate a route name is a non-empty string.

    Raises:
        ValueError: If ``route`` is not a non-empty string.
    """
    if not isinstance(route, str) or not route.strip():
        raise ValueError("route must be a non-empty string")


def _validate_not_empty(value: Any, name: str) -> None:
    """Validate *value* is a non-empty string.

    Raises:
        ValueError: If ``value`` is not a non-empty string.
    """
    if not value or (isinstance(value, str) and not value.strip()):
        raise ValueError(f"{name} must not be empty")


def _validate_depends_on(depends_on: Optional[list[str]]) -> None:
    """Validate a ``depends_on`` list of task IDs.

    Raises:
        ValueError: If ``depends_on`` is not a list of non-empty strings
            (``None`` is allowed).
    """
    if depends_on is None:
        return
    if not isinstance(depends_on, list):
        raise ValueError("depends_on must be a list of task IDs")
    for dep in depends_on:
        if not isinstance(dep, str) or not dep.strip():
            raise ValueError("depends_on must contain only non-empty task ID strings")


class TaskQueue:
    """High-level interface for submitting and querying tasks.

    Manages a database connection pool internally and provides
    async context manager support.  All public methods are async.

    Typical usage::

        async with TaskQueue(database_url="postgresql://...") as queue:
            task_id = await queue.submit("email", {"to": "user@example.com"})
            task = await queue.get_task(task_id)
            pending = await queue.list_pending_tasks()

    The backend is selected from the DSN scheme – ``postgresql://`` (default),
    ``sqlite:///conductor.db`` (embedded, single process) or ``mysql://``.
    """

    def __init__(
        self,
        database_url: str,
        *,
        task_timeout: float = 300.0,
        max_task_age: int = 86400,
        log_level: str = "INFO",
        pool_min_size: int = 2,
        pool_max_size: int = 10,
        pool_timeout: float = 30.0,
        command_timeout: float = 60.0,
        busy_timeout: float = 5.0,
        pool: Optional[DatabasePool] = None,
    ) -> None:
        self._database_url = database_url
        # Reserved for Sprint 3 (Worker) — timeout for individual task execution
        self._task_timeout = task_timeout
        # Reserved for Sprint 3 (Worker) — max age before a pending task is dropped
        self._max_task_age = max_task_age

        # Apply log level to the conductor logger hierarchy
        logging.getLogger("conductor").setLevel(log_level.upper())

        # A shared pool (e.g. a Worker's) is reused as-is: it is already
        # connected and schema-checked, and disconnecting this queue leaves
        # the pool open for its owner.
        self._owns_pool = pool is None
        self._pool = (
            pool
            if pool is not None
            else DatabasePool(
                dsn=database_url,
                min_size=pool_min_size,
                max_size=pool_max_size,
                timeout=pool_timeout,
                command_timeout=command_timeout,
                busy_timeout=busy_timeout,
            )
        )
        self._queries: Optional[QueryBuilder] = None
        self._connected = pool is not None and pool.is_connected
        if self._connected:
            self._queries = QueryBuilder(self._pool)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def connect(self) -> None:
        """Connect to the database and ensure the schema exists."""
        if self._connected and self._queries is not None:
            return
        await self._pool.connect()
        await SchemaManager(self._pool).ensure_schema()
        self._queries = QueryBuilder(self._pool)
        self._connected = True
        logger.info(
            "TaskQueue connected to database.",
            extra={"component": "TaskQueue"},
        )

    async def disconnect(self) -> None:
        """Close the database connection (a shared pool is left open)."""
        if self._owns_pool:
            await self._pool.disconnect()
        self._connected = False
        logger.info(
            "TaskQueue disconnected.",
            extra={"component": "TaskQueue"},
        )

    @property
    def is_connected(self) -> bool:
        """``True`` if the queue is connected to the database."""
        return self._connected and self._pool.is_connected

    # ------------------------------------------------------------------
    # Async context manager
    # ------------------------------------------------------------------

    async def __aenter__(self) -> TaskQueue:
        await self.connect()
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        await self.disconnect()

    # ------------------------------------------------------------------
    # Task submission
    # ------------------------------------------------------------------

    async def submit(
        self,
        task_type: str,
        payload: dict[str, Any],
        *,
        retry_policy: Optional[RetryPolicy] = None,
        scheduled_for: Optional[datetime] = None,
        route: str = "default",
        priority: int = 0,
        depends_on: Optional[list[str]] = None,
        task_id: Optional[str] = None,
    ) -> str:
        """Submit a new task to the queue.

        Args:
            task_type: Logical type used to route the task to a handler.
            payload: Arbitrary JSON-serialisable data.
            retry_policy: Retry configuration (uses defaults if omitted).
            scheduled_for: If set, the task won't be picked up before this time.
            route: Route name for selective worker polling (v0.2).
            priority: Task priority, higher = more urgent (v0.2).
            depends_on: Task IDs that must complete (or be cancelled) before
                this task may run (v0.2).  Forward references are allowed.
            task_id: Optional explicit task ID (auto-generated if omitted).

        Returns:
            The unique task ID.

        Raises:
            ValueError: If ``task_type`` is empty, ``payload`` is not a dict,
                ``depends_on`` is malformed, or the task depends on itself.
            TaskError: If the task already exists or insertion fails.
        """
        self._require_connected()

        if not task_type or not task_type.strip():
            raise ValueError("task_type must not be empty")
        if not isinstance(payload, dict):
            raise ValueError("payload must be a dict")
        _validate_route(route)
        _validate_priority(priority)
        _validate_depends_on(depends_on)

        rp = retry_policy or RetryPolicy()
        rp.validate()

        tid = task_id or generate_task_id()
        if depends_on and tid in depends_on:
            raise ValueError("a task cannot depend on itself")

        with tracing.span(
            tracing.SPAN_SUBMIT,
            attributes={
                tracing.ATTR_TASK_TYPE: task_type,
                tracing.ATTR_TASK_ROUTE: route,
                tracing.ATTR_TASK_PRIORITY: priority,
            },
        ) as active:
            task = Task(
                task_id=tid,
                task_type=task_type,
                payload=payload,
                status=TaskStatus.PENDING,
                priority=priority,
                route=route,
                depends_on=depends_on or [],
                retry_policy=rp,
                attempt=0,
                max_retries=rp.max_retries,
                scheduled_for=scheduled_for,
                created_at=utc_now(),
                # Persist the producing trace so a worker in another process
                # can continue it (schema v6).
                traceparent=tracing.current_traceparent(),
            )

            db_dict = _task_to_db_dict(task)
            inserted_id = await self._query.insert_task(db_dict)
            tracing.set_task_attributes(active, task_id=inserted_id)

        inc_tasks_submitted(task_type)
        logger.info(
            "Task submitted: %s (%s)",
            inserted_id,
            task_type,
            extra={
                "task_id": inserted_id,
                "task_type": task_type,
            },
        )
        return inserted_id

    async def submit_many(
        self,
        tasks: list[tuple[str, dict[str, Any]]],
        *,
        retry_policy: Optional[RetryPolicy] = None,
        route: str = "default",
        priority: int = 0,
        scheduled_for: Optional[datetime] = None,
    ) -> list[str]:
        """Submit multiple tasks in a single database transaction.

        All inserts are wrapped in a database transaction for atomicity
        — if any insert fails, the entire batch is rolled back.

        Each tuple is ``(task_type, payload)``.

        Args:
            tasks: List of ``(task_type, payload)`` tuples.
            retry_policy: Shared retry config for all tasks.
            route: Shared route for all tasks.
            priority: Shared priority for all tasks.
            scheduled_for: Shared earliest pickup time for all tasks.

        Returns:
            A list of task IDs in the same order as the input.

        Raises:
            ValueError: If any ``task_type`` is empty or ``payload`` is not a dict.
            TaskError: If any task already exists or insertion fails.
        """
        self._require_connected()
        rp = retry_policy or RetryPolicy()
        rp.validate()
        now = utc_now()

        # Validate all inputs up-front before touching the DB
        for task_type, payload in tasks:
            if not task_type or not task_type.strip():
                raise ValueError("task_type must not be empty")
            if not isinstance(payload, dict):
                raise ValueError("payload must be a dict")
        _validate_route(route)
        _validate_priority(priority)

        # Build all task dicts up-front
        task_dicts: list[dict[str, Any]] = []
        for task_type, payload in tasks:
            tid = generate_task_id()
            task = Task(
                task_id=tid,
                task_type=task_type,
                payload=payload,
                status=TaskStatus.PENDING,
                priority=priority,
                route=route,
                retry_policy=rp,
                attempt=0,
                max_retries=rp.max_retries,
                scheduled_for=scheduled_for,
                created_at=now,
            )
            task_dicts.append(_task_to_db_dict(task))

        # Insert all in a single transaction for atomicity
        task_ids: list[str] = []
        # One span for the whole batch: every task shares its trace, so the
        # batch is a single unit of work in the trace view.
        with tracing.span(
            tracing.SPAN_SUBMIT_MANY,
            attributes={
                tracing.ATTR_TASK_ROUTE: route,
                tracing.ATTR_TASK_PRIORITY: priority,
            },
        ) as active:
            active.set_attribute("task.count", len(task_dicts))
            batch_traceparent = tracing.current_traceparent()
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    for db_dict in task_dicts:
                        # Insert on the acquired connection so the whole batch is
                        # one transaction (the docstring promised atomicity, but
                        # the inserts previously went through the pool one by
                        # one).
                        db_dict["traceparent"] = batch_traceparent
                        inserted_id = await self._query.insert_task(db_dict, conn=conn)
                        task_ids.append(inserted_id)
                        inc_tasks_submitted(db_dict["task_type"])
                        logger.info(
                            "Task submitted: %s (%s)",
                            inserted_id,
                            db_dict["task_type"],
                            extra={
                                "task_id": inserted_id,
                                "task_type": db_dict["task_type"],
                            },
                        )

        return task_ids

    # ------------------------------------------------------------------
    # Task queries
    # ------------------------------------------------------------------

    async def get_task(self, task_id: str) -> Optional[Task]:
        """Fetch a single task by ID.

        Args:
            task_id: The unique task identifier.

        Returns:
            A ``Task`` object or ``None`` if not found.
        """
        self._require_connected()
        row = await self._query.select_task(task_id)
        if row is None:
            return None
        return Task.from_dict(row)

    async def list_pending_tasks(
        self,
        limit: int = 10,
        offset: int = 0,
        route: Optional[str] = None,
    ) -> list[Task]:
        """List pending tasks eligible for processing.

        Orders by ``priority DESC, created_at ASC``.

        Args:
            limit: Maximum number of tasks to return.
            offset: Number of tasks to skip (for pagination).
            route: If set, only return tasks submitted to this route.

        Returns:
            A list of ``Task`` objects.

        Raises:
            ValueError: If ``route`` is set but not a non-empty string.
        """
        self._require_connected()
        if route is not None:
            _validate_route(route)
        rows = await self._query.select_pending_tasks(
            limit=limit,
            offset=offset,
            route=route,
        )
        return [Task.from_dict(r) for r in rows]

    async def list_completed_tasks(
        self,
        limit: int = 10,
        offset: int = 0,
    ) -> list[Task]:
        """List completed tasks, newest first.

        Args:
            limit: Maximum number of tasks to return.
            offset: Number of tasks to skip (for pagination).

        Returns:
            A list of ``Task`` objects.
        """
        self._require_connected()
        rows = await self._query.select_tasks_by_status(
            "completed",
            limit=limit,
            offset=offset,
        )
        return [Task.from_dict(r) for r in rows]

    async def list_failed_tasks(
        self,
        limit: int = 10,
        offset: int = 0,
    ) -> list[Task]:
        """List failed tasks, newest first.

        Args:
            limit: Maximum number of tasks to return.
            offset: Number of tasks to skip (for pagination).

        Returns:
            A list of ``Task`` objects.
        """
        self._require_connected()
        rows = await self._query.select_tasks_by_status(
            "failed",
            limit=limit,
            offset=offset,
        )
        return [Task.from_dict(r) for r in rows]

    async def count_tasks_by_status(self, status: str) -> int:
        """Count tasks with the given status.

        Args:
            status: One of ``pending``, ``processing``, ``completed``,
                    ``failed``, ``retrying``, ``cancelled``.

        Returns:
            The number of tasks in that status.
        """
        self._require_connected()
        return await self._query.count_tasks_by_status(status)

    async def cancel_task(self, task_id: str) -> None:
        """Cancel a pending or retrying task.

        Sets the task's status to ``cancelled`` so it will never be picked
        up by a worker.  Only tasks in ``pending`` or ``retrying`` can be
        cancelled.

        Args:
            task_id: The unique task identifier.

        Raises:
            TaskError: If the task does not exist or is not cancellable
                (``processing``, ``completed``, ``failed`` or ``cancelled``).
        """
        self._require_connected()
        with tracing.span(tracing.SPAN_CANCEL, attributes={tracing.ATTR_TASK_ID: task_id}):
            if not await self._query.cancel_task(task_id):
                task = await self._query.select_task(task_id)
                if task is None:
                    raise TaskError(f"Task '{task_id}' not found.")
                raise TaskError(
                    f"Task '{task_id}' cannot be cancelled from status " f"'{task['status']}'."
                )

    # ------------------------------------------------------------------
    # Dead-letter queue queries
    # ------------------------------------------------------------------

    async def list_dlq_tasks(
        self,
        limit: int = 10,
        offset: int = 0,
        include_discarded: bool = False,
    ) -> list[DLQTask]:
        """List tasks in the dead-letter queue, newest first.

        Args:
            limit: Maximum number of tasks to return.
            offset: Number of tasks to skip (for pagination).
            include_discarded: If ``True``, also include discarded tasks.

        Returns:
            A list of ``DLQTask`` objects.
        """
        self._require_connected()
        rows = await self._query.select_dlq_tasks(
            limit=limit,
            offset=offset,
            include_discarded=include_discarded,
        )
        return [DLQTask.from_dict(r) for r in rows]

    async def get_dlq_task(self, task_id: str) -> Optional[DLQTask]:
        """Fetch a single DLQ task by ID.

        Args:
            task_id: The unique task identifier.

        Returns:
            A ``DLQTask`` object or ``None`` if not found.
        """
        self._require_connected()
        row = await self._query.select_dlq_task(task_id)
        if row is None:
            return None
        return DLQTask.from_dict(row)

    async def retry_dlq_task(self, task_id: str) -> str:
        """Retry a task from the dead-letter queue.

        Removes the task from the DLQ and resets the corresponding
        ``conductor_tasks`` row to ``pending`` with ``attempt=0``.

        Args:
            task_id: The task to retry.

        Returns:
            The task ID that was retried.

        Raises:
            TaskError: If the task is not found in the DLQ.
        """
        self._require_connected()

        dlq_row = await self._query.select_dlq_task(task_id)
        if dlq_row is None:
            raise TaskError(f"Task '{task_id}' not found in the dead-letter queue.")

        now = utc_now()
        # A retry is a new execution of an old one, so the span *links* to the
        # original trace instead of nesting inside a finished span.
        link = tracing.span_link(dlq_row.get("traceparent"))
        with tracing.span(
            tracing.SPAN_DLQ_RETRY,
            attributes={tracing.ATTR_TASK_ID: task_id},
            links=[link] if link is not None else None,
        ):
            await self._query.delete_dlq_task(task_id)

            existing_task = await self._query.select_task(task_id)
            if existing_task is not None:
                await self._query.update_task_status(
                    task_id,
                    "pending",
                    worker_id=None,
                    error_message=None,
                    attempt=0,
                    scheduled_for=now,
                )
                # ``update_task_status`` skips fields passed as ``None``, so the
                # failure metadata must be cleared explicitly (this mirrors
                # ``DeadLetterQueue.retry_task``).
                await self._query.clear_task_worker_id(task_id)
                await self._query.clear_task_error_message(task_id)
            else:
                rp = RetryPolicy.from_dict(dlq_row.get("retry_policy", {}))
                task_dict: dict[str, Any] = {
                    "task_id": task_id,
                    "task_type": dlq_row["task_type"],
                    "payload": dlq_row.get("payload", {}),
                    "status": "pending",
                    "priority": dlq_row.get("priority", 0),
                    "route": dlq_row.get("route", "default"),
                    "depends_on": dlq_row.get("depends_on") or [],
                    "attempt": 0,
                    "max_retries": rp.max_retries,
                    "retry_policy": rp.to_dict(),
                    "scheduled_for": now,
                    "worker_id": None,
                    "result": None,
                    "error_message": None,
                    "created_at": now,
                    "started_at": None,
                    "completed_at": None,
                    "traceparent": dlq_row.get("traceparent"),
                    "workflow_id": dlq_row.get("workflow_id"),
                }
                await self._query.insert_task(task_dict)

        logger.info(
            "Task %s retried from DLQ.",
            task_id,
            extra={"task_id": task_id},
        )
        return task_id

    async def discard_dlq_task(
        self,
        task_id: str,
        reason: Optional[str] = None,
    ) -> None:
        """Mark a DLQ task as permanently discarded.

        Args:
            task_id: The task to discard.
            reason: Optional explanation for the discard.

        Raises:
            TaskError: If the task is not found in the DLQ.
        """
        self._require_connected()

        dlq_row = await self._query.select_dlq_task(task_id)
        if dlq_row is None:
            raise TaskError(f"Task '{task_id}' not found in the dead-letter queue.")

        with tracing.span(
            tracing.SPAN_DLQ_DISCARD,
            attributes={tracing.ATTR_TASK_ID: task_id},
        ):
            await self._query.discard_dlq_task(task_id, reason=reason)
        logger.info(
            "Task %s discarded from DLQ (reason: %s).",
            task_id,
            reason or "no reason given",
            extra={
                "task_id": task_id,
                "reason": reason,
            },
        )

    async def count_dlq_tasks(self, include_discarded: bool = False) -> int:
        """Count tasks in the dead-letter queue.

        Args:
            include_discarded: If ``True``, also count discarded tasks.

        Returns:
            The number of tasks in the DLQ.
        """
        self._require_connected()
        return await self._query.count_dlq_tasks(
            include_discarded=include_discarded,
        )

    # ------------------------------------------------------------------
    # Workflow management
    # ------------------------------------------------------------------

    async def submit_workflow(
        self,
        workflow: Workflow,
        *,
        inputs: Optional[dict[str, Any]] = None,
        version: Optional[int] = None,
    ) -> str:
        """Submit a workflow (DAG of tasks) in a single transaction.

        Each node becomes an ordinary ``Task`` row: ``task_type`` is the node
        name, node dependencies are translated from node names to task IDs,
        and the node payload is merged with the workflow inputs (node payload
        wins on key collision).  Execution then runs through the existing
        polling/claiming machinery — ``depends_on`` gates ordering.

        Versions are immutable: submitting an existing ``(name, version)``
        raises :class:`~conductor.exceptions.TaskError`.  Use
        :meth:`next_workflow_version` to pick the next free version.

        Args:
            workflow: The workflow to submit (validated: no cycles, no
                unknown dependencies).
            inputs: Optional workflow-level inputs merged into every node
                payload (merged over ``workflow.inputs``; node payload wins).
            version: Optional version override; defaults to
                ``workflow.version``.

        Returns:
            The unique workflow ID.

        Raises:
            ValueError: If ``inputs`` is not a dict or ``version`` is < 1.
            TaskError: If the DAG is invalid, the ``(name, version)`` already
                exists, or insertion fails.
        """
        self._require_connected()

        if inputs is not None and not isinstance(inputs, dict):
            raise ValueError("inputs must be a dict")
        effective_version = version if version is not None else workflow.version
        if isinstance(effective_version, bool) or not isinstance(effective_version, int):
            raise ValueError("version must be an integer")
        if effective_version < 1:
            raise ValueError("version must be >= 1")

        workflow.validate()
        merged_inputs = dict(workflow.inputs)
        if inputs:
            merged_inputs.update(inputs)

        now = utc_now()
        # Node name -> generated task ID, so dependencies can be translated.
        node_to_task_id: dict[str, str] = {node.name: generate_task_id() for node in workflow.nodes}

        with tracing.span(
            tracing.SPAN_SUBMIT_WORKFLOW,
            attributes={
                tracing.ATTR_WORKFLOW_ID: workflow.workflow_id,
                tracing.ATTR_WORKFLOW_NAME: workflow.name,
                "workflow.version": effective_version,
                "workflow.node_count": len(workflow.nodes),
            },
        ) as active:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    existing = await self._query.select_workflow_version(
                        workflow.name, effective_version, conn=conn
                    )
                    if existing is not None:
                        raise TaskError(
                            f"Workflow '{workflow.name}' version "
                            f"{effective_version} already exists"
                        )
                    await self._query.insert_workflow(
                        {
                            "workflow_id": workflow.workflow_id,
                            "name": workflow.name,
                            "version": effective_version,
                            "status": WorkflowStatus.PENDING.value,
                            "inputs": merged_inputs,
                            "created_at": now,
                            "updated_at": now,
                        },
                        conn=conn,
                    )
                    batch_traceparent = tracing.current_traceparent()
                    for node in workflow.nodes:
                        task = Task(
                            task_id=node_to_task_id[node.name],
                            task_type=node.handler or node.name,
                            payload={**merged_inputs, **node.payload},
                            status=TaskStatus.PENDING,
                            priority=node.priority,
                            route=node.route,
                            depends_on=[node_to_task_id[dep] for dep in node.depends_on],
                            created_at=now,
                            traceparent=batch_traceparent,
                            workflow_id=workflow.workflow_id,
                            node_name=node.name,
                            condition_name=node.condition,
                        )
                        await self._query.insert_task(_task_to_db_dict(task), conn=conn)
                        inc_tasks_submitted(node.name)

            tracing.set_task_attributes(active, task_id=workflow.workflow_id)

        logger.info(
            "Workflow submitted: %s (%s v%d, %d nodes)",
            workflow.workflow_id,
            workflow.name,
            effective_version,
            len(workflow.nodes),
            extra={
                "workflow_id": workflow.workflow_id,
                "workflow_name": workflow.name,
                "workflow_version": effective_version,
            },
        )
        return workflow.workflow_id

    async def get_workflow(self, workflow_id: str) -> Optional[Workflow]:
        """Fetch a workflow by ID with its status derived from member tasks.

        Args:
            workflow_id: The unique workflow identifier.

        Returns:
            A ``Workflow`` (status derived: all member tasks completed or
            cancelled → ``COMPLETED``; any failed/blocked → ``FAILED``; any
            processing/retrying → ``RUNNING``; else ``PENDING``; a stored
            ``cancelled`` status wins) or ``None``.
        """
        self._require_connected()
        row = await self._query.select_workflow(workflow_id)
        if row is None:
            return None
        workflow = Workflow.from_dict(row)
        task_rows = await self._query.select_workflow_tasks(workflow_id)
        if workflow.status == WorkflowStatus.CANCELLED:
            return workflow
        status = _derive_workflow_status(task_rows)
        object.__setattr__(workflow, "status", status)
        return workflow

    async def list_workflows(
        self,
        status: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
        *,
        name: Optional[str] = None,
    ) -> list[Workflow]:
        """List workflows, newest first, optionally filtered by status/name.

        Args:
            status: If set, only workflows in this status (stored status).
            limit: Maximum number of workflows to return.
            offset: Number of workflows to skip (for pagination).
            name: If set, only workflows with this name (all versions).

        Returns:
            A list of ``Workflow`` objects.
        """
        self._require_connected()
        rows = await self._query.select_workflows(
            status=status, limit=limit, offset=offset, name=name
        )
        return [Workflow.from_dict(r) for r in rows]

    async def list_workflow_versions(self, name: str) -> list[Workflow]:
        """List every submitted version of a workflow, newest version first.

        Args:
            name: Workflow name.

        Returns:
            The ``Workflow`` rows for *name* ordered by ``version`` descending.
        """
        self._require_connected()
        _validate_not_empty(name, "name")
        rows = await self._query.select_workflow_versions(name)
        return [Workflow.from_dict(r) for r in rows]

    async def next_workflow_version(self, name: str) -> int:
        """Return the next free version number for a workflow name.

        Args:
            name: Workflow name.

        Returns:
            ``1`` when the name has never been submitted, else the highest
            existing version plus one.
        """
        self._require_connected()
        _validate_not_empty(name, "name")
        rows = await self._query.select_workflow_versions(name)
        if not rows:
            return 1
        return max(int(r["version"]) for r in rows) + 1

    async def cancel_workflow(self, workflow_id: str) -> None:
        """Cancel all cancellable tasks of a workflow.

        Cancels ``pending``/``retrying`` member tasks (mirrors
        ``cancel_task``); tasks already in a terminal state are left alone.
        Sets the workflow status to ``cancelled`` unless it is already in a
        terminal status.

        Args:
            workflow_id: The unique workflow identifier.

        Raises:
            TaskError: If the workflow does not exist.
        """
        self._require_connected()
        row = await self._query.select_workflow(workflow_id)
        if row is None:
            raise TaskError(f"Workflow '{workflow_id}' not found.")

        with tracing.span(
            tracing.SPAN_CANCEL_WORKFLOW,
            attributes={tracing.ATTR_WORKFLOW_ID: workflow_id},
        ):
            task_rows = await self._query.select_workflow_tasks(workflow_id)
            for task_row in task_rows:
                if task_row.get("status") in ("pending", "retrying"):
                    await self._query.cancel_task(task_row["task_id"])
            transitioned = await self._query.transition_workflow_status(
                workflow_id, WorkflowStatus.CANCELLED.value
            )
            if transitioned:
                inc_workflows(WorkflowStatus.CANCELLED.value)

        logger.info(
            "Workflow cancelled: %s",
            workflow_id,
            extra={"workflow_id": workflow_id},
        )

    # ------------------------------------------------------------------
    # Recurring task management
    # ------------------------------------------------------------------

    async def schedule_recurring(
        self,
        task_type: str,
        payload: dict[str, Any],
        cron_expression: str,
        *,
        route: str = "default",
        priority: int = 0,
        retry_policy: Optional[RetryPolicy] = None,
        enabled: bool = True,
        recurring_id: Optional[str] = None,
    ) -> str:
        """Register a cron-driven recurring task definition.

        The scheduler creates one task instance per cron fire.

        Args:
            task_type: Logical type of the task instances to create.
            payload: Payload copied into every generated task.
            cron_expression: Standard 5-field cron expression (UTC).
            route: Route for generated tasks.
            priority: Priority for generated tasks (higher runs first).
            retry_policy: Retry policy applied to generated tasks.
            enabled: Whether the definition starts enabled.
            recurring_id: Optional explicit ID (auto-generated if omitted).

        Returns:
            The recurring definition ID.

        Raises:
            ValueError: On invalid ``task_type``/``payload``/``route``/
                        ``priority``/``cron_expression``.
            TaskError: If the ``recurring_id`` already exists.
        """
        self._require_connected()

        if not task_type or not task_type.strip():
            raise ValueError("task_type must not be empty")
        if not isinstance(payload, dict):
            raise ValueError("payload must be a dict")
        _validate_route(route)
        _validate_priority(priority)

        rp = retry_policy or RetryPolicy()
        rp.validate()

        rid = recurring_id or generate_task_id()
        now = utc_now()
        # Validates the cron expression (raises ValueError) and computes the
        # first future fire time in UTC.
        next_run_at = _next_cron_run(cron_expression, now)

        recurring = RecurringTask(
            id=rid,
            task_type=task_type,
            payload=payload,
            cron_expression=cron_expression,
            route=route,
            priority=priority,
            retry_policy=rp,
            enabled=enabled,
            next_run_at=next_run_at,
            created_at=now,
        )
        inserted_id = await self._query.insert_recurring_task(_recurring_to_db_dict(recurring))
        logger.info(
            "Recurring task scheduled: %s (%s) cron=%s",
            inserted_id,
            task_type,
            cron_expression,
            extra={
                "recurring_id": inserted_id,
                "task_type": task_type,
                "cron_expression": cron_expression,
            },
        )
        return inserted_id

    async def list_recurring_tasks(
        self,
        limit: int = 10,
        offset: int = 0,
    ) -> list[RecurringTask]:
        """List recurring definitions, newest first.

        Args:
            limit: Maximum number of definitions to return.
            offset: Number of definitions to skip (for pagination).

        Returns:
            A list of ``RecurringTask`` objects.
        """
        self._require_connected()
        rows = await self._query.select_recurring_tasks(limit=limit, offset=offset)
        return [RecurringTask.from_dict(r) for r in rows]

    async def get_recurring_task(self, recurring_id: str) -> Optional[RecurringTask]:
        """Fetch a single recurring definition by ID.

        Returns:
            A ``RecurringTask`` object or ``None`` if not found.
        """
        self._require_connected()
        row = await self._query.select_recurring_task(recurring_id)
        if row is None:
            return None
        return RecurringTask.from_dict(row)

    async def pause_recurring(self, recurring_id: str) -> None:
        """Disable a recurring definition so it no longer fires.

        Raises:
            TaskError: If the definition does not exist.
        """
        await self._set_recurring_enabled(recurring_id, enabled=False)

    async def resume_recurring(self, recurring_id: str) -> None:
        """Re-enable a paused recurring definition.

        Raises:
            TaskError: If the definition does not exist.
        """
        await self._set_recurring_enabled(recurring_id, enabled=True)

    async def delete_recurring_task(self, recurring_id: str) -> None:
        """Delete a recurring definition permanently.

        Raises:
            TaskError: If the definition does not exist.
        """
        self._require_connected()
        deleted = await self._query.delete_recurring_task(recurring_id)
        if not deleted:
            raise TaskError(f"Recurring task '{recurring_id}' not found.")
        logger.info(
            "Recurring task %s deleted.",
            recurring_id,
            extra={"recurring_id": recurring_id},
        )

    async def _set_recurring_enabled(self, recurring_id: str, enabled: bool) -> None:
        """Toggle a recurring definition's ``enabled`` flag."""
        self._require_connected()
        updated = await self._query.set_recurring_enabled(recurring_id, enabled)
        if not updated:
            raise TaskError(f"Recurring task '{recurring_id}' not found.")
        logger.info(
            "Recurring task %s %s.",
            recurring_id,
            "resumed" if enabled else "paused",
            extra={"recurring_id": recurring_id, "enabled": enabled},
        )

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @property
    def _query(self) -> QueryBuilder:
        """Return the ``QueryBuilder``, raising ``TaskError`` if not connected.

        Centralises the ``Optional[QueryBuilder]`` guard so callers don't
        need ``type: ignore[union-attr]`` everywhere.
        """
        if not self._connected or self._pool.is_connected is False:
            raise TaskError(
                "TaskQueue is not connected. Call connect() or use 'async with TaskQueue(...)'."
            )
        assert self._queries is not None  # guaranteed by _connected check
        return self._queries

    def _require_connected(self) -> None:
        """Raise ``TaskError`` if the queue is not connected.

        Used for early validation before expensive work (e.g., building
        a ``Task`` object).  The ``_query`` property also checks this
        on every access.
        """
        if not self._connected or self._pool.is_connected is False:
            raise TaskError(
                "TaskQueue is not connected. Call connect() or use 'async with TaskQueue(...)'."
            )

    # ------------------------------------------------------------------
    # Public helpers for test infrastructure
    # ------------------------------------------------------------------

    async def execute_raw(self, query: str, *args: Any) -> Any:
        """Execute a raw SQL statement.

        Primarily intended for test cleanup (``DELETE``, ``TRUNCATE``).
        Returns whatever the backend reports: a command tag on
        PostgreSQL/SQLite, an affected-row count on MySQL.
        """
        if not self._connected:
            raise TaskError("TaskQueue is not connected.")
        return await self._pool.execute(query, *args)

    @property
    def query_builder(self) -> QueryBuilder:  # pylint: disable=protected-access
        """Return the ``QueryBuilder`` for direct query access.

        Provides test code with direct access to query methods for
        verification purposes.

        Raises:
            TaskError: If not connected.
        """
        queries = self._queries
        if queries is None:
            raise TaskError(
                "TaskQueue is not connected. Call connect() or use 'async with TaskQueue(...)'."
            )
        return queries


# ---------------------------------------------------------------------------
# Module-level helpers
# ---------------------------------------------------------------------------


def _derive_workflow_status(task_rows: list[dict[str, Any]]) -> WorkflowStatus:
    """Derive a workflow's status from its member task rows.

    Rules (evaluated in order):

    - any ``failed``/``blocked`` task → ``FAILED``
    - any ``processing``/``retrying`` task → ``RUNNING``
    - all tasks ``completed``/``cancelled`` (and at least one task) →
      ``COMPLETED``
    - otherwise → ``PENDING``

    A workflow whose stored status is ``cancelled`` (via ``cancel_workflow``)
    stays ``CANCELLED`` even when every member task is terminal.
    """
    statuses = {row.get("status") for row in task_rows}
    if statuses & {"failed", "blocked"}:
        return WorkflowStatus.FAILED
    if statuses & {"processing", "retrying"}:
        return WorkflowStatus.RUNNING
    if task_rows and statuses <= {"completed", "cancelled"}:
        return WorkflowStatus.COMPLETED
    return WorkflowStatus.PENDING


def _task_to_db_dict(task: Task) -> dict[str, Any]:
    """Convert a ``Task`` to the dict format expected by ``QueryBuilder``.

    Keeps datetime fields as native Python ``datetime`` objects (not
    ISO strings) so they can be passed directly to asyncpg.
    """
    return {
        "task_id": task.task_id,
        "task_type": task.task_type,
        "payload": task.payload,
        "status": task.status.value,
        "priority": task.priority,
        "route": task.route,
        "depends_on": list(task.depends_on),
        "attempt": task.attempt,
        "max_retries": task.max_retries,
        "retry_policy": task.retry_policy.to_dict(),
        "scheduled_for": task.scheduled_for,
        "worker_id": task.worker_id,
        "result": task.result,
        "error_message": task.error_message,
        "created_at": task.created_at,
        "started_at": task.started_at,
        "completed_at": task.completed_at,
        "traceparent": task.traceparent,
        "workflow_id": task.workflow_id,
        "node_name": task.node_name,
        "condition_name": task.condition_name,
    }


def _recurring_to_db_dict(recurring: RecurringTask) -> dict[str, Any]:
    """Convert a ``RecurringTask`` to the dict format for ``QueryBuilder``.

    Keeps datetime fields as native Python ``datetime`` objects.
    """
    return {
        "id": recurring.id,
        "task_type": recurring.task_type,
        "payload": recurring.payload,
        "cron_expression": recurring.cron_expression,
        "route": recurring.route,
        "priority": recurring.priority,
        "retry_policy": recurring.retry_policy.to_dict(),
        "enabled": recurring.enabled,
        "next_run_at": recurring.next_run_at,
        "last_run_at": recurring.last_run_at,
        "created_at": recurring.created_at,
    }


def _next_cron_run(expression: str, after: datetime) -> datetime:
    """Return the next cron fire time strictly after *after* (UTC).

    Raises:
        ValueError: If ``expression`` is not a valid cron expression.
    """
    try:
        return croniter_cls(expression, after).get_next(datetime)
    except (ValueError, KeyError) as exc:
        raise ValueError(f"Invalid cron expression '{expression}': {exc}") from exc
