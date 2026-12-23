"""
Data models for Conductor task queue.

All core domain objects are defined here as immutable dataclasses with
Pydantic-like validation helpers.  Every public model has full type hints.
"""

from __future__ import annotations

import json
import os
import socket
import uuid
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Optional, Union, cast

from conductor.exceptions import RetryPolicyError, TaskError

# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------


class TaskStatus(str, Enum):
    """Possible states of a task through its lifecycle."""

    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"
    CANCELLED = "cancelled"
    BLOCKED = "blocked"

    def __str__(self) -> str:
        return self.value


class WorkerStatus(str, Enum):
    """Possible states of a registered worker."""

    IDLE = "idle"
    PROCESSING = "processing"
    UNHEALTHY = "unhealthy"

    def __str__(self) -> str:
        return self.value


class BackoffStrategyType(str, Enum):
    """Supported backoff strategies for retry policies."""

    EXPONENTIAL = "exponential"
    LINEAR = "linear"
    FIXED = "fixed"

    def __str__(self) -> str:
        return self.value


class WorkflowStatus(str, Enum):
    """Possible states of a workflow (DAG of tasks) through its lifecycle."""

    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"

    def __str__(self) -> str:
        return self.value


# ---------------------------------------------------------------------------
# Dataclasses
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RetryPolicy:
    """Defines how a task should be retried on failure."""

    max_retries: int = 3
    """Maximum number of retry attempts (default 3)."""

    backoff_strategy: Union[str, BackoffStrategyType] = BackoffStrategyType.EXPONENTIAL
    """Backoff algorithm to use between retries.

    Accepts a ``BackoffStrategyType`` or its string value (e.g.
    ``"exponential"``). Normalized to the enum in ``__post_init__``.
    """

    initial_delay: float = 1.0
    """Delay before the first retry, in seconds."""

    max_delay: float = 3600.0
    """Maximum delay between retries, in seconds (capped)."""

    def __post_init__(self) -> None:
        """Normalize ``backoff_strategy`` to a ``BackoffStrategyType``.

        Accepts either the enum or its string value (e.g. ``"exponential"``),
        so the documented ``RetryPolicy(backoff_strategy="exponential")`` form
        works end-to-end.

        Raises:
            RetryPolicyError: If ``backoff_strategy`` is not a known strategy.
        """
        strategy = self.backoff_strategy
        if not isinstance(strategy, BackoffStrategyType):
            try:
                strategy = BackoffStrategyType(str(strategy))
            except ValueError as exc:
                raise RetryPolicyError(
                    f"Invalid backoff_strategy '{strategy}'. "
                    "Expected one of: exponential, linear, fixed."
                ) from exc
            object.__setattr__(self, "backoff_strategy", strategy)

    def validate(self) -> None:
        """Validate policy values.
        Raises ``RetryPolicyError`` on failure.
        """
        if self.max_retries < 0:
            raise RetryPolicyError("max_retries must be >= 0")
        if self.initial_delay <= 0:
            raise RetryPolicyError("initial_delay must be > 0")
        if self.max_delay <= 0:
            raise RetryPolicyError("max_delay must be > 0")
        if self.max_delay < self.initial_delay:
            raise RetryPolicyError("max_delay must be >= initial_delay")

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-friendly dictionary."""
        return {
            "max_retries": self.max_retries,
            # ``__post_init__`` guarantees this is a ``BackoffStrategyType``.
            "backoff_strategy": cast(BackoffStrategyType, self.backoff_strategy).value,
            "initial_delay": self.initial_delay,
            "max_delay": self.max_delay,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RetryPolicy:
        """Deserialize from a dictionary."""
        return cls(
            max_retries=data.get("max_retries", 3),
            backoff_strategy=BackoffStrategyType(data.get("backoff_strategy", "exponential")),
            initial_delay=float(data.get("initial_delay", 1.0)),
            max_delay=float(data.get("max_delay", 3600.0)),
        )


@dataclass(frozen=True)
class Task:
    """A unit of work to be processed by a worker."""

    task_id: str
    """Unique identifier (UUID v4)."""

    task_type: str
    """Logical type used to route the task to a handler."""

    payload: dict[str, Any]
    """Arbitrary JSON-serialisable data passed to the handler."""

    status: TaskStatus = TaskStatus.PENDING
    """Current lifecycle status."""

    priority: int = 0
    """Task priority (higher = more urgent).  Used in v0.2+."""

    route: str = "default"
    """Route name for selective worker polling.  Used in v0.2+."""

    depends_on: list[str] = field(default_factory=list)
    """Task IDs that must complete before this task may run."""

    retry_policy: RetryPolicy = field(default_factory=RetryPolicy)
    """Retry configuration for this task."""

    attempt: int = 0
    """Current retry attempt number."""

    max_retries: int = 3
    """Alias for quick access (matches retry_policy.max_retries)."""

    scheduled_for: Optional[datetime] = None
    """If set, the task should not be picked up before this time."""

    worker_id: Optional[str] = None
    """ID of the worker currently processing this task."""

    result: Optional[dict[str, Any]] = None
    """Output produced by the handler on success."""

    error_message: Optional[str] = None
    """Error message if the task failed."""

    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    """Timestamp when the task was created."""

    started_at: Optional[datetime] = None
    """Timestamp when a worker started processing this task."""

    completed_at: Optional[datetime] = None
    """Timestamp when the task completed (success or failure)."""

    traceparent: Optional[str] = None
    """W3C ``traceparent`` of the span that submitted the task (v0.3+)."""

    workflow_id: Optional[str] = None
    """Workflow this task belongs to, if any (v0.4+)."""

    node_name: Optional[str] = None
    """Node name within the workflow, if any (v0.4+)."""

    condition_name: Optional[str] = None
    """Condition handler gating a workflow node (v0.4+)."""

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-friendly dictionary."""
        result: dict[str, Any] = asdict(self)
        result["status"] = self.status.value
        result["retry_policy"] = self.retry_policy.to_dict()
        # Convert datetimes to ISO strings
        datetime_fields = ("scheduled_for", "created_at", "started_at", "completed_at")
        for field_name in datetime_fields:
            val = getattr(self, field_name)
            result[field_name] = val.isoformat() if val else None
        return result

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Task:
        """Deserialize from a dictionary."""
        payload = data.copy()
        payload["status"] = TaskStatus(payload.get("status", "pending"))
        payload["retry_policy"] = RetryPolicy.from_dict(payload.get("retry_policy", {}))
        # Parse datetime fields
        datetime_fields = ("scheduled_for", "created_at", "started_at", "completed_at")
        for field_name in datetime_fields:
            val = payload.get(field_name)
            if isinstance(val, str):
                payload[field_name] = datetime.fromisoformat(val)
        return cls(**payload)


@dataclass(frozen=True)
class WorkerInfo:
    """Information about a registered worker process."""

    worker_id: str
    """Unique worker identifier."""

    status: WorkerStatus = WorkerStatus.IDLE
    """Current worker status."""

    current_task_id: Optional[str] = None
    """Task ID the worker is currently processing, if any."""

    hostname: str = ""
    """Hostname of the machine running the worker."""

    pid: int = 0
    """Process ID of the worker."""

    uptime_seconds: float = 0.0
    """Seconds since the worker started."""

    tasks_processed_total: int = 0
    """Total tasks successfully processed."""

    tasks_failed_total: int = 0
    """Total tasks that failed."""

    last_heartbeat: Optional[datetime] = None
    """Timestamp of the last heartbeat received."""

    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    """Timestamp when the worker started."""

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-friendly dictionary."""
        result: dict[str, Any] = asdict(self)
        result["status"] = self.status.value
        for field_name in ("last_heartbeat", "started_at"):
            val = getattr(self, field_name)
            result[field_name] = val.isoformat() if val else None
        return result

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> WorkerInfo:
        """Deserialize from a dictionary."""
        payload = data.copy()
        payload["status"] = WorkerStatus(payload.get("status", "idle"))
        for field_name in ("last_heartbeat", "started_at"):
            val = payload.get(field_name)
            if isinstance(val, str):
                payload[field_name] = datetime.fromisoformat(val)
        return cls(**payload)


@dataclass(frozen=True)
class RetryRecord:
    """A record of a single retry attempt for a task."""

    task_id: str
    """The task that was retried."""

    attempt: int
    """Which attempt number this record corresponds to."""

    scheduled_at: datetime
    """When the retry is (or was) scheduled to execute."""

    error_message: Optional[str] = None
    """The error that triggered the retry."""

    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    """Unique record identifier."""

    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    """When this record was created."""

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-friendly dictionary."""
        result: dict[str, Any] = asdict(self)
        for field_name in ("scheduled_at", "created_at"):
            val = getattr(self, field_name)
            result[field_name] = val.isoformat() if val else None
        return result

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RetryRecord:
        """Deserialize from a dictionary."""
        payload = data.copy()
        for field_name in ("scheduled_at", "created_at"):
            val = payload.get(field_name)
            if isinstance(val, str):
                payload[field_name] = datetime.fromisoformat(val)
        return cls(**payload)


@dataclass(frozen=True)
class DLQTask:
    """A task that has exhausted its retry attempts and been moved to the
    dead-letter queue."""

    task_id: str
    """Original task ID."""

    task_type: str
    """Original task type."""

    payload: dict[str, Any]
    """Original task payload."""

    error_message: Optional[str] = None
    """Final error message that caused the DLQ move."""

    attempts: int = 0
    """Total number of attempts before exhaustion."""

    retry_policy: RetryPolicy = field(default_factory=RetryPolicy)
    """The retry policy that was applied."""

    route: str = "default"
    """Route the task was submitted to (preserved across DLQ retries)."""

    priority: int = 0
    """Priority the task was submitted with (preserved across DLQ retries)."""

    depends_on: list[str] = field(default_factory=list)
    """Task IDs the task depended on (preserved across DLQ retries)."""

    moved_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    """When the task was moved to the DLQ."""

    discarded: bool = False
    """Whether the task has been manually discarded."""

    discard_reason: Optional[str] = None
    """Reason provided when the task was discarded."""

    discarded_at: Optional[datetime] = None
    """When the task was discarded."""

    traceparent: Optional[str] = None
    """W3C ``traceparent`` of the submission that created the task."""

    workflow_id: Optional[str] = None
    """Workflow the task belonged to (preserved across DLQ retries)."""

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-friendly dictionary."""
        result: dict[str, Any] = asdict(self)
        result["retry_policy"] = self.retry_policy.to_dict()
        for field_name in ("moved_at", "discarded_at"):
            val = getattr(self, field_name)
            result[field_name] = val.isoformat() if val else None
        return result

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DLQTask:
        """Deserialize from a dictionary."""
        payload = data.copy()
        payload["retry_policy"] = RetryPolicy.from_dict(payload.get("retry_policy", {}))
        for field_name in ("moved_at", "discarded_at"):
            val = payload.get(field_name)
            if isinstance(val, str):
                payload[field_name] = datetime.fromisoformat(val)
        return cls(**payload)


@dataclass(frozen=True)
class RecurringTask:
    """A cron-driven definition that periodically creates task instances.

    Stored in the ``conductor_recurring_tasks`` table.  The scheduler polls
    definitions whose ``next_run_at`` is due, creates a ``Task`` instance,
    and advances ``next_run_at`` to the next cron fire time (UTC).
    """

    id: str
    """Unique identifier for the recurring definition."""

    task_type: str
    """Logical type of the task instances to create."""

    payload: dict[str, Any]
    """Payload copied into every generated task instance."""

    cron_expression: str
    """Standard 5-field cron expression evaluated in UTC."""

    route: str = "default"
    """Route the generated tasks are submitted to."""

    priority: int = 0
    """Priority of the generated tasks (higher runs first)."""

    retry_policy: RetryPolicy = field(default_factory=RetryPolicy)
    """Retry policy applied to generated task instances."""

    enabled: bool = True
    """Whether the scheduler should generate task instances."""

    next_run_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    """When the next instance should be created (UTC)."""

    last_run_at: Optional[datetime] = None
    """When the most recent instance was created (UTC)."""

    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    """When the definition was created."""

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-friendly dictionary."""
        result: dict[str, Any] = asdict(self)
        result["retry_policy"] = self.retry_policy.to_dict()
        for field_name in ("next_run_at", "last_run_at", "created_at"):
            val = getattr(self, field_name)
            result[field_name] = val.isoformat() if val else None
        return result

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RecurringTask:
        """Deserialize from a dictionary."""
        payload = data.copy()
        payload["retry_policy"] = RetryPolicy.from_dict(payload.get("retry_policy", {}))
        for field_name in ("next_run_at", "last_run_at", "created_at"):
            val = payload.get(field_name)
            if isinstance(val, str):
                payload[field_name] = datetime.fromisoformat(val)
        return cls(**payload)


@dataclass(frozen=True)
class WorkflowNode:
    """A single node (task) in a workflow DAG.

    Nodes are identified by ``name`` (unique within the workflow) and become
    ordinary ``Task`` rows at submission time: ``task_type`` is ``handler``
    when set, else the node name; ``depends_on`` is translated from node names
    to task IDs, and the node payload is merged with the workflow inputs.
    """

    name: str
    """Unique node name within the workflow; the default task type."""

    handler: Optional[str] = None
    """Registered handler name for the node; ``None`` falls back to ``name``."""

    payload: dict[str, Any] = field(default_factory=dict)
    """Node payload, merged with workflow inputs at submit time
    (node payload wins on key collision)."""

    depends_on: list[str] = field(default_factory=list)
    """Names of nodes that must reach a terminal-satisfied state first."""

    route: str = "default"
    """Route the generated task is submitted to."""

    priority: int = 0
    """Priority of the generated task (-100..100)."""

    condition: Optional[str] = None
    """Handler name invoked with the workflow inputs and upstream results.
    Its return value is interpreted as a boolean: truthy runs the node, falsy
    skips it (marked ``cancelled``)."""

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-friendly dictionary."""
        result: dict[str, Any] = asdict(self)
        result["depends_on"] = list(self.depends_on)
        return result

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> WorkflowNode:
        """Deserialize from a dictionary."""
        payload = data.copy()
        payload["depends_on"] = list(payload.get("depends_on", []))
        return cls(**payload)


@dataclass(frozen=True)
class Workflow:
    """A DAG of ``WorkflowNode`` entries submitted as one unit.

    Built with the mutable builder methods (``add_task`` / ``with_inputs``)
    and submitted via ``TaskQueue.submit_workflow()``.  Validation (duplicate
    names, unknown dependencies, cycles) happens at build time.
    """

    name: str
    """Workflow name; combined with ``version`` for uniqueness."""

    nodes: list[WorkflowNode] = field(default_factory=list)
    """Nodes of the DAG, in insertion order."""

    inputs: dict[str, Any] = field(default_factory=dict)
    """Workflow-level inputs merged into every node payload at submit time."""

    workflow_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    """Unique identifier (UUID v4)."""

    version: int = 1
    """Workflow version; immutable per ``(name, version)`` (Sprint 3)."""

    status: WorkflowStatus = WorkflowStatus.PENDING
    """Current lifecycle status (derived from member task statuses on read)."""

    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    """Timestamp when the workflow was created."""

    updated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    """Timestamp of the last status change."""

    # -- Builder (mutable pre-submit) --------------------------------------

    def add_task(
        self,
        name: str,
        handler: Optional[str] = None,
        *,
        payload: Optional[dict[str, Any]] = None,
        depends_on: Optional[list[str]] = None,
        route: str = "default",
        priority: int = 0,
        condition: Optional[str] = None,
    ) -> Workflow:
        """Add a node to the workflow.

        Args:
            name: Unique node name within the workflow.
            handler: Registered handler name; ``None`` uses ``name`` as the
                task type.
            payload: Node payload (merged with workflow inputs at submit).
            depends_on: Names of nodes this node depends on.
            route: Route for the generated task.
            priority: Priority for the generated task (-100..100).
            condition: Registered handler name gating execution; its return
                value is interpreted as a boolean (falsy skips the node).

        Returns:
            ``self`` for chaining.

        Raises:
            TaskError: On empty/duplicate name, unknown dependency,
                self-dependency, or invalid route/priority.
        """
        if not name or not name.strip():
            raise TaskError("Workflow node name must be a non-empty string")
        if any(node.name == name for node in self.nodes):
            raise TaskError(f"Duplicate workflow node name '{name}'")
        deps = list(depends_on or [])
        if name in deps:
            raise TaskError(f"Workflow node '{name}' depends on itself")
        if not route or not route.strip():
            raise TaskError("Workflow node route must be a non-empty string")
        if not isinstance(priority, int) or not (-100 <= priority <= 100):
            raise TaskError("Workflow node priority must be an int in -100..100")
        if condition is not None and (not isinstance(condition, str) or not condition.strip()):
            raise TaskError("Workflow node condition must be a non-empty string")
        node = WorkflowNode(
            name=name,
            handler=handler,
            payload=dict(payload or {}),
            depends_on=deps,
            route=route,
            priority=priority,
            condition=condition,
        )
        object.__setattr__(self, "nodes", [*self.nodes, node])
        return self

    def with_inputs(self, **inputs: Any) -> Workflow:
        """Merge workflow-level inputs.

        Args:
            **inputs: Keys merged into every node payload at submit time.

        Returns:
            ``self`` for chaining.
        """
        merged = dict(self.inputs)
        merged.update(inputs)
        object.__setattr__(self, "inputs", merged)
        return self

    def validate(self) -> None:
        """Validate the DAG: unknown dependencies and cycles.

        Raises:
            TaskError: If a dependency names an unknown node, or the graph
                contains a cycle (Kahn's algorithm).
        """
        names = {node.name for node in self.nodes}
        for node in self.nodes:
            for dep in node.depends_on:
                if dep not in names:
                    raise TaskError(
                        f"Workflow '{self.name}' node '{node.name}' depends on "
                        f"unknown node '{dep}'"
                    )
        # Kahn's algorithm for cycle detection.
        in_degree: dict[str, int] = {node.name: 0 for node in self.nodes}
        adjacency: dict[str, list[str]] = {node.name: [] for node in self.nodes}
        for node in self.nodes:
            for dep in node.depends_on:
                adjacency[dep].append(node.name)
                in_degree[node.name] += 1
        queue = [name for name, deg in in_degree.items() if deg == 0]
        visited = 0
        while queue:
            current = queue.pop()
            visited += 1
            for nxt in adjacency[current]:
                in_degree[nxt] -= 1
                if in_degree[nxt] == 0:
                    queue.append(nxt)
        if visited != len(self.nodes):
            cyclic = sorted(n for n, deg in in_degree.items() if deg > 0)
            raise TaskError(f"Workflow '{self.name}' contains a dependency cycle: {cyclic}")

    # -- Serialization ------------------------------------------------------

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-friendly dictionary."""
        result: dict[str, Any] = asdict(self)
        result["nodes"] = [node.to_dict() for node in self.nodes]
        result["status"] = self.status.value
        for field_name in ("created_at", "updated_at"):
            val = getattr(self, field_name)
            result[field_name] = val.isoformat() if val else None
        return result

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Workflow:
        """Deserialize from a dictionary."""
        payload = data.copy()
        payload["nodes"] = [WorkflowNode.from_dict(n) for n in payload.get("nodes", [])]
        payload["status"] = WorkflowStatus(payload.get("status", "pending"))
        for field_name in ("created_at", "updated_at"):
            val = payload.get(field_name)
            if isinstance(val, str):
                payload[field_name] = datetime.fromisoformat(val)
        return cls(**payload)


# ---------------------------------------------------------------------------
# Utility helpers
# ---------------------------------------------------------------------------


def generate_task_id() -> str:
    """Generate a unique task identifier (UUID v4)."""
    return str(uuid.uuid4())


def utc_now() -> datetime:
    """Return the current UTC datetime (timezone-aware)."""
    return datetime.now(timezone.utc)


def serialize_payload(payload: dict[str, Any]) -> str:
    """Serialize a payload dictionary to a JSON string."""
    return json.dumps(payload, default=str, ensure_ascii=False)


def deserialize_payload(data: str) -> dict[str, Any]:
    """Deserialize a JSON string back to a dictionary."""
    try:
        return cast("dict[str, Any]", json.loads(data))
    except (json.JSONDecodeError, TypeError) as exc:
        raise TaskError(f"Failed to deserialize payload: {exc}") from exc


def generate_correlation_id() -> str:
    """Generate a unique correlation ID for tracing requests."""
    return f"corr_{uuid.uuid4().hex}"


def get_hostname() -> str:
    """Return the machine hostname."""
    return socket.gethostname()


def get_pid() -> int:
    """Return the current process ID."""
    return os.getpid()


def get_worker_label() -> str:
    """Return a human-readable label combining hostname and PID.

    Useful as a default ``worker_id``.
    """
    return f"{get_hostname()}-{get_pid()}"


# ---------------------------------------------------------------------------
# Backoff strategy stubs (will be fleshed out in Sprint 4)
# ---------------------------------------------------------------------------


class ExponentialBackoff:
    """Exponential backoff: delay = initial_delay * (2 ^ attempt),
    capped at max_delay."""

    def __init__(self, initial_delay: float = 1.0, max_delay: float = 3600.0) -> None:
        self.initial_delay = initial_delay
        self.max_delay = max_delay

    def calculate_delay(self, attempt: int) -> float:
        """Return the delay in seconds for the given *attempt* number."""
        delay = self.initial_delay * float(2**attempt)
        return min(delay, self.max_delay)


class LinearBackoff:
    """Linear backoff: delay = initial_delay + (initial_delay * attempt),
    capped."""

    def __init__(self, initial_delay: float = 1.0, max_delay: float = 3600.0) -> None:
        self.initial_delay = initial_delay
        self.max_delay = max_delay

    def calculate_delay(self, attempt: int) -> float:
        """Return the delay in seconds for the given *attempt* number."""
        delay = self.initial_delay + (self.initial_delay * float(attempt))
        return min(delay, self.max_delay)


class FixedBackoff:
    """Fixed backoff: always returns the same delay."""

    def __init__(self, initial_delay: float = 1.0, max_delay: float = 3600.0) -> None:
        self.initial_delay = initial_delay
        self.max_delay = max_delay

    def calculate_delay(self, attempt: int) -> float:
        """Return the delay in seconds for the given *attempt* number."""
        _ = attempt  # unused – always return initial_delay
        return min(self.initial_delay, self.max_delay)
