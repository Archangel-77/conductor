"""
Unit tests for the dashboard FastAPI app (``conductor.api.app.create_app``).

Uses ``fastapi.testclient.TestClient`` with faked queries, health checker,
and DLQ — no database required.
"""

# pylint: disable=missing-class-docstring,missing-function-docstring
# pylint: disable=unused-argument,redefined-outer-name

from __future__ import annotations

from typing import Any, Optional

import pytest
from fastapi.testclient import TestClient

from conductor.api.app import create_app
from conductor.exceptions import TaskError
from conductor.observability.health import HealthResult, HealthStatus

VALID_STATUSES = {
    "pending",
    "processing",
    "completed",
    "failed",
    "retrying",
    "cancelled",
    "blocked",
}


# ===================================================================
# Fakes
# ===================================================================


def task_dict(task_id: str, status: str = "pending") -> dict[str, Any]:
    """Build a minimal task dict shaped like a DB row."""
    return {
        "task_id": task_id,
        "task_type": "test",
        "payload": {"k": "v"},
        "status": status,
        "priority": 0,
        "route": "default",
        "attempt": 0,
        "max_retries": 3,
        "retry_policy": {},
        "scheduled_for": None,
        "worker_id": None,
        "result": None,
        "error_message": None,
        "created_at": "2026-01-01T00:00:00+00:00",
        "started_at": None,
        "completed_at": None,
    }


class FakeQueries:
    """In-memory stand-in for ``QueryBuilder``."""

    def __init__(self) -> None:
        self.tasks: list[dict[str, Any]] = []
        self.workers: list[dict[str, Any]] = []
        self.dlq: list[dict[str, Any]] = []
        self.retries: list[dict[str, Any]] = []
        self.workflows: list[dict[str, Any]] = []
        self.workflow_tasks: dict[str, list[dict[str, Any]]] = {}
        self.transitions: list[tuple[str, str]] = []
        self.select_tasks_calls: list[tuple[Any, ...]] = []
        self.select_workflows_calls: list[tuple[Any, ...]] = []

    async def select_tasks(
        self,
        limit: int,
        offset: int,
        *,
        status: Optional[str] = None,
        route: Optional[str] = None,
        task_type: Optional[str] = None,
        search: Optional[str] = None,
    ) -> list[dict[str, Any]]:
        self.select_tasks_calls.append((limit, offset, status, route, task_type, search))
        if status is not None and status not in VALID_STATUSES:
            raise ValueError(f"Invalid task status '{status}'.")
        return self.tasks

    async def count_tasks(
        self,
        *,
        status: Optional[str] = None,
        route: Optional[str] = None,
        task_type: Optional[str] = None,
        search: Optional[str] = None,
    ) -> int:
        return len(self.tasks)

    async def select_task(self, task_id: str) -> Optional[dict[str, Any]]:
        for task in self.tasks:
            if task["task_id"] == task_id:
                return task
        return None

    async def select_retries_for_task(self, task_id: str) -> list[dict[str, Any]]:
        return self.retries

    async def cancel_task(self, task_id: str) -> bool:
        for task in self.tasks:
            if task["task_id"] == task_id and task["status"] in ("pending", "retrying"):
                task["status"] = "cancelled"
                return True
        for tasks in self.workflow_tasks.values():
            for task in tasks:
                if task["task_id"] == task_id and task["status"] in ("pending", "retrying"):
                    task["status"] = "cancelled"
                    return True
        return False

    async def select_all_workers(self, limit: int, offset: int) -> list[dict[str, Any]]:
        return self.workers

    async def select_dlq_tasks(
        self,
        limit: int,
        offset: int,
        include_discarded: bool = False,
    ) -> list[dict[str, Any]]:
        return self.dlq

    async def select_workflows(
        self,
        status: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
        *,
        name: Optional[str] = None,
    ) -> list[dict[str, Any]]:
        self.select_workflows_calls.append((status, limit, offset, name))
        if status is not None and status not in {
            "pending",
            "running",
            "completed",
            "failed",
            "cancelled",
        }:
            raise ValueError(f"Invalid workflow status '{status}'.")
        items = list(self.workflows)
        if status is not None:
            items = [w for w in items if w["status"] == status]
        if name is not None:
            items = [w for w in items if w["name"] == name]
        return items

    async def select_workflow(self, workflow_id: str) -> Optional[dict[str, Any]]:
        for workflow in self.workflows:
            if workflow["workflow_id"] == workflow_id:
                return workflow
        return None

    async def select_workflow_tasks(self, workflow_id: str) -> list[dict[str, Any]]:
        return self.workflow_tasks.get(workflow_id, [])

    async def transition_workflow_status(
        self,
        workflow_id: str,
        status: str,
    ) -> bool:
        self.transitions.append((workflow_id, status))
        for workflow in self.workflows:
            if workflow["workflow_id"] != workflow_id:
                continue
            if workflow["status"] in ("completed", "failed", "cancelled"):
                return False
            workflow["status"] = status
            return True
        return False


class FakeHealthChecker:
    """Stand-in for ``HealthChecker``."""

    def __init__(self) -> None:
        self.result = HealthResult(
            status=HealthStatus.HEALTHY,
            database="connected",
            pending_tasks=1,
            dead_letter_queue=2,
            workers_active=3,
            uptime_seconds=4.0,
        )

    async def check(self) -> HealthResult:
        return self.result


class FakeDLQ:
    """Stand-in for ``DeadLetterQueue``."""

    def __init__(self) -> None:
        self.known: set[str] = set()
        self.retried: list[str] = []
        self.discarded: list[str] = []

    async def retry_task(self, task_id: str) -> str:
        if task_id not in self.known:
            raise TaskError(f"Task '{task_id}' not found in the dead-letter queue.")
        self.retried.append(task_id)
        return task_id

    async def discard_task(self, task_id: str, reason: Optional[str] = None) -> None:
        if task_id not in self.known:
            raise TaskError(f"Task '{task_id}' not found in the dead-letter queue.")
        self.discarded.append(task_id)


# ===================================================================
# Fixtures
# ===================================================================


@pytest.fixture
def queries() -> FakeQueries:
    return FakeQueries()


@pytest.fixture
def health_checker() -> FakeHealthChecker:
    return FakeHealthChecker()


@pytest.fixture
def dlq() -> FakeDLQ:
    return FakeDLQ()


@pytest.fixture
def client(queries: FakeQueries, health_checker: FakeHealthChecker, dlq: FakeDLQ) -> TestClient:
    """Client against an open (no API key) dashboard app."""
    app = create_app(
        queries=queries,  # type: ignore[arg-type]
        health_checker=health_checker,  # type: ignore[arg-type]
        dlq=dlq,  # type: ignore[arg-type]
        api_key=None,
    )
    return TestClient(app)


@pytest.fixture
def auth_client(
    queries: FakeQueries,
    health_checker: FakeHealthChecker,
    dlq: FakeDLQ,
) -> TestClient:
    """Client against a dashboard app protected by an API key."""
    app = create_app(
        queries=queries,  # type: ignore[arg-type]
        health_checker=health_checker,  # type: ignore[arg-type]
        dlq=dlq,  # type: ignore[arg-type]
        api_key="secret",
    )
    return TestClient(app)


# ===================================================================
# Tasks endpoint
# ===================================================================


class TestTasksEndpoint:

    def test_list_tasks(self, client: TestClient, queries: FakeQueries) -> None:
        queries.tasks = [task_dict("t1", "pending"), task_dict("t2", "completed")]
        resp = client.get("/api/tasks")
        assert resp.status_code == 200
        body = resp.json()
        assert body["total"] == 2
        assert len(body["items"]) == 2
        assert body["limit"] == 10
        assert body["offset"] == 0

    def test_list_tasks_passes_filters(self, client: TestClient, queries: FakeQueries) -> None:
        client.get(
            "/api/tasks",
            params={
                "status": "pending",
                "route": "default",
                "task_type": "email",
                "search": "abc",
                "limit": 5,
                "offset": 10,
            },
        )
        assert queries.select_tasks_calls[-1] == (
            5,
            10,
            "pending",
            "default",
            "email",
            "abc",
        )

    def test_list_tasks_invalid_status(self, client: TestClient) -> None:
        resp = client.get("/api/tasks", params={"status": "bogus"})
        assert resp.status_code == 400

    def test_list_tasks_invalid_limit(self, client: TestClient) -> None:
        resp = client.get("/api/tasks", params={"limit": 0})
        assert resp.status_code == 422

    def test_task_detail(self, client: TestClient, queries: FakeQueries) -> None:
        queries.tasks = [task_dict("t1", "failed")]
        queries.retries = [{"id": "r1", "attempt": 1, "error_message": "boom"}]
        resp = client.get("/api/tasks/t1")
        assert resp.status_code == 200
        body = resp.json()
        assert body["task_id"] == "t1"
        assert body["retries"] == [{"id": "r1", "attempt": 1, "error_message": "boom"}]

    def test_task_detail_not_found(self, client: TestClient) -> None:
        resp = client.get("/api/tasks/missing")
        assert resp.status_code == 404

    def test_cancel_pending(self, client: TestClient, queries: FakeQueries) -> None:
        queries.tasks = [task_dict("t1", "pending")]
        resp = client.post("/api/tasks/t1/cancel")
        assert resp.status_code == 200
        assert resp.json() == {"status": "cancelled"}
        assert queries.tasks[0]["status"] == "cancelled"

    def test_cancel_not_found(self, client: TestClient) -> None:
        resp = client.post("/api/tasks/missing/cancel")
        assert resp.status_code == 404

    def test_cancel_not_cancellable(self, client: TestClient, queries: FakeQueries) -> None:
        queries.tasks = [task_dict("t1", "completed")]
        resp = client.post("/api/tasks/t1/cancel")
        assert resp.status_code == 409


# ===================================================================
# Workers endpoint
# ===================================================================


class TestWorkersEndpoint:

    def test_list_workers(self, client: TestClient, queries: FakeQueries) -> None:
        queries.workers = [
            {"worker_id": "w1", "status": "idle"},
            {"worker_id": "w2", "status": "processing"},
        ]
        resp = client.get("/api/workers")
        assert resp.status_code == 200
        body = resp.json()
        assert len(body["items"]) == 2
        assert body["items"][0]["worker_id"] == "w1"


# ===================================================================
# Metrics endpoint
# ===================================================================


class TestMetricsEndpoint:

    def test_metrics(self, client: TestClient) -> None:
        resp = client.get("/api/metrics")
        assert resp.status_code == 200
        body = resp.json()
        assert isinstance(body["metrics"], list)
        assert all("name" in m and "samples" in m for m in body["metrics"])


# ===================================================================
# DLQ endpoint
# ===================================================================


class TestDlqEndpoint:

    def test_list_dlq(self, client: TestClient, queries: FakeQueries) -> None:
        queries.dlq = [{"task_id": "d1", "task_type": "test"}]
        resp = client.get("/api/dlq")
        assert resp.status_code == 200
        assert resp.json()["items"] == [{"task_id": "d1", "task_type": "test"}]

    def test_dlq_retry(self, client: TestClient, dlq: FakeDLQ) -> None:
        dlq.known = {"d1"}
        resp = client.post("/api/dlq/d1/retry")
        assert resp.status_code == 200
        assert resp.json() == {"task_id": "d1"}
        assert "d1" in dlq.retried

    def test_dlq_retry_not_found(self, client: TestClient) -> None:
        resp = client.post("/api/dlq/missing/retry")
        assert resp.status_code == 404

    def test_dlq_discard(self, client: TestClient, dlq: FakeDLQ) -> None:
        dlq.known = {"d1"}
        resp = client.post("/api/dlq/d1/discard")
        assert resp.status_code == 200
        assert resp.json() == {"status": "discarded", "task_id": "d1"}
        assert "d1" in dlq.discarded

    def test_dlq_discard_not_found(self, client: TestClient) -> None:
        resp = client.post("/api/dlq/missing/discard")
        assert resp.status_code == 404


# ===================================================================
# Health endpoint
# ===================================================================


class TestHealthEndpoint:

    def test_health(self, client: TestClient) -> None:
        resp = client.get("/api/health")
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "healthy"
        assert body["database"] == "connected"
        assert body["pending_tasks"] == 1


# ===================================================================
# API-key auth
# ===================================================================


class TestAuth:

    def test_open_when_no_key(self, client: TestClient) -> None:
        assert client.get("/api/health").status_code == 200

    def test_requires_key_when_configured(self, auth_client: TestClient) -> None:
        resp = auth_client.get("/api/health")
        assert resp.status_code == 403

    def test_accepts_valid_key(self, auth_client: TestClient) -> None:
        resp = auth_client.get("/api/health", headers={"X-API-Key": "secret"})
        assert resp.status_code == 200

    def test_rejects_wrong_key(self, auth_client: TestClient) -> None:
        resp = auth_client.get("/api/health", headers={"X-API-Key": "wrong"})
        assert resp.status_code == 403


# ===================================================================
# Workflows endpoints
# ===================================================================


def workflow_dict(
    workflow_id: str = "wf-1",
    *,
    name: str = "etl",
    version: int = 1,
    status: str = "pending",
) -> dict[str, Any]:
    """Build a minimal workflow dict shaped like a DB row."""
    return {
        "workflow_id": workflow_id,
        "name": name,
        "version": version,
        "status": status,
        "inputs": {"batch": "b1"},
        "created_at": "2026-01-01T00:00:00+00:00",
        "updated_at": "2026-01-01T00:00:00+00:00",
    }


def workflow_node_dict(
    task_id: str,
    node_name: str,
    *,
    status: str = "pending",
    depends_on: Optional[list[str]] = None,
    condition_name: Optional[str] = None,
) -> dict[str, Any]:
    """Build a minimal workflow task dict shaped like a DB row."""
    row = task_dict(task_id, status)
    row.update(
        {
            "node_name": node_name,
            "task_type": node_name,
            "depends_on": list(depends_on or []),
            "condition_name": condition_name,
            "workflow_id": "wf-1",
        }
    )
    return row


class TestWorkflowsEndpoint:
    def test_list_workflows(self, client: TestClient, queries: FakeQueries) -> None:
        queries.workflows = [
            workflow_dict("wf-1", name="etl"),
            workflow_dict("wf-2", name="etl", version=2, status="completed"),
        ]
        resp = client.get("/api/workflows")
        assert resp.status_code == 200
        body = resp.json()
        assert len(body["items"]) == 2
        assert body["limit"] == 10
        assert body["offset"] == 0
        assert queries.select_workflows_calls[-1] == (None, 10, 0, None)

    def test_list_workflows_filters(self, client: TestClient, queries: FakeQueries) -> None:
        queries.workflows = [
            workflow_dict("wf-1", name="etl", status="completed"),
            workflow_dict("wf-2", name="other", status="pending"),
        ]
        resp = client.get(
            "/api/workflows",
            params={"status": "completed", "name": "etl", "limit": 5, "offset": 2},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert [w["workflow_id"] for w in body["items"]] == ["wf-1"]
        assert queries.select_workflows_calls[-1] == ("completed", 5, 2, "etl")

    def test_list_workflows_invalid_status(self, client: TestClient) -> None:
        resp = client.get("/api/workflows", params={"status": "bogus"})
        assert resp.status_code == 400

    def test_workflow_detail(self, client: TestClient, queries: FakeQueries) -> None:
        queries.workflows = [workflow_dict("wf-1")]
        queries.workflow_tasks = {
            "wf-1": [
                workflow_node_dict("t-extract", "extract", status="completed"),
                workflow_node_dict(
                    "t-transform",
                    "transform",
                    depends_on=["t-extract"],
                    condition_name="gate",
                ),
            ]
        }
        resp = client.get("/api/workflows/wf-1")
        assert resp.status_code == 200
        body = resp.json()
        assert body["workflow"]["workflow_id"] == "wf-1"
        # Derived status: one completed + one pending -> pending.
        assert body["workflow"]["status"] == "pending"
        assert [n["node_name"] for n in body["nodes"]] == ["extract", "transform"]
        assert body["nodes"][1]["depends_on"] == ["t-extract"]
        assert body["nodes"][1]["depends_on_nodes"] == ["extract"]
        assert body["nodes"][1]["condition_name"] == "gate"
        assert body["edges"] == [{"from": "extract", "to": "transform"}]

    def test_workflow_detail_derives_completed_status(
        self, client: TestClient, queries: FakeQueries
    ) -> None:
        queries.workflows = [workflow_dict("wf-1", status="pending")]
        queries.workflow_tasks = {
            "wf-1": [
                workflow_node_dict("t-a", "a", status="completed"),
                workflow_node_dict("t-b", "b", status="cancelled"),
            ]
        }
        resp = client.get("/api/workflows/wf-1")
        assert resp.status_code == 200
        assert resp.json()["workflow"]["status"] == "completed"

    def test_workflow_detail_not_found(self, client: TestClient) -> None:
        resp = client.get("/api/workflows/missing")
        assert resp.status_code == 404

    def test_cancel_workflow(self, client: TestClient, queries: FakeQueries) -> None:
        queries.workflows = [workflow_dict("wf-1")]
        queries.workflow_tasks = {
            "wf-1": [
                workflow_node_dict("t-a", "a", status="pending"),
                workflow_node_dict("t-b", "b", status="retrying"),
                workflow_node_dict("t-c", "c", status="completed"),
            ]
        }
        resp = client.post("/api/workflows/wf-1/cancel")
        assert resp.status_code == 200
        assert resp.json() == {"status": "cancelled"}
        tasks = queries.workflow_tasks["wf-1"]
        assert [t["status"] for t in tasks] == ["cancelled", "cancelled", "completed"]
        assert queries.transitions == [("wf-1", "cancelled")]

    def test_cancel_workflow_not_found(self, client: TestClient) -> None:
        resp = client.post("/api/workflows/missing/cancel")
        assert resp.status_code == 404

    def test_cancel_workflow_terminal_conflict(
        self, client: TestClient, queries: FakeQueries
    ) -> None:
        queries.workflows = [workflow_dict("wf-1")]
        queries.workflow_tasks = {"wf-1": [workflow_node_dict("t-a", "a", status="completed")]}
        resp = client.post("/api/workflows/wf-1/cancel")
        assert resp.status_code == 409

    def test_cancel_workflow_already_cancelled(
        self, client: TestClient, queries: FakeQueries
    ) -> None:
        queries.workflows = [workflow_dict("wf-1", status="cancelled")]
        resp = client.post("/api/workflows/wf-1/cancel")
        assert resp.status_code == 409
