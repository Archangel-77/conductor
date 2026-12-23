"""
Unit tests for the gRPC servicer (``conductor.grpc.server``).

No database required — the servicer methods are called directly with a fake
context, and the ``Worker`` is constructed without connecting.
"""

# pylint: disable=missing-class-docstring,protected-access

from __future__ import annotations

import json
from typing import Any, Optional
from unittest.mock import AsyncMock, MagicMock

import pytest

from conductor.core.worker import Worker
from conductor.exceptions import TaskError
from conductor.grpc import conductor_pb2
from conductor.grpc.server import ConductorWorkerServicer, GrpcWorkerServer


class _AbortError(Exception):
    """Raised by the fake context to simulate ``context.abort(...)``."""

    def __init__(self, code: Any, details: str) -> None:
        super().__init__(details)
        self.code = code
        self.details = details


class _FakeContext:
    """Minimal stand-in for ``grpc.aio.ServicerContext``."""

    def __init__(self) -> None:
        self.aborted: Any = None

    async def abort(self, code: Any, details: str) -> Any:
        self.aborted = (code, details)
        raise _AbortError(code, details)


@pytest.fixture(name="worker")
def _worker_factory() -> Worker:
    """A Worker that is not connected (handlers only)."""
    return Worker(database_url="postgresql://mock@localhost/db")


def _servicer(worker: Worker) -> ConductorWorkerServicer:
    return ConductorWorkerServicer(worker)


# ===================================================================
# ProcessTask
# ===================================================================


class TestProcessTask:

    async def test_success(self, worker: Worker) -> None:
        """A registered handler executes and returns a JSON result."""

        @worker.task("echo")
        async def echo(payload: dict[str, Any]) -> dict[str, Any]:
            return {"echo": payload["message"]}

        resp = await _servicer(worker).ProcessTask(
            conductor_pb2.TaskRequest(
                task_type="echo",
                payload=json.dumps({"message": "hi"}).encode("utf-8"),
            ),
            _FakeContext(),
        )

        assert resp.success is True
        assert json.loads(resp.result.decode("utf-8")) == {"echo": "hi"}

    async def test_handler_not_found(self, worker: Worker) -> None:
        """An unknown task_type returns success=False with an error message."""
        resp = await _servicer(worker).ProcessTask(
            conductor_pb2.TaskRequest(task_type="nope"),
            _FakeContext(),
        )

        assert resp.success is False
        assert "No handler registered" in resp.error

    async def test_empty_task_type_aborts(self, worker: Worker) -> None:
        """An empty task_type aborts with INVALID_ARGUMENT."""
        ctx = _FakeContext()
        with pytest.raises(_AbortError):
            await _servicer(worker).ProcessTask(
                conductor_pb2.TaskRequest(task_type=""),
                ctx,
            )
        assert ctx.aborted is not None

    async def test_bad_payload_json_aborts(self, worker: Worker) -> None:
        """Non-JSON payload bytes abort with INVALID_ARGUMENT."""

        @worker.task("echo")
        async def echo(_payload: dict[str, Any]) -> dict[str, Any]:
            return {}

        ctx = _FakeContext()
        with pytest.raises(_AbortError):
            await _servicer(worker).ProcessTask(
                conductor_pb2.TaskRequest(task_type="echo", payload=b"not-json"),
                ctx,
            )
        assert ctx.aborted is not None

    async def test_handler_raises(self, worker: Worker) -> None:
        """A handler exception is returned as success=False with the message."""

        @worker.task("boom")
        async def boom(_payload: dict[str, Any]) -> dict[str, Any]:
            raise RuntimeError("boom!")

        resp = await _servicer(worker).ProcessTask(
            conductor_pb2.TaskRequest(task_type="boom"),
            _FakeContext(),
        )

        assert resp.success is False
        assert "boom!" in resp.error

    async def test_persist_records_task(self, worker: Worker) -> None:
        """With persist=True the outcome is recorded via the worker's queries."""
        from datetime import datetime, timezone

        completed_row = {
            "task_id": "tid-1",
            "task_type": "echo",
            "payload": {},
            "status": "completed",
            "priority": 0,
            "route": "default",
            "attempt": 0,
            "max_retries": 3,
            "retry_policy": {},
            "scheduled_for": None,
            "worker_id": "grpc-persist",
            "result": {"ok": True},
            "error_message": None,
            "created_at": datetime.now(timezone.utc),
            "started_at": datetime.now(timezone.utc),
            "completed_at": datetime.now(timezone.utc),
        }
        queries = MagicMock()
        queries.select_task = AsyncMock(side_effect=[None, completed_row])
        queries.insert_task = AsyncMock(return_value="tid-1")
        queries.update_task_status = AsyncMock(return_value=True)
        worker._queries = queries  # noqa: SLF001

        @worker.task("echo")
        async def echo(_payload: dict[str, Any]) -> dict[str, Any]:
            return {"ok": True}

        resp = await _servicer(worker).ProcessTask(
            conductor_pb2.TaskRequest(task_type="echo", persist=True),
            _FakeContext(),
        )

        assert resp.success is True
        assert json.loads(resp.result.decode("utf-8")) == {"ok": True}
        # The task row was inserted, then status advanced processing -> completed.
        queries.insert_task.assert_awaited_once()
        assert queries.update_task_status.await_count >= 2


# ===================================================================
# RegisterHandler
# ===================================================================


class TestRegisterHandler:

    async def test_register_new(self, worker: Worker) -> None:
        """A new task_type is registered (idempotent capability)."""
        resp = await _servicer(worker).RegisterHandler(
            conductor_pb2.RegisterRequest(task_type="remote_a"),
            _FakeContext(),
        )

        assert resp.registered is True
        assert "remote_a" in worker._handlers  # noqa: SLF001

    async def test_register_duplicate(self, worker: Worker) -> None:
        """Registering the same task_type twice returns registered=False."""
        svc = _servicer(worker)
        await svc.RegisterHandler(
            conductor_pb2.RegisterRequest(task_type="remote_a"),
            _FakeContext(),
        )
        resp = await svc.RegisterHandler(
            conductor_pb2.RegisterRequest(task_type="remote_a"),
            _FakeContext(),
        )

        assert resp.registered is False

    async def test_register_empty_aborts(self, worker: Worker) -> None:
        """An empty task_type aborts with INVALID_ARGUMENT."""
        ctx = _FakeContext()
        with pytest.raises(_AbortError):
            await _servicer(worker).RegisterHandler(
                conductor_pb2.RegisterRequest(task_type=""),
                ctx,
            )
        assert ctx.aborted is not None


# ===================================================================
# GetWorkerStatus
# ===================================================================


class TestGetWorkerStatus:

    async def test_maps_status(self, worker: Worker) -> None:
        """Worker status fields map onto the proto message."""
        resp = await _servicer(worker).GetWorkerStatus(
            conductor_pb2.StatusRequest(),
            _FakeContext(),
        )

        assert resp.worker_id == worker.worker_id
        assert resp.grpc_enabled is False
        assert resp.grpc_port == worker._grpc_port  # noqa: SLF001
        assert resp.registered_handlers == []


# ===================================================================
# GrpcWorkerServer
# ===================================================================


class TestGrpcWorkerServer:

    def test_get_status(self, worker: Worker) -> None:
        """get_status() reports the server configuration."""
        server = GrpcWorkerServer(worker, port=0)
        status = server.get_status()

        assert status["enabled"] is True
        assert status["serving"] is False
        # ``add_insecure_port`` resolves an ephemeral port immediately.
        assert status["port"] > 0


# ===================================================================
# Workflow RPCs
# ===================================================================


class _FakeWorkflowQueue:
    """Stand-in for the ``TaskQueue`` facade the worker shares."""

    def __init__(self) -> None:
        self.submitted: list[Any] = []
        self.workflows: dict[str, Any] = {}
        self.tasks: dict[str, list[dict[str, Any]]] = {}
        self.cancelled: list[str] = []
        self.list_calls: list[tuple[Any, ...]] = []
        self.submit_error: Optional[Exception] = None
        self._query = self

    async def select_workflow_tasks(self, workflow_id: str) -> list[dict[str, Any]]:
        return self.tasks.get(workflow_id, [])

    async def submit_workflow(
        self,
        workflow: Any,
        *,
        inputs: Optional[dict[str, Any]] = None,
        version: Optional[int] = None,
    ) -> str:
        if self.submit_error is not None:
            raise self.submit_error
        # Mirror the real queue: the DAG is validated before insertion.
        workflow.validate()
        self.submitted.append((workflow, inputs, version))
        self.workflows[workflow.workflow_id] = workflow
        return workflow.workflow_id

    async def get_workflow(self, workflow_id: str) -> Any:
        return self.workflows.get(workflow_id)

    async def list_workflows(
        self,
        status: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
        *,
        name: Optional[str] = None,
    ) -> list[Any]:
        self.list_calls.append((status, limit, offset, name))
        return list(self.workflows.values())

    async def cancel_workflow(self, workflow_id: str) -> None:
        if workflow_id not in self.workflows:
            raise TaskError(f"Workflow '{workflow_id}' not found.")
        self.cancelled.append(workflow_id)


def _with_fake_queue(worker: Worker) -> _FakeWorkflowQueue:
    fake = _FakeWorkflowQueue()
    worker._workflow_task_queue = fake  # noqa: SLF001
    return fake


class TestWorkflowRPCs:

    async def test_submit_workflow_builds_dag(self, worker: Worker) -> None:
        """SubmitWorkflow converts node defs into a validated workflow."""
        fake = _with_fake_queue(worker)
        resp = await _servicer(worker).SubmitWorkflow(
            conductor_pb2.WorkflowRequest(
                name="etl",
                inputs=json.dumps({"batch": "b1"}).encode("utf-8"),
                nodes=[
                    conductor_pb2.WorkflowNodeDef(
                        name="extract",
                        handler="etl.extract",
                        payload=json.dumps({"step": 1}).encode("utf-8"),
                    ),
                    conductor_pb2.WorkflowNodeDef(
                        name="load",
                        handler="etl.load",
                        depends_on=["extract"],
                        route="etl",
                        priority=5,
                        condition="gate",
                    ),
                ],
            ),
            _FakeContext(),
        )

        assert resp.workflow_id
        assert resp.name == "etl"
        assert resp.version == 1
        assert resp.status == "pending"

        workflow, inputs, version = fake.submitted[0]
        assert version is None
        assert inputs == {"batch": "b1"}
        assert [node.name for node in workflow.nodes] == ["extract", "load"]
        assert workflow.nodes[0].handler == "etl.extract"
        assert workflow.nodes[0].payload == {"step": 1}
        assert workflow.nodes[1].depends_on == ["extract"]
        assert workflow.nodes[1].route == "etl"
        assert workflow.nodes[1].priority == 5
        assert workflow.nodes[1].condition == "gate"

    async def test_submit_workflow_uses_version(self, worker: Worker) -> None:
        _with_fake_queue(worker)
        resp = await _servicer(worker).SubmitWorkflow(
            conductor_pb2.WorkflowRequest(
                name="etl",
                version=3,
                nodes=[conductor_pb2.WorkflowNodeDef(name="only")],
            ),
            _FakeContext(),
        )
        assert resp.version == 3

    async def test_submit_workflow_empty_name_aborts(self, worker: Worker) -> None:
        _with_fake_queue(worker)
        ctx = _FakeContext()
        with pytest.raises(_AbortError):
            await _servicer(worker).SubmitWorkflow(
                conductor_pb2.WorkflowRequest(name=""),
                ctx,
            )
        assert ctx.aborted is not None

    async def test_submit_workflow_bad_inputs_aborts(self, worker: Worker) -> None:
        _with_fake_queue(worker)
        ctx = _FakeContext()
        with pytest.raises(_AbortError):
            await _servicer(worker).SubmitWorkflow(
                conductor_pb2.WorkflowRequest(name="etl", inputs=b"not-json"),
                ctx,
            )
        assert ctx.aborted is not None

    async def test_submit_workflow_invalid_dag_aborts(self, worker: Worker) -> None:
        _with_fake_queue(worker)
        ctx = _FakeContext()
        with pytest.raises(_AbortError):
            await _servicer(worker).SubmitWorkflow(
                conductor_pb2.WorkflowRequest(
                    name="etl",
                    nodes=[
                        conductor_pb2.WorkflowNodeDef(
                            name="a",
                            depends_on=["ghost"],
                        )
                    ],
                ),
                ctx,
            )
        assert ctx.aborted is not None

    async def test_submit_workflow_duplicate_aborts(self, worker: Worker) -> None:
        fake = _with_fake_queue(worker)
        fake.submit_error = TaskError("Workflow 'etl' version 1 already exists")
        ctx = _FakeContext()
        with pytest.raises(_AbortError):
            await _servicer(worker).SubmitWorkflow(
                conductor_pb2.WorkflowRequest(
                    name="etl",
                    nodes=[conductor_pb2.WorkflowNodeDef(name="only")],
                ),
                ctx,
            )
        assert ctx.aborted is not None

    async def test_get_workflow_returns_nodes(self, worker: Worker) -> None:
        from conductor.core.models import Workflow, WorkflowStatus

        fake = _with_fake_queue(worker)
        workflow = Workflow("etl", workflow_id="wf-1", status=WorkflowStatus.COMPLETED)
        fake.workflows["wf-1"] = workflow
        fake.tasks["wf-1"] = [
            {
                "task_id": "t-1",
                "task_type": "extract",
                "node_name": "extract",
                "status": "completed",
                "depends_on": [],
                "condition_name": None,
                "attempt": 0,
                "error_message": None,
                "result": {"rows": 3},
            },
            {
                "task_id": "t-2",
                "task_type": "load",
                "node_name": "load",
                "status": "cancelled",
                "depends_on": ["t-1"],
                "condition_name": "gate",
                "attempt": 0,
                "error_message": "condition 'gate' was false",
                "result": None,
            },
        ]

        resp = await _servicer(worker).GetWorkflow(
            conductor_pb2.WorkflowIdRequest(workflow_id="wf-1"),
            _FakeContext(),
        )

        assert resp.workflow_id == "wf-1"
        assert resp.status == "completed"
        nodes = json.loads(resp.nodes.decode("utf-8"))
        by_name = {node["name"]: node for node in nodes}
        assert by_name["load"]["depends_on"] == ["extract"]
        assert by_name["load"]["condition"] == "gate"
        assert by_name["load"]["status"] == "cancelled"
        assert by_name["extract"]["result"] == {"rows": 3}

    async def test_get_workflow_not_found_aborts(self, worker: Worker) -> None:
        _with_fake_queue(worker)
        ctx = _FakeContext()
        with pytest.raises(_AbortError):
            await _servicer(worker).GetWorkflow(
                conductor_pb2.WorkflowIdRequest(workflow_id="missing"),
                ctx,
            )
        assert ctx.aborted is not None

    async def test_list_workflows_passes_filters(self, worker: Worker) -> None:
        from conductor.core.models import Workflow

        fake = _with_fake_queue(worker)
        fake.workflows["wf-1"] = Workflow("etl", workflow_id="wf-1")

        resp = await _servicer(worker).ListWorkflows(
            conductor_pb2.ListWorkflowsRequest(
                status="pending",
                name="etl",
                limit=5,
                offset=2,
            ),
            _FakeContext(),
        )

        assert [w.workflow_id for w in resp.workflows] == ["wf-1"]
        assert fake.list_calls[-1] == ("pending", 5, 2, "etl")

    async def test_list_workflows_defaults(self, worker: Worker) -> None:
        fake = _with_fake_queue(worker)
        await _servicer(worker).ListWorkflows(
            conductor_pb2.ListWorkflowsRequest(),
            _FakeContext(),
        )
        assert fake.list_calls[-1] == (None, 50, 0, None)

    async def test_cancel_workflow(self, worker: Worker) -> None:
        from conductor.core.models import Workflow, WorkflowStatus

        fake = _with_fake_queue(worker)
        fake.workflows["wf-1"] = Workflow("etl", workflow_id="wf-1")
        # cancel_workflow sets the status in the real queue; simulate that.
        fake.workflows["wf-1"] = Workflow(
            "etl", workflow_id="wf-1", status=WorkflowStatus.CANCELLED
        )

        resp = await _servicer(worker).CancelWorkflow(
            conductor_pb2.WorkflowIdRequest(workflow_id="wf-1"),
            _FakeContext(),
        )

        assert resp.status == "cancelled"
        assert fake.cancelled == ["wf-1"]

    async def test_cancel_workflow_not_found_aborts(self, worker: Worker) -> None:
        _with_fake_queue(worker)
        ctx = _FakeContext()
        with pytest.raises(_AbortError):
            await _servicer(worker).CancelWorkflow(
                conductor_pb2.WorkflowIdRequest(workflow_id="missing"),
                ctx,
            )
        assert ctx.aborted is not None
