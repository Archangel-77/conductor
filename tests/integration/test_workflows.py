"""
Integration tests for workflow DAGs (``submit_workflow`` + execution).

These tests require a running database (see ``docker-compose.yml``); they
are skipped automatically when it is unreachable.  Covers submission,
DAG-ordered execution, failure propagation, cancellation, and DLQ retry
restoring ``workflow_id``.
"""

# pylint: disable=missing-class-docstring,import-outside-toplevel,protected-access

from __future__ import annotations

import asyncio
import time
import uuid
from typing import Any

import pytest
import pytest_asyncio

from conductor.core.models import Workflow, WorkflowStatus
from conductor.core.queue import TaskQueue
from conductor.core.worker import Worker
from conductor.dlq.dead_letter_queue import DeadLetterQueue
from conductor.exceptions import ConductorConnectionError, TaskError

pytestmark = [
    pytest.mark.integration,
    pytest.mark.asyncio(loop_scope="module"),
]

_RUN_SUFFIX = uuid.uuid4().hex[:8]


def _wf_name(base: str) -> str:
    """Return a workflow name unique to this test run.

    Versions are immutable per ``(name, version)`` and the module-scoped test
    database persists across runs, so a fixed name would collide on re-run.
    """
    return f"{base}-{_RUN_SUFFIX}"


# ===================================================================
# Fixtures
# ===================================================================


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="queue")
async def _queue_factory() -> Any:
    """Create a TaskQueue connected to the test database."""
    from tests.conftest import TEST_DATABASE_URL, db_available

    if not db_available():
        pytest.skip("Test database not available")

    q = TaskQueue(
        database_url=TEST_DATABASE_URL,
        pool_min_size=1,
        pool_max_size=2,
        pool_timeout=5.0,
        command_timeout=10.0,
    )
    try:
        await q.connect()
    except ConductorConnectionError as exc:
        pytest.skip(f"Could not connect: {exc}")

    yield q

    await q.disconnect()


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="dlq")
async def _dlq_factory() -> Any:
    """Create a connected DeadLetterQueue."""
    from tests.conftest import TEST_DATABASE_URL, db_available

    if not db_available():
        pytest.skip("Test database not available")

    d = DeadLetterQueue(
        database_url=TEST_DATABASE_URL,
        pool_min_size=1,
        pool_max_size=2,
        pool_timeout=5.0,
        command_timeout=10.0,
    )
    try:
        await d.connect()
    except ConductorConnectionError as exc:
        pytest.skip(f"Could not connect: {exc}")

    yield d

    await d.disconnect()


async def _drain(worker: Worker, cycles: int = 12) -> None:
    """Run enough poll cycles for a small DAG to finish."""
    for _ in range(cycles):
        await worker.run_once()
        await asyncio.sleep(0.05)


def _worker(database_url: str, *, run_loop: bool = False) -> Worker:
    return Worker(
        database_url,
        poll_interval=0.05,
        concurrency=4,
        pool_min_size=1,
        pool_max_size=2,
        pool_timeout=5.0,
        command_timeout=10.0,
        metrics_enabled=not run_loop,
        health_enabled=not run_loop,
    )


# ===================================================================
# Submission
# ===================================================================


class TestSubmitWorkflow:
    """Verify submit_workflow inserts the workflow and member tasks."""

    async def test_submit_inserts_workflow_and_tasks(self, queue: TaskQueue) -> None:
        name = _wf_name("submit-basic")
        wf = (
            Workflow(name)
            .with_inputs(batch="b1")
            .add_task("extract", payload={"step": "e"})
            .add_task("transform", depends_on=["extract"])
            .add_task("load", depends_on=["transform"])
        )
        wid = await queue.submit_workflow(wf, inputs={"env": "test"})

        stored = await queue._query.select_workflow(wid)
        assert stored is not None
        assert stored["name"] == name
        assert stored["status"] == "pending"
        # inputs merged: workflow-level + submit-time.
        assert stored["inputs"]["batch"] == "b1"
        assert stored["inputs"]["env"] == "test"

        rows = await queue._query.select_workflow_tasks(wid)
        assert len(rows) == 3
        by_name = {r["node_name"]: r for r in rows}
        assert set(by_name) == {"extract", "transform", "load"}
        # Node payload wins over inputs on collision; inputs flow through.
        assert by_name["extract"]["payload"]["step"] == "e"
        assert by_name["extract"]["payload"]["batch"] == "b1"
        # Dependencies translated from node names to task IDs.
        extract_id = by_name["extract"]["task_id"]
        transform_id = by_name["transform"]["task_id"]
        assert by_name["transform"]["depends_on"] == [extract_id]
        assert by_name["load"]["depends_on"] == [transform_id]
        # All member tasks share the workflow id.
        assert all(r["workflow_id"] == wid for r in rows)

    async def test_submit_invalid_dag_rejected(self, queue: TaskQueue) -> None:
        wf = Workflow(_wf_name("submit-bad")).add_task("a").add_task("b", depends_on=["ghost"])
        with pytest.raises(TaskError, match="unknown node"):
            await queue.submit_workflow(wf)

    async def test_submit_bad_inputs_rejected(self, queue: TaskQueue) -> None:
        wf = Workflow(_wf_name("submit-inputs")).add_task("a")
        with pytest.raises(ValueError, match="inputs"):
            await queue.submit_workflow(wf, inputs="not-a-dict")  # type: ignore[arg-type]

    async def test_node_handler_becomes_task_type(self, queue: TaskQueue) -> None:
        wf = (
            Workflow(_wf_name("submit-handler"))
            .add_task("extract", "etl.extract")
            .add_task("plain", depends_on=["extract"])
        )
        wid = await queue.submit_workflow(wf)

        rows = await queue._query.select_workflow_tasks(wid)
        by_name = {r["node_name"]: r for r in rows}
        assert by_name["extract"]["task_type"] == "etl.extract"
        # Without an explicit handler the node name is the task type.
        assert by_name["plain"]["task_type"] == "plain"


# ===================================================================
# Execution
# ===================================================================


class TestWorkflowExecution:
    """Verify DAG-ordered execution end to end."""

    async def test_linear_dag_executes_in_order(self, queue: TaskQueue, tmp_path: Any) -> None:
        from tests.conftest import TEST_DATABASE_URL

        order: list[str] = []

        async def handler(payload: dict[str, Any]) -> dict[str, Any]:
            order.append(payload["step"])
            return {"ok": True}

        wf = (
            Workflow(_wf_name("exec-linear"))
            .add_task("a", payload={"step": "a"})
            .add_task("b", payload={"step": "b"}, depends_on=["a"])
            .add_task("c", payload={"step": "c"}, depends_on=["b"])
        )
        wid = await queue.submit_workflow(wf)

        w = _worker(TEST_DATABASE_URL)
        w.task("a")(handler)
        w.task("b")(handler)
        w.task("c")(handler)
        async with w:
            await _drain(w)

        assert order == ["a", "b", "c"]
        fetched = await queue.get_workflow(wid)
        assert fetched is not None
        assert fetched.status == WorkflowStatus.COMPLETED

        # The worker also persists the derived terminal status.
        stored = await queue._query.select_workflow(wid)
        assert stored is not None
        assert stored["status"] == "completed"

        rows = await queue._query.select_workflow_tasks(wid)
        by_name = {r["node_name"]: r for r in rows}
        assert all(r["status"] == "completed" for r in rows)
        assert by_name["a"]["result"] == {"ok": True}

    async def test_payload_template_ref_resolves_upstream_result(self, queue: TaskQueue) -> None:
        from tests.conftest import TEST_DATABASE_URL

        seen: dict[str, dict[str, Any]] = {}

        async def producer(payload: dict[str, Any]) -> dict[str, Any]:
            return {"value": payload["value"], "nested": {"deep": 7}}

        async def consumer(payload: dict[str, Any]) -> dict[str, Any]:
            seen["payload"] = payload
            return {"ok": True}

        wf = (
            Workflow(_wf_name("exec-template"))
            .add_task("producer", payload={"value": 42})
            .add_task(
                "consumer",
                payload={
                    "v": "$ref:producer.value",
                    "d": "$ref:producer.nested.deep",
                    "plain": "kept",
                },
                depends_on=["producer"],
            )
        )
        wid = await queue.submit_workflow(wf)

        w = _worker(TEST_DATABASE_URL)
        w.task("producer")(producer)
        w.task("consumer")(consumer)
        async with w:
            await _drain(w)

        assert seen["payload"] == {"v": 42, "d": 7, "plain": "kept"}
        fetched = await queue.get_workflow(wid)
        assert fetched is not None
        assert fetched.status == WorkflowStatus.COMPLETED

    async def test_payload_template_missing_path_fails_task(self, queue: TaskQueue) -> None:
        from tests.conftest import TEST_DATABASE_URL

        async def producer(payload: dict[str, Any]) -> dict[str, Any]:
            return {"value": 1}

        async def consumer(payload: dict[str, Any]) -> dict[str, Any]:
            return {"ok": True}

        wf = (
            Workflow(_wf_name("exec-template-missing"))
            .add_task("producer", payload={"value": 1})
            .add_task(
                "consumer",
                payload={"v": "$ref:producer.nope"},
                depends_on=["producer"],
            )
        )
        wid = await queue.submit_workflow(wf)

        w = _worker(TEST_DATABASE_URL)
        w.task("producer")(producer)
        w.task("consumer")(consumer)
        async with w:
            await _drain(w)

        rows = await queue._query.select_workflow_tasks(wid)
        by_name = {r["node_name"]: r for r in rows}
        # The consumer exhausts its retries and lands in the DLQ; the row is
        # 'retrying' until the final attempt flips it to 'failed'.
        assert by_name["consumer"]["status"] in ("retrying", "failed")
        assert "payload template" in by_name["consumer"]["error_message"]

    async def test_diamond_dag_completes(self, queue: TaskQueue) -> None:
        from tests.conftest import TEST_DATABASE_URL

        async def handler(payload: dict[str, Any]) -> dict[str, Any]:
            return {"node": payload.get("name")}

        wf = (
            Workflow(_wf_name("exec-diamond"))
            .add_task("root")
            .add_task("left", depends_on=["root"])
            .add_task("right", depends_on=["root"])
            .add_task("join", depends_on=["left", "right"])
        )
        wid = await queue.submit_workflow(wf)

        w = _worker(TEST_DATABASE_URL)
        for name in ("root", "left", "right", "join"):
            w.task(name)(handler)
        async with w:
            await _drain(w)

        fetched = await queue.get_workflow(wid)
        assert fetched is not None
        assert fetched.status == WorkflowStatus.COMPLETED

    async def test_failure_blocks_dependents(self, queue: TaskQueue) -> None:
        from tests.conftest import TEST_DATABASE_URL

        async def ok(payload: dict[str, Any]) -> dict[str, Any]:
            return {"ok": True}

        async def boom(payload: dict[str, Any]) -> dict[str, Any]:
            raise RuntimeError("kaboom")

        wf = (
            Workflow(_wf_name("exec-fail"))
            .add_task("a")
            .add_task("b", depends_on=["a"])
            .add_task("c", depends_on=["b"])
        )
        wid = await queue.submit_workflow(wf)

        w = _worker(TEST_DATABASE_URL)
        w.task("a")(ok)
        w.task("b")(boom)
        w.task("c")(ok)
        async with w:
            await _drain(w, cycles=20)

        rows = await queue._query.select_workflow_tasks(wid)
        by_name = {r["node_name"]: r for r in rows}
        assert by_name["a"]["status"] == "completed"
        # b exhausts retries (default 3) then fails; c becomes blocked.
        assert by_name["b"]["status"] in ("failed", "retrying")
        assert by_name["c"]["status"] in ("blocked", "pending")

        fetched = await queue.get_workflow(wid)
        assert fetched is not None
        assert fetched.status in (WorkflowStatus.FAILED, WorkflowStatus.RUNNING)


# ===================================================================
# Cancellation
# ===================================================================


class TestWorkflowCancellation:
    """Verify cancel_workflow."""

    async def test_cancel_pending_workflow(self, queue: TaskQueue) -> None:
        wf = Workflow(_wf_name("cancel-basic")).add_task("x").add_task("y", depends_on=["x"])
        wid = await queue.submit_workflow(wf)

        await queue.cancel_workflow(wid)
        fetched = await queue.get_workflow(wid)
        assert fetched is not None
        assert fetched.status == WorkflowStatus.CANCELLED

        rows = await queue._query.select_workflow_tasks(wid)
        assert all(r["status"] == "cancelled" for r in rows)

    async def test_cancel_missing_workflow(self, queue: TaskQueue) -> None:
        with pytest.raises(TaskError, match="not found"):
            await queue.cancel_workflow("no-such-workflow")


# ===================================================================
# Listing & node results
# ===================================================================


class TestWorkflowListing:
    """Verify list_workflows and select_node_result."""

    async def test_list_workflows(self, queue: TaskQueue) -> None:
        wf = Workflow(_wf_name("list-basic")).add_task("a")
        wid = await queue.submit_workflow(wf)
        listed = await queue.list_workflows(limit=100)
        assert any(w.workflow_id == wid for w in listed)

    async def test_select_node_result(self, queue: TaskQueue) -> None:
        wf = Workflow(_wf_name("node-result")).add_task("only")
        wid = await queue.submit_workflow(wf)
        row = await queue._query.select_node_result(wid, "only")
        assert row is not None
        assert row["node_name"] == "only"
        assert row["workflow_id"] == wid


# ===================================================================
# DLQ integration
# ===================================================================


class TestWorkflowDLQ:
    """Verify DLQ preserves and restores workflow membership."""

    async def test_dlq_retry_restores_workflow_id(
        self, queue: TaskQueue, dlq: DeadLetterQueue
    ) -> None:
        from tests.conftest import TEST_DATABASE_URL

        async def boom(payload: dict[str, Any]) -> dict[str, Any]:
            raise RuntimeError("dlq kaboom")

        wf = Workflow(_wf_name("dlq-basic")).add_task("doomed")
        wid = await queue.submit_workflow(wf)

        rows = await queue._query.select_workflow_tasks(wid)
        assert len(rows) == 1
        task_id = rows[0]["task_id"]

        w = _worker(TEST_DATABASE_URL)
        w.task("doomed")(boom)
        async with w:
            # Drain until THIS task lands in the DLQ: the retry backoff
            # schedule is not a fixed cycle count, and the module-scoped
            # DLQ may hold stale "doomed" entries from prior runs.
            for _ in range(200):
                await w.run_once()
                await asyncio.sleep(0.05)
                entries = await dlq.list_tasks()
                if any(e.task_id == task_id for e in entries):
                    break
        # The task exhausted its retries and was moved to the DLQ; the
        # DLQ copy is the authoritative dead record. Re-read the row:
        # ``rows`` above was fetched before execution.
        rows = await queue._query.select_workflow_tasks(wid)
        assert rows[0]["status"] in ("failed", "retrying")

        entry = next(e for e in entries if e.task_id == task_id)
        assert entry.workflow_id == wid

        await dlq.retry_task(task_id)
        row = await queue._query.select_task(task_id)
        assert row is not None
        assert row["status"] == "pending"
        assert row["workflow_id"] == wid


# ===================================================================
# Conditional nodes
# ===================================================================


class TestConditionalNodes:
    """Verify condition evaluation, skipping, and failure blocking."""

    async def test_condition_false_skips_node(self, queue: TaskQueue) -> None:
        from tests.conftest import TEST_DATABASE_URL

        executed: list[str] = []
        condition_payloads: list[dict[str, Any]] = []

        async def handler(payload: dict[str, Any]) -> dict[str, Any]:
            executed.append(payload["step"])
            return {"done": payload["step"]}

        async def gate(payload: dict[str, Any]) -> dict[str, Any]:
            condition_payloads.append(payload)
            return False

        wf = (
            Workflow(_wf_name("cond-skip"))
            .with_inputs(batch="b1")
            .add_task("seed", payload={"step": "seed"})
            .add_task(
                "gated",
                payload={"step": "gated"},
                depends_on=["seed"],
                condition="gate",
            )
            .add_task("after", payload={"step": "after"}, depends_on=["gated"])
        )
        wid = await queue.submit_workflow(wf)

        w = _worker(TEST_DATABASE_URL)
        w.task("seed")(handler)
        w.task("gated")(handler)
        w.task("after")(handler)
        w.task("gate")(gate)
        async with w:
            await _drain(w, cycles=20)

        rows = await queue._query.select_workflow_tasks(wid)
        by_name = {r["node_name"]: r for r in rows}
        assert by_name["seed"]["status"] == "completed"
        assert by_name["gated"]["status"] == "cancelled"
        assert by_name["gated"]["error_message"] == "condition 'gate' was false"
        # A cancelled (skipped) node satisfies its dependents.
        assert by_name["after"]["status"] == "completed"
        assert executed == ["seed", "after"]

        assert len(condition_payloads) == 1
        cond_payload = condition_payloads[0]
        assert cond_payload["node"] == "gated"
        assert cond_payload["workflow_id"] == wid
        assert cond_payload["inputs"] == {"batch": "b1"}
        assert cond_payload["payload"] == {"batch": "b1", "step": "gated"}
        assert cond_payload["upstream"] == {"seed": {"done": "seed"}}

        fetched = await queue.get_workflow(wid)
        assert fetched is not None
        assert fetched.status == WorkflowStatus.COMPLETED

    async def test_condition_true_runs_node(self, queue: TaskQueue) -> None:
        from tests.conftest import TEST_DATABASE_URL

        executed: list[str] = []

        async def handler(payload: dict[str, Any]) -> dict[str, Any]:
            executed.append(payload["step"])
            return {"done": payload["step"]}

        async def gate(payload: dict[str, Any]) -> dict[str, Any]:
            return True

        wf = (
            Workflow(_wf_name("cond-run"))
            .add_task("seed", payload={"step": "seed"})
            .add_task(
                "gated",
                payload={"step": "gated"},
                depends_on=["seed"],
                condition="gate",
            )
        )
        wid = await queue.submit_workflow(wf)

        w = _worker(TEST_DATABASE_URL)
        w.task("seed")(handler)
        w.task("gated")(handler)
        w.task("gate")(gate)
        async with w:
            await _drain(w, cycles=20)

        rows = await queue._query.select_workflow_tasks(wid)
        by_name = {r["node_name"]: r for r in rows}
        assert by_name["gated"]["status"] == "completed"
        assert executed == ["seed", "gated"]

    async def test_condition_waits_for_all_dependencies(self, queue: TaskQueue) -> None:
        from tests.conftest import TEST_DATABASE_URL

        condition_payloads: list[dict[str, Any]] = []

        async def handler(payload: dict[str, Any]) -> dict[str, Any]:
            return {"value": payload["node"]}

        async def gate(payload: dict[str, Any]) -> dict[str, Any]:
            condition_payloads.append(payload)
            return True

        wf = (
            Workflow(_wf_name("cond-join"))
            .add_task("a", payload={"node": "a"})
            .add_task("b", payload={"node": "b"})
            .add_task(
                "join",
                payload={"node": "join"},
                depends_on=["a", "b"],
                condition="gate",
            )
        )
        wid = await queue.submit_workflow(wf)

        w = _worker(TEST_DATABASE_URL)
        for name in ("a", "b", "join"):
            w.task(name)(handler)
        w.task("gate")(gate)
        async with w:
            await _drain(w, cycles=20)

        # The condition is evaluated once, after both dependencies completed.
        assert len(condition_payloads) == 1
        assert set(condition_payloads[0]["upstream"]) == {"a", "b"}
        assert condition_payloads[0]["upstream"]["a"] == {"value": "a"}
        assert condition_payloads[0]["upstream"]["b"] == {"value": "b"}

        rows = await queue._query.select_workflow_tasks(wid)
        by_name = {r["node_name"]: r for r in rows}
        assert by_name["join"]["status"] == "completed"

    async def test_condition_handler_error_blocks_dependent(self, queue: TaskQueue) -> None:
        from tests.conftest import TEST_DATABASE_URL

        async def ok(payload: dict[str, Any]) -> dict[str, Any]:
            return {"ok": True}

        async def gate(payload: dict[str, Any]) -> dict[str, Any]:
            raise RuntimeError("cond boom")

        wf = (
            Workflow(_wf_name("cond-fail"))
            .add_task("seed")
            .add_task("gated", depends_on=["seed"], condition="gate")
            .add_task("after", depends_on=["gated"])
        )
        wid = await queue.submit_workflow(wf)

        w = _worker(TEST_DATABASE_URL)
        w.task("seed")(ok)
        w.task("gated")(ok)
        w.task("after")(ok)
        w.task("gate")(gate)
        async with w:
            await _drain(w, cycles=20)

        rows = await queue._query.select_workflow_tasks(wid)
        by_name = {r["node_name"]: r for r in rows}
        assert by_name["seed"]["status"] == "completed"
        assert by_name["gated"]["status"] == "blocked"
        assert "condition 'gate' failed" in by_name["gated"]["error_message"]
        assert "cond boom" in by_name["gated"]["error_message"]
        # Blocking propagates transitively to the gated node's dependents.
        assert by_name["after"]["status"] == "blocked"

        fetched = await queue.get_workflow(wid)
        assert fetched is not None
        assert fetched.status == WorkflowStatus.FAILED

        stored = await queue._query.select_workflow(wid)
        assert stored is not None
        assert stored["status"] == "failed"

    async def test_missing_condition_handler_blocks_dependent(self, queue: TaskQueue) -> None:
        from tests.conftest import TEST_DATABASE_URL

        async def ok(payload: dict[str, Any]) -> dict[str, Any]:
            return {"ok": True}

        wf = (
            Workflow(_wf_name("cond-missing"))
            .add_task("seed")
            .add_task("gated", depends_on=["seed"], condition="ghost_gate")
        )
        wid = await queue.submit_workflow(wf)

        w = _worker(TEST_DATABASE_URL)
        w.task("seed")(ok)
        w.task("gated")(ok)
        async with w:
            await _drain(w, cycles=20)

        rows = await queue._query.select_workflow_tasks(wid)
        by_name = {r["node_name"]: r for r in rows}
        assert by_name["gated"]["status"] == "blocked"
        assert "not registered" in by_name["gated"]["error_message"]

    async def test_skip_chain_evaluates_downstream_conditions(self, queue: TaskQueue) -> None:
        from tests.conftest import TEST_DATABASE_URL

        executed: list[str] = []

        async def handler(payload: dict[str, Any]) -> dict[str, Any]:
            executed.append(payload["step"])
            return {"ok": True}

        async def gate(payload: dict[str, Any]) -> dict[str, Any]:
            return False

        wf = (
            Workflow(_wf_name("cond-chain"))
            .add_task("a", payload={"step": "a"})
            .add_task(
                "b",
                payload={"step": "b"},
                depends_on=["a"],
                condition="gate",
            )
            .add_task(
                "c",
                payload={"step": "c"},
                depends_on=["b"],
                condition="gate",
            )
        )
        wid = await queue.submit_workflow(wf)

        w = _worker(TEST_DATABASE_URL)
        w.task("a")(handler)
        w.task("b")(handler)
        w.task("c")(handler)
        w.task("gate")(gate)
        async with w:
            await _drain(w, cycles=20)

        rows = await queue._query.select_workflow_tasks(wid)
        by_name = {r["node_name"]: r for r in rows}
        assert by_name["a"]["status"] == "completed"
        assert by_name["b"]["status"] == "cancelled"
        assert by_name["c"]["status"] == "cancelled"
        assert executed == ["a"]


# ===================================================================
# Parallel execution
# ===================================================================


class TestParallelExecution:
    """Verify independent nodes fan out concurrently."""

    async def test_diamond_fan_out_overlaps(self, queue: TaskQueue) -> None:
        from tests.conftest import TEST_DATABASE_URL

        starts: dict[str, float] = {}
        ends: dict[str, float] = {}
        active: set[str] = set()
        peak = {"count": 0}

        async def root(payload: dict[str, Any]) -> dict[str, Any]:
            return {"ok": True}

        async def branch(payload: dict[str, Any]) -> dict[str, Any]:
            name = payload["node"]
            starts[name] = time.monotonic()
            active.add(name)
            peak["count"] = max(peak["count"], len(active))
            await asyncio.sleep(0.4)
            active.discard(name)
            ends[name] = time.monotonic()
            return {"branch": name}

        async def join(payload: dict[str, Any]) -> dict[str, Any]:
            starts["join"] = time.monotonic()
            return {"joined": True}

        wf = (
            Workflow(_wf_name("parallel-diamond"))
            .add_task("root", payload={"node": "root"})
            .add_task("left", payload={"node": "left"}, depends_on=["root"])
            .add_task("right", payload={"node": "right"}, depends_on=["root"])
            .add_task("join", payload={"node": "join"}, depends_on=["left", "right"])
        )
        wid = await queue.submit_workflow(wf)

        w = _worker(TEST_DATABASE_URL, run_loop=True)
        w.task("root")(root)
        w.task("left")(branch)
        w.task("right")(branch)
        w.task("join")(join)

        fetched: Workflow | None = None
        async with w:
            runner = asyncio.create_task(w.run())
            try:
                for _ in range(400):
                    await asyncio.sleep(0.05)
                    fetched = await queue.get_workflow(wid)
                    if fetched is not None and fetched.status in (
                        WorkflowStatus.COMPLETED,
                        WorkflowStatus.FAILED,
                    ):
                        break
            finally:
                await w.shutdown()
                await runner

        assert fetched is not None
        assert fetched.status == WorkflowStatus.COMPLETED
        # Both branches were in flight at the same time.
        assert peak["count"] >= 2
        assert starts["left"] < ends["right"] and starts["right"] < ends["left"]
        # The join node only started after both branches finished.
        assert starts["join"] >= max(ends["left"], ends["right"])


# ===================================================================
# Versioning
# ===================================================================


class TestWorkflowVersioning:
    """Verify immutable (name, version) and version listing helpers."""

    async def test_duplicate_name_version_rejected(self, queue: TaskQueue) -> None:
        name = _wf_name("version-dup")
        wf = Workflow(name).add_task("a")
        wid = await queue.submit_workflow(wf)

        duplicate = Workflow(name).add_task("a")
        with pytest.raises(TaskError, match="already exists"):
            await queue.submit_workflow(duplicate)

        # The original workflow is untouched.
        assert await queue.get_workflow(wid) is not None

    async def test_version_override_bumps_version(self, queue: TaskQueue) -> None:
        name = _wf_name("version-bump")
        first = await queue.submit_workflow(Workflow(name).add_task("a"))
        second = await queue.submit_workflow(
            Workflow(name).add_task("a"),
            version=2,
        )
        assert first != second

        versions = await queue.list_workflow_versions(name)
        assert [v.version for v in versions] == [2, 1]
        assert {v.workflow_id for v in versions} == {first, second}

        # Re-submitting with an explicit existing version is rejected too.
        with pytest.raises(TaskError, match="already exists"):
            await queue.submit_workflow(Workflow(name).add_task("a"), version=2)

    async def test_next_workflow_version(self, queue: TaskQueue) -> None:
        name = _wf_name("version-next")
        assert await queue.next_workflow_version(name) == 1
        await queue.submit_workflow(Workflow(name).add_task("a"))
        assert await queue.next_workflow_version(name) == 2
        await queue.submit_workflow(Workflow(name).add_task("a"), version=2)
        assert await queue.next_workflow_version(name) == 3

    async def test_invalid_version_rejected(self, queue: TaskQueue) -> None:
        wf = Workflow(_wf_name("version-bad")).add_task("a")
        with pytest.raises(ValueError, match="version"):
            await queue.submit_workflow(wf, version=0)
        with pytest.raises(ValueError, match="version"):
            await queue.submit_workflow(wf, version="2")  # type: ignore[arg-type]
