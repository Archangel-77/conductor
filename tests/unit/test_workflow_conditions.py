"""Unit tests for workflow conditional-node evaluation on the ``Worker``.

Uses a fake ``QueryBuilder`` double so the evaluation logic (true / false /
raising condition handlers, skip idempotency, transitive skips, blocking) is
pinned without a database.
"""

# pylint: disable=missing-class-docstring,missing-function-docstring,protected-access

from __future__ import annotations

from typing import Any, Optional

import pytest

from conductor.core.models import Task, utc_now
from conductor.core.worker import Worker
from conductor.observability.metrics import workflows_total

WORKFLOW_ID = "wf-cond-1"


# ===================================================================
# Fakes
# ===================================================================


def task_row(
    task_id: str,
    node_name: str,
    *,
    status: str = "pending",
    depends_on: Optional[list[str]] = None,
    condition_name: Optional[str] = None,
    payload: Optional[dict[str, Any]] = None,
    result: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Build a task row shaped like ``select_workflow_tasks`` output."""
    return {
        "task_id": task_id,
        "task_type": node_name,
        "node_name": node_name,
        "status": status,
        "depends_on": list(depends_on or []),
        "condition_name": condition_name,
        "payload": payload or {},
        "result": result,
        "workflow_id": WORKFLOW_ID,
        "error_message": None,
    }


class FakeQueries:
    """Minimal in-memory ``QueryBuilder`` stand-in for workflow evaluation."""

    def __init__(
        self,
        rows: list[dict[str, Any]],
        *,
        inputs: Optional[dict[str, Any]] = None,
        transition_result: bool = True,
    ) -> None:
        self.rows = rows
        self.inputs = inputs or {"batch": "b1"}
        self.transition_result = transition_result
        self.skipped: list[tuple[str, str]] = []
        self.blocked: list[tuple[str, str]] = []
        self.propagated: list[tuple[str, str]] = []
        self.transitions: list[tuple[str, str]] = []
        self.workflow_status = "pending"

    async def select_workflow(self, workflow_id: str) -> Optional[dict[str, Any]]:
        return {
            "workflow_id": workflow_id,
            "name": "cond-test",
            "version": 1,
            "status": self.workflow_status,
            "inputs": self.inputs,
            "created_at": utc_now(),
            "updated_at": utc_now(),
        }

    async def select_workflow_tasks(self, workflow_id: str) -> list[dict[str, Any]]:
        return self.rows

    async def skip_node_task(self, task_id: str, error_message: str) -> bool:
        for row in self.rows:
            if row["task_id"] == task_id and row["status"] == "pending":
                row["status"] = "cancelled"
                row["error_message"] = error_message
                self.skipped.append((task_id, error_message))
                return True
        return False

    async def mark_task_blocked(self, task_id: str, error_message: str) -> bool:
        for row in self.rows:
            if row["task_id"] == task_id and row["status"] == "pending":
                row["status"] = "blocked"
                row["error_message"] = error_message
                self.blocked.append((task_id, error_message))
                return True
        return False

    async def mark_dependents_blocked(self, task_id: str, error_message: str) -> list[str]:
        self.propagated.append((task_id, error_message))
        return []

    async def transition_workflow_status(self, workflow_id: str, status: str) -> bool:
        self.transitions.append((workflow_id, status))
        if not self.transition_result:
            return False
        self.workflow_status = status
        return True


def _worker(queries: FakeQueries) -> Worker:
    worker = Worker("postgresql://u:p@localhost/db")
    worker._queries = queries
    return worker


def _root_task(node_name: str = "seed") -> Task:
    return Task(
        task_id="seed-id",
        task_type=node_name,
        payload={},
        workflow_id=WORKFLOW_ID,
        node_name=node_name,
    )


# ===================================================================
# Condition evaluation
# ===================================================================


class TestConditionEvaluation:
    async def test_condition_true_leaves_node_pending(self) -> None:
        seen: list[dict[str, Any]] = []

        async def gate(payload: dict[str, Any]) -> Any:
            seen.append(payload)
            return True

        rows = [
            task_row("seed-id", "seed", status="completed", result={"rows": 3}),
            task_row(
                "gated-id",
                "gated",
                depends_on=["seed-id"],
                condition_name="gate",
                payload={"batch": "b1", "step": "gated"},
            ),
        ]
        queries = FakeQueries(rows)
        worker = _worker(queries)
        worker.task("gate")(gate)

        await worker._evaluate_dependent_conditions(_root_task())

        assert rows[1]["status"] == "pending"
        assert queries.skipped == []
        assert len(seen) == 1
        payload = seen[0]
        assert payload["workflow_id"] == WORKFLOW_ID
        assert payload["node"] == "gated"
        assert payload["inputs"] == {"batch": "b1"}
        assert payload["payload"] == {"batch": "b1", "step": "gated"}
        assert payload["upstream"] == {"seed": {"rows": 3}}

    async def test_condition_false_skips_node(self) -> None:
        async def gate(payload: dict[str, Any]) -> Any:
            return False

        rows = [
            task_row("seed-id", "seed", status="completed"),
            task_row("gated-id", "gated", depends_on=["seed-id"], condition_name="gate"),
        ]
        queries = FakeQueries(rows)
        worker = _worker(queries)
        worker.task("gate")(gate)

        await worker._evaluate_dependent_conditions(_root_task())

        assert rows[1]["status"] == "cancelled"
        assert rows[1]["error_message"] == "condition 'gate' was false"
        assert queries.skipped == [("gated-id", "condition 'gate' was false")]

    async def test_condition_none_skips_node(self) -> None:
        async def gate(payload: dict[str, Any]) -> Any:
            return None

        rows = [
            task_row("seed-id", "seed", status="completed"),
            task_row("gated-id", "gated", depends_on=["seed-id"], condition_name="gate"),
        ]
        queries = FakeQueries(rows)
        worker = _worker(queries)
        worker.task("gate")(gate)

        await worker._evaluate_dependent_conditions(_root_task())

        assert rows[1]["status"] == "cancelled"

    async def test_condition_raises_blocks_node(self) -> None:
        async def gate(payload: dict[str, Any]) -> Any:
            raise RuntimeError("cond boom")

        rows = [
            task_row("seed-id", "seed", status="completed"),
            task_row("gated-id", "gated", depends_on=["seed-id"], condition_name="gate"),
        ]
        queries = FakeQueries(rows)
        worker = _worker(queries)
        worker.task("gate")(gate)

        await worker._evaluate_dependent_conditions(_root_task())

        assert rows[1]["status"] == "blocked"
        assert "condition 'gate' failed: cond boom" in rows[1]["error_message"]
        assert queries.skipped == []
        # Blocking propagates transitively from the newly blocked node.
        assert any(task_id == "gated-id" for task_id, _ in queries.propagated)

    async def test_missing_condition_handler_blocks_node(self) -> None:
        rows = [
            task_row("seed-id", "seed", status="completed"),
            task_row("gated-id", "gated", depends_on=["seed-id"], condition_name="ghost"),
        ]
        queries = FakeQueries(rows)
        worker = _worker(queries)

        await worker._evaluate_dependent_conditions(_root_task())

        assert rows[1]["status"] == "blocked"
        assert "condition handler 'ghost' is not registered" in rows[1]["error_message"]

    async def test_condition_waits_for_all_dependencies(self) -> None:
        calls: list[dict[str, Any]] = []

        async def gate(payload: dict[str, Any]) -> Any:
            calls.append(payload)
            return True

        rows = [
            task_row("a-id", "a", status="completed", result={"v": "a"}),
            task_row("b-id", "b", status="pending", result=None),
            task_row(
                "join-id",
                "join",
                depends_on=["a-id", "b-id"],
                condition_name="gate",
            ),
        ]
        queries = FakeQueries(rows)
        worker = _worker(queries)
        worker.task("gate")(gate)

        # ``b`` is still pending: the join condition must not be evaluated.
        await worker._evaluate_dependent_conditions(
            Task(task_id="a-id", task_type="a", payload={}, workflow_id=WORKFLOW_ID, node_name="a")
        )
        assert calls == []

        # Once ``b`` completes, the condition runs with both upstream results.
        rows[1]["status"] = "completed"
        rows[1]["result"] = {"v": "b"}
        await worker._evaluate_dependent_conditions(
            Task(task_id="b-id", task_type="b", payload={}, workflow_id=WORKFLOW_ID, node_name="b")
        )
        assert len(calls) == 1
        assert calls[0]["upstream"] == {"a": {"v": "a"}, "b": {"v": "b"}}


class TestConditionIdempotency:
    async def test_skip_is_idempotent(self) -> None:
        calls: list[dict[str, Any]] = []

        async def gate(payload: dict[str, Any]) -> Any:
            calls.append(payload)
            return False

        rows = [
            task_row("seed-id", "seed", status="completed"),
            task_row("gated-id", "gated", depends_on=["seed-id"], condition_name="gate"),
        ]
        queries = FakeQueries(rows)
        worker = _worker(queries)
        worker.task("gate")(gate)

        await worker._evaluate_dependent_conditions(_root_task())
        await worker._evaluate_dependent_conditions(_root_task())

        # Second evaluation is a no-op: the node is no longer pending.
        assert len(calls) == 1
        assert queries.skipped == [("gated-id", "condition 'gate' was false")]

    async def test_skip_chain_evaluates_downstream(self) -> None:
        async def gate(payload: dict[str, Any]) -> Any:
            return False

        rows = [
            task_row("a-id", "a", status="completed"),
            task_row("b-id", "b", depends_on=["a-id"], condition_name="gate"),
            task_row("c-id", "c", depends_on=["b-id"], condition_name="gate"),
        ]
        queries = FakeQueries(rows)
        worker = _worker(queries)
        worker.task("gate")(gate)

        await worker._evaluate_dependent_conditions(
            Task(task_id="a-id", task_type="a", payload={}, workflow_id=WORKFLOW_ID, node_name="a")
        )

        assert rows[1]["status"] == "cancelled"
        assert rows[2]["status"] == "cancelled"
        assert [tid for tid, _ in queries.skipped] == ["b-id", "c-id"]

    async def test_plain_task_without_workflow_is_noop(self) -> None:
        rows = [task_row("seed-id", "seed", status="completed")]
        queries = FakeQueries(rows)
        worker = _worker(queries)

        await worker._evaluate_dependent_conditions(
            Task(task_id="plain-id", task_type="plain", payload={})
        )

        assert queries.skipped == []
        assert queries.blocked == []


# ===================================================================
# Workflow status refresh
# ===================================================================


class TestRefreshWorkflowStatus:
    async def test_terminal_status_records_metrics(self, monkeypatch: pytest.MonkeyPatch) -> None:
        rows = [
            task_row("a-id", "a", status="completed"),
            task_row("b-id", "b", status="cancelled"),
        ]
        queries = FakeQueries(rows)
        worker = _worker(queries)

        counter_calls: list[str] = []
        duration_calls: list[float] = []
        monkeypatch.setattr(
            "conductor.core.worker.inc_workflows",
            lambda status: counter_calls.append(status),
        )
        monkeypatch.setattr(
            "conductor.core.worker.observe_workflow_duration",
            lambda seconds: duration_calls.append(seconds),
        )

        await worker._refresh_workflow_status(WORKFLOW_ID)

        assert queries.transitions == [(WORKFLOW_ID, "completed")]
        assert counter_calls == ["completed"]
        assert len(duration_calls) == 1

    async def test_lost_terminal_race_does_not_double_count(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rows = [task_row("a-id", "a", status="failed")]
        queries = FakeQueries(rows, transition_result=False)
        worker = _worker(queries)

        counter_calls: list[str] = []
        monkeypatch.setattr(
            "conductor.core.worker.inc_workflows",
            lambda status: counter_calls.append(status),
        )

        await worker._refresh_workflow_status(WORKFLOW_ID)

        assert queries.transitions == [(WORKFLOW_ID, "failed")]
        assert counter_calls == []

    async def test_non_terminal_status_records_no_metrics(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        rows = [
            task_row("a-id", "a", status="completed"),
            task_row("b-id", "b", status="pending"),
        ]
        queries = FakeQueries(rows)
        worker = _worker(queries)

        counter_calls: list[str] = []
        monkeypatch.setattr(
            "conductor.core.worker.inc_workflows",
            lambda status: counter_calls.append(status),
        )

        await worker._refresh_workflow_status(WORKFLOW_ID)

        assert queries.transitions == [(WORKFLOW_ID, "pending")]
        assert counter_calls == []

    async def test_no_workflow_id_is_noop(self) -> None:
        queries = FakeQueries([])
        worker = _worker(queries)
        await worker._refresh_workflow_status(None)
        assert queries.transitions == []

    def test_workflow_counter_is_registered(self) -> None:
        """The workflows counter family exists even before any workflow runs."""
        assert workflows_total._name == "conductor_workflows"
