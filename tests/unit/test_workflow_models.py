"""
Unit tests for workflow DAG models (``Workflow``, ``WorkflowNode``,
``WorkflowStatus``).

Covers builder validation, DAG validation (unknown deps, cycles), and
serialisation round-trips.
"""

from __future__ import annotations

from typing import Any

import pytest

from conductor.core.models import (
    Workflow,
    WorkflowNode,
    WorkflowStatus,
)
from conductor.exceptions import TaskError

# ===================================================================
# WorkflowStatus
# ===================================================================


class TestWorkflowStatus:
    """Verify the WorkflowStatus enum values and conversions."""

    def test_values(self) -> None:
        assert WorkflowStatus.PENDING.value == "pending"
        assert WorkflowStatus.RUNNING.value == "running"
        assert WorkflowStatus.COMPLETED.value == "completed"
        assert WorkflowStatus.FAILED.value == "failed"
        assert WorkflowStatus.CANCELLED.value == "cancelled"

    def test_str(self) -> None:
        assert str(WorkflowStatus.RUNNING) == "running"

    def test_membership(self) -> None:
        assert WorkflowStatus("failed") in set(WorkflowStatus)
        with pytest.raises(ValueError):
            WorkflowStatus("nonexistent")


# ===================================================================
# WorkflowNode
# ===================================================================


class TestWorkflowNode:
    """Verify WorkflowNode defaults and serialisation."""

    def test_defaults(self) -> None:
        node = WorkflowNode(name="extract")
        assert node.handler is None
        assert node.payload == {}
        assert node.depends_on == []
        assert node.route == "default"
        assert node.priority == 0
        assert node.condition is None

    def test_roundtrip(self) -> None:
        node = WorkflowNode(
            name="transform",
            handler="h",
            payload={"k": "v"},
            depends_on=["extract"],
            route="etl",
            priority=5,
            condition="gate",
        )
        restored = WorkflowNode.from_dict(node.to_dict())
        assert restored == node
        # depends_on must be a fresh list, not shared state.
        assert restored.depends_on is not node.depends_on


# ===================================================================
# Workflow builder
# ===================================================================


class TestWorkflowBuilder:
    """Verify add_task / with_inputs validation and chaining."""

    def test_add_task_chaining(self) -> None:
        wf = Workflow("pipe")
        result = wf.add_task("a").add_task("b", depends_on=["a"])
        assert result is wf
        assert [n.name for n in wf.nodes] == ["a", "b"]
        assert wf.nodes[1].depends_on == ["a"]

    def test_empty_name_rejected(self) -> None:
        with pytest.raises(TaskError, match="non-empty"):
            Workflow("pipe").add_task("")
        with pytest.raises(TaskError, match="non-empty"):
            Workflow("pipe").add_task("   ")

    def test_duplicate_name_rejected(self) -> None:
        wf = Workflow("pipe").add_task("a")
        with pytest.raises(TaskError, match="Duplicate"):
            wf.add_task("a")

    def test_self_dependency_rejected(self) -> None:
        with pytest.raises(TaskError, match="depends on itself"):
            Workflow("pipe").add_task("a", depends_on=["a"])

    def test_empty_route_rejected(self) -> None:
        with pytest.raises(TaskError, match="route"):
            Workflow("pipe").add_task("a", route="")

    def test_priority_bounds(self) -> None:
        Workflow("pipe").add_task("lo", priority=-100)
        Workflow("pipe").add_task("hi", priority=100)
        with pytest.raises(TaskError, match="priority"):
            Workflow("pipe").add_task("bad", priority=101)
        with pytest.raises(TaskError, match="priority"):
            Workflow("pipe").add_task("bad2", priority="5")  # type: ignore[arg-type]

    def test_payload_is_copied(self) -> None:
        payload: dict[str, Any] = {"k": "v"}
        wf = Workflow("pipe").add_task("a", payload=payload)
        payload["k"] = "mutated"
        assert wf.nodes[0].payload == {"k": "v"}

    def test_with_inputs_merges(self) -> None:
        wf = Workflow("pipe").with_inputs(batch="b1", env="prod")
        wf.with_inputs(env="staging", extra=1)
        assert wf.inputs == {"batch": "b1", "env": "staging", "extra": 1}

    def test_node_metadata_preserved(self) -> None:
        wf = Workflow("pipe").add_task(
            "a",
            handler="h",
            payload={"k": "v"},
            route="etl",
            priority=7,
            condition="gate",
        )
        node = wf.nodes[0]
        assert node.handler == "h"
        assert node.payload == {"k": "v"}
        assert node.route == "etl"
        assert node.priority == 7
        assert node.condition == "gate"


# ===================================================================
# Workflow.validate()
# ===================================================================


class TestWorkflowValidate:
    """Verify DAG validation: unknown deps and cycle detection."""

    def test_empty_workflow_valid(self) -> None:
        Workflow("pipe").validate()  # no raise

    def test_linear_dag_valid(self) -> None:
        (
            Workflow("pipe")
            .add_task("a")
            .add_task("b", depends_on=["a"])
            .add_task("c", depends_on=["b"])
            .validate()
        )

    def test_diamond_dag_valid(self) -> None:
        (
            Workflow("diamond")
            .add_task("root")
            .add_task("left", depends_on=["root"])
            .add_task("right", depends_on=["root"])
            .add_task("join", depends_on=["left", "right"])
            .validate()
        )

    def test_unknown_dependency_rejected(self) -> None:
        wf = Workflow("pipe").add_task("a").add_task("b", depends_on=["ghost"])
        with pytest.raises(TaskError, match="unknown node 'ghost'"):
            wf.validate()

    def test_simple_cycle_rejected(self) -> None:
        wf = Workflow("pipe").add_task("a").add_task("b", depends_on=["a"])
        wf.nodes[0].depends_on  # sanity: a has no deps
        # Close the loop by mutating b's dependency graph via a second edge.
        object.__setattr__(wf.nodes[0], "depends_on", ["b"])  # a -> b -> a
        with pytest.raises(TaskError, match="cycle"):
            wf.validate()

    def test_longer_cycle_rejected(self) -> None:
        wf = (
            Workflow("pipe")
            .add_task("a")
            .add_task("b", depends_on=["a"])
            .add_task("c", depends_on=["b"])
        )
        object.__setattr__(wf.nodes[0], "depends_on", ["c"])
        with pytest.raises(TaskError, match="cycle"):
            wf.validate()

    def test_cycle_error_lists_cyclic_nodes(self) -> None:
        wf = Workflow("pipe").add_task("a").add_task("b", depends_on=["a"])
        object.__setattr__(wf.nodes[0], "depends_on", ["b"])
        with pytest.raises(TaskError, match=r"\['a', 'b'\]"):
            wf.validate()


# ===================================================================
# Workflow serialisation
# ===================================================================


class TestWorkflowSerialization:
    """Verify to_dict / from_dict round-trips."""

    def _sample(self) -> Workflow:
        return (
            Workflow("etl")
            .with_inputs(batch="b1")
            .add_task("extract", payload={"step": "e"})
            .add_task("transform", depends_on=["extract"], route="etl", priority=3)
            .add_task("load", depends_on=["transform"])
        )

    def test_roundtrip(self) -> None:
        wf = self._sample()
        restored = Workflow.from_dict(wf.to_dict())
        assert restored.workflow_id == wf.workflow_id
        assert restored.name == wf.name
        assert restored.inputs == wf.inputs
        assert restored.status == WorkflowStatus.PENDING
        assert [n.name for n in restored.nodes] == ["extract", "transform", "load"]
        assert restored.nodes[1].depends_on == ["extract"]
        assert restored.nodes[1].route == "etl"
        assert restored.nodes[1].priority == 3

    def test_to_dict_is_json_friendly(self) -> None:
        import json

        wf = self._sample()
        data = wf.to_dict()
        assert data["status"] == "pending"
        assert isinstance(data["nodes"], list)
        # Must survive a JSON round-trip (no datetime/enum leakage).
        assert Workflow.from_dict(json.loads(json.dumps(data))).name == "etl"

    def test_from_dict_defaults(self) -> None:
        wf = Workflow.from_dict({"name": "bare", "workflow_id": "w-1"})
        assert wf.nodes == []
        assert wf.inputs == {}
        assert wf.version == 1
        assert wf.status == WorkflowStatus.PENDING
        assert wf.created_at is not None
