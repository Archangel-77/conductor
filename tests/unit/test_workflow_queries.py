"""
Unit tests for workflow query methods on ``QueryBuilder``.

Uses a recording pool double so SQL rendering, parameter binding, and
validation can be asserted without a live database.
"""

from __future__ import annotations

from typing import Any

import pytest

from conductor.db.backends.base import SqlDialect
from conductor.db.backends.mysql import MySqlDialect
from conductor.db.backends.postgres import PostgresDialect
from conductor.db.backends.sqlite import SqliteDialect
from conductor.db.queries import QueryBuilder, _validate_workflow_status
from conductor.exceptions import TaskError

POSTGRES = PostgresDialect()
SQLITE = SqliteDialect()
MYSQL = MySqlDialect()


# ===================================================================
# Recording pool double
# ===================================================================


class _RecordingPool:
    """Records every statement and its parameters; returns canned rows."""

    def __init__(
        self,
        rows: list[Any] | None = None,
        row: Any = None,
        rowcount: int = 1,
    ) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self._rows = rows or []
        self._row = row
        self._rowcount = rowcount

    def _record(self, query: str, args: tuple[Any, ...]) -> None:
        self.calls.append((" ".join(query.split()), args))

    async def execute(self, query: str, *args: Any) -> int:
        self._record(query, args)
        return self._rowcount

    async def fetch(self, query: str, *args: Any) -> list[Any]:
        self._record(query, args)
        return self._rows

    async def fetchrow(self, query: str, *args: Any) -> Any:
        self._record(query, args)
        return self._row

    async def fetchval(self, query: str, *args: Any) -> Any:
        self._record(query, args)
        return None


def _builder(
    dialect: SqlDialect,
    rows: list[Any] | None = None,
    row: Any = None,
    rowcount: int = 1,
) -> tuple[QueryBuilder, _RecordingPool]:
    pool = _RecordingPool(rows=rows, row=row, rowcount=rowcount)
    return QueryBuilder(pool, dialect=dialect), pool


# ===================================================================
# Validation helper
# ===================================================================


class TestValidateWorkflowStatus:
    """Verify the private status validator."""

    @pytest.mark.parametrize("status", ["pending", "running", "completed", "failed", "cancelled"])
    def test_valid(self, status: str) -> None:
        _validate_workflow_status(status)

    def test_invalid(self) -> None:
        with pytest.raises(ValueError, match="Invalid workflow status"):
            _validate_workflow_status("blocked")


# ===================================================================
# insert_workflow
# ===================================================================


class TestInsertWorkflow:
    """Verify workflow insert SQL and parameter binding."""

    def _workflow(self) -> dict[str, Any]:
        return {
            "workflow_id": "wf-1",
            "name": "etl",
            "version": 2,
            "status": "pending",
            "inputs": {"batch": "b1"},
            "created_at": None,
            "updated_at": None,
        }

    @pytest.mark.asyncio
    async def test_insert_columns_and_params(self) -> None:
        qb, pool = _builder(POSTGRES, row={"workflow_id": "wf-1"})
        await qb.insert_workflow(self._workflow())
        query, args = pool.calls[0]
        assert "INSERT INTO conductor_workflows" in query
        for column in (
            "workflow_id",
            "name",
            "version",
            "status",
            "inputs",
            "created_at",
            "updated_at",
        ):
            assert column in query
        assert args[0] == "wf-1"
        assert args[1] == "etl"
        assert args[2] == 2
        assert args[3] == "pending"
        # inputs is a JSON column: bound as a JSON-encoded string.
        assert "b1" in str(args[4])
        assert "RETURNING workflow_id" in query

    @pytest.mark.asyncio
    async def test_insert_empty_id_rejected(self) -> None:
        qb, _ = _builder(POSTGRES)
        with pytest.raises(ValueError, match="workflow_id"):
            await qb.insert_workflow({"workflow_id": "", "name": "etl"})

    @pytest.mark.asyncio
    async def test_insert_empty_name_rejected(self) -> None:
        qb, _ = _builder(POSTGRES)
        with pytest.raises(ValueError, match="name"):
            await qb.insert_workflow({"workflow_id": "wf-1", "name": ""})

    @pytest.mark.asyncio
    async def test_insert_duplicate_rejected(self) -> None:
        # No RETURNING row means the conflict clause swallowed the insert.
        qb, _ = _builder(POSTGRES, row=None)
        with pytest.raises(TaskError, match="already exists"):
            await qb.insert_workflow(self._workflow())


# ===================================================================
# select_workflow / select_workflows
# ===================================================================


class TestSelectWorkflow:
    """Verify workflow selects."""

    @pytest.mark.asyncio
    async def test_select_by_id(self) -> None:
        qb, pool = _builder(POSTGRES, row={"workflow_id": "wf-1", "name": "etl"})
        row = await qb.select_workflow("wf-1")
        query, args = pool.calls[0]
        assert "SELECT * FROM conductor_workflows" in query
        assert "$1" in query
        assert args == ("wf-1",)
        assert row is not None and row["workflow_id"] == "wf-1"

    @pytest.mark.asyncio
    async def test_select_by_id_missing(self) -> None:
        qb, _ = _builder(POSTGRES, row=None)
        assert await qb.select_workflow("wf-1") is None

    @pytest.mark.asyncio
    async def test_select_by_id_empty_rejected(self) -> None:
        qb, _ = _builder(POSTGRES)
        with pytest.raises(ValueError, match="workflow_id"):
            await qb.select_workflow("")

    @pytest.mark.asyncio
    async def test_select_list_ordering_and_pagination(self) -> None:
        qb, pool = _builder(POSTGRES)
        await qb.select_workflows(limit=10, offset=20)
        query, args = pool.calls[0]
        assert "ORDER BY created_at DESC" in query
        assert "LIMIT" in query
        assert args == (10, 20)

    @pytest.mark.asyncio
    async def test_select_list_status_filter(self) -> None:
        qb, pool = _builder(POSTGRES)
        await qb.select_workflows(status="running", limit=5)
        query, args = pool.calls[0]
        assert "status" in query
        assert "running" in args

    @pytest.mark.asyncio
    async def test_select_list_invalid_status(self) -> None:
        qb, _ = _builder(POSTGRES)
        with pytest.raises(ValueError, match="Invalid workflow status"):
            await qb.select_workflows(status="blocked")


# ===================================================================
# update_workflow_status
# ===================================================================


class TestUpdateWorkflowStatus:
    """Verify workflow status updates."""

    @pytest.mark.asyncio
    async def test_updates_status_and_timestamp(self) -> None:
        qb, pool = _builder(POSTGRES)
        result = await qb.update_workflow_status("wf-1", "completed")
        query, args = pool.calls[0]
        assert "UPDATE conductor_workflows" in query
        assert "status" in query
        assert "updated_at" in query
        assert args == ("completed", "wf-1")
        assert result is True

    @pytest.mark.asyncio
    async def test_invalid_status_rejected(self) -> None:
        qb, _ = _builder(POSTGRES)
        with pytest.raises(ValueError, match="Invalid workflow status"):
            await qb.update_workflow_status("wf-1", "blocked")

    @pytest.mark.asyncio
    async def test_empty_id_rejected(self) -> None:
        qb, _ = _builder(POSTGRES)
        with pytest.raises(ValueError, match="workflow_id"):
            await qb.update_workflow_status("", "completed")


# ===================================================================
# select_workflow_tasks / select_node_result
# ===================================================================


class TestWorkflowTaskQueries:
    """Verify member-task queries."""

    @pytest.mark.asyncio
    async def test_select_workflow_tasks(self) -> None:
        qb, pool = _builder(POSTGRES)
        await qb.select_workflow_tasks("wf-1")
        query, args = pool.calls[0]
        assert "FROM conductor_tasks" in query
        assert "workflow_id = $1" in query
        assert "ORDER BY created_at ASC" in query
        assert args == ("wf-1",)

    @pytest.mark.asyncio
    async def test_select_node_result(self) -> None:
        qb, pool = _builder(POSTGRES, row={"task_id": "t-1", "result": {"ok": 1}})
        row = await qb.select_node_result("wf-1", "extract")
        query, args = pool.calls[0]
        assert "workflow_id = $1" in query
        assert "node_name = $2" in query
        assert args == ("wf-1", "extract")
        assert row is not None and row["task_id"] == "t-1"

    @pytest.mark.asyncio
    async def test_select_node_result_empty_rejected(self) -> None:
        qb, _ = _builder(POSTGRES)
        with pytest.raises(ValueError, match="node_name"):
            await qb.select_node_result("wf-1", "")


# ===================================================================
# Dialect rendering
# ===================================================================


class TestDialectRendering:
    """Verify placeholders render per dialect."""

    @pytest.mark.asyncio
    async def test_sqlite_placeholders(self) -> None:
        qb, pool = _builder(SQLITE)
        await qb.select_workflow_tasks("wf-1")
        query, _ = pool.calls[0]
        assert "workflow_id = ?" in query

    @pytest.mark.asyncio
    async def test_mysql_placeholders(self) -> None:
        qb, pool = _builder(MYSQL)
        await qb.select_workflow_tasks("wf-1")
        query, _ = pool.calls[0]
        assert "workflow_id = %s" in query


# ===================================================================
# Conditional-node queries
# ===================================================================


class TestSkipNodeTask:
    """Verify the idempotent condition-skip update."""

    @pytest.mark.asyncio
    async def test_sql_and_params(self) -> None:
        qb, pool = _builder(POSTGRES)
        result = await qb.skip_node_task("t-1", "condition 'gate' was false")
        query, args = pool.calls[0]
        assert "UPDATE conductor_tasks" in query
        assert "SET status = 'cancelled'" in query
        assert "error_message = $1" in query
        assert "completed_at = NOW()" in query
        assert "task_id = $2" in query
        assert "AND status = 'pending'" in query
        assert args == ("condition 'gate' was false", "t-1")
        assert result is True

    @pytest.mark.asyncio
    async def test_returns_false_when_not_pending(self) -> None:
        qb, _ = _builder(POSTGRES, rowcount=0)
        assert await qb.skip_node_task("t-1", "reason") is False

    @pytest.mark.asyncio
    async def test_sqlite_placeholders(self) -> None:
        qb, pool = _builder(SQLITE)
        await qb.skip_node_task("t-1", "reason")
        query, args = pool.calls[0]
        assert "error_message = ?" in query
        assert "task_id = ?" in query
        assert args == ("reason", "t-1")


class TestMarkTaskBlocked:
    """Verify the idempotent single-task block update."""

    @pytest.mark.asyncio
    async def test_sql_and_params(self) -> None:
        qb, pool = _builder(POSTGRES)
        result = await qb.mark_task_blocked("t-1", "condition 'gate' failed")
        query, args = pool.calls[0]
        assert "SET status = 'blocked'" in query
        assert "AND status = 'pending'" in query
        assert args == ("condition 'gate' failed", "t-1")
        assert result is True

    @pytest.mark.asyncio
    async def test_returns_false_when_not_pending(self) -> None:
        qb, _ = _builder(POSTGRES, rowcount=0)
        assert await qb.mark_task_blocked("t-1", "reason") is False


class TestTransitionWorkflowStatus:
    """Verify the guarded (non-terminal) workflow status transition."""

    @pytest.mark.asyncio
    async def test_guards_terminal_statuses(self) -> None:
        qb, pool = _builder(POSTGRES)
        result = await qb.transition_workflow_status("wf-1", "completed")
        query, args = pool.calls[0]
        assert "UPDATE conductor_workflows" in query
        assert "status = $1" in query
        assert "workflow_id = $2" in query
        assert "status NOT IN ('completed', 'failed', 'cancelled')" in query
        assert args == ("completed", "wf-1")
        assert result is True

    @pytest.mark.asyncio
    async def test_lost_race_returns_false(self) -> None:
        qb, _ = _builder(POSTGRES, rowcount=0)
        assert await qb.transition_workflow_status("wf-1", "completed") is False

    @pytest.mark.asyncio
    async def test_invalid_status_rejected(self) -> None:
        qb, _ = _builder(POSTGRES)
        with pytest.raises(ValueError, match="Invalid workflow status"):
            await qb.transition_workflow_status("wf-1", "blocked")


# ===================================================================
# Version queries
# ===================================================================


class TestWorkflowVersionQueries:
    """Verify immutable-version lookups and version listing."""

    @pytest.mark.asyncio
    async def test_select_workflow_version(self) -> None:
        qb, pool = _builder(POSTGRES, row={"workflow_id": "wf-1", "version": 2})
        row = await qb.select_workflow_version("etl", 2)
        query, args = pool.calls[0]
        assert "WHERE name = $1" in query
        assert "AND version = $2" in query
        assert "LIMIT 1" in query
        assert args == ("etl", 2)
        assert row is not None and row["version"] == 2

    @pytest.mark.asyncio
    async def test_select_workflow_version_validates(self) -> None:
        qb, _ = _builder(POSTGRES)
        with pytest.raises(ValueError, match="name"):
            await qb.select_workflow_version("", 1)
        with pytest.raises(ValueError, match="version"):
            await qb.select_workflow_version("etl", 0)

    @pytest.mark.asyncio
    async def test_select_workflow_versions_orders_desc(self) -> None:
        qb, pool = _builder(
            POSTGRES,
            rows=[{"workflow_id": "wf-2", "version": 2}, {"workflow_id": "wf-1", "version": 1}],
        )
        rows = await qb.select_workflow_versions("etl")
        query, args = pool.calls[0]
        assert "WHERE name = $1" in query
        assert "ORDER BY version DESC" in query
        assert args == ("etl",)
        assert [r["version"] for r in rows] == [2, 1]

    @pytest.mark.asyncio
    async def test_select_workflow_versions_empty_name_rejected(self) -> None:
        qb, _ = _builder(POSTGRES)
        with pytest.raises(ValueError, match="name"):
            await qb.select_workflow_versions("")
