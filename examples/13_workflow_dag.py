"""
Example 13 — Workflow DAGs: fan-out, conditional nodes, versioning.

Demonstrates ``submit_workflow()``: a workflow is a DAG of nodes submitted in
one call.  Independent nodes fan out once their shared dependency completes,
``condition`` handlers skip nodes that should not run, and versions of a
workflow name are immutable (``next_workflow_version()`` picks the next free
version).

Run (PostgreSQL must be reachable):::

    python examples/13_workflow_dag.py

Expected output (paraphrased):::

    Submitted nightly_report v1 -> <workflow id>
    extract      completed
    clean_left   completed
    clean_right  completed
    load         completed
    notify       cancelled   (condition 'should_notify' was false)
    workflow status: completed
"""

from __future__ import annotations

import asyncio
import os
from typing import Any

from conductor import TaskQueue, Worker, Workflow, WorkflowStatus

DB_URL = os.environ.get("DATABASE_URL", "postgresql://conductor:conductor@localhost:5432/conductor")


async def main() -> None:
    queue = TaskQueue(database_url=DB_URL, pool_min_size=1, pool_max_size=2)
    await queue.connect()

    dag = (
        Workflow("nightly_report")
        .with_inputs(batch="2026-12-23")
        .add_task("extract", "etl.extract")
        .add_task("clean_left", "etl.clean", depends_on=["extract"], payload={"half": "left"})
        .add_task("clean_right", "etl.clean", depends_on=["extract"], payload={"half": "right"})
        .add_task("load", "etl.load", depends_on=["clean_left", "clean_right"])
        .add_task(
            "notify",
            "etl.notify",
            depends_on=["load"],
            condition="should_notify",
            payload={"important": False},
        )
    )

    # Versions are immutable per (name, version); pick the next free one so
    # the example can be re-run against the same database.
    version = await queue.next_workflow_version(dag.name)
    workflow_id = await queue.submit_workflow(dag, version=version)
    print(f"Submitted {dag.name} v{version} -> {workflow_id}")

    async with Worker(
        database_url=DB_URL,
        worker_id="workflow-example",
        pool_min_size=1,
        pool_max_size=2,
        metrics_enabled=False,
        health_enabled=False,
    ) as worker:

        @worker.task("etl.extract")
        async def extract(payload: dict[str, Any]) -> dict[str, Any]:
            return {"rows": 100, "batch": payload["batch"]}

        @worker.task("etl.clean")
        async def clean(payload: dict[str, Any]) -> dict[str, Any]:
            await asyncio.sleep(0.05)
            return {"rows": 50, "half": payload["half"]}

        @worker.task("etl.load")
        async def load(payload: dict[str, Any]) -> dict[str, Any]:
            return {"loaded": True}

        @worker.task("etl.notify")
        async def notify(payload: dict[str, Any]) -> dict[str, Any]:
            return {"notified": True}

        @worker.task("should_notify")
        async def should_notify(payload: dict[str, Any]) -> bool:
            # Truthy runs the node; falsy skips it (marked cancelled).
            return bool(payload["payload"].get("important"))

        for _ in range(40):
            await worker.run_once()
            fetched = await queue.get_workflow(workflow_id)
            if fetched is not None and fetched.status in (
                WorkflowStatus.COMPLETED,
                WorkflowStatus.FAILED,
            ):
                break
            await asyncio.sleep(0.05)

    rows = await queue._query.select_workflow_tasks(workflow_id)
    for row in rows:
        reason = f"   ({row['error_message']})" if row.get("error_message") else ""
        print(f"{row['node_name']:<12} {row['status']}{reason}")

    fetched = await queue.get_workflow(workflow_id)
    status = fetched.status if fetched is not None else "unknown"
    print(f"workflow status: {status}")

    versions = await queue.list_workflow_versions(dag.name)
    print(f"versions of '{dag.name}': {[v.version for v in versions]}")

    await queue.disconnect()
    print("Done. Workflows fan out, skip conditional nodes, and version immutably.")


if __name__ == "__main__":
    asyncio.run(main())
