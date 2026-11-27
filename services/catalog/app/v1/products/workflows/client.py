"""The API side of Temporal for catalog: start a publish, ask whether one runs,
read its current step. Implements ``PublishingRepo``'s ``PublishStarter``.

Built in main.py (``app.state.publish_starter``) and handed to ``PublishingRepo``
by products/dependencies.py publishing_repo. Called only from publishing_repo.py:
``accept`` calls ``start`` and ``is_running``; ``status`` calls ``current_step``.
Nothing here runs the workflow: it runs in catalog-worker (worker.py).
Walkthrough: docs/walkthroughs/02-product-publishing.md §2.
"""

import asyncio
from datetime import timedelta
from typing import Any

from temporalio.client import WorkflowExecutionStatus, WorkflowHandle
from temporalio.common import WorkflowIDReusePolicy
from temporalio.service import RPCError, RPCStatusCode

from app.core.config import Settings
from app.v1.products.workflows import types as t
from smartretail_common.temporal import TemporalClientFactory

# The endpoint must answer promptly when Temporal is down (CAT-9 returns 503).
CALL_TIMEOUT_SECONDS = 5


class TemporalPublishStarter:
    def __init__(self, factory: TemporalClientFactory, settings: Settings) -> None:
        self.factory = factory
        self.settings = settings

    async def start(
        self, *, product_id: Any, workflow_id: str, actor_id: str, correlation_id: str | None
    ) -> None:
        await self.start_handle(
            product_id=product_id,
            workflow_id=workflow_id,
            actor_id=actor_id,
            correlation_id=correlation_id,
        )

    async def start_handle(
        self, *, product_id: Any, workflow_id: str, actor_id: str, correlation_id: str | None
    ) -> WorkflowHandle[Any, Any]:
        client = await asyncio.wait_for(self.factory.get(), CALL_TIMEOUT_SECONDS)
        return await asyncio.wait_for(
            # Ctrl-click opens the Temporal SDK. This only records 'started';
            # ProductPublishingWorkflow.run (publishing.py) runs in the catalog-worker container on
            # queue catalog-publishing. Walkthrough: docs/walkthroughs/02-product-publishing.md §3.
            client.start_workflow(
                t.WORKFLOW_NAME,
                t.PublishInput(str(product_id), workflow_id, actor_id, correlation_id),
                id=workflow_id,
                task_queue=self.settings.publish_task_queue,
                execution_timeout=timedelta(
                    seconds=self.settings.publish_workflow_execution_timeout_seconds
                ),
                # A second line of defence behind the status guard (CAT-7).
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            ),
            CALL_TIMEOUT_SECONDS,
        )

    # accept() asks this when the product is already ``publishing``: running → 409,
    # not running (a crashed start) → the stuck row is recovered (CAT-D30).
    async def is_running(self, workflow_id: str) -> bool:
        client = await asyncio.wait_for(self.factory.get(), CALL_TIMEOUT_SECONDS)
        try:
            description = await asyncio.wait_for(
                client.get_workflow_handle(workflow_id).describe(), CALL_TIMEOUT_SECONDS
            )
        except RPCError as exc:
            if exc.status == RPCStatusCode.NOT_FOUND:
                return False
            raise
        return description.status == WorkflowExecutionStatus.RUNNING

    # A Temporal query, answered by ProductPublishingWorkflow.current_step (publishing.py)
    # from the worker's memory; it needs catalog-worker up to answer.
    async def current_step(self, workflow_id: str) -> dict[str, Any] | None:
        client = await asyncio.wait_for(self.factory.get(), CALL_TIMEOUT_SECONDS)
        result: dict[str, Any] = await asyncio.wait_for(
            client.get_workflow_handle(workflow_id).query(t.CURRENT_STEP_QUERY),
            CALL_TIMEOUT_SECONDS,
        )
        return result
