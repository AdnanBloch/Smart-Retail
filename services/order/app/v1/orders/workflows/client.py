"""The API side of Temporal for order: start, query, signal, describe.

Implements ``OrderRepo``'s ``OrderWorkflows``. Every call is bounded, so an
endpoint answers 503 promptly when Temporal is down.

Built in main.py (``app.state.workflows``) and in tasks/maintenance.py
``resume``. Callers: ``OrderRepo.place`` (``start``), ``OrderRepo
.request_cancellation`` (``state``, ``request_cancellation``), routes.py
``order_workflow`` (``describe``) and ``resume_unstarted`` (``start``,
``run_id``). Nothing here runs saga code: each call only talks to the Temporal
server, and the workflow side is in order_workflow.py, run by order-worker.
"""

import asyncio
import uuid
from datetime import timedelta
from typing import Any

from temporalio.client import WorkflowHandle
from temporalio.common import WorkflowIDReusePolicy

from app.core.config import Settings
from app.v1.orders.workflows import types as t
from smartretail_common.temporal import TemporalClientFactory

CALL_TIMEOUT_SECONDS = 5


class TemporalOrderWorkflows:
    def __init__(self, factory: TemporalClientFactory, settings: Settings) -> None:
        self.factory = factory
        self.settings = settings

    async def _handle(self, workflow_id: str) -> WorkflowHandle[Any, Any]:
        client = await asyncio.wait_for(self.factory.get(), CALL_TIMEOUT_SECONDS)
        return client.get_workflow_handle(workflow_id)

    async def start(
        self,
        *,
        order_id: uuid.UUID,
        workflow_id: str,
        correlation_id: str | None,
        payment_method: str,
    ) -> str:
        handle = await self.start_handle(
            order_id=order_id,
            workflow_id=workflow_id,
            correlation_id=correlation_id,
            payment_method=payment_method,
        )
        return handle.result_run_id or ""

    async def start_handle(
        self,
        *,
        order_id: uuid.UUID,
        workflow_id: str,
        correlation_id: str | None,
        payment_method: str,
    ) -> WorkflowHandle[Any, Any]:
        # Ctrl-click on start_workflow opens the Temporal SDK, not order code.
        # This call asks the Temporal server to record "WorkflowExecutionStarted"
        # for id order-{id} on task queue order-lifecycle, and returns. No saga
        # code runs here or in this process. order-worker (worker.py) polls that
        # queue and runs OrderWorkflow.run (order_workflow.py). Walkthrough §8.
        client = await asyncio.wait_for(self.factory.get(), CALL_TIMEOUT_SECONDS)
        return await asyncio.wait_for(
            client.start_workflow(
                t.WORKFLOW_NAME,
                t.OrderInput(str(order_id), correlation_id, payment_method),
                id=workflow_id,
                task_queue=self.settings.order_task_queue,
                execution_timeout=timedelta(
                    seconds=self.settings.order_workflow_execution_timeout_seconds
                ),
                # Second line of defence behind the idempotency key (Q3).
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            ),
            CALL_TIMEOUT_SECONDS,
        )

    async def run_id(self, workflow_id: str) -> str:
        """The run id of an existing workflow (``resume_unstarted_orders`` after a
        duplicate start: the workflow did start, only its run id was not recorded)."""
        handle = await self._handle(workflow_id)
        description = await asyncio.wait_for(handle.describe(), CALL_TIMEOUT_SECONDS)
        return description.run_id

    async def state(self, workflow_id: str) -> dict[str, Any]:
        # A query by name: answered by OrderWorkflow.get_state (@workflow.query
        # name=GET_STATE_QUERY) inside order-worker; it reads, changes nothing.
        handle = await self._handle(workflow_id)
        result: dict[str, Any] = await asyncio.wait_for(
            handle.query(t.GET_STATE_QUERY), CALL_TIMEOUT_SECONDS
        )
        return result

    async def request_cancellation(
        self, workflow_id: str, *, actor: str, reason: str | None
    ) -> None:
        # A signal by name: handled by OrderWorkflow.request_cancellation
        # (@workflow.signal name=CANCEL_SIGNAL). Temporal stores it and returns at
        # once; the handler only sets a flag that run() checks between steps.
        handle = await self._handle(workflow_id)
        await asyncio.wait_for(
            handle.signal(t.CANCEL_SIGNAL, t.CancelRequest(actor, reason)), CALL_TIMEOUT_SECONDS
        )

    async def describe(self, workflow_id: str) -> dict[str, Any]:
        """``GET /orders/{id}/workflow``: ``describe`` combined with ``get_state``."""
        handle = await self._handle(workflow_id)
        description = await asyncio.wait_for(handle.describe(), CALL_TIMEOUT_SECONDS)
        try:
            state = await self.state(workflow_id)
        except Exception:  # a closed workflow with no worker cannot answer a query
            state = {}
        return {
            "run_id": description.run_id,
            "execution_status": description.status.name if description.status else None,
            "started_at": description.start_time,
            "closed_at": description.close_time,
            "stage": state.get("stage"),
            "failure_reason": state.get("failure_reason"),
            "cancel_requested": state.get("cancel_requested"),
        }
