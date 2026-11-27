"""``ProductPublishingWorkflow`` — Part A §2 as a durable workflow (RFC 0004 §3.1.1.4).

Sequence and compensation only (B1): every rule is in ``PublishingRepo``,
reached through the activities. The steps are ordered so the only act that
makes the product visible — ``mark_published`` — is last and atomic; any
failure before it runs ``record_publish_failure`` and the product returns
to ``draft``. Nothing before step 5 needs undoing because nothing before it
is visible.

Determinism (RFC 0001 PLT-15): no I/O here, time from ``workflow.now()``,
the sandbox stays on. Retry policies and timeouts are CAT-8.

    validate → process_media (per item) → build_search_document → sync_downstream
             → mark_published
    undo (any step fails): record_publish_failure (product back to draft)

HOW TO READ THIS FILE
---------------------
This file does no work itself. It decides WHAT runs next and runs the one
compensation. Two words to know:

* ``self._step`` is the activity running now. It lives only in this
  workflow's memory; the ``current_step`` query returns it, which is what
  ``GET /products/{id}/publish-status`` shows (PublishingRepo.status →
  workflows/client.py TemporalPublishStarter.current_step). On failure it is
  recorded as the failed step. It is NOT the product's status in the database.
* ``self._run_step(NAME, arg)`` runs one activity by string NAME, on the
  ``catalog-publishing`` queue, with ``STEP_OPTIONS[NAME]``. Ctrl-click cannot
  follow it.

WHO STARTS IT
-------------
``POST /api/v1/products/{id}/status`` {"status": "published"}: routes.py
change_status → publishing_repo.py PublishingRepo.accept (commits
``publishing`` first) → workflows/client.py TemporalPublishStarter.start
(``start_workflow``). It runs in the ``catalog-worker`` container (worker.py),
not in the API process.

WHERE EACH STEP REALLY RUNS
---------------------------
Name constants are in types.py. Each one matches an ``@activity.defn(name=...)``
method in activities.py (class ``PublishingActivities``). Each activity opens
its own session and calls one ``PublishingRepo`` method (publishing_repo.py).
worker.py builds the class with MinioStorage, the real InventoryClient and,
in compose, CeleryMediaJobs.

VALIDATE_PRODUCT → activities.validate_product
    → PublishingRepo.validate (read only: still ``publishing`` under this
      workflow id? completeness.py missing_fields; returns the media ids not
      yet ``ready``)
PROCESS_MEDIA (once per media id) → activities.process_media
    → PublishingRepo.media_source (where the original is)
    → media/tasks/process.py: CeleryMediaJobs.run sends the Celery task
      ``smartretail.catalog.process_media`` (media/tasks/jobs.py process_media,
      in catalog-celery) and heartbeats while it waits; InlineMediaJobs when
      CATALOG_MEDIA_VIA_CELERY is off. Both run derive_and_store:
      MinioStorage.get → media/processing.py derive → MinioStorage.put (.webp)
    → PublishingRepo.record_media (media row ``ready`` or ``failed``, audit row)
BUILD_SEARCH_DOCUMENT → activities.build_search_document
    → PublishingRepo.build_search_document → search_document.py build
      (saved on products.search_document; no version bump)
SYNC_DOWNSTREAM → activities.sync_downstream
    → PublishingRepo.stock_payload (active variants)
    → clients/inventory.py InventoryClient.initialise_stock
      (HTTP POST /internal/v1/inventory/stock-items)
    → inventory stock/routes.py initialise_stock_items → stock/repo.py
      StockRepo.initialise (zero-quantity rows; existing rows untouched)
MARK_PUBLISHED → activities.mark_published
    → PublishingRepo.complete (completeness again with ready media, status
      ``published``, audit row and the ``catalog.product.published`` outbox
      row, one commit; already published by this workflow → no-op)

Compensation (undo):
RECORD_PUBLISH_FAILURE → activities.record_publish_failure
    → PublishingRepo.fail (back to ``draft``, a product_publish_failures row
      naming the failed step; already compensated or superseded → no-op)

Every activity is idempotent under its workflow id, so a Temporal retry or
replay is safe. A 4xx DomainError raised in a repo method becomes a
non-retryable ApplicationError (smartretail_common/temporal.py
as_activity_errors; HTTP 4xx from inventory: raise_for_activity), so
business failures go straight to the compensation.
Walkthrough: docs/walkthroughs/02-product-publishing.md §3.
"""

import asyncio
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, CancelledError

with workflow.unsafe.imports_passed_through():
    from app.v1.products.workflows import types as t


def _retry(initial: float, maximum: float, attempts: int, *non_retryable: str) -> RetryPolicy:
    return RetryPolicy(
        initial_interval=timedelta(seconds=initial),
        backoff_coefficient=2.0,
        maximum_interval=timedelta(seconds=maximum),
        maximum_attempts=attempts,
        non_retryable_error_types=list(non_retryable),
    )


# CAT-8: (start_to_close, schedule_to_close, heartbeat, retry)
# _retry(first wait, longest wait, max attempts (0 = no limit), errors NOT to retry).
# The non-retryable names are DomainError class names (ProductIncomplete,
# PublishSuperseded in core/errors.py) or business_failure types raised in
# activities.py (MediaUndecodable). business_failure already marks them
# non-retryable, so these lists are a second guard.
# PROCESS_MEDIA's 3 attempts must match Settings.publish_media_max_attempts:
# activities.process_media uses that setting to know its last attempt.
STEP_OPTIONS: dict[str, dict[str, Any]] = {
    t.VALIDATE_PRODUCT: {
        "start_to_close_timeout": timedelta(seconds=10),
        "schedule_to_close_timeout": timedelta(minutes=1),
        "retry_policy": _retry(1, 10, 5, "ProductIncomplete", "PublishSuperseded"),
    },
    t.PROCESS_MEDIA: {
        "start_to_close_timeout": timedelta(minutes=5),
        "schedule_to_close_timeout": timedelta(minutes=20),
        "heartbeat_timeout": timedelta(seconds=30),
        "retry_policy": _retry(2, 30, 3, "MediaUndecodable", "PublishSuperseded"),
    },
    t.BUILD_SEARCH_DOCUMENT: {
        "start_to_close_timeout": timedelta(seconds=30),
        "schedule_to_close_timeout": timedelta(minutes=2),
        "retry_policy": _retry(1, 10, 5, "PublishSuperseded"),
    },
    t.SYNC_DOWNSTREAM: {
        "start_to_close_timeout": timedelta(seconds=30),
        "schedule_to_close_timeout": timedelta(minutes=5),
        "retry_policy": _retry(1, 30, 8),
    },
    t.MARK_PUBLISHED: {
        "start_to_close_timeout": timedelta(seconds=10),
        "schedule_to_close_timeout": timedelta(minutes=2),
        "retry_policy": _retry(1, 10, 10, "ProductIncomplete", "PublishSuperseded"),
    },
    # A compensation must eventually happen: unlimited attempts within 24 h.
    t.RECORD_PUBLISH_FAILURE: {
        "start_to_close_timeout": timedelta(seconds=10),
        "schedule_to_close_timeout": timedelta(hours=24),
        "retry_policy": _retry(1, 300, 0),
    },
}


def failure_reason(err: BaseException) -> str:
    """The innermost message: what the failing activity said, not Temporal's wrapper."""
    cause: BaseException | None = err
    while isinstance(cause, ActivityError) and cause.cause is not None:
        cause = cause.cause
    if isinstance(cause, ApplicationError):
        return f"{cause.type or 'Error'}: {cause.message}"
    return f"{type(cause).__name__}: {cause}"


@workflow.defn(name=t.WORKFLOW_NAME)
class ProductPublishingWorkflow:
    def __init__(self) -> None:
        self._step = "starting"
        self._started_at: str | None = None

    # Asked by GET /products/{id}/publish-status: PublishingRepo.status →
    # workflows/client.py TemporalPublishStarter.current_step (handle.query).
    @workflow.query(name=t.CURRENT_STEP_QUERY)
    def current_step(self) -> dict[str, str | None]:
        return {"step": self._step, "started_at": self._started_at}

    async def _run_step(self, name: str, arg: object) -> Any:
        self._step = name
        self._started_at = workflow.now().isoformat()
        # Called by string name: the code is the @activity.defn(name=...) method with that name in
        # activities.py (t.VALIDATE_PRODUCT → PublishingActivities.validate_product, and so on),
        # registered by worker.py. Temporal records each result in the workflow history; on a
        # replay it returns the recorded result instead of running the activity again.
        # Walkthrough: docs/walkthroughs/02-product-publishing.md §3.
        return await workflow.execute_activity(name, arg, **STEP_OPTIONS[name])

    # Started by PublishingRepo.accept → workflows/client.py TemporalPublishStarter.start.
    # Input is ids only (B2): each activity reads the current rows itself.
    @workflow.run
    async def run(self, inp: t.PublishInput) -> t.PublishOutcome:
        try:
            # 1. VALIDATE: read only. Real code: PublishingRepo.validate.
            #    Incomplete → ProductIncomplete, not retried. Returns media ids to process.
            media_ids: list[str] = await self._run_step(t.VALIDATE_PRODUCT, inp)
            # 2. PROCESS MEDIA, one activity per item, one after another.
            #    Real code: activities.process_media → media/tasks/process.py
            #    CeleryMediaJobs (catalog-celery) → PublishingRepo.record_media.
            for media_id in media_ids:
                await self._run_step(t.PROCESS_MEDIA, t.MediaInput(inp, media_id))
            # 3. SEARCH DOCUMENT: PublishingRepo.build_search_document. Invisible until step 5.
            await self._run_step(t.BUILD_SEARCH_DOCUMENT, inp)
            # 4. SYNC DOWNSTREAM: HTTP to inventory so stock rows exist before the
            #    product is visible. Real code: InventoryClient.initialise_stock →
            #    inventory StockRepo.initialise.
            await self._run_step(t.SYNC_DOWNSTREAM, inp)
            # 5. MARK PUBLISHED: PublishingRepo.complete, the only visible step: status,
            #    audit and the catalog.product.published outbox row in one commit.
            await self._run_step(t.MARK_PUBLISHED, inp)
        # A step failed after its retries ran out, or was non-retryable: the one
        # compensation runs, whatever the step.
        except ActivityError as err:
            if not isinstance(err.cause, CancelledError):
                return await self._compensate(inp, failure_reason(err))
            # The workflow was cancelled (e.g. the merchant was suspended) while an
            # activity ran: compensate, then end as cancelled. No catalog code sends
            # this cancel today; it comes from Temporal (UI or CLI).
            await self._compensate(inp, "cancelled")
            raise asyncio.CancelledError() from err
        except asyncio.CancelledError:
            # Cancelled between activities.
            await self._compensate(inp, "cancelled")
            raise
        self._step = "done"
        return t.PublishOutcome("published")

    # RECORD_PUBLISH_FAILURE → activities.record_publish_failure → PublishingRepo.fail:
    # product back to draft plus a product_publish_failures row (what publish-status
    # shows). Retried for up to 24 h. If it still fails, the workflow fails and the
    # product stays ``publishing``; the next PublishingRepo.accept sees no running
    # workflow and recovers the row.
    async def _compensate(self, inp: t.PublishInput, reason: str) -> t.PublishOutcome:
        failed_step = self._step
        await workflow.execute_activity(
            t.RECORD_PUBLISH_FAILURE,
            t.FailureInput(inp, failed_step, reason),
            **STEP_OPTIONS[t.RECORD_PUBLISH_FAILURE],
        )
        self._step = "failed"
        return t.PublishOutcome("failed", failed_step=failed_step, reason=reason)
