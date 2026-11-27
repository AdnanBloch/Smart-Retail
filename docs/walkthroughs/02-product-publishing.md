# Product publishing: catalog's Temporal workflow

The second Temporal workflow in the system. If you know the order saga
([../order-flow-walkthrough.md](../order-flow-walkthrough.md)), this is the
same pattern with different steps. Index: [README.md](README.md). Design:
[RFC 0004](../rfcs/0004-catalog-service.md).

## 1. Before publishing: drafts, variants, media

- **Create** `POST /api/v1/products` (merchant or admin):
  [`ProductRepo.create`](../../services/catalog/app/v1/products/repo.py#L133 "find: async def create(").
  Status `draft`, version 1, audit row, commit. **No event**: a draft is
  invisible to everyone else.
- **Add a variant** `POST /products/{id}/variants` with the product `version`:
  [`lock_for_change`](../../services/catalog/app/v1/products/repo.py#L61 "find: async def lock_for_change(")
  takes `FOR UPDATE`, checks owner, not archived, **not `publishing`**
  (CAT-D14), and the version (CAT-D20, optimistic concurrency).
- **Upload media** `POST /products/{id}/media/upload`:
  [`MediaRepo.upload`](../../services/catalog/app/v1/media/repo.py#L82 "find: async def upload(")
  checks type, size and magic bytes, writes the object to MinIO **before** the
  row (so a storage failure records nothing), row `processing_status=pending`.
  `storage` is a Protocol; the real one is
  [`MinioStorage.put`](../../services/catalog/app/v1/media/storage.py#L43 "find: class MinioStorage").
  Resizing is not done here; it is a publish step.

## 2. Publish, API side

`POST /api/v1/products/{id}/status` `{"status":"published","version":N}` → **202**
with `Location: …/publish-status`.

[`PublishingRepo.accept`](../../services/catalog/app/v1/products/publishing_repo.py#L127 "find: async def accept("):

1. Lock the product, check owner and version.
2. Already `publishing`? If its workflow is running → `409 PublishAlreadyRunning`.
   If not (a crash left it stuck) → record a failure and accept again (CAT-D30).
3. Status → `publishing`, version + 1, workflow id
   [`product-publish-{id}-v{version}`](../../services/catalog/app/v1/products/publishing_repo.py#L101 "find: def workflow_id_for("),
   audit row, **commit** (CAT-9, CAT-D10).
4. Then start the workflow. `self._starter()` is a Protocol; the real code is
   [`TemporalPublishStarter`](../../services/catalog/app/v1/products/workflows/client.py#L32 "find: async def start(")
   → [`start_workflow("ProductPublishingWorkflow", …)`](../../services/catalog/app/v1/products/workflows/client.py#L50 "find: client.start_workflow(")
   on task queue `catalog-publishing`, `REJECT_DUPLICATE`.
5. Start fails (Temporal down) → the product goes back to `draft` with a
   recorded `start` failure, and the caller gets `503 PublishStartFailed`.

**Why commit first, then start?** The same reason as checkout: the workflow
must find the product already in `publishing` with its own workflow id. Here a
failed start is **compensated at once** (back to draft) instead of resumed
later, because a publish is a merchant action they can simply repeat.

**Why the version in the workflow id?** Each accept bumps the version, so each
publish attempt gets a new, deterministic id (CAT-7, CAT-D9), and a duplicate
start for the same attempt is refused by Temporal.

## 3. Publish, worker side

The `catalog-worker` container runs
[`Worker(…, workflows=[ProductPublishingWorkflow], activities=…)`](../../services/catalog/app/v1/products/workflows/worker.py#L63 "find: worker = Worker(").
The workflow is [`ProductPublishingWorkflow.run`](../../services/catalog/app/v1/products/workflows/publishing.py#L186 "find: @workflow.run").
Each step goes through
[`_run_step`](../../services/catalog/app/v1/products/workflows/publishing.py#L182 "find: return await workflow.execute_activity(name"),
an activity **by string name**, with options from
[`STEP_OPTIONS`](../../services/catalog/app/v1/products/workflows/publishing.py#L116 "find: STEP_OPTIONS: dict") (CAT-8, CAT-D11).

| # | Activity | Code | What it does | Retries |
| --- | --- | --- | --- | --- |
| 1 | `validate_product` | [activity](../../services/catalog/app/v1/products/workflows/activities.py#L81 "find: async def validate_product(") | Still `publishing` with this workflow id? Complete: name, description, category, an active variant, at least one media item ([`missing_fields`](../../services/catalog/app/v1/products/completeness.py#L16 "find: def missing_fields("))? Read only. | 5; `ProductIncomplete` not retried |
| 2 | `process_media` (per item) | [activity](../../services/catalog/app/v1/products/workflows/activities.py#L89 "find: async def process_media(") | Derives `.webp` sizes. In compose this hands off to **Celery**: [`CeleryMediaJobs`](../../services/catalog/app/v1/media/tasks/process.py#L111 "find: class CeleryMediaJobs") sends `smartretail.catalog.process_media` by name, waits for the result, heartbeats every 5 s. The task body is [`process_media`](../../services/catalog/app/v1/media/tasks/jobs.py#L29 "find: def process_media(") in `catalog-celery`. | 3, heartbeat 30 s; `MediaUndecodable` not retried |
| 3 | `build_search_document` | [activity](../../services/catalog/app/v1/products/workflows/activities.py#L140 "find: async def build_search_document(") | Saves `products.search_document`, no version bump | 5 |
| 4 | `sync_downstream` | [activity](../../services/catalog/app/v1/products/workflows/activities.py#L148 "find: async def sync_downstream(") | HTTP to inventory: create the stock rows so stock exists **before** the product is visible | 8 |
| 5 | `mark_published` | [activity](../../services/catalog/app/v1/products/workflows/activities.py#L162 "find: async def mark_published(") | Re-checks completeness, status `published`, `published_at`, audit, **outbox `catalog.product.published`**, one commit. Already published by this workflow → no-op. | 10 |
| ↺ | `record_publish_failure` | [activity](../../services/catalog/app/v1/products/workflows/activities.py#L172 "find: async def record_publish_failure(") | Compensation: back to `draft`, a `product_publish_failures` row with the failed step | unlimited, up to 24 h |

**Why is the only compensation "back to draft"?** Nothing before step 5 is
visible to anyone: derived images and the search document are unused until
`mark_published` commits (CAT-D7). So there is nothing to undo, only the
status to restore. Step 5 is last and one transaction, so a product is never
half-published.

**Why a workflow and not a chain of events or Celery tasks?** CAT-D5: several
steps with different retry needs, a heartbeat on long media work, a visible
current step (`publish-status` is a workflow **query**), and one compensation
path.

**Why both `sync_downstream` and an inventory consumer of the event?** HTTP
makes stock exist before the product goes live; the consumer of
`catalog.product.published` does the same idempotently, so replaying the
topic alone can rebuild stock.

Business errors become non-retryable automatically:
[`as_activity_errors`](../../common/smartretail_common/temporal.py#L112 "find: def as_activity_errors(")
turns any 4xx `DomainError` into a non-retryable `ApplicationError`; 5xx stays retryable.

## 4. After publishing

- `catalog.product.published` → `inventory` (stock rows),
  `assistant-indexer` (search chunks), `analytics`.
- Edit a published product → `catalog.product.updated` in the same commit. A
  change that would make it incomplete → `409 WouldBreakPublished`.
- Unpublish or archive → `catalog.product.unpublished`.
- `catalog.product.published` is a **compacted** topic: a new consumer reading
  from the start sees the latest state per product.

## 5. Failure cases

| Case | What happens |
| --- | --- |
| `catalog-worker` down | Start succeeds (Temporal accepts it); product stays `publishing`, `publish-status` shows running with no step. The worker resumes it later. |
| MinIO down at upload | Nothing recorded (object before row). |
| MinIO down at publish | `process_media` retries, then marks the media `failed`; compensation → `draft`. |
| Incomplete product | `validate_product` fails at once (non-retryable); reason in `publish-status`. |
| Publish pressed twice | Second gets `409 PublishAlreadyRunning`, or a version conflict if stale. |
| Temporal down | `503 PublishStartFailed`, product back to `draft`. |

## 6. Try it

Order lab → **Flows → Publish a product** (as `merchant1`): creates a product,
adds a variant, publishes, polls `publish-status`, links the workflow in
Temporal UI. **Failure lab → Publish an incomplete product** shows the
compensation. Tables: `catalog_db.products` (`status`, `version`,
`publish_workflow_id`), `product_publish_failures`, `product_audit_log`, `outbox`.

## 7. Likely questions

| Question | Answer |
| --- | --- |
| Why commit before starting the workflow? | So the workflow never runs against a product that is not `publishing`; a failed start is compensated to `draft` and returns 503 (CAT-D10). |
| How is a retried `mark_published` not a double publish? | It is a no-op if already published by the same workflow, and it is the one commit that holds the outbox row. |
| Why no edits while publishing? | So what step 1 validated is still true at step 5 (CAT-D14). |
| Why are activities given ids, not the product? | Small history and fresh data: each activity reads the current row (B2). |
| Why Celery for images inside a workflow? | CPU work on its own queue and container; the activity heartbeats while it waits (CAT-D12, CAT-D33). |
