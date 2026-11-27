# Walkthroughs: every flow, through the real code

One page per flow. Each one follows a request or an event hop by hop, with a
link to the line that runs it, the reason it is built that way (with the
decision ID to quote), what happens when it fails, and how to show it in the
order lab (`make lab`, <http://localhost:8095>).

| Flow | Page | Ask yourself first |
| --- | --- | --- |
| Every request: gateway, tokens, login, registration | [01-gateway-and-identity.md](01-gateway-and-identity.md) | Who checks the token, and who decides? |
| Product publishing (Temporal, media on Celery) | [02-product-publishing.md](02-product-publishing.md) | Why a workflow, and what is undone on failure? |
| Checkout, the order saga, cancellation | [../order-flow-walkthrough.md](../order-flow-walkthrough.md) | Where does the Idempotency-Key come from? Why commit before start? |
| Stock, reservations, expiry, reconciliation | [03-inventory.md](03-inventory.md) | How can stock never be oversold? |
| After the order: shipment, notifications, analytics, DLQ | [04-after-the-order.md](04-after-the-order.md) | What if a consumer crashes halfway? |
| Assistant and the event pipeline | [05-assistant-and-events.md](05-assistant-and-events.md) | How does an outbox row become a Kafka message? |

Kafka design questions (partitioning, one topic per event type, offset
commit, duplicates) are answered in
[messaging-and-consistency.md](../messaging-and-consistency.md). Failure cases
across the system are in
[distributed-systems-and-failure-modes.md](../distributed-systems-and-failure-modes.md).

## How to follow any flow: six places where Ctrl-click lets you down

Every flow in this codebase passes through some of these. When Ctrl-click
lands on code that does not look like ours, it is one of them.

| # | You land on | Why it is not the real code | How to find the real code |
| --- | --- | --- | --- |
| 1 | `Depends(some_repo)` or `Depends(require_roles(...))` | FastAPI calls a **factory** that builds the object per request | Open the factory in that package's `dependencies.py`. Values on `request.app.state` (verifier, storage, workflow starter) are set in the service's `main.py`. |
| 2 | A method whose body is `...` | That type is a **Protocol** (an interface). The class passed in at start-up is the real one. | Search for classes with the same method name. In `main.py` or `worker.py`, find which class is constructed. Examples: `OrderWorkflows` → `TemporalOrderWorkflows`, `PaymentProvider` → `FakePaymentProvider`, `MediaStorage` → `MinioStorage`, `DedupeStore` → `PostgresDedupeStore`. |
| 3 | `client.start_workflow(...)` | That is the Temporal **SDK**. It only records "started" on the Temporal server. | The workflow class with `@workflow.defn(name=...)` equal to that name, run by the service's **worker container** (`order-worker`, `catalog-worker`). |
| 4 | `workflow.execute_activity("name", ...)` or a constant like `t.RESERVE_INVENTORY` | Activities are called by **string name** | The method with `@activity.defn(name=...)` equal to that string, in the same package's `activities.py` |
| 5 | `write_outbox(...)` / `events.something(...)` | It only **adds a row** in the current transaction. Nothing is sent. | `outbox-relay` publishes it after the commit. The consumers are the services whose `build()` puts that `event_type` in a **handler dict** (search the event name in `services/*/app/core/consumer.py` and `consumers/`). |
| 6 | `send_task("smartretail.x.y")`, a Beat schedule entry, or a handler dict | Celery tasks and Kafka handlers are looked up **by name at run time** | The function with `@app.task(name="smartretail.x.y")`. It runs in the `*-celery` container, on the queue `smartretail.<service>.*` is routed to (`common/smartretail_common/celery_app.py`). |

## How to trace any request

The gateway gives every request a new `X-Request-ID` and returns it on the
response. Services keep it as the **correlation id**: it is written on every
history row and outbox row, it is carried into Temporal workflow input, and
it is in every Kafka envelope. So one id follows a request through every
service. Two places carry it on purpose because they run outside a request:

- **Temporal activities** (order and catalog) call `use_correlation_id` with
  the workflow input's `correlation_id` before doing any work, so their
  outbox rows, audit rows and history rows carry the original request's id.
- **Service-to-service calls** (`ServiceTokenClient.headers`) send the
  current id as `X-Request-ID`, and the called service adopts it. So
  inventory's commit, release and reverse rows carry the order's id too.

In the order lab, open **HTTP log** and press **Trace** on any request. The
lab collects, for that id: the outbox rows in every database, the Kafka
messages and which consumer groups processed them (their `processed_events`
rows), and the Temporal workflows started for the entities involved. Each
item links to the matching screen in Temporal UI, Kafka UI or Adminer.

## Debugging screens

| Screen | URL | Use it to |
| --- | --- | --- |
| Order lab | <http://localhost:8095> | Run any flow and failure case, trace it, read these pages |
| Temporal UI | <http://localhost:8080> (`TEMPORAL_UI_PORT`) | Workflow history, retries, inputs, results, pending activities |
| Kafka UI | <http://localhost:8090> | Messages per topic (Avro decoded), consumer groups and lag, `*.dlq` |
| Adminer | <http://localhost:8091> | Any table. Server `postgres`, user `<service>_role`, password `<service>_local` |
| RabbitMQ | <http://localhost:15672> | Celery queues, ready and unacked messages |
| MinIO | <http://localhost:9001> | Product media objects |
| Logs | `docker compose logs -f <container>` | Celery tasks, the e-mail log line, relay and sweeper output |

## Keeping the code links right

Code links name the text they point at, for example
`(…/repo.py#L154 "find: async def place(")`. After code moves, run
`python3 tools/order_lab/doclinks.py` to rewrite the line numbers;
`--check` only reports.
