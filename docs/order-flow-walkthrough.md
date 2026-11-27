# Order flow walkthrough: from the click to Kafka

One checkout, followed step by step through the code. Each section says what
happens, why it is built that way, and where the code is. Code comments point
back here as `Walkthrough §N`.

This page explains the code. It does not replace the design: the binding
decisions are in [RFC 0005](rfcs/) and the failure catalogue is in
[distributed-systems-and-failure-modes.md](distributed-systems-and-failure-modes.md).

```mermaid
sequenceDiagram
    autonumber
    participant B as Browser
    participant G as gateway
    participant O as order API
    participant DB as order_db
    participant C as catalog
    participant T as Temporal server
    participant W as order-worker
    participant I as inventory
    participant R as outbox-relay
    participant K as Kafka
    B->>B: make Idempotency-Key (once per checkout)
    B->>G: POST /orders + Idempotency-Key
    G->>O: forward (JWT checked, rate limited)
    O->>DB: T1 claim key, COMMIT
    O->>C: snapshot prices (no transaction open)
    O->>DB: T2 order + items + history + outbox + key completed, COMMIT
    O->>T: start OrderWorkflow "order-{id}"
    O->>DB: T3 save run id
    O-->>B: 202 Accepted + Location
    T->>W: workflow task (order-lifecycle queue)
    W->>I: reserve_inventory
    W->>DB: set_order_status awaiting_payment
    W->>W: charge_payment (fake provider)
    W->>I: commit_inventory
    W->>W: create_shipment (fake carrier)
    W->>DB: set_order_status confirmed
    R->>DB: read unpublished outbox rows
    R->>K: produce, then set published_at
```

## 0. How to use this page

Start the stack, then the lab:

```bash
make up migrate seed   # once
make lab               # order lab :8095, Kafka UI :8090, Adminer :8091
```

| Tool | URL | What you see there |
| --- | --- | --- |
| Order lab | <http://localhost:8095> | A small shop. Place orders, run every scenario, and trace one order step by step: database rows, Temporal history, Kafka messages, with links to the code. |
| Temporal UI | <http://localhost:8080> (`TEMPORAL_UI_PORT`) | Every workflow, its full event history, retries, inputs and results. |
| Kafka UI | <http://localhost:8090> | Topics, messages (Avro decoded through the schema registry), consumer groups and lag. |
| Adminer | <http://localhost:8091> | Any database. Server `postgres`, user `order_role`, password `order_local`, database `order_db` (defaults from `docker-compose.yml`). |
| RabbitMQ | <http://localhost:15672> | Celery queues (notification e-mail, Beat jobs). |
| Gateway API docs | <http://localhost:8000/docs> | The public API. |

In the lab, a **⌘ link** opens VS Code at that line. **Why? (Guide)** opens
this page at the section that explains the step. The lab finds the line at
the moment you click, so its links stay right when the code moves. The
`#Lnn` links on this page are a snapshot and can drift by a few lines.

## 1. Where the Idempotency-Key comes from

**The client makes it.** The browser (or mobile app, or any API caller) makes
a random UUID **once per checkout intent** and sends it in the
`Idempotency-Key` header. It keeps the key until it has a final answer, and
sends **the same key** on every retry. The order lab does exactly this in
[app.js `intentKey`](../tools/order_lab/site/app.js).

Why the client, and not the server:

- Only the client knows that two requests are **the same purchase**. Example:
  the client sends the order, the server creates it, and the network drops the
  response. The client cannot know whether the order exists, so it retries.
  With the same key, the server sees a repeat and replays the first answer.
- If the server made the key, the retry would arrive with no key, the server
  would make a new one, and the customer would get **two orders**. A server
  cannot tell "retry" from "new order" by itself.
- This is the common pattern for payment-style APIs (Stripe, and the IETF
  draft *The Idempotency-Key HTTP Header Field*,
  `draft-ietf-httpapi-idempotency-key-header`). Check the current draft text
  before quoting it.

What "intent" means here: this cart, this address, this payment method. If
the shopper changes the cart, it is a new purchase and gets a new key. The
lab keeps the key on `409`, `429`, `5xx` and network errors (the outcome is
unknown) and drops it after `202` or any other `4xx` (the outcome is final).

What the **server** does with the key (so a bad or careless client cannot do harm):

| Server rule | Code | What it protects |
| --- | --- | --- |
| Header required; `400` if missing | [`canonical_key`](../common/smartretail_common/idempotency.py#L37 "find: def canonical_key(") | No silent duplicates from clients that forgot it |
| Key scoped per user: primary key `(user_id, key)` | [`claim`](../services/order/app/v1/orders/idempotency_repo.py#L64 "find: async def claim(") | One user cannot collide with or probe another's keys |
| Key bound to a hash of the body | [`request_hash`](../common/smartretail_common/idempotency.py#L68 "find: def request_hash(") | Same key with a different cart → `422`, never a wrong replay |
| Reply stored for 24 h and replayed | `idempotency_ttl_hours` | Retries within a day get the first answer |
| Order-create rate limit per user (GW-7) | [gateway route](../services/gateway/app/proxy/routing.py#L138 "find: _r(\"/api/v1/orders\", \"POST\"") | A client that makes a new key per click cannot flood orders |

**One-line answer for the review:** "The key comes from the client, because
only the client knows two requests are the same purchase. The server requires
it, scopes it to the user, binds it to the body hash and replays the stored
answer."

## 2. The gateway

`POST /api/v1/orders` enters the gateway on port 8000. The gateway:

1. verifies the JWT and that the role is `customer`;
2. applies the per-user order-create limit (GW-7, 30 per minute locally);
3. sets `X-Request-ID`, which becomes the `correlation_id` on every history
   row, outbox row and the workflow input;
4. forwards the request, with `Idempotency-Key` untouched, to `order:8003`.

The gateway does **not** look at the key. Idempotency belongs to the service
that owns orders.

Code: [route table](../services/gateway/app/proxy/routing.py#L138 "find: _r(\"/api/v1/orders\", \"POST\""),
[forwarding](../services/gateway/app/proxy/forward.py).

## 3. The route: canonical key and body hash

[`place_order`](../services/order/app/v1/orders/routes.py#L84 "find: async def place_order(") does three small things before any work:

- `canonical_key(header)`: trims it, lower-cases it if it is a UUID, rejects
  a missing or malformed key with `400`.
- `request_hash(body)`: SHA-256 of the body as canonical JSON (sorted keys, no
  spaces, `10`, `10.0` and `"10"` hash alike). This is how the server notices
  "same key, different cart".
- calls [`OrderRepo.place`](../services/order/app/v1/orders/repo.py#L167 "find: async def place("). Everything else is there.

`place` runs **three short database transactions** (T1, T2, T3) with one
HTTP call to catalog and one call to Temporal between them. The next four
sections take them in order.

## 4. Claiming the key, and why it commits at once

**T1** — [`IdempotencyRepo.claim`](../services/order/app/v1/orders/idempotency_repo.py#L64 "find: async def claim("):

```sql
INSERT INTO idempotency_keys (user_id, key, request_hash, state, expires_at)
VALUES (…, 'in_progress', now() + 24h)
ON CONFLICT (user_id, key) DO NOTHING
RETURNING key;
COMMIT;
```

The database decides who owns the key. Exactly one `INSERT` can win the
primary key; there is no "read, then insert if missing", which has a race
window as wide as a burst. Then:

| What the row says | Answer |
| --- | --- |
| We inserted it | We own the key. Go on to the snapshot. |
| Exists, `completed`, same hash | Replay the stored status and body, plus `Idempotency-Replayed: true` |
| Exists, `in_progress`, same hash | `409` with `Retry-After: 1`. Never a second order. |
| Exists, different hash | `422 idempotency-key-reused`. The first order is untouched. |
| `in_progress` for more than 30 s | The holder died. Reclaimed by a conditional `UPDATE` only one contender can win. |
| Past `expires_at` (24 h) | Treated as absent; reclaimed. |

**Why commit the claim at once, in its own transaction?** (The [commit](../services/order/app/v1/orders/idempotency_repo.py#L82 "find: await self.session.commit()").)

1. **A duplicate gets an answer at once.** Until the claim commits, a second
   `INSERT` on the same key would block on our row lock. With the commit, the
   second request sees `in_progress` and gets `409` in milliseconds.
2. **No lock or connection is held during the catalog call.** The next step is
   an HTTP call to catalog (up to 2 s). Holding a transaction open across a
   network call holds a pool connection and a row lock for that long. Under a
   burst, that exhausts the pool.
3. **A crash is recoverable.** If the process dies after T1, the row stays
   `in_progress`. After the 30 s lease, a retry with the same key reclaims it.

**What if something fails after the claim?**

- A **business** rejection (unpublished product, mixed currency, bad lines):
  the `422` is stored as the completed reply and replayed like a success. The
  answer will not change on retry, so we remember it.
- A **dependency** failure (catalog down, database error): the claim is
  **deleted** ([`release`](../services/order/app/v1/orders/idempotency_repo.py#L160 "find: async def release(")),
  so the client's retry with the same key starts clean.

## 5. The price snapshot from catalog

[`snapshot.take`](../services/order/app/v1/orders/snapshot.py#L70 "find: async def take(") calls catalog with the customer's token, once per line
(up to 8 at once), and copies the product name, SKU, options, currency and
price (`price_override` or `base_price`) into the order lines.

- The request body has **no price field**. Amounts come only from catalog.
- A later price change never reaches this order: the saga never re-reads prices.
- **Stock is not checked here.** The reservation is the check. Checking here
  and again at reserve would race (stock can change in between).

This is the one synchronous service-to-service call at checkout. No
transaction is open during it ([call site](../services/order/app/v1/orders/repo.py#L193 "find: lines = await snapshot.take(")).

## 6. One transaction: order, history, outbox row, completed key

**T2** — [`_persist`](../services/order/app/v1/orders/repo.py#L242 "find: async def _persist("), then `complete`, then one `COMMIT` ([call site](../services/order/app/v1/orders/repo.py#L210 "find: await idempotency.complete(customer_id, key, reply, order_id=order.id)")):

| Row | Table |
| --- | --- |
| The order, `pending`, version 1, `workflow_id = order-{id}` | `orders` |
| One row per line, with the snapshot | `order_items` |
| `null → pending`, actor `customer:{id}` | `order_status_history` |
| `order.created` event ([code](../services/order/app/v1/orders/events.py#L96 "find: def created(")) | `outbox` |
| Key → `completed`, stored reply `202 {order_id, order_number, …}` | `idempotency_keys` |

All or nothing. There is never an order without its event, nor an event for
an order that was rolled back. That is the **transactional outbox**: the event
is a row in the same commit, and Kafka is written later (§13).

Because the reply is stored in the same commit as the order, a retry can
never see "key completed" without the order existing.

## 7. Starting the workflow, and why only after the commit

After T2 commits, `place` calls `workflows.start(...)` ([call site](../services/order/app/v1/orders/repo.py#L224 "find: run_id = await workflows.start(")),
then **T3** saves the run id, then the route returns `202 Accepted` with `Location`.

**Why commit first, then start?** The database and Temporal are two systems.
They cannot commit together. One of them has to go first, so choose the
failure you can live with:

| Order of steps | If it fails in between | Result |
| --- | --- | --- |
| Start, then commit | Commit fails, or the workflow runs before the commit is visible | A workflow for an order that does not exist. Its first activity loads the order by id and finds nothing, or reserves stock for a phantom order. Hard to detect, hard to undo. |
| **Commit, then start (ours)** | Start fails (Temporal down, timeout, crash) | An order `pending` with `workflow_run_id IS NULL`. Visible with one query and safe to repair. |

The repair is [`resume_unstarted_orders`](../services/order/app/v1/orders/tasks/maintenance.py#L59 "find: async def resume_unstarted("), a Celery Beat job every
minute (`order-celery`). It finds `pending` orders with no run id, older
than 30 s, and starts them. Two things make a second start harmless:

- the workflow id is fixed: [`order-{order_id}`](../services/order/app/v1/orders/repo.py#L146 "find: def workflow_id_for(");
- the start uses [`REJECT_DUPLICATE`](../services/order/app/v1/orders/workflows/client.py#L78 "find: id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE"). Temporal refuses a second
  workflow with that id, and the job treats "already started" as success and
  reads the run id back.

So the customer always gets `202` when the order is stored, even if Temporal
is down (ORD-9). The rule is "acceptance does not depend on the orchestrator".

**Short answer for the review:** "The workflow reads the order by id, so the
order must be committed first. A DB and Temporal can't commit atomically, so
we allow only the failure we can detect and repair: an order with no
workflow. A Beat job restarts those every minute, and the fixed workflow id
with REJECT_DUPLICATE makes that idempotent."

## 8. What start_workflow really does, and where the real code is

This is where Ctrl-click stops helping. Two reasons:

**1. `start_workflow` is the Temporal SDK.** Ctrl-click on
[`client.start_workflow(...)`](../services/order/app/v1/orders/workflows/client.py#L69 "find: .start_workflow(") opens the `temporalio` package
(`site-packages/temporalio/client.py`): generic SDK code, not ours. That call
only does this:

> Ask the Temporal **server** to create workflow `order-{id}` of type
> `OrderWorkflow` with input `{order_id, correlation_id, payment_method}` on
> task queue `order-lifecycle`. The server writes event 1,
> `WorkflowExecutionStarted`, and returns a run id.

**No saga code runs in the order API process.** The API returns `202` at once.

**2. Activities are called by name.** Inside the workflow, every step is
[`_act(t.RESERVE_INVENTORY, …)`](../services/order/app/v1/orders/workflows/order_workflow.py#L397 "find: async def _act("), which calls
`workflow.execute_activity("reserve_inventory", …)`. That is a **string**. Ctrl-click
on `t.RESERVE_INVENTORY` goes to the [constant](../services/order/app/v1/orders/workflows/types.py#L64 "find: RESERVE_INVENTORY = \"reserve_inventory\""), not to the
function. The function is the method with the **same name** in
[`activities.py`](../services/order/app/v1/orders/workflows/activities.py), marked
`@activity.defn(name=t.RESERVE_INVENTORY)`.

The chain, to follow by hand:

| You are at | The real code is | How they connect |
| --- | --- | --- |
| `workflows.start(...)` in `repo.py` | [`TemporalOrderWorkflows.start_handle`](../services/order/app/v1/orders/workflows/client.py#L69 "find: .start_workflow(") | a normal Python call |
| `client.start_workflow("OrderWorkflow", …)` | [`OrderWorkflow.run`](../services/order/app/v1/orders/workflows/order_workflow.py#L160 "find: async def run(self, inp") | the name `"OrderWorkflow"` = `@workflow.defn(name=t.WORKFLOW_NAME)`, run by **order-worker** |
| `self._act(t.CHARGE_PAYMENT, …)` | [`OrderActivities.charge_payment`](../services/order/app/v1/orders/workflows/activities.py#L109 "find: async def charge_payment(") | the name `"charge_payment"` = `@activity.defn(name=t.CHARGE_PAYMENT)` |
| `self.payments.charge(...)` | [`FakePaymentProvider.charge`](../services/order/app/v1/orders/providers/payment.py#L92 "find: self.calls.append((\"charge\", idempotency_key))") | Ctrl-click lands on the `PaymentProvider` **Protocol** (an interface, no body). The class passed in [`worker.py`](../services/order/app/v1/orders/workflows/worker.py#L85 "find: worker = Worker(") is `FakePaymentProvider`. |
| `self.inventory.reserve(...)` | [inventory `ReservationRepo.reserve`](../services/inventory/app/v1/reservations/repo.py#L103 "find: async def reserve(") | HTTP `POST /internal/v1/inventory/reservations` with a service token ([client](../services/order/app/v1/orders/clients/inventory.py)) |

The same Protocol trap exists in `repo.py`: `OrderWorkflows` at the top of the
file is an interface; the implementation is `TemporalOrderWorkflows` in
`workflows/client.py`. When Ctrl-click shows `...` as the body, you are on a
Protocol. Search for the class that implements it, or use the lab's ⌘ links.

**What Temporal adds (why not just call these functions in the API?):**

- **Durable state.** Every activity call and result is an event in the
  workflow's history in Temporal's database. If order-worker crashes, another
  worker replays the history and continues from the last finished step. It
  does not run finished activities again: on replay, `execute_activity`
  returns the recorded result.
- **Retries and timeouts per step**, declared once at the top of
  [`order_workflow.py`](../services/order/app/v1/orders/workflows/order_workflow.py#L116 "find: RESERVE = _options(") (§10).
- **"Where is order X?" is a query**, not an inference from logs.
- **Compensation in reverse order** when a step fails (§11).

The cost: workflow code must be deterministic. No I/O, no random, no clock
in `run`; all of that happens in activities.

## 9. The worker runs the workflow

`order-worker` is a separate container ([`worker.py`](../services/order/app/v1/orders/workflows/worker.py#L85 "find: worker = Worker(")). It connects to
Temporal, **registers** `OrderWorkflow` and the nine activity methods under
their names, and long-polls task queue `order-lifecycle`.

Two kinds of task arrive:

- **Workflow task**: "run `OrderWorkflow.run` until it waits on something".
  The code runs until the next `execute_activity`. The worker replies
  "schedule activity `reserve_inventory`", and Temporal records
  `ActivityTaskScheduled`.
- **Activity task**: "run `reserve_inventory` with this input". The worker
  calls the method and replies with the result (`ActivityTaskCompleted`) or
  the error (`ActivityTaskFailed`; Temporal decides about the retry).

Then a new workflow task runs `run` again, from the start, with the
recorded results. That is the **replay**. Execution reaches the next activity,
and so on. In the Temporal UI this is the event list:
`WorkflowTaskScheduled → Started → Completed → ActivityTaskScheduled → Started → Completed → …`.

Each replica pulls at most 50 activities and 50 workflow tasks at once
(ORD-D37). More throughput means more replicas:
`docker compose up -d --scale order-worker=3`.

**Try it:** `docker compose stop order-worker`, place an order in the lab.
The API still answers `202`, and the trace shows the workflow started with
`reserve_inventory` waiting. `docker compose start order-worker` and the saga continues.

## 10. The activities, one by one

The happy path, in [`OrderWorkflow.run`](../services/order/app/v1/orders/workflows/order_workflow.py#L160 "find: async def run(self, inp") order. "Retries" are Temporal's,
from the options at the top of the file. Every activity is **idempotent**,
because Temporal may run it more than once (a timeout after the work was done).

| # | Activity | What it does | Idempotent because | Timeout / retries |
| --- | --- | --- | --- | --- |
| 1 | [`reserve_inventory`](../services/order/app/v1/orders/workflows/activities.py#L84 "find: async def reserve_inventory(") → [inventory](../services/inventory/app/v1/reservations/repo.py#L103 "find: async def reserve(") | Hold stock for 15 min. Row lock on the stock rows, no oversell. | Unique `(order_id, variant_id)`: a repeat returns the same reservations | 10 s per try, 60 s total, 5 tries. `insufficient-stock` is not retried. |
| 2 | [`set_order_status`](../services/order/app/v1/orders/workflows/activities.py#L90 "find: async def set_order_status(") → `awaiting_payment` | [`OrderRepo.advance`](../services/order/app/v1/orders/repo.py#L304 "find: async def advance("): lock row, check [transition table](../services/order/app/v1/orders/state_machine.py#L35 "find: ORDER_TRANSITIONS: Mapping"), history row, outbox row, version + 1 | Already in that state → no-op | 5 s per try, retried 300 s |
| 3 | [`charge_payment`](../services/order/app/v1/orders/workflows/activities.py#L109 "find: async def charge_payment(") → [fake provider](../services/order/app/v1/orders/providers/payment.py#L92 "find: self.calls.append((\"charge\", idempotency_key))") | Charge `order.total`, then set `payment_status = succeeded` and emit `payment.succeeded` | Provider key `order-{id}:charge`, deduped in [`payment_attempts`](../services/order/app/v1/orders/providers/payment_store.py#L113 "find: class PostgresPaymentStore") (shared by all worker replicas, ORD-D36): exactly one charge | 15 s per try, 60 s total, 3 tries. `PaymentDeclined` is not retried. |
| 4 | [`commit_inventory`](../services/order/app/v1/orders/workflows/activities.py#L134 "find: async def commit_inventory(") → [inventory](../services/inventory/app/v1/reservations/repo.py#L275 "find: async def commit(") | Reservation → committed; stock leaves `on_hand`. **From here, no cancellation.** | Committing twice is a no-op | 10 s per try, retried 300 s |
| 5 | [`create_shipment`](../services/order/app/v1/orders/workflows/activities.py#L140 "find: async def create_shipment(") → [fake carrier](../services/order/app/v1/orders/providers/shipping.py#L59 "find: if idempotency_key in self.shipments:") | Get a shipment and tracking number | Carrier key `order-{id}:shipment` | 15 s per try, 120 s total, 5 tries. `AddressRejected` is not retried. |
| 6 | `set_order_status` → `confirmed` | Guarded: only if payment succeeded and shipment created. Emits `order.confirmed`. | as 2 | as 2 |
| 7 | [`notify`](../services/order/app/v1/orders/workflows/activities.py#L165 "find: async def notify(") | Stamps `notified_at`. The e-mail is sent by the notification consumer reading `order.confirmed` (§14). | Stamp once | as 2. A failure does not fail the order. |

Why **reserve before charge**: the cheap, likely failure (no stock) comes first,
so we rarely have to refund.

## 11. When a step fails: compensation

A failed step runs the undo of every step already done, newest first
([`_fail`](../services/order/app/v1/orders/workflows/order_workflow.py#L243 "find: async def _fail(")):

| Failed at | Already done | Compensation | Final status, `failure_reason` |
| --- | --- | --- | --- |
| reserve | nothing | none | `failed`, `INSUFFICIENT_STOCK` or `INVENTORY_UNAVAILABLE` |
| charge, declined | reserve | [`release_inventory`](../services/order/app/v1/orders/workflows/activities.py#L173 "find: async def release_inventory(") | `failed`, `PAYMENT_DECLINED`, payment `failed` |
| charge, timed out | reserve, **maybe** a capture | [`refund_payment`](../services/order/app/v1/orders/workflows/activities.py#L179 "find: async def refund_payment(") (keyed to the charge; "nothing captured" is a success), then release | `failed`, `PAYMENT_TIMEOUT` |
| commit | reserve, charge | status `refunding` → refund → release | `failed`, `RESERVATION_EXPIRED` or `COMMIT_FAILED` |
| ship | reserve, charge, commit | status `refunding` → refund → [`reverse_commit_inventory`](../services/order/app/v1/orders/workflows/activities.py#L196 "find: async def reverse_commit_inventory(") | `failed`, `FULFILMENT_FAILED` |

Compensations retry for up to an hour with no attempt limit: a compensation
that gives up is worse than a late one. While a refund is retrying, the order
stays `refunding`: visible, and something to alert on.

**Try it in the lab:** scenarios *Card declined*, *Payment times out*,
*Carrier rejects address* and *Refund keeps failing*.

## 12. Cancellation

`POST /orders/{id}/cancel` ([`request_cancellation`](../services/order/app/v1/orders/repo.py#L478 "find: Decides synchronously where it can; the cancellation itself")):

1. Terminal order → `409`.
2. **Query** the workflow (`get_state`) for its stage. Past the cancellable
   point → `409 past-cancellable-point`.
3. Send a **signal** `request_cancellation`. The API returns `202` at once.

The workflow's [signal handler](../services/order/app/v1/orders/workflows/order_workflow.py#L147 "find: def request_cancellation(self, request") only records the request if the stage is
`starting`, `reserving` or `charging`. The saga checks the flag between steps.
If set, it runs [`_cancellation`](../services/order/app/v1/orders/workflows/order_workflow.py#L300 "find: async def _cancellation("): refund if charged, release, status `cancelled`.

The cancellable point is the **commit**: after stock left the warehouse
count, cancelling is a return, not a cancellation.

**Try it:** lab button *Place + cancel while charging*. `tok_flaky_2` makes
the charge fail twice and retry for about 3 s; the lab cancels at 1.5 s,
inside that window. Expect `refund_payment`, then `release_inventory`, then
`cancelled`. A cancel that lands **before** the charge starts skips the
refund: only `release_inventory` runs, and `payment_status` stays `pending`
because no charge was ever attempted. Cancel a `confirmed` order to see the
`409`.

## 13. From outbox row to Kafka

Every state change wrote an `outbox` row in its own transaction (§6, and
`advance` for later changes). The order code never calls Kafka.

[`outbox-relay`](../common/smartretail_common/events/relay.py#L98 "find: async def run_once(") loops over each producing database:

1. `SELECT … FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT n FOR UPDATE SKIP LOCKED`
2. encode each row as Avro (schema from the registry) and produce to
   `smartretail.<event_type>`, **key = order id**;
3. `UPDATE outbox SET published_at = now()` only for rows Kafka acknowledged, then commit.

Consequences:

- **At least once.** A crash between 2 and 3 publishes a row again. Consumers
  dedupe by `event_id` (§14).
- **Ordered per order.** Same key → same partition → consumers see
  `order.created` before `order.confirmed`.
- **Kafka down does not stop checkout.** Rows wait in the outbox and publish later.

In the lab trace, the *Events* section shows each outbox row as published or
waiting, and the Kafka message it became. Kafka UI shows the same messages
with partition, offset and headers.

## 14. Who consumes the events

| Group | Reads | Does |
| --- | --- | --- |
| `notification` | `order.confirmed`, `order.failed`, `order.cancelled`, payment events ([map](../services/notification/app/v1/notifications/utils.py#L46 "find: _TABLE: dict[str")) | In-app notification, then e-mail through Celery |
| `inventory` | [`order.cancelled`](../services/inventory/app/core/consumer.py#L44 "find: \"order.cancelled\": order_cancelled.handler(") | Releases any reservation still held (a safety net behind the saga's own release) |
| `analytics` | every event type that has a schema | Roll-ups in MongoDB |
| `assistant-indexer` | catalog events | Search index (not order events) |

Every consumer works the same way ([`EventConsumer.process`](../common/smartretail_common/events/consumer.py#L136 "find: async def process(")): skip if
`event_id` was already processed, handle in one DB transaction with the
dedupe record, **then** commit the Kafka offset. A message that can never
succeed goes to `<topic>.dlq` and the partition moves on.

The lab marks a message **consumed** by a group once that group's committed
offset is past it. Kafka UI → *Consumers* shows the same as lag.

## 15. Demo scenarios in the order lab

**Idempotency** (left panel, *Idempotency-Key* box and buttons):

| Button | Expect |
| --- | --- |
| Place order | `202`, a new key. Pressing again for the same cart reuses the key → replay. |
| Retry (same key) | `202`, same `order_id`, `Idempotency-Replayed: true`. One order. |
| Lost response → retry | The first answer is ignored, the retry is replayed. One order. |
| Double click ×2 / Burst ×5 | One `202` (the claim winner); the others `409 Retry-After: 1` or a replayed `202`. One order. |
| Same key, other body | `422 idempotency-key-reused` |
| New key, same cart | A **second** order: why the key must be kept by the client per intent |
| No key | `400 idempotency-key-required` |

**Saga** (*Saga scenario* list):

| Scenario | `payment_method` / postcode | Ends |
| --- | --- | --- |
| Happy path | `tok_ok` / `10001` | `confirmed` |
| Card declined | `tok_decline` | `failed`, stock released |
| Provider fails twice | `tok_flaky_2` | `confirmed`, charge attempt 3, one `payment_attempts` row |
| Payment times out | `tok_timeout` | `failed` after ~1 min, refund "nothing captured" |
| Carrier rejects | `00000` | `refunding` → `failed`, refund and reverse commit |
| Carrier times out | `99999` | as above, after ~2 min |
| Refund keeps failing | `tok_refund_fail` + `00000` | stuck in `refunding`, attempts climbing in Temporal |
| More than available | quantity above stock | `failed` at reserve, nothing to undo |

The fakes are set in [`order/app/core/config.py`](../services/order/app/core/config.py).

**Outages** (from a terminal, with the lab open):

| Command | What to show |
| --- | --- |
| `docker compose stop order-worker` | Orders accepted (`202`), workflows waiting on the queue. Start it again: they continue. |
| `docker compose stop temporal` | Orders accepted, no run id. Start it again: within a minute `resume_unstarted_orders` starts them (§7). |
| `docker compose stop outbox-relay` | Orders complete; outbox rows show *waiting*; nothing on Kafka. Start it: the backlog publishes in order. |
| `docker compose stop notification-consumer` | Messages on Kafka, notification group not past them (lag in Kafka UI). Start it: it catches up. |

Use the full `docker compose --profile …` prefix from the `Makefile` if your
shell has no default profile.

## 16. Short answers for the review

**Where does the idempotency key come from?** The client, once per checkout
intent, reused on retries. Only the client knows a retry is the same
purchase. The server requires it, scopes it per user, binds it to the body
hash, stores the reply for 24 h. (§1)

**Why claim and commit the key before anything else?** So the database
decides the winner with one unique insert, a duplicate gets `409` at once
instead of waiting on a lock, and no lock or connection is held across the
catalog call. (§4)

**Why is the order committed before the workflow starts?** The workflow
reads the order by id, so it must exist. DB and Temporal can't commit
together; we keep the only failure that is detectable and repairable (order
without workflow), and a Beat job repairs it with an idempotent start. (§7)

**What happens when you call start?** The Temporal server records
`WorkflowExecutionStarted` and returns. The saga runs on order-worker, in
`OrderWorkflow.run`; each step is an activity in `activities.py`, called by
name. (§8, §9)

**What if a step runs twice?** Every activity is idempotent: reservation
unique per `(order_id, variant_id)`, provider keys `order-{id}:charge` /
`:refund` / `:shipment`, `advance` is a no-op when the state is already in
effect. (§10)

**What if payment times out?** Ambiguous: it may have captured. Refund keyed
to the charge ("nothing captured" counts as success), release stock, fail
with `PAYMENT_TIMEOUT`. (§11)

**How do events reach Kafka without a dual write?** Transactional outbox: the
event is a row in the same commit; the relay publishes and marks it, at
least once; consumers dedupe by `event_id`. (§13, §14)
