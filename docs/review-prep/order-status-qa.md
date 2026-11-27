# Order status: every question, answered from the code

This page answers questions like "what status does the order have at this
point, and why?". It covers every status the order flow keeps, where each one
is stored, who changes it, and what it can be at every step of the saga,
including failures and cancellation.

How to use it in a review: say the **short answer** first, then open the code
link. The `#Lnn` links are a snapshot; the `find:` text in each link title
still finds the line if the code moves.

Related pages: [order-flow-walkthrough.md](../order-flow-walkthrough.md) (the
checkout, step by step), [review-qa.md](review-qa.md) Q7.9 to Q7.18 and Q8.18
(short answers), [business-logic-and-decisions.md](../business-logic-and-decisions.md)
(the decisions).

---

## 1. The one answer to give first

> An order has **three status columns** in `order_db.orders`: `status`,
> `payment_status` and `shipment_status`. Each one can only move along the
> edges of its own table in `state_machine.py`, and only `OrderRepo.advance`
> writes them. Separately, the running Temporal workflow has a **stage** that
> lives only in memory. It decides whether cancel is allowed and what to undo.
> Inventory has its own **reservation status**. They are related but they are
> not the same thing, and they do not change at the same moment.

## 2. Five kinds of "status", and where each one lives

| What | Values | Stored where | Who writes it | How to read it |
| --- | --- | --- | --- | --- |
| Order `status` | 9: `pending`, `awaiting_payment`, `confirmed`, `shipped`, `delivered`, `cancelled`, `failed`, `refunding`, `refunded` | `orders.status` (text) | only [`OrderRepo.advance`](../../services/order/app/v1/orders/repo.py#L304 "find: async def advance(") | `GET /orders/{id}` → `status` |
| `payment_status` | 5: `none`, `pending`, `succeeded`, `failed`, `refunded` | `orders.payment_status` | `advance` (through `set_order_status`, `charge_payment`, `record_refund`) | `GET /orders/{id}` → `payment` |
| `shipment_status` | 5: `none`, `created`, `shipped`, `in_transit`, `delivered` | `orders.shipment_status` | `advance` (through `create_shipment` and the carrier route) | `GET /orders/{id}` → `shipment` |
| Workflow **stage** | 11: `starting`, `reserving`, `charging`, `committing`, `shipping`, `confirming`, `notifying`, `done`, `compensating`, `failed`, `cancelled` | **Nowhere in a database.** `OrderWorkflow._stage`, in the worker's memory (rebuilt by replay) | only `OrderWorkflow` | `get_state` query → `GET /orders/{id}/workflow` → `stage` |
| Reservation status (inventory) | 4: `held`, `committed`, `released`, `expired` | `inventory_db.reservations.status` | inventory `ReservationRepo` | Adminer, or the order lab trace |

Two more things are status-like and are often asked about:

- **`order_status_history`**: one append-only row for every change of the order `status` (`from`, `to`, `reason`, `actor`, `correlation_id`). `GET /orders/{id}` returns it as `timeline`. Payment and shipment changes do **not** get a history row; they show up as outbox events.
- **Temporal execution status**: `RUNNING`, `COMPLETED`, `FAILED`, `TERMINATED` and so on. `GET /orders/{id}/workflow` → `execution_status`. A workflow can be `COMPLETED` while the order is `failed`: the saga *finished its job*, which was to compensate.

Code: [enums.py](../../services/order/app/v1/orders/enums.py#L8 "find: class OrderStatus("), [state_machine.py](../../services/order/app/v1/orders/state_machine.py#L35 "find: ORDER_TRANSITIONS: Mapping"), [reservations/enums.py](../../services/inventory/app/v1/reservations/enums.py).

## 3. The legal moves

### 3.1 Order status: 14 of 81 pairs are legal

```mermaid
stateDiagram-v2
    [*] --> pending: checkout commits
    pending --> awaiting_payment: stock reserved
    pending --> failed: reserve failed
    pending --> cancelled: cancel before awaiting_payment
    awaiting_payment --> confirmed: charged + committed + shipment created
    awaiting_payment --> failed: declined / timeout
    awaiting_payment --> cancelled: cancel before commit
    awaiting_payment --> refunding: commit / ship / confirm failed after charge
    confirmed --> shipped: carrier
    confirmed --> refunding: (designed, nothing triggers it)
    shipped --> delivered: carrier
    shipped --> refunding: (designed, nothing triggers it)
    delivered --> refunding: (designed, nothing triggers it)
    refunding --> failed: refund done (saga path)
    refunding --> refunded: (designed, never written today)
    cancelled --> [*]
    failed --> [*]
    refunded --> [*]
```

`cancelled`, `failed` and `refunded` are terminal (no outgoing edge).
`delivered` is not terminal in the table, because a return could refund it.

### 3.2 Payment and shipment

```mermaid
stateDiagram-v2
    state "payment_status" as P {
        [*] --> none
        none --> pending: order → awaiting_payment
        pending --> succeeded: charge_payment
        pending --> failed: declined, or refund says nothing captured
        pending --> refunded: timed-out charge that did capture
        succeeded --> refunded: refund_payment
    }
```

```mermaid
stateDiagram-v2
    state "shipment_status" as H {
        [*] --> none
        none --> created: create_shipment (saga)
        created --> shipped: carrier route
        shipped --> in_transit: carrier route
        shipped --> delivered: carrier route
        in_transit --> delivered: carrier route
    }
```

### 3.3 Reservation (inventory)

```mermaid
stateDiagram-v2
    [*] --> held: reserve
    held --> committed: commit (stock sold)
    held --> released: release (compensation or cancel)
    held --> expired: sweeper, after the 15 min TTL
    committed --> committed: reverse (status stays, a ledger row puts stock back)
```

## 4. Every stage of the saga, with every status at that moment

Happy path. "→" means the value changes during that stage.

| Stage (`get_state`) | Activity running | Order `status` | `payment_status` | `shipment_status` | Reservation | Event written | Cancel? |
| --- | --- | --- | --- | --- | --- | --- | --- |
| *(no workflow yet)* | none; checkout just committed | `pending` | `none` | `none` | none | `order.created` | API returns 503 until the workflow starts |
| `starting` | none | `pending` | `none` | `none` | none | none | yes |
| `reserving` | `reserve_inventory` | `pending` | `none` | `none` | → `held` | none (inventory writes its own) | yes |
| `reserving` (still) | `set_order_status` | → `awaiting_payment` | → `pending` | `none` | `held` | none | yes |
| `charging` | `charge_payment` | `awaiting_payment` | → `succeeded` | `none` | `held` | `payment.succeeded` | yes (a charged order is refunded) |
| `committing` | `commit_inventory` | `awaiting_payment` | `succeeded` | `none` | → `committed` | none | **no**, 409 `past-cancellable-point` |
| `shipping` | `create_shipment` | `awaiting_payment` | `succeeded` | → `created` | `committed` | none | no |
| `confirming` | `set_order_status` | → `confirmed` | `succeeded` | `created` | `committed` | `order.confirmed` | no |
| `notifying` | `notify` (stamps `notified_at`) | `confirmed` | `succeeded` | `created` | `committed` | none | no |
| `done` | workflow has finished | `confirmed` | `succeeded` | `created` | `committed` | none | no |
| *(after the saga)* | carrier route `POST /orders/{id}/shipment/status` | → `shipped` → `delivered` | `succeeded` | → `shipped` → `in_transit` → `delivered` | `committed` | `shipment.status_changed` each time | no |

Code: [`run`](../../services/order/app/v1/orders/workflows/order_workflow.py#L160 "find: async def run(self, inp"), [`set_order_status`](../../services/order/app/v1/orders/workflows/activities.py#L90 "find: async def set_order_status(") (it adds `payment=pending` when the order moves to `awaiting_payment`), [`apply_carrier_update`](../../services/order/app/v1/orders/shipment_repo.py#L40 "find: async def apply_carrier_update(").

## 5. Every failure and cancel path, and what each column ends as

The stage goes to `compensating` while the undo runs, then to `failed` or
`cancelled`.

| What happened | Undo that runs | Order `status` path | Final `payment_status` | Final `shipment_status` | Final reservation | `failure_reason` | Events |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Reserve: not enough stock | nothing (all lines or none) | `pending` → `failed` | `none` | `none` | none | `INSUFFICIENT_STOCK` | `order.failed` |
| Reserve: inventory down / timeout | nothing | `pending` → `failed` | `none` | `none` | none | `INVENTORY_UNAVAILABLE` | `order.failed` |
| Reserve OK, but the `awaiting_payment` write failed | **nothing** (see gap G1) | `pending` → `failed` | `none` | `none` | `held` → `expired` by the sweeper | `INVENTORY_UNAVAILABLE` | `order.failed` |
| Charge declined | release | `awaiting_payment` → `failed` | `failed` | `none` | `released` | `PAYMENT_DECLINED` | `payment.failed`, `order.failed` |
| Charge timed out, nothing captured | refund (says "nothing captured"), release | `awaiting_payment` → `failed` | `failed` | `none` | `released` | `PAYMENT_TIMEOUT` | `payment.failed`, `order.failed` |
| Charge timed out, but it did capture | refund, release | `awaiting_payment` → `failed` | `refunded` | `none` | `released` | `PAYMENT_TIMEOUT` | `order.failed` |
| Commit: reservation had expired | `refunding`, refund, release | `awaiting_payment` → `refunding` → `failed` | `refunded` | `none` | `expired` | `RESERVATION_EXPIRED` | `order.failed` |
| Commit: other failure | `refunding`, refund, release | `awaiting_payment` → `refunding` → `failed` | `refunded` | `none` | `released` | `COMMIT_FAILED` | `order.failed` |
| Ship: address rejected / carrier down | `refunding`, refund, **reverse** commit | `awaiting_payment` → `refunding` → `failed` | `refunded` | `none` | `committed` (+ a `compensation` ledger row) | `FULFILMENT_FAILED` | `order.failed` |
| Confirm write failed | `refunding`, refund, reverse | `awaiting_payment` → `refunding` → `failed` | `refunded` | **`created`** (gap G4) | `committed` + ledger row | `FULFILMENT_FAILED` | `order.failed` |
| Refund after the charge keeps failing for 1 hour | stops | stays **`refunding`** | `succeeded` | as it was | as it was | the reason set at `refunding` | none (gap G2) |
| Customer cancel, right after reserve | release | `pending` → `cancelled` | `none` | `none` | `released` | none (actor + reason in history) | `order.cancelled` |
| Customer cancel, before the charge | release | `awaiting_payment` → `cancelled` | `pending` | `none` | `released` | none | `order.cancelled` |
| Customer cancel, after the charge succeeded | refund, release | `awaiting_payment` → `cancelled` | `refunded` | `none` | `released` | none | `order.cancelled` |
| Operator cancels the workflow while `charging` | refund (to be safe), release | `awaiting_payment` → `cancelled` | `refunded` or `failed` | `none` | `released` | none, actor `system` | `order.cancelled` |
| Operator cancels after `committing` | `refunding`, refund, release or reverse | → `refunding` → `failed` | `refunded` | `none` or `created` | `released` or `committed` + ledger row | `OPERATOR_TERMINATED` | `order.failed` |

Code: [`_fail`](../../services/order/app/v1/orders/workflows/order_workflow.py#L243 "find: async def _fail("), [`_cancellation`](../../services/order/app/v1/orders/workflows/order_workflow.py#L300 "find: async def _cancellation("), [`_operator_cancelled`](../../services/order/app/v1/orders/workflows/order_workflow.py#L321 "find: async def _operator_cancelled("), [`record_refund`](../../services/order/app/v1/orders/repo.py#L445 "find: async def record_refund(").

### 5.1 Every combination a finished order can show

If someone shows you a row, these are the only combinations the code can
produce today:

| `status` | `payment_status` | `shipment_status` | Means |
| --- | --- | --- | --- |
| `confirmed` | `succeeded` | `created` | Happy path, not yet with the carrier |
| `shipped` | `succeeded` | `shipped` or `in_transit` | With the carrier |
| `delivered` | `succeeded` | `delivered` | Done |
| `failed` | `none` | `none` | Failed at reserve |
| `failed` | `failed` | `none` | Declined, or timed out with nothing captured |
| `failed` | `refunded` | `none` or `created` | Failed after the money was taken; money returned |
| `cancelled` | `none` or `pending` | `none` | Cancelled before any charge |
| `cancelled` | `refunded` or `failed` | `none` | Cancelled during or after the charge |
| `refunding` | `succeeded` | any | **Stuck**: the refund is retrying or gave up. Needs an operator |
| `pending` | `none` | `none` | In flight, or the workflow never started (Beat restarts it) |
| `awaiting_payment` | `pending` or `succeeded` | `none` or `created` | In flight |

`refunded` as an order status never appears today (see Q14).

## 6. Questions a reviewer can ask

### Basics

**Q1. Why three status columns and not one?**
They change for different reasons and at different times. Payment can be
`refunded` while the order is `failed` or `cancelled`; the shipment moves
through `in_transit` while the order stays `shipped`. One column would need a
value for every combination (about 20 meaningful ones) and would hide the
reason. Three small machines are easier to check. The order `status` is what
the customer sees; the other two are the detail.

**Q2. What is the difference between the stage and the status?**
The stage is *where the saga is now*, in the workflow's memory. The status is
*what has been committed to the database*. The stage changes first: the
workflow sets `_stage = CHARGING` and only then runs the activity whose
`advance` commits. Also, the stage has values the status does not
(`committing`, `shipping`, `compensating`), and the status has values the
saga never sets (`shipped`, `delivered`).

**Q3. Why is the stage not stored in the database?**
Temporal already stores it, in a better form: the workflow history. On replay
the worker rebuilds `_stage` exactly. A copy in order_db would be a second
truth that can disagree. When the stage is needed (cancel), we ask the
workflow with a query.

**Q4. Why does the order stay `awaiting_payment` until `confirmed`, even after the charge?**
From the customer's view nothing changes until the order is confirmed: stock
committed and shipment booked. The detail is in `payment_status` (already
`succeeded`) and in the stage. Adding states like `paid`, `committed` would
add states and edges that no reader needs.

**Q5. Where does `payment_status = pending` come from? No step "starts" a payment.**
[`set_order_status`](../../services/order/app/v1/orders/workflows/activities.py#L95 "find: payment = PaymentStatus.PENDING") adds it when the order moves to
`awaiting_payment`: from that moment the order waits for its charge. Both
change in the same `advance`, in one commit.

**Q6. How can I see all of this for one order?**
- `GET /orders/{id}`: the three columns, `failure_reason`, and `timeline` (the history rows).
- `GET /orders/{id}/workflow`: stage, `cancel_requested`, Temporal execution status, link to the Temporal UI.
- Temporal UI: every activity, retry and result.
- Adminer: `orders`, `order_status_history`, `outbox`, and `inventory_db.reservations`.
- `make lab`: the order lab traces one order across all of them.

### Who changes what

**Q7. Who is allowed to change a status?**
Only [`OrderRepo.advance`](../../services/order/app/v1/orders/repo.py#L304 "find: async def advance(").
Its callers are the activities `set_order_status`, `charge_payment`,
`create_shipment` and `refund_payment` (through `record_refund`), and the
carrier route through `ShipmentRepo`. Nothing else assigns the columns. This is rule
I2, checked in review.

**Q8. What exactly does `advance` do?**
1. `SELECT ... FOR UPDATE` on the order row.
2. For each column asked to change: check the edge with `transition()`. An illegal edge raises `IllegalTransition` (409).
3. If nothing changes: commit (to release the lock) and return. This is the idempotent no-op.
4. The confirm guard: `confirmed` needs payment `succeeded` and shipment `created`.
5. Write the columns, `version += 1`, a history row if the order `status` changed, outbox rows for the events.
6. One commit: row, history and events land together or not at all.

**Q9. Which status changes write which event?**
[`_write_events`](../../services/order/app/v1/orders/repo.py#L382 "find: async def _write_events("):

| Change | Event |
| --- | --- |
| payment → `succeeded` | `payment.succeeded` |
| payment → `failed` | `payment.failed` |
| status → `confirmed` | `order.confirmed` |
| status → `failed` | `order.failed` |
| status → `cancelled` | `order.cancelled` |
| shipment → `shipped`, `in_transit`, `delivered` | `shipment.status_changed` |
| status → `awaiting_payment`, `refunding`; shipment → `created`; payment → `pending`, `refunded` | **no event** |

`order.created` is written at checkout, not by `advance`. A refund shows as
`payment_status: refunded` inside `order.failed` / `order.cancelled`.

**Q10. Does a carrier update go through the saga?**
No. The saga ends at `done`. Carrier updates arrive later on
`POST /orders/{id}/shipment/status` →
[`ShipmentRepo.apply_carrier_update`](../../services/order/app/v1/orders/shipment_repo.py#L40 "find: async def apply_carrier_update(")
→ `advance`. `shipped` also moves the order to `shipped`, `delivered` moves it
to `delivered`; `in_transit` changes only the shipment. The route refuses an
order that is not `confirmed` or `shipped`.

### Rules and storage

**Q11. Why `text` columns and not a Postgres enum?**
A Postgres enum cannot drop a value, and it only checks the label, never the
move: it would accept all 81 pairs. The code table allows 14. The history
table keeps plain text so old rows stay readable after a value is retired.

**Q12. What if the database holds a value the code does not know?**
The column type reads it as a fallback member
([`process_result_value`](../../common/smartretail_common/db_types.py#L45 "find: def process_result_value(")):
order `status` → `pending`, `payment_status` → `none`, `shipment_status` →
`none`. Be careful here: `review-qa.md` Q7.11 says the fallback has "no
outgoing edges", but `pending` and `none` **do** have edges. See gap G5.

**Q13. Why is `confirmed` guarded on payment and shipment?**
So that no bug, no replay and no wrong caller can confirm an order that was
not paid or has no shipment. The saga order already makes it true; the guard
makes it impossible to break.

**Q14. `refunded` is in the enum. When is it used?**
Never, today. It is for refunds after confirmation (returns:
`confirmed` / `shipped` / `delivered` → `refunding` → `refunded`). Nothing
triggers those (decision 8.5 in business-logic-and-decisions.md, ORD-Q1). A
saga refund ends with `status = failed` and `payment_status = refunded`,
because the order never succeeded.

**Q15. What is the difference between `failed` and `cancelled`?**
`cancelled`: someone asked (customer, admin, or an operator before the
commit), and the actor and reason are in history. `failed`: the system could
not complete the order, and `failure_reason` says why. Both are terminal and
both return the stock and the money.

**Q16. Why is `failure_reason` free text in the DB but an enum in code?**
In code it is the closed set `OrderFailureReason`, so metric labels stay
bounded. In the database it is text, so a retired reason stays readable.

### Timing and races

**Q17. Can the status in the database be behind the stage?**
Yes, for the length of one activity. The stage moves first, then the activity
commits. If the worker crashes, Temporal retries the activity and `advance`
treats an already-applied change as a no-op. The two never disagree on what
is *done*, only on what is *in progress*.

**Q18. Can two writers change the same order at once?**
Yes: two carrier updates for the same order, or a carrier update and a
workflow write such as a compensation. `advance`
locks the row with `FOR UPDATE`, so the second writer waits, then reads the
first one's result and checks its edge against it. If the edge is no longer
legal, it gets `IllegalTransition`. `version` is incremented on every change;
no caller uses `expected_version` today.

**Q19. What if an activity runs twice (retry or replay)?**
Same request, same result: `advance` finds the change already in effect and
does nothing. No second history row and no second event. The providers dedupe
by key (`order-{id}:charge`, `:refund`, `:shipment`).

**Q20. Is there a race in cancellation?**
Yes, a small one. The API reads the stage with a query (say `charging`) and
returns `202`. Before the signal arrives, the saga passes into `committing`.
The signal handler checks the stage again and ignores the request, so the
order confirms. That is why the API answers `requested`, not `cancelled`. Fix:
a Temporal *Update* (accept or reject synchronously), open question ORD-Q4.

**Q21. When is the cancel flag checked?**
Between steps only: after reserve, after `awaiting_payment`, after the charge.
A running activity is never interrupted by the signal. So a customer who
cancels while the charge runs is charged, then refunded.

**Q22. Can an order have `cancel_requested = true` and end `failed`?**
Yes. If the cancel arrives during `charging` and the charge is declined, the
decline is handled first and the order ends `failed`, `PAYMENT_DECLINED`.
`GET /orders/{id}/workflow` still shows `cancel_requested: true`.

**Q23. Why is the commit the cancellable point?**
Before the commit, the stock is only held, so cancelling is a cheap release.
After the commit, the stock is sold; giving it back is a reverse plus a
refund, which is a return, not a cancellation.

### Failure

**Q24. Why does the order go to `refunding` only when it fails after the charge?**
`refunding` tells an operator "money was taken and is being returned". Before
the charge there is no money to return, so the order goes straight to
`failed`. On the timeout path the refund runs without `refunding` because the
charge may never have happened.

**Q25. What does a payment timeout look like in the database?**
`status = failed`, `failure_reason = PAYMENT_TIMEOUT`, and `payment_status`
tells you what really happened: `refunded` (it had captured) or `failed`
(nothing captured). The refund is keyed to the charge, so it is safe either way.

**Q26. Why is the reservation still `committed` after a reverse?**
`committed` records what happened: the stock was sold. The reverse adds a
`compensation` row to the stock ledger that puts the quantity back. That row
is also what makes a second reverse a no-op (INV-16, I8). See
[`reverse`](../../services/inventory/app/v1/reservations/repo.py#L407 "find: async def reverse(").

**Q27. What if the workflow never starts?**
The order stays `pending` with no `workflow_run_id`. Celery Beat's
[`resume_unstarted`](../../services/order/app/v1/orders/tasks/maintenance.py#L59 "find: async def resume_unstarted(")
starts it after 30 s. A cancel in that window gets `503` because there is no
workflow to ask.

## 7. Known gaps (say them before you are asked)

| ID | Gap | Effect | Where |
| --- | --- | --- | --- |
| G1 | The `awaiting_payment` write runs while the stage is still `reserving`. If it fails, `_fail` takes the reserving branch and releases nothing. | Stock stays `held` up to 15 min, until the sweeper expires it. The order is `failed`. The `INVENTORY_UNAVAILABLE` branch for "not charged, not charging" in `_fail` is then never reached. | [`_fail`](../../services/order/app/v1/orders/workflows/order_workflow.py#L243 "find: async def _fail(") |
| G2 | A refund that fails for the whole hour stops the compensation. `REFUND_FAILED` is defined but never set. | The order stays `refunding` with no event; the workflow execution fails. Needs an operator. | `COMPENSATE` options |
| G3 | `refunded` as an order status, and refunds after confirmation, are designed but never written. | No returns flow. | ORD-Q1, decision 8.5 |
| G4 | No compensation cancels a booked shipment. | If the confirm write fails after `create_shipment`, the order is `failed` with `shipment_status = created`. | `_fail` |
| G5 | The unknown-value fallback for order status is `pending`, which has outgoing edges; `review-qa.md` Q7.11 says it has none. | A corrupt value would read as `pending` and could move to `awaiting_payment`, `failed` or `cancelled`. Fix the doc, or use a fallback with no edges. | [`models.py`](../../services/order/app/v1/orders/models.py#L70 "find: status: Mapped[OrderStatus") |
| G6 | `notify` runs only on the happy path. | A `failed` order always has `notified_at = null`. Customer e-mails still go out, from the `order.failed` event. | `run` |
| G7 | `payment.failed` on the timeout path has a null reason. | Consumers cannot tell a timeout from a decline by the event alone. | `record_refund` |

## 8. Try it

`make lab`, then <http://localhost:8095>. Scenarios that show each row of §5:
*Card declined*, *Payment times out*, *Carrier rejects address*, *Refund keeps
failing*, *Place + cancel while charging*. For each, open the trace and
compare the three columns, the timeline, the stage, and the reservation.
