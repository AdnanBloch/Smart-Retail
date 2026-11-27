# Inventory: stock, reservations, expiry, reconciliation

How stock is never oversold, even under a flash sale. Index:
[README.md](README.md). Design: [RFC 0006](../rfcs/0006-inventory-service.md);
the reserved counter is defended in
[distributed-systems-and-failure-modes.md §7](../distributed-systems-and-failure-modes.md).

## 0. The rules every inventory write follows

| Rule | Code | Why |
| --- | --- | --- |
| The database refuses oversell: `CHECK (on_hand >= reserved AND reserved >= 0)`; `available` is a generated column | [`StockItem`](../../services/inventory/app/v1/stock/models.py#L32 "find: CheckConstraint(") | Even a bug in Python cannot sell stock that is not there (I1, I2) |
| Locks are taken in one order: `stock_items` rows by ascending `variant_id`, then `reservations` | [`_lock_items`](../../services/inventory/app/v1/reservations/repo.py#L252 "find: async def _lock_items(") | Two orders locking {A,B} and {B,A} would deadlock; one global order makes cycles impossible (INV-D7) |
| Every write runs in [`in_locked_transaction`](../../services/inventory/app/v1/stock/locking.py#L58 "find: async def in_locked_transaction("): `lock_timeout` 2 s, retry on lock timeout / deadlock / serialization error, then `503 InventoryContended`; a CHECK violation → 409 | | Bounded waiting under contention (INV-D8) |
| Every quantity change writes a `stock_movements` ledger row in the same transaction | [`ledger_repo.record`](../../services/inventory/app/v1/stock/ledger_repo.py#L16 "find: def record(") | The ledger is the history; the counters can be checked against it (I6) |
| Only the state machine changes a reservation status: `held → committed / released / expired`, the other three terminal | [`transition`](../../services/inventory/app/v1/reservations/state_machine.py#L41 "find: def transition(") | One place to read the legal moves |

**Where Ctrl-click stops:** `in_locked_transaction(session, settings, work)`
takes a closure. The business logic is the nested `async def work()` inside
each repo method, not the helper.

## 1. Merchant sets or adjusts stock

- `PUT /api/v1/inventory/{variant_id}` `{"on_hand": 40}`, optional `If-Match: <version>`:
  [`set_on_hand`](../../services/inventory/app/v1/stock/repo.py#L180 "find: async def set_on_hand(").
  Lock the row, check ownership on the row itself, compare `If-Match`
  (mismatch → 409), refuse `on_hand < reserved` (409 `stock-below-reserved`),
  ledger row, version + 1, commit. **Without `If-Match` the last write wins**
  (INV-9).
- `POST …/adjust` `{"delta": 5, "reason": "restock"}` with `Idempotency-Key`:
  [`adjust`](../../services/inventory/app/v1/stock/repo.py#L219 "find: async def adjust("). The key becomes a
  deterministic movement id, so a retried adjust finds its ledger row and
  writes nothing (INV-11, INV-D30).
- `GET /api/v1/inventory/{variant_id}` is public, no lock.

## 2. Reserve, commit, release, reverse (called by the order saga)

All four are `/internal/v1/inventory/reservations/…`, blocked at the gateway,
reached only with the worker's service token (scope `inventory:internal`, see
[01 §4](01-gateway-and-identity.md#4-service-to-service-the-workers-token)).

**Reserve** [`ReservationRepo.reserve`](../../services/inventory/app/v1/reservations/repo.py#L103 "find: async def reserve("):

1. Merge duplicate lines, sort by `variant_id`.
2. **Fast reject** with an unlocked read: it may only refuse, never grant
   (INV-D9). Skipped when the order already holds reservations, so a Temporal
   retry is not refused against its own hold (INV-D28).
3. Lock the stock rows, then check for a **replay**: the same order and lines
   already held → return them (`200` instead of `201`). Unique
   `(order_id, variant_id)` is the last guard (I3).
4. For each line: `reserved += q`, a `held` row with `expires_at = now + 15 min`,
   ledger row, outbox `inventory.reserved`, and `inventory.stockout` when
   available hits 0 or crosses the low-stock threshold. One commit.
5. Not enough stock: [`_refuse`](../../services/inventory/app/v1/reservations/repo.py#L208 "find: async def _refuse(")
   writes `inventory.stockout` (`reservation_refused`) in **its own** commit
   (an outbox row in the rolled-back transaction would vanish), then `409
   insufficient-stock`.

**Commit** [`commit`](../../services/inventory/app/v1/reservations/repo.py#L275 "find: async def commit("):
`held → committed`, `reserved -= q`, `on_hand -= q`. Already committed → returned
as is. **`expires_at` is not checked** (INV-6, INV-D13): an unswept held row
still holds its stock, so committing cannot oversell, and refusing would
refund a paid order. No event: `order.confirmed` already states the fact.

**Release** [`release`](../../services/inventory/app/v1/reservations/repo.py#L307 "find: async def release("):
`held → released`, `reserved -= q`, outbox `inventory.released`. Already
released or expired → success. Committed → 409 (use reverse).

**Reverse** [`reverse`](../../services/inventory/app/v1/reservations/repo.py#L407 "find: async def reverse("):
after a commit: `on_hand += q` and a `compensation` ledger row. A second
reverse finds that row and does nothing. The status stays `committed`; there
is no `reversed` state (INV-16, INV-D14), so the transition table and its
tests did not change.

**Say this in the review:** "Stock is protected three times: a database CHECK
that cannot be bypassed, row locks in one global order, and idempotent
operations keyed by order and variant, so Temporal can retry any of them."

## 3. Expiry: the reservation sweeper

A held reservation that is never committed (a stuck or abandoned order) must
give its stock back.

- Runs in **`inventory-celery`** with Beat: task
  [`smartretail.inventory.sweep_expired_reservations`](../../services/inventory/app/v1/reservations/tasks/maintenance.py#L30 "find: def sweep_expired_reservations")
  every 60 s. Optional fallback: an asyncio loop in the API process
  (`INVENTORY_SWEEPER_INPROCESS=true`, INV-D12).
- [`expire_due`](../../services/inventory/app/v1/reservations/repo.py#L439 "find: async def expire_due("):
  an unlocked query for candidates (`held`, past `expires_at`, 500 at a time),
  then each one in its **own** locked transaction that **re-checks** the
  status and time: `held → expired`, `reserved -= q`, ledger row,
  `inventory.released` (`expired`).
- **Two sweepers at once are safe**: they serialise on the row lock and the
  loser sees the status already changed.
- The saga's steps fit inside the 15-minute TTL (ORD-10), so a slow order is
  not swept from under itself.

## 4. Reconciliation of the reserved counter

`stock_items.reserved` is a counter next to the `reservations` rows. It exists
so the database CHECK can enforce "never oversell" and `available` can be a
stored column (INV-D32). The risk is drift, so:

- [`reconcile_once`](../../services/inventory/app/v1/stock/reconcile.py#L77 "find: async def reconcile_once(")
  runs daily at 03:30 (Beat `reconcile-inventory-ledger`). It compares
  `on_hand` and `reserved` with the ledger sums and with Σ held reservations.
- It **reports, never corrects**: one warning per drifting variant and a
  count. A fix is a human `manual_adjustment`, so the ledger stays the record.

## 5. The `order.cancelled` consumer

`inventory-consumer`, group `inventory`. The handler is registered by event
name in [`core/consumer.py`](../../services/inventory/app/core/consumer.py#L44 "find: \"order.cancelled\"")
and calls [`release_for_order`](../../services/inventory/app/v1/reservations/repo.py#L345 "find: async def release_for_order(").
It is a **safety net**: the saga already released, so it usually finds
nothing held. It uses `locked()`, not `in_locked_transaction`, because the
consumer's dedupe claim must commit in the same transaction (see
[04 §1](04-after-the-order.md#1-how-every-consumer-works)).

The same consumer creates stock rows from `catalog.product.published`, idempotently.

## 6. Failure and concurrency cases

| Case | What happens |
| --- | --- |
| Flash sale on one variant | Requests queue on the row lock (2 s timeout, bounded retry); the CHECK refuses any oversell; the losers get 409. |
| Temporal retries a reserve after a timeout | Replay detected under the lock → same reservations, `200`. |
| Expired but not swept, commit arrives | Commit succeeds (INV-6). If the sweeper got the lock first → `409 reservation-not-held`, the saga fails the order and refunds. |
| Reverse twice | The ledger row makes the second a no-op. |
| Merchant sets stock below reserved | 409; the DB CHECK would refuse it anyway. |
| Consumer gets the same event twice | `processed_events` claim → duplicate, nothing done. |
| Celery down | No expiry until it returns, or enable the in-process sweeper; running both is safe. |

## 7. Try it

Order lab → **Flows → Stock**: set stock with and without `If-Match`, send an
adjust twice with one key, read the movements. **Failure lab → Oversell** puts
more in the cart than is available (409 at reserve). **Failure lab → Expire a
reservation** shows the SQL to back-date one in Adminer and the sweep within
60 s. Tables: `inventory_db.stock_items`, `reservations`, `stock_movements`,
`outbox`, `processed_events`. Queue: `inventory.maintenance`.

## 8. Likely questions

| Question | Answer |
| --- | --- |
| Why both a `reserved` counter and reservation rows? | The counter lets a CHECK prevent oversell and keeps `available` indexable; drift is caught daily (INV-D32). |
| Why does commit ignore `expires_at`? | An unswept held row still holds stock; refusing would refund a paid order (INV-6). |
| Why sort the locks? | A total lock order makes deadlocks impossible (INV-D7). |
| Why no `reversed` state? | A ledger row gives idempotency without changing the state machine (INV-D14). |
| What if Celery is down? | Turn on the in-process sweeper; both together are safe (INV-D12). |
