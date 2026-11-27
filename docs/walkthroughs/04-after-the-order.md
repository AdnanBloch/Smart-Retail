# After the order: consumers, shipment, notifications, analytics, DLQ

Everything that happens because an event was published. Index:
[README.md](README.md). Design: [RFC 0007](../rfcs/0007-notification-service.md),
[RFC 0008](../rfcs/0008-analytics-service.md); Kafka rules in
[messaging-and-consistency.md](../messaging-and-consistency.md).

## 1. How every consumer works

All consumers (inventory, notification, analytics, assistant-indexer) use one
class, [`EventConsumer`](../../common/smartretail_common/events/consumer.py#L105 "find: class EventConsumer").
Learn it once and every consumer is the same:

1. Poll with `enable.auto.commit=false`, `cooperative-sticky` assignment.
2. [Decode](../../common/smartretail_common/events/consumer.py#L150 "find: async def _outcome(") the Avro
   message. Cannot decode → straight to `<topic>.dlq` (poison).
3. Look up the handler **by `event_type` in a dict** that the service built.
   No handler → ignored. *This is where Ctrl-click stops*: the dict is filled
   in each service's `build()`, e.g.
   [notification](../../services/notification/app/core/consumer.py#L62 "find: dict.fromkeys(record.EVENT_TYPES").
4. Run it inside the dedupe store: **one DB transaction** that first inserts
   `processed_events (consumer_group, event_id) ON CONFLICT DO NOTHING`
   ([`PostgresDedupeStore.run`](../../common/smartretail_common/events/dedupe.py#L65 "find: class PostgresDedupeStore")),
   then runs the handler. Already there → duplicate, skip.
5. Errors:
   - a **dependency** is down (DB, Mongo, Redis, lock contention): wait
     0.5 s → 8 s and retry **without limit**, never dead-letter
     (PLT-D40: "the message is fine; the world is not");
   - any other error: 3 attempts with backoff, then
     [`_dead_letter`](../../common/smartretail_common/events/consumer.py#L200 "find: async def _dead_letter(")
     to `<topic>.dlq` with `dlq.*` headers.
6. Optional `after_commit` hook (notification uses it), only when handled.
7. **Then** commit the Kafka offset, for every outcome. A crash before this
   point means redelivery, which step 4 turns into a duplicate.

**Say this in the review:** "At-least-once delivery, made effectively-once by
a dedupe row in the same transaction as the effect, and the offset is
committed only after that transaction. Outages wait; only bad messages go to
the DLQ."

**DLQ replay** is manual: `make dlq-replay TOPIC=smartretail.<event> [EVENT_ID=…]`
([`dlq_replay.py`](../../scripts/dlq_replay.py#L1 "find: \"\"\"")). Automatic replay of a
poison message would loop forever (PLT-D8). Replaying one that had already
succeeded is harmless, thanks to dedupe.

## 2. Shipment updates (admin carrier simulation)

`POST /api/v1/orders/{id}/shipment/status` `{"status":"shipped"}` (admin;
replaced by a signed carrier webhook later):

1. [`ShipmentRepo.apply_carrier_update`](../../services/order/app/v1/orders/shipment_repo.py#L40 "find: async def apply_carrier_update(").
   Same status again → no-op (`applied=false`). Order must be `confirmed` or `shipped`.
2. `OrderRepo.advance`: row lock, transition tables
   (`created → shipped → in_transit | delivered`), history row, and outbox
   `shipment.status_changed` (only carrier statuses emit it; `created` was
   announced by `order.confirmed`), one commit.
3. Consumers: `notification` (customer message and e-mail for `shipped`,
   `in_transit`, `delivered`) and `analytics` (stored raw only).

## 3. Notifications

**Event → rows** (`notification-consumer`, group `notification`):

1. Handler [`RecordingRepo.record`](../../services/notification/app/v1/notifications/recording_repo.py#L56 "find: async def record(")
   resolves the recipient and template from a fixed table
   ([`utils.py`](../../services/notification/app/v1/notifications/utils.py#L48 "find: \"order.confirmed\"")),
   renders it, and inserts one row per channel (`in_app`, `email`) with
   `ON CONFLICT DO NOTHING`. A unique index on `(event_id, user_id, channel)`
   is a second dedupe line (NTF-1).
2. The base commits. Then the
   [`after_commit`](../../services/notification/app/v1/notifications/consumers/after_commit.py#L59 "find: def after_commit(") hook:
   - publishes to Redis `nt:user:{id}` so open browser streams update;
   - enqueues the e-mail **by task name**
     `smartretail.notification.dispatch_notification`.
   Both may fail: the rows are durable, so a stream catches up on reconnect
   and a Beat job re-enqueues e-mails without an attempt (NTF-6).

**Why after commit?** A rolled-back transaction must never produce a push or
an e-mail (C16, NTF-D34).

**E-mail** (`notification-celery`, queue `notification.notifications`):
[`dispatch_notification`](../../services/notification/app/v1/notifications/tasks/dispatch.py#L57 "find: def dispatch_notification(")
→ [`dispatch_once`](../../services/notification/app/v1/notifications/dispatch_repo.py#L50 "find: async def dispatch_once("):
lock the row; already `sent` → stop; 5 attempts → give up; insert attempt
`pending` and **commit before calling the provider**; send; record `sent` or
`failed`. Retries with full-jitter backoff (2 s → 300 s).

**There is no SMTP.** The adapter is a Protocol; the real one is
[`EmailLogAdapter`](../../services/notification/app/v1/notifications/adapters/email_log.py#L20 "find: class EmailLogAdapter"),
which writes the log line `email sent`. See it with
`docker compose logs -f notification-celery | grep "email sent"`.

**Real-time stream:** `POST /api/v1/notifications/stream-ticket` gives a
single-use ticket (60 s, Redis), because a browser `EventSource` cannot send
an `Authorization` header and a JWT in a URL leaks into logs (C19). Then
`GET /stream?ticket=…` subscribes to Redis **before** the catch-up query so
nothing published in between is lost (NTF-10). At most 3 streams per user.

**Payment events** have a no-op handler: the event is still recorded in
`processed_events`, and the customer is told by the order events, not twice (NTF-7, NTF-D36).

## 4. Analytics

`analytics-consumer`, group `analytics`, subscribed to **every** event that has
a schema with **one** handler; the per-type logic is a dict
([`LIVE`](../../services/analytics/app/v1/metrics/rollups.py#L325 "find: LIVE")).

- Dedupe is in **MongoDB**, not Postgres:
  [`MongoDedupeStore`](../../services/analytics/app/v1/metrics/consumers/dedupe.py#L64 "find: class MongoDedupeStore"):
  one Mongo transaction (replica set required, ANL-1) that inserts
  `processed_events`, upserts `raw_events`, and applies `$inc` roll-ups.
  Events older than 29 days are skipped.
- Roll-ups use `$inc` and `$max`, so the order events arrive in does not matter.
- A **DLQ observer** (group `analytics-dlq-observer`) counts every `*.dlq`
  message into `failure_stats`; it never dead-letters itself (ANL-9).
- Hourly `rebuild_daily_rollups` (Celery) re-folds `raw_events` and repairs
  drift, including an `order.confirmed` that arrived before its
  `assistant.interaction` (two topics, no common order).
- Backfill: `make analytics-backfill PROJECTION=shipments SINCE=YYYY-MM-DD`,
  CLI only (ANL-D20).
- Read API `/api/v1/analytics/…`: merchants see their own data, admins all.

## 5. Failure cases

| Case | What happens |
| --- | --- |
| Consumer crashes mid-message | Transaction rolls back, offset not committed → redelivered, handled again. |
| Crash after commit, before offset commit | Redelivered → duplicate; `after_commit` does **not** run again. Push recovered by stream catch-up, e-mail by the re-enqueue sweep. |
| Poison message | 3 attempts → `.dlq`; analytics counts it; `make dlq-replay` after a fix. |
| E-mail provider fails | Retries up to 5 attempts, then logged as exhausted. |
| Postgres or Mongo down | Consumer waits on the same message; lag grows (Kafka UI); nothing is lost or dead-lettered. |
| Redis down | Pushes skipped, stream endpoints 503; clients catch up later. |

## 6. Not built yet

- Notification preferences: the event → channel table is a constant (NTF-3);
  `push_subscriptions` exists but nothing uses it (NTF-D22).
- Shipments have no live analytics formula; only the backfill projection (ANL-D40).

## 7. Try it

Order lab: confirm an order, then the admin carrier buttons
(**shipped → in_transit → delivered**); **Flows → Notifications** lists them
with the unread count. **Failure lab → Stop a consumer** gives the command to
stop `notification-consumer` and shows the lag building in Kafka UI, then
catching up. Kafka UI → *Consumers* → `notification`, `analytics`.

## 8. Likely questions

| Question | Answer |
| --- | --- |
| Can a customer get two e-mails? | Rarely: rows are unique per event, user and channel and attempts are locked, but a crash between send and record means the sweep resends. At-least-once. |
| Why not dead-letter when Mongo is down? | That would turn an outage into data loss (PLT-D40, ANL-D30). |
| Why commit the attempt before calling the provider? | A crash then leaves a visible `pending` attempt for the sweep. |
| Why one consumer for all analytics events? | One process per service, not per topic (RFC 0008 Q2). |
| Why does payment have a no-op handler? | To record the event as processed while the customer hears it once, through the order event (NTF-D36). |
