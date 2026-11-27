"""``order.cancelled`` → release the order's held reservations (RFC 0006 §3.1.2.4).

A safety net beneath the order saga, which releases its reservations itself
before it emits the event: normally every reservation is already released and
this is a no-op. It matters when an order is cancelled by a path that did not
release (an operator, a future admin tool), so no stock stays held until the
expiry sweep.

Producer: order's ``OrderRepo.advance`` writes the outbox row when an order becomes
``cancelled``; outbox-relay publishes it. Caller: ``inventory-consumer``, which finds
``handle`` by event type in the dict in ``app/core/consumer.py`` and runs it inside the
``processed_events`` claim transaction (``PostgresDedupeStore``), so a redelivery is
skipped. ``release_for_order`` never commits; lock contention raises
``InventoryContended``, which the consumer base waits on and retries without counting
an attempt. Walkthrough: docs/walkthroughs/03-inventory.md §5.
"""

import uuid

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.v1.reservations.enums import ReleaseReason
from app.v1.reservations.repo import ReservationRepo
from smartretail_common.events.consumer import Handler
from smartretail_common.events.envelope import Envelope

ACTOR = "consumer:order.cancelled"


def handler(settings: Settings) -> Handler:
    async def handle(event: Envelope, session: AsyncSession) -> None:
        await ReservationRepo(session, settings).release_for_order(
            uuid.UUID(event.payload["order_id"]),
            reason=ReleaseReason.ORDER_CANCELLED,
            actor=ACTOR,
            correlation_id=event.correlation_id,
        )

    return handle
