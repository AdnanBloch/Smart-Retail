"""Carrier updates (RFC 0005 §3.1.1.4). One implementation for the admin
simulation route and, in Milestone 3, the HMAC-signed webhook.

Called by routes.py ``simulate_carrier`` (``POST /orders/{id}/shipment/status``,
admin) through the ``shipment_repo`` factory. Not part of the saga: the
workflow only creates the shipment (activities.create_shipment). The write is
``OrderRepo.advance``, which writes the ``shipment.status_changed`` outbox row
that notification and analytics consume.
Walkthrough: docs/walkthroughs/04-after-the-order.md §2.
"""

import uuid
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.v1.orders.enums import OrderStatus, ShipmentStatus
from app.v1.orders.models import Order
from app.v1.orders.repo import Change, OrderRepo
from app.v1.orders.state_machine import IllegalTransition

# What a carrier status does to the order, when it does anything (ORD-2).
ORDER_EFFECT = {
    ShipmentStatus.SHIPPED: OrderStatus.SHIPPED,
    ShipmentStatus.DELIVERED: OrderStatus.DELIVERED,
}


@dataclass(frozen=True)
class CarrierUpdate:
    order: Order
    applied: bool


class ShipmentRepo:
    def __init__(self, session: AsyncSession, settings: Settings) -> None:
        self.orders = OrderRepo(session, settings)

    async def apply_carrier_update(
        self,
        order_id: uuid.UUID,
        status: ShipmentStatus,
        *,
        actor: str,
        tracking_number: str | None = None,
        carrier_event_id: str | None = None,
    ) -> CarrierUpdate:
        """Repeating the current status is a no-op; any other illegal move is 409."""
        # These two checks read without a lock, for a quick answer. advance()
        # below locks the row and checks the transition again.
        order = await self.orders.get_any(order_id)
        if order.shipment_status == status:
            return CarrierUpdate(order, applied=False)
        if order.status not in (OrderStatus.CONFIRMED, OrderStatus.SHIPPED):
            raise IllegalTransition("shipment_status", order.shipment_status, status)
        order = await self.orders.advance(
            order_id,
            Change(
                actor=actor,
                shipment=status,
                status=ORDER_EFFECT.get(status),
                tracking_number=tracking_number,
                context={"carrier_event_id": carrier_event_id},
            ),
        )
        return CarrierUpdate(order, applied=True)
