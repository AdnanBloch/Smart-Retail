"""The inventory consumer process: ``python -m app.core.consumer`` (RFC 0006 §3.1.2.4).

One process, consumer group ``inventory``, both topics; each handler lives
with the entity whose state it changes (ARC-D27) and this module, used by
two entities, only wires them to the platform's ``EventConsumer`` (dedupe,
retry, DLQ and manual offset commit are the base's, RFC 0001 §3.1.1.1).

Runs as the ``inventory-consumer`` container. Where each event goes:

* ``catalog.product.published`` (catalog's outbox, sent by outbox-relay) →
  ``app/v1/stock/consumers/catalog_product_published.py`` → ``StockRepo.insert_initial``.
* ``order.cancelled`` (order's ``OrderRepo.advance`` outbox row) →
  ``app/v1/reservations/consumers/order_cancelled.py`` →
  ``ReservationRepo.release_for_order``.

No ``store`` is passed, so ``EventConsumer`` uses ``PostgresDedupeStore``: the
``processed_events`` claim and the handler share one transaction in inventory_db
that the store commits. So a handler must never commit itself.
Walkthrough: docs/walkthroughs/03-inventory.md §5.
"""

import asyncio

from app.core.config import Settings, get_settings
from app.core.db import create_database
from app.core.logger import init_logger
from app.v1.reservations.consumers import order_cancelled
from app.v1.stock.consumers import catalog_product_published
from smartretail_common.events.consumer import EventConsumer, serve
from smartretail_common.events.producer import Publisher
from smartretail_common.events.serde import AvroCodec

GROUP = "inventory"


def build(settings: Settings, codec: AvroCodec, dlq: Publisher) -> EventConsumer:
    db = create_database(settings)
    return EventConsumer(
        group=GROUP,
        handlers={
            "catalog.product.published": catalog_product_published.handler(settings),
            # Handlers are looked up by event_type in EventConsumer._outcome
            # (common/events/consumer.py). Walkthrough: docs/walkthroughs/04-after-the-order.md §1.
            "order.cancelled": order_cancelled.handler(settings),
        },
        sessionmaker=db.sessionmaker,
        codec=codec,
        dlq=dlq,
    )


def main() -> None:  # pragma: no cover - process wiring, exercised by the e2e suite
    settings = get_settings()
    init_logger(settings)
    asyncio.run(
        serve(
            lambda codec, dlq: build(settings, codec, dlq),
            bootstrap_servers=settings.kafka_bootstrap_servers,
            schema_registry_url=settings.schema_registry_url,
        )
    )


if __name__ == "__main__":  # pragma: no cover
    main()
