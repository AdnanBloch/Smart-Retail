"""In-process driver for the reservation expiry sweeper (RFC 0006 INV-10).

Two callers, both of ``sweep_once``:

* Celery Beat (the normal path): ``tasks/maintenance.py``
  sweep_expired_reservations, every 60 s by default, in ``inventory-celery``;
* ``run_forever`` below: an asyncio loop that ``main.py`` starts in the API process
  only when ``INVENTORY_SWEEPER_INPROCESS=true`` (fallback when Beat is down).

Both end in ``ReservationRepo.expire_due()`` (``repo.py``). Running both at once
is safe for the same reason two Celery workers are: every expiry is re-checked
under its row locks. Walkthrough: docs/walkthroughs/03-inventory.md §3.
"""

import asyncio
import logging

from app.core.config import Settings
from app.v1.reservations.repo import ReservationRepo
from smartretail_common.db import Database

logger = logging.getLogger("inventory.sweeper")


async def sweep_once(db: Database, settings: Settings) -> int:
    async with db.sessionmaker() as session:
        expired = await ReservationRepo(session, settings).expire_due()
    if expired:
        logger.info("expired reservations", extra={"count": expired})
    return expired


async def run_forever(db: Database, settings: Settings) -> None:
    while True:
        try:
            await sweep_once(db, settings)
        except Exception:  # a failed sweep is retried on the next tick
            logger.exception("reservation sweep failed")
        await asyncio.sleep(settings.inventory_sweeper_interval_seconds)
