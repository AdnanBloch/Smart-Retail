"""Platform maintenance for notification's consumer (PLT-17): the dedupe table is
the consumer base's, not an entity's, so it lives in ``core`` (ARC-D27).

Started by Beat by name (``sweep-processed-events`` in core/celery_app.py, daily
03:00); the delete itself is ``smartretail_common.events.dedupe.sweep``."""

from app.core.celery_app import SWEEP_DEDUPE_TASK, app
from app.core.config import get_settings
from app.core.db import create_database
from smartretail_common.celery_app import TASK_DEFAULTS, run_async
from smartretail_common.events import dedupe


async def sweep() -> int:
    db = create_database(get_settings())
    try:
        async with db.sessionmaker() as session:
            return await dedupe.sweep(session)
    finally:
        await db.dispose()


@app.task(name=SWEEP_DEDUPE_TASK, **TASK_DEFAULTS)
def sweep_processed_events() -> int:
    return run_async(sweep)
