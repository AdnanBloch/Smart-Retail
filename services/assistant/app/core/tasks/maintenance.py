"""Retention on the shared ``processed_events`` table (PLT-17), which no entity owns (AST-D29).

Scheduled daily by Beat (core/celery_app.py ``beat_schedule``), runs in
``assistant-celery``; the delete is smartretail_common/events/dedupe.py ``sweep``.
"""

from app.core.celery_app import TASK_PREFIX, app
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


@app.task(name=TASK_PREFIX + "sweep_processed_events", **TASK_DEFAULTS)
def sweep_processed_events() -> int:
    return run_async(sweep)
