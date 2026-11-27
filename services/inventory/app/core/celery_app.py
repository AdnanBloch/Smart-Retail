"""inventory's Celery app: ``celery -A app.core.celery_app worker -B`` (RFC 0001 §3.1.1.4).

One worker for inventory, with Beat embedded (PLT-13), on the durable queue
``inventory.maintenance``. The schedule lives here so it is reviewable in one
diff. Every scheduled task is safe to run twice.

Beat only sends a task NAME; the worker runs the function registered with
``@app.task(name=...)`` under that name (Ctrl-click cannot follow it):

* ``smartretail.inventory.sweep_expired_reservations`` →
  ``app/v1/reservations/tasks/maintenance.py`` → ``sweeper.sweep_once`` →
  ``ReservationRepo.expire_due``;
* ``smartretail.inventory.sweep_processed_events`` → ``app/core/tasks.py`` →
  ``smartretail_common.events.dedupe.sweep``;
* ``smartretail.inventory.reconcile_inventory_ledger`` →
  ``app/v1/stock/tasks/maintenance.py`` → ``app/v1/stock/reconcile.py`` reconcile_once.

``include`` below is what imports those modules, so the names get registered.
Runs as the ``inventory-celery`` container. Walkthrough:
docs/walkthroughs/03-inventory.md §3 and §4.
"""

import os

from celery.schedules import crontab

from smartretail_common.celery_app import make_celery

# Read directly, not through Settings: importing the app (Beat, a test) must not
# need the database settings that only a running task uses.
BROKER_URL = os.environ.get("CELERY_BROKER_URL", "amqp://guest:guest@rabbitmq:5672/smartretail")
SWEEP_EVERY_SECONDS = float(os.environ.get("INVENTORY_SWEEPER_INTERVAL_SECONDS", "60"))

app = make_celery(
    "inventory",
    broker_url=BROKER_URL,
    include=[
        "app.v1.reservations.tasks.maintenance",
        "app.v1.stock.tasks.maintenance",
        "app.core.tasks",
    ],
    beat_schedule={
        # B5: replaces the in-process sweeper loop (INV-10).
        "sweep-expired-reservations": {
            "task": "smartretail.inventory.sweep_expired_reservations",
            "schedule": SWEEP_EVERY_SECONDS,
        },
        # PLT-17: 30-day retention of the consumer's dedupe rows.
        "sweep-processed-events": {
            "task": "smartretail.inventory.sweep_processed_events",
            "schedule": crontab(hour=3, minute=0),
        },
        # INV-D23: daily I5/I6 check; detects drift, never corrects it.
        "reconcile-inventory-ledger": {
            "task": "smartretail.inventory.reconcile_inventory_ledger",
            "schedule": crontab(hour=3, minute=30),
        },
    },
)
