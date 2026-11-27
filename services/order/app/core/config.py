"""order settings: one ``Settings`` object per process.

Values come from environment variables (pydantic-settings, case-insensitive;
docker-compose.yml sets them). Shared fields (JWT, log level,
``DATABASE_URL`` and pool sizes) come from ``BaseServiceSettings`` and
``DatabaseSettings`` in ``smartretail_common.config``; a missing
``DATABASE_URL`` fails start-up.

Who reads them: main.py ``create_application`` (via ``get_settings``) stores
the object on ``app.state.settings``; per-request code reads it through
app/core/dependencies.py ``get_settings``. The Temporal worker
(app/v1/orders/workflows/worker.py ``main``, ``order-worker``) and the recovery task
(app/v1/orders/tasks/maintenance.py ``resume``, ``order-celery``) call
``get_settings`` themselves. The Celery app (app/core/celery_app.py) reads
its broker URL from the environment directly.
"""

from decimal import Decimal
from functools import lru_cache

from smartretail_common.config import BaseServiceSettings, DatabaseSettings


class Settings(BaseServiceSettings, DatabaseSettings):
    """RFC 0005 §3.1.1.6 (ORD-14)."""

    service_name: str = "order"
    port: int = 8003

    # The one synchronous call in the system (A13): the snapshot at checkout.
    catalog_base_url: str = "http://catalog:8002"
    catalog_timeout_seconds: float = 2.0

    # Workflow-side calls to inventory use a client-credentials service token (ORD-11).
    inventory_base_url: str = "http://inventory:8004"
    identity_token_url: str = "http://identity:8001/api/v1/auth/token"
    service_client_id: str = "temporal-worker"
    service_client_secret: str = ""

    temporal_address: str = "temporal:7233"
    temporal_namespace: str = "smartretail"
    # PLT-D13: `order-lifecycle` (RFC 0005 said `orders`; RFC 0001 owns the name).
    order_task_queue: str = "order-lifecycle"
    order_workflow_execution_timeout_seconds: int = 86_400
    # ORD-D37: per-replica pull limits on `order-lifecycle`. Activities are
    # I/O-bound HTTP and DB calls, so 50 at once keeps one process busy without
    # exhausting its 30 DB connections; scale out with replicas, not these.
    order_worker_max_concurrent_activities: int = 50
    order_worker_max_concurrent_workflow_tasks: int = 50
    # Optional cap on this replica's activity starts per second (None = no cap).
    order_worker_max_activities_per_second: float | None = None

    idempotency_ttl_hours: int = 24
    idempotency_in_progress_lease_seconds: int = 30

    order_shipping_fee: Decimal = Decimal("0.00")
    order_max_lines: int = 50
    order_max_quantity_per_line: int = 999

    # Deterministic provider fakes (A9, B10): every saga branch reachable by configuration.
    fake_payment_decline_token: str = "tok_decline"
    fake_payment_timeout_token: str = "tok_timeout"
    fake_payment_flaky_token: str = "tok_flaky_2"
    fake_payment_refund_fail_token: str = "tok_refund_fail"
    fake_provider_timeout_seconds: float = 30
    fake_shipping_reject_postcode: str = "00000"
    fake_shipping_timeout_postcode: str = "99999"


@lru_cache
def get_settings() -> Settings:
    return Settings()
