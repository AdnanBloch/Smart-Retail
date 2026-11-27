"""inventory settings: one ``Settings`` object per process.

Values come from environment variables (pydantic-settings, case-insensitive;
docker-compose.yml sets them). Shared fields (JWT, log level,
``DATABASE_URL`` and pool sizes) come from ``BaseServiceSettings`` and
``DatabaseSettings`` in ``smartretail_common.config``; a missing
``DATABASE_URL`` fails start-up.

Who reads them: main.py ``create_application`` (via ``get_settings``) stores
the object on ``app.state.settings``; per-request code reads it through
app/core/dependencies.py ``get_settings``. The consumer process
(app/core/consumer.py ``main``) and the Celery tasks (app/core/tasks.py and
the ``tasks/maintenance.py`` modules) call ``get_settings`` themselves. The
Celery app (app/core/celery_app.py) reads its broker URL and the Beat sweep
interval (``INVENTORY_SWEEPER_INTERVAL_SECONDS``) from the environment
directly.
"""

from functools import lru_cache

from smartretail_common.config import BaseServiceSettings, DatabaseSettings


class Settings(BaseServiceSettings, DatabaseSettings):
    """RFC 0006 §3.1.1.6. Names keep the RFC's ``INVENTORY_`` prefix."""

    service_name: str = "inventory"
    port: int = 8004

    inventory_reservation_ttl_seconds: int = 900  # B5: 15 minutes
    inventory_default_low_stock_threshold: int = 5
    inventory_lock_timeout_ms: int = 2000
    inventory_statement_timeout_ms: int = 5000
    inventory_lock_retry_attempts: int = 3
    inventory_lock_retry_base_ms: int = 25
    inventory_max_lines_per_reservation: int = 100
    inventory_sweep_batch_size: int = 500
    inventory_sweeper_inprocess: bool = False
    inventory_sweeper_interval_seconds: float = 60

    # The event pipeline (RFC 0001 §3.1.1.6); used by the consumer process.
    kafka_bootstrap_servers: str = "kafka:9092"
    schema_registry_url: str = "http://schema-registry:8081"


@lru_cache
def get_settings() -> Settings:
    return Settings()
