"""gateway settings: one ``GatewaySettings`` object per process.

Values come from environment variables (pydantic-settings, case-insensitive;
docker-compose.yml sets them). Shared fields (JWT, log level) come from
``BaseServiceSettings`` in ``smartretail_common.config``; the gateway has no
database. ``_no_wildcard`` fails start-up on a ``*`` CORS origin.

Who reads them: main.py ``create_application`` (via ``get_settings``) builds
the route table and upstream clients (``upstreams``), the JWT verifier, the
rate limiter (app/core/ratelimit.py ``RateLimiter``, limits from ``rl_*``)
and CORS, and stores the object on ``app.state.settings``, where
app/proxy/routes.py reads the body limits and timeouts.
"""

from functools import lru_cache

from pydantic import field_validator

from smartretail_common.config import BaseServiceSettings


class GatewaySettings(BaseServiceSettings):
    service_name: str = "gateway"
    port: int = 8000

    upstream_identity_url: str = "http://identity:8001"
    upstream_catalog_url: str = "http://catalog:8002"
    upstream_order_url: str = "http://order:8003"
    upstream_inventory_url: str = "http://inventory:8004"
    upstream_notification_url: str = "http://notification:8005"
    upstream_analytics_url: str = "http://analytics:8006"
    upstream_assistant_url: str = "http://assistant:8007"

    gateway_cors_allow_origins: str = "http://localhost:3000,http://localhost:5173"
    gateway_cors_max_age_s: int = 600
    gateway_public_url: str = "http://localhost:8000"
    gateway_max_body_bytes: int = 1_048_576
    # GW-14: the media upload route alone accepts larger bodies, and more time.
    gateway_max_upload_bytes: int = 10_485_760
    gateway_upload_read_timeout_s: float = 30.0
    gateway_upstream_connect_timeout_s: float = 2.0
    gateway_upstream_read_timeout_s: float = 10.0
    # The `stream` timeout class (SSE: notifications, assistant chat). Must exceed
    # the longest silent gap a stream may have between keepalives (GW-D30).
    gateway_stream_read_timeout_s: float = 120.0
    gateway_upstream_max_connections: int = 100
    gateway_upstream_max_keepalive: int = 20
    gateway_openapi_cache_ttl_s: int = 60

    # GW-7: rate-limit counters, shared across replicas. Fails open past the timeout.
    redis_url: str = "redis://redis:6379/0"
    gateway_ratelimit_enabled: bool = True
    gateway_ratelimit_redis_timeout_ms: int = 50
    # Warm connections kept for the limiter; a burst queues for one (GW-7).
    gateway_ratelimit_redis_pool_size: int = 20
    rl_default_per_ip_per_min: int = 100
    rl_login_per_ip_per_min: int = 5
    rl_order_create_per_user_per_min: int = 30
    rl_search_anon_per_ip_per_min: int = 20
    rl_search_per_user_per_min: int = 60
    rl_chat_anon_per_ip_per_min: int = 3
    rl_chat_per_user_per_min: int = 10
    rl_generate_per_merchant_per_hour: int = 20
    rl_notif_ack_per_client_per_min: int = 12

    @field_validator("gateway_cors_allow_origins")
    @classmethod
    def _no_wildcard(cls, value: str) -> str:
        if "*" in value:
            raise ValueError("GATEWAY_CORS_ALLOW_ORIGINS must list explicit origins, not '*'")
        return value

    @property
    def cors_origins(self) -> frozenset[str]:
        return frozenset(o.strip() for o in self.gateway_cors_allow_origins.split(",") if o.strip())

    # The names here are the upstream names in app/proxy/routing.py ROUTES; main.py builds
    # one pooled client per name. An empty URL leaves that upstream answering 503.
    @property
    def upstreams(self) -> dict[str, str]:
        return {
            "identity": self.upstream_identity_url,
            "catalog": self.upstream_catalog_url,
            "order": self.upstream_order_url,
            "inventory": self.upstream_inventory_url,
            "notification": self.upstream_notification_url,
            "analytics": self.upstream_analytics_url,
            "assistant": self.upstream_assistant_url,
        }


@lru_cache
def get_settings() -> GatewaySettings:
    return GatewaySettings()
