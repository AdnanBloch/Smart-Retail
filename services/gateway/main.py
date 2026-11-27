"""ASGI entry point: ``uvicorn --factory main:create_application`` (RFC 0002).

Pipeline per request: correlation → CORS → route match → per-IP rate limits →
auth policy → per-subject rate limits → size limit → forward → relay.
Operational routes are served locally.

WHERE EACH STAGE RUNS
* correlation: ``RequestContextMiddleware`` (common/smartretail_common/context.py),
  added by ``install_platform`` with ``adopt_inbound_request_id=False``: the gateway
  always makes a new X-Request-ID; services adopt the one it forwards.
* CORS: ``app/core/cors.py`` EdgeCORSMiddleware (preflight answered here).
* everything else: ``app/proxy/routes.py`` proxy, the catch-all route, which calls
  ``state.routes.match`` (``app/proxy/routing.py`` ROUTES: path → upstream name),
  ``state.limiter`` (``app/core/ratelimit.py``), ``app/proxy/auth.py`` enforce_policy,
  then ``app/proxy/forward.py`` forward (size limit, headers, streaming).

``app.state`` below is what those read: the upstream name in a route rule picks
``state.clients[name]``, built here from ``settings.upstreams`` (``app/core/config.py``,
``UPSTREAM_<NAME>_URL``). Walkthrough: docs/walkthroughs/01-gateway-and-identity.md §1.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

from app.core.config import GatewaySettings, get_settings
from app.core.cors import EdgeCORSMiddleware
from app.core.logger import init_logger
from app.core.ratelimit import RateLimiter, create_limiter_redis
from app.docs.openapi import OpenApiAggregator
from app.proxy.forward import make_client
from app.proxy.routing import ROUTES, RouteTable
from app.router import router
from smartretail_common.app import install_platform
from smartretail_common.auth import JwtVerifier


def create_application(
    settings: GatewaySettings | None = None,
    *,
    verifier: JwtVerifier | None = None,
    transports: dict[str, httpx.AsyncBaseTransport] | None = None,
) -> FastAPI:
    settings = settings or get_settings()
    init_logger(settings)
    routes = RouteTable(ROUTES, settings.upstreams)
    verifier = verifier or JwtVerifier.from_settings(settings)

    clients: dict[str, httpx.AsyncClient] = {}
    for name, base_url in settings.upstreams.items():
        if not base_url:
            continue  # an unconfigured upstream answers 503
        client = make_client(
            base_url,
            connect=settings.gateway_upstream_connect_timeout_s,
            read=settings.gateway_upstream_read_timeout_s,
            max_connections=settings.gateway_upstream_max_connections,
            keepalive=settings.gateway_upstream_max_keepalive,
            transport=(transports or {}).get(name),
        )
        clients[name] = client

    # Redis may be down at start-up: limits then fail open (GW-D12), the gateway still starts.
    redis = create_limiter_redis(settings) if settings.gateway_ratelimit_enabled else None
    limiter = RateLimiter(settings, redis)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        # Fail closed: no JWKS from identity and no mounted public key → refuse to start.
        await verifier.refresh_jwks(force=True)
        if not verifier.has_keys:
            raise RuntimeError("no JWT verification key available")
        await limiter.warm()
        yield
        for client in clients.values():
            await client.aclose()
        if redis is not None:
            await redis.aclose(close_connection_pool=True)

    application = FastAPI(
        title="SmartRetail gateway",
        version="1.0.0",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=lifespan,
    )
    application.state.settings = settings
    application.state.routes = routes
    application.state.verifier = verifier
    application.state.clients = clients
    application.state.limiter = limiter
    application.state.upstream_names = tuple(settings.upstreams)
    application.state.openapi = OpenApiAggregator(
        clients,
        public_url=settings.gateway_public_url,
        ttl_seconds=settings.gateway_openapi_cache_ttl_s,
    )

    # Added first so the correlation middleware (added by install_platform)
    # wraps it: preflight responses carry X-Request-ID too.
    application.add_middleware(
        EdgeCORSMiddleware, origins=settings.cors_origins, max_age=settings.gateway_cors_max_age_s
    )
    install_platform(application, adopt_inbound_request_id=False)
    application.include_router(router)
    return application
