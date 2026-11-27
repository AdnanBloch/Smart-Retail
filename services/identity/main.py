"""ASGI entry point: ``uvicorn --factory main:create_application``.

Builds the shared objects once and puts them on ``app.state``. Ctrl-click on a
``Depends(...)`` in a route ends at a small getter that reads one of these:

* ``settings``, ``hasher``, ``keyring``: read by ``get_settings``,
  ``get_hasher``, ``get_keyring`` in app/core/dependencies.py, which the repo
  factories in ``app/v1/*/dependencies.py`` use.
* ``db``: read by ``get_db`` (``smartretail_common.db.get_session``), one
  session per request.
* ``verifier``: read by ``current_principal`` / ``require_roles`` in
  ``smartretail_common.auth``. Here it holds identity's own public keys.

Every URL is listed in app/router.py. Other services verify tokens with the
keys this service serves at ``GET /api/v1/auth/jwks`` (their ``JWKS_URL``).
Walkthrough: docs/walkthroughs/01-gateway-and-identity.md §3.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.core.config import Settings, get_settings
from app.core.db import create_database
from app.core.logger import init_logger
from app.core.security import KeyRing, PasswordHasher
from app.health import routes as health
from app.router import router
from smartretail_common.app import install_platform
from smartretail_common.auth import JwtVerifier


def create_application(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    init_logger(settings)

    # Fails start-up if the active signing key is missing (IDN-5).
    keyring = KeyRing.load(settings.jwt_keys_dir, settings.jwt_active_kid)
    db = create_database(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        await db.dispose()

    application = FastAPI(
        title="SmartRetail identity",
        version="1.0.0",
        description="Users, credentials, roles, merchant profiles, tokens and JWKS (RFC 0003).",
        lifespan=lifespan,
    )
    application.state.settings = settings
    application.state.db = db
    application.state.keyring = keyring
    application.state.hasher = PasswordHasher(settings)
    # identity verifies its own tokens against its key ring, no JWKS round trip.
    application.state.verifier = JwtVerifier(
        issuer=settings.jwt_issuer,
        audience=settings.jwt_audience,
        leeway_seconds=settings.jwt_leeway_seconds,
        static_keys=keyring.public_keys(),
    )

    install_platform(application)
    application.include_router(health.build_router(db, keyring))
    application.include_router(router)
    return application
