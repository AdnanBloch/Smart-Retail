"""ASGI entry point: ``uvicorn --factory main:create_application``.

The ``catalog`` API container. Requests arrive through the gateway; the
routers are listed in app/router.py. This is where every ``request.app.state``
value used by a ``Depends(...)`` factory is set: ``db`` (core/db.py get_db),
``settings`` (core/dependencies.py get_settings), ``verifier`` (token checks in
smartretail_common.auth), ``publish_starter`` (products/dependencies.py
publishing_repo) and ``storage`` (media/dependencies.py media_storage).
Tests pass fakes for verifier, publish_starter and storage. The publishing workflow and
the media job do not run here: see app/v1/products/workflows/worker.py (catalog-worker) and
app/core/celery_app.py (catalog-celery).
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.core.config import Settings, get_settings
from app.core.db import create_database
from app.core.logger import init_logger
from app.health import routes as health
from app.router import router
from app.v1.media.storage import MediaStorage, MinioStorage
from app.v1.products.publishing_repo import PublishStarter
from app.v1.products.workflows.client import TemporalPublishStarter
from smartretail_common.app import install_platform
from smartretail_common.auth import JwtVerifier
from smartretail_common.temporal import TemporalClientFactory


def create_application(
    settings: Settings | None = None,
    verifier: JwtVerifier | None = None,
    *,
    publish_starter: PublishStarter | None = None,
    storage: MediaStorage | None = None,
) -> FastAPI:
    settings = settings or get_settings()
    init_logger(settings)
    db = create_database(settings)
    # Temporal is connected on first use: only publishing needs it (CAT-9).
    temporal = TemporalClientFactory(settings.temporal_address, settings.temporal_namespace)
    # Tokens are verified locally (A5): no call to identity per request.
    verifier = verifier or JwtVerifier.from_settings(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        await verifier.refresh_jwks(force=True)
        if not verifier.has_keys:
            raise RuntimeError("no JWT verification key available")
        yield
        await db.dispose()

    application = FastAPI(
        title="SmartRetail catalog",
        version="1.0.0",
        description="Products, variants, categories, media and audit trail (RFC 0004).",
        lifespan=lifespan,
    )
    application.state.settings = settings
    application.state.db = db
    application.state.verifier = verifier
    # The real PublishStarter and MediaStorage behind the Protocols.
    application.state.publish_starter = publish_starter or TemporalPublishStarter(
        temporal, settings
    )
    application.state.storage = storage or MinioStorage(settings)
    install_platform(application)
    application.include_router(health.build_router(db))
    application.include_router(router)
    return application
