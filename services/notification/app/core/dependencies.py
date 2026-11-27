"""Cross-entity FastAPI dependencies: the caller, the admin guard, settings, Redis.

Each entity's ``dependencies.py`` builds its repos.

``current_principal`` and ``require_roles`` are in smartretail_common/auth.py:
they verify the bearer token with ``app.state.verifier`` (a ``JwtVerifier``,
built in main.py) and never call identity. ``get_settings`` and ``get_redis``
return what main.py put on ``app.state``.
"""

from typing import TYPE_CHECKING

from fastapi import Request

from app.core.config import Settings
from app.core.enums import CallerRole
from smartretail_common.auth import current_principal, require_roles

if TYPE_CHECKING:
    from redis.asyncio import Redis

__all__ = ["current_principal", "get_redis", "get_settings", "require_admin"]

require_admin = require_roles(CallerRole.ADMIN)


def get_settings(request: Request) -> Settings:
    return request.app.state.settings


def get_redis(request: Request) -> "Redis":
    return request.app.state.redis
