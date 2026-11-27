"""Cross-entity FastAPI dependencies: role guards and the internal scope guard.

Each entity's ``dependencies.py`` builds its repos.
"""

from fastapi import Request

from app.core.config import Settings
from app.core.enums import CallerRole
from smartretail_common.auth import require_roles, require_scope

__all__ = ["get_settings", "require_internal", "require_stock_manager"]

# The scope an internal route requires on a service token (INVENTORY_SERVICE_SCOPE).
INTERNAL_SCOPE = "inventory:internal"

# Both are factories from common/smartretail_common/auth.py. The returned dependency
# verifies the JWT locally with request.app.state.verifier (set in main.py). The role
# check is coarse; ownership is checked on the row (app/v1/stock/access.py).
require_stock_manager = require_roles(CallerRole.MERCHANT, CallerRole.ADMIN)
# Service tokens only (user tokens get 403, even an admin's). Identity issues the token
# to client temporal-worker, used by order-worker and catalog-worker. Walkthrough:
# docs/walkthroughs/01-gateway-and-identity.md §4.
require_internal = require_scope(INTERNAL_SCOPE)


def get_settings(request: Request) -> Settings:
    return request.app.state.settings
