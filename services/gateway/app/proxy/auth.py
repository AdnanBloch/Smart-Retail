"""Edge authentication (RFC 0002 GW-1, GW-2). Early rejection only.

Called by ``routes.py`` proxy with the matched ``RouteRule`` and ``app.state.verifier``
(a ``JwtVerifier``, common/smartretail_common/auth.py, built in ``main.py``). It checks
the signature locally with identity's cached public keys; no call to identity per
request. The principal is used only for per-subject rate limits: it is NOT forwarded.
The service verifies the same Authorization header again and decides (GW-1, GW-5).
Walkthrough: docs/walkthroughs/01-gateway-and-identity.md §1 and §3.
"""

from fastapi import Request

from app.proxy.routing import Policy, RouteRule
from smartretail_common.auth import InvalidToken, JwtVerifier, Principal, bearer_token
from smartretail_common.errors import Forbidden


async def enforce_policy(
    request: Request, rule: RouteRule, verifier: JwtVerifier
) -> Principal | None:
    if rule.policy == Policy.PUBLIC:
        return None
    token = bearer_token(request)
    if token is None:
        if rule.policy == Policy.OPTIONAL:
            return None
        raise InvalidToken("missing")
    principal = await verifier.verify(token)
    if principal.is_service:
        # GW-T10: service tokens are for internal routes, which are never routed.
        raise InvalidToken("invalid")
    # Coarse role check from the route rule; ownership is checked only in the service.
    if rule.policy == Policy.BEARER and rule.roles and principal.role not in rule.roles:
        raise Forbidden("This action is not permitted for your role")
    return principal
