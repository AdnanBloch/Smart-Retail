"""The route table (RFC 0002 §3.1.2.1): identity, catalog, and from Milestone 2
order and inventory (GW-T10).

Patterns are matched segment by segment: a literal, ``{id}`` for any single
segment, or a trailing ``**`` for the rest of the path. The most specific
matching pattern wins (most literal segments, then longest); then method.
Paths are forwarded unchanged. Anything unmatched is ``404 route-not-found``.

Role sets here are coarse early rejection and must be looser than or equal
to the service's own checks (GW-1); a gateway allow is never authorisation.

How a route reaches a service: the third argument of ``_r`` is an upstream NAME.
``main.py`` builds ``RouteTable(ROUTES, settings.upstreams)`` (start-up fails on an
unknown name) and one httpx client per name; ``routes.py`` proxy calls
``RouteTable.match`` and hands the rule to ``forward.py``. To find the code behind a
path, open that service's ``app/router.py`` (same path; nothing is rewritten).
Walkthrough: docs/walkthroughs/01-gateway-and-identity.md §1.
"""

from dataclasses import dataclass, field
from enum import StrEnum

from app.core.ratelimit import RateFamily

ADMIN = "admin"
MERCHANT = "merchant"
CUSTOMER = "customer"
CATALOG_WRITERS = frozenset({MERCHANT, ADMIN})
STOCK_MANAGERS = frozenset({MERCHANT, ADMIN})
ORDER_READERS = frozenset({CUSTOMER, ADMIN})
ANALYTICS_READERS = frozenset({MERCHANT, ADMIN})


class Policy(StrEnum):
    PUBLIC = "public"  # Authorization ignored here and forwarded unchanged
    OPTIONAL = "optional"  # a token, if present, must verify
    BEARER = "bearer"  # a valid user token is required; roles if non-empty
    BLOCKED = "blocked"  # 404, as if the route did not exist


@dataclass(frozen=True)
class RouteRule:
    pattern: str
    methods: frozenset[str]
    upstream: str
    policy: Policy
    roles: frozenset[str] = field(default_factory=frozenset)
    # GW-14: the larger body limit and the `upload` timeout class.
    upload: bool = False
    # GW-D30: the `stream` timeout class, for server-sent events.
    stream: bool = False
    # GW-7: the route's own rate-limit family, stacked on `default`.
    rate: RateFamily | None = None

    @property
    def segments(self) -> tuple[str, ...]:
        return tuple(s for s in self.pattern.split("/") if s)

    @property
    def specificity(self) -> tuple[int, int]:
        segs = self.segments
        literals = sum(1 for s in segs if s not in ("{id}", "**"))
        return literals, len(segs)

    def matches(self, path_segments: tuple[str, ...]) -> bool:
        segs = self.segments
        if segs and segs[-1] == "**":
            head = segs[:-1]
            if len(path_segments) < len(head):
                return False
            segs, path_segments = head, path_segments[: len(head)]
        if len(segs) != len(path_segments):
            return False
        return all(s == "{id}" or s == p for s, p in zip(segs, path_segments, strict=True))


def _r(
    pattern: str,
    methods: str,
    upstream: str,
    policy: Policy,
    roles: frozenset[str] | set[str] = frozenset(),
    *,
    upload: bool = False,
    stream: bool = False,
    rate: RateFamily | None = None,
) -> RouteRule:
    methods_set = frozenset(methods.split(","))
    return RouteRule(pattern, methods_set, upstream, policy, frozenset(roles), upload, stream, rate)


P = Policy
RL = RateFamily
ROUTES: tuple[RouteRule, ...] = (
    # identity
    _r("/api/v1/auth/register", "POST", "identity", P.PUBLIC),
    _r("/api/v1/auth/login", "POST", "identity", P.PUBLIC, rate=RL.LOGIN),
    _r("/api/v1/auth/refresh", "POST", "identity", P.PUBLIC),
    _r("/api/v1/auth/jwks", "GET", "identity", P.PUBLIC),
    _r("/api/v1/auth/logout", "POST", "identity", P.BEARER),
    _r("/api/v1/auth/token", "POST", "identity", P.BLOCKED),  # service tokens: never routed
    _r("/api/v1/users/me", "GET,PATCH", "identity", P.BEARER),
    _r("/api/v1/users/me/password", "POST", "identity", P.BEARER),
    _r("/api/v1/users", "GET", "identity", P.BEARER, {ADMIN}),
    _r("/api/v1/users/{id}", "GET,PATCH", "identity", P.BEARER, {ADMIN}),
    _r("/api/v1/merchants", "GET", "identity", P.OPTIONAL),
    _r("/api/v1/merchants/{id}", "GET", "identity", P.OPTIONAL),
    # Not in the RFC 0002 table, which routes /merchants/* as GET only; added
    # so the M1 identity endpoint PATCH /merchants/me is reachable.
    _r("/api/v1/merchants/me", "GET", "identity", P.OPTIONAL),
    _r("/api/v1/merchants/me", "PATCH", "identity", P.BEARER, {MERCHANT}),
    # catalog
    _r("/api/v1/categories", "GET", "catalog", P.OPTIONAL),
    _r("/api/v1/categories/{id}", "GET", "catalog", P.OPTIONAL),
    _r("/api/v1/categories", "POST", "catalog", P.BEARER, {ADMIN}),
    _r("/api/v1/categories/{id}", "PATCH,DELETE", "catalog", P.BEARER, {ADMIN}),
    _r("/api/v1/products", "GET", "catalog", P.OPTIONAL),
    _r("/api/v1/products", "POST", "catalog", P.BEARER, CATALOG_WRITERS),
    _r("/api/v1/products/me", "GET", "catalog", P.BEARER, {MERCHANT}),
    _r("/api/v1/products/{id}", "GET", "catalog", P.OPTIONAL),
    _r("/api/v1/products/{id}", "PATCH,DELETE", "catalog", P.BEARER, CATALOG_WRITERS),
    _r("/api/v1/products/{id}/history", "GET", "catalog", P.BEARER, CATALOG_WRITERS),
    _r("/api/v1/products/{id}/status", "POST", "catalog", P.BEARER, CATALOG_WRITERS),
    _r("/api/v1/products/{id}/publish-status", "GET", "catalog", P.BEARER, CATALOG_WRITERS),
    _r("/api/v1/products/{id}/variants", "POST", "catalog", P.BEARER, CATALOG_WRITERS),
    _r("/api/v1/products/{id}/media", "POST", "catalog", P.BEARER, CATALOG_WRITERS),
    _r(
        "/api/v1/products/{id}/media/upload",
        "POST",
        "catalog",
        P.BEARER,
        CATALOG_WRITERS,
        upload=True,
    ),
    _r("/api/v1/variants/{id}", "PATCH,DELETE", "catalog", P.BEARER, CATALOG_WRITERS),
    _r("/api/v1/media/{id}", "DELETE", "catalog", P.BEARER, CATALOG_WRITERS),
    # order (RFC 0005 §3.1.2.2)
    _r("/api/v1/orders", "POST", "order", P.BEARER, {CUSTOMER}, rate=RL.ORDER_CREATE),
    _r("/api/v1/orders", "GET", "order", P.BEARER, ORDER_READERS),
    _r("/api/v1/orders/merchant", "GET", "order", P.BEARER, {MERCHANT}),
    _r("/api/v1/orders/{id}", "GET", "order", P.BEARER, ORDER_READERS),
    _r("/api/v1/orders/{id}/cancel", "POST", "order", P.BEARER, ORDER_READERS),
    _r("/api/v1/orders/{id}/shipment/status", "POST", "order", P.BEARER, {ADMIN}),
    _r("/api/v1/orders/{id}/workflow", "GET", "order", P.BEARER, {ADMIN}),
    # inventory (RFC 0006 §3.1.2.2); the stock read is public, a product page needs it
    _r("/api/v1/inventory", "GET", "inventory", P.BEARER, STOCK_MANAGERS),
    _r("/api/v1/inventory/{id}", "GET", "inventory", P.OPTIONAL),
    _r("/api/v1/inventory/{id}", "PUT", "inventory", P.BEARER, STOCK_MANAGERS),
    _r("/api/v1/inventory/{id}/adjust", "POST", "inventory", P.BEARER, STOCK_MANAGERS),
    _r("/api/v1/inventory/{id}/movements", "GET", "inventory", P.BEARER, STOCK_MANAGERS),
    # notification (RFC 0007 §3.1.2.1). The stream authenticates by single-use
    # ticket in the service, so it is PUBLIC here (an EventSource cannot send headers).
    _r("/api/v1/notifications", "GET", "notification", P.BEARER),
    _r("/api/v1/notifications/unread-count", "GET", "notification", P.BEARER),
    _r("/api/v1/notifications/read-all", "POST", "notification", P.BEARER),
    _r("/api/v1/notifications/ack", "POST", "notification", P.BEARER, rate=RL.NOTIF_ACK),
    _r("/api/v1/notifications/stream-ticket", "POST", "notification", P.BEARER),
    _r("/api/v1/notifications/stream", "GET", "notification", P.PUBLIC, stream=True),
    _r("/api/v1/notifications/admin", "GET", "notification", P.BEARER, {ADMIN}),
    _r("/api/v1/notifications/{id}/read", "POST", "notification", P.BEARER),
    # analytics (RFC 0008 §3.1.2.1)
    _r("/api/v1/analytics/overview", "GET", "analytics", P.BEARER, {ADMIN}),
    _r("/api/v1/analytics/orders", "GET", "analytics", P.BEARER, ANALYTICS_READERS),
    _r("/api/v1/analytics/revenue", "GET", "analytics", P.BEARER, ANALYTICS_READERS),
    _r("/api/v1/analytics/products/popular", "GET", "analytics", P.BEARER, ANALYTICS_READERS),
    _r("/api/v1/analytics/inventory/stockouts", "GET", "analytics", P.BEARER, ANALYTICS_READERS),
    _r("/api/v1/analytics/failures", "GET", "analytics", P.BEARER, {ADMIN}),
    # assistant (RFC 0009 §3.1.2.1)
    _r("/api/v1/search/semantic", "POST", "assistant", P.OPTIONAL, rate=RL.SEARCH),
    _r("/api/v1/search/similar/{id}", "GET", "assistant", P.OPTIONAL, rate=RL.SEARCH),
    _r("/api/v1/search/index/status", "GET", "assistant", P.BEARER, {ADMIN}),
    _r("/api/v1/search/index/reindex", "POST", "assistant", P.BEARER, {ADMIN}),
    _r("/api/v1/search/index/{id}", "GET", "assistant", P.BEARER, CATALOG_WRITERS),
    _r("/api/v1/assistant/chat", "POST", "assistant", P.OPTIONAL, stream=True, rate=RL.CHAT),
    _r("/api/v1/assistant/chat/sync", "POST", "assistant", P.OPTIONAL, rate=RL.CHAT),
    _r("/api/v1/assistant/conversations", "GET", "assistant", P.BEARER, {CUSTOMER}),
    _r("/api/v1/assistant/conversations/{id}", "GET,DELETE", "assistant", P.BEARER, {CUSTOMER}),
    _r("/api/v1/assistant/messages/{id}/feedback", "POST", "assistant", P.BEARER, {CUSTOMER}),
    _r(
        "/api/v1/assistant/generate",
        "POST",
        "assistant",
        P.BEARER,
        {MERCHANT},
        stream=True,
        rate=RL.GENERATE,
    ),
    _r(
        "/api/v1/assistant/generate/sync",
        "POST",
        "assistant",
        P.BEARER,
        {MERCHANT},
        rate=RL.GENERATE,
    ),
    _r(
        "/api/v1/assistant/generate/bulk",
        "POST",
        "assistant",
        P.BEARER,
        {MERCHANT},
        rate=RL.GENERATE,
    ),
    _r("/api/v1/assistant/generate/jobs/{id}", "GET", "assistant", P.BEARER, {MERCHANT}),
    _r("/api/v1/assistant/generate/jobs/{id}/cancel", "POST", "assistant", P.BEARER, {MERCHANT}),
    _r("/api/v1/assistant/generations", "GET", "assistant", P.BEARER, {MERCHANT}),
    _r("/api/v1/assistant/generations/{id}/applied", "POST", "assistant", P.BEARER, {MERCHANT}),
    _r("/api/v1/assistant/usage", "GET", "assistant", P.BEARER),
    _r("/api/v1/assistant/usage/admin", "GET", "assistant", P.BEARER, {ADMIN}),
    # Internal routes are service-to-service only and never routed (RFC 0000).
    _r("/internal/**", "GET,POST,PUT,PATCH,DELETE", "", P.BLOCKED),
)


@dataclass(frozen=True)
class Match:
    rule: RouteRule | None
    allowed_methods: frozenset[str]


class RouteTable:
    def __init__(self, rules: tuple[RouteRule, ...], upstreams: dict[str, str]) -> None:
        self.rules = rules
        self._validate(upstreams)

    def _validate(self, upstreams: dict[str, str]) -> None:
        """Fail start-up on ambiguous rules or unknown upstreams."""
        seen: dict[tuple[str, str], RouteRule] = {}
        for rule in self.rules:
            if rule.policy != Policy.BLOCKED and rule.upstream not in upstreams:
                raise ValueError(f"{rule.pattern}: unknown upstream {rule.upstream!r}")
            for method in rule.methods:
                key = (rule.pattern, method)
                if key in seen:
                    raise ValueError(f"duplicate route {method} {rule.pattern}")
                seen[key] = rule

    def match(self, method: str, path: str) -> Match:
        segments = tuple(s for s in path.split("/") if s)
        candidates = [r for r in self.rules if r.matches(segments)]
        if not candidates:
            return Match(None, frozenset())
        best = max(r.specificity for r in candidates)
        top = [r for r in candidates if r.specificity == best]
        allowed = frozenset().union(*(r.methods for r in top))
        for rule in top:
            if method in rule.methods:
                return Match(rule, allowed)
        return Match(None, allowed)
