# Gateway and identity: every request, tokens, login, registration

Every request passes the gateway first, so this page is the start of every
other flow. Index: [README.md](README.md). Design:
[RFC 0002](../rfcs/0002-gateway-service.md), [RFC 0003](../rfcs/0003-identity-service.md).

## 1. One request through the gateway

`GET` or `POST` anything under `/api/v1/` on port 8000:

| # | Step | Code |
| --- | --- | --- |
| 1 | A new `X-Request-ID` (UUID4) is made and returned on the response. The gateway never adopts one from the client. | [`RequestContextMiddleware`](../../common/smartretail_common/context.py#L57 "find: class RequestContextMiddleware"), [`adopt_inbound_request_id=False`](../../services/gateway/main.py#L107 "find: install_platform(application, adopt_inbound_request_id=False)") |
| 2 | The route table picks the most specific rule, then the method. No rule → 404, wrong method → 405, `/internal/**` → 404. | [`ROUTES`](../../services/gateway/app/proxy/routing.py#L138 "find: \"/api/v1/orders\", \"POST\"") |
| 3 | Per-IP limit before auth (and `login_ip`, 5/min, for login) | [`before_auth`](../../services/gateway/app/core/ratelimit.py#L192 "find: def before_auth") |
| 4 | Token policy: PUBLIC skips, OPTIONAL allows none, BEARER verifies the JWT, refuses service tokens, checks the role coarsely | [`enforce_policy`](../../services/gateway/app/proxy/auth.py#L18 "find: def enforce_policy") |
| 5 | Per-user limit after auth (e.g. 30 order creates/min) | [`after_auth`](../../services/gateway/app/core/ratelimit.py#L202 "find: def after_auth") |
| 6 | Forward: strip `x-user-*` / `x-internal-*` and hop-by-hop headers, set `X-Forwarded-*` and `x-request-id`, stream the body with a size limit, map connect/timeout errors to 503/504 | [`forward`](../../services/gateway/app/proxy/forward.py#L47 "find: STRIPPED_REQUEST") |

**Say this in the review:** "The gateway rejects early; it never decides.
Every service verifies the JWT again and checks ownership itself (GW-1, A5).
Identity is never passed as a header (GW-5), so a forged `X-User-Id` is
stripped, not trusted."

**Why a rate limiter that fails open?** If Redis is down or slower than its
budget, the request is allowed and logged `failed_open` (GW-7, GW-D12): "a
limiter outage must not become a platform outage". The pool is pre-warmed and
bounded because an unbounded pool under a burst makes every check time out
and fail open at once.

**Failure handling.** Upstream down → `503 upstream-unavailable` with
`Retry-After`. Upstream 5xx without a problem body → mapped to `UpstreamError`;
problem bodies pass through unchanged (GW-11). No JWKS and no public key at
start → the gateway refuses to start.

**Where Ctrl-click stops:** `request.app.state.routes`, `.limiter`, `.verifier`
are set in [gateway `main.py`](../../services/gateway/main.py#L40 "find: def create_app").

## 2. Registration

`POST /api/v1/auth/register` (PUBLIC):

1. [`register`](../../services/identity/app/v1/auth/routes.py#L46 "find: async def register(") — `RegisterIn` refuses `role=admin`.
2. `Depends(registration_repo)` is a factory in
   [`auth/dependencies.py`](../../services/identity/app/v1/auth/dependencies.py#L28 "find: def registration_repo").
3. [`RegistrationRepo.register`](../../services/identity/app/v1/auth/registration_repo.py#L37 "find: async def register("):
   password policy, Argon2id hash in a thread, insert the user, a
   `MerchantProfile` in `pending` for a merchant, an outbox row
   `identity.user.registered`, **one commit**. Duplicate email → `409 email-taken`.
4. The relay publishes it. Consumers: `notification` (welcome message) and
   `analytics` (customer and merchant counters).

**Why the event row is in the same commit:** no user without its event, and no
event for a user that was rolled back (A10).

## 3. Login, refresh, and how every service checks a token

**Login** `POST /api/v1/auth/login` (PUBLIC, `login_ip` limit):
[`AuthenticationRepo.login`](../../services/identity/app/v1/auth/authentication_repo.py#L44 "find: async def login(").
Unknown email runs a dummy hash so both failures are the same 401 and take
the same time (IDN-17, IDN-D12). An inactive user or a suspended merchant gets
403. A refresh session row is created, then an RS256 access token is signed
with a `kid` ([`KeyRing.sign`](../../services/identity/app/core/security.py#L119 "find: def sign(")).

**Refresh** [`SessionRepo.refresh`](../../services/identity/app/v1/auth/session_repo.py#L48 "find: async def refresh(")
locks the user row, then the session row (`FOR UPDATE`). A revoked token used
again is **reuse**: every live session of that user is revoked. The refresh
token is opaque, not a JWT: only identity reads it, and it looks it up anyway
(IDN-3).

**Every other service verifies locally**
([`JwtVerifier`](../../common/smartretail_common/auth.py#L81 "find: class JwtVerifier")):
keys from identity's JWKS at start-up, `alg` pinned to RS256, an unknown `kid`
triggers at most one refetch per 30 s (so forged `kid`s cannot turn services
into a JWKS amplifier, IDN-6), and on fetch failure the last good keys or the
mounted PEM are used. So **identity being down does not stop other services**
from accepting valid tokens; only login and refresh fail.

**Say this in the review:** "Access tokens are short-lived RS256 JWTs that
every service verifies with cached public keys, so verification has no
runtime dependency on identity. Refresh tokens are opaque, rotated, and reuse
revokes the whole family."

## 4. Service-to-service: the worker's token

Temporal activities outlive a user's 15-minute token, so `order-worker` calls
inventory with its own token.

1. [`ServiceTokenClient`](../../common/smartretail_common/service_token.py#L45 "find: class ServiceTokenClient")
   form-POSTs `client_credentials` to `identity:8001/api/v1/auth/token`
   (never through the gateway, which blocks it), caches the token, refreshes
   at 80% of its lifetime.
2. Identity: [`ClientCredentialsRepo.issue`](../../services/identity/app/v1/auth/client_credentials_repo.py#L46 "find: async def issue(")
   checks the client from env, compares the secret hash in constant time,
   checks the scopes, signs `typ=service`, `sub=service:temporal-worker`.
3. Inventory accepts it only on `/internal/**` with
   [`require_scope("inventory:internal")`](../../common/smartretail_common/auth.py#L277 "find: def require_scope("). A user
   token there gets 403, even an admin's; a service token on a user route gets 401.

## 5. Not built yet (say so if asked)

- **Merchant approval / suspension endpoint** (IDN-T5). So nothing writes
  `identity.merchant.status_changed` yet; its catalogue entry has no schema
  (IDN-D26: "a partial fact stream on a compacted topic" is worse than none).
  Today an admin `PATCH /users/{id}` that moves a user off `merchant` sets the
  profile to `suspended`, with no event.
- **No login lockout per account.** The only brake is the gateway's 5 logins
  per minute per IP (raised to 600 locally in `docker-compose.yml`, so a login
  flood does not trip it here); the per-email limit (GW-8) is not built.
- **`X-Request-ID` is a random UUID**, not yet the trace id from tracing (GW-10).

## 6. Try it

In the lab: **Failure lab → Hit the order-create rate limit** (31 requests,
the 31st is 429); **Failure lab → Bad token** (401 with `WWW-Authenticate`);
**Register a merchant**, then trace the request to see the
`identity.user.registered` row and the notification and analytics groups
processing it. Tables: `identity_db.users`, `merchant_profiles`,
`refresh_sessions`, `outbox`.

## 7. Likely questions

| Question | Answer |
| --- | --- |
| Why verify the JWT in the gateway if every service verifies again? | Early rejection and rate limits per user; authority stays with the service (GW-1). |
| What if Redis dies? | Limits fail open (GW-D12); login brute force is then slowed only by Argon2 cost, which RFC 0003 accepts. |
| What if identity dies? | Other services keep verifying with cached keys; login and refresh return 503. |
| Can two refreshes with one token both win? | No: row locks serialise them, the second is treated as reuse. |
| Why is the refresh token not a JWT? | Only identity reads it and must look it up to rotate or revoke it (IDN-3). |
