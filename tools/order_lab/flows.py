# ruff: noqa: E501 - a data table; one entry per line reads better than wrapped strings.
"""Every flow the review can ask about: what to say, where to look, how to break it.

Served by ``/lab/flows`` to the Review and Failure lab panels. A failure case is
either ``action`` (a button: the page makes the HTTP calls) or ``commands``
(copy and run in a terminal; the lab has no Docker access on purpose).
``look`` names debug screens the page turns into deep links:
``temporal:<workflow type or id prefix>``, ``topic:<event type>``,
``group:<consumer group>``, ``table:<db>.<table>``, ``queue:<rabbit queue>``,
``logs:<container>``.
"""

COMPOSE = "docker compose --profile core --profile workflow --profile events --profile ai"

FLOWS = [
    {
        "id": "identity",
        "title": "Gateway, tokens, login, registration",
        "doc": "docs/walkthroughs/01-gateway-and-identity.md",
        "say": [
            "The gateway rejects early but never decides: every service verifies the JWT again and checks ownership itself (GW-1, A5).",
            "Access tokens are short-lived RS256 JWTs verified with cached public keys, so other services keep working if identity is down.",
            "Refresh tokens are opaque and rotated; using an old one again revokes every session of that user.",
            "Rate limits are in Redis and fail open: a limiter outage must not become a platform outage (GW-D12).",
        ],
        "qa": [
            [
                "Why verify the token in the gateway too?",
                "Early rejection and per-user limits; the service stays the authority (GW-1).",
            ],
            [
                "What if identity is down?",
                "Services verify with cached JWKS; only login and refresh fail (IDN-6).",
            ],
            [
                "Is there a login lockout?",
                "Not per account yet: the gateway allows 5 logins per minute per IP (600 locally, docker-compose); per-email (GW-8) is not built.",
            ],
            [
                "Who approves merchants?",
                "Not built yet (IDN-T5); so identity.merchant.status_changed has no writer (IDN-D26).",
            ],
        ],
        "look": [
            "table:identity.users",
            "table:identity.refresh_sessions",
            "table:identity.outbox",
            "topic:identity.user.registered",
            "group:notification",
        ],
        "failures": [
            {
                "title": "Hit the order-create rate limit (GW-7)",
                "action": "rate_limit",
                "expect": "31 POST /orders in one burst with an empty cart: the order service refuses each one (422), until the gateway answers one of them 429 with RateLimit-* headers. Nothing is stored. Placing orders is blocked for the rest of that minute. (Locally the per-IP login limit is raised to 600/min in docker-compose, so a login flood would not trip.)",
            },
            {
                "title": "Call an API with a forged token",
                "action": "bad_token",
                "expect": "401 invalid-token with WWW-Authenticate; nothing reaches the service.",
            },
            {
                "title": "Register the same e-mail twice",
                "action": "register_twice",
                "expect": "201 then 409 email-taken; one user, one identity.user.registered event.",
            },
            {
                "title": "Redis down: rate limits fail open",
                "commands": [f"{COMPOSE} stop redis", f"{COMPOSE} start redis"],
                "expect": "Requests still succeed; gateway logs show failed_open. Notification streams return 503 meanwhile.",
                "look": ["logs:gateway"],
            },
            {
                "title": "Identity down: tokens still accepted",
                "commands": [f"{COMPOSE} stop identity", f"{COMPOSE} start identity"],
                "expect": "Orders and catalog calls with an existing token still work; login returns 503.",
                "look": ["logs:gateway"],
            },
        ],
    },
    {
        "id": "publishing",
        "title": "Product publishing (Temporal + Celery)",
        "doc": "docs/walkthroughs/02-product-publishing.md",
        "say": [
            "Publishing is a Temporal workflow: validate, process media on Celery, build the search document, create stock, then mark published with the outbox row in one commit (CAT-D5, CAT-D7).",
            "The product is committed as 'publishing' before the workflow starts; a failed start goes straight back to draft and returns 503 (CAT-D10).",
            "The only compensation is 'back to draft', because nothing is visible before the last step.",
            "No edits are allowed while publishing, so what step 1 validated is still true at step 5 (CAT-D14).",
        ],
        "qa": [
            [
                "Why a workflow, not events or a Celery chain?",
                "Per-step retries, a heartbeat on long media work, a queryable current step, one compensation path (CAT-D5).",
            ],
            [
                "Why the version in the workflow id?",
                "Each publish attempt gets a new deterministic id; a duplicate start is refused (CAT-D9).",
            ],
            [
                "Why both sync_downstream and a consumer?",
                "HTTP makes stock exist before the product is live; the consumer lets a replay rebuild it.",
            ],
        ],
        "look": [
            "temporal:ProductPublishingWorkflow",
            "table:catalog.products",
            "table:catalog.product_publish_failures",
            "topic:catalog.product.published",
            "queue:catalog.media",
            "group:assistant-indexer",
        ],
        "failures": [
            {
                "title": "Publish an incomplete product (no media)",
                "action": "publish_incomplete",
                "expect": "202, then publish-status failed at validate_product; record_publish_failure ran; product back to draft.",
            },
            {
                "title": "Publish twice at once",
                "action": "publish_twice",
                "expect": "One 202; the other 409 publish-already-running or a version conflict.",
            },
            {
                "title": "catalog-worker down",
                "commands": [f"{COMPOSE} stop catalog-worker", f"{COMPOSE} start catalog-worker"],
                "expect": "Publish returns 202 but stays 'publishing' with no step; Temporal UI shows the workflow waiting. Start the worker: it completes.",
                "look": ["temporal:ProductPublishingWorkflow"],
            },
            {
                "title": "Temporal down at publish",
                "commands": [f"{COMPOSE} stop temporal", f"{COMPOSE} start temporal"],
                "expect": "503 publish-start-failed; the product is back in draft with a 'start' failure row.",
                "look": ["table:catalog.product_publish_failures"],
            },
        ],
    },
    {
        "id": "checkout",
        "title": "Checkout, the order saga, cancellation",
        "doc": "docs/order-flow-walkthrough.md",
        "say": [
            "The client makes the Idempotency-Key once per checkout intent; only it knows two requests are the same purchase. The server requires it, scopes it per user and binds it to the body hash.",
            "The key claim commits first, so the database picks one winner and a duplicate gets 409 at once.",
            "The order commits before the workflow starts: the workflow reads it by id. An order without a workflow is the one failure we allow, and a Beat job repairs it.",
            "Each step is an idempotent activity; a failure runs the undo of every finished step, newest first.",
        ],
        "qa": [
            [
                "Where does start_workflow go?",
                "The Temporal server records 'started'; order-worker runs OrderWorkflow.run; activities are called by name.",
            ],
            [
                "What if payment times out?",
                "It may have captured: refund keyed to the charge, release stock, fail PAYMENT_TIMEOUT.",
            ],
            [
                "Until when can an order be cancelled?",
                "Until the inventory commit; then it is a refund request.",
            ],
        ],
        "look": [
            "temporal:OrderWorkflow",
            "table:order.idempotency_keys",
            "table:order.orders",
            "table:order.outbox",
            "topic:order.created",
            "group:notification",
        ],
        "failures": [
            {
                "title": "Every saga branch",
                "action": "goto_checkout",
                "expect": "Use the Saga scenario list and the idempotency buttons in the Checkout card.",
            },
            {
                "title": "order-worker down",
                "commands": [f"{COMPOSE} stop order-worker", f"{COMPOSE} start order-worker"],
                "expect": "Orders still get 202; workflows wait on order-lifecycle; they continue when the worker is back.",
                "look": ["temporal:OrderWorkflow"],
            },
            {
                "title": "Temporal down at checkout",
                "commands": [f"{COMPOSE} stop temporal", f"{COMPOSE} start temporal"],
                "expect": "202 with no run id; within a minute of Temporal returning, resume_unstarted_orders starts them.",
                "look": ["logs:order-celery"],
            },
        ],
    },
    {
        "id": "inventory",
        "title": "Stock, reservations, expiry, reconciliation",
        "doc": "docs/walkthroughs/03-inventory.md",
        "say": [
            "Oversell is refused by the database itself: CHECK on_hand >= reserved, with available as a generated column.",
            "Locks are always taken in one order (stock rows by variant id, then reservations), so deadlocks cannot happen (INV-D7).",
            "Reserve, commit, release and reverse are idempotent, so Temporal can retry any of them.",
            "The reserved counter is checked against the ledger every night; drift is reported, never auto-fixed (INV-D32).",
        ],
        "qa": [
            [
                "Why a reserved counter and rows?",
                "The counter lets a CHECK enforce no-oversell and keeps available indexable; reconciliation catches drift.",
            ],
            [
                "Why does commit ignore expires_at?",
                "An unswept held row still holds its stock; refusing would refund a paid order (INV-6).",
            ],
            [
                "Two sweepers at once?",
                "Each expiry re-checks under the row lock; the loser sees it already expired.",
            ],
        ],
        "look": [
            "table:inventory.stock_items",
            "table:inventory.reservations",
            "table:inventory.stock_movements",
            "topic:inventory.reserved",
            "queue:inventory.maintenance",
        ],
        "failures": [
            {
                "title": "Set stock with a stale If-Match",
                "action": "stock_stale",
                "expect": "First PUT 200 (version +1), second with the old version 409.",
            },
            {
                "title": "Set stock below what is reserved",
                "action": "stock_below_reserved",
                "expect": "409 stock-below-reserved (or 200 if nothing is reserved right now).",
            },
            {
                "title": "Adjust twice with one Idempotency-Key",
                "action": "adjust_twice",
                "expect": "Both 200; the movements list gains one row, not two.",
            },
            {
                "title": "Order more than available",
                "action": "goto_overstock",
                "expect": "reserve_inventory fails insufficient-stock; nothing to compensate.",
            },
            {
                "title": "Expire a held reservation",
                "commands": [
                    "# 1. Place an order with scenario 'Payment times out' (holds stock ~50 s), then within 30 s:",
                    f"{COMPOSE} exec -T postgres psql -U postgres -d inventory_db -c \"UPDATE reservations SET expires_at = now() - interval '1 minute' WHERE status = 'held';\"",  # noqa: S608 - a shell command the user copies, not a query we run
                ],
                "expect": "Within 60 s the sweeper sets it 'expired' and emits inventory.released (expired). The saga's later release is a success: already expired.",
                "look": ["table:inventory.reservations", "logs:inventory-celery"],
            },
        ],
    },
    {
        "id": "after_order",
        "title": "After the order: shipment, notifications, analytics, DLQ",
        "doc": "docs/walkthroughs/04-after-the-order.md",
        "say": [
            "Every consumer is the same class: dedupe row and effect in one transaction, offset committed after it. At-least-once delivery, effectively once.",
            "A dependency outage makes the consumer wait on the same message; only a bad message goes to the DLQ, and replay is manual.",
            "Notification pushes and e-mails are sent after the commit; if they fail, the rows are durable and a sweep or catch-up recovers them.",
            "Analytics dedupes in Mongo and uses $inc/$max, so the order events arrive in does not matter.",
        ],
        "qa": [
            [
                "Can a customer get two e-mails?",
                "Rarely: rows are unique and attempts locked, but a crash between send and record means a resend. At-least-once.",
            ],
            [
                "Why not dead-letter when Mongo is down?",
                "That turns an outage into data loss (PLT-D40).",
            ],
            [
                "Do we need a consumer per topic?",
                "No: one consumer process per service with a handler dict (RFC 0000).",
            ],
        ],
        "look": [
            "group:notification",
            "group:analytics",
            "table:notification.notifications",
            "table:notification.delivery_attempts",
            "queue:notification.notifications",
            "logs:notification-celery",
        ],
        "failures": [
            {
                "title": "Carrier updates on a confirmed order",
                "action": "goto_carrier",
                "expect": "shipped → in_transit → delivered; each a shipment.status_changed event and a customer notification.",
            },
            {
                "title": "Notification consumer down",
                "commands": [
                    f"{COMPOSE} stop notification-consumer",
                    f"{COMPOSE} start notification-consumer",
                ],
                "expect": "Orders complete; Kafka UI shows lag on group notification; after start it catches up, no duplicates.",
                "look": ["group:notification"],
            },
            {
                "title": "Every e-mail fails",
                "commands": [
                    f"NOTIFICATION_FAKE_EMAIL_FAILURE_RATE=1.0 {COMPOSE} up -d notification-celery",
                    f"{COMPOSE} up -d notification-celery",
                ],
                "expect": "delivery_attempts rows 'failed', retried with backoff up to 5, then exhausted. In-app notifications still appear.",
                "look": ["table:notification.delivery_attempts", "logs:notification-celery"],
            },
            {
                "title": "Outbox relay down",
                "commands": [f"{COMPOSE} stop outbox-relay", f"{COMPOSE} start outbox-relay"],
                "expect": "Orders still complete; outbox rows stay 'waiting' in the trace; after start the backlog publishes in order.",
                "look": ["table:order.outbox"],
            },
            {
                "title": "Mongo down: analytics waits",
                "commands": [f"{COMPOSE} stop mongo", f"{COMPOSE} start mongo"],
                "expect": "analytics lag grows, nothing is dead-lettered; it catches up after start.",
                "look": ["group:analytics"],
            },
        ],
    },
    {
        "id": "assistant",
        "title": "Assistant and the event pipeline",
        "doc": "docs/walkthroughs/05-assistant-and-events.md",
        "say": [
            "The indexer builds search chunks from catalog events, with an embedding cache, so an unchanged reindex costs nothing (AST-D7).",
            "Price and stock are never embedded; they are read live when answering (AST-D11).",
            "Chat plans with a graph and streams outside it; stock is a deterministic hydration step, not an LLM tool call (AST-D14, AST-D38).",
            "The relay has one leader per database, marks only acknowledged rows, and keys by aggregate id: at-least-once, ordered per entity per topic.",
        ],
        "qa": [
            [
                "Why no tool calling for stock?",
                "Non-deterministic and a wider injection surface (AST-D14).",
            ],
            ["Can a budget charge exist without its event?", "No: same transaction (AST-D34)."],
            [
                "Known gaps?",
                "Bulk job enqueue is fire-once; an unregistered schema stalls a whole DB's relay; the catalogue key column is not enforced (doc 05 §C).",
            ],
        ],
        "look": [
            "table:assistant.product_chunks",
            "table:assistant.index_state",
            "topic:assistant.interaction",
            "group:assistant-indexer",
            "queue:assistant.bulk",
        ],
        "failures": [
            {
                "title": "Prompt injection in chat",
                "action": "chat_injection",
                "expect": "422 from the injection check before any model call.",
            },
            {
                "title": "Kafka down",
                "commands": [f"{COMPOSE} stop kafka", f"{COMPOSE} start kafka"],
                "expect": "Checkout still works; outbox rows wait; the relay backs off and drains after start.",
                "look": ["table:order.outbox", "logs:outbox-relay"],
            },
        ],
    },
]
