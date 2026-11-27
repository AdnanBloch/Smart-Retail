# ruff: noqa: E501 - a data table; one entry per line reads better than wrapped strings.
"""Every step of one order, mapped to the code that runs it and the doc that explains it.

The server resolves each ``find`` string to a line at request time, so moving
code never breaks a link; a ``find`` that no longer matches shows the file
without a line. ``doc`` is a heading of ``DOC`` without its ``## ``.

Order of ``STEPS`` is the order things happen in one checkout.
"""

DOC = "docs/order-flow-walkthrough.md"

ORDER = "services/order/app/v1/orders"
ACTS = f"{ORDER}/workflows/activities.py"
WF = f"{ORDER}/workflows/order_workflow.py"
INV_REPO = "services/inventory/app/v1/reservations/repo.py"

STEPS = [
    {
        "id": "client_key",
        "where": "browser",
        "title": "Client creates the Idempotency-Key",
        "what": "One UUID per checkout intent, kept until the outcome is known and reused on every retry.",
        "code": [
            {
                "file": "tools/order_lab/site/app.js",
                "find": "crypto.randomUUID",
                "label": "order lab: key per intent",
            },
            {
                "file": "common/smartretail_common/idempotency.py",
                "find": "def canonical_key(",
                "label": "server: key required, canonicalised",
            },
        ],
        "doc": "1. Where the Idempotency-Key comes from",
    },
    {
        "id": "gateway",
        "where": "gateway",
        "title": "Gateway: JWT, role, rate limit, forward",
        "what": "Checks the token and the customer role, applies the order-create limit (GW-7), then forwards the header untouched.",
        "code": [
            {
                "file": "services/gateway/app/proxy/routing.py",
                "find": '"/api/v1/orders", "POST"',
                "label": "route table entry",
            },
            {
                "file": "services/gateway/app/proxy/forward.py",
                "find": "async def ",
                "label": "forwarding",
            },
        ],
        "doc": "2. The gateway",
    },
    {
        "id": "route",
        "where": "order API",
        "title": "Route: canonical key and body hash",
        "what": "place_order reads the header (400 if missing) and hashes the canonical JSON body.",
        "code": [
            {
                "file": f"{ORDER}/routes.py",
                "find": "async def place_order(",
                "label": "place_order",
            },
            {
                "file": "common/smartretail_common/idempotency.py",
                "find": "def request_hash(",
                "label": "request_hash",
            },
        ],
        "doc": "3. The route: canonical key and body hash",
    },
    {
        "id": "claim",
        "where": "order_db · transaction 1",
        "title": "Claim the key (INSERT … ON CONFLICT DO NOTHING) and commit",
        "what": "The database decides who owns the key. Committed at once, so no lock or connection is held during the catalog call.",
        "code": [
            {
                "file": f"{ORDER}/repo.py",
                "find": "stored = await idempotency.claim(",
                "label": "OrderRepo.place → claim",
            },
            {
                "file": f"{ORDER}/idempotency_repo.py",
                "find": "async def claim(",
                "label": "IdempotencyRepo.claim",
            },
        ],
        "doc": "4. Claiming the key, and why it commits at once",
    },
    {
        "id": "snapshot",
        "where": "catalog (HTTP)",
        "title": "Price snapshot from catalog",
        "what": "Name, SKU, options and price copied into the lines. Business rejection → stored and replayed; catalog down → claim released, 503.",
        "code": [
            {
                "file": f"{ORDER}/repo.py",
                "find": "lines = await snapshot.take(",
                "label": "call site",
            },
            {"file": f"{ORDER}/snapshot.py", "find": "async def take(", "label": "snapshot.take"},
        ],
        "doc": "5. The price snapshot from catalog",
    },
    {
        "id": "persist",
        "where": "order_db · transaction 2",
        "title": "Order + items + history + outbox(order.created) + key completed — one commit",
        "what": "All or nothing. The stored 202 reply is what a retry with the same key gets back.",
        "code": [
            {
                "file": f"{ORDER}/repo.py",
                "find": "order = await self._persist(",
                "label": "OrderRepo.place → persist",
            },
            {"file": f"{ORDER}/repo.py", "find": "async def _persist(", "label": "_persist"},
            {
                "file": f"{ORDER}/events.py",
                "find": "def created(",
                "label": "outbox row order.created",
            },
        ],
        "doc": "6. One transaction: order, history, outbox row, completed key",
    },
    {
        "id": "start",
        "where": "Temporal server",
        "title": "Start OrderWorkflow (id order-{order_id})",
        "what": "Only after the commit. Records 'WorkflowExecutionStarted' on the Temporal server and returns; no order code runs here.",
        "code": [
            {
                "file": f"{ORDER}/repo.py",
                "find": "run_id = await workflows.start(",
                "label": "OrderRepo.place → start",
            },
            {
                "file": f"{ORDER}/workflows/client.py",
                "find": "client.start_workflow(",
                "label": "start_workflow (SDK call)",
            },
            {
                "file": f"{ORDER}/tasks/maintenance.py",
                "find": "async def resume_unstarted(",
                "label": "safety net: resume job",
            },
        ],
        "doc": "7. Starting the workflow, and why only after the commit",
    },
    {
        "id": "worker",
        "where": "order-worker",
        "title": "order-worker picks up the task and runs OrderWorkflow.run",
        "what": "The worker polls task queue order-lifecycle. This is where the real saga code lives.",
        "code": [
            {
                "file": f"{ORDER}/workflows/worker.py",
                "find": "worker = Worker(",
                "label": "Worker registration",
            },
            {"file": WF, "find": "async def run(self, inp", "label": "OrderWorkflow.run"},
        ],
        "doc": "8. What start_workflow really does, and where the real code is",
    },
    {
        "id": "relay",
        "where": "outbox-relay",
        "title": "Outbox relay publishes the rows to Kafka",
        "what": "SELECT … FOR UPDATE SKIP LOCKED, produce, set published_at only for rows Kafka acknowledged.",
        "code": [
            {
                "file": "common/smartretail_common/events/relay.py",
                "find": "async def run_once(",
                "label": "OutboxRelay.run_once",
            },
            {
                "file": "common/smartretail_common/outbox.py",
                "find": "def write_outbox(",
                "label": "write_outbox",
            },
        ],
        "doc": "13. From outbox row to Kafka",
    },
    {
        "id": "consumers",
        "where": "Kafka consumers",
        "title": "Consumers: inventory, notification, analytics, assistant",
        "what": "Each group dedupes by event_id, handles in one DB transaction, then commits its offset.",
        "code": [
            {
                "file": "common/smartretail_common/events/consumer.py",
                "find": "async def process(",
                "label": "EventConsumer.process",
            },
            {
                "file": "services/inventory/app/core/consumer.py",
                "find": '"order.cancelled"',
                "label": "inventory ← order.cancelled",
            },
            {
                "file": "services/notification/app/core/consumer.py",
                "find": "GROUP = ",
                "label": "notification group",
            },
        ],
        "doc": "14. Who consumes the events",
    },
    {
        # Not part of the straight path: shown when the history has a cancel signal.
        "id": "cancel",
        "where": "order API → Temporal signal",
        "title": "Cancellation request",
        "what": "The API checks the stage with a query, then sends a signal. The workflow acts on it only before committing.",
        "code": [
            {
                "file": f"{ORDER}/repo.py",
                "find": "Decides synchronously where it can",
                "label": "OrderRepo.request_cancellation",
            },
            {
                "file": WF,
                "find": "def request_cancellation(self, request",
                "label": "signal handler",
            },
            {
                "file": WF,
                "find": "async def _cancellation(",
                "label": "_cancellation (refund, release)",
            },
        ],
        "doc": "12. Cancellation",
    },
]


def _activity(
    name: str,
    what: str,
    call: str,
    downstream: list[dict[str, str]],
    doc: str,
    *,
    compensation: bool = False,
) -> dict:
    return {
        "what": what,
        "compensation": compensation,
        "code": [
            {"file": WF, "find": call, "label": "called from OrderWorkflow"},
            {"file": ACTS, "find": f"async def {name}(", "label": f"activity {name}"},
            *downstream,
        ],
        "doc": doc,
    }


FORWARD = "10. The activities, one by one"
UNDO = "11. When a step fails: compensation"

ACTIVITIES = {
    "reserve_inventory": _activity(
        "reserve_inventory",
        "Inventory holds stock for 15 minutes. Idempotent on (order_id, variant_id).",
        "t.RESERVE_INVENTORY",
        [
            {
                "file": f"{ORDER}/clients/inventory.py",
                "find": "async def reserve(",
                "label": "HTTP client → inventory",
            },
            {
                "file": INV_REPO,
                "find": "async def reserve(",
                "label": "inventory ReservationRepo.reserve",
            },
        ],
        FORWARD,
    ),
    "set_order_status": _activity(
        "set_order_status",
        "The single writer: version check, transition table, history row and outbox row, one commit.",
        "t.SET_ORDER_STATUS",
        [
            {
                "file": f"{ORDER}/repo.py",
                "find": "async def advance(",
                "label": "OrderRepo.advance",
            },
            {
                "file": f"{ORDER}/state_machine.py",
                "find": "ORDER_TRANSITIONS",
                "label": "transition table",
            },
        ],
        FORWARD,
    ),
    "charge_payment": _activity(
        "charge_payment",
        "Charge keyed order-{id}:charge, deduped in payment_attempts, so a retry never charges twice.",
        "t.CHARGE_PAYMENT",
        [
            {
                "file": f"{ORDER}/providers/payment.py",
                "find": 'self.calls.append(("charge"',
                "label": "FakePaymentProvider.charge",
            },
            {
                "file": f"{ORDER}/providers/payment_store.py",
                "find": "class PostgresPaymentStore",
                "label": "PostgresPaymentStore (dedupe)",
            },
        ],
        FORWARD,
    ),
    "commit_inventory": _activity(
        "commit_inventory",
        "Reserved → committed: stock leaves on_hand. Past this point the order can no longer be cancelled.",
        "t.COMMIT_INVENTORY",
        [
            {
                "file": INV_REPO,
                "find": "async def commit(",
                "label": "inventory ReservationRepo.commit",
            }
        ],
        FORWARD,
    ),
    "create_shipment": _activity(
        "create_shipment",
        "Carrier shipment keyed order-{id}:shipment. Postcode 00000 is rejected, 99999 times out.",
        "t.CREATE_SHIPMENT",
        [
            {
                "file": f"{ORDER}/providers/shipping.py",
                "find": "if idempotency_key in self.shipments",
                "label": "FakeShippingProvider.create_shipment",
            }
        ],
        FORWARD,
    ),
    "notify": _activity(
        "notify",
        "Stamps notified_at. The e-mail itself comes from the notification consumer reading order.confirmed.",
        "t.NOTIFY",
        [
            {
                "file": f"{ORDER}/repo.py",
                "find": "async def mark_notified(",
                "label": "OrderRepo.mark_notified",
            }
        ],
        FORWARD,
    ),
    "release_inventory": _activity(
        "release_inventory",
        "Compensation for reserve: the hold is dropped, stock is available again.",
        "t.RELEASE_INVENTORY, t.ReservationsInput",
        [
            {
                "file": INV_REPO,
                "find": "async def release(",
                "label": "inventory ReservationRepo.release",
            }
        ],
        UNDO,
        compensation=True,
    ),
    "refund_payment": _activity(
        "refund_payment",
        "Compensation for charge, keyed to the charge: 'nothing captured' is a success.",
        "t.REFUND_PAYMENT",
        [
            {
                "file": f"{ORDER}/providers/payment.py",
                "find": 'self.calls.append(("refund"',
                "label": "FakePaymentProvider.refund",
            }
        ],
        UNDO,
        compensation=True,
    ),
    "reverse_commit_inventory": _activity(
        "reverse_commit_inventory",
        "Compensation for commit: stock goes back on_hand (a ledger entry, repeat is a no-op).",
        "t.REVERSE_COMMIT_INVENTORY",
        [
            {
                "file": INV_REPO,
                "find": "async def reverse(",
                "label": "inventory ReservationRepo.reverse",
            }
        ],
        UNDO,
        compensation=True,
    ),
}
