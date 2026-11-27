"""What crosses the Temporal boundary for ``OrderWorkflow``.

Identifiers and step results only (B2): the workflow carries ``order_id``,
never the order. ``payment_method`` is an opaque provider token — never card
data. It is also stored on the order (``Order.payment_method``, written by
``OrderRepo._persist``), so ``tasks/maintenance.py`` ``resume_unstarted`` can
start a workflow that Temporal missed at checkout (ORD-Q5).
"""

from dataclasses import dataclass, field

# The strings Temporal matches between the API side (client.py) and the worker:
# WORKFLOW_NAME is @workflow.defn(name=...) on OrderWorkflow (order_workflow.py),
# GET_STATE_QUERY its @workflow.query get_state, CANCEL_SIGNAL its
# @workflow.signal request_cancellation.
WORKFLOW_NAME = "OrderWorkflow"
GET_STATE_QUERY = "get_state"
CANCEL_SIGNAL = "request_cancellation"


@dataclass(frozen=True)
class OrderInput:
    order_id: str
    correlation_id: str | None
    payment_method: str


@dataclass(frozen=True)
class StatusInput:
    order_id: str
    status: str
    correlation_id: str | None = None
    failure_reason: str | None = None
    payment_status: str | None = None
    stage: str | None = None
    actor: str = "workflow"
    reason: str | None = None


@dataclass(frozen=True)
class ReservationsInput:
    order_id: str
    reservation_ids: list[str] = field(default_factory=list)
    # Defaulted, so histories recorded before the field existed still decode.
    correlation_id: str | None = None


@dataclass(frozen=True)
class CancelRequest:
    actor: str
    reason: str | None = None


@dataclass(frozen=True)
class WorkflowState:
    stage: str
    failure_reason: str | None
    cancel_requested: bool


# Activity names (RFC 0005 §3.1.1.4). Each is the @activity.defn(name=...) of the
# method with the same name in activities.py: that method is the code that runs.
# Walkthrough: docs/order-flow-walkthrough.md §8.
RESERVE_INVENTORY = "reserve_inventory"
SET_ORDER_STATUS = "set_order_status"
CHARGE_PAYMENT = "charge_payment"
COMMIT_INVENTORY = "commit_inventory"
CREATE_SHIPMENT = "create_shipment"
NOTIFY = "notify"
RELEASE_INVENTORY = "release_inventory"
REFUND_PAYMENT = "refund_payment"
REVERSE_COMMIT_INVENTORY = "reverse_commit_inventory"
