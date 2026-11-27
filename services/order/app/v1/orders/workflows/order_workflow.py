"""``OrderWorkflow`` — the order saga (RFC 0005 §3.1.1.4).

Sequence and compensation only (B1); every rule is in the service layer the
activities reach. Reserve before charging (B4): the cheap failure comes
first. Any step failing runs the compensations of the steps already done, in
reverse — which is why this is a workflow and not a chain of event handlers:
"where is order X?" is a query, not an inference from six consumers' logs.

    reserve → awaiting_payment → charge → commit → ship → confirmed → notify
    undo:  release ← refund ← reverse_commit

Cancellation is honoured only before ``committing``; afterwards the signal is
recorded in history and ignored. Determinism (PLT-15): no I/O, time from the
workflow, sandbox on. Timeouts and retries are ORD-10.

HOW TO READ THIS FILE
---------------------
This file does no work itself. It decides WHAT runs next and WHAT to undo.
Two words to know:

* ``self._stage`` is where the saga is now (``WorkflowStage``, enums.py). It
  lives only in this workflow's memory. It decides whether cancel is still
  allowed and which compensations ``_fail`` runs, and the ``get_state`` query
  returns it. It is NOT the order's status in the database.
* ``self._act(NAME, arg, OPTIONS)`` runs one step. It asks Temporal to run the
  activity registered under NAME, on order-worker, with OPTIONS' timeouts and
  retries. Ctrl-click cannot follow it, because NAME is a string.
  ``self._status(...)`` is ``_act(SET_ORDER_STATUS, ...)``: the only way the
  order row in order_db changes from here.

WHERE EACH STEP REALLY RUNS
---------------------------
Name constants are in types.py. Each one matches an ``@activity.defn(name=...)``
method in activities.py (class ``OrderActivities``). worker.py builds that class
with the real inventory client and the FAKE payment and shipping providers.

RESERVE_INVENTORY → activities.reserve_inventory
    → clients/inventory.py reserve (HTTP POST /internal/v1/inventory/reservations)
    → inventory reservations/routes.py reserve
    → inventory reservations/repo.py ReservationRepo.reserve
      (locks the stock rows, reserved += qty, all lines or none)
SET_ORDER_STATUS → activities.set_order_status
    → repo.py OrderRepo.advance (the single writer of order status: checks the
      transition, writes the history row and any outbox event in one commit)
CHARGE_PAYMENT → activities.charge_payment
    → providers/payment.py FakePaymentProvider.charge
      (deduped in payment_attempts by key order-{id}:charge)
    → OrderRepo.advance (payment succeeded, payment.succeeded event)
COMMIT_INVENTORY → activities.commit_inventory
    → clients/inventory.py commit (POST .../reservations/{id}/commit)
    → inventory reservations/repo.py commit (reserved stock becomes sold)
CREATE_SHIPMENT → activities.create_shipment
    → providers/shipping.py FakeShippingProvider.create_shipment
    → OrderRepo.advance (shipment created, tracking number)
NOTIFY → activities.notify → OrderRepo.mark_notified (only stamps
    notified_at; e-mails come from the notification service, which
    consumes the order.* events)

Compensations (undo):
RELEASE_INVENTORY → activities.release_inventory
    → clients/inventory.py release (DELETE .../reservations/{id})
    → inventory reservations/repo.py release
REFUND_PAYMENT → activities.refund_payment
    → FakePaymentProvider.refund (key order-{id}:refund; "nothing captured"
      is a success) → OrderRepo.record_refund
REVERSE_COMMIT_INVENTORY → activities.reverse_commit_inventory
    → clients/inventory.py reverse (POST .../reservations/{id}/reverse)
    → inventory reservations/repo.py reverse

Every activity is idempotent, so a Temporal retry or replay is safe: inventory
replays the same reservations for the same order, and the providers return the
first result for the same key. Walkthrough: docs/order-flow-walkthrough.md
§8-§12; inventory side: docs/walkthroughs/03-inventory.md.
"""

import asyncio
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, CancelledError

with workflow.unsafe.imports_passed_through():
    from app.v1.orders.enums import CANCELLABLE_STAGES
    from app.v1.orders.enums import OrderFailureReason as Why
    from app.v1.orders.enums import WorkflowStage as Stage
    from app.v1.orders.workflows import types as t


def _retry(initial: float, maximum: float, attempts: int, *non_retryable: str) -> RetryPolicy:
    return RetryPolicy(
        initial_interval=timedelta(seconds=initial),
        backoff_coefficient=2.0,
        maximum_interval=timedelta(seconds=maximum),
        maximum_attempts=attempts,
        non_retryable_error_types=list(non_retryable),
    )


def _options(start: float, total: float, retry: RetryPolicy) -> dict[str, Any]:
    return {
        "start_to_close_timeout": timedelta(seconds=start),
        "schedule_to_close_timeout": timedelta(seconds=total),
        "retry_policy": retry,
    }


# ORD-10. Every forward step fits inside the 15-minute reservation TTL, so a
# merely slow workflow never has its reservation swept out from under it.
# How to read one line: _options(seconds per attempt, seconds for all attempts,
# _retry(first wait, longest wait, max attempts (0 = no limit), errors NOT to
# retry)). The non-retryable names are business failures raised by the
# activities (business_failure / ApplicationError type=...); retrying them would
# give the same answer, so they go straight to _fail.
RESERVE = _options(10, 60, _retry(1, 10, 5, "insufficient-stock", "unknown-variant"))
LOCAL = _options(5, 300, _retry(1, 30, 0, "IllegalTransition"))
CHARGE = _options(15, 60, _retry(1, 10, 3, "PaymentDeclined"))
COMMIT = _options(10, 300, _retry(1, 30, 0, "reservation-not-held"))
SHIP = _options(15, 120, _retry(1, 15, 5, "AddressRejected"))
# A compensation that gives up is worse than one that is late.
COMPENSATE = _options(15, 3600, _retry(2, 60, 0))


def error_type(err: BaseException) -> str | None:
    cause: BaseException | None = err
    while isinstance(cause, ActivityError) and cause.cause is not None:
        cause = cause.cause
    return cause.type if isinstance(cause, ApplicationError) else None


def _cancelled(err: ActivityError) -> bool:
    return isinstance(err.cause, CancelledError)


@workflow.defn(name=t.WORKFLOW_NAME)
class OrderWorkflow:
    def __init__(self) -> None:
        self._stage = Stage.STARTING
        self._cancel: t.CancelRequest | None = None
        self._failure: str | None = None

    # Sent by POST /orders/{id}/cancel: routes.py cancel_order → OrderRepo
    # .request_cancellation → workflows/client.py request_cancellation
    # (handle.signal). It only sets a flag; run() checks the flag between steps.
    @workflow.signal(name=t.CANCEL_SIGNAL)
    def request_cancellation(self, request: t.CancelRequest) -> None:
        if self._stage in CANCELLABLE_STAGES and self._cancel is None:
            self._cancel = request

    @workflow.query(name=t.GET_STATE_QUERY)
    def get_state(self) -> t.WorkflowState:
        return t.WorkflowState(self._stage.value, self._failure, self._cancel is not None)

    # Started by POST /orders: repo.py OrderRepo.place → workflows/client.py
    # start → Temporal. Runs on order-worker (worker.py), not in the API process.
    # reservations / charged / committed record what has been done, so a failure
    # undoes exactly that and nothing more.
    @workflow.run
    async def run(self, inp: t.OrderInput) -> str:
        reservations: list[str] = []
        charged = committed = False
        try:
            # 1. RESERVE: hold the stock, all lines or none.
            #    Real code: activities.reserve_inventory → clients/inventory.py reserve
            #    → inventory reservations/repo.py ReservationRepo.reserve.
            #    Returns reservation ids; an empty-handed failure needs no undo.
            self._stage = Stage.RESERVING
            reservations = await self._act(t.RESERVE_INVENTORY, inp, RESERVE)
            if self._cancel:
                return await self._cancellation(inp, reservations, charged=False)
            # Order row pending → awaiting_payment (OrderRepo.advance; emits no event).
            await self._status(inp, "awaiting_payment")
            if self._cancel:
                return await self._cancellation(inp, reservations, charged=False)

            # 2. CHARGE: take the money.
            #    Real code: activities.charge_payment → providers/payment.py
            #    FakePaymentProvider.charge (deduped by key order-{id}:charge in
            #    payment_attempts) → OrderRepo.advance (payment_status=succeeded,
            #    outbox payment.succeeded). Decline = PaymentDeclined, not retried.
            self._stage = Stage.CHARGING
            await self._act(t.CHARGE_PAYMENT, inp, CHARGE)
            charged = True
            if self._cancel:
                return await self._cancellation(inp, reservations, charged=True)

            # 3. COMMIT: the held stock becomes sold. From here cancel is ignored.
            #    Real code: activities.commit_inventory → clients/inventory.py commit
            #    (one call per reservation) → inventory reservations/repo.py commit.
            #    "reservation-not-held" = it expired; not retried, refund follows.
            self._stage = Stage.COMMITTING  # past the cancellable point
            await self._act(
                t.COMMIT_INVENTORY,
                t.ReservationsInput(inp.order_id, reservations, inp.correlation_id),
                COMMIT,
            )
            committed = True

            # 4. SHIP: book the carrier.
            #    Real code: activities.create_shipment → providers/shipping.py
            #    FakeShippingProvider.create_shipment (key order-{id}:shipment)
            #    → OrderRepo.advance (shipment_status=created, tracking number).
            #    Later carrier updates do not come through here: they arrive on
            #    POST /orders/{id}/shipment/status (routes.py).
            self._stage = Stage.SHIPPING
            await self._act(t.CREATE_SHIPMENT, inp, SHIP)

            # 5. CONFIRM: order row → confirmed; OrderRepo.advance writes the
            #    order.confirmed outbox row, which notification and analytics consume.
            #    (Shipment "created" in step 4 writes no event; only carrier
            #    updates do. awaiting_payment in step 1 writes none either.)
            self._stage = Stage.CONFIRMING
            await self._status(inp, "confirmed")
        # A step failed after its retries ran out, or was non-retryable:
        # _fail undoes what was done, based on the stage and the flags above.
        except ActivityError as err:
            if _cancelled(err):
                return await self._operator_cancelled(inp, reservations, charged, committed)
            return await self._fail(inp, error_type(err), reservations, charged, committed)
        except asyncio.CancelledError:
            return await self._operator_cancelled(inp, reservations, charged, committed)

        self._stage = Stage.NOTIFYING
        try:
            await self._act(t.NOTIFY, inp.order_id, LOCAL)
        except ActivityError:
            # The order is confirmed regardless; a null notified_at makes it visible.
            workflow.logger.warning("notify failed", extra={"order_id": inp.order_id})
        self._stage = Stage.DONE
        return "confirmed"

    # --- failure paths ---------------------------------------------------------
    # The undo steps, newest first. Same _act indirection as above:
    #   _release        → activities.release_inventory → inventory repo release
    #   REFUND_PAYMENT  → activities.refund_payment → FakePaymentProvider.refund
    #                     → OrderRepo.record_refund
    #   REVERSE_COMMIT  → activities.reverse_commit_inventory → inventory repo reverse
    #   _final/_status  → OrderRepo.advance: order failed or cancelled, with the
    #                     reason, plus the order.failed / order.cancelled event.
    # Compensations use COMPENSATE: retry for up to an hour and never give up early.

    async def _fail(
        self,
        inp: t.OrderInput,
        kind: str | None,
        reservations: list[str],
        charged: bool,
        committed: bool,
    ) -> str:
        # kind = the error type the activity raised (error_type() unwraps it),
        # e.g. "insufficient-stock", "PaymentDeclined", or None for a timeout.
        stage = self._stage
        self._stage = Stage.COMPENSATING
        # Failed while reserving: inventory reserves all lines or none, so there
        # is nothing to undo. Just mark the order failed.
        if stage == Stage.RESERVING:
            why = (
                Why.INSUFFICIENT_STOCK
                if kind == "insufficient-stock"
                else Why.INVENTORY_UNAVAILABLE
            )
            return await self._final(inp, "failed", why, stage)

        # Not charged (failed while charging, or the awaiting_payment update
        # failed): give the stock back. A timed-out charge might still have taken
        # the money, so it is refunded to be safe.
        if not charged:
            payment: str | None = None
            if stage == Stage.CHARGING and kind == "PaymentDeclined":
                why, payment = Why.PAYMENT_DECLINED, "failed"
            elif stage == Stage.CHARGING:
                # Ambiguous: the timed-out charge may have captured. The refund is
                # keyed to the charge, and "nothing captured" is recorded as failed.
                why = Why.PAYMENT_TIMEOUT
                await self._act(t.REFUND_PAYMENT, inp, COMPENSATE)
            else:
                why = Why.INVENTORY_UNAVAILABLE
            await self._release(inp, reservations)
            return await self._final(inp, "failed", why, stage, payment_status=payment)

        # Charged: refund first (ORD-1 awaiting_payment → refunding), then stock.
        # Stock committed (sold) is reversed; stock only reserved is released.
        if stage == Stage.COMMITTING:
            why = Why.RESERVATION_EXPIRED if kind == "reservation-not-held" else Why.COMMIT_FAILED
        else:
            why = Why.FULFILMENT_FAILED
        await self._status(inp, "refunding", failure_reason=why)
        await self._act(t.REFUND_PAYMENT, inp, COMPENSATE)
        if committed:
            await self._act(
                t.REVERSE_COMMIT_INVENTORY,
                t.ReservationsInput(inp.order_id, reservations, inp.correlation_id),
                COMPENSATE,
            )
        else:
            await self._release(inp, reservations)
        return await self._final(inp, "failed", why, stage)

    async def _cancellation(
        self, inp: t.OrderInput, reservations: list[str], *, charged: bool
    ) -> str:
        """The customer's cancel (the signal), before COMMITTING: refund if
        charged, release the stock, order → cancelled (order.cancelled event)."""
        assert self._cancel is not None
        stage = self._stage
        self._stage = Stage.COMPENSATING
        if charged:
            await self._act(t.REFUND_PAYMENT, inp, COMPENSATE)
        await self._release(inp, reservations)
        await self._status(
            inp,
            "cancelled",
            stage=stage.value,
            actor=self._cancel.actor,
            reason=self._cancel.reason,
        )
        self._stage = Stage.CANCELLED
        return "cancelled"

    async def _operator_cancelled(
        self, inp: t.OrderInput, reservations: list[str], charged: bool, committed: bool
    ) -> str:
        """A Temporal cancellation: before the cancellable point it behaves like the
        signal; after it, the saga compensates and ends OPERATOR_TERMINATED."""
        if self._stage in CANCELLABLE_STAGES:
            self._cancel = self._cancel or t.CancelRequest(actor="system", reason="operator")
            # A charge interrupted mid-flight may have captured: refund it.
            return await self._cancellation(
                inp, reservations, charged=charged or self._stage == Stage.CHARGING
            )
        self._stage = Stage.COMPENSATING
        await self._status(inp, "refunding", failure_reason=Why.OPERATOR_TERMINATED)
        await self._act(t.REFUND_PAYMENT, inp, COMPENSATE)
        undo = t.REVERSE_COMMIT_INVENTORY if committed else t.RELEASE_INVENTORY
        await self._act(
            undo, t.ReservationsInput(inp.order_id, reservations, inp.correlation_id), COMPENSATE
        )
        return await self._final(inp, "failed", Why.OPERATOR_TERMINATED, Stage.COMPENSATING)

    async def _final(
        self,
        inp: t.OrderInput,
        status: str,
        why: Why,
        stage: Stage,
        *,
        payment_status: str | None = None,
    ) -> str:
        self._failure = why.value
        await self._status(
            inp, status, failure_reason=why, payment_status=payment_status, stage=stage.value
        )
        self._stage = Stage.FAILED
        return status

    # --- plumbing --------------------------------------------------------------

    async def _release(self, inp: t.OrderInput, reservations: list[str]) -> None:
        if reservations:
            await self._act(
                t.RELEASE_INVENTORY,
                t.ReservationsInput(inp.order_id, reservations, inp.correlation_id),
                COMPENSATE,
            )

    # Every order-row change from the workflow goes through here:
    # activities.set_order_status → repo.py OrderRepo.advance, which checks the
    # transition (state_machine), writes the history row and, for confirmed,
    # failed and cancelled, the outbox event, all in one commit.
    async def _status(
        self,
        inp: t.OrderInput,
        status: str,
        *,
        failure_reason: Why | None = None,
        payment_status: str | None = None,
        stage: str | None = None,
        actor: str = "workflow",
        reason: str | None = None,
    ) -> None:
        await self._act(
            t.SET_ORDER_STATUS,
            t.StatusInput(
                order_id=inp.order_id,
                status=status,
                correlation_id=inp.correlation_id,
                failure_reason=failure_reason.value if failure_reason else None,
                payment_status=payment_status,
                stage=stage,
                actor=actor,
                reason=reason,
            ),
            LOCAL,
        )

    async def _act(self, name: str, arg: object, options: dict[str, Any]) -> Any:
        # Activities are called by NAME (a string from types.py), so Ctrl-click
        # cannot reach them. Temporal matches the name to the method decorated
        # @activity.defn(name=...) in activities.py, which worker.py registered:
        # t.RESERVE_INVENTORY → OrderActivities.reserve_inventory, and so on.
        # Temporal records each call and its result in the workflow history; on a
        # replay it returns the recorded result instead of running it again.
        # Walkthrough: docs/order-flow-walkthrough.md §8, §10.
        return await workflow.execute_activity(name, arg, **options)
