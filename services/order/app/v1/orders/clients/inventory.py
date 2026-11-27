"""inventory's reservation API, called by the saga's activities with the worker's
service token (ORD-11). Business outcomes are non-retryable (INV-5).

Runs only in order-worker: built in workflows/worker.py ``run`` and called from
``OrderActivities`` (workflows/activities.py). Each method is one HTTP call to
inventory app/v1/reservations/routes.py, which calls ``ReservationRepo``:

* ``reserve`` → ``POST /internal/v1/inventory/reservations`` → routes ``reserve``
  → ``ReservationRepo.reserve``
* ``commit``  → ``POST .../{id}/commit`` → ``ReservationRepo.commit``
* ``release`` → ``DELETE .../{id}`` → ``ReservationRepo.release``
* ``reverse`` → ``POST .../{id}/reverse`` → ``ReservationRepo.reverse``

``raise_for_activity`` (smartretail_common/temporal.py) turns a 4xx into a
non-retryable ``ApplicationError`` whose type is the problem slug (for example
``insufficient-stock``), which ``OrderWorkflow._fail`` reads; 401 drops the
cached token and retries; 5xx, 408 and 429 are retried.
Walkthrough: docs/walkthroughs/03-inventory.md §2.
"""

import uuid

import httpx

from smartretail_common.service_token import ServiceTokenClient
from smartretail_common.temporal import raise_for_activity

BASE = "/internal/v1/inventory/reservations"


class InventoryClient:
    def __init__(self, base_url: str, tokens: ServiceTokenClient, http: httpx.AsyncClient) -> None:
        self.base_url = base_url.rstrip("/")
        self.tokens = tokens
        self.http = http

    async def _call(self, method: str, path: str, **kwargs: object) -> httpx.Response:
        response = await self.http.request(
            method,
            f"{self.base_url}{path}",
            # Service token from identity POST /auth/token (client_credentials_repo.py issue);
            # inventory accepts it via require_scope('inventory:internal'). Walkthrough:
            # docs/walkthroughs/01-gateway-and-identity.md §4.
            headers=await self.tokens.headers(),
            **kwargs,  # type: ignore[arg-type]
        )
        raise_for_activity(response, tokens=self.tokens)
        return response

    async def reserve(
        self,
        order_id: uuid.UUID,
        lines: list[tuple[uuid.UUID, int]],
        correlation_id: str | None,
    ) -> list[str]:
        """All-or-nothing; a repeat for the order replays the same reservations (B3)."""
        response = await self._call(
            "POST",
            BASE,
            json={
                "order_id": str(order_id),
                "lines": [{"variant_id": str(v), "quantity": q} for v, q in lines],
                "correlation_id": correlation_id,
            },
        )
        return [r["id"] for r in response.json()["reservations"]]

    async def commit(self, reservation_id: str) -> None:
        await self._call("POST", f"{BASE}/{reservation_id}/commit")

    async def release(self, reservation_id: str) -> None:
        await self._call("DELETE", f"{BASE}/{reservation_id}", params={"reason": "compensation"})

    async def reverse(self, reservation_id: str) -> None:
        await self._call("POST", f"{BASE}/{reservation_id}/reverse")
