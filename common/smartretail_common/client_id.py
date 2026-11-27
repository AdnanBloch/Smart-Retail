"""``X-Client-Id`` (C21): an opaque per-device token chosen by the client.

It only ever narrows *where* a notification is shown first, never what a
caller may do, so a malformed value is treated as absent rather than refused.

WHO USES IT: the gateway (app/proxy/forward.py drops a malformed header;
app/proxy/routes.py passes it to the per-client rate limit); identity
auth/routes.py ``register`` passes it to the ``identity.user.registered``
outbox row; notification reads it from the envelope
(notifications/recording_repo.py) and from the request when it issues a
stream ticket (stream/routes.py). Order takes the header directly in
orders/routes.py and keeps it as ``origin_client_id``.
"""

import re

from fastapi import Request

CLIENT_ID = re.compile(r"[A-Za-z0-9_-]{8,64}")
HEADER = "x-client-id"


def valid_client_id(value: str | None) -> str | None:
    return value if value is not None and CLIENT_ID.fullmatch(value) else None


def client_id(request: Request) -> str | None:
    return valid_client_id(request.headers.get(HEADER))
