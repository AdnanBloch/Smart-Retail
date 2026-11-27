"""Wiring every service applies to its FastAPI app.

WHO CALLS IT: every service's main.py ``create_application``. The gateway
passes ``adopt_inbound_request_id=False`` so it always mints a fresh
``X-Request-ID``; every other service adopts the gateway's.

WHAT IT INSTALLS: errors.py ``install_error_handlers`` (problem+json for every
error) and context.py ``RequestContextMiddleware`` (request id). Walkthrough:
docs/walkthroughs/01-gateway-and-identity.md §1.
"""

from fastapi import FastAPI

from smartretail_common.context import RequestContextMiddleware
from smartretail_common.errors import install_error_handlers


def install_platform(app: FastAPI, *, adopt_inbound_request_id: bool = True) -> None:
    install_error_handlers(app)
    app.add_middleware(RequestContextMiddleware, adopt_inbound=adopt_inbound_request_id)
