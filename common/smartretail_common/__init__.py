"""SmartRetail shared platform library.

Mechanism only: settings, logging, problem details, pagination, database
session, enum column types, JWT verification and health checks, plus the
event pipeline (outbox, relay, consumer base), Temporal and Celery plumbing,
service tokens and Redis helpers. It holds no domain vocabulary and no
business rule (RFC 0000, R8) and never imports from ``services.*``.

Every service installs it as the ``smartretail-common`` package, so
Ctrl-click from a service lands here. Each module's docstring names the
services that use it and where the real work continues.
"""

__version__ = "0.1.0"
