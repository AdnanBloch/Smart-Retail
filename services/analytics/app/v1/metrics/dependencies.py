"""Builds the metrics repos for a request.

``Depends(get_repo)`` in routes.py runs this. ``app.state.mongo`` and
``app.state.settings`` are set in main.py ``create_application``.
"""

from fastapi import Request

from app.v1.metrics.repo import MetricsRepo


def get_repo(request: Request) -> MetricsRepo:
    return MetricsRepo(request.app.state.mongo, request.app.state.settings)
