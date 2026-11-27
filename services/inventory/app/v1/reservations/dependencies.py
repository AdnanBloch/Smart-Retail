"""Builds the reservation repo for a request (``Depends(reservation_repo)`` in ``routes.py``).

The session is per request (``app/core/db.py`` get_db reads ``app.state.db``). The repo
commits it itself: every write goes through ``in_locked_transaction``."""

from fastapi import Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.db import get_db
from app.core.dependencies import get_settings
from app.v1.reservations.repo import ReservationRepo


def reservation_repo(
    session: AsyncSession = Depends(get_db), settings: Settings = Depends(get_settings)
) -> ReservationRepo:
    return ReservationRepo(session, settings)
