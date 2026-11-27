"""Builds the stock repo for a request (``Depends(stock_repo)`` in ``routes.py``).

The session is per request (``app/core/db.py`` get_db reads ``app.state.db``). The repo
commits it itself: writes go through ``in_locked_transaction``; ``initialise`` commits directly."""

from fastapi import Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.db import get_db
from app.core.dependencies import get_settings
from app.v1.stock.repo import StockRepo


def stock_repo(
    session: AsyncSession = Depends(get_db), settings: Settings = Depends(get_settings)
) -> StockRepo:
    return StockRepo(session, settings)
