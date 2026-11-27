"""Builds the products repos for a request.

``get_db`` (core/db.py) yields one session per request from ``app.state.db``.
"""

from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.db import get_db
from app.v1.products.listing_repo import ListingRepo
from app.v1.products.publishing_repo import PublishingRepo
from app.v1.products.repo import ProductRepo


def product_repo(session: AsyncSession = Depends(get_db)) -> ProductRepo:
    return ProductRepo(session)


def listing_repo(session: AsyncSession = Depends(get_db)) -> ListingRepo:
    return ListingRepo(session)


# publish_starter is set in main.py: TemporalPublishStarter (workflows/client.py).
def publishing_repo(request: Request, session: AsyncSession = Depends(get_db)) -> PublishingRepo:
    return PublishingRepo(session, request.app.state.publish_starter)
