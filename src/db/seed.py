"""Database seed script for inserting or updating baseline subscription plans.

Purpose and Overview:
    Populates the ``plans`` PostgreSQL table with the initial free subscription
    tier using an idempotent PostgreSQL ``INSERT ... ON CONFLICT DO UPDATE``
    (UPSERT) statement so the script can be safely re-executed across deployments.

Key Components:
    - ``FREE_PLAN_DATA``: Baseline configuration dictionary for the free plan
      with 100,000 monthly tokens and no bundled premium features.
    - ``_validate_seed_plan``: Validates seed dictionary values against domain
      constants before executing database statements.
    - ``seed_plans``: Executes the idempotent UPSERT for the free plan inside a
      managed database session scope.
    - ``main``: Initializes the database engine, runs plan seeding, and disposes
      of engine connections on exit.

Raises:
    sqlalchemy.exc.IntegrityError: If plan values violate table check or
        unique constraints.
    ValueError: If seed plan configuration violates domain constants.
    RuntimeError: If database configuration is missing or initialization fails.
"""


# #############################################################################
# IMPORTS
# #############################################################################


from __future__ import annotations

import asyncio
from decimal import Decimal
import logging
from typing import Any

from sqlalchemy import func
from sqlalchemy.dialects.postgresql import insert as pg_insert

from src.db.session import (
    db_session_scope,
    dispose_db_engine,
    get_session_factory,
    init_db,
)
from src.db.tables.plans import Plan
from src.rag.constants import (
    ALLOWED_CHANNELS,
    ALLOWED_FEATURES,
    ChannelPlatform,
    FREE_TIER_CODES,
    PlanCode,

)


# #############################################################################
# CONSTANTS & CONFIGURATION
# #############################################################################


logger = logging.getLogger(__name__)

FREE_PLAN_DATA: dict[str, Any] = {
    "plan_code": PlanCode.TEST,
    "plan_name": "Testing Plan",
    "price": Decimal("0.00"),
    "currency": "EGP",
    "max_tokens": 100_000,
    "max_files": 5,
    "max_accounts": 5,
    "channels": [
        ChannelPlatform.WHATSAPP,
        ChannelPlatform.INSTAGRAM,
        ChannelPlatform.MESSENGER,
    ],
    "features": list(ALLOWED_FEATURES),
    "is_active": True,
}


# #############################################################################
# VALIDATION HELPERS
# #############################################################################


def _validate_seed_plan(plan_data: dict[str, Any]) -> None:
    """Validate baseline plan data against domain constants before seeding.

    Args:
        plan_data (dict[str, Any]): Plan row dictionary to validate.

    Returns:
        None.

    Raises:
        ValueError: If channels, features, or free-tier pricing rules are
            inconsistent with ``src.rag.constants``.
    """

    plan_code = plan_data.get("plan_code")
    price = plan_data.get("price")
    channels = plan_data.get("channels", [])
    features = plan_data.get("features", [])

    if (plan_code in FREE_TIER_CODES) != (price == Decimal("0.00")):
        raise ValueError(
            f"Seed plan_code={plan_code!r} is inconsistent with price={price!r}."
        )

    if (not channels
        or not set(channels).issubset(ALLOWED_CHANNELS)
       ):
        raise ValueError(
            f"Seed channels={channels!r} must be a non-empty subset of {ALLOWED_CHANNELS!r}."
        )

    if not set(features).issubset(ALLOWED_FEATURES):
        raise ValueError(
            f"Seed features={features!r} must be a subset of {ALLOWED_FEATURES!r}."
        )


# #############################################################################
# SEED OPERATIONS
# #############################################################################


async def seed_plans() -> None:
    """Insert or update the initial free plan in the ``plans`` table.

    Returns:
        None.

    Raises:
        ValueError: If ``FREE_PLAN_DATA`` fails pre-flight validation.
        sqlalchemy.exc.IntegrityError: If row values violate table constraints.
    """

    _validate_seed_plan(FREE_PLAN_DATA)
    session_factory = get_session_factory()

    try:
        async with db_session_scope(session_factory) as db_session:
            insert_stmt = pg_insert(Plan).values(FREE_PLAN_DATA)
            upsert_stmt = insert_stmt.on_conflict_do_update(index_elements=[Plan.plan_code],
                                                             set_={
                                                                 "plan_name": insert_stmt.excluded.plan_name,
                                                                 "price": insert_stmt.excluded.price,
                                                                 "currency": insert_stmt.excluded.currency,
                                                                 "max_tokens": insert_stmt.excluded.max_tokens,
                                                                 "max_files": insert_stmt.excluded.max_files,
                                                                 "max_accounts": insert_stmt.excluded.max_accounts,
                                                                 "channels": insert_stmt.excluded.channels,
                                                                 "features": insert_stmt.excluded.features,
                                                                 "is_active": insert_stmt.excluded.is_active,
                                                                 "updated_at": func.now(),
                                                             },
                                                            )

            await db_session.execute(upsert_stmt)

        logger.info("SEED_PLANS_COMPLETED | plan_code=%s max_tokens=%d action=upsert_committed",
                    FREE_PLAN_DATA["plan_code"],
                    FREE_PLAN_DATA["max_tokens"],
                   )

    except Exception as exc:
        logger.exception("SEED_PLANS_FAILED | plan_code=%s err_type=%s err=%r action=rollback",
                         FREE_PLAN_DATA["plan_code"],
                         type(exc).__name__,
                         exc,
                        )

        raise


async def main() -> None:
    """Initialize database connections, seed baseline plans, and close engine.

    Returns:
        None.
    """

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
                       )

    await init_db()

    try:
        await seed_plans()

    finally:
        await dispose_db_engine()


if __name__ == "__main__":
    asyncio.run(main())