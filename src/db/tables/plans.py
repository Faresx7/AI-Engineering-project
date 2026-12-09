"""SQLAlchemy ORM table definition for base subscription plans.

Brief:
    Defines the ``plans`` PostgreSQL catalog table storing base monthly
    subscription tiers (e.g., Free, Starter, Pro), their quotas, supported
    messaging platforms, and included premium feature flags.

Columns:
    - ``plan_id``: UUID primary key (client default ``uuid.uuid4``, server default ``gen_random_uuid()``).
    - ``plan_code``: Unique lowercase slug. CHECK ``plan_code_slug_format``.
    - ``plan_name``: Display name. CHECK ``plan_name_not_empty``.
    - ``price``: Numeric(10, 2). CHECK ``plan_price_non_negative`` and
      ``plan_price_matches_tier`` (0 for codes in ``FREE_TIER_CODES``, > 0 otherwise).
    - ``currency``: 3 uppercase letters, default ``'EGP'``. CHECK ``plan_currency_iso_format``.
    - ``max_tokens``: BigInteger monthly LLM token quota (> 0).
    - ``max_files``: Max knowledge-base files (>= 0).
    - ``max_accounts``: Max connected channel accounts (>= 1).
    - ``channels``: ARRAY(Text), non-empty subset of ``ALLOWED_CHANNELS``, no NULL elements.
    - ``features``: ARRAY(Text), subset of ``ALLOWED_FEATURES``, no NULL elements.
    - ``is_active``: Whether the plan is available for new subscriptions.
    - ``created_at`` / ``updated_at``: timezone-aware timestamps.

Raises:
    sqlalchemy.exc.IntegrityError: Raised by PostgreSQL when a CHECK / UNIQUE
        constraint is violated.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from src.db.base import Base
from src.db.db_helpers import sql_list, sql_text_array
from src.rag.constants import (
    ALLOWED_CHANNELS,
    ALLOWED_FEATURES,
    FREE_TIER_CODES,
)

if TYPE_CHECKING:
    from src.db.tables.users import User


# #############################################################################
# PLANS TABLE DEFINITION
# #############################################################################


class Plan(Base):
    """ORM model representing a base monthly subscription plan."""

    __tablename__ = "plans"

    __table_args__ = (
        CheckConstraint(
            "plan_code ~ '^[a-z0-9]+(_[a-z0-9]+)*$'",
            name="plan_code_slug_format",
        ),
        CheckConstraint(
            r"plan_name ~ '\S'",
            name="plan_name_not_empty",
        ),
        CheckConstraint(
            "price >= 0",
            name="plan_price_non_negative",
        ),
        CheckConstraint(
            f"(plan_code IN ({sql_list(FREE_TIER_CODES)})) = (price = 0)",
            name="plan_price_matches_tier",
        ),
        CheckConstraint(
            "currency ~ '^[A-Z]{3}$'",
            name="plan_currency_iso_format",
        ),
        CheckConstraint(
            "max_tokens > 0",
            name="plan_max_tokens_positive",
        ),
        CheckConstraint(
            "max_files >= 0",
            name="plan_max_files_non_negative",
        ),
        CheckConstraint(
            "max_accounts >= 1",
            name="plan_max_accounts_at_least_one",
        ),
        CheckConstraint(
            "array_position(channels, NULL::text) IS NULL "
            f"AND channels <@ {sql_text_array(ALLOWED_CHANNELS)} "
            "AND cardinality(channels) >= 1",
            name="plan_channels_valid_non_empty",
        ),
        CheckConstraint(
            "array_position(features, NULL::text) IS NULL "
            f"AND features <@ {sql_text_array(ALLOWED_FEATURES)}",
            name="plan_features_allowed_values",
        ),
        Index(
            "ix_plans_active_price",
            "price",
            postgresql_where=text("is_active = true"),
        ),
    )

    plan_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        server_default=text("gen_random_uuid()"),
        comment="Primary UUID identifier for the subscription plan.",
    )

    plan_code: Mapped[str] = mapped_column(
        String(50),
        unique=True,
        nullable=False,
        comment="Unique lowercase slug code identifying the tier (e.g., 'free', 'starter', 'pro').",
    )

    plan_name: Mapped[str] = mapped_column(
        String(40),
        nullable=False,
        comment="Human-readable display name of the subscription plan.",
    )

    price: Mapped[Decimal] = mapped_column(
        Numeric(10, 2),
        default=Decimal("0.00"),
        server_default=text("0.00"),
        nullable=False,
        comment="Monthly plan fee (0.00 for free-tier codes, > 0.00 for paid tiers).",
    )

    currency: Mapped[str] = mapped_column(
        String(3),
        default="EGP",
        server_default=text("'EGP'"),
        nullable=False,
        comment="3-letter uppercase ISO-4217 currency code; defaults to 'EGP'.",
    )

    max_tokens: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        comment="Base monthly LLM token quota included in this plan (> 0).",
    )

    max_files: Mapped[int] = mapped_column(
        Integer,
        default=0,
        server_default=text("0"),
        nullable=False,
        comment="Maximum number of knowledge-base files allowed under this plan (>= 0).",
    )

    max_accounts: Mapped[int] = mapped_column(
        Integer,
        default=1,
        server_default=text("1"),
        nullable=False,
        comment="Maximum number of connected channel accounts included (>= 1).",
    )

    channels: Mapped[list[str]] = mapped_column(
        ARRAY(Text),
        nullable=False,
        comment="Non-empty list of allowed messaging platforms: 'whatsapp', 'instagram', 'messenger'.",
    )

    features: Mapped[list[str]] = mapped_column(
        ARRAY(Text),
        default=list,
        server_default=text("ARRAY[]::text[]"),
        nullable=False,
        comment="List of bundled premium feature flags.",
    )

    is_active: Mapped[bool] = mapped_column(
        Boolean,
        default=True,
        server_default=text("true"),
        nullable=False,
        comment="Controls whether the plan is active and available for new subscriptions.",
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        comment="UTC timestamp when the plan record was created.",
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
        comment="UTC timestamp when the plan record was last updated.",
    )

    users: Mapped[list["User"]] = relationship(
        "User",
        back_populates="plan",
        passive_deletes=True,
        lazy="raise_on_sql",
    )

    def __repr__(self) -> str:
        """Return a concise debug representation of the subscription plan.

        Returns:
            str: Formatted summary of key subscription plan fields.
        """

        return (
            f"<Plan(plan_id={self.plan_id!s}, "
            f"plan_code={self.plan_code!r}, "
            f"price={self.price} {self.currency}, "
            f"max_tokens={self.max_tokens}, "
            f"max_accounts={self.max_accounts}, "
            f"channels={self.channels!r}, "
            f"features={self.features!r})>"
        )
    