"""SQLAlchemy ORM table definition for SaaS platform users (tenants).

Brief:
    Defines the ``users`` PostgreSQL table representing business accounts on
    the platform, storing authentication credentials, base subscription plan
    linkage, cycle-bound add-on entitlements, current cycle token usage, bot
    persona instructions, and cumulative billing totals.

Requirements:
    - PostgreSQL extension ``citext`` (``CREATE EXTENSION IF NOT EXISTS citext``)
      must be created in the migration BEFORE this table.

Columns:
    - ``user_id``: UUID primary key (client default ``uuid.uuid4``, server default ``gen_random_uuid()``).
    - ``user_name``: String(90), NOT NULL, CHECK ``user_name_not_empty``.
    - ``user_email``: CITEXT, UNIQUE, NOT NULL, CHECK ``user_email_valid_format``.
    - ``pass_hash``: String(255), NOT NULL, CHECK ``pass_hash_not_empty``.
    - ``plan_id``: FK -> ``plans.plan_id`` (``ondelete="RESTRICT"``), NOT NULL, INDEXED.
    - ``persona_prompt``: String(1000), NULLABLE, CHECK ``persona_prompt_not_blank``.
    - ``tokens_used_current_cycle``: BigInteger, NOT NULL, default 0, CHECK non-negative.
    - ``bonus_tokens``: BigInteger, NOT NULL, default 0, CHECK non-negative.
    - ``extra_accounts``: Integer, NOT NULL, default 0, CHECK non-negative.
    - ``extra_channels``: ARRAY(Text), NOT NULL, subset of ``ALLOWED_CHANNELS``.
    - ``extra_features``: ARRAY(Text), NOT NULL, subset of ``ALLOWED_FEATURES``.
    - ``plan_expires_at``: DateTime(timezone=True), NULLABLE. Required whenever
      any add-on is active (CHECK ``user_addons_require_expiration``).
    - ``is_active``: Boolean, NOT NULL, default true.
    - ``created_at`` / ``updated_at``: timezone-aware timestamps.
    - ``total_paid``: Numeric(12, 2), NOT NULL, default 0.00, CHECK non-negative.

Raises:
    sqlalchemy.exc.IntegrityError: Raised by PostgreSQL when a CHECK / UNIQUE /
        FOREIGN KEY constraint is violated.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Optional

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, CITEXT, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from src.db.base import Base
from src.db.db_helpers import sql_text_array
from src.rag.constants import (
    ALLOWED_CHANNELS,
    ALLOWED_FEATURES,
    PERSONA_PROMPT_LENGTH,
)

if TYPE_CHECKING:
    from src.db.tables.billing_transactions import BillingTransaction
    from src.db.tables.channels import Channel
    from src.db.tables.conversations import Conversation
    from src.db.tables.files import File
    from src.db.tables.orders import Order
    from src.db.tables.plans import Plan


# #############################################################################
# LOGGING HELPERS
# #############################################################################


def _mask_email(email: Optional[str]) -> str:
    """Mask the local part of an email address for safe log output.

    Args:
        email (Optional[str]): Raw email address string or None.

    Returns:
        str: Partially masked email such as ``ah***@gmail.com``.
    """

    if not email:
        return "***"

    local_part, separator, domain_part = email.partition("@")

    if not separator:
        return "***"

    visible_prefix = local_part[:2] if len(local_part) > 2 else local_part[:1]

    return f"{visible_prefix}***@{domain_part}"


# #############################################################################
# USERS TABLE DEFINITION
# #############################################################################


class User(Base):
    """ORM model representing a registered business user (tenant)."""

    __tablename__ = "users"

    __table_args__ = (
        CheckConstraint(
            r"user_name ~ '\S'",
            name="user_name_not_empty",
        ),
        CheckConstraint(
            r"length(user_email) <= 255 "
            r"AND user_email ~* '^[^\s@]+@[^\s@]+\.[^\s@]+$'",
            name="user_email_valid_format",
        ),
        CheckConstraint(
            r"pass_hash ~ '\S'",
            name="pass_hash_not_empty",
        ),
        CheckConstraint(
            r"persona_prompt IS NULL OR persona_prompt ~ '\S'",
            name="persona_prompt_not_blank",
        ),
        CheckConstraint(
            "total_paid >= 0",
            name="total_paid_non_negative",
        ),
        CheckConstraint(
            "tokens_used_current_cycle >= 0",
            name="user_tokens_used_non_negative",
        ),
        CheckConstraint(
            "bonus_tokens >= 0",
            name="user_bonus_tokens_non_negative",
        ),
        CheckConstraint(
            "extra_accounts >= 0",
            name="user_extra_accounts_non_negative",
        ),
        CheckConstraint(
            "array_position(extra_channels, NULL::text) IS NULL "
            f"AND extra_channels <@ {sql_text_array(ALLOWED_CHANNELS)}",
            name="user_extra_channels_allowed_values",
        ),
        CheckConstraint(
            "array_position(extra_features, NULL::text) IS NULL "
            f"AND extra_features <@ {sql_text_array(ALLOWED_FEATURES)}",
            name="user_extra_features_allowed_values",
        ),
        CheckConstraint(
            "(bonus_tokens = 0 AND extra_accounts = 0 "
            "AND cardinality(extra_channels) = 0 AND cardinality(extra_features) = 0) "
            "OR plan_expires_at IS NOT NULL",
            name="user_addons_require_expiration",
        ),
        Index(
            "ix_users_expiring_subscriptions",
            "plan_expires_at",
            postgresql_where=text("plan_expires_at IS NOT NULL AND is_active = true"),
        ),
    )

    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        server_default=text("gen_random_uuid()"),
        comment="Primary UUID identifier for the SaaS tenant account.",
    )

    user_name: Mapped[str] = mapped_column(
        String(90),
        nullable=False,
        comment="Display name of the business owner or tenant account.",
    )

    user_email: Mapped[str] = mapped_column(
        CITEXT,
        unique=True,
        nullable=False,
        comment="Unique case-insensitive login email address (max 255 characters).",
    )

    pass_hash: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
        comment="Cryptographic password hash (e.g., Argon2 or Bcrypt); never raw text.",
    )

    plan_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("plans.plan_id", ondelete="RESTRICT"),
        index=True,
        nullable=False,
        comment="Foreign key referencing the tenant's active base tier in plans.",
    )

    persona_prompt: Mapped[Optional[str]] = mapped_column(
        String(PERSONA_PROMPT_LENGTH),
        nullable=True,
        comment="Optional custom system persona instructions for the tenant's AI agent.",
    )

    tokens_used_current_cycle: Mapped[int] = mapped_column(
        BigInteger,
        default=0,
        server_default=text("0"),
        nullable=False,
        comment="LLM tokens consumed by the tenant during the current billing cycle (>= 0).",
    )

    bonus_tokens: Mapped[int] = mapped_column(
        BigInteger,
        default=0,
        server_default=text("0"),
        nullable=False,
        comment="Extra token quota purchased for the current billing cycle (>= 0); resets on cycle end.",
    )

    extra_accounts: Mapped[int] = mapped_column(
        Integer,
        default=0,
        server_default=text("0"),
        nullable=False,
        comment="Extra connected channel account slots purchased for the current cycle (>= 0).",
    )

    extra_channels: Mapped[list[str]] = mapped_column(
        ARRAY(Text),
        default=list,
        server_default=text("ARRAY[]::text[]"),
        nullable=False,
        comment="Extra messaging platforms unlocked for the current cycle; subset of whatsapp/instagram/messenger.",
    )

    extra_features: Mapped[list[str]] = mapped_column(
        ARRAY(Text),
        default=list,
        server_default=text("ARRAY[]::text[]"),
        nullable=False,
        comment="Extra feature flags unlocked for the current cycle; allowed values: 'order_tracking'.",
    )

    plan_expires_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="UTC expiration timestamp for paid plans and add-ons; required while any add-on is active.",
    )

    is_active: Mapped[bool] = mapped_column(
        Boolean,
        default=True,
        server_default=text("true"),
        nullable=False,
        comment="Controls whether the tenant account is active and allowed to process webhooks.",
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        comment="UTC timestamp when the tenant account was registered.",
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
        comment="UTC timestamp when the tenant account was last updated.",
    )

    total_paid: Mapped[Decimal] = mapped_column(
        Numeric(12, 2),
        default=Decimal("0.00"),
        server_default=text("0.00"),
        nullable=False,
        comment="Cumulative lifetime revenue collected from the tenant (>= 0.00).",
    )

    plan: Mapped["Plan"] = relationship(
        "Plan",
        back_populates="users",
        lazy="raise_on_sql",
    )

    files: Mapped[list["File"]] = relationship(
        "File",
        back_populates="user",
        cascade="all, delete-orphan",
        passive_deletes=True,
        lazy="raise_on_sql",
    )

    channels: Mapped[list["Channel"]] = relationship(
        "Channel",
        back_populates="user",
        cascade="all, delete-orphan",
        passive_deletes=True,
        lazy="raise_on_sql",
    )

    conversations: Mapped[list["Conversation"]] = relationship(
        "Conversation",
        back_populates="user",
        cascade="all, delete-orphan",
        passive_deletes=True,
        lazy="raise_on_sql",
    )

    orders: Mapped[list["Order"]] = relationship(
        "Order",
        back_populates="user",
        passive_deletes=True,
        lazy="raise_on_sql",
    )

    billing_transactions: Mapped[list["BillingTransaction"]] = relationship(
        "BillingTransaction",
        back_populates="user",
        passive_deletes=True,
        lazy="raise_on_sql",
    )

    def __repr__(self) -> str:
        """Return a concise debug representation without exposing credentials.

        Returns:
            str: Formatted summary of key user identifiers and plan status.
        """

        return (
            f"<User(user_id={self.user_id!s}, "
            f"user_email={_mask_email(self.user_email)!r}, "
            f"plan_id={self.plan_id!s}, "
            f"is_active={self.is_active}, "
            f"plan_expires_at={self.plan_expires_at!s})>"
        )
    