"""SQLAlchemy ORM table definition for monthly subscription add-ons.

Brief:
    Defines the ``addons`` PostgreSQL catalog table representing optional
    cycle-bound upgrades (extra tokens, account slots, messaging channels, and
    premium features) that tenants can purchase alongside their base plan.

    Catalog rows are treated as IMMUTABLE once sold: never edit price or
    payload in place (create a new row and deactivate the old one), and never
    delete rows. Purchases must snapshot price/currency at purchase time.

Columns:
    - ``addon_id``: UUID primary key (client default ``uuid.uuid4``, server default ``gen_random_uuid()``).
    - ``addon_code``: String(50), UNIQUE, NOT NULL, CHECK ``addon_code_slug_format``.
    - ``addon_name``: String(100), NOT NULL, CHECK ``addon_name_not_empty``.
    - ``addon_type``: String(20), NOT NULL, CHECK ``addon_type_valid`` and
      ``addon_type_payload_consistent``.
    - ``price``: Numeric(10, 2), NOT NULL, CHECK ``addon_price_positive`` (> 0).
    - ``currency``: String(3), NOT NULL, default ``'EGP'``, CHECK ``addon_currency_iso_format``.
    - ``tokens_amount``: BigInteger, NOT NULL, default 0 (> 0 only for ``'tokens'``).
    - ``accounts_amount``: Integer, NOT NULL, default 0 (>= 1 for ``'account'``,
      >= 0 for ``'channel'``, 0 otherwise).
    - ``channel_name``: String(30), NULLABLE, subset of ``ALLOWED_CHANNELS``
      (NOT NULL iff ``'channel'``), partial UNIQUE ``uq_addons_active_channel_name``.
    - ``feature_code``: String(50), NULLABLE, subset of ``ALLOWED_FEATURES``
      (NOT NULL iff ``'feature'``), partial UNIQUE ``uq_addons_active_feature_code``.
    - ``is_active``: Boolean, NOT NULL, default true.
    - ``created_at`` / ``updated_at``: timezone-aware timestamps.

Raises:
    sqlalchemy.exc.IntegrityError: Raised by PostgreSQL when a CHECK / UNIQUE
        constraint is violated.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Optional

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Index,
    Integer,
    Numeric,
    String,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from src.db.base import Base
from src.db.db_helpers import sql_list
from src.rag.constants import (
    ADDON_TYPES,
    ALLOWED_CHANNELS,
    ALLOWED_FEATURES,
)


# #############################################################################
# ADDONS TABLE DEFINITION
# #############################################################################


class Addon(Base):
    """ORM model representing a purchasable monthly add-on."""

    __tablename__ = "addons"

    __table_args__ = (
        CheckConstraint(
            "addon_code ~ '^[a-z0-9]+(_[a-z0-9]+)*$'",
            name="addon_code_slug_format",
        ),
        CheckConstraint(
            r"addon_name ~ '\S'",
            name="addon_name_not_empty",
        ),
        CheckConstraint(
            f"addon_type IN ({sql_list(ADDON_TYPES)})",
            name="addon_type_valid",
        ),
        CheckConstraint(
            "price > 0",
            name="addon_price_positive",
        ),
        CheckConstraint(
            "currency ~ '^[A-Z]{3}$'",
            name="addon_currency_iso_format",
        ),
        CheckConstraint(
            "tokens_amount >= 0",
            name="addon_tokens_amount_non_negative",
        ),
        CheckConstraint(
            "accounts_amount >= 0",
            name="addon_accounts_amount_non_negative",
        ),
        CheckConstraint(
            f"channel_name IS NULL OR channel_name IN ({sql_list(ALLOWED_CHANNELS)})",
            name="addon_channel_name_allowed_values",
        ),
        CheckConstraint(
            f"feature_code IS NULL OR feature_code IN ({sql_list(ALLOWED_FEATURES)})",
            name="addon_feature_code_allowed_values",
        ),
        CheckConstraint(
            "(addon_type = 'tokens' AND tokens_amount > 0 AND accounts_amount = 0 "
            "AND channel_name IS NULL AND feature_code IS NULL) "
            "OR (addon_type = 'account' AND tokens_amount = 0 AND accounts_amount >= 1 "
            "AND channel_name IS NULL AND feature_code IS NULL) "
            "OR (addon_type = 'channel' AND tokens_amount = 0 AND accounts_amount >= 0 "
            "AND channel_name IS NOT NULL AND feature_code IS NULL) "
            "OR (addon_type = 'feature' AND tokens_amount = 0 AND accounts_amount = 0 "
            "AND channel_name IS NULL AND feature_code IS NOT NULL)",
            name="addon_type_payload_consistent",
        ),
        Index(
            "ix_addons_active_catalog",
            "addon_type",
            "price",
            postgresql_where=text("is_active = true"),
        ),
        Index(
            "uq_addons_active_channel_name",
            "channel_name",
            unique=True,
            postgresql_where=text("addon_type = 'channel' AND is_active = true"),
        ),
        Index(
            "uq_addons_active_feature_code",
            "feature_code",
            unique=True,
            postgresql_where=text("addon_type = 'feature' AND is_active = true"),
        ),
    )

    addon_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        server_default=text("gen_random_uuid()"),
        comment="Primary UUID identifier for the add-on item.",
    )

    addon_code: Mapped[str] = mapped_column(
        String(50),
        unique=True,
        nullable=False,
        comment=(
            "Unique lowercase slug code "
            "(e.g., 'tokens_100k', 'extra_account_1', 'channel_instagram', 'feature_order_tracking')."
        ),
    )

    addon_name: Mapped[str] = mapped_column(
        String(100),
        nullable=False,
        comment="Human-readable display name shown to tenants in the catalog.",
    )

    addon_type: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        comment="Add-on category; allowed values: 'tokens', 'account', 'channel', 'feature'.",
    )

    price: Mapped[Decimal] = mapped_column(
        Numeric(10, 2),
        nullable=False,
        comment="Monthly add-on price; must be strictly greater than 0.00.",
    )

    currency: Mapped[str] = mapped_column(
        String(3),
        default="EGP",
        server_default=text("'EGP'"),
        nullable=False,
        comment="3-letter uppercase ISO-4217 currency code; defaults to 'EGP'.",
    )

    tokens_amount: Mapped[int] = mapped_column(
        BigInteger,
        default=0,
        server_default=text("0"),
        nullable=False,
        comment="Extra token quota granted when addon_type is 'tokens' (> 0 for 'tokens', 0 otherwise).",
    )

    accounts_amount: Mapped[int] = mapped_column(
        Integer,
        default=0,
        server_default=text("0"),
        nullable=False,
        comment="Extra connected account slots granted (>= 1 for 'account', >= 0 for 'channel', 0 otherwise).",
    )

    channel_name: Mapped[Optional[str]] = mapped_column(
        String(30),
        nullable=True,
        comment="Platform unlocked when addon_type is 'channel'; allowed: 'whatsapp', 'instagram', 'messenger', or NULL.",
    )

    feature_code: Mapped[Optional[str]] = mapped_column(
        String(50),
        nullable=True,
        comment="Feature flag unlocked when addon_type is 'feature' (e.g., 'order_tracking'), or NULL.",
    )

    is_active: Mapped[bool] = mapped_column(
        Boolean,
        default=True,
        server_default=text("true"),
        nullable=False,
        comment="Controls whether the add-on is currently active and purchasable.",
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        comment="UTC timestamp when the add-on record was created.",
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
        comment="UTC timestamp when the add-on record was last updated.",
    )

    def __repr__(self) -> str:
        """Return a concise debug representation of the add-on item.

        Returns:
            str: Formatted summary of key add-on fields.
        """

        return (
            f"<Addon(addon_id={self.addon_id!s}, "
            f"addon_code={self.addon_code!r}, "
            f"addon_type={self.addon_type!r}, "
            f"price={self.price} {self.currency}, "
            f"tokens_amount={self.tokens_amount}, "
            f"accounts_amount={self.accounts_amount}, "
            f"channel_name={self.channel_name!r}, "
            f"feature_code={self.feature_code!r})>"
        )
    