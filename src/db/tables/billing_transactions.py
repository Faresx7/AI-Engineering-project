"""SQLAlchemy ORM table definition for tenant billing and purchase history.

Brief:
    Defines the ``billing_transactions`` PostgreSQL append-only ledger table
    recording plan subscriptions, renewals, upgrades, and add-on purchases
    with point-in-time price snapshots and payment-provider idempotency keys.

Columns:
    - ``transaction_id``: UUID primary key (client default ``uuid.uuid4``, server default ``gen_random_uuid()``).
    - ``user_id``: FK -> ``users.user_id`` (``ondelete="RESTRICT"``), NOT NULL,
      composite INDEX ``ix_billing_transactions_user_id_created_at``.
    - ``transaction_type``: String(30), NOT NULL, CHECK ``billing_transaction_type_valid``
      and ``billing_transaction_target_consistent``.
    - ``plan_id``: FK -> ``plans.plan_id`` (``ondelete="RESTRICT"``), NULLABLE.
    - ``addon_id``: FK -> ``addons.addon_id`` (``ondelete="RESTRICT"``), NULLABLE.
    - ``amount``: Numeric(10, 2), NOT NULL, CHECK ``billing_transaction_amount_non_negative``.
    - ``currency``: String(3), NOT NULL, default ``'EGP'``, CHECK ``billing_transaction_currency_iso_format``.
    - ``status``: String(20), NOT NULL, default ``'pending'``, CHECK ``billing_transaction_status_valid``.
    - ``payment_provider``: String(30), NOT NULL, CHECK ``billing_transaction_provider_format``.
    - ``provider_event_id``: String(255), NULLABLE, CHECK ``billing_transaction_provider_event_no_whitespace``,
      partial UNIQUE ``uq_billing_transactions_provider_event``.
    - ``period_start`` / ``period_end``: DateTime(timezone=True), NULLABLE,
      CHECK ``billing_transaction_period_valid``.
    - ``created_at`` / ``updated_at``: timezone-aware timestamps.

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
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Numeric,
    String,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from src.db.base import Base
from src.db.db_helpers import sql_list
from src.rag.constants import (
    TRANSACTION_STATUSES,
    TRANSACTION_TYPES,
)

if TYPE_CHECKING:
    from src.db.tables.addones import Addon
    from src.db.tables.plans import Plan
    from src.db.tables.users import User


# #############################################################################
# BILLING TRANSACTIONS TABLE DEFINITION
# #############################################################################


class BillingTransaction(Base):
    """ORM model representing a financial subscription or add-on transaction."""

    __tablename__ = "billing_transactions"

    __table_args__ = (
        CheckConstraint(
            f"transaction_type IN ({sql_list(TRANSACTION_TYPES)})",
            name="billing_transaction_type_valid",
        ),
        CheckConstraint(
            "(transaction_type = 'addon_purchase' AND addon_id IS NOT NULL AND plan_id IS NULL) "
            "OR (transaction_type <> 'addon_purchase' AND plan_id IS NOT NULL AND addon_id IS NULL)",
            name="billing_transaction_target_consistent",
        ),
        CheckConstraint(
            "amount >= 0",
            name="billing_transaction_amount_non_negative",
        ),
        CheckConstraint(
            "currency ~ '^[A-Z]{3}$'",
            name="billing_transaction_currency_iso_format",
        ),
        CheckConstraint(
            f"status IN ({sql_list(TRANSACTION_STATUSES)})",
            name="billing_transaction_status_valid",
        ),
        CheckConstraint(
            "payment_provider ~ '^[a-z0-9_]+$'",
            name="billing_transaction_provider_format",
        ),
        CheckConstraint(
            r"provider_event_id IS NULL OR provider_event_id ~ '^\S+$'",
            name="billing_transaction_provider_event_no_whitespace",
        ),
        CheckConstraint(
            "period_start IS NULL OR period_end IS NULL OR period_end > period_start",
            name="billing_transaction_period_valid",
        ),
        Index(
            "ix_billing_transactions_user_id_created_at",
            "user_id",
            "created_at",
        ),
        Index(
            "uq_billing_transactions_provider_event",
            "payment_provider",
            "provider_event_id",
            unique=True,
            postgresql_where=text("provider_event_id IS NOT NULL"),
        ),
    )

    transaction_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        server_default=text("gen_random_uuid()"),
        comment="Primary UUID identifier for the billing transaction.",
    )

    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("users.user_id", ondelete="RESTRICT"),
        nullable=False,
        comment="Foreign key referencing the paying SaaS tenant in users.",
    )

    transaction_type: Mapped[str] = mapped_column(
        String(30),
        nullable=False,
        comment="Category of purchase: 'plan_subscription', 'plan_renewal', 'plan_upgrade', or 'addon_purchase'.",
    )

    plan_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("plans.plan_id", ondelete="RESTRICT"),
        nullable=True,
        comment="Target base plan when transaction_type is a plan operation; NULL for add-ons.",
    )

    addon_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("addons.addon_id", ondelete="RESTRICT"),
        nullable=True,
        comment="Target add-on item when transaction_type is 'addon_purchase'; NULL for plans.",
    )

    amount: Mapped[Decimal] = mapped_column(
        Numeric(10, 2),
        nullable=False,
        comment="Point-in-time monetary amount charged for this transaction (>= 0.00).",
    )

    currency: Mapped[str] = mapped_column(
        String(3),
        default="EGP",
        server_default=text("'EGP'"),
        nullable=False,
        comment="3-letter uppercase ISO-4217 currency code; defaults to 'EGP'.",
    )

    status: Mapped[str] = mapped_column(
        String(20),
        default="pending",
        server_default=text("'pending'"),
        nullable=False,
        comment="Payment lifecycle state: 'pending', 'succeeded', 'failed', or 'refunded'.",
    )

    payment_provider: Mapped[str] = mapped_column(
        String(30),
        nullable=False,
        comment="Normalized payment gateway or settlement channel (e.g., 'stripe', 'paymob', 'manual').",
    )

    provider_event_id: Mapped[Optional[str]] = mapped_column(
        String(255),
        nullable=True,
        comment="External payment intent or webhook event ID used for idempotency.",
    )

    period_start: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="Optional UTC start timestamp of the billing cycle covered by this payment.",
    )

    period_end: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="Optional UTC end timestamp of the billing cycle covered by this payment.",
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        comment="UTC timestamp when the transaction record was created.",
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
        comment="UTC timestamp when the transaction record was last updated.",
    )

    user: Mapped["User"] = relationship(
        "User",
        back_populates="billing_transactions",
        lazy="raise_on_sql",
    )

    plan: Mapped[Optional["Plan"]] = relationship(
        "Plan",
        lazy="raise_on_sql",
    )

    addon: Mapped[Optional["Addon"]] = relationship(
        "Addon",
        lazy="raise_on_sql",
    )

    def __repr__(self) -> str:
        """Return a concise debug representation of the billing transaction.

        Returns:
            str: Formatted summary of key billing transaction fields.
        """

        return (
            f"<BillingTransaction(transaction_id={self.transaction_id!s}, "
            f"user_id={self.user_id!s}, "
            f"transaction_type={self.transaction_type!r}, "
            f"amount={self.amount} {self.currency}, "
            f"status={self.status!r})>"
        )
    