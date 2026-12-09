"""SQLAlchemy ORM table definition for customer orders captured by the bot.

Brief:
    Defines the ``orders`` PostgreSQL table storing structured purchase
    orders extracted during customer conversations, preserving financial
    records across channel or conversation deletions and indexing active
    fulfillment queues.

Columns:
    - ``order_id``: UUID primary key (client default ``uuid.uuid4``, server default ``gen_random_uuid()``).
    - ``user_id``: FK -> ``users.user_id`` (``ondelete="RESTRICT"``), NOT NULL.
      Composite UNIQUE ``uq_orders_user_id_order_number`` (with ``order_number``).
    - ``conversation_id``: FK -> ``conversations.conversation_id`` via composite FK
      ``fk_orders_user_conversation`` (``ondelete="SET NULL (conversation_id)"``),
      NULLABLE, INDEXED.
    - ``order_number``: String(32), NOT NULL, CHECK ``order_number_format``.
    - ``customer_name``: String(120), NOT NULL, CHECK ``order_customer_name_not_empty``.
    - ``customer_phone``: String(30), NOT NULL, CHECK ``order_customer_phone_valid_format``
      (local or international digits with optional leading ``+`` and single separators).
    - ``secondary_phone``: String(30), NULLABLE, CHECK ``order_secondary_phone_valid_format``
      and ``order_secondary_phone_distinct``.
    - ``shipping_address``: Text, NOT NULL, CHECK ``order_shipping_address_not_empty``.
    - ``items``: JSONB, NOT NULL, CHECK ``order_items_non_empty_array``
      (array with 1..``MAX_ORDER_ITEMS`` elements). Element structure is
      validated in the application layer.
    - ``total_amount``: Numeric(12, 2), NULLABLE, CHECK ``order_total_amount_non_negative``.
    - ``currency``: String(3), NOT NULL, default ``'EGP'``, CHECK ``order_currency_iso_format``.
    - ``status``: String(20), NOT NULL, default ``'pending'``, CHECK ``order_status_valid``,
      partial INDEX ``ix_orders_active_fulfillment``.
    - ``notes``: Text, NULLABLE, CHECK ``order_notes_not_blank``.
    - ``created_at`` / ``updated_at``: timezone-aware timestamps.

Raises:
    sqlalchemy.exc.IntegrityError: Raised by PostgreSQL when a CHECK / UNIQUE /
        FOREIGN KEY constraint is violated.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Optional

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from src.db.base import Base
from src.db.db_helpers import sql_list
from src.rag.constants import (
    ACTIVE_ORDER_STATUSES,
    MAX_ORDER_ITEMS,
    ORDER_STATUSES,
)

if TYPE_CHECKING:
    from src.db.tables.conversations import Conversation
    from src.db.tables.users import User


# #############################################################################
# ORDERS TABLE DEFINITION
# #############################################################################


class Order(Base):
    """ORM model representing a customer purchase order."""

    __tablename__ = "orders"

    __table_args__ = (
        ForeignKeyConstraint(
            ["user_id", "conversation_id"],
            ["conversations.user_id", "conversations.conversation_id"],
            ondelete="SET NULL (conversation_id)",
            name="fk_orders_user_conversation",
        ),
        UniqueConstraint(
            "user_id",
            "order_number",
            name="uq_orders_user_id_order_number",
        ),
        CheckConstraint(
            "order_number ~ '^[A-Za-z0-9][A-Za-z0-9_-]*$'",
            name="order_number_format",
        ),
        CheckConstraint(
            r"customer_name ~ '\S'",
            name="order_customer_name_not_empty",
        ),
        CheckConstraint(
            r"customer_phone ~ '^\+?[0-9]+([ -][0-9]+)*$' "
            "AND length(customer_phone) BETWEEN 7 AND 30",
            name="order_customer_phone_valid_format",
        ),
        CheckConstraint(
            r"secondary_phone IS NULL OR ("
            r"secondary_phone ~ '^\+?[0-9]+([ -][0-9]+)*$' "
            "AND length(secondary_phone) BETWEEN 7 AND 30)",
            name="order_secondary_phone_valid_format",
        ),
        CheckConstraint(
            "secondary_phone IS NULL OR secondary_phone <> customer_phone",
            name="order_secondary_phone_distinct",
        ),
        CheckConstraint(
            r"shipping_address ~ '\S'",
            name="order_shipping_address_not_empty",
        ),
        CheckConstraint(
            "jsonb_typeof(items) = 'array' "
            f"AND jsonb_array_length(items) BETWEEN 1 AND {MAX_ORDER_ITEMS}",
            name="order_items_non_empty_array",
        ),
        CheckConstraint(
            "total_amount IS NULL OR total_amount >= 0",
            name="order_total_amount_non_negative",
        ),
        CheckConstraint(
            "currency ~ '^[A-Z]{3}$'",
            name="order_currency_iso_format",
        ),
        CheckConstraint(
            f"status IN ({sql_list(ORDER_STATUSES)})",
            name="order_status_valid",
        ),
        CheckConstraint(
            r"notes IS NULL OR notes ~ '\S'",
            name="order_notes_not_blank",
        ),
        Index(
            "ix_orders_user_id_created_at",
            "user_id",
            "created_at",
        ),
        Index(
            "ix_orders_user_id_customer_phone",
            "user_id",
            "customer_phone",
        ),
        Index(
            "ix_orders_active_fulfillment",
            "user_id",
            "status",
            "created_at",
            postgresql_where=text(
                f"status IN ({sql_list(ACTIVE_ORDER_STATUSES)})"
            ),
        ),
    )

    order_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        server_default=text("gen_random_uuid()"),
        comment="Primary UUID identifier for the customer purchase order.",
    )

    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("users.user_id", ondelete="RESTRICT"),
        nullable=False,
        comment="Foreign key referencing the owning SaaS tenant in users; restricted on delete.",
    )

    conversation_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        UUID(as_uuid=True),
        index=True,
        nullable=True,
        comment="Optional foreign key to the originating conversation; set to NULL if deleted.",
    )

    order_number: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        comment="Unique per-tenant order reference (letters, digits, '_' and '-').",
    )

    customer_name: Mapped[str] = mapped_column(
        String(120),
        nullable=False,
        comment="Full name of the customer placing the order.",
    )

    customer_phone: Mapped[str] = mapped_column(
        String(30),
        nullable=False,
        comment="Primary customer phone number (local or international digits).",
    )

    secondary_phone: Mapped[Optional[str]] = mapped_column(
        String(30),
        nullable=True,
        comment="Optional secondary customer phone number; must differ from customer_phone.",
    )

    shipping_address: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        comment="Full shipping address for order delivery.",
    )

    items: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB,
        nullable=False,
        comment="JSONB array (1-100 elements) of ordered line-item objects.",
    )

    total_amount: Mapped[Optional[Decimal]] = mapped_column(
        Numeric(12, 2),
        nullable=True,
        comment="Optional total order price (>= 0.00); may remain NULL when unpriced.",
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
        comment="Fulfillment status; allowed: 'pending', 'confirmed', 'shipped', 'delivered', 'cancelled'.",
    )

    notes: Mapped[Optional[str]] = mapped_column(
        Text,
        nullable=True,
        comment="Optional delivery instructions or internal notes for the order.",
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        comment="UTC timestamp when the order was created.",
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
        comment="UTC timestamp when the order was last updated.",
    )

    user: Mapped["User"] = relationship(
        "User",
        back_populates="orders",
        lazy="raise_on_sql",
    )

    conversation: Mapped[Optional["Conversation"]] = relationship(
        "Conversation",
        back_populates="orders",
        primaryjoin="Conversation.conversation_id == Order.conversation_id",
        foreign_keys="[Order.conversation_id]",
        lazy="raise_on_sql",
    )

    def __repr__(self) -> str:
        """Return a concise debug representation without customer PII.

        Returns:
            str: Formatted summary of key order identifiers and status.
        """

        return (
            f"<Order(order_id={self.order_id!s}, "
            f"user_id={self.user_id!s}, "
            f"order_number={self.order_number!r}, "
            f"total_amount={self.total_amount} {self.currency}, "
            f"status={self.status!r})>"
        )
    