"""SQLAlchemy ORM table definition for customer conversation threads.

Brief:
    Defines the ``conversations`` PostgreSQL table tracking one conversation
    thread per customer per messaging channel, including bot vs. human-handover
    state, cumulative token usage, and order linkage (without storing raw
    message transcripts).

    NOTE: ``uq_conversations_channel_customer`` allows exactly ONE row per
    (channel, customer). A customer who returns after ``'closed'`` is served
    by re-opening the same row (``closed`` -> ``bot``), so ``total_tokens``
    accumulates over the customer's whole lifetime on that channel.

Columns:
    - ``conversation_id``: UUID primary key (client default ``uuid.uuid4``, server default ``gen_random_uuid()``).
    - ``user_id``: FK -> ``users.user_id`` (``ondelete="CASCADE"``), NOT NULL,
      composite UNIQUE ``uq_conversations_user_id_conversation_id`` (with ``conversation_id``),
      composite INDEX ``ix_conversations_user_id_last_message_at``,
      partial INDEX ``ix_conversations_active_handovers``.
    - ``channel_id``: FK -> ``channels.channel_id`` via composite FK
      ``fk_conversations_user_channel`` (``ondelete="CASCADE"``), NOT NULL,
      COMPOSITE UNIQUE ``uq_conversations_channel_customer`` (with ``customer_external_id``).
    - ``customer_external_id``: String(100), NOT NULL, CHECK ``customer_external_id_no_whitespace``.
    - ``customer_name``: String(120), NULLABLE, CHECK ``customer_name_not_blank``.
    - ``status``: String(20), NOT NULL, default ``'bot'``, CHECK ``conversation_status_valid``
      and ``handover_timestamp_consistent``.
    - ``handover_requested_at``: DateTime(timezone=True), NULLABLE.
      - ``status = 'handover'`` -> NOT NULL
      - ``status = 'bot'``      -> NULL (must be cleared when control returns to the bot)
      - ``status = 'closed'``   -> either
    - ``total_tokens``: BigInteger, NOT NULL, default 0, CHECK non-negative.
    - ``last_message_at``: DateTime(timezone=True), NOT NULL, server default ``func.now()``.
    - ``created_at`` / ``updated_at``: timezone-aware timestamps.

Raises:
    sqlalchemy.exc.IntegrityError: Raised by PostgreSQL when a CHECK / UNIQUE /
        FOREIGN KEY constraint is violated.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Optional

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from src.db.base import Base
from src.db.db_helpers import sql_list
from src.rag.constants import CONVERSATION_STATUSES

if TYPE_CHECKING:
    from src.db.tables.channels import Channel
    from src.db.tables.orders import Order
    from src.db.tables.users import User


# #############################################################################
# CONVERSATIONS TABLE DEFINITION
# #############################################################################


class Conversation(Base):
    """ORM model representing a customer conversation thread on a channel."""

    __tablename__ = "conversations"

    __table_args__ = (
        ForeignKeyConstraint(
            ["user_id", "channel_id"],
            ["channels.user_id", "channels.channel_id"],
            ondelete="CASCADE",
            name="fk_conversations_user_channel",
        ),
        UniqueConstraint(
            "user_id",
            "conversation_id",
            name="uq_conversations_user_id_conversation_id",
        ),
        UniqueConstraint(
            "channel_id",
            "customer_external_id",
            name="uq_conversations_channel_customer",
        ),
        CheckConstraint(
            r"customer_external_id ~ '^\S+$'",
            name="customer_external_id_no_whitespace",
        ),
        CheckConstraint(
            r"customer_name IS NULL OR customer_name ~ '\S'",
            name="customer_name_not_blank",
        ),
        CheckConstraint(
            f"status IN ({sql_list(CONVERSATION_STATUSES)})",
            name="conversation_status_valid",
        ),
        CheckConstraint(
            "(status = 'handover' AND handover_requested_at IS NOT NULL) "
            "OR (status = 'bot' AND handover_requested_at IS NULL) "
            "OR status = 'closed'",
            name="handover_timestamp_consistent",
        ),
        CheckConstraint(
            "total_tokens >= 0",
            name="conversation_total_tokens_non_negative",
        ),
        Index(
            "ix_conversations_user_id_last_message_at",
            "user_id",
            "last_message_at",
        ),
        Index(
            "ix_conversations_active_handovers",
            "user_id",
            "handover_requested_at",
            postgresql_where=text("status = 'handover'"),
        ),
    )

    conversation_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        server_default=text("gen_random_uuid()"),
        comment="Primary UUID identifier for the customer conversation thread.",
    )

    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("users.user_id", ondelete="CASCADE"),
        nullable=False,
        comment="Foreign key referencing the owning SaaS tenant in users.",
    )

    channel_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        nullable=False,
        comment="Foreign key referencing the connected messaging channel in channels.",
    )

    customer_external_id: Mapped[str] = mapped_column(
        String(100),
        nullable=False,
        comment="External customer ID on the messaging platform (no whitespace; e.g., PSID or wa_id).",
    )

    customer_name: Mapped[Optional[str]] = mapped_column(
        String(120),
        nullable=True,
        comment="Optional display name of the end customer.",
    )

    status: Mapped[str] = mapped_column(
        String(20),
        default="bot",
        server_default=text("'bot'"),
        nullable=False,
        comment="Current handling mode; allowed: 'bot', 'handover', 'closed'.",
    )

    handover_requested_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="UTC time human handover was requested; required when 'handover', NULL when 'bot'.",
    )

    total_tokens: Mapped[int] = mapped_column(
        BigInteger,
        default=0,
        server_default=text("0"),
        nullable=False,
        comment="Cumulative LLM token count consumed in this conversation (>= 0).",
    )

    last_message_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        comment="UTC timestamp of the latest message activity in this conversation.",
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        comment="UTC timestamp when the conversation was created.",
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
        comment="UTC timestamp when the conversation record was last updated.",
    )

    user: Mapped["User"] = relationship(
        "User",
        back_populates="conversations",
        lazy="raise_on_sql",
    )

    channel: Mapped["Channel"] = relationship(
        "Channel",
        back_populates="conversations",
        primaryjoin="Channel.channel_id == Conversation.channel_id",
        foreign_keys="[Conversation.channel_id]",
        lazy="raise_on_sql",
    )

    orders: Mapped[list["Order"]] = relationship(
        "Order",
        back_populates="conversation",
        primaryjoin="Conversation.conversation_id == Order.conversation_id",
        foreign_keys="[Order.conversation_id]",
        passive_deletes=True,
        lazy="raise_on_sql",
    )

    def __repr__(self) -> str:
        """Return a concise debug representation without customer PII.

        Returns:
            str: Formatted summary of key conversation identifiers and status.
        """

        return (
            f"<Conversation(conversation_id={self.conversation_id!s}, "
            f"user_id={self.user_id!s}, "
            f"channel_id={self.channel_id!s}, "
            f"status={self.status!r})>"
        )
    