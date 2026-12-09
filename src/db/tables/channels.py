"""SQLAlchemy ORM table definition for connected messaging channels.

Brief:
    Defines the ``channels`` PostgreSQL table linking SaaS business users to
    their external Meta messaging accounts (WhatsApp Business, Instagram
    Direct, and Facebook Messenger) for webhook routing and encrypted token
    storage.

Columns:
    - ``channel_id``: UUID primary key (client default ``uuid.uuid4``, server default ``gen_random_uuid()``).
    - ``user_id``: FK -> ``users.user_id`` (``ondelete="CASCADE"``), NOT NULL, INDEXED.
      Composite UNIQUE ``uq_channels_user_id_channel_id`` (with ``channel_id``) exists only
      as the target of the composite FK from ``conversations`` (tenant-isolation guarantee).
    - ``platform``: String(30), NOT NULL, subset of ``ALLOWED_CHANNELS``,
      COMPOSITE UNIQUE ``uq_channels_platform_external_account_id`` (with ``external_account_id``).
    - ``external_account_id``: String(255), NOT NULL, CHECK ``external_account_id_no_whitespace``.
    - ``display_name``: String(120), NULLABLE, CHECK ``display_name_not_blank``.
    - ``encrypted_access_token``: Text, NOT NULL, CHECK ``encrypted_access_token_not_empty``
      and ``encrypted_access_token_not_plaintext``.
    - ``token_expires_at``: DateTime(timezone=True), NULLABLE, partial INDEX
      ``ix_channels_expiring_tokens``.
    - ``is_active``: Boolean, NOT NULL, default true.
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
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from src.db.base import Base
from src.db.db_helpers import sql_list
from src.rag.constants import ALLOWED_CHANNELS

if TYPE_CHECKING:
    from src.db.tables.conversations import Conversation
    from src.db.tables.users import User


# #############################################################################
# CHANNELS TABLE DEFINITION
# #############################################################################


class Channel(Base):
    """ORM model representing a connected Meta messaging channel."""

    __tablename__ = "channels"

    __table_args__ = (
        UniqueConstraint(
            "platform",
            "external_account_id",
            name="uq_channels_platform_external_account_id",
        ),
        UniqueConstraint(
            "user_id",
            "channel_id",
            name="uq_channels_user_id_channel_id",
        ),
        CheckConstraint(
            f"platform IN ({sql_list(ALLOWED_CHANNELS)})",
            name="channel_platform_valid",
        ),
        CheckConstraint(
            r"external_account_id ~ '^\S+$'",
            name="external_account_id_no_whitespace",
        ),
        CheckConstraint(
            r"display_name IS NULL OR display_name ~ '\S'",
            name="display_name_not_blank",
        ),
        CheckConstraint(
            r"encrypted_access_token ~ '\S'",
            name="encrypted_access_token_not_empty",
        ),
        CheckConstraint(
            r"encrypted_access_token !~ '^\s*(EAA|IGQ|THQ)'",
            name="encrypted_access_token_not_plaintext",
        ),
        Index(
            "ix_channels_expiring_tokens",
            "token_expires_at",
            postgresql_where=text("token_expires_at IS NOT NULL AND is_active = true"),
        ),
    )

    channel_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        server_default=text("gen_random_uuid()"),
        comment="Primary UUID identifier for the connected messaging channel.",
    )

    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("users.user_id", ondelete="CASCADE"),
        index=True,
        nullable=False,
        comment="Foreign key referencing the owning SaaS tenant in users.",
    )

    platform: Mapped[str] = mapped_column(
        String(30),
        nullable=False,
        comment="Normalized messaging platform name; allowed: 'whatsapp', 'instagram', 'messenger'.",
    )

    external_account_id: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
        comment="External platform account, page, or phone ID used for webhook routing (no whitespace).",
    )

    display_name: Mapped[Optional[str]] = mapped_column(
        String(120),
        nullable=True,
        comment="Optional human-readable account or page display name.",
    )

    encrypted_access_token: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        comment="Encrypted Meta Graph API access token; never stored in plaintext.",
    )

    token_expires_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="Optional UTC expiration timestamp for the Graph API access token (NULL = non-expiring).",
    )

    is_active: Mapped[bool] = mapped_column(
        Boolean,
        default=True,
        server_default=text("true"),
        nullable=False,
        comment="Controls whether the channel is active and processing incoming webhooks.",
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        comment="UTC timestamp when the channel connection was created.",
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
        comment="UTC timestamp when the channel record was last updated.",
    )

    user: Mapped["User"] = relationship(
        "User",
        back_populates="channels",
        lazy="raise_on_sql",
    )

    conversations: Mapped[list["Conversation"]] = relationship(
        "Conversation",
        back_populates="channel",
        primaryjoin="Channel.channel_id == Conversation.channel_id",
        foreign_keys="[Conversation.channel_id]",
        cascade="all, delete-orphan",
        passive_deletes=True,
        lazy="raise_on_sql",
    )

    def __repr__(self) -> str:
        """Return a concise debug representation without exposing tokens.

        Returns:
            str: Formatted summary of key channel identifiers and status.
        """

        return (
            f"<Channel(channel_id={self.channel_id!s}, "
            f"user_id={self.user_id!s}, "
            f"platform={self.platform!r}, "
            f"external_account_id={self.external_account_id!r}, "
            f"is_active={self.is_active})>"
        )
    