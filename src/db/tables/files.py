"""SQLAlchemy ORM table definition for tenant knowledge-base files.

Brief:
    Defines the ``files`` PostgreSQL table storing uploaded document metadata,
    SHA-256 deduplication fingerprints, and asynchronous Celery ingestion
    statuses mapped to Qdrant ``doc_id`` payloads.

Columns:
    - ``file_id``: UUID primary key; maps directly to ``doc_id`` in Qdrant.
    - ``user_id``: FK -> ``users.user_id`` (``ondelete="CASCADE"``), NOT NULL.
      Composite UNIQUE ``uq_files_user_id_content_hash`` (with ``content_hash``),
      composite INDEX ``ix_files_user_id_created_at`` (with ``created_at``).
    - ``file_name``: String(255), NOT NULL, CHECK ``file_name_not_empty`` and
      ``file_name_no_path_separators`` (no ``/`` or ``\\``).
    - ``file_size_byte``: BigInteger, NOT NULL, CHECK ``file_size_byte_positive`` (> 0).
    - ``file_type``: String(20), NOT NULL, CHECK ``file_type_normalized``
      (lowercase alphanumeric only, no dot, no whitespace).
    - ``content_hash``: String(64), NOT NULL, CHECK ``content_hash_valid_sha256``.
    - ``ingestion_status``: String(20), NOT NULL, default ``'PENDING'``,
      CHECK ``ingestion_status_valid``, partial INDEX ``ix_files_active_ingestion``.
    - ``chunks_count``: Integer, NOT NULL, default 0, CHECK ``chunks_count_non_negative``.
    - ``error_message``: Text, NULLABLE.
    - ``created_at`` / ``updated_at``: timezone-aware timestamps.

State rules (all enforced by CHECK constraints):
    - ``PENDING``     -> ``chunks_count = 0`` and ``error_message IS NULL``
                         (a re-ingestion must reset both before re-queueing).
    - ``PROCESSING``  -> ``error_message IS NULL``.
    - ``INDEXED``     -> ``chunks_count > 0`` and ``error_message IS NULL``.
    - ``FAILED``      -> ``error_message`` is non-blank.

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
    Index,
    Integer,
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
from src.rag.constants import (
    ACTIVE_INGESTION_STATUSES,
    INGESTION_STATUSES,
)

if TYPE_CHECKING:
    from src.db.tables.users import User


# #############################################################################
# FILES TABLE DEFINITION
# #############################################################################


class File(Base):
    """ORM model representing an uploaded knowledge-base document."""

    __tablename__ = "files"

    __table_args__ = (
        UniqueConstraint(
            "user_id",
            "content_hash",
            name="uq_files_user_id_content_hash",
        ),
        CheckConstraint(
            r"file_name ~ '\S'",
            name="file_name_not_empty",
        ),
        CheckConstraint(
            r"file_name !~ '[/\\]'",
            name="file_name_no_path_separators",
        ),
        CheckConstraint(
            "file_size_byte > 0",
            name="file_size_byte_positive",
        ),
        CheckConstraint(
            "file_type ~ '^[a-z0-9]{1,20}$'",
            name="file_type_normalized",
        ),
        CheckConstraint(
            "content_hash ~ '^[0-9a-f]{64}$'",
            name="content_hash_valid_sha256",
        ),
        CheckConstraint(
            f"ingestion_status IN ({sql_list(INGESTION_STATUSES)})",
            name="ingestion_status_valid",
        ),
        CheckConstraint(
            "chunks_count >= 0",
            name="chunks_count_non_negative",
        ),
        CheckConstraint(
            "ingestion_status <> 'INDEXED' OR chunks_count > 0",
            name="file_indexed_requires_chunks",
        ),
        CheckConstraint(
            "ingestion_status <> 'PENDING' OR chunks_count = 0",
            name="file_pending_has_no_chunks",
        ),
        CheckConstraint(
            "(ingestion_status = 'FAILED' "
            r"AND error_message IS NOT NULL AND error_message ~ '\S') "
            "OR (ingestion_status <> 'FAILED' AND error_message IS NULL)",
            name="file_error_message_matches_status",
        ),
        Index(
            "ix_files_user_id_created_at",
            "user_id",
            "created_at",
        ),
        Index(
            "ix_files_active_ingestion",
            "ingestion_status",
            "updated_at",
            postgresql_where=text(
                f"ingestion_status IN ({sql_list(ACTIVE_INGESTION_STATUSES)})"
            ),
        ),
    )

    file_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
        server_default=text("gen_random_uuid()"),
        comment="Primary UUID identifier for the uploaded file; maps to doc_id in Qdrant.",
    )

    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("users.user_id", ondelete="CASCADE"),
        nullable=False,
        comment="Foreign key referencing the owning SaaS tenant in users.",
    )

    file_name: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
        comment="Sanitized original filename displayed to the user (no path separators).",
    )

    file_size_byte: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        comment="Uploaded file size in bytes; must be strictly positive (> 0).",
    )

    file_type: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        comment="Lowercase alphanumeric file extension without leading dot (e.g., 'pdf', 'docx').",
    )

    content_hash: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        comment="Lowercase 64-character SHA-256 hex digest used for per-user deduplication.",
    )

    ingestion_status: Mapped[str] = mapped_column(
        String(20),
        default="PENDING",
        server_default=text("'PENDING'"),
        nullable=False,
        comment="Celery ingestion state; allowed: 'PENDING', 'PROCESSING', 'INDEXED', 'FAILED'.",
    )

    chunks_count: Mapped[int] = mapped_column(
        Integer,
        default=0,
        server_default=text("0"),
        nullable=False,
        comment="Number of vector chunks indexed in Qdrant (0 when PENDING, > 0 when INDEXED).",
    )

    error_message: Mapped[Optional[str]] = mapped_column(
        Text,
        nullable=True,
        comment="Failure reason; required (non-blank) when FAILED, NULL otherwise.",
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        comment="UTC timestamp when the file record was created.",
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
        comment="UTC timestamp when the file metadata or ingestion status was last updated.",
    )

    user: Mapped["User"] = relationship(
        "User",
        back_populates="files",
        lazy="raise_on_sql",
    )

    def __repr__(self) -> str:
        """Return a concise debug representation of the file record.

        Returns:
            str: Formatted summary of key file identifiers and status.
        """

        return (
            f"<File(file_id={self.file_id!s}, "
            f"user_id={self.user_id!s}, "
            f"file_name={self.file_name!r}, "
            f"file_size_byte={self.file_size_byte}, "
            f"ingestion_status={self.ingestion_status!r}, "
            f"updated_at={self.updated_at!s})>"
        )
    