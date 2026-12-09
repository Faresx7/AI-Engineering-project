"""SQLAlchemy declarative base class and PostgreSQL metadata conventions.

Purpose and Overview:
    Defines the shared ``Base`` declarative ORM class inherited by all
    database models across the platform, along with deterministic PostgreSQL
    constraint and index naming conventions and default type mappings.

Key Components:
- ``NAMING_CONVENTION``: Immutable naming templates for primary keys, foreign
      keys, unique constraints, check constraints, and indexes to ensure
      reliable Alembic autogenerate migrations.
- ``DATABASE_METADATA``: Shared SQLAlchemy ``MetaData`` registry bound to the
      naming convention.
- ``Base``: Async-enabled ``DeclarativeBase`` subclass configuring timezone-aware
      timestamps and binary ``JSONB`` defaults for Python ``dict`` annotations.

Value:
    Prevents anonymous database constraints, avoids composite index/unique/
    foreign-key name collisions by including every involved column (not just
    the first) in generated names, and supports safe asynchronous attribute
    loading.

Known limitation (not actively mitigated here):
    Generated names are not length-capped. PostgreSQL silently truncates
    identifiers over 63 bytes; with sufficiently long table/column names,
    two distinct generated names could theoretically collide after
    truncation. Low risk while table/column names stay reasonably short —
    revisit with a hash-suffixed naming convention if this ever becomes a
    real constraint in practice.

Raises:
    KeyError: Raised at mapper configuration time if a ``CheckConstraint`` is
        declared without an explicit ``name`` attribute — the ``ck``
        convention below only qualifies that name with the table name, it
        does not auto-derive one from column names the way ``pk``/``fk``/
        ``uq``/``ix`` do.
"""
from __future__ import annotations

from datetime import datetime
from types import MappingProxyType
from typing import Any, Final

from sqlalchemy import DateTime, MetaData
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncAttrs
from sqlalchemy.orm import DeclarativeBase


# #############################################################################
# DATABASE NAMING CONVENTIONS & METADATA
# #############################################################################


NAMING_CONVENTION: Final[MappingProxyType[str, str]] = MappingProxyType({
    "ix": "ix_%(table_name)s_%(column_0_N_name)s",
    "uq": "uq_%(table_name)s_%(column_0_N_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_N_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
})

DATABASE_METADATA: Final[MetaData] = MetaData(naming_convention=dict(NAMING_CONVENTION))


# #############################################################################
# DECLARATIVE BASE MODEL
# #############################################################################


class Base(AsyncAttrs, DeclarativeBase):
    """Base declarative ORM class inherited by all database table models."""

    metadata = DATABASE_METADATA

    type_annotation_map = {
        datetime: DateTime(timezone=True),
        dict[str, Any]: JSONB,
    }