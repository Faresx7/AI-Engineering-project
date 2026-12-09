"""Alembic asynchronous migration environment configuration.

Purpose and Overview:
    Configures Alembic to run offline and online schema migrations using
    SQLAlchemy 2.0 ``AsyncEngine`` with ``NullPool``, resolving and normalizing
    ``settings.DB_URL`` through ``src.db.session`` helpers.

Key Components:
    - ``_get_migration_database_url``: Resolves and normalizes ``settings.DB_URL``
      for ``asyncpg``.
    - ``run_migrations_offline``: Generates SQL migration scripts without opening
      a live database connection.
    - ``do_run_migrations``: Executes schema migrations synchronously over an
      adapted async database connection.
    - ``run_async_migrations`` / ``run_migrations_online``: Opens a ``NullPool``
      async engine and applies pending migrations against PostgreSQL.

Raises:
    RuntimeError: If ``settings.DB_URL`` is missing or empty.
    ValueError: If ``settings.DB_URL`` has an invalid format.
"""


# #############################################################################
# IMPORTS
# #############################################################################


from __future__ import annotations

import asyncio
from logging.config import fileConfig
import os
from pathlib import Path
import sys

from alembic import context
from sqlalchemy.engine import Connection

PROJECT_ROOT = Path(__file__).resolve().parents[1]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.db.base import Base  # noqa: E402
from src.db.session import (  # noqa: E402
    _normalize_async_database_url,
    _resolve_database_url,
    create_db_engine,
)
import src.db.tables  # noqa: E402, F401


# #############################################################################
# ALEMBIC CONFIGURATION & METADATA
# #############################################################################


config = context.config

if (config.config_file_name is not None
    and os.path.exists(config.config_file_name)
   ):
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


# #############################################################################
# MIGRATION HELPERS & RUNNERS
# #############################################################################


def _get_migration_database_url() -> str:
    """Resolve and normalize the database URL from application settings.

    Returns:
        str: Normalized ``postgresql+asyncpg://`` database URL.

    Raises:
        RuntimeError: If ``settings.DB_URL`` is missing or empty.
        ValueError: If ``settings.DB_URL`` is malformed.
    """

    raw_url = _resolve_database_url()

    return _normalize_async_database_url(raw_url)


def run_migrations_offline() -> None:
    """Run Alembic migrations in offline SQL-script generation mode.

    Returns:
        None.
    """

    database_url = _get_migration_database_url()

    context.configure(url=database_url,
                      target_metadata=target_metadata,
                      literal_binds=True,
                      dialect_opts={"paramstyle": "named"},
                      compare_type=True,
                      compare_server_default=True,
                     )

    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection: Connection) -> None:
    """Configure Alembic context on an active connection and run migrations.

    Args:
        connection (Connection): Synchronous SQLAlchemy connection adapter
            provided by ``AsyncConnection.run_sync``.

    Returns:
        None.
    """

    context.configure(connection=connection,
                      target_metadata=target_metadata,
                      compare_type=True,
                      compare_server_default=True,
                     )

    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    """Create a ``NullPool`` async engine and execute online migrations.

    Returns:
        None.
    """

    database_url = _get_migration_database_url()
    connectable = create_db_engine(database_url,
                                   use_null_pool=True,
                                   application_name="saas_chatbot_alembic",
                                  )

    try:
        async with connectable.connect() as connection:
            await connection.run_sync(do_run_migrations)

    finally:
        await connectable.dispose()


def run_migrations_online() -> None:
    """Run Alembic migrations in online mode against the target database.

    Returns:
        None.
    """

    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()

else:
    run_migrations_online()
    