"""Asynchronous PostgreSQL engine and session management for FastAPI and workers.

Purpose and Overview:
    Configures SQLAlchemy 2.0 asynchronous engines using the ``asyncpg``
    driver, connection pool limits, client and server timeouts, fork-safe
    singleton accessors, FastAPI request dependencies, transactional context
    managers, and startup and shutdown lifecycle hooks.

Key Components:
    - ``create_db_engine``: Builds pooled ``AsyncEngine`` instances for FastAPI
      or ``NullPool`` engines for isolated event loops such as Celery workers.
    - ``get_engine`` / ``get_session_factory``: Fork-safe, event-loop-checked
      singleton accessors for the FastAPI pooled engine.
    - ``get_worker_engine`` / ``get_worker_session_factory``: Fork-safe
      singleton accessors backed by ``NullPool`` for Celery worker tasks.
    - ``get_db_session``: FastAPI dependency yielding an ``AsyncSession`` that
      commits on clean exit and rolls back on any ``BaseException``.
    - ``db_session_scope``: Transactional async context manager with commit and
      rollback handling for workers and standalone operations.
    - ``init_db`` / ``dispose_db_engine``: Startup database connectivity probe
      and connection pool shutdown hooks.

Raises:
    RuntimeError: If ``settings.DB_URL`` is missing or empty, if the FastAPI
        engine or session factory is accessed from a mismatched event loop,
        or if the startup probe query returns an unexpected result.
    ValueError: If a database URL or pool/timeout setting is invalid.
    TypeError: If ``create_session_factory`` or ``db_session_scope`` receives
        an invalid engine or session factory object.
"""


# #############################################################################
# IMPORTS
# #############################################################################


from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
import logging
import os
from threading import RLock
from typing import Any, Final, Optional
from urllib.parse import urlsplit

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from src.rag.constants import (
    DEFAULT_API_APPLICATION_NAME,
    DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_MAX_POOL_OVERFLOW,
    DEFAULT_POOL_RECYCLE,
    DEFAULT_POOL_SIZE,
    DEFAULT_POOL_TIMEOUT,
    DEFAULT_STATEMENT_TIMEOUT_MS,
    DEFAULT_WORKER_APPLICATION_NAME,
)


# #############################################################################
# CONSTANTS & CONFIGURATION
# #############################################################################


logger = logging.getLogger(__name__)

# #############################################################################
# FORK-SAFE SINGLETON STATE & HOOKS
# #############################################################################


_singleton_lock: RLock = RLock()

_engine: Optional[AsyncEngine] = None
_engine_loop_id: Optional[int] = None
_session_factory: Optional[async_sessionmaker[AsyncSession]] = None

_worker_engine: Optional[AsyncEngine] = None
_worker_session_factory: Optional[async_sessionmaker[AsyncSession]] = None

_at_fork_registered: bool = False


def _reset_singletons_after_fork() -> None:
    """Reset singleton engines, factories, and lock state in child processes.

    Returns:
        None.
    """

    global _singleton_lock
    global _engine
    global _engine_loop_id
    global _session_factory
    global _worker_engine
    global _worker_session_factory

    _singleton_lock = RLock()
    _engine = None
    _engine_loop_id = None
    _session_factory = None
    _worker_engine = None
    _worker_session_factory = None


def _acquire_singleton_lock_before_fork() -> None:
    """Acquire the current module singleton lock before ``os.fork()``.

    Returns:
        None.
    """

    _singleton_lock.acquire()


def _release_singleton_lock_after_fork() -> None:
    """Release the current module singleton lock in the parent after fork.

    Returns:
        None.
    """

    _singleton_lock.release()


_register_at_fork = getattr(os, "register_at_fork", None)

if (callable(_register_at_fork)
    and not _at_fork_registered
   ):
    _register_at_fork(before=_acquire_singleton_lock_before_fork,
                      after_in_parent=_release_singleton_lock_after_fork,
                      after_in_child=_reset_singletons_after_fork,
                     )
    _at_fork_registered = True


# #############################################################################
# URL RESOLUTION & NORMALIZATION HELPERS
# #############################################################################


def _resolve_database_url() -> str:
    """Read and validate the database connection URL from application settings.

    Returns:
        str: Stripped database connection URL from ``settings.DB_URL``.

    Raises:
        RuntimeError: If ``settings.DB_URL`` is ``None`` or blank.
    """

    from src.core.config import settings

    raw_url = getattr(settings, "DB_URL", None)

    if raw_url is None:
        raise RuntimeError("settings.DB_URL must not be None or empty.")

    cleaned_url = str(raw_url).strip()

    if not cleaned_url:
        raise RuntimeError("settings.DB_URL must not be empty.")

    return cleaned_url


def _normalize_async_database_url(database_url: str) -> str:
    """Normalize PostgreSQL connection URLs for the ``asyncpg`` driver.

    Args:
        database_url (str): Raw database connection URL.

    Returns:
        str: Normalized connection URL using ``postgresql+asyncpg://`` and
            ``ssl`` query parameters when targeting PostgreSQL.

    Raises:
        ValueError: If ``database_url`` is empty, malformed, or missing host
            and database target details.
    """

    if (not isinstance(database_url, str)
        or not database_url.strip()
       ):
        raise ValueError("database_url must be a non-empty string.")

    cleaned_url = database_url.strip()
    lower_url = cleaned_url.lower()
    legacy_prefixes = (
        "postgres://",
        "postgres+asyncpg://",
        "postgresql://",
        "postgresql+psycopg2://",
        "postgresql+psycopg://",
        "postgresql+pg8000://",
    )

    for prefix in legacy_prefixes:
        if lower_url.startswith(prefix):
            cleaned_url = "postgresql+asyncpg://" + cleaned_url[len(prefix) :]
            logger.debug("DB_URL_SCHEME_NORMALIZED | target_scheme=postgresql+asyncpg")
            break

    if not cleaned_url.lower().startswith("postgresql+asyncpg://"):
        return cleaned_url

    cleaned_url = "postgresql+asyncpg://" + cleaned_url[len("postgresql+asyncpg://") :]

    try:
        parsed = urlsplit(cleaned_url)
        hostname = parsed.hostname

    except ValueError as exc:
        raise ValueError(
            "database_url has an invalid format or unencoded special characters."
        ) from exc

    if (not hostname
        or not parsed.path.strip("/")
       ):
        raise ValueError("database_url must include both hostname and database name.")

    if parsed.query:
        raw_params = parsed.query.split("&")
        has_ssl = any(param.lower().startswith("ssl=") for param in raw_params)
        fixed_params: list[str] = []
        sslmode_updated = False

        for param in raw_params:
            if param.lower().startswith("sslmode="):
                mode_value = param.split("=", 1)[1].strip().lower()

                if (mode_value
                    and not has_ssl
                   ):
                    mapped_ssl = "false" if mode_value == "disable" else mode_value

                    fixed_params.append(f"ssl={mapped_ssl}")
                    sslmode_updated = True

            else:
                fixed_params.append(param)

        if sslmode_updated:
            base_url = cleaned_url.split("?", 1)[0]
            query_part = "&".join(fixed_params)
            cleaned_url = f"{base_url}?{query_part}" if query_part else base_url

            logger.debug("DB_URL_SSLMODE_CONVERTED | param=sslmode target=ssl")

    return cleaned_url


def _build_connect_args(normalized_url: str,
                        application_name: str,
                        statement_timeout_ms: int,
                        connect_timeout: int,
                       ) -> dict[str, Any]:
    """Build driver-specific timeout and server settings for ``asyncpg``.

    Args:
        normalized_url (str): Normalized SQLAlchemy async database URL.
        application_name (str): Client identifier shown in pg_stat_activity.
        statement_timeout_ms (int): Server-side query timeout in milliseconds.
        connect_timeout (int): TCP connection establishment timeout in seconds.

    Returns:
        dict[str, Any]: Connection arguments dictionary for
            ``create_async_engine``, or an empty dict for non-``asyncpg`` URLs.

    Raises:
        ValueError: If ``application_name`` is blank or timeout arguments are
            booleans or outside valid ranges.
    """

    if (not isinstance(application_name, str)
        or not application_name.strip()
       ):
        raise ValueError("application_name must be a non-empty string.")

    if (isinstance(connect_timeout, bool)
        or connect_timeout <= 0
       ):
        raise ValueError("connect_timeout must be a positive integer.")

    if (isinstance(statement_timeout_ms, bool)
        or statement_timeout_ms < 1000
       ):
        raise ValueError("statement_timeout_ms must be an integer >= 1000 ms.")

    cleaned_url = normalized_url.strip().lower()

    if not cleaned_url.startswith("postgresql+asyncpg://"):
        logger.warning("DB_CONNECT_ARGS_SKIPPED | reason=non_asyncpg_url action=return_empty")

        return {}

    safe_app_name = " ".join(application_name.split())[:63]
    command_timeout_sec = max((statement_timeout_ms / 1000.0) + 5.0, 5.0)

    return {
        "timeout": connect_timeout,
        "command_timeout": command_timeout_sec,
        "server_settings": {
            "application_name": safe_app_name,
            "statement_timeout": str(statement_timeout_ms),
            "timezone": "UTC",
        },
    }


# #############################################################################
# ENGINE & SESSION FACTORY BUILDERS
# #############################################################################


def create_db_engine(database_url: str,
                     *,
                     echo: bool = False,
                     pool_size: int = int(DEFAULT_POOL_SIZE),
                     max_overflow: int = int(DEFAULT_MAX_POOL_OVERFLOW),
                     pool_timeout: int = int(DEFAULT_POOL_TIMEOUT),
                     pool_recycle: int = int(DEFAULT_POOL_RECYCLE),
                     connect_timeout: int = int(DEFAULT_CONNECT_TIMEOUT),
                     statement_timeout_ms: int = int(DEFAULT_STATEMENT_TIMEOUT_MS),
                     application_name: Optional[str] = None,
                     use_null_pool: bool = False,
                    ) -> AsyncEngine:
    """Create a configured SQLAlchemy ``AsyncEngine`` instance.

    Args:
        database_url (str): Database connection URL.
        echo (bool): Whether to log all generated SQL statements.
        pool_size (int): Number of persistent connections kept in the pool.
        max_overflow (int): Maximum temporary connections above ``pool_size``.
        pool_timeout (int): Seconds to wait for a free connection before failing.
        pool_recycle (int): Seconds before recycling an active connection.
        connect_timeout (int): Seconds allowed for initial TCP/SSL handshake.
        statement_timeout_ms (int): PostgreSQL statement timeout in milliseconds.
        application_name (Optional[str]): Application identifier reported to
            PostgreSQL; defaults based on ``use_null_pool`` when omitted.
        use_null_pool (bool): Disable connection pooling for isolated event
            loops such as Celery workers.

    Returns:
        AsyncEngine: Configured asynchronous SQLAlchemy engine.

    Raises:
        ValueError: If ``database_url`` is invalid or pool/timeout settings are
            booleans or outside valid ranges.
    """

    if not isinstance(echo, bool):
        raise ValueError("echo must be a boolean.")

    if not isinstance(use_null_pool, bool):
        raise ValueError("use_null_pool must be a boolean.")

    if (isinstance(pool_size, bool)
        or pool_size < 1
       ):
        raise ValueError("pool_size must be an integer >= 1.")

    if (isinstance(max_overflow, bool)
        or max_overflow < 0
       ):
        raise ValueError("max_overflow must be a non-negative integer.")

    if (isinstance(pool_timeout, bool)
        or pool_timeout <= 0
       ):
        raise ValueError("pool_timeout must be a positive integer.")

    if (isinstance(pool_recycle, bool)
        or pool_recycle < 0
       ):
        raise ValueError("pool_recycle must be a non-negative integer.")

    if (isinstance(connect_timeout, bool)
        or connect_timeout <= 0
       ):
        raise ValueError("connect_timeout must be a positive integer.")

    if (isinstance(statement_timeout_ms, bool)
        or statement_timeout_ms < 1000
       ):
        raise ValueError("statement_timeout_ms must be an integer >= 1000 ms.")

    resolved_app_name = application_name or (
        DEFAULT_WORKER_APPLICATION_NAME
        if use_null_pool
        else DEFAULT_API_APPLICATION_NAME
    )
    normalized_url = _normalize_async_database_url(database_url)
    connect_args = _build_connect_args(normalized_url=normalized_url,
                                       application_name=resolved_app_name,
                                       statement_timeout_ms=statement_timeout_ms,
                                       connect_timeout=connect_timeout,
                                      )

    if use_null_pool:
        logger.info("DB_ENGINE_CREATING | pool_type=NullPool application_name=%r",
                    resolved_app_name,
                   )

        return create_async_engine(normalized_url,
                                   echo=echo,
                                   poolclass=NullPool,
                                   connect_args=connect_args,
                                  )

    if normalized_url.startswith("sqlite"):
        logger.info("DB_ENGINE_CREATING | pool_type=SQLitePool application_name=%r",
                    resolved_app_name,
                   )

        return create_async_engine(normalized_url,
                                   echo=echo,
                                   pool_pre_ping=True,
                                   connect_args=connect_args,
                                  )

    logger.info("DB_ENGINE_CREATING | pool_type=QueuePool application_name=%r pool_size=%d max_overflow=%d",
                resolved_app_name,
                pool_size,
                max_overflow,
               )

    return create_async_engine(normalized_url,
                               echo=echo,
                               pool_pre_ping=True,
                               pool_use_lifo=True,
                               pool_size=pool_size,
                               max_overflow=max_overflow,
                               pool_timeout=pool_timeout,
                               pool_recycle=pool_recycle,
                               connect_args=connect_args,
                              )


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Bind an ``async_sessionmaker`` to the given ``AsyncEngine``.

    Args:
        engine (AsyncEngine): Target asynchronous SQLAlchemy engine.

    Returns:
        async_sessionmaker[AsyncSession]: Configured async session factory with
            ``expire_on_commit=False``.

    Raises:
        TypeError: If ``engine`` is not an ``AsyncEngine`` instance.
    """

    if not isinstance(engine, AsyncEngine):
        raise TypeError("engine must be an AsyncEngine instance.")

    return async_sessionmaker(bind=engine,
                              class_=AsyncSession,
                              autoflush=False,
                              autocommit=False,
                              expire_on_commit=False,
                             )


# #############################################################################
# SINGLETON ACCESSORS
# #############################################################################


def get_engine() -> AsyncEngine:
    """Return the process-wide singleton pooled ``AsyncEngine`` for FastAPI.

    Returns:
        AsyncEngine: Cached asynchronous SQLAlchemy engine bound to the
            application's single event loop.

    Raises:
        RuntimeError: If invoked from a different event loop than the one
            that bound the engine, or if ``settings.DB_URL`` is missing or empty.
        ValueError: If ``settings.DB_URL`` is malformed.
    """

    global _engine
    global _engine_loop_id

    current_loop_id: Optional[int] = None

    try:
        current_loop_id = id(asyncio.get_running_loop())

    except RuntimeError:
        current_loop_id = None

    if _engine is not None:
        if (current_loop_id is not None
            and _engine_loop_id is not None
            and _engine_loop_id != current_loop_id
           ):
            raise RuntimeError(
                "get_engine() was called from a different event loop than the one "
                "that bound it. Use get_worker_engine() in isolated loops."
            )

        if (current_loop_id is None
            or _engine_loop_id == current_loop_id
           ):
            return _engine

    with _singleton_lock:
        if _engine is not None:
            if current_loop_id is not None:
                if _engine_loop_id is None:
                    _engine_loop_id = current_loop_id

                elif _engine_loop_id != current_loop_id:
                    raise RuntimeError(
                        "get_engine() was called from a different event loop than the "
                        "one that bound it. Use get_worker_engine() in isolated loops."
                    )

            return _engine

        database_url = _resolve_database_url()
        _engine = create_db_engine(database_url)
        _engine_loop_id = current_loop_id

        logger.info("DB_API_ENGINE_INITIALIZED | loop_id=%s",
                    current_loop_id,
                   )

    return _engine


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    """Return the process-wide singleton ``async_sessionmaker`` for FastAPI.

    Returns:
        async_sessionmaker[AsyncSession]: Cached async session factory bound
            to the FastAPI pooled engine.

    Raises:
        RuntimeError: If invoked from a different event loop than the one
            that bound the FastAPI engine, or if ``settings.DB_URL`` is missing
            or empty.
        ValueError: If ``settings.DB_URL`` is malformed.
    """

    global _engine_loop_id
    global _session_factory

    current_loop_id: Optional[int] = None

    try:
        current_loop_id = id(asyncio.get_running_loop())

    except RuntimeError:
        current_loop_id = None

    if _session_factory is not None:
        if (current_loop_id is not None
            and _engine_loop_id is not None
            and _engine_loop_id != current_loop_id
           ):
            raise RuntimeError(
                "get_session_factory() was called from a different event loop than "
                "the FastAPI engine. Use get_worker_session_factory() in workers."
            )

        if (current_loop_id is None
            or _engine_loop_id == current_loop_id
           ):
            return _session_factory

    with _singleton_lock:
        engine = get_engine()

        if (current_loop_id is not None
            and _engine_loop_id is None
           ):
            _engine_loop_id = current_loop_id

        if _session_factory is not None:
            return _session_factory

        _session_factory = create_session_factory(engine)

        logger.debug("DB_API_SESSION_FACTORY_INITIALIZED | status=ready")

    return _session_factory


def get_worker_engine() -> AsyncEngine:
    """Return the process-wide singleton ``NullPool`` ``AsyncEngine`` for workers.

    Returns:
        AsyncEngine: Cached ``NullPool`` asynchronous SQLAlchemy engine safe
            to share across independent ``asyncio.run()`` event loops.

    Raises:
        RuntimeError: If ``settings.DB_URL`` is missing or empty.
        ValueError: If ``settings.DB_URL`` is malformed.
    """

    global _worker_engine

    if _worker_engine is not None:
        return _worker_engine

    with _singleton_lock:
        if _worker_engine is not None:
            return _worker_engine

        database_url = _resolve_database_url()
        _worker_engine = create_db_engine(database_url, use_null_pool=True)

        logger.info("DB_WORKER_ENGINE_INITIALIZED | pool_type=NullPool")

    return _worker_engine


def get_worker_session_factory() -> async_sessionmaker[AsyncSession]:
    """Return the process-wide singleton ``async_sessionmaker`` for workers.

    Returns:
        async_sessionmaker[AsyncSession]: Cached async session factory bound
            to the ``NullPool`` worker engine.

    Raises:
        RuntimeError: If ``settings.DB_URL`` is missing or empty.
        ValueError: If ``settings.DB_URL`` is malformed.
    """

    global _worker_session_factory

    if _worker_session_factory is not None:
        return _worker_session_factory

    with _singleton_lock:
        worker_engine = get_worker_engine()

        if _worker_session_factory is not None:
            return _worker_session_factory

        _worker_session_factory = create_session_factory(worker_engine)

        logger.debug("DB_WORKER_SESSION_FACTORY_INITIALIZED | status=ready")

    return _worker_session_factory


# #############################################################################
# LIFECYCLE HOOKS & SESSION DEPENDENCIES
# #############################################################################


async def init_db() -> None:
    """Verify database connectivity and event-loop binding during startup.

    Returns:
        None.

    Raises:
        RuntimeError: If ``settings.DB_URL`` is missing or empty, the engine is
            bound to a different event loop, or the probe query returns an
            unexpected value.
        ValueError: If ``settings.DB_URL`` is malformed.
        Exception: Propagates driver connection errors if PostgreSQL is
            unreachable.
    """

    engine = get_engine()

    try:
        async with engine.connect() as connection:
            result = await connection.execute(text("SELECT 1"))
            probe_value = result.scalar_one()

            if probe_value != 1:
                raise RuntimeError(
                    f"Database startup probe returned unexpected value: {probe_value!r}."
                )

    except Exception as exc:
        logger.error("DB_STARTUP_PROBE_FAILED | err_type=%s err=%r action=abort",
                     type(exc).__name__,
                     exc,
                    )

        raise

    logger.info("DB_STARTUP_PROBE_SUCCEEDED | status=connected")


async def dispose_db_engine() -> None:
    """Dispose both singleton engines and close all pooled database connections.

    Returns:
        None.
    """

    global _engine
    global _engine_loop_id
    global _session_factory
    global _worker_engine
    global _worker_session_factory

    with _singleton_lock:
        engine = _engine
        bound_loop_id = _engine_loop_id
        worker_engine = _worker_engine
        _engine = None
        _engine_loop_id = None
        _session_factory = None
        _worker_engine = None
        _worker_session_factory = None

    if (engine is None
        and worker_engine is None
       ):
        return

    current_loop_id: Optional[int] = None

    try:
        current_loop_id = id(asyncio.get_running_loop())

    except RuntimeError:
        current_loop_id = None

    try:
        if engine is not None:
            if (bound_loop_id is not None
                and current_loop_id is not None
                and bound_loop_id != current_loop_id
               ):
                logger.warning("DB_API_ENGINE_CROSS_LOOP_DISPOSE | bound_loop_id=%s current_loop_id=%s action=detach_pool",
                               bound_loop_id,
                               current_loop_id,
                              )
                engine.sync_engine.dispose(close=False)

            else:
                await engine.dispose()

    except Exception as exc:  # noqa: BLE001
        logger.warning("DB_API_ENGINE_DISPOSE_FAILED | err_type=%s err=%r action=continue",
                       type(exc).__name__,
                       exc,
                      )

    finally:
        if worker_engine is not None:
            try:
                await worker_engine.dispose()

            except Exception as exc:  # noqa: BLE001
                logger.warning("DB_WORKER_ENGINE_DISPOSE_FAILED | err_type=%s err=%r action=continue",
                               type(exc).__name__,
                               exc,
                              )

    logger.info("DB_ENGINES_DISPOSED | status=closed")


async def _safe_rollback(session: AsyncSession) -> None:
    """Roll back an active session without masking the original exception.

    Args:
        session (AsyncSession): Active SQLAlchemy async session to roll back.

    Returns:
        None.
    """

    if not session.in_transaction():
        return

    try:
        await session.rollback()

    except BaseException as exc:  # noqa: BLE001
        logger.warning("DB_SESSION_ROLLBACK_FAILED | err_type=%s err=%r action=suppress",
                       type(exc).__name__,
                       exc,
                      )


async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    """Yield an async database session for a FastAPI request lifecycle.

    Commits automatically when the endpoint exits cleanly and rolls back on
    any ``BaseException``.

    Returns:
        AsyncGenerator[AsyncSession, None]: Active database session yielding
            to the request handler.

    Raises:
        BaseException: Re-raises any exception raised by the request handler
            or during commit after rolling back the transaction.
    """

    async with db_session_scope() as session:
        yield session


@asynccontextmanager
async def db_session_scope(session_factory: Optional[async_sessionmaker[AsyncSession]] = None,
                           commit: bool = True,
                          ) -> AsyncGenerator[AsyncSession, None]:
    """Provide a transactional async session scope for workers and operations.

    Args:
        session_factory (Optional[async_sessionmaker[AsyncSession]]): Custom
            session factory such as ``get_worker_session_factory()``; defaults
            to the FastAPI pooled singleton factory when omitted.
        commit (bool): Whether to commit the transaction on clean exit; set to
            ``False`` for read-only operations.

    Returns:
        AsyncGenerator[AsyncSession, None]: Active database session that
            commits on clean exit when ``commit`` is ``True`` and rolls back
            on any ``BaseException``.

    Raises:
        TypeError: If ``session_factory`` is provided and is not an
            ``async_sessionmaker`` instance.
        BaseException: Re-raises any exception raised inside the context block
            or during commit after rolling back the transaction.
    """

    if (session_factory is not None
        and not isinstance(session_factory, async_sessionmaker)
       ):
        raise TypeError(
            "session_factory must be an async_sessionmaker instance (did you forget parentheses?)."
        )

    factory = session_factory or get_session_factory()

    async with factory() as session:
        try:
            yield session
            
            if commit:
                await session.commit()

        except BaseException as exc:
            logger.debug("DB_SESSION_ROLLBACK_TRIGGERED | err_type=%s action=rollback",
                         type(exc).__name__,
                        )
            await _safe_rollback(session)

            raise
