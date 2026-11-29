"""Asynchronous, fault-tolerant Redis service for chat history and TPM limiting.

Purpose and Overview:
    Provides a process-safe, non-blocking Redis client dedicated to live chat
    state management on logical database 3 (``CHAT_STATE_REDIS_URL``) for two
    runtime workloads:
    1. Maintaining a bounded list of the latest conversation turns per
       collision-safe ``(tenant_id, channel, customer_id)`` session with
       automatic TTL expiration.
    2. Enforcing a global Tokens-Per-Minute (TPM) budget across the entire API
       via an atomic Redis Token Bucket Lua script with pre-request token
       reservation and post-response reconciliation against actual usage.

    Includes a lightweight time-based Fail-Open cooldown guard, fork-safe PID
    connection pool isolation for Celery workers, and automatic ``WRONGTYPE``
    self-healing so transient Redis outages never block customer chat replies.

Key Components:
    - ``TPMReservation``: Immutable token-budget reservation ticket returned by
      ``acquire_tpm`` and reconciled by ``refund_tpm``.
    - ``ChatStateService``: Async Redis manager exposing ``get_chat_history``,
      ``append_messages``, ``clear_chat_history``, ``acquire_tpm``,
      ``refund_tpm``, ``ping``, and ``close``.

Raises:
    ValueError: Raised during initialization, key construction, or TPM ceiling
        validation when numeric thresholds are invalid, ``redis_url`` uses an
        unsupported scheme, or required session identifiers are empty.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import time
import urllib.parse
from dataclasses import dataclass
from typing import Any, Optional, Sequence

from redis.asyncio import Redis
from redis.exceptions import RedisError
from redis.exceptions import ResponseError

from src.core.config import settings
from src.rag.constants import (
    ALLOWED_REDIS_SCHEMES,
    HISTORY_KEY_PREFIX,
    MAX_KEY_SEGMENT_LEN,
    MAX_STORED_MSG_CHARS,
    TPM_KEY,
    TPM_KEY_TTL_MS,
    TPM_WINDOW_MS,
    TRANSIENT_REDIS_ERRORS,
)


# #############################################################################
# LOGGER & ATOMIC REDIS LUA SCRIPTS
# #############################################################################


logger = logging.getLogger(__name__)

_ACQUIRE_TPM_LUA: str = """
local key = KEYS[1]
local needed = tonumber(ARGV[1])
local ceiling = tonumber(ARGV[2])
local window_ms = tonumber(ARGV[3])
local key_ttl_ms = tonumber(ARGV[4])

local redis_time = redis.call('TIME')
local now_ms = (tonumber(redis_time[1]) * 1000) + math.floor(tonumber(redis_time[2]) / 1000)

local data = redis.call('HMGET', key, 'tokens', 'last_refill_ms')
local tokens = tonumber(data[1])
local last_refill_ms = tonumber(data[2])

if tokens == nil or last_refill_ms == nil then
    tokens = ceiling
    last_refill_ms = now_ms
else
    local elapsed_ms = math.max(0, now_ms - last_refill_ms)
    if elapsed_ms > 0 then
        local refill = (elapsed_ms / window_ms) * ceiling
        tokens = math.min(ceiling, tokens + refill)
        last_refill_ms = now_ms
    end
end

if tokens < needed then
    redis.call('HSET', key, 'tokens', tostring(tokens), 'last_refill_ms', tostring(last_refill_ms))
    redis.call('PEXPIRE', key, key_ttl_ms)
    return {0, math.floor(tokens)}
end

tokens = tokens - needed
redis.call('HSET', key, 'tokens', tostring(tokens), 'last_refill_ms', tostring(last_refill_ms))
redis.call('PEXPIRE', key, key_ttl_ms)

return {1, math.floor(tokens)}
"""

_RECONCILE_TPM_LUA: str = """
local key = KEYS[1]
local delta = tonumber(ARGV[1])
local ceiling = tonumber(ARGV[2])
local window_ms = tonumber(ARGV[3])
local key_ttl_ms = tonumber(ARGV[4])

local data = redis.call('HMGET', key, 'tokens', 'last_refill_ms')
local tokens = tonumber(data[1])
local last_refill_ms = tonumber(data[2])

if tokens == nil or last_refill_ms == nil then
    return 0
end

local redis_time = redis.call('TIME')
local now_ms = (tonumber(redis_time[1]) * 1000) + math.floor(tonumber(redis_time[2]) / 1000)
local elapsed_ms = math.max(0, now_ms - last_refill_ms)

if elapsed_ms > 0 then
    local refill = (elapsed_ms / window_ms) * ceiling
    tokens = math.min(ceiling, tokens + refill)
    last_refill_ms = now_ms
end

tokens = math.min(ceiling, math.max(0, tokens + delta))
redis.call('HSET', key, 'tokens', tostring(tokens), 'last_refill_ms', tostring(last_refill_ms))
redis.call('PEXPIRE', key, key_ttl_ms)

return 1
"""


# #############################################################################
# DATA MODELS
# #############################################################################


@dataclass(frozen=True, slots=True)
class TPMReservation:
    """Immutable ticket representing a global TPM token-bucket reservation."""

    allowed: bool
    reserved_tokens: int
    ceiling: int = 0


# #############################################################################
# HELPER FUNCTIONS
# #############################################################################


def _sanitize_key_segment(value: str, field_name: str) -> str:
    """Percent-encode an identifier segment so Redis keys never collide.

    Args:
        value (str): Raw identifier segment such as ``tenant_id``, ``channel``,
            or ``customer_id``.
        field_name (str): Parameter name included in validation errors.

    Returns:
        str: Collision-safe, bounded Redis key segment.

    Raises:
        ValueError: If ``value`` is empty or contains only whitespace.
    """

    cleaned = (value or "").strip()

    if not cleaned:
        raise ValueError(f"{field_name} must be a non-empty string.")

    encoded = urllib.parse.quote(cleaned, safe="")

    if len(encoded) > MAX_KEY_SEGMENT_LEN:
        digest = hashlib.sha256(cleaned.encode("utf-8")).hexdigest()[:16]
        prefix_len = MAX_KEY_SEGMENT_LEN - 17

        return f"{encoded[:prefix_len]}~{digest}"

    return encoded


def _build_history_key(tenant_id: str,
                       channel: str,
                       customer_id: str,
                      ) -> str:
    """Build a collision-free Redis list key for a customer conversation.

    Args:
        tenant_id (str): Business or tenant identifier.
        channel (str): Messaging platform name (e.g., ``whatsapp``).
        customer_id (str): End-user platform identifier or phone number.

    Returns:
        str: Namespaced Redis key for storing recent conversation turns.

    Raises:
        ValueError: If any identifier segment is empty or whitespace-only.
    """

    safe_tenant = _sanitize_key_segment(tenant_id, "tenant_id")
    safe_channel = _sanitize_key_segment(channel.lower() if channel else "", "channel")
    safe_customer = _sanitize_key_segment(customer_id, "customer_id")

    return f"{HISTORY_KEY_PREFIX}:{safe_tenant}:{safe_channel}:{safe_customer}"


def _clean_message_content(raw_content: Any) -> str:
    """Validate, trim, and bound message content length for Redis storage.

    Args:
        raw_content (Any): Raw message content value to normalize.

    Returns:
        str: Trimmed and length-bounded message string, or ``""`` when invalid.
    """

    if raw_content is None or isinstance(raw_content, bool):
        return ""

    text = str(raw_content).strip()

    if len(text) > MAX_STORED_MSG_CHARS:
        text = text[:MAX_STORED_MSG_CHARS]

    return text


def _to_positive_int(value: Any, default: int = 1) -> int:
    """Convert an arbitrary input value to a positive integer safely.

    Args:
        value (Any): Candidate integer value.
        default (int): Fallback value returned when conversion fails or is < 1.

    Returns:
        int: Positive integer greater than or equal to ``1``.
    """

    if value is None or isinstance(value, bool):
        return default

    try:
        parsed = int(value)

    except (TypeError, ValueError):
        return default

    return parsed if parsed >= 1 else default


def _resolve_db_index(redis_url: str, explicit_db: Optional[int]) -> int:
    """Determine the target Redis logical database index from arguments or URL.

    Args:
        redis_url (str): Redis connection URI.
        explicit_db (Optional[int]): Explicit database index override if given.

    Returns:
        int: Resolved logical Redis database index.
    """

    if explicit_db is not None:
        return explicit_db

    path = urllib.parse.urlparse(redis_url).path.strip("/")

    if path.isdigit():
        return int(path)

    return 0


# #############################################################################
# ASYNC REDIS SERVICE
# #############################################################################


class ChatStateService:
    """Fork-safe, Fail-Open async Redis client for chat history and TPM budgets."""

    def __init__(self,
                 redis_url: Optional[str] = None,
                 db: Optional[int] = None,
                 max_history_messages: int = settings.REDIS_HISTORY_LIMIT,
                 history_ttl_seconds: int = settings.REDIS_HISTORY_TTL_SECONDS,
                 default_max_tpm: int = settings.LLM_MAX_TPM,
                 socket_timeout: float = settings.REDIS_SOCKET_TIMEOUT_SECONDS,
                 max_connections: int = settings.REDIS_MAX_POOL_CONNECTIONS,
                ) -> None:
        """Initialize configuration for the chat-state Redis service.

        Args:
            redis_url (Optional[str]): Redis connection URI. Defaults to
                ``settings.CHAT_STATE_REDIS_URL``.
            db (Optional[int]): Optional logical database index override.
            max_history_messages (int): Maximum recent messages retained per
                conversation.
            history_ttl_seconds (int): Expiration TTL in seconds for inactive
                conversations.
            default_max_tpm (int): Default global Tokens-Per-Minute capacity.
            socket_timeout (float): Per-command socket timeout in seconds.
            max_connections (int): Maximum pooled connections per process.

        Raises:
            ValueError: If ``db`` is negative, ``redis_url`` does not start
                with an allowed scheme, or any limit/timeout threshold is
                out of bounds.
        """

        if db is not None and db < 0:
            raise ValueError(f"db index must be >= 0, got {db}.")

        if max_history_messages < 1:
            raise ValueError(f"max_history_messages must be >= 1, got {max_history_messages}.")

        if history_ttl_seconds < 60:
            raise ValueError(f"history_ttl_seconds must be >= 60, got {history_ttl_seconds}.")

        if default_max_tpm < 1:
            raise ValueError(f"default_max_tpm must be >= 1, got {default_max_tpm}.")

        if socket_timeout <= 0:
            raise ValueError(f"socket_timeout must be positive, got {socket_timeout}.")

        if max_connections < 1:
            raise ValueError(f"max_connections must be >= 1, got {max_connections}.")

        resolved_url = (
            redis_url if redis_url is not None else settings.CHAT_STATE_REDIS_URL
        ).strip()

        if not resolved_url.startswith(ALLOWED_REDIS_SCHEMES):
            raise ValueError(f"redis_url must start with one of {ALLOWED_REDIS_SCHEMES}.")

        self._redis_url = resolved_url
        self._explicit_db = db
        self._db = _resolve_db_index(resolved_url, db)
        self._max_history_messages = max_history_messages
        self._history_ttl_seconds = history_ttl_seconds
        self._default_max_tpm = default_max_tpm
        self._socket_timeout = socket_timeout
        self._max_connections = max_connections

        self._closed = False
        self._skip_until: float = 0.0
        self._owner_pid: int = -1
        self._client: Optional[Redis] = None
        self._acquire_script: Any = None
        self._reconcile_script: Any = None

    def _should_skip(self) -> bool:
        """Check whether Redis calls should currently be bypassed (Fail-Open).

        Returns:
            bool: ``True`` if the service is closed or within the cooldown
                window after a transient Redis failure.
        """

        return self._closed or (time.monotonic() < self._skip_until)

    def _get_client(self) -> Redis:
        """Return a process-local Redis client, recreating it after ``fork()``.

        Returns:
            Redis: Active ``redis.asyncio.Redis`` client bound to the current
                operating system process ID.
        """

        current_pid = os.getpid()

        if self._client is None or self._owner_pid != current_pid:
            self._owner_pid = current_pid
            client_kwargs: dict[str, Any] = {
                "decode_responses": True,
                "socket_timeout": self._socket_timeout,
                "socket_connect_timeout": settings.REDIS_SOCKET_CONNECT_TIMEOUT_SECONDS,
                "max_connections": self._max_connections,
                "health_check_interval": 30,
                "client_name": f"chat_state_db{self._db}_pid{current_pid}",
            }

            if self._explicit_db is not None:
                client_kwargs["db"] = self._explicit_db

            self._client = Redis.from_url(self._redis_url, **client_kwargs)
            self._acquire_script = self._client.register_script(_ACQUIRE_TPM_LUA)
            self._reconcile_script = self._client.register_script(_RECONCILE_TPM_LUA)

        return self._client

    async def _handle_error(self,
                            exc: BaseException,
                            operation: str,
                            key: str,
                            delete_on_wrongtype: bool = False,
                           ) -> None:
        """Classify Redis errors, trigger Fail-Open cooldown, and heal bad keys.

        Args:
            exc (BaseException): Exception raised during a Redis command.
            operation (str): Operation name recorded in structured logs.
            key (str): Redis key involved in the failed operation.
            delete_on_wrongtype (bool): Whether to delete ``key`` when Redis
                reports a ``WRONGTYPE`` data structure mismatch.
        """

        if isinstance(exc, TRANSIENT_REDIS_ERRORS):
            cooldown = settings.REDIS_FAIL_OPEN_COOLDOWN_SECONDS
            self._skip_until = time.monotonic() + cooldown
            logger.warning(
                "REDIS_FAIL_OPEN | op=%s key=%s cooldown_s=%.1f err_type=%s err=%r",
                operation,
                key,
                cooldown,
                type(exc).__name__,
                str(exc),
            )

            return

        if isinstance(exc, ResponseError):
            err_msg = str(exc)

            if delete_on_wrongtype and "WRONGTYPE" in err_msg and not self._closed:
                logger.error("REDIS_WRONGTYPE_SELF_HEAL | op=%s key=%s", operation, key)

                try:
                    await self._get_client().delete(key)

                except RedisError:
                    pass

                return

            logger.error(
                "REDIS_RESPONSE_ERROR | op=%s key=%s err=%r",
                operation,
                key,
                err_msg,
            )

            return

        logger.error(
            "REDIS_UNEXPECTED_ERROR | op=%s key=%s err_type=%s err=%r",
            operation,
            key,
            type(exc).__name__,
            str(exc),
        )

    async def ping(self) -> bool:
        """Verify Redis connectivity and reset the Fail-Open cooldown on success.

        Returns:
            bool: ``True`` if Redis responds to ``PING``, otherwise ``False``.
        """

        if self._closed:
            return False

        try:
            healthy = bool(await self._get_client().ping())

            if healthy:
                self._skip_until = 0.0

            return healthy

        except Exception as exc:
            await self._handle_error(exc, operation="ping", key="PING")

            return False

    async def close(self) -> None:
        """Close the active Redis connection pool cleanly and idempotently."""

        if self._closed:
            return

        self._closed = True
        client = self._client
        self._client = None
        self._acquire_script = None
        self._reconcile_script = None

        if client is None:
            return

        try:
            await client.aclose()
            logger.info("REDIS_SERVICE_CLOSED | db=%d", self._db)

        except Exception as exc:
            logger.warning(
                "REDIS_CLOSE_FAILED | db=%d err_type=%s err=%r",
                self._db,
                type(exc).__name__,
                str(exc),
            )

    async def get_chat_history(self,
                               tenant_id: str,
                               channel: str,
                               customer_id: str,
                              ) -> list[dict[str, str]]:
        """Retrieve the latest stored conversation turns for a customer session.

        Args:
            tenant_id (str): Business or tenant identifier.
            channel (str): Messaging platform name (e.g., ``whatsapp``).
            customer_id (str): End-user platform identifier.

        Returns:
            list[dict[str, str]]: Chronologically ordered list of message
                dictionaries with ``role`` and ``content`` keys, or ``[]`` on
                cache miss or Fail-Open fallback.

        Raises:
            ValueError: If any session identifier argument is empty.
        """

        key = _build_history_key(
            tenant_id=tenant_id,
            channel=channel,
            customer_id=customer_id,
        )

        if self._should_skip():
            return []

        try:
            raw_items = await self._get_client().lrange(
                key,
                -self._max_history_messages,
                -1,
            )
            self._skip_until = 0.0

        except Exception as exc:
            await self._handle_error(
                exc,
                operation="get_chat_history",
                key=key,
                delete_on_wrongtype=True,
            )

            return []

        history: list[dict[str, str]] = []

        for raw_item in raw_items:

            try:
                parsed = json.loads(raw_item)

            except (TypeError, ValueError):
                continue

            if not isinstance(parsed, dict):
                continue

            role = str(parsed.get("role") or "").strip().lower()
            content = _clean_message_content(parsed.get("content"))

            if role in {"user", "assistant"} and content:
                history.append({"role": role, "content": content})

        return history

    async def append_messages(self,
                              tenant_id: str,
                              channel: str,
                              customer_id: str,
                              messages: Sequence[dict[str, Any]],
                             ) -> None:
        """Append new turns, trim to the configured limit, and refresh key TTL.

        Args:
            tenant_id (str): Business or tenant identifier.
            channel (str): Messaging platform name.
            customer_id (str): End-user platform identifier.
            messages (Sequence[dict[str, Any]]): Ordered conversation turns
                containing ``role`` and ``content`` fields.

        Raises:
            ValueError: If any session identifier argument is empty.
        """

        key = _build_history_key(
            tenant_id=tenant_id,
            channel=channel,
            customer_id=customer_id,
        )

        if self._should_skip() or not messages:
            return

        serialized_entries: list[str] = []

        for item in messages:

            if not isinstance(item, dict):
                continue

            role = str(item.get("role") or "").strip().lower()
            content = _clean_message_content(item.get("content"))

            if role not in {"user", "assistant"} or not content:
                continue

            payload = json.dumps(
                {"role": role, "content": content},
                ensure_ascii=False,
            )
            serialized_entries.append(payload)

        if not serialized_entries:
            return

        bounded_entries = serialized_entries[-self._max_history_messages:]

        try:
            client = self._get_client()

            async with client.pipeline(transaction=True) as pipe:
                pipe.rpush(key, *bounded_entries)
                pipe.ltrim(key, -self._max_history_messages, -1)
                pipe.expire(key, self._history_ttl_seconds)
                await pipe.execute()

            self._skip_until = 0.0

        except Exception as exc:
            await self._handle_error(
                exc,
                operation="append_messages",
                key=key,
                delete_on_wrongtype=True,
            )

    async def clear_chat_history(self,
                                 tenant_id: str,
                                 channel: str,
                                 customer_id: str,
                                ) -> None:
        """Delete all stored conversation history for a customer session.

        Args:
            tenant_id (str): Business or tenant identifier.
            channel (str): Messaging platform name.
            customer_id (str): End-user platform identifier.

        Raises:
            ValueError: If any session identifier argument is empty.
        """

        key = _build_history_key(
            tenant_id=tenant_id,
            channel=channel,
            customer_id=customer_id,
        )

        if self._should_skip():
            return

        try:
            await self._get_client().delete(key)
            self._skip_until = 0.0

        except Exception as exc:
            await self._handle_error(
                exc,
                operation="clear_chat_history",
                key=key,
            )

    async def acquire_tpm(self,
                          estimated_tokens: int,
                          max_tpm: Optional[int] = None,
                         ) -> TPMReservation:
        """Atomically reserve tokens from the global API TPM token bucket.

        Args:
            estimated_tokens (int): Estimated input plus max output tokens for
                the upcoming LLM request.
            max_tpm (Optional[int]): Optional per-call override for the global
                TPM ceiling. Defaults to ``default_max_tpm``.

        Returns:
            TPMReservation: Reservation status and reconciliation metadata.

        Raises:
            ValueError: If ``max_tpm`` is provided and is not a positive
                integer.
        """

        needed = _to_positive_int(estimated_tokens, default=1)

        if max_tpm is not None:

            if isinstance(max_tpm, bool) or not isinstance(max_tpm, int) or max_tpm < 1:
                raise ValueError(f"max_tpm must be a positive integer, got {max_tpm!r}.")

            ceiling = max_tpm

        else:
            ceiling = self._default_max_tpm

        if needed > ceiling:
            return TPMReservation(allowed=False, reserved_tokens=0)

        if self._should_skip():
            return TPMReservation(allowed=True, reserved_tokens=0)

        try:
            self._get_client()
            result = await self._acquire_script(
                keys=[TPM_KEY],
                args=[
                    needed,
                    ceiling,
                    TPM_WINDOW_MS,
                    TPM_KEY_TTL_MS,
                ],
            )
            self._skip_until = 0.0

            allowed_flag = int(result[0]) == 1
            remaining_tokens = int(result[1])

            if not allowed_flag:
                logger.warning(
                    "REDIS_TPM_LIMIT_EXCEEDED | remaining=%d needed=%d ceiling=%d",
                    remaining_tokens,
                    needed,
                    ceiling,
                )

                return TPMReservation(allowed=False, reserved_tokens=0)

            return TPMReservation(
                allowed=True,
                reserved_tokens=needed,
                ceiling=ceiling,
            )

        except Exception as exc:
            await self._handle_error(
                exc,
                operation="acquire_tpm",
                key=TPM_KEY,
                delete_on_wrongtype=True,
            )

            return TPMReservation(allowed=True, reserved_tokens=0)

    async def refund_tpm(self,
                         reservation: TPMReservation,
                         actual_tokens: Optional[int],
                        ) -> None:
        """Reconcile a token reservation against actual LLM token usage.

        Args:
            reservation (TPMReservation): Reservation ticket returned by
                ``acquire_tpm``.
            actual_tokens (Optional[int]): Actual total tokens consumed by the
                completed LLM request.
        """

        if (
            self._should_skip()
            or not reservation.allowed
            or reservation.reserved_tokens <= 0
        ):
            return

        if actual_tokens is None or isinstance(actual_tokens, bool):
            return

        try:
            actual_int = int(actual_tokens)

        except (TypeError, ValueError):
            return

        if actual_int < 0 or actual_int == reservation.reserved_tokens:
            return

        delta = reservation.reserved_tokens - actual_int
        ceiling = reservation.ceiling if reservation.ceiling > 0 else self._default_max_tpm

        try:
            self._get_client()
            await self._reconcile_script(
                keys=[TPM_KEY],
                args=[
                    delta,
                    ceiling,
                    TPM_WINDOW_MS,
                    TPM_KEY_TTL_MS,
                ],
            )
            self._skip_until = 0.0

        except Exception as exc:
            await self._handle_error(
                exc,
                operation="refund_tpm",
                key=TPM_KEY,
                delete_on_wrongtype=True,
            )