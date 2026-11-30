"""Asynchronous, fault-tolerant LLM generation service for OpenAI-compatible APIs.

Purpose and Overview:
    Provides a production-hardened async wrapper around OpenAI-compatible chat
    completion endpoints (such as OpenRouter or Qwen APIs) with integrated
    Tokens-Per-Minute (TPM) budget reservation, bounded backoff deferral when
    TPM capacity is temporarily exhausted, process/event-loop-safe HTTP client
    lifecycle management, and structured token usage reporting.

    Prompt engineering, input validation, persona injection, retrieval context
    formatting, and conversation history assembly are handled upstream inside
    ``RAGChain``; this service accepts pre-validated chat messages and executes
    resilient inference.

Key Components:
    - ``LLMServiceError``: Base domain exception for all LLM failures.
    - ``LLMConfigurationError``: Raised on missing/invalid API credentials or
      non-retryable bad requests.
    - ``LLMRateLimitError``: Raised when TPM capacity cannot be acquired within
      the configured wait window or upstream returns HTTP 429 after retries.
    - ``LLMGenerationError``: Raised on transient upstream/network exhaustion or
      malformed/empty model responses.
    - ``LLMResponse``: Immutable result object containing generated text,
      finish metadata, latency, and exact token usage breakdown.
    - ``LLMService``: Main async service exposing ``generate`` and ``close``.

Raises:
    LLMConfigurationError: Raised when API authentication or payload schema is
        rejected by the upstream provider.
    LLMRateLimitError: Raised when global TPM budget remains exhausted after
        waiting or upstream rate limits persist.
    LLMGenerationError: Raised when upstream inference fails across retries or
        returns an empty completion.
"""
from __future__ import annotations

import asyncio
import logging
import math
import os
import random
import time
from dataclasses import dataclass
from typing import Any, Optional, Sequence, cast

import httpx
from openai import (
    APIConnectionError,
    APIStatusError,
    APITimeoutError,
    AsyncOpenAI,
    AuthenticationError,
    BadRequestError,
    RateLimitError,
)
from openai.types.chat import ChatCompletionMessageParam

from src.core.config import settings
from src.rag.constants import (
    ARABIC_CHARS_PER_TOKEN_ESTIMATE,
    LLM_RETRY_BASE_DELAY_SECONDS,
    LLM_RETRY_MAX_DELAY_SECONDS,
    MESSAGE_TOKEN_OVERHEAD,
    REQUEST_TOKEN_OVERHEAD,
)
from src.services.chat_state_service import ChatStateService, TPMReservation


# #############################################################################
# CONSTANTS & LOGGER
# #############################################################################


logger = logging.getLogger(__name__)


# #############################################################################
# DOMAIN EXCEPTIONS & DATA MODELS
# #############################################################################


class LLMServiceError(Exception):
    """Base exception for all LLM generation and rate-limiting failures."""


class LLMConfigurationError(LLMServiceError):
    """Raised when LLM API credentials or request parameters are invalid."""


class LLMRateLimitError(LLMServiceError):
    """Raised when global TPM capacity is exhausted or upstream returns 429."""


class LLMGenerationError(LLMServiceError):
    """Raised when upstream inference fails or yields an empty completion."""


@dataclass(frozen=True, slots=True)
class LLMResponse:
    """Immutable completion payload with latency and exact token usage metrics."""

    content: str
    model: str
    finish_reason: str
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int
    cached_tokens: int
    latency_ms: float


# #############################################################################
# TOKEN ESTIMATION & USAGE EXTRACTION HELPERS
# #############################################################################


def _estimate_request_tokens(messages: Sequence[dict[str, Any]],
                             max_output_tokens: int,
                            ) -> int:
    """Conservatively estimate total prompt plus completion tokens for TPM budgeting.

    Uses an Arabic-aware character-per-token ratio so non-Latin prompts do not
    under-reserve TPM capacity; any over-estimation is refunded after inference.

    Args:
        messages (Sequence[dict[str, Any]]): Pre-validated chat messages.
        max_output_tokens (int): Maximum completion tokens requested from the LLM.

    Returns:
        int: Positive conservative token estimate for pre-request reservation.
    """

    total_chars = sum(len(msg["role"]) + len(msg["content"]) for msg in messages)
    prompt_estimate = math.ceil(total_chars / ARABIC_CHARS_PER_TOKEN_ESTIMATE)
    framing_overhead = (len(messages) * MESSAGE_TOKEN_OVERHEAD) + REQUEST_TOKEN_OVERHEAD

    return max(1, prompt_estimate + framing_overhead + max_output_tokens)


def _extract_usage_metrics(usage: Any, fallback_total: int) -> tuple[int, int, int, int]:
    """Extract prompt, completion, total, and cached token counts from API usage.

    Args:
        usage (Any): Usage metadata object returned by the OpenAI SDK response.
        fallback_total (int): Conservative fallback used when provider omits usage.

    Returns:
        tuple[int, int, int, int]: Tuple of ``(prompt_tokens, completion_tokens,
            total_tokens, cached_tokens)``.
    """

    if usage is None:
        return (0, 0, fallback_total, 0)

    prompt_tokens = max(0, int(getattr(usage, "prompt_tokens", 0) or 0))
    completion_tokens = max(0, int(getattr(usage, "completion_tokens", 0) or 0))
    raw_total = int(getattr(usage, "total_tokens", 0) or 0)
    total_tokens = raw_total if raw_total > 0 else (prompt_tokens + completion_tokens)

    if total_tokens <= 0:
        total_tokens = fallback_total

    prompt_details = getattr(usage, "prompt_tokens_details", None)

    if isinstance(prompt_details, dict):
        raw_cached = prompt_details.get("cached_tokens", 0)

    else:
        raw_cached = getattr(prompt_details, "cached_tokens", 0)

    cached_tokens = max(0, int(raw_cached or 0))

    return (prompt_tokens, completion_tokens, total_tokens, cached_tokens)


# #############################################################################
# ASYNC LLM SERVICE
# #############################################################################


class LLMService:
    """Production async LLM service with TPM backoff deferral and reconciliation."""

    def __init__(self,
                 chat_state_service: ChatStateService,
                 api_key: Optional[str] = None,
                 base_url: str = settings.LLM_BASE_URL,
                 model_name: str = settings.LLM_MODEL_NAME,
                 default_max_tokens: int = settings.LLM_MAX_TOKENS,
                 default_temperature: float = settings.LLM_TEMPERATURE,
                 timeout_seconds: float = settings.LLM_TIMEOUT_SECONDS,
                 max_retries: int = settings.LLM_MAX_RETRIES,
                 reasoning_tokens: int = settings.LLM_REASONING_TOKENS,
                 max_concurrent_requests: int = settings.LLM_MAX_CONCURRENT_REQUESTS,
                 tpm_wait_max_seconds: float = settings.LLM_TPM_WAIT_MAX_SECONDS,
                 tpm_poll_interval_seconds: float = settings.LLM_TPM_POLL_INTERVAL_SECONDS,
                ) -> None:
        """Initialize the LLM service configuration without opening network sockets.

        Args:
            chat_state_service (ChatStateService): Shared Redis service managing
                global TPM token reservations and refunds.
            api_key (Optional[str]): Provider API key; defaults to
                ``settings.LLM_API_KEY``.
            base_url (str): OpenAI-compatible API base URL.
            model_name (str): Target model identifier.
            default_max_tokens (int): Default maximum completion tokens per call.
            default_temperature (float): Default sampling temperature.
            timeout_seconds (float): End-to-end HTTP request timeout in seconds.
            max_retries (int): Maximum retry attempts for transient failures.
            thinking_level (str): Reasoning effort level passed to the model
                provider.
            max_concurrent_requests (int): Per-loop cap on simultaneous outbound calls.
            tpm_wait_max_seconds (float): Maximum seconds to defer when TPM is full.
            tpm_poll_interval_seconds (float): Base polling interval while waiting for TPM.
        """

        raw_key = (
            api_key
            if api_key is not None
            else settings.LLM_API_KEY.get_secret_value().strip()
        )

        self._chat_state_service = chat_state_service
        
        self._api_key = raw_key
        self._base_url = base_url.strip()
        self._model_name = model_name.strip()
        
        self._default_max_tokens = default_max_tokens
        self._default_temperature = default_temperature
        
        self._timeout_seconds = timeout_seconds
        self._max_retries = max_retries
        
        self._reasoning_tokens = str(reasoning_tokens)
        
        self._max_concurrent_requests = max_concurrent_requests
        self._tpm_wait_max_seconds = tpm_wait_max_seconds
        self._tpm_poll_interval_seconds = tpm_poll_interval_seconds

        self._closed = False
        self._owner_pid: int = -1
        self._owner_loop_id: int = -1
        self._client: Optional[AsyncOpenAI] = None
        self._http_client: Optional[httpx.AsyncClient] = None
        self._semaphore: Optional[asyncio.Semaphore] = None


    def _get_runtime_handles(self) -> tuple[AsyncOpenAI, asyncio.Semaphore]:
        """Return an ``AsyncOpenAI`` client and semaphore bound to the current PID and loop.

        Recreates the underlying ``httpx.AsyncClient`` and ``asyncio.Semaphore``
        automatically if the process forked (e.g., Celery worker) or switched
        event loops.

        Returns:
            tuple[AsyncOpenAI, asyncio.Semaphore]: Active SDK client and
                concurrency limiter for the current runtime context.

        Raises:
            LLMServiceError: If called after ``close()`` has been invoked.
        """

        if self._closed:
            raise LLMServiceError("LLMService has already been closed.")

        current_pid = os.getpid()
        current_loop_id = id(asyncio.get_running_loop())

        if (self._client is None
            or self._semaphore is None
            or self._owner_pid != current_pid
            or self._owner_loop_id != current_loop_id
        ):
            
            self._owner_pid = current_pid
            self._owner_loop_id = current_loop_id

            pool_limits = httpx.Limits(max_connections=self._max_concurrent_requests * 2,
                                       max_keepalive_connections=self._max_concurrent_requests,
                                      )
            request_timeout = httpx.Timeout(timeout=self._timeout_seconds,
                                            connect=min(5.0, self._timeout_seconds),
                                           )
            self._http_client = httpx.AsyncClient(limits=pool_limits,
                                                  timeout=request_timeout,
                                                 )
            self._client = AsyncOpenAI(api_key=self._api_key,
                                       base_url=self._base_url,
                                       http_client=cast(Any, self._http_client),
                                       max_retries=0,
                                      )
            
            self._semaphore = asyncio.Semaphore(self._max_concurrent_requests)

        return (self._client, self._semaphore)

    async def close(self) -> None:
        """Close underlying HTTP connection pools cleanly and idempotently."""

        if self._closed:
            return

        self._closed = True
        client = self._client
        http_client = self._http_client
        self._client = None
        self._http_client = None
        self._semaphore = None

        try:

            if client is not None:
                await client.close()

            elif http_client is not None:
                await http_client.aclose()

            logger.info("LLM_SERVICE_CLOSED | model=%s", self._model_name)

        except Exception as exc:
            logger.warning("LLM_SERVICE_CLOSE_FAILED | model=%s err_type=%s err=%r",
                           self._model_name,
                           type(exc).__name__,
                           str(exc),
                          )

    async def _acquire_tpm_with_backoff(self,
                                        estimated_tokens: int,
                                        max_tpm: Optional[int],
                                       ) -> TPMReservation:
        """Reserve TPM capacity, deferring asynchronously with jitter if bucket is depleted.

        Args:
            estimated_tokens (int): Conservative token budget needed for the call.
            max_tpm (Optional[int]): Optional ceiling override for this request.

        Returns:
            TPMReservation: Active reservation ticket to be reconciled in ``finally``.

        Raises:
            LLMRateLimitError: If TPM capacity cannot be acquired before
                ``tpm_wait_max_seconds`` elapses.
        """

        deadline = time.monotonic() + self._tpm_wait_max_seconds
        waited = False

        while True:
            reservation = await self._chat_state_service.acquire_tpm(estimated_tokens=estimated_tokens,
                                                                     max_tpm=max_tpm,
                                                                    )

            if reservation.allowed:

                if waited:
                    logger.info("LLM_TPM_DEFERRED_ACQUIRED | tokens=%d",
                                estimated_tokens,
                               )

                return reservation

            remaining_wait = deadline - time.monotonic()

            if remaining_wait <= 0:
                logger.warning("LLM_TPM_BUDGET_EXHAUSTED | tokens=%d waited_s=%.1f",
                               estimated_tokens,
                               self._tpm_wait_max_seconds,
                              )

                raise LLMRateLimitError(
                    "Global LLM TPM budget exhausted after waiting for token bucket refill."
                )

            if not waited:
                logger.info("LLM_TPM_DEFERRING_REQUEST | tokens=%d max_wait_s=%.1f",
                            estimated_tokens,
                            self._tpm_wait_max_seconds,
                           )
                waited = True

            jitter = random.uniform(0.05, 0.25)
            sleep_duration = min(remaining_wait, self._tpm_poll_interval_seconds + jitter)

            await asyncio.sleep(sleep_duration)

    async def generate(self,
                       messages: Sequence[dict[str, Any]],
                       *,
                       max_tokens: Optional[int] = None,
                       temperature: Optional[float] = None,
                       max_tpm: Optional[int] = None,
                      ) -> LLMResponse:
        """Generate a chat completion with TPM budget enforcement and usage tracking.

        Args:
            messages (Sequence[dict[str, Any]]): Pre-validated, pre-assembled
                conversation messages provided by ``RAGChain``.
            max_tokens (Optional[int]): Optional override for maximum output tokens.
            temperature (Optional[float]): Optional override for sampling temperature.
            max_tpm (Optional[int]): Optional override for the global TPM ceiling.

        Returns:
            LLMResponse: Generated reply text alongside latency and exact token
                consumption metrics.

        Raises:
            LLMConfigurationError: If API authentication or request schema fails.
            LLMRateLimitError: If TPM budget remains exhausted or upstream enforces
                rate limits across all retries.
            LLMGenerationError: If upstream server/network errors persist or the
                model returns empty text.
        """

        normalized_messages = list(messages)
        effective_max_tokens = (
            self._default_max_tokens if max_tokens is None else max_tokens
        )
        effective_temperature = (
            self._default_temperature if temperature is None else temperature
        )
        estimated_tokens = _estimate_request_tokens(messages=normalized_messages,
                                                    max_output_tokens=effective_max_tokens,
                                                   )
        effective_ceiling = (
            max_tpm if max_tpm is not None else self._chat_state_service._default_max_tpm
        )

        if estimated_tokens > effective_ceiling:
            raise LLMRateLimitError(
                f"Estimated request tokens ({estimated_tokens}) exceed TPM ceiling ({effective_ceiling})."
            )

        client, semaphore = self._get_runtime_handles()
        last_error: Optional[Exception] = None

        for attempt in range(self._max_retries + 1):
            reservation = await self._acquire_tpm_with_backoff(estimated_tokens=estimated_tokens,
                                                               max_tpm=max_tpm,
                                                              )
            actual_tokens_for_refund: int = 0

            try:

                async with semaphore:
                    started_at = time.perf_counter()
                    raw_response = await client.chat.completions.create(model=self._model_name,
                                                                        messages=cast(list[ChatCompletionMessageParam], normalized_messages),
                                                                        max_tokens=effective_max_tokens,
                                                                        temperature=float(effective_temperature),
                                                                        stream=False,
                                                                        extra_body={"reasoning": {"effort": self._reasoning_tokens}},
                                                                       )
                    elapsed_ms = (time.perf_counter() - started_at) * 1000.0

                prompt_tokens, completion_tokens, total_tokens, cached_tokens = _extract_usage_metrics(usage=raw_response.usage,
                                                                                                       fallback_total=estimated_tokens,
                                                                                                      )
                actual_tokens_for_refund = total_tokens

                if not raw_response.choices:
                    raise LLMGenerationError("LLM provider returned zero completion choices.")

                first_choice = raw_response.choices[0]
                raw_content = getattr(first_choice.message, "content", None)
                content = (raw_content or "").strip()

                if not content:
                    raise LLMGenerationError("LLM provider returned empty completion text.")

                finish_reason = str(getattr(first_choice, "finish_reason", "") or "unknown")
                resolved_model = str(getattr(raw_response, "model", "") or self._model_name)

                logger.info("LLM_GENERATION_OK | model=%s prompt_tok=%d cached_tok=%d comp_tok=%d total_tok=%d latency_ms=%.1f",
                            resolved_model,
                            prompt_tokens,
                            cached_tokens,
                            completion_tokens,
                            total_tokens,
                            elapsed_ms,
                           )

                return LLMResponse(content=content,
                                   model=resolved_model,
                                   finish_reason=finish_reason,
                                   prompt_tokens=prompt_tokens,
                                   completion_tokens=completion_tokens,
                                   total_tokens=total_tokens,
                                   cached_tokens=cached_tokens,
                                   latency_ms=round(elapsed_ms, 2),
                                  )

            except AuthenticationError as exc:
                logger.error("LLM_AUTH_FAILED | model=%s err=%r",
                             self._model_name,
                             str(exc),
                            )

                raise LLMConfigurationError("LLM API authentication failed.") from exc

            except BadRequestError as exc:
                logger.error("LLM_BAD_REQUEST | model=%s err=%r",
                             self._model_name,
                             str(exc),
                            )

                raise LLMConfigurationError(f"LLM rejected request payload: {exc}") from exc

            except RateLimitError as exc:
                last_error = exc
                logger.warning("LLM_UPSTREAM_429 | model=%s attempt=%d/%d err=%r",
                               self._model_name,
                               attempt + 1,
                               self._max_retries + 1,
                               str(exc),
                              )

            except (APITimeoutError, APIConnectionError) as exc:
                last_error = exc
                logger.warning("LLM_TRANSIENT_NETWORK_ERROR | model=%s attempt=%d/%d err_type=%s err=%r",
                               self._model_name,
                               attempt + 1,
                               self._max_retries + 1,
                               type(exc).__name__,
                               str(exc),
                              )

            except APIStatusError as exc:

                if exc.status_code in {408, 429} or exc.status_code >= 500:
                    last_error = exc
                    logger.warning("LLM_TRANSIENT_STATUS | model=%s status=%d attempt=%d/%d err=%r",
                                   self._model_name,
                                   exc.status_code,
                                   attempt + 1,
                                   self._max_retries + 1,
                                   str(exc),
                                  )

                else:
                    logger.error("LLM_NON_RETRYABLE_STATUS | model=%s status=%d err=%r",
                                 self._model_name,
                                 exc.status_code,
                                 str(exc),
                                )

                    raise LLMGenerationError(
                        f"LLM failed with non-retryable HTTP {exc.status_code}."
                    ) from exc

            finally:

                try:
                    await asyncio.shield(self._chat_state_service.refund_tpm(reservation=reservation,
                                                                               actual_tokens=actual_tokens_for_refund,
                                                                              ))

                except BaseException:
                    pass

            if attempt < self._max_retries:
                backoff = min(LLM_RETRY_MAX_DELAY_SECONDS,
                              LLM_RETRY_BASE_DELAY_SECONDS * (2 ** attempt),
                             )
                jitter = random.uniform(0.05, 0.3)

                await asyncio.sleep(backoff + jitter)

        if isinstance(last_error, RateLimitError) or (
            isinstance(last_error, APIStatusError) and last_error.status_code == 429
        ):
            raise LLMRateLimitError(
                "Upstream LLM rate limit persisted across all retry attempts."
            ) from last_error

        raise LLMGenerationError("LLM generation failed after exhausting all retry attempts."
                                ) from last_error
    