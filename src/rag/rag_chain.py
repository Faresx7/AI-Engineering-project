"""Asynchronous, low-latency RAG chain orchestrator for customer support chat.

Purpose and Overview:
    Coordinates incoming customer messages across conversation history
    (``ChatStateService``), hybrid vector/sparse search (``RetrievalPipeline``),
    and response generation (``LLMService``). Enforces zero-waste resource
    routing by bypassing retrieval and LLM calls on direct handover triggers,
    skipping retrieval completely on non-text or symbol-only inputs, running
    independent Redis and Qdrant I/O concurrently on standard text queries,
    enriching short follow-up queries with prior user context, and cleanly
    handling model-initiated human handover escalation and order recording.

    Upstream identifier validation, database persistence, and channel message
    delivery are handled by the caller (``ChatOrchestrator``).

Key Components:
- ``RAGChainError``: Domain exception raised on unrecoverable retrieval or
      generation failures.
- ``RAGResponse``: Immutable result payload carrying the final customer
      answer, retrieved chunks, routing flags, extracted order data, LLM usage
      metrics, and total end-to-end latency.
- ``RAGChain``: Main async orchestrator exposing ``generate_reply``.

Raises:
    RAGChainError: Raised when ``message_type`` is ``"text"`` with an empty
        payload or when upstream retrieval or LLM generation fails.
"""
from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from dataclasses import dataclass
from typing import Any, Optional, Sequence

from src.core.config import settings
from src.rag.constants import (
    RAG_BASE_SYSTEM_INSTRUCTIONS,
    RAG_DEFAULT_HANDOVER_REPLY,
    RAG_DEFAULT_ORDER_REPLY,
    RAG_DEFAULT_PERSONA_PROMPT,
    RAG_EMPTY_CONTEXT_NOTE,
    RAG_MEDIA_PLACEHOLDER_PREFIX,
)
from src.rag.models.llm_model import LLMResponse, LLMService, LLMServiceError
from src.rag.retrieval.retrieval_pipeline import (
    RetrievalError,
    RetrievalPipeline,
    RetrievedChunk,
)
from src.services.chat_state_service import ChatStateService


# #############################################################################
# CONSTANTS, COMPILED PATTERNS & LOGGER
# #############################################################################


logger = logging.getLogger(__name__)

# checks if message have letters
_HAS_ALNUM_RE: re.Pattern[str] = re.compile(r"[^\W_]", re.UNICODE)
# remove spaces
_WHITESPACE_RE: re.Pattern[str] = re.compile(r"\s+")
# remove all punct marks
_EDGE_PUNCT_RE: re.Pattern[str] = re.compile(r"^[\W_]+|[\W_]+$", re.UNICODE)
# clean handover message
_HANDOVER_MARKER_RE: re.Pattern[str] = re.compile(r"\[\[\s*HANDOVER\s*\]\]",
                                                  re.IGNORECASE,
                                                 )
# extract and clean confirmed order payload
_ORDER_BLOCK_RE: re.Pattern[str] = re.compile(r"\[\[\s*ORDER\s*\]\](.*?)\[\[\s*/\s*ORDER\s*\]\]",
                                              re.IGNORECASE | re.DOTALL,
                                             )
_MARKDOWN_FENCE_RE: re.Pattern[str] = re.compile(r"^```(?:json)?\s*|\s*```$",
                                                 re.IGNORECASE,
                                                )


# #############################################################################
# EXCEPTIONS & DATA MODELS
# #############################################################################


class RAGChainError(Exception):
    """Raised when input validation, retrieval, or LLM generation fails."""


@dataclass(frozen=True, slots=True)
class RAGResponse:
    """Immutable orchestration result with routing flags and latency telemetry."""

    answer: str
    chunks: list[RetrievedChunk]
    retrieval_used: bool
    needs_handover: bool
    llm_response: Optional[LLMResponse]
    total_latency_ms: float
    order_data: Optional[dict[str, Any]] = None


# #############################################################################
# TEXT NORMALIZATION & PROMPT HELPERS
# #############################################################################


def _normalize_trigger_text(text: str) -> str:
    """Clean text so user messages reliably match handover trigger phrases.
    Removes leading and trailing punctuation or spaces, collapses repeated
    internal spaces into a single space, and converts letters to lowercase
    so variations like ``"Handover!"`` or ``"  HANDOVER. "`` match
    ``"handover"``.

    Args:
        text (str): Raw customer message or configured handover phrase.

    Returns:
        str: Cleaned lowercase text ready for exact trigger comparison.
    """

    trimmed = _EDGE_PUNCT_RE.sub("", text.strip())

    if not trimmed:
        return ""

    return _WHITESPACE_RE.sub(" ", trimmed).lower()


def _escape_angle_brackets(text: str) -> str:
    """Escape angle brackets so user input cannot break XML-style prompt tags,
    safe against prompt injection.

    Args:
        text (str): Untrusted user text to place inside prompt delimiters.

    Returns:
        str: Sanitized string safe to embed inside ``<user_query>`` tags.
    """

    return text.replace("<", "&lt;").replace(">", "&gt;")


def _build_media_representation(message_type: str, caption: str) -> str:
    """Build a concise English description for non-text customer messages.

    Args:
        message_type (str): Normalized non-text channel message type (e.g.,
            ``"image"``, ``"audio"``, ``"video"``, ``"document"``).
        caption (str): Optional text caption accompanying the media message.

    Returns:
        str: Structured non-text representation for LLM prompting and history.
    """

    safe_type = message_type or "media"

    if caption:
        return f"{RAG_MEDIA_PLACEHOLDER_PREFIX}{safe_type} message with caption: {caption}]"

    return f"{RAG_MEDIA_PLACEHOLDER_PREFIX}{safe_type} message]"


def _add_context_to_short_query(cleaned_query: str,
                                history: Sequence[dict[str, str]],
                               ) -> str:
    """Add the user's last text message to very short follow-up questions.

    When a customer sends a short question (like "how much?"), search works
    better if we include what they asked about before. If the message is
    short enough and a previous text message exists in history, this puts
    the previous message before the current one.

    Args:
        cleaned_query (str): Trimmed customer message.
        history (Sequence[dict[str, str]]): Previous chat messages in order.

    Returns:
        str: Combined search text if the query is short and has a previous
            text message; otherwise ``cleaned_query`` as is.
    """

    if not history or len(cleaned_query.split()) > settings.RAG_SHORT_QUERY_MAX_WORDS:
        return cleaned_query

    normalized_current = cleaned_query.lower()

    for message in reversed(history):

        if message.get("role") != "user":
            continue

        previous_content = message.get("content", "").strip()

        if (
            not previous_content
            or previous_content.startswith(RAG_MEDIA_PLACEHOLDER_PREFIX)
            or previous_content.lower() == normalized_current
        ):
            continue

        return f"{previous_content} {cleaned_query}"

    return cleaned_query


def _parse_order_signal(raw_answer: str) -> tuple[str, Optional[dict[str, Any]]]:
    """Extract and strip a confirmed ``[[ORDER]]...[[/ORDER]]`` JSON payload.

    Args:
        raw_answer (str): Raw completion text returned by ``LLMService``.

    Returns:
        tuple[str, Optional[dict[str, Any]]]: Tuple of
            ``(cleaned_answer, order_data)`` where any order block is removed
            from the customer-facing reply and valid JSON objects are parsed
            into a dictionary.
    """
    match = _ORDER_BLOCK_RE.search(raw_answer)

    if match is None:
        return (raw_answer.strip(), None)

    raw_json = _MARKDOWN_FENCE_RE.sub("", match.group(1).strip()).strip()
    stripped = _ORDER_BLOCK_RE.sub("", raw_answer).strip()
    
    parsed_order: Optional[dict[str, Any]] = None

    try:
        candidate = json.loads(raw_json)

        if isinstance(candidate, dict) and candidate:
            parsed_order = candidate
        
        elif isinstance(candidate, dict):
            logger.warning("RAG_CHAIN_ORDER_EMPTY_DICT | raw=%r", raw_json[:200])
        
        else:
            logger.warning("RAG_CHAIN_ORDER_NOT_DICT | raw=%r", raw_json[:200])

    except Exception as exc:
        logger.warning(
            "RAG_CHAIN_ORDER_JSON_INVALID | err_type=%s err=%r raw=%r",
            type(exc).__name__, str(exc), raw_json[:200],
        )

    if not stripped:
        if parsed_order is not None:
            return (RAG_DEFAULT_ORDER_REPLY, parsed_order)
        
        logger.error(
            "RAG_CHAIN_ORDER_PARSE_FAILED_EMPTY_REPLY | raw=%r action=returning_raw_answer",
            raw_json[:200],)
        return (raw_answer.strip(), None)

    return (stripped, parsed_order)


def _parse_handover_signal(raw_answer: str) -> tuple[str, bool]:
    """Detect and strip the ``[[HANDOVER]]`` control marker from model output.

    Args:
        raw_answer (str): Raw completion text returned by ``LLMService``.

    Returns:
        tuple[str, bool]: Tuple of ``(cleaned_answer, needs_handover)`` where
            all marker occurrences are stripped and an empty escalation reply
            falls back to ``RAG_DEFAULT_HANDOVER_REPLY``.
    """

    if not _HANDOVER_MARKER_RE.search(raw_answer):
        return (raw_answer.strip(), False)

    stripped = _HANDOVER_MARKER_RE.sub("", raw_answer).strip()

    if not stripped:
        return (RAG_DEFAULT_HANDOVER_REPLY, True)

    return (stripped, True)


def _assemble_message(core_rules: str,
                       persona_prompt: str,
                       history: Sequence[dict[str, str]],
                       context_block: str,
                       user_turn_text: str,
                      ) -> list[dict[str, Any]]:
    """Build the chat message list with isolated core rules and persona.

    Args:
        core_rules (str): Fixed system rules applied across all tenants.
        persona_prompt (Optional[str]): Custom tenant persona instructions,
            or ``None`` to use ``RAG_DEFAULT_PERSONA_PROMPT``.
        history (Sequence[dict[str, str]]): Prior conversation turns.
        context_block (str): Formatted retrieval chunks or empty-context note.
        user_turn_text (str): Current customer query or media placeholder.

    Returns:
        list[dict[str, Any]]: Ordered chat completion messages ready for
            ``LLMService.generate``.
    """

    effective_persona = persona_prompt.strip() or RAG_DEFAULT_PERSONA_PROMPT
    
    system_content = (
        f"<core_rules>\n{core_rules}\n</core_rules>\n\n"
        f"<persona>\n{effective_persona}\n</persona>"
    )

    safe_query = _escape_angle_brackets(user_turn_text)
    
    user_content = (
        f"<context>\n{context_block}\n</context>\n\n"
        f"<user_query>\n{safe_query}\n</user_query>"
    )

    return [
        {"role": "system", "content": system_content},
        *history,
        {"role": "user", "content": user_content},
    ]


# #############################################################################
# ASYNC RAG CHAIN ORCHESTRATOR
# #############################################################################


class RAGChain:
    """Low-latency async RAG orchestrator with triage, history, and handover."""

    def __init__(self,
                 retrieval_pipeline: RetrievalPipeline,
                 llm_service: LLMService,
                 chat_state_service: ChatStateService,
                 handover_triggers: Sequence[str] = settings.RAG_HANDOVER_TRIGGERS,
                ) -> None:
        """Initialize the RAG chain with pre-constructed async service dependencies.

        Args:
            retrieval_pipeline (RetrievalPipeline): Hybrid Qdrant retrieval
                and context formatting pipeline.
            llm_service (LLMService): Fault-tolerant async LLM client wrapper.
            chat_state_service (ChatStateService): Redis service managing
                per-session chat history.
            handover_triggers (Sequence[str]): Configurable trigger phrases that
                immediately escalate to a human agent without calling retrieval
                or the LLM.
        """

        self._retrieval_pipeline = retrieval_pipeline
        self._llm_service = llm_service
        self._chat_state_service = chat_state_service
        self._handover_triggers: frozenset[str] = frozenset(
            normalized
            for trigger in handover_triggers
            if (normalized := _normalize_trigger_text(trigger))
        )

    def _is_direct_handover(self, cleaned_query: str) -> bool:
        """Check whether a normalized text message matches a handover trigger.

        Args:
            cleaned_query (str): Trimmed customer text message.

        Returns:
            bool: ``True`` if the message matches any configured handover
                trigger phrase.
        """

        if not cleaned_query or not self._handover_triggers:
            return False

        return _normalize_trigger_text(cleaned_query) in self._handover_triggers

    async def _clear_chat_history(self,
                                  tenant_id: str,
                                  channel: str,
                                  customer_id: str,) -> None:
        """Clear session chat history on handover without failing the response.

        Args:
            tenant_id (str): Pre-validated business tenant identifier.
            channel (str): Pre-validated messaging channel identifier.
            customer_id (str): Pre-validated end-user identifier.
        """

        try:
            await self._chat_state_service.clear_chat_history(tenant_id=tenant_id,
                                                              channel=channel,
                                                              customer_id=customer_id,
                                                             )

        except Exception as exc:
            logger.warning("RAG_CHAIN_CLEAR_HISTORY_FAILED | tenant=%s channel=%s err_type=%s err=%r",
                           tenant_id,
                           channel,
                           type(exc).__name__,
                           str(exc),
                          )

    async def _append_to_message_history(self,
                                tenant_id: str,
                                channel: str,
                                customer_id: str,
                                user_content: str,
                                assistant_content: str,
                               ) -> None:
        """Save the user message and bot reply to chat history safely.

        Appends the latest question and assistant answer to Redis. If saving
        fails due to a Redis error, it logs a warning instead of raising an
        exception so the customer still receives their reply.
        
        Args:
            tenant_id (str): Pre-validated business tenant identifier.
            channel (str): Pre-validated messaging channel identifier.
            customer_id (str): Pre-validated end-user identifier.
            user_content (str): Customer message text or media placeholder.
            assistant_content (str): Final cleaned assistant reply.
        """

        try:
            await self._chat_state_service.append_messages(tenant_id=tenant_id,
                                                           channel=channel,
                                                           customer_id=customer_id,
                                                           messages=(
                                                               {"role": "user", "content": user_content},
                                                               {"role": "assistant", "content": assistant_content},
                                                           ),
                                                          )

        except Exception as exc:
            logger.warning("RAG_CHAIN_APPEND_HISTORY_FAILED | tenant=%s channel=%s err_type=%s err=%r",
                           tenant_id,
                           channel,
                           type(exc).__name__,
                           str(exc),
                          )


    async def generate_reply(self,
                             tenant_id: str,
                             channel: str,
                             customer_id: str,
                             query: str,
                             message_type: str = "text",
                             tenant_persona_prompt: Optional[str] = None,
                             top_k: Optional[int] = None,
                             doc_id: Optional[str] = None,
                            ) -> RAGResponse:
        """Execute end-to-end RAG orchestration for a single customer message.

        Args:
            tenant_id (str): Pre-validated business tenant identifier.
            channel (str): Pre-validated channel name (e.g., ``"whatsapp"``).
            customer_id (str): Pre-validated customer platform identifier.
            query (str): Customer text message or media
                caption.
            message_type (str): Incoming message modality; anything other than
                ``"text"`` bypasses retrieval completely.
            tenant_persona_prompt (optional[str]): Optional tenant-specific persona
                instructions appended after static base rules.
            top_k (Optional[int]): Optional override for retrieved chunk count.
            doc_id (Optional[str]): Optional document filter for retrieval.

        Returns:
            RAGResponse: Generated reply, retrieved chunks, routing flags,
                extracted order data if confirmed, LLM usage metrics, and total
                elapsed latency.

        Raises:
            RAGChainError: If a text message is empty or if retrieval or LLM
                generation fails with an unrecoverable error.
        """

        started_at = time.perf_counter()
        
        normalized_type = (message_type or "text").strip().lower()
        is_text_message: bool = normalized_type == "text"
        
        cleaned_query = query.strip()

        if len(cleaned_query) > settings.RAG_MAX_QUERY_CHARS:
            cleaned_query = cleaned_query[:settings.RAG_MAX_QUERY_CHARS]

        if is_text_message and not cleaned_query:
            raise RAGChainError("Text message query must not be empty.")

        if is_text_message and self._is_direct_handover(cleaned_query):
            await self._clear_chat_history(tenant_id=tenant_id,
                                           channel=channel,
                                           customer_id=customer_id,
                                          )
            
            elapsed_ms = round((time.perf_counter() - started_at) * 1000.0, 2)

            logger.info("RAG_CHAIN_DIRECT_HANDOVER | tenant=%s channel=%s latency_ms=%.1f",
                        tenant_id,
                        channel,
                        elapsed_ms,
                       )

            return RAGResponse(answer=RAG_DEFAULT_HANDOVER_REPLY,
                               chunks=[],
                               retrieval_used=False,
                               needs_handover=True,
                               llm_response=None,
                               total_latency_ms=elapsed_ms,
                               order_data=None,
                              )

        should_retrieve = is_text_message and bool(_HAS_ALNUM_RE.search(cleaned_query))
        is_short_query = (
            should_retrieve
            and len(cleaned_query.split()) <= settings.RAG_SHORT_QUERY_MAX_WORDS
        )

        history: list[dict[str, str]] = []
        chunks: list[RetrievedChunk] = []

        try:

            if should_retrieve and not is_short_query:
                history, chunks = await asyncio.gather(self._chat_state_service.get_chat_history(tenant_id=tenant_id,
                                                                                                 channel=channel,
                                                                                                 customer_id=customer_id,
                                                                                                ),
                                                       self._retrieval_pipeline.retrieve(query=cleaned_query,
                                                                                         user_id=tenant_id,
                                                                                         top_k=top_k,
                                                                                         doc_id=doc_id,
                                                                                        ),
                                                      )

            elif should_retrieve:
                history = await self._chat_state_service.get_chat_history(tenant_id=tenant_id,
                                                                          channel=channel,
                                                                          customer_id=customer_id,
                                                                         )
                
                enriched_query = _add_context_to_short_query(cleaned_query=cleaned_query,
                                                     history=history,
                                                    )
                
                chunks = await self._retrieval_pipeline.retrieve(query=enriched_query,
                                                                 user_id=tenant_id,
                                                                 top_k=top_k,
                                                                 doc_id=doc_id,
                                                                )

            else:
                history = await self._chat_state_service.get_chat_history(tenant_id=tenant_id,
                                                                          channel=channel,
                                                                          customer_id=customer_id,
                                                                         )

        except RetrievalError as exc:
            logger.error("RAG_CHAIN_RETRIEVAL_FAILED | tenant=%s channel=%s err=%r",
                         tenant_id,
                         channel,
                         str(exc),
                        )

            raise RAGChainError(f"Knowledge retrieval failed: {exc}") from exc

        user_turn_text = (
            cleaned_query
            if is_text_message
            else _build_media_representation(normalized_type, cleaned_query)
        )

        context_block = (
            self._retrieval_pipeline.format_context(chunks)
            if chunks
            else RAG_EMPTY_CONTEXT_NOTE
        )

        effective_persona = (tenant_persona_prompt.strip()
                             if tenant_persona_prompt and tenant_persona_prompt.strip()
                             else RAG_DEFAULT_PERSONA_PROMPT
                             )
        
        core_rules = f"{RAG_BASE_SYSTEM_INSTRUCTIONS}"
        
        message = _assemble_message(core_rules=core_rules,
                                      persona_prompt=effective_persona,
                                      history=history,
                                      context_block=context_block,
                                      user_turn_text=user_turn_text)
        

        try:
            llm_response = await self._llm_service.generate(messages=message)

        except LLMServiceError as exc:
            logger.error("RAG_CHAIN_GENERATION_FAILED | tenant=%s channel=%s err=%r",
                         tenant_id,
                         channel,
                         str(exc),
                        )

            raise RAGChainError(f"LLM response generation failed: {exc}") from exc

        without_order_answer, order_data = _parse_order_signal(llm_response.content)
        clean_answer, needs_handover = _parse_handover_signal(without_order_answer)

        if needs_handover:
            await self._clear_chat_history(tenant_id=tenant_id,
                                           channel=channel,
                                           customer_id=customer_id,
                                          )

        else:
            await self._append_to_message_history(tenant_id=tenant_id,
                                         channel=channel,
                                         customer_id=customer_id,
                                         user_content=user_turn_text,
                                         assistant_content=clean_answer,
                                        )

        elapsed_ms = round((time.perf_counter() - started_at) * 1000.0, 2)

        logger.info("RAG_CHAIN_OK | tenant=%s channel=%s retrieval=%s chunks=%d handover=%s order=%s latency_ms=%.1f",
                    tenant_id,
                    channel,
                    should_retrieve,
                    len(chunks),
                    needs_handover,
                    order_data is not None,
                    elapsed_ms,
                   )

        return RAGResponse(answer=clean_answer,
                           chunks=chunks,
                           retrieval_used=should_retrieve,
                           needs_handover=needs_handover,
                           llm_response=llm_response,
                           total_latency_ms=elapsed_ms,
                           order_data=order_data,)