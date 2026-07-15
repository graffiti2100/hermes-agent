"""Safe, request-scoped observability for Codex Responses SSE streams.

This module observes transport and parser lifecycle boundaries without changing
request payloads, timeout values, retry policy, or SSE parser output. Durations
use a monotonic nanosecond clock; only a separate UTC correlation timestamp is
written to logs. Prompt/response content and credential-bearing headers are
never captured.
"""

from __future__ import annotations

import hashlib
import json
import logging
import threading
import time
from datetime import datetime, timezone
from typing import Any, Callable

import httpx

logger = logging.getLogger(__name__)


def _field(value: Any, name: str, default: Any = None) -> Any:
    if isinstance(value, dict):
        return value.get(name, default)
    return getattr(value, name, default)


def _optional_nonnegative_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return max(0, parsed)


def _ms(end_ns: int | None, start_ns: int | None) -> float | None:
    if end_ns is None or start_ns is None:
        return None
    return round(max(0, end_ns - start_ns) / 1_000_000, 3)


def request_structure(api_kwargs: dict[str, Any]) -> dict[str, int]:
    """Return content-free structural counts for one Responses request."""
    input_value = api_kwargs.get("input")
    tools = api_kwargs.get("tools")
    instructions = api_kwargs.get("instructions")
    counts = {
        "input_items": len(input_value) if isinstance(input_value, list) else int(input_value is not None),
        "tool_count": len(tools) if isinstance(tools, list) else int(tools is not None),
        "image_count": 0,
        "image_data_bytes": 0,
        "tool_result_count": 0,
        "tool_result_bytes": 0,
        "max_tool_result_bytes": 0,
    }
    for key, value in (("instructions_bytes", instructions), ("tool_schema_bytes", tools)):
        try:
            counts[key] = len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) if value is not None else 0
        except (TypeError, ValueError):
            counts[key] = len(str(value).encode("utf-8")) if value is not None else 0

    stack = [input_value]
    while stack:
        item = stack.pop()
        if isinstance(item, dict):
            item_type = str(item.get("type") or "").lower()
            if "image" in item_type or "image_url" in item:
                counts["image_count"] += 1
                image_value = item.get("image_url", item.get("url", item.get("data")))
                if image_value is not None:
                    counts["image_data_bytes"] += len(str(image_value).encode("utf-8"))
            if item_type in {"function_call_output", "tool_result", "tool_output"}:
                counts["tool_result_count"] += 1
                output_value = item.get("output", item.get("content", item.get("result")))
                if output_value is not None:
                    try:
                        output_bytes = len(json.dumps(output_value, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
                    except (TypeError, ValueError):
                        output_bytes = len(str(output_value).encode("utf-8"))
                    counts["tool_result_bytes"] += output_bytes
                    counts["max_tool_result_bytes"] = max(counts["max_tool_result_bytes"], output_bytes)
            stack.extend(item.values())
        elif isinstance(item, list):
            stack.extend(item)
    return counts


class ObservedSyncByteStream(httpx.SyncByteStream):
    """Transparent raw-body stream observer.

    Every byte chunk is yielded exactly once and unmodified. Observation is
    deliberately fail-open: instrumentation errors never prevent the original
    bytes from reaching httpx/OpenAI's existing decoding and SSE parser path.
    """

    def __init__(self, original_stream: Any, trace: "CodexStreamTrace") -> None:
        self._original_stream = original_stream
        self._trace = trace

    def __iter__(self):
        for chunk in self._original_stream:
            try:
                self._trace.record_raw_body_chunk(chunk)
            except Exception:
                logger.debug("Codex raw-body observation failed", exc_info=True)
            yield chunk

    def close(self) -> None:
        close = getattr(self._original_stream, "close", None)
        if callable(close):
            close()


class CodexStreamTrace:
    """Thread-safe lifecycle trace for one outer Codex request attempt."""

    def __init__(
        self,
        *,
        provider: str,
        endpoint_type: str,
        model: str,
        reasoning_effort: str | None,
        attempt_number: int,
        retry_reason: str,
        logical_request_id: str | None = None,
        structure: dict[str, int] | None = None,
        estimated_context_tokens: int | None = None,
        clock_ns: Callable[[], int] = time.monotonic_ns,
        started_utc: str | None = None,
        emit_summary: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self.provider = str(provider or "")
        self.endpoint_type = str(endpoint_type or "responses_compatible")
        self.model = str(model or "unknown")
        self.reasoning_effort = reasoning_effort
        self.attempt_number = max(1, int(attempt_number or 1))
        self.retry_reason = str(retry_reason or "initial")
        self.logical_request_id = str(logical_request_id or "")[:160] or None
        self.structure = dict(structure or {})
        self.estimated_context_tokens = _optional_nonnegative_int(estimated_context_tokens)
        self._clock_ns = clock_ns
        self.started_utc = started_utc or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        self._emit_summary = emit_summary
        self._lock = threading.RLock()

        self.request_started_at = self._clock_ns()
        self.response_headers_received_at: int | None = None
        self.first_body_byte_received_at: int | None = None
        self.first_valid_sse_received_at: int | None = None
        self.first_output_token_received_at: int | None = None
        self.last_valid_sse_received_at: int | None = None
        self.response_completed_at: int | None = None
        self.request_failed_at: int | None = None
        self.request_cancelled_at: int | None = None

        self.http_status: int | None = None
        self.request_id: str | None = None
        self.cf_ray_id: str | None = None
        self.request_fingerprint: str | None = None
        self.request_body_bytes: int | None = None
        self.transport_observers_attached = False
        self.raw_body_chunk_count = 0
        self.sse_event_count = 0
        self.max_event_gap_ns = 0
        self.first_output_kind: str | None = None
        self.watchdog_name: str | None = None
        self.watchdog_limit_seconds: float | None = None
        self._forced_outcome: str | None = None
        self._summary: dict[str, Any] | None = None

    @property
    def finalized(self) -> bool:
        with self._lock:
            return self._summary is not None

    def record_headers(self, *, status_code: Any = None, request_id: Any = None) -> None:
        with self._lock:
            if self.response_headers_received_at is None:
                self.response_headers_received_at = self._clock_ns()
            parsed_status = _optional_nonnegative_int(status_code)
            if parsed_status is not None:
                self.http_status = parsed_status
            if request_id:
                self.request_id = str(request_id)[:160]

    def observe_request(self, request: Any) -> None:
        """Fingerprint the exact serialized request body without retaining it."""
        try:
            content = getattr(request, "content", b"") or b""
            if isinstance(content, str):
                content = content.encode("utf-8")
            elif not isinstance(content, bytes):
                content = bytes(content)
            with self._lock:
                self.request_body_bytes = len(content)
                self.request_fingerprint = hashlib.sha256(content).hexdigest()
        except Exception:
            logger.debug("Codex request fingerprint observation failed", exc_info=True)

    def observe_response(self, response: Any) -> None:
        """httpx response hook: headers are available, body is not yet consumed."""
        headers = getattr(response, "headers", None) or {}
        request_id = None
        for name in ("x-request-id", "request-id"):
            try:
                request_id = headers.get(name)
            except Exception:
                request_id = None
            if request_id:
                break
        self.record_headers(
            status_code=getattr(response, "status_code", None),
            request_id=request_id,
        )
        try:
            cf_ray_id = headers.get("cf-ray")
        except Exception:
            cf_ray_id = None
        if cf_ray_id:
            with self._lock:
                self.cf_ray_id = str(cf_ray_id)[:160]
        try:
            stream = getattr(response, "stream", None)
            if stream is not None and not isinstance(stream, ObservedSyncByteStream):
                response.stream = ObservedSyncByteStream(stream, self)
        except Exception:
            logger.debug("Codex response stream wrapping failed", exc_info=True)

    def record_raw_body_chunk(self, chunk: bytes) -> None:
        del chunk  # Content is intentionally never inspected or retained.
        with self._lock:
            now = self._clock_ns()
            if self.first_body_byte_received_at is None:
                self.first_body_byte_received_at = now
            self.raw_body_chunk_count += 1

    def record_valid_sse(self) -> None:
        with self._lock:
            now = self._clock_ns()
            previous = self.last_valid_sse_received_at
            if self.first_valid_sse_received_at is None:
                self.first_valid_sse_received_at = now
            if previous is not None:
                self.max_event_gap_ns = max(self.max_event_gap_ns, now - previous)
            self.last_valid_sse_received_at = now
            self.sse_event_count += 1

    def record_first_output_token(self, kind: str = "visible_text") -> None:
        with self._lock:
            if self.first_output_token_received_at is None:
                self.first_output_token_received_at = self._clock_ns()
                self.first_output_kind = str(kind or "visible_text")

    def mark_transport_observers_attached(self) -> None:
        with self._lock:
            self.transport_observers_attached = True

    def set_watchdog(self, *, name: str, limit_seconds: float, outcome: str | None = None) -> None:
        with self._lock:
            self.watchdog_name = str(name)
            self.watchdog_limit_seconds = float(limit_seconds)
            self._forced_outcome = outcome

    def mark_cancelled(self) -> None:
        with self._lock:
            if self.request_cancelled_at is None:
                self.request_cancelled_at = self._clock_ns()
            self._forced_outcome = "cancelled"

    def timeout_outcome(self) -> str:
        with self._lock:
            if self.response_headers_received_at is None:
                return "headers_timeout"
            if self.first_body_byte_received_at is None:
                return "first_body_timeout"
            if self.first_valid_sse_received_at is None:
                return "first_sse_timeout"
            return "event_stale_timeout"

    def classify_error(self, error: BaseException | None) -> str:
        if error is None:
            return "unknown_error"
        if isinstance(error, InterruptedError):
            return "cancelled"
        status = self.http_status
        response = getattr(error, "response", None)
        response_status = getattr(response, "status_code", None)
        if status is not None and status >= 400:
            return "http_error"
        if isinstance(response_status, int) and response_status >= 400:
            return "http_error"
        name = type(error).__name__.lower()
        if any(marker in name for marker in ("decode", "parse", "validation", "json")):
            return "parse_error"
        return "unknown_error"

    def _usage(self, response: Any) -> tuple[int | None, int | None, int | None]:
        usage = _field(response, "usage")
        input_tokens = _optional_nonnegative_int(_field(usage, "input_tokens"))
        output_tokens = _optional_nonnegative_int(_field(usage, "output_tokens"))
        details = _field(usage, "input_tokens_details")
        cached_tokens = _optional_nonnegative_int(_field(details, "cached_tokens"))
        return input_tokens, cached_tokens, output_tokens

    def finalize(
        self,
        *,
        outcome: str | None = None,
        response: Any = None,
        error: BaseException | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            if self._summary is not None:
                return self._summary

            now = self._clock_ns()
            final_outcome = self._forced_outcome or outcome
            if final_outcome == "cancelled":
                self.request_cancelled_at = self.request_cancelled_at or now
                terminal_at = self.request_cancelled_at
            elif final_outcome == "completed":
                self.response_completed_at = self.response_completed_at or now
                terminal_at = self.response_completed_at
            else:
                self.request_failed_at = self.request_failed_at or now
                terminal_at = self.request_failed_at
                if not final_outcome:
                    final_outcome = self.classify_error(error)

            input_tokens, cached_tokens, output_tokens = self._usage(response)
            self._summary = {
                "event": "codex_stream_summary",
                "timestamp_utc": self.started_utc,
                "provider": self.provider,
                "endpoint_type": self.endpoint_type,
                "model": self.model,
                "reasoning_effort": self.reasoning_effort,
                "logical_request_id": self.logical_request_id,
                "attempt": self.attempt_number,
                "retry_reason": self.retry_reason,
                "request_fingerprint": self.request_fingerprint,
                "body_bytes": self.request_body_bytes,
                "transport_observers_attached": self.transport_observers_attached,
                "estimated_context_tokens": self.estimated_context_tokens,
                **self.structure,
                "http_status": self.http_status,
                "request_id": self.request_id,
                "cf_ray_id": self.cf_ray_id,
                "headers_ms": _ms(self.response_headers_received_at, self.request_started_at),
                "first_body_ms": _ms(self.first_body_byte_received_at, self.request_started_at),
                "first_sse_ms": _ms(self.first_valid_sse_received_at, self.request_started_at),
                "first_token_ms": _ms(self.first_output_token_received_at, self.request_started_at),
                "first_output_kind": self.first_output_kind,
                "stream_duration_ms": _ms(terminal_at, self.first_valid_sse_received_at),
                "total_ms": _ms(terminal_at, self.request_started_at),
                "max_event_gap_ms": round(self.max_event_gap_ns / 1_000_000, 3),
                "raw_body_chunks": self.raw_body_chunk_count,
                "sse_events": self.sse_event_count,
                "input_tokens": input_tokens,
                "cached_input_tokens": cached_tokens,
                "output_tokens": output_tokens,
                "outcome": final_outcome or "unknown_error",
                "watchdog_name": self.watchdog_name,
                "watchdog_limit_seconds": self.watchdog_limit_seconds,
                "error_type": type(error).__name__ if error is not None else None,
            }
            summary = self._summary

        try:
            if self._emit_summary is not None:
                self._emit_summary(summary)
            else:
                logger.info("%s", json.dumps(summary, sort_keys=True, separators=(",", ":")))
        except Exception:
            logger.debug("Codex stream summary emission failed", exc_info=True)
        return summary


def attach_codex_transport_observers(openai_client: Any, trace: CodexStreamTrace) -> bool:
    """Attach request and response hooks to one request-scoped client."""
    try:
        http_client = getattr(openai_client, "_client", None)
        hooks = getattr(http_client, "event_hooks", None)
        if not isinstance(hooks, dict):
            return False
        request_hooks = hooks.setdefault("request", [])
        response_hooks = hooks.setdefault("response", [])
        if trace.observe_request not in request_hooks:
            request_hooks.append(trace.observe_request)
        if trace.observe_response not in response_hooks:
            response_hooks.append(trace.observe_response)
        trace.mark_transport_observers_attached()
        return True
    except Exception:
        logger.debug("Codex response observer attachment failed", exc_info=True)
        return False


def attach_codex_response_observer(openai_client: Any, trace: CodexStreamTrace) -> bool:
    """Backward-compatible alias for callers that only named response hooks."""
    return attach_codex_transport_observers(openai_client, trace)


def endpoint_type_for(provider: str, base_url: str) -> str:
    """Return a coarse endpoint class without retaining or logging a URL."""
    from urllib.parse import urlsplit

    try:
        host = (urlsplit(str(base_url or "")).hostname or "").lower()
    except Exception:
        host = ""
    provider_name = str(provider or "").lower()
    if provider_name == "openai-codex" or host == "chatgpt.com":
        return "chatgpt_codex"
    if host.endswith("githubcopilot.com") or host == "models.github.ai":
        return "github_copilot_responses"
    if provider_name in {"xai", "xai-oauth"} or host == "api.x.ai":
        return "xai_responses"
    return "responses_compatible"


def reasoning_effort_from(api_kwargs: dict[str, Any]) -> str | None:
    reasoning = api_kwargs.get("reasoning")
    if isinstance(reasoning, dict):
        effort = reasoning.get("effort")
        if effort is not None:
            return str(effort)
    effort = api_kwargs.get("reasoning_effort")
    return str(effort) if effort is not None else None


def aggregate_attempt_summaries(summaries: Any) -> dict[str, Any]:
    """Build content-free diagnostics across all attempts of one request."""
    attempts = [item for item in summaries if isinstance(item, dict)] if isinstance(summaries, list) else []
    fingerprints = [item.get("request_fingerprint") for item in attempts if item.get("request_fingerprint")]
    same_fingerprint = None
    if len(attempts) >= 2 and len(fingerprints) == len(attempts):
        same_fingerprint = len(set(fingerprints)) == 1
    return {
        "attempts": len(attempts),
        "attempt_waits_ms": [item.get("total_ms") for item in attempts],
        "attempt_errors": [item.get("outcome") for item in attempts],
        "same_request_fingerprint": same_fingerprint,
    }


__all__ = [
    "CodexStreamTrace",
    "ObservedSyncByteStream",
    "aggregate_attempt_summaries",
    "attach_codex_response_observer",
    "attach_codex_transport_observers",
    "endpoint_type_for",
    "reasoning_effort_from",
    "request_structure",
]
