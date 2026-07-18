"""Content-free request pressure snapshots and shadow-only calibration.

This module is deliberately observational.  It never changes the production
compression decision.  Snapshots are captured from the materialized provider
kwargs, paired to final usage by an exact request-attempt id, and evaluated by
an explicitly labelled scalar shadow model for replay comparison only.
"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import asdict, dataclass
import hashlib
import json
import logging
import math
from typing import Any, Mapping
from urllib.parse import urlsplit

logger = logging.getLogger(__name__)

_SCHEMA_VERSION = "request-pressure-v1"
_PROJECTION_METHOD = "scalar_1to1_shadow_only"
_MAX_PENDING = 16


def _canonical_bytes(value: Any) -> bytes:
    try:
        text = json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=lambda item: repr(item),
        )
    except Exception:
        text = repr(value)
    return text.encode("utf-8", errors="replace")


def _digest(value: Any) -> str:
    return hashlib.sha256(_canonical_bytes(value)).hexdigest()


def _byte_len(value: Any) -> int:
    return len(_canonical_bytes(value))


def _host(base_url: str) -> str:
    parsed = urlsplit(str(base_url or ""))
    return (parsed.netloc or parsed.path.split("/", 1)[0]).lower()


def _endpoint(base_url: str) -> str:
    parsed = urlsplit(str(base_url or ""))
    if parsed.netloc:
        return f"{parsed.scheme.lower()}://{parsed.netloc.lower()}{parsed.path.rstrip('/')}"
    return parsed.path.rstrip('/').lower()


def _message_items(api_kwargs: Mapping[str, Any]) -> list[Any]:
    value = api_kwargs.get("messages")
    if not isinstance(value, list):
        value = api_kwargs.get("input")
    return value if isinstance(value, list) else []


def _content_parts(value: Any):
    if isinstance(value, list):
        for item in value:
            yield from _content_parts(item)
    elif isinstance(value, dict):
        yield value
        for key, item in value.items():
            if key not in {"image_url", "url", "data"}:
                yield from _content_parts(item)


def _image_descriptor(part: Mapping[str, Any]) -> tuple[str, int] | None:
    part_type = str(part.get("type") or "").lower()
    if "image" not in part_type and not any(k in part for k in ("image_url", "input_image")):
        return None
    source = part.get("image_url", part.get("input_image", part.get("url", part.get("data", ""))))
    if isinstance(source, dict):
        source = source.get("url", source.get("data", ""))
    raw = str(source or "")
    encoded_bytes = len(raw.encode("utf-8", errors="replace"))
    descriptor = {
        "type": part_type,
        "source_digest": hashlib.sha256(raw.encode("utf-8", errors="replace")).hexdigest(),
        "encoded_bytes": encoded_bytes,
        "detail": part.get("detail"),
        "mime_type": part.get("mime_type") or part.get("media_type"),
    }
    return _digest(descriptor), encoded_bytes


def _measure_messages(messages: list[Any]) -> dict[str, Any]:
    ordinary_text_bytes = 0
    tool_result_count = 0
    tool_result_bytes = 0
    image_descriptors: list[str] = []
    image_data_bytes = 0

    for message in messages:
        if not isinstance(message, dict):
            ordinary_text_bytes += len(str(message).encode("utf-8", errors="replace"))
            continue
        role = str(message.get("role") or "").lower()
        msg_type = str(message.get("type") or "").lower()
        is_tool_result = role == "tool" or msg_type in {
            "function_call_output",
            "computer_call_output",
            "tool_result",
        }
        content = message.get("content", message.get("output", ""))
        if is_tool_result:
            tool_result_count += 1
            tool_result_bytes += _byte_len(content)
        else:
            ordinary_text_bytes += _byte_len(content)
        for part in _content_parts(content):
            descriptor = _image_descriptor(part)
            if descriptor is not None:
                image_descriptors.append(descriptor[0])
                image_data_bytes += descriptor[1]

    return {
        "ordinary_text_bytes": ordinary_text_bytes,
        "tool_result_count": tool_result_count,
        "tool_result_bytes": tool_result_bytes,
        "image_count": len(image_descriptors),
        "image_data_bytes": image_data_bytes,
        "image_payload_digest": _digest(image_descriptors),
    }


@dataclass(frozen=True)
class RequestPressureSnapshot:
    request_id: str
    turn_id: str
    session_id: str
    model: str
    provider: str
    base_url_host: str
    base_url_endpoint: str
    api_mode: str
    auth_mode: str
    attempt: int
    context_length: int
    output_reserve: int
    threshold_tokens: int
    rough_tokens: int
    legacy_decision: str
    legacy_reason: str
    schema_version: str
    transcript_revision: str
    request_structure_digest: str
    system_prompt_digest: str
    tool_schema_digest: str
    response_format_digest: str
    cache_policy_digest: str
    image_payload_digest: str
    message_count: int
    ordinary_text_bytes: int
    tool_result_count: int
    tool_result_bytes: int
    image_count: int
    image_data_bytes: int
    tool_schema_bytes: int
    system_prompt_bytes: int
    response_format_bytes: int
    text_rough_tokens: int
    tool_result_rough_tokens: int
    image_rough_tokens: int
    tool_schema_rough_tokens: int
    system_prompt_rough_tokens: int

    def to_log_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ShadowPressureDecision:
    compatible: bool
    shadow_decision: str
    invalidation_reason: str | None
    projected_prompt_tokens: int | None
    rough_delta_tokens: int | None
    projection_method: str

    def to_log_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class PairedPressureObservation:
    snapshot: RequestPressureSnapshot
    prompt_tokens: int
    completion_tokens: int
    total_tokens: int
    cache_read_tokens: int
    cache_write_tokens: int
    sequence: int

    def to_log_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.snapshot.request_id,
            "session_id": self.snapshot.session_id,
            "model": self.snapshot.model,
            "provider": self.snapshot.provider,
            "base_url_host": self.snapshot.base_url_host,
            "api_mode": self.snapshot.api_mode,
            "rough_tokens": self.snapshot.rough_tokens,
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "total_tokens": self.total_tokens,
            "cache_read_tokens": self.cache_read_tokens,
            "cache_write_tokens": self.cache_write_tokens,
            "rough_minus_real_tokens": self.snapshot.rough_tokens - self.prompt_tokens,
            "sequence": self.sequence,
            "schema_version": self.snapshot.schema_version,
        }


def build_request_pressure_snapshot(
    *,
    request_id: str,
    turn_id: str,
    session_id: str,
    model: str,
    provider: str,
    base_url: str,
    api_mode: str,
    auth_mode: str = "",
    attempt: int,
    context_length: int,
    output_reserve: int,
    threshold_tokens: int,
    rough_tokens: int,
    legacy_decision: str,
    legacy_reason: str,
    api_kwargs: Mapping[str, Any],
) -> RequestPressureSnapshot:
    messages = _message_items(api_kwargs)
    measured = _measure_messages(messages)
    instructions = api_kwargs.get("instructions", "")
    if not instructions:
        instructions = [
            message.get("content")
            for message in messages
            if isinstance(message, dict) and message.get("role") == "system"
        ]
    tools = api_kwargs.get("tools") or []
    response_format = api_kwargs.get("response_format") or (
        api_kwargs.get("text", {}).get("format")
        if isinstance(api_kwargs.get("text"), dict)
        else None
    )
    cache_policy = {
        key: api_kwargs.get(key)
        for key in ("store", "prompt_cache_key", "prompt_cache_retention", "cache_control")
        if key in api_kwargs
    }
    # Exclude headers, credentials, and provider-client metadata from all
    # digests.  These fingerprints describe request structure/content only.
    request_structure = {
        "messages": messages,
        "instructions": instructions,
        "tools": tools,
        "response_format": response_format,
        "cache_policy": cache_policy,
    }
    tool_schema_bytes = _byte_len(tools)
    system_prompt_bytes = _byte_len(instructions)
    response_format_bytes = _byte_len(response_format)

    return RequestPressureSnapshot(
        request_id=str(request_id),
        turn_id=str(turn_id),
        session_id=str(session_id),
        model=str(model),
        provider=str(provider),
        base_url_host=_host(base_url),
        base_url_endpoint=_endpoint(base_url),
        api_mode=str(api_mode),
        auth_mode=str(auth_mode),
        attempt=max(1, int(attempt or 1)),
        context_length=max(0, int(context_length or 0)),
        output_reserve=max(0, int(output_reserve or 0)),
        threshold_tokens=max(0, int(threshold_tokens or 0)),
        rough_tokens=max(0, int(rough_tokens or 0)),
        legacy_decision=str(legacy_decision),
        legacy_reason=str(legacy_reason),
        schema_version=_SCHEMA_VERSION,
        transcript_revision=_digest(messages),
        request_structure_digest=_digest(request_structure),
        system_prompt_digest=_digest(instructions),
        tool_schema_digest=_digest(tools),
        response_format_digest=_digest(response_format),
        cache_policy_digest=_digest(cache_policy),
        image_payload_digest=measured["image_payload_digest"],
        message_count=len(messages),
        ordinary_text_bytes=measured["ordinary_text_bytes"],
        tool_result_count=measured["tool_result_count"],
        tool_result_bytes=measured["tool_result_bytes"],
        image_count=measured["image_count"],
        image_data_bytes=measured["image_data_bytes"],
        tool_schema_bytes=tool_schema_bytes,
        system_prompt_bytes=system_prompt_bytes,
        response_format_bytes=response_format_bytes,
        text_rough_tokens=math.ceil(measured["ordinary_text_bytes"] / 4),
        tool_result_rough_tokens=math.ceil(measured["tool_result_bytes"] / 4),
        image_rough_tokens=measured["image_count"] * 1500,
        tool_schema_rough_tokens=math.ceil(tool_schema_bytes / 4),
        system_prompt_rough_tokens=math.ceil(system_prompt_bytes / 4),
    )


def _compatibility_reason(
    current: RequestPressureSnapshot,
    previous: RequestPressureSnapshot,
) -> str | None:
    fields = (
        ("session_id", "session_changed"),
        ("model", "model_changed"),
        ("provider", "provider_changed"),
        ("base_url_endpoint", "endpoint_changed"),
        ("api_mode", "api_mode_changed"),
        ("auth_mode", "auth_mode_changed"),
        ("schema_version", "request_schema_changed"),
        ("context_length", "context_length_changed"),
        ("output_reserve", "output_reserve_changed"),
        ("system_prompt_digest", "system_prompt_changed"),
        ("tool_schema_digest", "tool_schema_changed"),
        ("response_format_digest", "response_format_changed"),
        ("cache_policy_digest", "cache_policy_changed"),
        ("image_payload_digest", "image_payload_changed"),
    )
    for field, reason in fields:
        if getattr(current, field) != getattr(previous, field):
            return reason
    return None


def evaluate_shadow_pressure(
    current: RequestPressureSnapshot,
    *,
    previous_snapshot: RequestPressureSnapshot | None,
    previous_prompt_tokens: int,
) -> ShadowPressureDecision:
    if previous_snapshot is None or int(previous_prompt_tokens or 0) <= 0:
        return ShadowPressureDecision(
            compatible=False,
            shadow_decision="rough_fallback",
            invalidation_reason="missing_paired_usage",
            projected_prompt_tokens=None,
            rough_delta_tokens=None,
            projection_method=_PROJECTION_METHOD,
        )
    reason = _compatibility_reason(current, previous_snapshot)
    if reason:
        return ShadowPressureDecision(
            compatible=False,
            shadow_decision="rough_fallback",
            invalidation_reason=reason,
            projected_prompt_tokens=None,
            rough_delta_tokens=None,
            projection_method=_PROJECTION_METHOD,
        )
    rough_delta = max(0, current.rough_tokens - previous_snapshot.rough_tokens)
    projected = int(previous_prompt_tokens) + rough_delta
    decision = "compress" if projected >= current.threshold_tokens else "defer"
    return ShadowPressureDecision(
        compatible=True,
        shadow_decision=decision,
        invalidation_reason=None,
        projected_prompt_tokens=projected,
        rough_delta_tokens=rough_delta,
        projection_method=_PROJECTION_METHOD,
    )


def _emit(event: str, payload: Mapping[str, Any], *, level: int = logging.INFO) -> None:
    value = {"event": event, **dict(payload)}
    logger.log(
        level,
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
    )


def log_pressure_decision(
    *,
    phase: str,
    session_id: str,
    model: str,
    provider: str,
    threshold_tokens: int,
    rough_tokens: int,
    last_real_prompt_tokens: int,
    legacy_decision: str,
    legacy_reason: str,
) -> None:
    """Emit one content-free legacy decision before wire materialization.

    Shadow compatibility is intentionally not claimed at this phase.  The
    exact structural shadow decision is emitted only after provider kwargs are
    fully materialized by :class:`RequestPressureTracker`.
    """
    _emit(
        "request_pressure_decision",
        {
            "phase": str(phase),
            "session_id": str(session_id),
            "model": str(model),
            "provider": str(provider),
            "threshold_tokens": max(0, int(threshold_tokens or 0)),
            "rough_tokens": max(0, int(rough_tokens or 0)),
            "last_real_prompt_tokens": max(0, int(last_real_prompt_tokens or 0)),
            "legacy_decision": str(legacy_decision),
            "legacy_reason": str(legacy_reason),
            "shadow_decision": "not_evaluated_pre_materialization",
        },
    )


class RequestPressureTracker:
    """Bounded exact-request pairing plus non-enforcing shadow evaluation."""

    def __init__(self, *, max_pending: int = _MAX_PENDING) -> None:
        self.max_pending = max(2, int(max_pending or _MAX_PENDING))
        self._pending: OrderedDict[str, tuple[int, RequestPressureSnapshot]] = OrderedDict()
        self._sequence = 0
        self.last_paired: PairedPressureObservation | None = None

    def reset(self) -> None:
        self._pending.clear()
        self._sequence = 0
        self.last_paired = None

    def record(self, snapshot: RequestPressureSnapshot) -> ShadowPressureDecision:
        self._sequence += 1
        self._pending[snapshot.request_id] = (self._sequence, snapshot)
        self._pending.move_to_end(snapshot.request_id)
        while len(self._pending) > self.max_pending:
            self._pending.popitem(last=False)
        previous = self.last_paired
        shadow = evaluate_shadow_pressure(
            snapshot,
            previous_snapshot=previous.snapshot if previous else None,
            previous_prompt_tokens=previous.prompt_tokens if previous else 0,
        )
        _emit("request_pressure_snapshot", snapshot.to_log_dict())
        _emit(
            "request_pressure_shadow_decision",
            {
                "request_id": snapshot.request_id,
                "session_id": snapshot.session_id,
                "legacy_decision": snapshot.legacy_decision,
                "legacy_reason": snapshot.legacy_reason,
                "paired_previous_request_id": previous.snapshot.request_id if previous else None,
                **shadow.to_log_dict(),
            },
        )
        return shadow

    def pair_usage(
        self,
        request_id: str,
        usage: Mapping[str, Any],
    ) -> PairedPressureObservation | None:
        pending = self._pending.get(str(request_id))
        prompt_tokens = int(usage.get("prompt_tokens", 0) or 0)
        if pending is None or prompt_tokens <= 0:
            _emit(
                "request_pressure_usage_unpaired",
                {
                    "request_id": str(request_id),
                    "reason": "request_not_found" if pending is None else "missing_or_zero_prompt_usage",
                },
                level=logging.WARNING,
            )
            return None
        self._pending.pop(str(request_id), None)
        sequence, snapshot = pending
        observation = PairedPressureObservation(
            snapshot=snapshot,
            prompt_tokens=prompt_tokens,
            completion_tokens=int(usage.get("completion_tokens", 0) or 0),
            total_tokens=int(usage.get("total_tokens", 0) or 0),
            cache_read_tokens=int(usage.get("cache_read_tokens", 0) or 0),
            cache_write_tokens=int(usage.get("cache_write_tokens", 0) or 0),
            sequence=sequence,
        )
        # Late/out-of-order responses are still logged against their exact
        # request, but they cannot replace a newer calibration baseline.
        if self.last_paired is None or sequence > self.last_paired.sequence:
            self.last_paired = observation
        _emit("request_pressure_paired", observation.to_log_dict())
        return observation


__all__ = [
    "PairedPressureObservation",
    "RequestPressureSnapshot",
    "RequestPressureTracker",
    "ShadowPressureDecision",
    "build_request_pressure_snapshot",
    "evaluate_shadow_pressure",
    "log_pressure_decision",
]
