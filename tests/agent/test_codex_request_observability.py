"""Focused regression tests for safe Codex request observability."""

from __future__ import annotations

import json

import httpx

from agent.chat_completion_helpers import codex_first_event_policy
from agent.codex_stream_observability import (
    CodexStreamTrace,
    aggregate_attempt_summaries,
    attach_codex_transport_observers,
    request_structure,
)


def _trace(**overrides):
    kwargs = {
        "provider": "openai-codex",
        "endpoint_type": "chatgpt_codex",
        "model": "gpt-test",
        "reasoning_effort": "medium",
        "attempt_number": 1,
        "retry_reason": "initial",
        "logical_request_id": "logical-1",
        "structure": {"input_items": 1, "tool_count": 0},
        "estimated_context_tokens": 824272,
        "emit_summary": lambda summary: None,
    }
    kwargs.update(overrides)
    return CodexStreamTrace(**kwargs)


def test_first_event_policy_is_bounded_and_cannot_be_disabled(monkeypatch):
    monkeypatch.delenv("HERMES_CODEX_TTFB_TIMEOUT_SECONDS", raising=False)
    monkeypatch.delenv("HERMES_CODEX_TTFB_MAX_SECONDS", raising=False)
    assert codex_first_event_policy(1) == (45.0, False)
    assert codex_first_event_policy(2) == (45.0, True)

    monkeypatch.setenv("HERMES_CODEX_TTFB_TIMEOUT_SECONDS", "0")
    assert codex_first_event_policy(1) == (45.0, False)


def test_wire_body_fingerprint_is_exact_and_content_free():
    body = json.dumps({"model": "gpt-test", "input": "private prompt"}).encode()
    first = _trace()
    second = _trace()
    changed = _trace()

    first.observe_request(httpx.Request("POST", "https://example.test", content=body))
    second.observe_request(httpx.Request("POST", "https://example.test", content=body))
    changed.observe_request(httpx.Request("POST", "https://example.test", content=body + b" "))

    assert first.request_body_bytes == len(body)
    assert first.request_fingerprint == second.request_fingerprint
    assert first.request_fingerprint != changed.request_fingerprint
    summary = first.finalize(outcome="unknown_error")
    assert "private prompt" not in json.dumps(summary)
    assert summary["estimated_context_tokens"] == 824272


def test_transport_phases_output_kind_and_cloudflare_ray():
    trace = _trace()
    request = httpx.Request("POST", "https://example.test", content=b"{}")
    response = httpx.Response(520, headers={"cf-ray": "ray-test", "x-request-id": "request-test"}, request=request)
    trace.observe_response(response)
    assert trace.timeout_outcome() == "first_body_timeout"
    trace.record_raw_body_chunk(b"ignored")
    assert trace.timeout_outcome() == "first_sse_timeout"
    trace.record_valid_sse()
    assert trace.timeout_outcome() == "event_stale_timeout"
    trace.record_first_output_token("tool_event")
    summary = trace.finalize(outcome="http_error", error=RuntimeError("upstream failed"))
    assert summary["http_status"] == 520
    assert summary["cf_ray_id"] == "ray-test"
    assert summary["request_id"] == "request-test"
    assert summary["first_output_kind"] == "tool_event"


def test_transport_hook_attachment_is_explicit():
    trace = _trace()
    raw_client = type("RawClient", (), {"event_hooks": {"request": [], "response": []}})()
    openai_client = type("OpenAIClient", (), {"_client": raw_client})()
    assert attach_codex_transport_observers(openai_client, trace) is True
    assert trace.observe_request in raw_client.event_hooks["request"]
    assert trace.observe_response in raw_client.event_hooks["response"]
    assert trace.finalize(outcome="completed")["transport_observers_attached"] is True


def test_attempt_aggregation_reports_waits_errors_and_fingerprint_match():
    diagnostics = aggregate_attempt_summaries([
        {"total_ms": 45100.0, "outcome": "first_sse_timeout", "request_fingerprint": "same-hash"},
        {"total_ms": 45200.0, "outcome": "first_sse_timeout", "request_fingerprint": "same-hash"},
    ])
    assert diagnostics == {
        "attempts": 2,
        "attempt_waits_ms": [45100.0, 45200.0],
        "attempt_errors": ["first_sse_timeout", "first_sse_timeout"],
        "same_request_fingerprint": True,
    }


def test_request_structure_counts_without_retaining_values():
    structure = request_structure({
        "instructions": "secret instruction",
        "input": [
            {"type": "message", "content": [{"type": "input_image"}]},
            {"type": "function_call_output", "output": "secret result"},
        ],
        "tools": [{"type": "function", "name": "example"}],
    })
    assert structure["input_items"] == 2
    assert structure["tool_count"] == 1
    assert structure["image_count"] == 1
    assert structure["tool_result_count"] == 1
    assert structure["tool_result_bytes"] > 0
    assert structure["max_tool_result_bytes"] == structure["tool_result_bytes"]
