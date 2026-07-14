from __future__ import annotations

import json
import logging
import sys
import threading
import time
import types
from types import SimpleNamespace

import httpx
import pytest

from agent.codex_stream_observability import (
    CodexStreamTrace,
    ObservedSyncByteStream,
    attach_codex_response_observer,
)


class _Clock:
    def __init__(self) -> None:
        self.value = 1_000_000_000

    def __call__(self) -> int:
        return self.value

    def advance_ms(self, milliseconds: float) -> None:
        self.value += int(milliseconds * 1_000_000)


class _RawStream(httpx.SyncByteStream):
    def __init__(self, chunks: list[bytes]) -> None:
        self.chunks = chunks
        self.closed = False

    def __iter__(self):
        yield from self.chunks

    def close(self) -> None:
        self.closed = True


def _trace(clock: _Clock, emitted: list[dict] | None = None) -> CodexStreamTrace:
    return CodexStreamTrace(
        provider="openai-codex",
        endpoint_type="chatgpt_codex",
        model="gpt-5.6-sol",
        reasoning_effort="medium",
        attempt_number=1,
        retry_reason="initial",
        clock_ns=clock,
        started_utc="2026-07-15T00:00:00Z",
        emit_summary=(emitted.append if emitted is not None else None),
    )


def test_raw_stream_wrapper_forwards_identical_chunks_once_and_records_body() -> None:
    clock = _Clock()
    trace = _trace(clock)
    chunks = [b": keepalive\n\n", b"data: {\"type\":", b"\"response.created\"}\n\n"]
    raw = _RawStream(chunks)
    wrapped = ObservedSyncByteStream(raw, trace)

    observed = list(wrapped)
    wrapped.close()

    assert observed == chunks
    assert all(actual is expected for actual, expected in zip(observed, chunks))
    assert trace.raw_body_chunk_count == 3
    assert trace.first_body_byte_received_at is not None
    assert raw.closed is True


def test_response_observer_records_headers_status_request_id_and_wraps_stream() -> None:
    clock = _Clock()
    trace = _trace(clock)
    raw = _RawStream([b"payload"])
    response = httpx.Response(
        200,
        headers={"x-request-id": "req-safe", "authorization": "must-not-log"},
        request=httpx.Request("POST", "https://example.invalid/responses"),
        stream=raw,
    )

    trace.observe_response(response)

    assert trace.response_headers_received_at == clock.value
    assert trace.http_status == 200
    assert trace.request_id == "req-safe"
    assert isinstance(response.stream, ObservedSyncByteStream)
    assert list(response.iter_raw()) == [b"payload"]


def test_attach_response_observer_uses_request_scoped_httpx_hook() -> None:
    clock = _Clock()
    trace = _trace(clock)
    http_client = SimpleNamespace(event_hooks={"request": [], "response": []})
    openai_client = SimpleNamespace(_client=http_client)

    assert attach_codex_response_observer(openai_client, trace) is True
    assert http_client.event_hooks["response"] == [trace.observe_response]


def test_real_openai_sse_parser_receives_instrumented_chunks_once() -> None:
    import openai

    chunks = [
        b'data: {"type":"response.output_text.',
        b'delta","item_id":"msg_1","output_index":0,"content_index":0,',
        b'"delta":"hello","logprobs":[],"sequence_number":1}\n\n',
        b"data: [DONE]\n\n",
    ]
    raw_stream = _RawStream(chunks)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream", "x-request-id": "req-sdk"},
            request=request,
            stream=raw_stream,
        )

    http_client = httpx.Client(transport=httpx.MockTransport(handler))
    client = openai.OpenAI(
        api_key="test-key",
        base_url="https://example.invalid/v1",
        http_client=http_client,
        max_retries=0,
    )
    clock = _Clock()
    trace = _trace(clock)
    attach_codex_response_observer(client, trace)
    try:
        stream = client.responses.create(
            model="gpt-5.6-sol",
            input="safe",
            stream=True,
        )
        events = list(stream)
    finally:
        client.close()

    assert len(events) == 1
    assert events[0].type == "response.output_text.delta"
    assert events[0].delta == "hello"
    assert trace.raw_body_chunk_count == len(chunks)
    assert raw_stream.closed is True


def test_monotonic_latency_summary_and_usage() -> None:
    clock = _Clock()
    emitted: list[dict] = []
    trace = _trace(clock, emitted)

    clock.advance_ms(430)
    trace.record_headers(status_code=200, request_id="req-1")
    clock.advance_ms(280)
    trace.record_raw_body_chunk(b"data")
    clock.advance_ms(15)
    trace.record_valid_sse()
    clock.advance_ms(7_695)
    trace.record_valid_sse()
    trace.record_first_output_token()
    clock.advance_ms(11_000)

    usage = SimpleNamespace(
        input_tokens=100,
        output_tokens=20,
        input_tokens_details=SimpleNamespace(cached_tokens=80),
    )
    response = SimpleNamespace(usage=usage, status="completed")
    summary = trace.finalize(outcome="completed", response=response)

    assert summary is emitted[0]
    assert summary["headers_ms"] == 430.0
    assert summary["first_body_ms"] == 710.0
    assert summary["first_sse_ms"] == 725.0
    assert summary["first_token_ms"] == 8420.0
    assert summary["stream_duration_ms"] == 18695.0
    assert summary["total_ms"] == 19420.0
    assert summary["max_event_gap_ms"] == 7695.0
    assert summary["raw_body_chunks"] == 1
    assert summary["sse_events"] == 2
    assert summary["input_tokens"] == 100
    assert summary["cached_input_tokens"] == 80
    assert summary["output_tokens"] == 20
    assert summary["outcome"] == "completed"


def test_timeout_outcome_distinguishes_headers_body_and_valid_sse() -> None:
    clock = _Clock()

    no_headers = _trace(clock)
    assert no_headers.timeout_outcome() == "headers_timeout"

    headers_only = _trace(clock)
    headers_only.record_headers(status_code=200)
    assert headers_only.timeout_outcome() == "first_body_timeout"

    body_only = _trace(clock)
    body_only.record_headers(status_code=200)
    body_only.record_raw_body_chunk(b": keepalive\n\n")
    assert body_only.timeout_outcome() == "first_sse_timeout"

    active = _trace(clock)
    active.record_headers(status_code=200)
    active.record_raw_body_chunk(b"data")
    active.record_valid_sse()
    assert active.timeout_outcome() == "event_stale_timeout"


def test_finalize_is_idempotent_and_summary_contains_no_payload_or_credentials() -> None:
    clock = _Clock()
    emitted: list[dict] = []
    trace = _trace(clock, emitted)
    prompt_secret = "PHI_PROMPT_MUST_NOT_APPEAR"
    auth_secret = "AUTH_TOKEN_MUST_NOT_APPEAR"
    trace.record_headers(status_code=500, request_id="req-safe")

    first = trace.finalize(outcome="http_error", error=RuntimeError(prompt_secret))
    second = trace.finalize(outcome="unknown_error", error=RuntimeError(auth_secret))
    serialized = json.dumps(first, sort_keys=True)

    assert first is second
    assert len(emitted) == 1
    assert first["error_type"] == "RuntimeError"
    assert prompt_secret not in serialized
    assert auth_secret not in serialized
    assert "authorization" not in serialized.lower()
    assert "cookie" not in serialized.lower()


def _runtime_agent(tmp_path, monkeypatch):
    sys.modules.setdefault("fire", types.SimpleNamespace(Fire=lambda *a, **k: None))
    sys.modules.setdefault("firecrawl", types.SimpleNamespace(Firecrawl=object))
    sys.modules.setdefault("fal_client", types.SimpleNamespace())
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    (tmp_path / ".env").write_text("", encoding="utf-8")
    (tmp_path / "config.yaml").write_text("{}\n", encoding="utf-8")
    from run_agent import AIAgent

    agent = AIAgent(
        model="gpt-5.6-sol",
        provider="openai-codex",
        api_key="sk-dummy",
        base_url="https://chatgpt.com/backend-api/codex",
        quiet_mode=True,
        skip_context_files=True,
        skip_memory=True,
        platform="cli",
    )
    agent.api_mode = "codex_responses"
    monkeypatch.setattr(agent, "_emit_status", lambda *a, **k: None)
    monkeypatch.setattr(agent, "_compute_non_stream_stale_timeout", lambda *a, **k: 60.0)
    return agent


def _request_client() -> SimpleNamespace:
    return SimpleNamespace(
        _client=SimpleNamespace(event_hooks={"request": [], "response": []})
    )


def _run_response_hooks(client, response: httpx.Response) -> None:
    for hook in list(client._client.event_hooks["response"]):
        hook(response)


def _summary_records(caplog) -> list[dict]:
    summaries = []
    for record in caplog.records:
        message = record.getMessage()
        if '"event":"codex_stream_summary"' in message:
            summaries.append(json.loads(message))
    return summaries


@pytest.mark.parametrize(
    ("transport_stage", "expected_outcome"),
    [
        ("none", "headers_timeout"),
        ("headers", "first_body_timeout"),
        ("body", "first_sse_timeout"),
    ],
)
def test_existing_first_event_watchdog_reports_transport_stage(
    tmp_path, monkeypatch, caplog, transport_stage, expected_outcome
):
    from agent import chat_completion_helpers as helpers

    agent = _runtime_agent(tmp_path, monkeypatch)
    monkeypatch.setenv("HERMES_CODEX_TTFB_TIMEOUT_SECONDS", "0.2")
    client = _request_client()
    stop = threading.Event()
    monkeypatch.setattr(agent, "_create_request_openai_client", lambda **k: client)
    monkeypatch.setattr(agent, "_abort_request_openai_client", lambda *a, **k: stop.set())
    monkeypatch.setattr(agent, "_close_request_openai_client", lambda *a, **k: stop.set())

    def fake_hang(api_kwargs, client=None, on_first_delta=None):
        if transport_stage != "none":
            response = httpx.Response(
                200,
                request=httpx.Request("POST", "https://example.invalid/responses"),
                stream=httpx.ByteStream(b": keepalive\n\n"),
            )
            _run_response_hooks(client, response)
            if transport_stage == "body":
                list(response.iter_raw())
        stop.wait(timeout=5)
        raise RuntimeError("connection closed")

    monkeypatch.setattr(agent, "_run_codex_stream", fake_hang)
    with caplog.at_level(logging.INFO, logger="agent.codex_stream_observability"):
        with pytest.raises(TimeoutError):
            helpers.interruptible_api_call(
                agent,
                {"model": "gpt-5.6-sol", "input": "safe"},
                retry_attempt=1,
            )

    summaries = _summary_records(caplog)
    assert len(summaries) == 1
    assert summaries[0]["outcome"] == expected_outcome
    assert summaries[0]["watchdog_name"] == "first_event_watchdog"
    assert summaries[0]["watchdog_limit_seconds"] == 0.2


def test_http_error_has_summary_and_raw_body_activity(tmp_path, monkeypatch, caplog):
    from agent import chat_completion_helpers as helpers

    agent = _runtime_agent(tmp_path, monkeypatch)
    client = _request_client()
    monkeypatch.setattr(agent, "_create_request_openai_client", lambda **k: client)
    monkeypatch.setattr(agent, "_abort_request_openai_client", lambda *a, **k: None)
    monkeypatch.setattr(agent, "_close_request_openai_client", lambda *a, **k: None)

    def fake_http_error(api_kwargs, client=None, on_first_delta=None):
        response = httpx.Response(
            503,
            headers={"x-request-id": "req-503"},
            request=httpx.Request("POST", "https://example.invalid/responses"),
            stream=httpx.ByteStream(b"upstream error body"),
        )
        _run_response_hooks(client, response)
        list(response.iter_raw())
        raise RuntimeError("provider rejected request")

    monkeypatch.setattr(agent, "_run_codex_stream", fake_http_error)
    with caplog.at_level(logging.INFO, logger="agent.codex_stream_observability"):
        with pytest.raises(RuntimeError):
            helpers.interruptible_api_call(
                agent, {"model": "gpt-5.6-sol", "input": "safe"}
            )

    summary = _summary_records(caplog)[0]
    assert summary["outcome"] == "http_error"
    assert summary["http_status"] == 503
    assert summary["request_id"] == "req-503"
    assert summary["raw_body_chunks"] == 1


def test_cancellation_always_emits_cancelled_summary(tmp_path, monkeypatch, caplog):
    from agent import chat_completion_helpers as helpers

    agent = _runtime_agent(tmp_path, monkeypatch)
    client = _request_client()
    stop = threading.Event()
    monkeypatch.setattr(agent, "_create_request_openai_client", lambda **k: client)
    monkeypatch.setattr(agent, "_abort_request_openai_client", lambda *a, **k: stop.set())
    monkeypatch.setattr(agent, "_close_request_openai_client", lambda *a, **k: stop.set())

    def fake_hang(api_kwargs, client=None, on_first_delta=None):
        stop.wait(timeout=5)
        raise RuntimeError("connection closed")

    monkeypatch.setattr(agent, "_run_codex_stream", fake_hang)
    timer = threading.Timer(0.05, lambda: setattr(agent, "_interrupt_requested", True))
    timer.start()
    try:
        with caplog.at_level(logging.INFO, logger="agent.codex_stream_observability"):
            with pytest.raises(InterruptedError):
                helpers.interruptible_api_call(
                    agent, {"model": "gpt-5.6-sol", "input": "safe"}
                )
    finally:
        timer.cancel()

    summaries = _summary_records(caplog)
    assert len(summaries) == 1
    assert summaries[0]["outcome"] == "cancelled"


def test_sse_midstream_stall_reports_event_stale_timeout(tmp_path, monkeypatch, caplog):
    from agent import chat_completion_helpers as helpers

    agent = _runtime_agent(tmp_path, monkeypatch)
    monkeypatch.setenv("HERMES_CODEX_TTFB_TIMEOUT_SECONDS", "0.2")
    monkeypatch.setenv("HERMES_CODEX_EVENT_STALE_TIMEOUT_SECONDS", "0.2")
    client = _request_client()
    stop = threading.Event()
    monkeypatch.setattr(agent, "_create_request_openai_client", lambda **k: client)
    monkeypatch.setattr(agent, "_abort_request_openai_client", lambda *a, **k: stop.set())
    monkeypatch.setattr(agent, "_close_request_openai_client", lambda *a, **k: stop.set())

    def fake_stall(api_kwargs, client=None, on_first_delta=None):
        response = httpx.Response(
            200,
            request=httpx.Request("POST", "https://example.invalid/responses"),
            stream=httpx.ByteStream(b"data: valid\n\n"),
        )
        _run_response_hooks(client, response)
        list(response.iter_raw())
        trace = client._hermes_codex_stream_trace
        trace.record_valid_sse()
        agent._codex_stream_last_event_ts = time.monotonic()
        stop.wait(timeout=5)
        raise RuntimeError("connection closed")

    monkeypatch.setattr(agent, "_run_codex_stream", fake_stall)
    with caplog.at_level(logging.INFO, logger="agent.codex_stream_observability"):
        with pytest.raises((TimeoutError, RuntimeError)):
            helpers.interruptible_api_call(
                agent, {"model": "gpt-5.6-sol", "input": "safe"}
            )

    summary = _summary_records(caplog)[0]
    assert summary["outcome"] == "event_stale_timeout"
    assert summary["watchdog_name"] == "event_stale_watchdog"
    assert summary["first_sse_ms"] is not None
    assert summary["sse_events"] == 1


def test_retry_success_summary_carries_previous_stage_reason(tmp_path, monkeypatch, caplog):
    from agent import chat_completion_helpers as helpers

    agent = _runtime_agent(tmp_path, monkeypatch)
    monkeypatch.setenv("HERMES_CODEX_TTFB_TIMEOUT_SECONDS", "0.2")

    first_client = _request_client()
    first_stop = threading.Event()
    monkeypatch.setattr(agent, "_create_request_openai_client", lambda **k: first_client)
    monkeypatch.setattr(agent, "_abort_request_openai_client", lambda *a, **k: first_stop.set())
    monkeypatch.setattr(agent, "_close_request_openai_client", lambda *a, **k: first_stop.set())

    def first_hang(api_kwargs, client=None, on_first_delta=None):
        first_stop.wait(timeout=5)
        raise RuntimeError("connection closed")

    monkeypatch.setattr(agent, "_run_codex_stream", first_hang)
    with caplog.at_level(logging.INFO, logger="agent.codex_stream_observability"):
        with pytest.raises(TimeoutError):
            helpers.interruptible_api_call(
                agent, {"model": "gpt-5.6-sol", "input": "safe"}, retry_attempt=1
            )

        second_client = _request_client()
        monkeypatch.setattr(agent, "_create_request_openai_client", lambda **k: second_client)
        monkeypatch.setattr(agent, "_abort_request_openai_client", lambda *a, **k: None)
        monkeypatch.setattr(agent, "_close_request_openai_client", lambda *a, **k: None)

        def second_success(api_kwargs, client=None, on_first_delta=None):
            response = httpx.Response(
                200,
                request=httpx.Request("POST", "https://example.invalid/responses"),
                stream=httpx.ByteStream(b"data: valid\n\n"),
            )
            _run_response_hooks(client, response)
            list(response.iter_raw())
            trace = client._hermes_codex_stream_trace
            trace.record_valid_sse()
            trace.record_first_output_token()
            agent._codex_stream_last_event_ts = time.monotonic()
            return SimpleNamespace(
                status="completed",
                usage=SimpleNamespace(
                    input_tokens=10,
                    output_tokens=2,
                    input_tokens_details=SimpleNamespace(cached_tokens=8),
                ),
            )

        monkeypatch.setattr(agent, "_run_codex_stream", second_success)
        helpers.interruptible_api_call(
            agent, {"model": "gpt-5.6-sol", "input": "safe"}, retry_attempt=2
        )

    summaries = _summary_records(caplog)
    assert [summary["outcome"] for summary in summaries] == [
        "headers_timeout",
        "completed",
    ]
    assert summaries[1]["attempt"] == 2
    assert summaries[1]["retry_reason"] == "headers_timeout"
    assert summaries[1]["first_sse_ms"] is not None
    assert summaries[1]["first_token_ms"] is not None
