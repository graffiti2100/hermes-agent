import json
import logging

import pytest

from agent.context_compressor import ContextCompressor
from agent.request_pressure import (
    RequestPressureTracker,
    build_request_pressure_snapshot,
    evaluate_shadow_pressure,
    log_pressure_decision,
)


def _snapshot(
    request_id: str,
    rough_tokens: int,
    *,
    image: str | None = None,
    legacy_decision: str = "send",
    model: str = "gpt-5.6-sol",
    provider: str = "openai-codex",
    session_id: str = "session-1",
    base_url: str = "https://chatgpt.com/backend-api/codex",
    auth_mode: str = "oauth",
):
    content = [{"type": "input_text", "text": "next"}]
    if image is not None:
        content.append({"type": "input_image", "image_url": image})
    return build_request_pressure_snapshot(
        request_id=request_id,
        turn_id="turn-1",
        session_id=session_id,
        model=model,
        provider=provider,
        base_url=base_url,
        api_mode="codex_responses",
        auth_mode=auth_mode,
        attempt=1,
        context_length=372_000,
        output_reserve=0,
        threshold_tokens=316_200,
        rough_tokens=rough_tokens,
        legacy_decision=legacy_decision,
        legacy_reason="fixture",
        api_kwargs={
            "instructions": "system policy",
            "input": [{"role": "user", "content": content}],
            "tools": [
                {
                    "type": "function",
                    "name": "terminal",
                    "description": "run command",
                    "parameters": {"type": "object"},
                }
            ],
            "response_format": {"type": "json_object"},
            "extra_headers": {"Authorization": "Bearer TOP-SECRET"},
        },
    )


def test_snapshot_log_is_content_free_and_bucketed():
    snapshot = _snapshot(
        "req-1",
        316_842,
        image="data:image/png;base64,QUJDREVGRw==",
    )

    payload = json.dumps(snapshot.to_log_dict(), sort_keys=True)

    assert "TOP-SECRET" not in payload
    assert "system policy" not in payload
    assert "run command" not in payload
    assert snapshot.image_count == 1
    assert snapshot.image_data_bytes > 0
    assert snapshot.tool_schema_bytes > 0
    assert snapshot.system_prompt_bytes > 0
    assert len(snapshot.system_prompt_digest) == 64
    assert len(snapshot.tool_schema_digest) == 64


@pytest.mark.parametrize(
    ("previous_rough", "previous_real", "current_rough"),
    [
        (360_519, 217_806, 316_842),  # 2026-07-18 09:14 evidence shape
        (506_124, 212_371, 316_495),  # 2026-07-18 09:33 evidence shape
    ],
)
def test_premature_compression_replays_are_shadow_deferred(
    previous_rough, previous_real, current_rough
):
    previous = _snapshot("previous", previous_rough)
    current = _snapshot("current", current_rough, legacy_decision="compress")

    result = evaluate_shadow_pressure(
        current,
        previous_snapshot=previous,
        previous_prompt_tokens=previous_real,
    )

    assert result.compatible is True
    assert result.shadow_decision == "defer"
    assert result.projected_prompt_tokens == previous_real
    assert result.projection_method == "scalar_1to1_shadow_only"


def test_large_positive_delta_remains_shadow_compress():
    previous = _snapshot("previous", 250_000)
    current = _snapshot("current", 380_000, legacy_decision="compress")

    result = evaluate_shadow_pressure(
        current,
        previous_snapshot=previous,
        previous_prompt_tokens=250_000,
    )

    assert result.compatible is True
    assert result.projected_prompt_tokens == 380_000
    assert result.shadow_decision == "compress"


def test_image_change_invalidates_shadow_calibration():
    previous = _snapshot("previous", 250_000, image="data:image/png;base64,AAAA")
    current = _snapshot(
        "current",
        320_000,
        image="data:image/png;base64,BBBB",
        legacy_decision="compress",
    )

    result = evaluate_shadow_pressure(
        current,
        previous_snapshot=previous,
        previous_prompt_tokens=200_000,
    )

    assert result.compatible is False
    assert result.shadow_decision == "rough_fallback"
    assert result.invalidation_reason == "image_payload_changed"


def test_tracker_pairs_exact_request_and_rejects_missing_usage(caplog):
    tracker = RequestPressureTracker()
    first = _snapshot("req-1", 200_000)
    second = _snapshot("req-2", 210_000)
    tracker.record(first)
    tracker.record(second)

    with caplog.at_level(logging.INFO):
        assert tracker.pair_usage("unknown", {"prompt_tokens": 999}) is None
        assert tracker.pair_usage("req-2", {"prompt_tokens": 212_371}) is not None
        assert tracker.pair_usage("req-1", {"prompt_tokens": 217_806}) is not None

    assert tracker.last_paired is not None
    assert tracker.last_paired.snapshot.request_id == "req-2"
    assert tracker.last_paired.prompt_tokens == 212_371
    events = [record.getMessage() for record in caplog.records]
    assert any('"event":"request_pressure_usage_unpaired"' in item for item in events)
    assert any('"event":"request_pressure_paired"' in item for item in events)


def test_tracker_does_not_pair_zero_or_partial_usage():
    tracker = RequestPressureTracker()
    tracker.record(_snapshot("req-1", 200_000))

    assert tracker.pair_usage("req-1", {"prompt_tokens": 0}) is None
    assert tracker.last_paired is None

    final = tracker.pair_usage("req-1", {"prompt_tokens": 123})
    assert final is not None
    assert final.prompt_tokens == 123


@pytest.mark.parametrize(
    ("current", "reason"),
    [
        (_snapshot("current-session", 210_000, session_id="session-2"), "session_changed"),
        (
            _snapshot("current-path", 210_000, base_url="https://chatgpt.com/other/path"),
            "endpoint_changed",
        ),
        (_snapshot("current-auth", 210_000, auth_mode="api_key"), "auth_mode_changed"),
    ],
)
def test_route_or_session_change_invalidates_calibration(current, reason):
    previous = _snapshot("previous", 200_000)

    result = evaluate_shadow_pressure(
        current,
        previous_snapshot=previous,
        previous_prompt_tokens=190_000,
    )

    assert result.compatible is False
    assert result.invalidation_reason == reason


def test_context_compressor_pairs_usage_by_request_id():
    compressor = ContextCompressor(
        model="gpt-5.6-sol",
        threshold_percent=0.85,
        config_context_length=372_000,
        provider="openai-codex",
        api_mode="codex_responses",
        quiet_mode=True,
    )
    compressor.observe_request_pressure(_snapshot("req-1", 316_842))

    compressor.update_from_response(
        {
            "prompt_tokens": 217_806,
            "completion_tokens": 349,
            "total_tokens": 218_155,
        },
        request_id="req-1",
    )

    paired = compressor.request_pressure_tracker.last_paired
    assert paired is not None
    assert paired.snapshot.request_id == "req-1"
    assert paired.prompt_tokens == 217_806
    assert compressor.last_prompt_tokens == 217_806


def test_pressure_decision_log_contains_evidence_not_content(caplog):
    with caplog.at_level(logging.INFO):
        log_pressure_decision(
            phase="pre_api",
            session_id="session-1",
            model="gpt-5.6-sol",
            provider="openai-codex",
            threshold_tokens=316_200,
            rough_tokens=316_842,
            last_real_prompt_tokens=217_806,
            legacy_decision="compress",
            legacy_reason="rough_threshold_crossed",
        )

    payload = next(
        record.getMessage()
        for record in caplog.records
        if '"event":"request_pressure_decision"' in record.getMessage()
    )
    assert '"legacy_decision":"compress"' in payload
    assert '"shadow_decision":"not_evaluated_pre_materialization"' in payload
    assert "system policy" not in payload
