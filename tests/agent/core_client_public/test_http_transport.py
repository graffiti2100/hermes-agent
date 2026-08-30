from __future__ import annotations

import pytest

from agent.core_client_public import CoreHTTPClientV1, CoreHTTPUnavailable, FeatureV1, canonical_json_bytes
from agent.core_client_public.http_transport import HTTPResult
from agent.core_projection_public import ProjectionEventKindV1, ProjectionEventQueryV1


DIGEST_A = "a" * 64
DIGEST_B = "b" * 64


def capabilities(*, registry=DIGEST_B, generation=3, mode="CORE_AUTHORITY", features=("approval_v1", "cursor_v1")):
    return {
        "contract_version": "1",
        "contract_digest": DIGEST_A,
        "server_instance_id": "gateway-test",
        "runtime_domain_id": "gateway-managed-root-v1",
        "adoption_mode": mode,
        "adoption_generation": generation,
        "registry_digest": registry,
        "max_page_size": 100,
        "features": list(features),
    }


def client(payload):
    def request(method, url, headers, body, timeout):
        assert method == "GET"
        assert url.endswith("/v1/core/capabilities")
        assert headers["authorization"] == "Bearer secret-token"
        assert body is None
        assert timeout == 2.0
        return HTTPResult(200, canonical_json_bytes(payload))

    return CoreHTTPClientV1(
        base_url="http://127.0.0.1:8642",
        bearer_token="secret-token",
        expected_contract_digest=DIGEST_A,
        expected_registry_digest=DIGEST_B,
        expected_adoption_generation=3,
        required_features=(FeatureV1.APPROVAL, FeatureV1.CURSOR),
        timeout=2.0,
        requester=request,
    )


def test_capabilities_validate_full_authority_identity_and_redact_token():
    transport = client(capabilities())
    assert transport.capabilities().adoption_generation == 3
    assert "secret-token" not in repr(transport)


def test_capabilities_fail_closed_on_registry_generation_mode_or_feature_drift():
    variants = (
        capabilities(registry="c" * 64),
        capabilities(generation=4),
        capabilities(mode="CORE_SHADOW"),
        capabilities(features=("approval_v1",)),
    )
    for payload in variants:
        try:
            client(payload).capabilities()
        except CoreHTTPUnavailable:
            pass
        else:
            raise AssertionError("identity drift did not fail closed")


def test_authority_mismatch_reports_expected_and_observed_identity():
    transport = client(capabilities(generation=2))

    with pytest.raises(
        CoreHTTPUnavailable,
        match=(
            r"^Core authority identity mismatch: expected generation=3 mode=CORE_AUTHORITY; "
            r"observed generation=2 mode=CORE_AUTHORITY$"
        ),
    ):
        transport.capabilities()


def test_non_loopback_and_missing_auth_are_rejected_before_transport():
    for kwargs in (
        {"base_url": "http://192.168.1.2:8642", "bearer_token": "token"},
        {"base_url": "http://127.0.0.1:8642", "bearer_token": ""},
    ):
        try:
            CoreHTTPClientV1(
                **kwargs,
                expected_contract_digest=DIGEST_A,
                expected_registry_digest=DIGEST_B,
                expected_adoption_generation=3,
            )
        except ValueError:
            pass
        else:
            raise AssertionError("unsafe transport configuration was accepted")


def test_projection_extension_is_discovered_and_read_on_separate_paths():
    responses = {
        "/v1/core/projection/capabilities": {
            "protocol_version": "projection_events_v1",
            "max_page_size": 100,
            "max_text_bytes": 4096,
            "max_events_per_execution": 2048,
            "max_bytes_per_execution": 1_048_576,
        },
        "/v1/core/executions/execution-1/projection-events?since_sequence=0&limit=10": {
            "execution_id": "execution-1",
            "read_watermark": 1,
            "next_sequence": 1,
            "events": [
                {
                    "event_id": "projection-1",
                    "execution_id": "execution-1",
                    "sequence": 1,
                    "execution_revision": 1,
                    "kind": "projection.text_delta",
                    "created_at": "2026-08-30T00:00:00.000Z",
                    "public_data": {"text": "hello"},
                }
            ],
            "has_more": False,
        },
    }

    def request(_method, url, _headers, _body, _timeout):
        path = url.removeprefix("http://127.0.0.1:8642")
        return HTTPResult(200, canonical_json_bytes(responses[path]))

    transport = CoreHTTPClientV1(
        base_url="http://127.0.0.1:8642",
        bearer_token="secret-token",
        expected_contract_digest=DIGEST_A,
        expected_registry_digest=DIGEST_B,
        expected_adoption_generation=3,
        requester=request,
    )

    assert transport.projection_capabilities().max_text_bytes == 4096
    page = transport.read_projection_events(
        ProjectionEventQueryV1("execution-1", since_sequence=0, limit=10)
    )
    assert page.events[0].kind is ProjectionEventKindV1.TEXT_DELTA
    assert page.events[0].public_data["text"] == "hello"
