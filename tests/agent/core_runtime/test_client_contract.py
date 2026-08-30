from dataclasses import FrozenInstanceError, fields

import pytest

from agent.core_client_public import (
    AdmitRequestV1,
    CancelReasonCodeV1,
    CommandKeyV1,
    CompressionExecutorInputV1,
    CompressionQueryV1,
    ControlHeaderV1,
    CoreControlClientV1,
    CoreErrorCodeV1,
    CoreQueryClientV1,
    ExecutionClassV1,
    ExecutionEventQueryV1,
    FeatureV1,
    PublicEventKindV1,
    PublicExecutionEventV1,
    ReceiptDispositionV1,
    canonical_json_bytes,
    canonical_sha256,
    decode_canonical_json,
)

DIGEST = "0" * 64


def header() -> ControlHeaderV1:
    return ControlHeaderV1(
        contract_version="1",
        contract_digest=DIGEST,
        runtime_domain_id="gateway",
        expected_adoption_generation=1,
        expected_registry_digest="1" * 64,
        command_key=CommandKeyV1("gateway", "request-1"),
    )


def test_control_header_has_one_matching_command_identity_and_is_frozen():
    value = header()
    assert value.command_key.runtime_domain_id == value.runtime_domain_id
    with pytest.raises(FrozenInstanceError):
        value.runtime_domain_id = "other"  # type: ignore[misc]
    with pytest.raises(ValueError):
        ControlHeaderV1("1", DIGEST, "gateway", 1, DIGEST, CommandKeyV1("other", "r"))


def test_admit_fingerprint_and_c1_lineage_are_validated():
    payload = {"kind": "safe", "items": [1, True, None]}
    request = AdmitRequestV1(
        header=header(),
        execution_class=ExecutionClassV1.MAINTENANCE_JOB,
        thread_key=None,
        parent_execution_id=None,
        child_invocation_id=None,
        registered_executor_id="maintenance",
        input=payload,
        payload_fingerprint=canonical_sha256(payload),
    )
    assert canonical_json_bytes(request.input) == canonical_json_bytes(payload)
    with pytest.raises(ValueError):
        AdmitRequestV1(header(), ExecutionClassV1.MAINTENANCE_JOB, "thread", None, None, "session_compress", payload, canonical_sha256(payload))
    with pytest.raises(ValueError):
        AdmitRequestV1(header(), ExecutionClassV1.MAINTENANCE_JOB, None, None, None, "session_compress", payload, DIGEST)


def test_compression_input_is_typed_and_bounded():
    value = CompressionExecutorInputV1("1", "session_compress", "lineage-1", "tip-1")
    assert value.lineage_root_id == "lineage-1"
    with pytest.raises(ValueError):
        CompressionExecutorInputV1("1", "other", "lineage-1", "tip-1")


def test_compression_lineage_uses_the_normative_opaque_id_grammar():
    assert CompressionQueryV1("lineage-1").lineage_root_id == "lineage-1"
    with pytest.raises(ValueError):
        CompressionQueryV1("病歷串")


def test_public_event_payload_is_validated_by_kind_not_only_field_names():
    with pytest.raises(ValueError):
        PublicExecutionEventV1(
            event_id="event-1",
            execution_id="execution-1",
            sequence=1,
            execution_revision=1,
            kind=PublicEventKindV1.EXECUTION_FAILED,
            created_at="2026-08-03T00:00:00.000Z",
            public_data={"error_class": "secret_backend", "message": "bounded"},
        )


def test_canonical_json_is_stable_nfc_and_rejects_noncanonical_values():
    left = {"z": [1, True], "é": "é"}
    right = {"e\u0301": "e\u0301", "z": [1, True]}
    assert canonical_json_bytes(left) == canonical_json_bytes(right)
    assert canonical_sha256(left) == canonical_sha256(right)
    with pytest.raises(ValueError):
        canonical_json_bytes({"x": {1, 2}})
    with pytest.raises(ValueError):
        canonical_json_bytes({"x": 1.5})
    with pytest.raises(ValueError):
        canonical_json_bytes({"e\u0301": 1, "é": 2})


def test_closed_enums_and_public_error_list():
    assert CancelReasonCodeV1.USER_REQUESTED.value == "user_requested"
    assert CoreErrorCodeV1.CURSOR_AHEAD.value == "cursor_ahead"
    assert "exact_duplicate" not in {item.value for item in CoreErrorCodeV1}
    assert ReceiptDispositionV1.EXACT_DUPLICATE.value == "exact_duplicate"


def test_projection_extension_does_not_change_exact_core_v1_wire_types():
    assert "projection_events_v1" not in {feature.value for feature in FeatureV1}
    assert not any(
        kind.value.startswith("projection.") for kind in PublicEventKindV1
    )
    assert [field.name for field in fields(ExecutionEventQueryV1)] == [
        "execution_id",
        "cursor",
        "limit",
    ]


def test_embedded_canonical_fixture_has_byte_and_hash_parity():
    expected = '{"a":"é","z":[1,true,null]}'.encode("utf-8")
    decoded = decode_canonical_json(expected)
    assert canonical_json_bytes(decoded) == expected
    assert canonical_sha256(decoded) == "4ab501d6475772598121dfb387250b231f7173c861662d3e1350f4d3d814ccc9"


def test_protocols_have_typed_surface_and_no_resolve_all():
    assert "resolve_all" not in CoreControlClientV1.__protocol_attrs__
    assert {"admit", "cancel", "respond_approval"} <= CoreControlClientV1.__protocol_attrs__
    assert {
        "capabilities",
        "get_execution",
        "list_thread",
        "read_events",
        "list_approvals",
        "get_current_compression",
        "get_command_receipt",
    } <= CoreQueryClientV1.__protocol_attrs__
