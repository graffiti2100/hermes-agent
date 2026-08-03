from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json

import pytest

from agent.core_contracts import (
    AgentGeneration,
    CapabilityManifestRevision,
    CommandKey,
    CredentialGrantId,
    CredentialGrantRevision,
    EXECUTION_ENVELOPE_SCHEMA_VERSION,
    ExecutionAdmissionEnvelope,
    ExecutionAttemptId,
    ExecutionClass,
    ExecutionFence,
    ExecutionId,
    ExecutionProfileRevision,
    OwnerGeneration,
    RequestId,
    ResourceBindingRevision,
    RuntimeDomainId,
    RuntimeEpoch,
    ThreadKey,
    sha256_bytes,
)
from agent.core_client_public import ExecutionEventPageV1, ExecutionSnapshotV1
from agent.core_runtime import projection as projection_module
from agent.core_runtime.models import (
    CommandKind,
    CoreCommand,
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)
from agent.core_runtime.projection import (
    CoreProjectionReader,
    ProjectionCursorAhead,
    ProjectionCursorInvalid,
    ProjectionNotFound,
)
from agent.core_runtime.repository import CoreExecutionRepository
from hermes_state import SessionDB

DIGEST = "d" * 64
NOW = datetime(2026, 8, 3, tzinfo=timezone.utc)
CURRENT_KID = "cursor-key-current"
CURRENT_KEY = b"current-test-cursor-key-material"
PRIOR_KID = "cursor-key-prior"
PRIOR_KEY = b"prior-test-cursor-key-material"


def _canonical(value: object) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def _digest(value: object) -> str:
    return hashlib.sha256(_canonical(value)).hexdigest()


def _timestamp(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


def _security_context(
    *,
    principal_id: str = "principal-1",
    runtime_domain_id: str = "domain-1",
    active_kid: str = CURRENT_KID,
    keyring: dict[str, bytes] | None = None,
    now: datetime = NOW,
):
    return projection_module.CursorSecurityContext(
        runtime_domain_id=RuntimeDomainId(runtime_domain_id),
        principal_id=principal_id,
        active_kid=active_kid,
        keyring={
            CURRENT_KID: CURRENT_KEY,
            PRIOR_KID: PRIOR_KEY,
        }
        if keyring is None
        else keyring,
        clock=lambda: now,
    )


def _payload(
    *,
    kid: str = CURRENT_KID,
    principal_id: str = "principal-1",
    runtime_domain_id: str = "domain-1",
    execution_id: str = "execution-1",
    watermark: int = 5,
    position: int = 1,
    issued_at: datetime = NOW,
    expires_at: datetime | None = None,
) -> dict[str, object]:
    return {
        "v": "1",
        "kind": "execution_events",
        "kid": kid,
        "runtime_domain_id": runtime_domain_id,
        "principal_binding": _digest(
            {
                "principal_id": principal_id,
                "runtime_domain_id": runtime_domain_id,
            }
        ),
        "scope_hash": _digest({"execution_id": execution_id}),
        "watermark": {"sequence": watermark},
        "position": {"sequence": position},
        "issued_at": _timestamp(issued_at),
        "expires_at": _timestamp(expires_at or issued_at + timedelta(hours=24)),
    }


def _segment(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _signed_token(
    payload: dict[str, object],
    *,
    key: bytes = CURRENT_KEY,
    payload_bytes: bytes | None = None,
) -> str:
    encoded_payload = _canonical(payload) if payload_bytes is None else payload_bytes
    signature = hmac.new(key, encoded_payload, hashlib.sha256).digest()
    return f"{_segment(encoded_payload)}.{_segment(signature)}"


def _decode_payload(token: str) -> tuple[bytes, dict[str, object]]:
    payload_segment, _signature_segment = token.split(".")
    raw = base64.urlsafe_b64decode(payload_segment + "=" * (-len(payload_segment) % 4))
    return raw, json.loads(raw)


def _envelope() -> ExecutionAdmissionEnvelope:
    return ExecutionAdmissionEnvelope(
        schema_version=EXECUTION_ENVELOPE_SCHEMA_VERSION,
        execution_class=ExecutionClass.MANAGED_ROOT,
        runtime_domain_id=RuntimeDomainId("domain-1"),
        execution_id=ExecutionId("execution-1"),
        request_id=RequestId("request-1"),
        thread_key=ThreadKey("thread-1"),
        parent_execution_id=None,
        child_invocation_id=None,
        execution_fence=ExecutionFence(
            ExecutionAttemptId("attempt-1"),
            RuntimeEpoch(1),
            OwnerGeneration(2),
            AgentGeneration(3),
        ),
        execution_profile_revision=ExecutionProfileRevision("profile-1", 1, DIGEST),
        resource_binding_revision=ResourceBindingRevision("resources-1", 1, DIGEST),
        capability_manifest_revision=CapabilityManifestRevision("capabilities-1", 1, DIGEST),
        credential_grant_revision=CredentialGrantRevision(
            CredentialGrantId("credential-secret-name"), 7, DIGEST
        ),
        payload_fingerprint=sha256_bytes(b"private payload"),
    )


def _command(envelope: ExecutionAdmissionEnvelope, kind: CommandKind) -> CoreCommand:
    label = kind.value
    return CoreCommand(
        command_key=CommandKey(RuntimeDomainId("core-domain"), RequestId(f"command-{label}")),
        execution_id=envelope.execution_id,
        kind=kind,
        request_fingerprint=sha256_bytes(label.encode()),
    )


@pytest.fixture()
def reader_stack(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    repository = CoreExecutionRepository(db)
    reader = CoreProjectionReader(repository, cursor_security=_security_context())
    yield repository, reader
    db.close()


def _terminal_execution(repository: CoreExecutionRepository) -> ExecutionAdmissionEnvelope:
    envelope = _envelope()
    repository.admit(envelope, _command(envelope, CommandKind.ADMIT))
    repository.apply_command(_command(envelope, CommandKind.QUEUE))
    repository.allocate_attempt(
        envelope.execution_id,
        envelope.execution_fence,
        lane="agent_io",
        worker_id="private-worker-id",
    )
    repository.apply_observation(
        WorkerObservation(
            RequestId("starting"),
            envelope.execution_id,
            envelope.execution_fence,
            WorkerObservationKind.STARTING,
            detail="private tool log",
        )
    )
    repository.apply_observation(
        WorkerObservation(
            RequestId("completed"),
            envelope.execution_id,
            envelope.execution_fence,
            WorkerObservationKind.COMPLETED,
            detail="private retry and queue plumbing",
            outcome=TerminalOutcome(
                TerminalState.COMPLETED,
                "bounded public summary",
                verification=("tests passed",),
                blockers=("none",),
                limitations=("synthetic",),
                decisions=("ship later",),
                artifact_handles=("artifact://safe/1",),
            ),
        )
    )
    return envelope


def test_projection_exposes_only_bounded_identity_lineage_and_protected_outcome(reader_stack):
    repository, reader = reader_stack
    envelope = _terminal_execution(repository)

    projection = reader.get(envelope.execution_id)

    assert projection.execution_id == envelope.execution_id
    assert projection.execution_class is ExecutionClass.MANAGED_ROOT
    assert projection.runtime_domain_id == RuntimeDomainId("domain-1")
    assert projection.request_id == RequestId("request-1")
    assert projection.thread_key == ThreadKey("thread-1")
    assert projection.parent_execution_id is None
    assert projection.child_invocation_id is None
    assert projection.execution_phase.value == "terminal"
    assert projection.cancel_phase.value == "none"
    assert projection.terminal_state is TerminalState.COMPLETED
    assert projection.terminal_revision == 1
    assert projection.latest_important_event_sequence == 5
    assert projection.summary == "bounded public summary"
    assert projection.verification == ("tests passed",)
    assert projection.blockers == ("none",)
    assert projection.limitations == ("synthetic",)
    assert projection.decisions == ("ship later",)
    assert projection.artifact_handles == ("artifact://safe/1",)

    public_bytes = projection.canonical_bytes()
    for private_value in (
        b"credential-secret-name",
        b"private payload",
        b"private tool log",
        b"private retry",
        b"private-worker-id",
        b"command:queue",
        b"attempt:allocated",
    ):
        assert private_value not in public_bytes
    assert not hasattr(projection, "envelope")
    assert not hasattr(projection, "credential_grant_revision")


def test_atomic_projection_page_preserves_execution_row_public_metadata(reader_stack):
    repository, reader = reader_stack
    envelope = _terminal_execution(repository)

    row = repository._db.core_get_execution(str(envelope.execution_id))
    captured = repository.read_projection_page(
        envelope.execution_id,
        after_sequence=0,
        event_kinds=("command:admit", "observation:completed"),
        limit=10,
    )
    projection = reader.get(envelope.execution_id)

    assert row is not None
    assert captured is not None
    assert projection is not None
    assert captured.created_at == float(row["created_at"])
    assert captured.updated_at == float(row["updated_at"])
    assert captured.terminal_at == float(row["terminal_at"])
    assert captured.registered_executor_id == "unspecified"
    assert projection.created_at == captured.created_at
    assert projection.updated_at == captured.updated_at
    assert projection.terminal_at == captured.terminal_at
    assert projection.registered_executor_id == captured.registered_executor_id


def test_query_since_sequence_filters_plumbing_and_pages_public_events(reader_stack):
    repository, reader = reader_stack
    envelope = _terminal_execution(repository)

    page = reader.query_since(envelope.execution_id, since_sequence=0, limit=10)
    assert [(event.sequence, event.kind) for event in page.events] == [
        (1, "admitted"),
        (4, "starting"),
        (5, "completed"),
    ]
    assert page.next_sequence == 5
    assert page.has_more is False
    assert page.projection.latest_important_event_sequence == 5

    paged = reader.query_since(envelope.execution_id, since_sequence=1, limit=1)
    assert [(event.sequence, event.kind) for event in paged.events] == [(4, "starting")]
    assert paged.next_sequence == 4
    assert paged.has_more is True
    final = reader.query_since(envelope.execution_id, since_sequence=paged.next_sequence, limit=1)
    assert [(event.sequence, event.kind) for event in final.events] == [(5, "completed")]
    assert final.has_more is False


def test_projection_reader_fails_closed_for_missing_or_unbounded_queries(reader_stack):
    _repository, reader = reader_stack

    assert reader.get(ExecutionId("missing")) is None
    with pytest.raises(ProjectionNotFound):
        reader.query_since(ExecutionId("missing"), since_sequence=0)
    with pytest.raises(TypeError):
        reader.get("execution-1")
    with pytest.raises(ValueError):
        reader.query_since(ExecutionId("missing"), since_sequence=-1)
    with pytest.raises(ValueError):
        reader.query_since(ExecutionId("missing"), since_sequence=0, limit=0)
    with pytest.raises(ValueError):
        reader.query_since(ExecutionId("missing"), since_sequence=0, limit=101)


def test_cursor_pages_skip_internal_events_without_gaps_or_duplicates(reader_stack):
    repository, reader = reader_stack
    envelope = _terminal_execution(repository)

    cursor = None
    seen = []
    while True:
        page = reader.query_since(envelope.execution_id, cursor=cursor, limit=1)
        seen.extend((event.sequence, event.kind) for event in page.events)
        if not page.has_more:
            assert page.next_cursor is None
            break
        assert page.next_cursor is not None
        cursor = page.next_cursor

    assert seen == [(1, "admitted"), (4, "starting"), (5, "completed")]
    assert len(seen) == len(set(seen))


def test_emitted_cursor_has_exact_signed_contract_and_validates_as_public_dto(reader_stack):
    repository, reader = reader_stack
    envelope = _terminal_execution(repository)

    page = reader.query_since(envelope.execution_id, cursor=None, limit=1)

    assert page.next_cursor is not None
    assert page.next_cursor.count(".") == 1
    assert "=" not in page.next_cursor
    raw, payload = _decode_payload(page.next_cursor)
    assert raw == _canonical(payload)
    assert set(payload) == {
        "v",
        "kind",
        "kid",
        "runtime_domain_id",
        "principal_binding",
        "scope_hash",
        "watermark",
        "position",
        "issued_at",
        "expires_at",
    }
    assert payload == _payload()
    ExecutionEventPageV1(
        snapshot=object.__new__(ExecutionSnapshotV1),
        read_watermark=page.read_watermark,
        events=(),
        next_cursor=page.next_cursor,
        has_more=True,
    )


def test_cursor_uses_exact_24_hour_expiry(reader_stack):
    repository, reader = reader_stack
    envelope = _terminal_execution(repository)

    page = reader.query_since(envelope.execution_id, limit=1)
    _raw, payload = _decode_payload(page.next_cursor)

    assert payload["issued_at"] == "2026-08-03T00:00:00.000Z"
    assert payload["expires_at"] == "2026-08-04T00:00:00.000Z"


def test_cursor_survives_repository_reopen_with_same_injected_keyring(tmp_path):
    path = tmp_path / "state.db"
    repository = CoreExecutionRepository(SessionDB(path))
    envelope = _terminal_execution(repository)
    context = _security_context()
    first = CoreProjectionReader(repository, cursor_security=context).query_since(
        envelope.execution_id, cursor=None, limit=1
    )
    repository.close()

    reopened = CoreExecutionRepository(SessionDB(path))
    try:
        second = CoreProjectionReader(reopened, cursor_security=context).query_since(
            envelope.execution_id, cursor=first.next_cursor, limit=10
        )
    finally:
        reopened.close()

    assert [(event.sequence, event.kind) for event in second.events] == [
        (4, "starting"),
        (5, "completed"),
    ]


def test_prior_verification_key_is_accepted_during_rotation(reader_stack):
    repository, reader = reader_stack
    envelope = _terminal_execution(repository)
    token = _signed_token(_payload(kid=PRIOR_KID), key=PRIOR_KEY)

    page = reader.query_since(envelope.execution_id, cursor=token)

    assert [event.sequence for event in page.events] == [4, 5]


def test_cursor_continuation_recaptures_atomic_snapshot_and_current_watermark(reader_stack):
    repository, reader = reader_stack
    envelope = _envelope()
    repository.admit(envelope, _command(envelope, CommandKind.ADMIT))
    repository.apply_command(_command(envelope, CommandKind.QUEUE))
    repository.allocate_attempt(
        envelope.execution_id,
        envelope.execution_fence,
        lane="agent_io",
        worker_id="private-worker-id",
    )
    repository.apply_observation(
        WorkerObservation(
            RequestId("starting"),
            envelope.execution_id,
            envelope.execution_fence,
            WorkerObservationKind.STARTING,
        )
    )
    first = reader.query_since(envelope.execution_id, limit=1)
    assert first.read_watermark == 4

    repository.apply_observation(
        WorkerObservation(
            RequestId("completed"),
            envelope.execution_id,
            envelope.execution_fence,
            WorkerObservationKind.COMPLETED,
            outcome=TerminalOutcome(TerminalState.COMPLETED, "done"),
        )
    )
    continuation = reader.query_since(
        envelope.execution_id, cursor=first.next_cursor, limit=10
    )

    assert continuation.read_watermark == 5
    assert continuation.projection.terminal_state is TerminalState.COMPLETED
    assert continuation.projection.latest_important_event_sequence == 5
    assert [event.sequence for event in continuation.events] == [4, 5]
    assert continuation.events[-1].kind == "completed"


def _noncanonical_signature_segment(token: str) -> str:
    alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
    payload_segment, signature_segment = token.split(".")
    index = alphabet.index(signature_segment[-1])
    return f"{payload_segment}.{signature_segment[:-1]}{alphabet[index + 1]}"


def _invalid_tokens() -> tuple[tuple[str, str], ...]:
    valid = _signed_token(_payload())
    payload_segment, signature_segment = valid.split(".")
    signature = base64.urlsafe_b64decode(
        signature_segment + "=" * (-len(signature_segment) % 4)
    )
    tampered_signature = bytes([signature[0] ^ 1]) + signature[1:]
    tampered_payload = _payload(position=4)
    noncanonical_json = json.dumps(_payload(), sort_keys=False).encode("utf-8")
    duplicate_json = _canonical(_payload()).replace(b'"v":"1"', b'"v":"1","v":"1"')
    return (
        ("malformed", "not-a-cursor"),
        ("signature tamper", f"{payload_segment}.{_segment(tampered_signature)}"),
        ("payload tamper", f"{_segment(_canonical(tampered_payload))}.{signature_segment}"),
        ("padding", f"{payload_segment}=.{signature_segment}"),
        ("noncanonical base64url", _noncanonical_signature_segment(valid)),
        (
            "noncanonical JSON",
            _signed_token(_payload(), payload_bytes=noncanonical_json),
        ),
        ("duplicate JSON key", _signed_token(_payload(), payload_bytes=duplicate_json)),
        ("unknown kid", _signed_token(_payload(kid="unknown-key"), key=b"unknown")),
        ("wrong version", _signed_token({**_payload(), "v": "2"})),
        ("wrong kind", _signed_token({**_payload(), "kind": "approvals"})),
        (
            "expired",
            _signed_token(
                _payload(
                    issued_at=NOW - timedelta(hours=25),
                    expires_at=NOW - timedelta(hours=1),
                )
            ),
        ),
        (
            "not yet valid",
            _signed_token(_payload(issued_at=NOW + timedelta(milliseconds=1))),
        ),
        ("wrong principal", _signed_token(_payload(principal_id="principal-2"))),
        ("wrong domain", _signed_token(_payload(runtime_domain_id="domain-2"))),
        ("wrong resource", _signed_token(_payload(execution_id="execution-2"))),
    )


@pytest.mark.parametrize(("label", "cursor"), _invalid_tokens())
def test_malformed_tampered_or_misbound_cursor_is_typed_invalid(
    reader_stack, label, cursor
):
    repository, reader = reader_stack
    envelope = _terminal_execution(repository)

    with pytest.raises(ProjectionCursorInvalid) as raised:
        reader.query_since(envelope.execution_id, cursor=cursor)

    assert raised.value.code == "cursor_invalid", label


@pytest.mark.parametrize(
    "cursor",
    (
        _signed_token(_payload(watermark=5, position=6)),
        _signed_token(_payload(watermark=6, position=5)),
    ),
)
def test_cursor_position_or_watermark_ahead_is_typed_cursor_ahead(
    reader_stack, cursor
):
    repository, reader = reader_stack
    envelope = _terminal_execution(repository)

    with pytest.raises(ProjectionCursorAhead) as raised:
        reader.query_since(envelope.execution_id, cursor=cursor)

    assert raised.value.code == "cursor_ahead"


def test_invalid_cursor_is_rejected_before_repository_page_read(reader_stack, monkeypatch):
    repository, reader = reader_stack
    envelope = _terminal_execution(repository)

    def unexpected_page_read(*_args, **_kwargs):
        raise AssertionError("repository page read must not occur")

    monkeypatch.setattr(repository, "read_projection_page", unexpected_page_read)
    with pytest.raises(ProjectionCursorInvalid):
        reader.query_since(
            envelope.execution_id,
            cursor=_signed_token(_payload(execution_id="execution-2")),
        )


def test_cursor_does_not_expose_principal_or_key_and_is_not_authorization(reader_stack):
    repository, reader = reader_stack
    envelope = _terminal_execution(repository)

    page = reader.query_since(envelope.execution_id, limit=1)
    raw, _payload_value = _decode_payload(page.next_cursor)

    assert b"principal-1" not in raw
    assert CURRENT_KEY not in raw
    assert PRIOR_KEY not in raw
    assert "principal-1" not in page.next_cursor
    assert "authorization" in CoreProjectionReader.query_since.__doc__.lower()


def test_terminal_page_watermark_and_public_event_identity_are_consistent(reader_stack):
    repository, reader = reader_stack
    envelope = _terminal_execution(repository)

    page = reader.query_since(envelope.execution_id, cursor=None, limit=10)
    terminal = page.events[-1]

    assert page.projection.terminal_state is TerminalState.COMPLETED
    assert terminal.kind == "completed"
    assert terminal.sequence <= page.read_watermark
    assert page.projection.latest_important_event_sequence == page.read_watermark
    assert terminal.event_id == "observation:execution-1:completed"
    assert terminal.execution_id == envelope.execution_id
    assert terminal.execution_revision == terminal.sequence
    assert not hasattr(terminal, "payload")
    assert not hasattr(terminal, "payload_json")
    assert b"private retry" not in repr(terminal).encode("utf-8")
