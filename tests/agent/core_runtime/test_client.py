from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
import hashlib
from inspect import signature
from threading import Event, current_thread

import pytest

from agent.core_client_public import (
    AdmitRequestV1,
    AdoptionModeV1,
    ApprovalChoiceV1,
    ApprovalQueryV1,
    CancelReasonCodeV1,
    CancelRequestV1,
    CommandKeyV1,
    ControlHeaderV1,
    CoreClientErrorV1,
    CoreErrorCodeV1,
    ExecutionClassV1,
    ExecutionEventQueryV1,
    ExecutionSnapshotV1,
    ReceiptDispositionV1,
    RespondApprovalRequestV1,
    ThreadExecutionQueryV1,
    canonical_sha256,
)
from agent.core_projection_public import ProjectionEventKindV1, ProjectionEventQueryV1
from agent.core_contracts import (
    CapabilityManifestRevision,
    CredentialGrantId,
    CredentialGrantRevision,
    ExecutionAttemptId,
    ExecutionClass,
    ExecutionId,
    ExecutionProfileRevision,
    RequestId,
    ResourceBindingRevision,
    RuntimeDomainId,
)
from agent.core_runtime.client import (
    CoreAuthorityState,
    CoreControlBindingV1,
    CoreOwnedAllocation,
    CoreQueryBindingV1,
)
from agent.core_runtime.executor_registry import (
    ExecutorDefinition,
    ExecutorRegistry,
    RegisteredExecutorProfile,
)
from agent.core_runtime.models import TerminalOutcome, TerminalState, WorkerObservation, WorkerObservationKind
from agent.core_runtime.projection import CoreProjectionReader, CursorSecurityContext
from agent.core_runtime.repository import CoreExecutionRepository
from agent.core_runtime.service import CoreExecutionService
from hermes_state import SessionDB


CONTRACT_DIGEST = "c" * 64
REVISION_DIGEST = "d" * 64


class HoldingAdapter:
    def __init__(self) -> None:
        self.started = Event()
        self.release = Event()

    def start(self, context, observation_sink) -> None:
        self.context = context
        self.observation_sink = observation_sink
        self.started.set()
        self.release.wait(5)

    def request_cancel(self, context, reason):
        self.release.set()
        return WorkerObservation(
            observation_id=RequestId("cancel-observation"),
            execution_id=context.execution_id,
            fence=context.fence,
            kind=WorkerObservationKind.CANCEL_ACKNOWLEDGED,
            outcome=TerminalOutcome(TerminalState.CANCELLED, "cancelled"),
        )

    def close(self) -> None:
        self.release.set()


def _header(
    registry_digest: str,
    request_id: str,
    *,
    contract_digest: str = CONTRACT_DIGEST,
    generation: int = 4,
) -> ControlHeaderV1:
    return ControlHeaderV1(
        "1",
        contract_digest,
        "domain-1",
        generation,
        registry_digest,
        CommandKeyV1("domain-1", request_id),
    )


def _admit(
    registry_digest: str,
    request_id: str = "admit-1",
    *,
    payload: dict[str, object] | None = None,
    contract_digest: str = CONTRACT_DIGEST,
    generation: int = 4,
) -> AdmitRequestV1:
    value = {"prompt": "bounded"} if payload is None else payload
    return AdmitRequestV1(
        header=_header(
            registry_digest,
            request_id,
            contract_digest=contract_digest,
            generation=generation,
        ),
        execution_class=ExecutionClassV1.MANAGED_ROOT,
        thread_key="thread-1",
        parent_execution_id=None,
        child_invocation_id=None,
        registered_executor_id="managed_agent",
        input=value,
        payload_fingerprint=canonical_sha256(value),
    )


def _projection_reader(repository: CoreExecutionRepository) -> CoreProjectionReader:
    return CoreProjectionReader(
        repository,
        cursor_security=CursorSecurityContext(
            runtime_domain_id=RuntimeDomainId("domain-1"),
            principal_id="principal-1",
            active_kid="cursor-key-1",
            keyring={"cursor-key-1": b"test-only-cursor-key"},
            clock=lambda: datetime(2026, 8, 3, tzinfo=timezone.utc),
        ),
    )


@pytest.fixture()
def client_stack(tmp_path):
    db = SessionDB(db_path=tmp_path / "state.db")
    repository = CoreExecutionRepository(db)
    service = CoreExecutionService(repository)
    captured: list[tuple[object, object, str]] = []
    adapters: list[HoldingAdapter] = []

    def factory(bound, context):
        captured.append((bound, context, current_thread().name))
        adapter = HoldingAdapter()
        adapters.append(adapter)
        return adapter

    definition = ExecutorDefinition(
        registered_executor_id="managed_agent",
        execution_classes=(ExecutionClass.MANAGED_ROOT,),
        lane="agent_io",
        profile=RegisteredExecutorProfile(
            ExecutionProfileRevision("managed-profile", 2, REVISION_DIGEST),
            "managed_agent",
        ),
        factory_generation=9,
        factory=factory,
    )
    registry = ExecutorRegistry((definition,))
    authority = CoreAuthorityState(
        runtime_domain_id="domain-1",
        contract_digest=CONTRACT_DIGEST,
        adoption_generation=4,
        runtime_epoch=6,
    )
    serial = iter(range(1, 100))

    def allocate(_bound, _definition):
        number = next(serial)
        return CoreOwnedAllocation(
            execution_id=ExecutionId(f"execution-{number}"),
            execution_attempt_id=ExecutionAttemptId(f"attempt-{number}"),
            resource_binding_revision=ResourceBindingRevision(
                "resources", 1, REVISION_DIGEST
            ),
            capability_manifest_revision=CapabilityManifestRevision(
                "capabilities", 1, REVISION_DIGEST
            ),
            credential_grant_revision=CredentialGrantRevision(
                CredentialGrantId("credential-grant"), 1, REVISION_DIGEST
            ),
        )

    control = CoreControlBindingV1(
        service=service,
        registry=registry,
        authority_provider=lambda: authority,
        allocation_provider=allocate,
    )
    service.start()
    yield db, repository, service, registry, control, captured, adapters, authority
    for adapter in adapters:
        adapter.release.set()
    service.stop(drain=False, timeout=1)
    db.close()


def test_unknown_executor_raw_injection_and_lane_override_fail_closed(client_stack):
    _db, _repository, _service, registry, control, _captured, _adapters, _authority = client_stack
    request = replace(
        _admit(registry.digest), registered_executor_id="unknown_executor"
    )
    with pytest.raises(CoreClientErrorV1) as exc_info:
        control.admit(request)
    assert exc_info.value.code is CoreErrorCodeV1.INVALID_REQUEST

    assert tuple(signature(control.admit).parameters) == ("request",)
    base = _admit(registry.digest)
    with pytest.raises(TypeError):
        AdmitRequestV1(
            header=base.header,
            execution_class=base.execution_class,
            thread_key=base.thread_key,
            parent_execution_id=base.parent_execution_id,
            child_invocation_id=base.child_invocation_id,
            registered_executor_id=base.registered_executor_id,
            input=base.input,
            payload_fingerprint=base.payload_fingerprint,
            adapter=object(),  # type: ignore[call-arg]
            lane="external_io",  # type: ignore[call-arg]
        )


def test_factory_receives_only_bound_input_and_core_context_and_registry_owns_profile_lane(
    client_stack,
):
    _db, _repository, _service, registry, control, captured, adapters, _authority = client_stack
    receipt = control.admit(_admit(registry.digest))
    assert receipt.disposition is ReceiptDispositionV1.APPLIED
    assert adapters[0].started.wait(1)
    bound, context, thread_name = captured[0]
    assert thread_name == "core-control"
    assert bound.registered_executor_id == "managed_agent"
    assert context.lane == "agent_io"
    assert context.execution_profile_revision.profile_id == "managed-profile"
    assert context.fence.agent_generation.value == 9
    assert not hasattr(bound, "adapter")
    assert not hasattr(bound, "lane")
    assert not hasattr(context, "credential_material")


def test_every_control_validates_contract_registry_and_authority_before_new_work(
    client_stack,
):
    _db, _repository, _service, registry, control, _captured, _adapters, _authority = client_stack
    bad_admit = _admit(registry.digest, contract_digest="e" * 64)
    with pytest.raises(CoreClientErrorV1) as contract_error:
        control.admit(bad_admit)
    assert contract_error.value.code is CoreErrorCodeV1.CONTRACT_DIGEST_MISMATCH

    cancel = CancelRequestV1(
        _header("f" * 64, "cancel-1"),
        "execution-1",
        CancelReasonCodeV1.USER_REQUESTED,
        "bounded",
        None,
    )
    with pytest.raises(CoreClientErrorV1) as registry_error:
        control.cancel(cancel)
    assert registry_error.value.code is CoreErrorCodeV1.REGISTRY_DIGEST_MISMATCH

    approval = RespondApprovalRequestV1(
        _header(registry.digest, "approval-1", generation=3),
        "execution-1",
        "approval-1",
        1,
        ApprovalChoiceV1.ONCE,
        1,
    )
    with pytest.raises(CoreClientErrorV1) as generation_error:
        control.respond_approval(approval)
    assert generation_error.value.code is CoreErrorCodeV1.AUTHORITY_GENERATION_STALE


def test_reviewed_creator_digest_is_distinct_from_executor_integrity_digest(client_stack):
    _db, _repository, service, registry, _control, _captured, _adapters, authority = client_stack
    reviewed_digest = "e" * 64
    control = CoreControlBindingV1(
        service=service,
        registry=registry,
        reviewed_registry_digest=reviewed_digest,
        authority_provider=lambda: authority,
        allocation_provider=lambda *_args: None,
    )

    accepted_header = _header(reviewed_digest, "cancel-reviewed")
    with pytest.raises(CoreClientErrorV1) as state_error:
        control.cancel(
            CancelRequestV1(
                accepted_header,
                "missing-execution",
                CancelReasonCodeV1.USER_REQUESTED,
                "bounded",
                None,
            )
        )
    assert state_error.value.code is CoreErrorCodeV1.CONFLICT

    with pytest.raises(CoreClientErrorV1) as digest_error:
        control.cancel(
            CancelRequestV1(
                _header(registry.digest, "cancel-executor-digest"),
                "missing-execution",
                CancelReasonCodeV1.USER_REQUESTED,
                "bounded",
                None,
            )
        )
    assert digest_error.value.code is CoreErrorCodeV1.REGISTRY_DIGEST_MISMATCH


def test_control_binding_rejects_commands_outside_core_authority(client_stack):
    _db, _repository, service, registry, _control, _captured, _adapters, authority = client_stack
    control = CoreControlBindingV1(
        service=service,
        registry=registry,
        authority_provider=lambda: replace(
            authority,
            adoption_mode=AdoptionModeV1.CORE_SHADOW,
        ),
        allocation_provider=lambda *_args: None,
    )

    with pytest.raises(CoreClientErrorV1) as mode_error:
        control.admit(_admit(registry.digest, "shadow-admit"))
    assert mode_error.value.code is CoreErrorCodeV1.NOT_ACCEPTING


def test_public_control_uses_service_fifo_and_stopped_service_rejects(client_stack):
    _db, _repository, service, registry, control, captured, _adapters, _authority = client_stack
    control.admit(_admit(registry.digest))
    assert captured[0][2] == "core-control"
    service.stop(drain=False, timeout=1)
    with pytest.raises(CoreClientErrorV1) as exc_info:
        control.admit(_admit(registry.digest, "after-stop"))
    assert exc_info.value.code is CoreErrorCodeV1.NOT_ACCEPTING


def test_exact_duplicate_precedes_mutable_registry_resolution_and_changed_request_conflicts(
    client_stack,
):
    _db, _repository, _service, registry, control, _captured, _adapters, _authority = client_stack
    request = _admit(registry.digest)
    reviewed_digest = registry.digest
    first = control.admit(request)
    definition = registry.definitions["managed_agent"]
    object.__setattr__(definition, "lane", "maintenance")

    duplicate = control.admit(request)
    assert duplicate.disposition is ReceiptDispositionV1.EXACT_DUPLICATE
    assert duplicate.command_fingerprint == first.command_fingerprint
    assert duplicate.execution_id == first.execution_id

    changed = _admit(reviewed_digest, payload={"prompt": "changed"})
    with pytest.raises(CoreClientErrorV1) as exc_info:
        control.admit(changed)
    assert exc_info.value.code is CoreErrorCodeV1.CONFLICT
    assert exc_info.value.details["reason"] == "command_fingerprint"


def test_exact_admit_replay_validates_current_authority_after_fingerprint_match(
    client_stack,
):
    _db, _repository, _service, registry, control, _captured, _adapters, authority = client_stack
    request = _admit(registry.digest)
    control.admit(request)
    object.__setattr__(authority, "adoption_generation", 5)

    changed = _admit(registry.digest, payload={"prompt": "changed"})
    with pytest.raises(CoreClientErrorV1) as conflict:
        control.admit(changed)
    assert conflict.value.code is CoreErrorCodeV1.CONFLICT
    assert conflict.value.details["reason"] == "command_fingerprint"

    with pytest.raises(CoreClientErrorV1) as stale:
        control.admit(request)
    assert stale.value.code is CoreErrorCodeV1.AUTHORITY_GENERATION_STALE
    assert stale.value.current_adoption_generation == 5


def test_exact_cancel_replay_validates_current_authority(client_stack):
    _db, _repository, _service, registry, control, _captured, adapters, authority = client_stack
    admitted = control.admit(_admit(registry.digest))
    assert adapters[0].started.wait(1)
    request = CancelRequestV1(
        _header(registry.digest, "cancel-stale"),
        admitted.execution_id,
        CancelReasonCodeV1.USER_REQUESTED,
        "bounded",
        None,
    )
    control.cancel(request)
    object.__setattr__(authority, "adoption_generation", 5)

    with pytest.raises(CoreClientErrorV1) as stale:
        control.cancel(request)
    assert stale.value.code is CoreErrorCodeV1.AUTHORITY_GENERATION_STALE
    assert stale.value.current_adoption_generation == 5


def test_same_cancel_key_cannot_change_expected_revision(client_stack):
    _db, repository, _service, registry, control, _captured, adapters, _authority = client_stack
    admitted = control.admit(_admit(registry.digest))
    assert adapters[0].started.wait(1)
    current = repository.query(ExecutionId(admitted.execution_id))
    assert current is not None
    first = CancelRequestV1(
        _header(registry.digest, "cancel-one-logical-attempt"),
        admitted.execution_id,
        CancelReasonCodeV1.USER_REQUESTED,
        "bounded",
        current.latest_event_sequence,
    )
    control.cancel(first)

    changed_revision = replace(first, expected_execution_revision=None)
    with pytest.raises(CoreClientErrorV1) as conflict:
        control.cancel(changed_revision)

    assert conflict.value.code is CoreErrorCodeV1.CONFLICT
    assert conflict.value.details["reason"] == "command_fingerprint"


def test_revisionless_disconnect_cancel_survives_execution_revision_advance(client_stack):
    _db, repository, _service, registry, control, _captured, adapters, _authority = client_stack
    admitted = control.admit(_admit(registry.digest))
    assert adapters[0].started.wait(1)
    advanced = repository.query(ExecutionId(admitted.execution_id))
    assert advanced is not None
    assert advanced.latest_event_sequence > admitted.execution_revision

    with pytest.raises(CoreClientErrorV1) as stale:
        control.cancel(
            CancelRequestV1(
                _header(registry.digest, "disconnect-stale-revision"),
                admitted.execution_id,
                CancelReasonCodeV1.USER_REQUESTED,
                "client disconnected",
                admitted.execution_revision,
            )
        )
    assert stale.value.code is CoreErrorCodeV1.CONFLICT

    receipt = control.cancel(
        CancelRequestV1(
            _header(registry.digest, "disconnect-revisionless"),
            admitted.execution_id,
            CancelReasonCodeV1.USER_REQUESTED,
            "client disconnected",
            None,
        )
    )
    assert receipt.execution_id == admitted.execution_id


def test_query_binding_is_read_only_credential_free_and_returns_bounded_task2_dtos(
    client_stack,
):
    db, repository, _service, registry, control, _captured, _adapters, authority = client_stack
    receipt = control.admit(_admit(registry.digest))
    assert _adapters[0].started.wait(1)
    query = CoreQueryBindingV1(
        repository=repository,
        reader=_projection_reader(repository),
        capabilities_provider=lambda: authority.capabilities(registry.digest),
    )
    changes_before = db._conn.total_changes
    snapshot = query.get_execution(receipt.execution_id)
    assert type(snapshot) is ExecutionSnapshotV1
    assert not hasattr(snapshot, "credential_grant_revision")
    assert not hasattr(query, "service")
    assert not hasattr(query, "adapter")
    assert not hasattr(query, "keyring")
    assert db._conn.total_changes == changes_before

    page = query.read_events(ExecutionEventQueryV1(receipt.execution_id, None, 10))
    assert page.snapshot.execution_id == receipt.execution_id
    with pytest.raises(CoreClientErrorV1) as unsupported:
        query.get_command_receipt(CommandKeyV1("domain-1", "unknown"))
    assert unsupported.value.code in {
        CoreErrorCodeV1.NOT_FOUND,
        CoreErrorCodeV1.UNAVAILABLE,
    }


def test_query_binding_returns_exact_canonical_result_and_never_guesses(client_stack):
    db, repository, service, registry, control, _captured, adapters, authority = client_stack
    db.create_session("thread-1", "api_server")
    answer = ("a" * 1954) + ("界" * 1054)
    message_id = db.append_message("thread-1", "assistant", answer)
    receipt = control.admit(_admit(registry.digest, "admit-result-reference"))
    assert adapters[0].started.wait(1)
    adapters[0].observation_sink(
        WorkerObservation(
            observation_id=RequestId("complete-result-reference"),
            execution_id=adapters[0].context.execution_id,
            fence=adapters[0].context.fence,
            kind=WorkerObservationKind.COMPLETED,
            outcome=TerminalOutcome(
                TerminalState.COMPLETED,
                answer,
                result_message_id=message_id,
                result_sha256=hashlib.sha256(answer.encode("utf-8")).hexdigest(),
                result_utf8_bytes=5116,
            ),
        )
    )
    adapters[0].release.set()
    service.wait_terminal(ExecutionId(receipt.execution_id), timeout=2)
    query = CoreQueryBindingV1(
        repository=repository,
        reader=_projection_reader(repository),
        capabilities_provider=lambda: authority.capabilities(registry.digest),
    )

    result = query.get_execution_result(receipt.execution_id)
    assert result["message_id"] == message_id
    assert result["utf8_bytes"] == 5116
    assert result["content"] == answer

    legacy = control.admit(_admit(registry.digest, "admit-legacy-result"))
    assert adapters[1].started.wait(1)
    adapters[1].observation_sink(
        WorkerObservation(
            observation_id=RequestId("complete-legacy-result"),
            execution_id=adapters[1].context.execution_id,
            fence=adapters[1].context.fence,
            kind=WorkerObservationKind.COMPLETED,
            outcome=TerminalOutcome(TerminalState.COMPLETED, "legacy summary"),
        )
    )
    adapters[1].release.set()
    service.wait_terminal(ExecutionId(legacy.execution_id), timeout=2)
    with pytest.raises(CoreClientErrorV1) as missing:
        query.get_execution_result(legacy.execution_id)
    assert missing.value.code is CoreErrorCodeV1.NOT_FOUND


@pytest.mark.parametrize(
    "summary",
    (
        "a" * 4095,
        "a" * 4096,
        "a" * 4097,
        "界" * 1366,
        "🙂" * 1025,
        ("a" * 1954) + ("界" * 1054),
        "z" * 16001,
    ),
    ids=(
        "4095-bytes",
        "4096-bytes",
        "4097-bytes",
        "cjk-over-bound",
        "emoji-over-bound",
        "incident-3008-chars-5116-bytes",
        "over-producer-16000-chars",
    ),
)
def test_terminal_snapshot_uses_utf8_bounded_preview_without_mutating_durable_outcome(
    client_stack,
    summary,
):
    _db, repository, service, registry, control, _captured, adapters, authority = client_stack
    receipt = control.admit(_admit(registry.digest, "admit-summary-boundary"))
    assert adapters[0].started.wait(1)
    adapters[0].observation_sink(
        WorkerObservation(
            observation_id=RequestId("complete-summary-boundary"),
            execution_id=adapters[0].context.execution_id,
            fence=adapters[0].context.fence,
            kind=WorkerObservationKind.COMPLETED,
            outcome=TerminalOutcome(TerminalState.COMPLETED, summary),
        )
    )
    adapters[0].release.set()
    service.wait_terminal(ExecutionId(receipt.execution_id), timeout=2)
    query = CoreQueryBindingV1(
        repository=repository,
        reader=_projection_reader(repository),
        capabilities_provider=lambda: authority.capabilities(registry.digest),
    )

    snapshot = query.get_execution(receipt.execution_id)
    page = query.list_thread(ThreadExecutionQueryV1("thread-1", None, 10))
    durable = repository.query(ExecutionId(receipt.execution_id))

    assert durable is not None
    assert durable.outcome is not None
    assert durable.outcome.summary == summary
    assert snapshot.summary == page.executions[0].summary
    assert len(snapshot.summary.encode("utf-8")) <= 4096
    if len(summary.encode("utf-8")) <= 4096:
        assert snapshot.summary == summary
    else:
        assert snapshot.summary.endswith("…")
        assert summary.startswith(snapshot.summary[:-1])


def test_red_thread_page_and_command_receipt_are_durable_and_read_only(client_stack):
    db, repository, _service, registry, control, _captured, adapters, authority = client_stack
    receipt = control.admit(_admit(registry.digest))
    assert adapters[0].started.wait(1)
    query = CoreQueryBindingV1(
        repository=repository,
        reader=_projection_reader(repository),
        capabilities_provider=lambda: authority.capabilities(registry.digest),
    )
    changes_before = db._conn.total_changes
    page = query.list_thread(ThreadExecutionQueryV1("thread-1", None, 10))
    replay = query.get_command_receipt(CommandKeyV1("domain-1", "admit-1"))
    assert [item.execution_id for item in page.executions] == [receipt.execution_id]
    assert replay.execution_id == receipt.execution_id
    assert replay.disposition is ReceiptDispositionV1.EXACT_DUPLICATE
    assert db._conn.total_changes == changes_before


def test_red_pending_approval_query_and_response_use_one_durable_receipt(client_stack):
    db, repository, service, registry, control, _captured, adapters, authority = client_stack
    admitted = control.admit(_admit(registry.digest))
    assert adapters[0].started.wait(1)
    projection = repository.query(ExecutionId(admitted.execution_id))
    assert projection is not None
    created = service.create_approval(
        execution_id=ExecutionId(admitted.execution_id),
        approval_id="approval-1",
        fence=adapters[0].context.fence,
        choices=("once", "deny"),
        public_detail="bounded",
    )
    request = RespondApprovalRequestV1(
        _header(registry.digest, "approval-command-1"),
        admitted.execution_id,
        created.approval_id,
        created.approval_revision,
        ApprovalChoiceV1.ONCE,
        created.execution_revision,
    )
    receipt = control.respond_approval(request)
    duplicate = control.respond_approval(request)
    query = CoreQueryBindingV1(
        repository=repository,
        reader=_projection_reader(repository),
        capabilities_provider=lambda: authority.capabilities(registry.digest),
    )
    page = query.list_approvals(ApprovalQueryV1(admitted.execution_id, "resolved", None, 10))
    lookup = query.get_command_receipt(request.header.command_key)
    assert receipt.disposition is ReceiptDispositionV1.APPLIED
    assert duplicate.disposition is ReceiptDispositionV1.EXACT_DUPLICATE
    assert page.approvals[0].resolved_choice is ApprovalChoiceV1.ONCE
    assert lookup.command_kind.value == "respond_approval"


def test_thread_cursor_catches_up_without_duplicates_and_tamper_fails_closed(client_stack):
    db, repository, _service, registry, control, _captured, adapters, authority = client_stack
    first_receipt = control.admit(_admit(registry.digest, "admit-page-1"))
    second_receipt = control.admit(_admit(registry.digest, "admit-page-2"))
    assert all(adapter.started.wait(1) for adapter in adapters)
    query = CoreQueryBindingV1(
        repository=repository,
        reader=_projection_reader(repository),
        capabilities_provider=lambda: authority.capabilities(registry.digest),
    )
    changes_before = db._conn.total_changes
    first = query.list_thread(ThreadExecutionQueryV1("thread-1", None, 1))
    second = query.list_thread(ThreadExecutionQueryV1("thread-1", first.next_cursor, 1))
    assert first.has_more and first.next_cursor
    assert {first.executions[0].execution_id, second.executions[0].execution_id} == {
        first_receipt.execution_id,
        second_receipt.execution_id,
    }
    replacement = "B" if first.next_cursor.endswith("A") else "A"
    with pytest.raises(CoreClientErrorV1) as invalid:
        query.list_thread(
            ThreadExecutionQueryV1(
                "thread-1", first.next_cursor[:-1] + replacement, 1
            )
        )
    assert invalid.value.code is CoreErrorCodeV1.CURSOR_INVALID
    assert db._conn.total_changes == changes_before


def test_query_event_cursor_is_signed_continuable_and_read_only(client_stack):
    db, repository, _service, registry, control, _captured, adapters, authority = client_stack
    receipt = control.admit(_admit(registry.digest))
    assert adapters[0].started.wait(1)
    query = CoreQueryBindingV1(
        repository=repository,
        reader=_projection_reader(repository),
        capabilities_provider=lambda: authority.capabilities(registry.digest),
    )
    changes_before = db._conn.total_changes

    first = query.read_events(ExecutionEventQueryV1(receipt.execution_id, None, 1))
    assert first.has_more
    assert first.next_cursor is not None
    assert first.next_cursor.count(".") == 1
    continuation = query.read_events(
        ExecutionEventQueryV1(receipt.execution_id, first.next_cursor, 1)
    )

    assert continuation.snapshot.execution_id == receipt.execution_id
    assert db._conn.total_changes == changes_before


def test_query_since_reconnects_without_duplicates_or_missing_projection_events(
    client_stack,
):
    db, repository, service, registry, control, _captured, adapters, authority = client_stack
    receipt = control.admit(_admit(registry.digest, "admit-projection-reconnect"))
    assert adapters[0].started.wait(1)
    before = db.core_get_execution(receipt.execution_id)
    assert before is not None

    for sequence in range(1, 102):
        assert service.append_projection_event(
            adapters[0].context.execution_id,
            adapters[0].context.fence,
            event_id=f"projection:reconnect:{sequence}",
            event_kind="projection.text_delta",
            public_data={"text": str(sequence)},
        ) == "applied"

    after = db.core_get_execution(receipt.execution_id)
    assert after is not None
    assert after["state_revision"] == before["state_revision"]
    query = CoreQueryBindingV1(
        repository=repository,
        reader=_projection_reader(repository),
        capabilities_provider=lambda: authority.capabilities(registry.digest),
    )

    first = query.read_projection_events(
        ProjectionEventQueryV1(receipt.execution_id, since_sequence=0, limit=100)
    )
    assert first.has_more is True
    second = query.read_projection_events(
        ProjectionEventQueryV1(
            receipt.execution_id,
            since_sequence=first.next_sequence,
            limit=100,
        )
    )
    projection_sequences = [
        event.sequence
        for event in (*first.events, *second.events)
        if event.kind is ProjectionEventKindV1.TEXT_DELTA
    ]

    assert len(projection_sequences) == 101
    assert len(set(projection_sequences)) == 101
    assert projection_sequences == sorted(projection_sequences)
    assert second.has_more is False
    assert second.read_watermark == first.read_watermark


def test_base_v1_event_reader_never_exposes_projection_extension_kinds(client_stack):
    _db, repository, service, registry, control, _captured, adapters, authority = client_stack
    receipt = control.admit(_admit(registry.digest, "admit-base-event-compat"))
    assert adapters[0].started.wait(1)
    assert service.append_projection_event(
        adapters[0].context.execution_id,
        adapters[0].context.fence,
        event_id="projection:base-compat:1",
        event_kind="projection.text_delta",
        public_data={"text": "extension-only"},
    ) == "applied"
    query = CoreQueryBindingV1(
        repository=repository,
        reader=_projection_reader(repository),
        capabilities_provider=lambda: authority.capabilities(registry.digest),
    )

    page = query.read_events(ExecutionEventQueryV1(receipt.execution_id, None, 100))

    assert all(not event.kind.value.startswith("projection.") for event in page.events)
    assert "projection_events_v1" not in {
        feature.value for feature in query.capabilities().features
    }


def test_query_snapshot_uses_atomic_page_metadata_without_second_event_read(
    client_stack, monkeypatch
):
    (
        _db,
        repository,
        service,
        registry,
        control,
        _captured,
        adapters,
        authority,
    ) = client_stack
    receipt = control.admit(_admit(registry.digest))
    assert adapters[0].started.wait(1)
    adapters[0].observation_sink(
        WorkerObservation(
            observation_id=RequestId("complete-for-atomic-snapshot"),
            execution_id=adapters[0].context.execution_id,
            fence=adapters[0].context.fence,
            kind=WorkerObservationKind.COMPLETED,
            outcome=TerminalOutcome(TerminalState.COMPLETED, "atomic snapshot"),
        )
    )
    adapters[0].release.set()
    service.wait_terminal(ExecutionId(receipt.execution_id), timeout=2)

    created_at = datetime(2026, 8, 3, 1, 2, 3, tzinfo=timezone.utc).timestamp()
    updated_at = datetime(2026, 8, 3, 4, 5, 6, tzinfo=timezone.utc).timestamp()
    terminal_at = datetime(2026, 8, 3, 4, 5, 5, tzinfo=timezone.utc).timestamp()
    original_read = repository.read_projection_page
    page_reads = 0

    def atomic_page(*args, **kwargs):
        nonlocal page_reads
        page_reads += 1
        page = original_read(*args, **kwargs)
        assert page is not None
        return replace(
            page,
            created_at=created_at,
            updated_at=updated_at,
            terminal_at=terminal_at,
            registered_executor_id="managed_agent",
        )

    def forbidden_event_reread(*_args, **_kwargs):
        raise AssertionError("snapshot must not reread repository events")

    monkeypatch.setattr(repository, "read_projection_page", atomic_page)
    monkeypatch.setattr(repository, "events", forbidden_event_reread)
    query = CoreQueryBindingV1(
        repository=repository,
        reader=_projection_reader(repository),
        capabilities_provider=lambda: authority.capabilities(registry.digest),
    )

    snapshot = query.get_execution(receipt.execution_id)
    page = query.read_events(ExecutionEventQueryV1(receipt.execution_id, None, 10))

    assert page_reads == 2
    for value in (snapshot, page.snapshot):
        assert value.created_at == "2026-08-03T01:02:03.000Z"
        assert value.updated_at == "2026-08-03T04:05:06.000Z"
        assert value.terminal_at == "2026-08-03T04:05:05.000Z"
