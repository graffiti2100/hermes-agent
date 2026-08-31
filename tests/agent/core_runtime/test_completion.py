from __future__ import annotations

from dataclasses import replace

import pytest

from agent.core_contracts import (
    AgentGeneration,
    CapabilityManifestRevision,
    ChildInvocationId,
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
from agent.core_runtime.completion import (
    CompletionEnqueueDenied,
    CoreCompletionBridge,
    deterministic_completion_event_id,
)
from agent.core_runtime.models import (
    CommandKind,
    CoreCommand,
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)
from agent.core_runtime.repository import (
    CoreExecutionRepository,
    RepositoryConflict,
)
from hermes_cli.shared_completion import CompletionEnvelope, SharedCompletionManager
from hermes_cli.session_inbox import (
    format_inbox_completion,
    list_session_inbox_candidates,
)
from hermes_state import SessionDB


DIGEST = "d" * 64


def _fence(attempt: str, *, epoch: int = 1) -> ExecutionFence:
    return ExecutionFence(
        ExecutionAttemptId(attempt),
        RuntimeEpoch(epoch),
        OwnerGeneration(3),
        AgentGeneration(5),
    )


def _envelope(
    execution_id: str,
    *,
    execution_class: ExecutionClass = ExecutionClass.MANAGED_ROOT,
    request_id: str | None = None,
    thread_key: str | None = "session-origin",
    parent_execution_id: str | None = None,
    child_invocation_id: str | None = None,
    attempt: str | None = None,
) -> ExecutionAdmissionEnvelope:
    if execution_class is not ExecutionClass.MANAGED_ROOT:
        thread_key = None
    runtime_domain = (
        None
        if execution_class
        in {
            ExecutionClass.EPHEMERAL_READ_ONLY_PROPOSER,
            ExecutionClass.PREVIEW_SANDBOX,
            ExecutionClass.DIAGNOSTIC,
            ExecutionClass.STANDALONE_ISOLATED,
        }
        else RuntimeDomainId("domain-1")
    )
    return ExecutionAdmissionEnvelope(
        schema_version=EXECUTION_ENVELOPE_SCHEMA_VERSION,
        execution_class=execution_class,
        runtime_domain_id=runtime_domain,
        execution_id=ExecutionId(execution_id),
        request_id=RequestId(request_id or f"request-{execution_id}"),
        thread_key=None if thread_key is None else ThreadKey(thread_key),
        parent_execution_id=(
            None if parent_execution_id is None else ExecutionId(parent_execution_id)
        ),
        child_invocation_id=(
            None if child_invocation_id is None else ChildInvocationId(child_invocation_id)
        ),
        execution_fence=_fence(attempt or f"attempt-{execution_id}"),
        execution_profile_revision=ExecutionProfileRevision("profile-1", 1, DIGEST),
        resource_binding_revision=ResourceBindingRevision("resources-1", 1, DIGEST),
        capability_manifest_revision=CapabilityManifestRevision(
            "capabilities-1", 1, DIGEST
        ),
        credential_grant_revision=CredentialGrantRevision(
            CredentialGrantId("credential-grant-1"), 1, DIGEST
        ),
        payload_fingerprint=sha256_bytes(execution_id.encode()),
    )


def _command(envelope: ExecutionAdmissionEnvelope, kind: CommandKind) -> CoreCommand:
    label = f"{envelope.execution_id}:{kind.value}"
    return CoreCommand(
        command_key=CommandKey(
            RuntimeDomainId("core-domain"), RequestId(f"command-{label}")
        ),
        execution_id=envelope.execution_id,
        kind=kind,
        request_fingerprint=sha256_bytes(label.encode()),
    )


def _admit(
    repository: CoreExecutionRepository,
    envelope: ExecutionAdmissionEnvelope,
    *,
    seam: str = "unspecified",
) -> None:
    repository.admit(envelope, _command(envelope, CommandKind.ADMIT), seam=seam)
    repository.apply_command(_command(envelope, CommandKind.QUEUE))
    repository.allocate_attempt(
        envelope.execution_id,
        envelope.execution_fence,
        lane="agent_io",
        worker_id=f"worker-{envelope.execution_id}",
    )


def _finish(
    repository: CoreExecutionRepository,
    envelope: ExecutionAdmissionEnvelope,
    *,
    summary: str = "structured terminal summary",
) -> None:
    repository.apply_observation(
        WorkerObservation(
            observation_id=RequestId(f"starting-{envelope.execution_id}"),
            execution_id=envelope.execution_id,
            fence=envelope.execution_fence,
            kind=WorkerObservationKind.STARTING,
        )
    )
    repository.apply_observation(
        WorkerObservation(
            observation_id=RequestId(f"completed-{envelope.execution_id}"),
            execution_id=envelope.execution_id,
            fence=envelope.execution_fence,
            kind=WorkerObservationKind.COMPLETED,
            outcome=TerminalOutcome(
                TerminalState.COMPLETED,
                summary,
                verification=("focused tests passed",),
                blockers=(),
                limitations=("synthetic workload",),
                decisions=("keep delivery durable",),
                artifact_handles=("artifact://result/1",),
            ),
        )
    )


@pytest.fixture()
def completion_stack(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    repository = CoreExecutionRepository(db)
    manager = SharedCompletionManager(db)
    yield db, repository, manager
    db.close()


def test_completion_event_id_is_deterministic_and_child_retries_do_not_collide():
    root = _envelope("root-1")
    child_a = _envelope(
        "child-attempt-a",
        execution_class=ExecutionClass.MANAGED_CHILD,
        parent_execution_id="root-1",
        child_invocation_id="child-call-1",
    )
    child_b = replace(
        child_a,
        execution_id=ExecutionId("child-attempt-b"),
        request_id=RequestId("request-child-attempt-b"),
        execution_fence=_fence("attempt-child-b", epoch=2),
        payload_fingerprint=sha256_bytes(b"child-attempt-b"),
    )

    root_id = deterministic_completion_event_id(root, terminal_revision=1)
    assert root_id == deterministic_completion_event_id(root, terminal_revision=1)
    assert root_id != deterministic_completion_event_id(root, terminal_revision=2)
    assert deterministic_completion_event_id(
        child_a, terminal_revision=1
    ) != deterministic_completion_event_id(child_b, terminal_revision=1)
    assert "child_terminal" in deterministic_completion_event_id(
        child_a, terminal_revision=1
    )


def test_publish_maps_only_structured_terminal_fields_then_marks_enqueued(completion_stack):
    db, repository, manager = completion_stack
    envelope = _envelope("root-1")
    _admit(repository, envelope)
    _finish(repository, envelope)
    bridge = CoreCompletionBridge(repository, manager)

    completion = bridge.publish(envelope.execution_id)

    assert isinstance(completion, CompletionEnvelope)
    assert completion.completion_event_id == deterministic_completion_event_id(
        envelope, terminal_revision=1
    )
    assert completion.work_type == "core_execution"
    assert completion.work_id == "root-1"
    assert completion.producer_kind == "core_runtime"
    assert completion.origin_session_id == "session-origin"
    assert completion.origin_session_generation == "core-owner:3:agent:5:epoch:1"
    assert completion.spawn_turn_id == "request-root-1"
    assert completion.outcome_reference == {
        "schema_version": 1,
        "kind": "core_execution_terminal",
        "execution_id": "root-1",
        "execution_class": "managed_root",
        "request_id": "request-root-1",
        "terminal_key": {"execution_id": "root-1"},
        "outcome": {
            "terminal_state": "completed",
            "summary": "structured terminal summary",
            "verification": ["focused tests passed"],
            "blockers": [],
            "limitations": ["synthetic workload"],
            "decisions": ["keep delivery durable"],
            "artifact_handles": ["artifact://result/1"],
        },
    }
    assert manager.get(completion.completion_event_id).envelope == completion
    assert repository.list_terminal_without_completion() == []
    claim = manager.claim_exact(
        completion_event_id=completion.completion_event_id,
        origin_session_id=completion.origin_session_id,
        origin_session_generation=completion.origin_session_generation,
        claimant_id="test-consumer",
    )
    assert claim is not None
    assert manager.ack(completion.completion_event_id, claim.claim_id) is False
    assert manager.record_disposition(
        completion.completion_event_id,
        claim.claim_id,
        disposition="inbox_only",
    )
    assert manager.ack(completion.completion_event_id, claim.claim_id)


def test_api_managed_root_uses_reconnect_retrieval_without_session_inbox(
    completion_stack,
):
    _db, repository, manager = completion_stack
    envelope = _envelope("pwa-root", thread_key="pwa-session")
    _admit(repository, envelope, seam="api_session_managed_root")
    _finish(repository, envelope)

    completion = CoreCompletionBridge(repository, manager).publish(
        envelope.execution_id
    )

    assert completion is not None
    assert completion.delivery_mode == "reconnect_retrieval"
    assert completion.delivery_targets == ("pwa-session",)
    assert list_session_inbox_candidates(
        manager,
        current_session_id="pwa-session",
        limit=10,
    ) == []


def test_non_terminal_truth_is_never_enqueued(completion_stack):
    _db, repository, manager = completion_stack
    envelope = _envelope("root-1")
    _admit(repository, envelope)

    assert CoreCompletionBridge(repository, manager).publish(envelope.execution_id) is None
    assert manager.list_pending() == []


def test_startup_reconcile_recovers_after_terminal_commit_before_enqueue(completion_stack):
    db, repository, manager = completion_stack
    db.create_session("session-origin", "cli")
    envelope = _envelope("root-1")
    _admit(repository, envelope)
    _finish(repository, envelope)

    recovered = CoreCompletionBridge(repository, manager).reconcile_startup()

    assert recovered == [deterministic_completion_event_id(envelope, terminal_revision=1)]
    assert manager.get(recovered[0]) is not None
    assert repository.list_terminal_without_completion() == []
    candidates = list_session_inbox_candidates(
        manager, current_session_id="session-origin"
    )
    assert len(candidates) == 1
    text = format_inbox_completion(candidates[0].event)
    assert "CORE EXECUTION COMPLETED" in text
    assert "structured terminal summary" in text
    assert "focused tests passed" in text
    assert "synthetic workload" in text
    assert "keep delivery durable" in text
    assert "artifact://result/1" in text
    assert "0 subagent(s)" not in text
    assert CoreCompletionBridge(repository, manager).reconcile_startup() == []
    assert len(manager.list_pending()) == 1


def test_startup_reconcile_quarantines_orphan_child_as_local_only(completion_stack):
    _db, repository, manager = completion_stack
    orphan = _envelope(
        "orphan-child-1",
        execution_class=ExecutionClass.MANAGED_CHILD,
        parent_execution_id="missing-parent-1",
        child_invocation_id="child-call-orphan-1",
    )
    _admit(repository, orphan)
    _finish(repository, orphan, summary="historical orphan result")
    healthy = _envelope("healthy-root-after-orphan")
    _admit(repository, healthy)
    _finish(repository, healthy, summary="healthy result")

    recovered = CoreCompletionBridge(repository, manager).reconcile_startup()

    assert recovered == [
        deterministic_completion_event_id(orphan, terminal_revision=1),
        deterministic_completion_event_id(healthy, terminal_revision=1),
    ]
    completion = manager.get(recovered[0]).envelope
    assert completion.owner_scope == "system"
    assert completion.delivery_mode == "local_only"
    assert completion.origin_session_id == ""
    assert completion.origin_session_generation == ""
    assert repository.query(orphan.execution_id).outcome.summary == "historical orphan result"
    assert manager.get(recovered[1]).envelope.delivery_mode == "session_inbox"
    assert repository.list_terminal_without_completion() == []


def test_startup_reconcile_recovers_after_enqueue_before_marker(completion_stack):
    _db, repository, manager = completion_stack
    envelope = _envelope("root-1")
    _admit(repository, envelope)
    _finish(repository, envelope)
    first_bridge = CoreCompletionBridge(repository, manager)
    expected = first_bridge.build_envelope(repository.query(envelope.execution_id))
    assert manager.enqueue(expected)
    assert len(repository.list_terminal_without_completion()) == 1

    recovered = CoreCompletionBridge(repository, manager).reconcile_startup()

    assert recovered == [expected.completion_event_id]
    assert manager.get(expected.completion_event_id).envelope == expected
    assert repository.list_terminal_without_completion() == []


def test_fresh_bridge_repairs_missing_completion_marker(tmp_path):
    path = tmp_path / "state.db"
    db = SessionDB(path)
    repository = CoreExecutionRepository(db)
    envelope = _envelope("fresh-repair")
    _admit(repository, envelope)
    _finish(repository, envelope)
    db.close()

    fresh_db = SessionDB(path)
    try:
        fresh_repository = CoreExecutionRepository(fresh_db)
        fresh_manager = SharedCompletionManager(fresh_db)
        recovered = CoreCompletionBridge(
            fresh_repository, fresh_manager
        ).reconcile_startup()

        assert recovered == [
            deterministic_completion_event_id(envelope, terminal_revision=1)
        ]
        assert fresh_manager.get(recovered[0]) is not None
        assert fresh_repository.list_terminal_without_completion() == []
    finally:
        fresh_db.close()


def test_conflicting_existing_event_fails_closed_without_marking(completion_stack):
    _db, repository, manager = completion_stack
    envelope = _envelope("root-1")
    _admit(repository, envelope)
    _finish(repository, envelope)
    bridge = CoreCompletionBridge(repository, manager)
    expected = bridge.build_envelope(repository.query(envelope.execution_id))
    conflicting = replace(expected, work_id="different-work")
    assert manager.enqueue(conflicting)

    with pytest.raises(CompletionEnqueueDenied):
        bridge.publish(envelope.execution_id)

    assert len(repository.list_terminal_without_completion()) == 1
    assert manager.get(expected.completion_event_id).envelope == conflicting


def test_optional_wake_happens_only_after_durable_enqueue_and_marker(completion_stack):
    _db, repository, manager = completion_stack
    envelope = _envelope("root-1")
    _admit(repository, envelope)
    _finish(repository, envelope)
    observations: list[tuple[str, bool, bool]] = []

    def wake(event_id: str) -> None:
        observations.append(
            (
                event_id,
                manager.get(event_id) is not None,
                repository.list_terminal_without_completion() == [],
            )
        )

    completion = CoreCompletionBridge(repository, manager, wake_publisher=wake).publish(
        envelope.execution_id
    )

    assert observations == [(completion.completion_event_id, True, True)]


def test_child_terminal_uses_c1_key_and_routes_to_root_session(completion_stack):
    _db, repository, manager = completion_stack
    root = _envelope("root-1")
    repository.admit(root, _command(root, CommandKind.ADMIT))
    child = _envelope(
        "child-1",
        execution_class=ExecutionClass.MANAGED_CHILD,
        parent_execution_id="root-1",
        child_invocation_id="child-call-1",
    )
    _admit(repository, child)
    _finish(repository, child, summary="child result")

    completion = CoreCompletionBridge(repository, manager).publish(child.execution_id)

    assert completion.origin_session_id == "session-origin"
    assert completion.outcome_reference["terminal_key"] == {
        "parent_execution_id": "root-1",
        "child_invocation_id": "child-call-1",
    }
    assert completion.occurrence_id == completion.completion_event_id
    text = format_inbox_completion(manager.get(completion.completion_event_id))
    assert "CORE EXECUTION COMPLETED" in text
    assert "Execution class: managed_child" in text
    assert "child result" in text
    assert "0 subagent(s)" not in text


def test_non_session_execution_uses_local_only_delivery(completion_stack):
    _db, repository, manager = completion_stack
    envelope = _envelope(
        "standalone-1",
        execution_class=ExecutionClass.STANDALONE_ISOLATED,
        thread_key=None,
    )
    _admit(repository, envelope)
    _finish(repository, envelope)

    completion = CoreCompletionBridge(repository, manager).publish(envelope.execution_id)

    assert completion.owner_scope == "system"
    assert completion.delivery_mode == "local_only"
    assert completion.origin_session_id == ""
    assert completion.origin_session_generation == ""
    assert completion.spawn_turn_id == ""
    assert manager.get(completion.completion_event_id) is not None


def test_terminal_beyond_reconnect_page_publishes_and_replays_idempotently(
    completion_stack,
):
    _db, repository, manager = completion_stack
    envelope = _envelope("late-terminal")
    _admit(repository, envelope)
    repository.apply_observation(
        WorkerObservation(
            observation_id=RequestId("starting-late-terminal"),
            execution_id=envelope.execution_id,
            fence=envelope.execution_fence,
            kind=WorkerObservationKind.STARTING,
        )
    )
    for index in range(1_001):
        repository.apply_observation(
            WorkerObservation(
                observation_id=RequestId(f"progress-late-terminal-{index}"),
                execution_id=envelope.execution_id,
                fence=envelope.execution_fence,
                kind=WorkerObservationKind.PROGRESS,
                detail=f"progress {index}",
            )
        )
    terminal = WorkerObservation(
        observation_id=RequestId("completed-late-terminal"),
        execution_id=envelope.execution_id,
        fence=envelope.execution_fence,
        kind=WorkerObservationKind.COMPLETED,
        outcome=TerminalOutcome(TerminalState.COMPLETED, "late terminal completed"),
    )
    terminal_projection = repository.apply_observation(terminal)

    completion = CoreCompletionBridge(repository, manager).publish(
        envelope.execution_id
    )
    replay = repository.apply_observation(terminal)

    assert completion is not None
    assert replay == terminal_projection
    with pytest.raises(RepositoryConflict):
        repository.apply_observation(
            replace(
                terminal,
                outcome=TerminalOutcome(
                    TerminalState.COMPLETED, "conflicting late terminal"
                ),
            )
        )
    assert completion.created_at == _db.core_get_execution(
        str(envelope.execution_id)
    )["terminal_at"]
    first_page = repository.events(envelope.execution_id, limit=10_000)
    second_page = repository.events(
        envelope.execution_id, since_sequence=first_page[-1]["sequence"], limit=10_000
    )
    assert len(first_page) == 1_000
    assert second_page[-1]["event_kind"] == "observation:completed"
    assert repository.list_terminal_without_completion() == []
