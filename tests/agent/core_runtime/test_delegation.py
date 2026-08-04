from __future__ import annotations

from dataclasses import replace

import pytest

from agent.core_contracts import (
    AgentGeneration,
    ExecutionAttemptId,
    ExecutionClass,
    ExecutionFence,
    OwnerGeneration,
    RuntimeEpoch,
)
from agent.core_runtime.models import ExecutionPhase, TerminalState
from agent.core_runtime.repository import CoreExecutionRepository, StaleAttemptFence
from hermes_state import SessionDB


@pytest.fixture()
def child_stack(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    repository = CoreExecutionRepository(db)
    yield db, repository
    db.close()


def test_child_identity_terminal_and_exact_duplicate(child_stack):
    from agent.core_runtime.delegation import ManagedChildCoordinator

    _db, repository = child_stack
    coordinator = ManagedChildCoordinator(repository, process_epoch=41)
    run = coordinator.admit(
        "parent-execution-1",
        "child-call-1",
        b"payload",
        owner_generation=7,
    )

    projection = repository.query(run.execution_id)
    assert projection.envelope.execution_class is ExecutionClass.MANAGED_CHILD
    assert str(projection.envelope.parent_execution_id) == "parent-execution-1"
    assert str(projection.envelope.child_invocation_id) == "child-call-1"
    assert projection.envelope.thread_key is None

    first = coordinator.complete(run, {"final_response": "done", "completed": True})
    replay = coordinator.complete(run, {"final_response": "done", "completed": True})
    assert first == replay
    assert replay.execution_phase is ExecutionPhase.TERMINAL
    assert replay.terminal_state is TerminalState.COMPLETED


def test_child_stale_attempt_and_owner_generation_drift_fail_closed(child_stack):
    from agent.core_runtime.delegation import (
        ManagedChildCoordinator,
        ManagedChildPolicyError,
        create_managed_child_agent,
    )

    db, repository = child_stack
    coordinator = ManagedChildCoordinator(repository, process_epoch=42)
    run = coordinator.admit(
        "parent-execution-2",
        "child-call-2",
        b"payload",
        owner_generation=8,
    )
    stale = replace(
        run,
        fence=ExecutionFence(
            ExecutionAttemptId("stale-attempt"),
            RuntimeEpoch(42),
            OwnerGeneration(8),
            AgentGeneration(1),
        ),
    )
    with pytest.raises(StaleAttemptFence):
        coordinator.complete(stale, {"final_response": "stale"})

    class Parent:
        session_id = "parent-session"
        _core_owner_generation = "owner-generation-1"

    with pytest.raises(ManagedChildPolicyError, match="owner generation"):
        create_managed_child_agent(
            parent_agent=Parent(),
            owner_session_id="parent-session",
            owner_session_generation="owner-generation-2",
            child_invocation_id="child-call-3",
            ledger_db=db,
            agent_factory=lambda **kwargs: object(),
        )


def test_child_process_loss_is_explicit_and_epoch_scoped(child_stack):
    from agent.core_runtime.delegation import ManagedChildCoordinator

    _db, repository = child_stack
    lost = ManagedChildCoordinator(repository, process_epoch=51)
    lost_run = lost.admit(
        "parent-execution-3", "child-call-4", b"lost", owner_generation=9
    )
    healthy = ManagedChildCoordinator(repository, process_epoch=53)
    healthy_run = healthy.admit(
        "parent-execution-3", "child-call-5", b"healthy", owner_generation=9
    )

    current = ManagedChildCoordinator(repository, process_epoch=52)
    assert current.reconcile_process_loss(51) == [lost_run.execution_id]
    assert repository.query(lost_run.execution_id).terminal_state is TerminalState.FAILED
    assert repository.query(healthy_run.execution_id).execution_phase is ExecutionPhase.QUEUED


def test_registered_child_wrapper_terminalizes_before_return(child_stack):
    from agent.core_runtime.delegation import create_managed_child_agent

    db, repository = child_stack

    class Parent:
        session_id = "parent-session"

    class Child:
        session_id = "child-session"

        def run_conversation(self, **kwargs):
            return {"final_response": "ok", "completed": True}

    child = create_managed_child_agent(
        parent_agent=Parent(),
        owner_session_id="parent-session",
        owner_session_generation="parent-session",
        child_invocation_id="child-call-6",
        ledger_db=db,
        agent_factory=lambda **kwargs: Child(),
    )
    result = child.run_conversation(user_message="hello", task_id="child-call-6")

    assert result["final_response"] == "ok"
    projection = repository.query(child.core_execution_id)
    assert projection.execution_phase is ExecutionPhase.TERMINAL
    assert child.core_terminal_reference == {
        "execution_id": str(child.core_execution_id),
        "parent_execution_id": str(projection.envelope.parent_execution_id),
        "child_invocation_id": "child-call-6",
        "terminal_revision": 1,
    }


def test_child_wrapper_owner_drift_fails_closed_before_terminal(child_stack):
    from agent.core_runtime.delegation import (
        ManagedChildPolicyError,
        create_managed_child_agent,
    )

    db, repository = child_stack

    class Parent:
        session_id = "parent-session"
        _core_owner_generation = "owner-generation-1"

    class Child:
        def run_conversation(self, **kwargs):
            Parent._core_owner_generation = "owner-generation-2"
            return {"final_response": "must not commit", "completed": True}

    child = create_managed_child_agent(
        parent_agent=Parent(),
        owner_session_id="parent-session",
        owner_session_generation="owner-generation-1",
        child_invocation_id="child-call-owner-drift",
        ledger_db=db,
        agent_factory=lambda **kwargs: Child(),
    )

    with pytest.raises(ManagedChildPolicyError, match="owner generation"):
        child.run_conversation(user_message="hello")
    assert repository.query(child.core_execution_id).execution_phase is ExecutionPhase.QUEUED
