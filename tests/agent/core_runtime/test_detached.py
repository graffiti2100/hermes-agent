from __future__ import annotations

import pytest

from agent.core_contracts import ExecutionClass
from agent.core_runtime.completion import CoreCompletionBridge
from agent.core_runtime.models import ExecutionPhase, TerminalState
from agent.core_runtime.repository import CoreExecutionRepository
from hermes_cli.shared_completion import SharedCompletionManager
from hermes_state import SessionDB


@pytest.fixture()
def stack(tmp_path):
    db = SessionDB(tmp_path / "state.db")
    repository = CoreExecutionRepository(db)
    manager = SharedCompletionManager(db)
    yield db, repository, manager
    db.close()


def test_detached_job_commits_one_terminal_before_local_delivery(stack):
    from agent.core_runtime.detached import DetachedJobCoordinator

    _db, repository, manager = stack
    wakes = []
    coordinator = DetachedJobCoordinator(repository, manager, process_epoch=11)
    run = coordinator.admit("creator.cron", "cron-42", b"payload")
    completion = coordinator.complete(run, {"final_response": "finished", "completed": True})

    projection = repository.query(run.execution_id)
    assert projection.execution_phase is ExecutionPhase.TERMINAL
    assert projection.terminal_state is TerminalState.COMPLETED
    assert projection.envelope.execution_class is ExecutionClass.DETACHED_JOB
    assert projection.envelope.thread_key is None
    assert projection.envelope.parent_execution_id is None
    assert completion.delivery_mode == "local_only"
    assert manager.get(completion.completion_event_id).envelope == completion


def test_parent_identity_and_unknown_creator_are_rejected_before_admission(stack):
    from agent.core_runtime.detached import DetachedJobPolicyError, DetachedJobCoordinator

    _db, repository, manager = stack
    coordinator = DetachedJobCoordinator(repository, manager, process_epoch=12)
    with pytest.raises(DetachedJobPolicyError):
        coordinator.admit("creator.unknown", "job-1", b"payload")
    with pytest.raises(DetachedJobPolicyError):
        coordinator.admit(
            "creator.cli_background",
            "job-2",
            b"payload",
            parent_thread_key="parent-session",
        )


def test_plugin_creator_cannot_receive_raw_detached_store_access(stack):
    from agent.core_runtime.detached import (
        DetachedJobPolicyError,
        create_detached_job_agent,
    )

    db, _repository, _manager = stack
    with pytest.raises(DetachedJobPolicyError, match="unknown detached creator"):
        create_detached_job_agent(
            "creator.feishu_comment",
            job_id="plugin-job",
            ledger_db=db,
            agent_factory=lambda **kwargs: object(),
        )


def test_terminal_commit_survives_publish_crash_and_redelivers_exactly(stack, monkeypatch):
    from agent.core_runtime.detached import DetachedJobCoordinator

    _db, repository, manager = stack
    coordinator = DetachedJobCoordinator(repository, manager, process_epoch=13)
    run = coordinator.admit("creator.gateway_background", "job-3", b"payload")

    original_publish = CoreCompletionBridge.publish
    monkeypatch.setattr(
        CoreCompletionBridge,
        "publish",
        lambda self, execution_id: (_ for _ in ()).throw(RuntimeError("crash")),
    )
    try:
        with pytest.raises(RuntimeError, match="crash"):
            coordinator.complete(run, {"final_response": "durable", "completed": True})
    finally:
        monkeypatch.setattr(CoreCompletionBridge, "publish", original_publish)

    projection = repository.query(run.execution_id)
    assert projection.execution_phase is ExecutionPhase.TERMINAL
    assert repository.list_terminal_without_completion() == [projection]

    recovered = CoreCompletionBridge(repository, manager).reconcile_startup()
    assert len(recovered) == 1
    assert CoreCompletionBridge(repository, manager).reconcile_startup() == []
    assert manager.get(recovered[0]).envelope.outcome_reference["outcome"]["summary"] == "durable"


def test_old_process_nonterminal_job_becomes_explicit_process_loss(stack):
    from agent.core_runtime.detached import DetachedJobCoordinator

    _db, repository, manager = stack
    old = DetachedJobCoordinator(repository, manager, process_epoch=21)
    run = old.admit("creator.tui_background", "job-4", b"payload")
    healthy = DetachedJobCoordinator(repository, manager, process_epoch=23)
    healthy_run = healthy.admit("creator.gateway_background", "job-5", b"payload")

    current = DetachedJobCoordinator(repository, manager, process_epoch=22)
    recovered = current.reconcile_process_loss(21)

    projection = repository.query(run.execution_id)
    assert recovered == [run.execution_id]
    assert projection.terminal_state is TerminalState.FAILED
    assert projection.outcome.summary == "detached job process lost before terminal commit"
    core_row = _db.core_get_execution(str(run.execution_id))
    completion = manager.get(core_row["completion_event_id"])
    assert completion.envelope.work_id == str(run.execution_id)
    assert repository.query(healthy_run.execution_id).execution_phase is ExecutionPhase.QUEUED


def test_registered_agent_wrapper_preserves_result_and_rejects_mismatched_session(stack):
    from agent.core_runtime.detached import DetachedJobPolicyError, create_detached_job_agent

    db, repository, manager = stack
    calls = []

    class FakeAgent:
        def run_conversation(self, **kwargs):
            calls.append(kwargs)
            return {"final_response": "ok", "completed": True}

    agent = create_detached_job_agent(
        "creator.cli_background",
        job_id="bg-5",
        ledger_db=db,
        agent_factory=lambda **kwargs: FakeAgent(),
        session_id="bg-5",
    )
    assert agent.run_conversation(user_message="hello", task_id="bg-5")["final_response"] == "ok"
    assert calls == [{"user_message": "hello", "task_id": "bg-5"}]
    assert repository.list_terminal_without_completion() == []
    assert manager.get(agent.completion_event_id).envelope.delivery_mode == "local_only"

    with pytest.raises(DetachedJobPolicyError):
        create_detached_job_agent(
            "creator.cli_background",
            job_id="bg-6",
            ledger_db=db,
            agent_factory=lambda **kwargs: FakeAgent(),
            session_id="different-session",
        )
