import sqlite3
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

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
    RepositoryInjectedFailure,
    RepositoryNotFound,
    StaleAttemptFence,
    TerminalImmutable,
)
from hermes_state import SCHEMA_VERSION, SessionDB


DIGEST = "d" * 64


def _fence(attempt: str = "attempt-1", epoch: int = 1) -> ExecutionFence:
    return ExecutionFence(
        ExecutionAttemptId(attempt),
        RuntimeEpoch(epoch),
        OwnerGeneration(1),
        AgentGeneration(1),
    )


def _envelope(*, payload: bytes = b"payload") -> ExecutionAdmissionEnvelope:
    return ExecutionAdmissionEnvelope(
        schema_version=EXECUTION_ENVELOPE_SCHEMA_VERSION,
        execution_class=ExecutionClass.MANAGED_ROOT,
        runtime_domain_id=RuntimeDomainId("domain-1"),
        execution_id=ExecutionId("execution-1"),
        request_id=RequestId("admission-request-1"),
        thread_key=ThreadKey("thread-1"),
        parent_execution_id=None,
        child_invocation_id=None,
        execution_fence=_fence(),
        execution_profile_revision=ExecutionProfileRevision("profile-1", 1, DIGEST),
        resource_binding_revision=ResourceBindingRevision("resources-1", 1, DIGEST),
        capability_manifest_revision=CapabilityManifestRevision(
            "capabilities-1", 1, DIGEST
        ),
        credential_grant_revision=CredentialGrantRevision(
            CredentialGrantId("credential-grant-1"), 1, DIGEST
        ),
        payload_fingerprint=sha256_bytes(payload),
    )


def _command(kind: CommandKind, *, suffix: str | None = None) -> CoreCommand:
    request = suffix or kind.value
    return CoreCommand(
        command_key=CommandKey(
            RuntimeDomainId("core-domain"), RequestId(f"{request}-request")
        ),
        execution_id=ExecutionId("execution-1"),
        kind=kind,
        request_fingerprint=sha256_bytes(request.encode()),
    )


def _observation(
    kind: WorkerObservationKind,
    *,
    observation_id: str,
    fence: ExecutionFence | None = None,
) -> WorkerObservation:
    terminal = {
        WorkerObservationKind.COMPLETED: TerminalState.COMPLETED,
        WorkerObservationKind.FAILED: TerminalState.FAILED,
        WorkerObservationKind.INTERRUPTED: TerminalState.INTERRUPTED,
    }.get(kind)
    outcome = None if terminal is None else TerminalOutcome(terminal, kind.value)
    return WorkerObservation(
        observation_id=RequestId(observation_id),
        execution_id=ExecutionId("execution-1"),
        fence=fence or _fence(),
        kind=kind,
        outcome=outcome,
    )


@pytest.fixture()
def repository(tmp_path):
    db = SessionDB(db_path=tmp_path / "state.db")
    repo = CoreExecutionRepository(db)
    yield repo
    db.close()


def test_fresh_database_has_v19_core_tables_and_indexes(tmp_path):
    db = SessionDB(db_path=tmp_path / "state.db")
    try:
        assert SCHEMA_VERSION == 19
        tables = {
            row["name"]
            for row in db._conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'core_%'"
            )
        }
        assert tables == {
            "core_executions",
            "core_execution_attempts",
            "core_execution_commands",
            "core_execution_events",
            "core_adoption_domains",
            "core_owner_handoffs",
            "core_legacy_authority_adapters",
            "core_adoption_creators",
            "core_adoption_fence_acks",
            "core_legacy_drain_executions",
            "core_shadow_executions",
            "core_shadow_events",
            "core_shadow_mismatches",
            "core_approvals",
            "core_approval_versions",
            "core_approval_set_revisions",
            "core_compression_lineages",
            "core_compression_operations",
            "core_compression_tip_transitions",
        }
        version = db._conn.execute("SELECT version FROM schema_version").fetchone()
        assert version["version"] == 19
    finally:
        db.close()


def test_v18_predecessor_upgrades_to_v19_with_version_marker_last(tmp_path):
    path = tmp_path / "state.db"
    predecessor = sqlite3.connect(path)
    predecessor.execute("CREATE TABLE schema_version (version INTEGER NOT NULL)")
    predecessor.execute("INSERT INTO schema_version(version) VALUES (18)")
    predecessor.commit()
    predecessor.close()

    upgraded = SessionDB(db_path=path)
    try:
        assert upgraded._conn.execute(
            "SELECT version FROM schema_version"
        ).fetchone()["version"] == 19
        for table in (
            "core_executions",
            "core_adoption_domains",
            "core_shadow_executions",
            "core_approvals",
            "core_compression_lineages",
            "core_compression_operations",
            "core_compression_tip_transitions",
        ):
            assert upgraded._conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name=?",
                (table,),
            ).fetchone() is not None
    finally:
        upgraded.close()


def test_v18_to_v19_schema_failure_rolls_back_all_new_tables(tmp_path):
    path = tmp_path / "state.db"
    predecessor = sqlite3.connect(path)
    predecessor.execute("CREATE TABLE schema_version (version INTEGER NOT NULL)")
    predecessor.execute("INSERT INTO schema_version(version) VALUES (18)")
    predecessor.commit()
    predecessor.close()

    class FailingV19SessionDB(SessionDB):
        @staticmethod
        def _execute_schema_script(cursor, script):
            statement_lines = []
            for line in script.splitlines():
                statement_lines.append(line)
                candidate = "\n".join(statement_lines).strip()
                if candidate and sqlite3.complete_statement(candidate):
                    cursor.execute(candidate)
                    statement_lines.clear()
                    if "CREATE TABLE IF NOT EXISTS core_owner_handoffs" in candidate:
                        raise sqlite3.OperationalError("injected v19 DDL failure")

    with pytest.raises(sqlite3.OperationalError):
        FailingV19SessionDB(db_path=path)

    readback = sqlite3.connect(path)
    try:
        assert readback.execute("SELECT version FROM schema_version").fetchone()[0] == 18
        assert readback.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='core_owner_handoffs'"
        ).fetchone() is None
    finally:
        readback.close()


def test_admission_is_idempotent_and_conflicting_payload_fails_closed(repository):
    envelope = _envelope()
    command = _command(CommandKind.ADMIT)

    first = repository.admit(envelope, command, responsibility_profile="test", seam="fixture")
    duplicate = repository.admit(
        envelope, command, responsibility_profile="test", seam="fixture"
    )

    assert duplicate == first
    assert first.latest_event_sequence == 1
    with pytest.raises(RepositoryConflict):
        repository.admit(
            replace(envelope, payload_fingerprint=sha256_bytes(b"other")),
            command,
            responsibility_profile="test",
            seam="fixture",
        )


def test_nonimportant_projection_event_is_visible_without_state_revision_change(repository):
    envelope = _envelope()
    repository.admit(envelope, _command(CommandKind.ADMIT))
    before_row = repository._db.core_get_execution(str(envelope.execution_id))
    assert before_row is not None
    sequence = int(before_row["next_event_sequence"])

    with repository._db._lock:
        repository._db._conn.execute(
            "INSERT INTO core_execution_events "
            "(execution_id,sequence,event_id,event_kind,execution_attempt_id,"
            "payload_json,payload_fingerprint,important,created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?)",
            (
                str(envelope.execution_id),
                sequence,
                "projection:characterization:1",
                "projection.text_delta",
                str(envelope.execution_fence.execution_attempt_id),
                '{"text":"delta"}',
                "e" * 64,
                0,
                1.0,
            ),
        )
        repository._db._conn.execute(
            "UPDATE core_executions SET next_event_sequence=? WHERE execution_id=?",
            (sequence + 1, str(envelope.execution_id)),
        )
        repository._db._conn.commit()

    after_row = repository._db.core_get_execution(str(envelope.execution_id))
    projection = repository.query(envelope.execution_id)
    page = repository.read_projection_page(
        envelope.execution_id,
        after_sequence=0,
        event_kinds=("projection.text_delta",),
        limit=10,
    )

    assert after_row is not None
    assert projection is not None
    assert page is not None
    assert after_row["state_revision"] == before_row["state_revision"]
    assert projection.latest_event_sequence == sequence
    assert page.read_watermark == sequence
    assert len(page.events) == 1
    assert page.events[0]["event_kind"] == "projection.text_delta"
    assert page.events[0]["state_revision"] == before_row["state_revision"]


def test_projection_append_is_attempt_fenced_bounded_and_truncates_once(repository):
    envelope = _envelope()
    repository.admit(envelope, _command(CommandKind.ADMIT))
    repository.allocate_attempt(
        envelope.execution_id,
        envelope.execution_fence,
        lane="agent_io",
        worker_id="worker-1",
    )
    before = repository._db.core_get_execution(str(envelope.execution_id))
    assert before is not None

    assert repository.append_projection_event(
        envelope.execution_id,
        envelope.execution_fence,
        event_id="projection:test:1",
        event_kind="projection.text_delta",
        public_data={"text": "first"},
        max_events=1,
        max_bytes=1024,
    ) == "applied"
    assert repository.append_projection_event(
        envelope.execution_id,
        envelope.execution_fence,
        event_id="projection:test:2",
        event_kind="projection.text_delta",
        public_data={"text": "second"},
        max_events=1,
        max_bytes=1024,
    ) == "truncated"
    assert repository.append_projection_event(
        envelope.execution_id,
        envelope.execution_fence,
        event_id="projection:test:3",
        event_kind="projection.text_delta",
        public_data={"text": "third"},
        max_events=1,
        max_bytes=1024,
    ) == "exhausted"

    after = repository._db.core_get_execution(str(envelope.execution_id))
    assert after is not None
    assert after["state_revision"] == before["state_revision"]
    events = repository.events(envelope.execution_id)
    projection_events = [row for row in events if row["event_kind"].startswith("projection.")]
    assert [row["event_kind"] for row in projection_events] == [
        "projection.text_delta",
        "projection.truncated",
    ]

    with pytest.raises(StaleAttemptFence):
        repository.append_projection_event(
            envelope.execution_id,
            _fence("stale-attempt"),
            event_id="projection:test:stale",
            event_kind="projection.text_delta",
            public_data={"text": "stale"},
        )


def test_concurrent_duplicate_admission_creates_one_execution_and_event(repository):
    envelope = _envelope()
    command = _command(CommandKind.ADMIT)

    def admit():
        return repository.admit(envelope, command, responsibility_profile="test", seam="fixture")

    with ThreadPoolExecutor(max_workers=8) as pool:
        projections = list(pool.map(lambda _: admit(), range(16)))

    assert all(item == projections[0] for item in projections)
    assert len(repository.events(envelope.execution_id)) == 1


def test_duplicate_command_same_fingerprint_is_idempotent_but_conflict_rejected(repository):
    repository.admit(_envelope(), _command(CommandKind.ADMIT))
    queue = _command(CommandKind.QUEUE)

    first = repository.apply_command(queue)
    duplicate = repository.apply_command(queue)
    assert duplicate == first
    assert len(repository.events(ExecutionId("execution-1"))) == 2

    with pytest.raises(RepositoryConflict):
        repository.apply_command(replace(queue, request_fingerprint="e" * 64))


def test_attempt_allocation_is_single_active_and_stale_fence_is_rejected(repository):
    repository.admit(_envelope(), _command(CommandKind.ADMIT))
    repository.apply_command(_command(CommandKind.QUEUE))
    attempt = repository.allocate_attempt(
        ExecutionId("execution-1"), _fence(), lane="agent_io", worker_id="worker-1"
    )
    assert attempt.attempt_ordinal == 1

    assert repository.allocate_attempt(
        ExecutionId("execution-1"), _fence(), lane="agent_io", worker_id="worker-1"
    ) == attempt
    with pytest.raises(StaleAttemptFence):
        repository.allocate_attempt(
            ExecutionId("execution-1"), _fence("attempt-2"), lane="agent_io", worker_id="worker-2"
        )
    with pytest.raises(StaleAttemptFence):
        repository.apply_observation(
            _observation(
                WorkerObservationKind.STARTING,
                observation_id="stale",
                fence=_fence("attempt-stale"),
            )
        )


@pytest.mark.parametrize(
    "failure_boundary",
    ("after_execution", "after_admit_command", "after_queue_command", "after_attempt"),
)
def test_atomic_admission_rolls_back_every_durable_boundary(
    repository, failure_boundary
):
    envelope = _envelope()

    with pytest.raises(RepositoryInjectedFailure):
        repository.admit_queued_attempt(
            envelope,
            _command(CommandKind.ADMIT),
            _command(CommandKind.QUEUE),
            responsibility_profile="test",
            seam="fixture",
            lane="agent_io",
            worker_id="worker-1",
            inject_failure_at=failure_boundary,
        )

    assert repository.query(envelope.execution_id) is None
    assert repository.events(envelope.execution_id) == []
    assert repository._db._conn.execute(
        "SELECT COUNT(*) FROM core_execution_commands"
    ).fetchone()[0] == 0
    assert repository._db._conn.execute(
        "SELECT COUNT(*) FROM core_execution_attempts"
    ).fetchone()[0] == 0


def test_atomic_admission_is_idempotent_and_creates_recoverable_attempt(repository):
    envelope = _envelope()
    admit = _command(CommandKind.ADMIT)
    queue = _command(CommandKind.QUEUE)

    first_projection, first_attempt = repository.admit_queued_attempt(
        envelope,
        admit,
        queue,
        responsibility_profile="test",
        seam="fixture",
        lane="agent_io",
        worker_id="worker-1",
    )
    duplicate_projection, duplicate_attempt = repository.admit_queued_attempt(
        envelope,
        admit,
        queue,
        responsibility_profile="test",
        seam="fixture",
        lane="agent_io",
        worker_id="worker-1",
    )

    assert duplicate_projection == first_projection
    assert duplicate_attempt == first_attempt
    assert first_projection.execution_phase.value == "queued"
    assert first_attempt.active
    assert [event["sequence"] for event in repository.events(envelope.execution_id)] == [
        1,
        2,
        3,
    ]


def test_ordered_event_sequence_is_atomic_under_concurrent_duplicate_commands(repository):
    repository.admit(_envelope(), _command(CommandKind.ADMIT))
    queue = _command(CommandKind.QUEUE)

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda _: repository.apply_command(queue), range(16)))

    events = repository.events(ExecutionId("execution-1"))
    assert [event["sequence"] for event in events] == [1, 2]


def test_terminal_outcome_is_immutable_and_completion_marker_is_idempotent(repository):
    repository.admit(_envelope(), _command(CommandKind.ADMIT))
    repository.apply_command(_command(CommandKind.QUEUE))
    repository.allocate_attempt(
        ExecutionId("execution-1"), _fence(), lane="agent_io", worker_id="worker-1"
    )
    repository.apply_observation(
        _observation(WorkerObservationKind.STARTING, observation_id="starting")
    )
    terminal_observation = _observation(
        WorkerObservationKind.COMPLETED, observation_id="completed"
    )
    terminal = repository.apply_observation(terminal_observation)
    assert terminal.terminal_state is TerminalState.COMPLETED
    assert repository.apply_observation(terminal_observation) == terminal
    attempt_row = repository._db._conn.execute(
        "SELECT active, phase, terminal_state FROM core_execution_attempts"
    ).fetchone()
    assert dict(attempt_row) == {
        "active": 0,
        "phase": "terminal",
        "terminal_state": "completed",
    }
    assert len(repository.list_terminal_without_completion()) == 1
    assert repository.mark_completion_enqueued(
        ExecutionId("execution-1"), terminal_revision=1, completion_event_id="event-1"
    )
    assert repository.mark_completion_enqueued(
        ExecutionId("execution-1"), terminal_revision=1, completion_event_id="event-1"
    )
    assert repository.list_terminal_without_completion() == []

    with pytest.raises(TerminalImmutable):
        repository.apply_observation(
            _observation(WorkerObservationKind.FAILED, observation_id="late-failure")
        )
    with pytest.raises(TerminalImmutable):
        repository.allocate_attempt(
            ExecutionId("execution-1"),
            _fence("attempt-2"),
            lane="agent_io",
            worker_id="worker-2",
        )
    with pytest.raises(RepositoryConflict):
        repository.mark_completion_enqueued(
            ExecutionId("execution-1"), terminal_revision=1, completion_event_id="event-2"
        )


def test_execution_result_resolves_exact_message_and_verifies_integrity(repository):
    answer = ("a" * 1954) + ("界" * 1054)
    repository._db.create_session("thread-1", "api_server")
    repository._db.append_message("thread-1", "assistant", "older answer")
    message_id = repository._db.append_message("thread-1", "assistant", answer)
    repository._db.append_message("thread-1", "assistant", "newer answer")

    repository.admit(_envelope(), _command(CommandKind.ADMIT))
    repository.apply_command(_command(CommandKind.QUEUE))
    repository.allocate_attempt(
        ExecutionId("execution-1"), _fence(), lane="agent_io", worker_id="worker-1"
    )
    repository.apply_observation(
        _observation(WorkerObservationKind.STARTING, observation_id="starting")
    )
    repository.apply_observation(
        WorkerObservation(
            observation_id=RequestId("completed-with-result"),
            execution_id=ExecutionId("execution-1"),
            fence=_fence(),
            kind=WorkerObservationKind.COMPLETED,
            outcome=TerminalOutcome(
                TerminalState.COMPLETED,
                answer,
                result_message_id=message_id,
                result_sha256=sha256_bytes(answer.encode("utf-8")),
                result_utf8_bytes=len(answer.encode("utf-8")),
            ),
        )
    )

    assert repository.execution_result(ExecutionId("execution-1")) == {
        "execution_id": "execution-1",
        "session_id": "thread-1",
        "message_id": message_id,
        "sha256": sha256_bytes(answer.encode("utf-8")),
        "utf8_bytes": 5116,
        "content": answer,
    }

    repository._db.update_message_content("thread-1", message_id, "tampered")
    with pytest.raises(RepositoryConflict, match="integrity"):
        repository.execution_result(ExecutionId("execution-1"))


def test_execution_result_does_not_guess_for_legacy_terminal(repository):
    repository.admit(_envelope(), _command(CommandKind.ADMIT))
    repository.apply_command(_command(CommandKind.QUEUE))
    repository.allocate_attempt(
        ExecutionId("execution-1"), _fence(), lane="agent_io", worker_id="worker-1"
    )
    repository.apply_observation(
        _observation(WorkerObservationKind.STARTING, observation_id="starting")
    )
    repository.apply_observation(
        _observation(WorkerObservationKind.COMPLETED, observation_id="completed")
    )

    with pytest.raises(RepositoryNotFound, match="no canonical result reference"):
        repository.execution_result(ExecutionId("execution-1"))


def test_late_observation_identity_uses_indexed_durable_truth(repository):
    repository.admit(_envelope(), _command(CommandKind.ADMIT))
    repository.apply_command(_command(CommandKind.QUEUE))
    repository.allocate_attempt(
        ExecutionId("execution-1"), _fence(), lane="agent_io", worker_id="worker-1"
    )
    repository.apply_observation(
        _observation(WorkerObservationKind.STARTING, observation_id="starting")
    )
    repository.apply_observation(
        _observation(WorkerObservationKind.RUNNING, observation_id="running")
    )
    for index in range(1_001):
        repository.apply_observation(
            WorkerObservation(
                observation_id=RequestId(f"progress-{index}"),
                execution_id=ExecutionId("execution-1"),
                fence=_fence(),
                kind=WorkerObservationKind.PROGRESS,
                detail=f"progress {index}",
            )
        )
    phase_change = _observation(
        WorkerObservationKind.WAITING_FOR_USER,
        observation_id="waiting-after-page",
    )
    waiting = repository.apply_observation(phase_change)

    assert repository.apply_observation(phase_change) == waiting
    assert waiting.execution_phase.value == "waiting_for_user"
    with pytest.raises(RepositoryConflict):
        repository.apply_observation(replace(phase_change, detail="different content"))

    first_page = repository.events(ExecutionId("execution-1"), limit=10_000)
    second_page = repository.events(
        ExecutionId("execution-1"),
        since_sequence=first_page[-1]["sequence"],
        limit=10_000,
    )
    assert len(first_page) == 1_000
    assert second_page[-1]["event_kind"] == "observation:waiting_for_user"


def test_injected_failure_rolls_back_state_command_and_event(repository):
    repository.admit(_envelope(), _command(CommandKind.ADMIT))
    before = repository.query(ExecutionId("execution-1"))

    with pytest.raises(RepositoryInjectedFailure):
        repository.apply_command(_command(CommandKind.QUEUE), inject_failure=True)

    assert repository.query(ExecutionId("execution-1")) == before
    assert len(repository.events(ExecutionId("execution-1"))) == 1


def test_read_only_open_never_initializes_schema_and_classifies_failures(
    tmp_path, monkeypatch
):
    missing = tmp_path / "missing.db"
    result = CoreExecutionRepository.open_read_only(missing)
    assert result.status == "unavailable"
    assert not missing.exists()

    schema_less = tmp_path / "schema-less.db"
    sqlite3.connect(schema_less).close()
    schema_less_before = schema_less.read_bytes()
    result = CoreExecutionRepository.open_read_only(schema_less)
    assert result.status == "schema_missing"
    assert schema_less.read_bytes() == schema_less_before
    assert sqlite3.connect(schema_less).execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    ).fetchall() == []

    writable = SessionDB(db_path=tmp_path / "state.db")
    writable.close()
    result = CoreExecutionRepository.open_read_only(tmp_path / "state.db")
    try:
        assert result.status == "ok"
        assert result.repository is not None
        assert result.repository.query(ExecutionId("missing")) is None
    finally:
        if result.repository is not None:
            result.repository.close()

    corrupt = tmp_path / "corrupt.db"
    corrupt.write_bytes(b"not a sqlite database")
    corrupt_before = corrupt.read_bytes()
    assert CoreExecutionRepository.open_read_only(corrupt).status == "corrupt"
    assert corrupt.read_bytes() == corrupt_before

    def locked_session_db(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr("agent.core_runtime.repository.SessionDB", locked_session_db)
    assert CoreExecutionRepository.open_read_only(tmp_path / "state.db").status == "locked"


def test_atomic_projection_read_keeps_snapshot_and_events_on_one_watermark(tmp_path):
    path = tmp_path / "state.db"
    reader_db = SessionDB(path)
    writer_db = SessionDB(path)
    reader = CoreExecutionRepository(reader_db)
    writer = CoreExecutionRepository(writer_db)
    envelope = _envelope()
    reader.admit(envelope, _command(CommandKind.ADMIT))
    reader.apply_command(_command(CommandKind.QUEUE))
    reader.allocate_attempt(
        envelope.execution_id,
        envelope.execution_fence,
        lane="agent_io",
        worker_id="worker-1",
    )
    reader.apply_observation(
        _observation(WorkerObservationKind.STARTING, observation_id="starting")
    )

    transitioned = False

    def transition_between_snapshot_and_events(sql):
        nonlocal transitioned
        if transitioned or "FROM core_execution_events" not in sql:
            return
        transitioned = True
        writer.apply_observation(
            _observation(WorkerObservationKind.COMPLETED, observation_id="completed")
        )

    reader_db._conn.set_trace_callback(transition_between_snapshot_and_events)
    try:
        captured = reader.read_projection_page(
            envelope.execution_id,
            after_sequence=0,
            event_kinds=(
                "command:admit",
                "observation:starting",
                "observation:completed",
            ),
            limit=10,
        )
        latest = writer.read_projection_page(
            envelope.execution_id,
            after_sequence=0,
            event_kinds=(
                "command:admit",
                "observation:starting",
                "observation:completed",
            ),
            limit=10,
        )
    finally:
        reader_db._conn.set_trace_callback(None)
        writer_db.close()
        reader_db.close()

    assert transitioned
    assert captured is not None
    assert captured.projection.terminal_state is None
    assert captured.read_watermark == 4
    assert [event["sequence"] for event in captured.events] == [1, 4]
    assert latest is not None
    assert latest.projection.terminal_state is TerminalState.COMPLETED
    assert latest.read_watermark == 5
    assert [event["sequence"] for event in latest.events] == [1, 4, 5]


def test_read_only_projection_query_preserves_database_bytes(tmp_path):
    path = tmp_path / "state.db"
    writable = CoreExecutionRepository(SessionDB(path))
    envelope = _envelope()
    writable.admit(envelope, _command(CommandKind.ADMIT))
    writable.close()
    before = path.read_bytes()

    opened = CoreExecutionRepository.open_read_only(path)
    assert opened.status == "ok"
    assert opened.repository is not None
    try:
        page = opened.repository.read_projection_page(
            envelope.execution_id,
            after_sequence=0,
            event_kinds=("command:admit",),
            limit=10,
        )
        assert page is not None
        assert page.read_watermark == 1
    finally:
        opened.repository.close()

    assert path.read_bytes() == before
