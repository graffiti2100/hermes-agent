from __future__ import annotations

import pytest
import sqlite3
import threading
import time

from hermes_cli.continuation_leases import CompletionEnvelope, SharedCompletionManager
from hermes_state import SessionDB


def _db(tmp_path):
    return SessionDB(db_path=tmp_path / "state.db")


def _envelope(**overrides):
    values = {
        "completion_event_id": "completion:event-1",
        "work_type": "async_delegation",
        "work_id": "deleg-1",
        "terminal_revision": 1,
        "origin_session_id": "session-origin",
        "origin_session_generation": "generation-1",
        "spawn_turn_id": "turn-1",
        "goal_id": "goal-1",
        "epoch_id": "epoch-1",
        "terminal_state": "completed",
        "outcome_reference": {"kind": "delegation", "id": "deleg-1"},
        "created_at": time.time(),
    }
    values.update(overrides)
    return CompletionEnvelope(**values)


def test_completion_envelope_round_trips_and_enqueue_is_idempotent(tmp_path):
    db = _db(tmp_path)
    manager = SharedCompletionManager(db)
    envelope = _envelope()

    assert manager.enqueue(envelope) is True
    assert manager.enqueue(envelope) is True
    row = manager.get(envelope.completion_event_id)
    assert row is not None
    assert row.envelope == envelope
    assert row.delivery_state == "pending"
    db.close()

    reopened = _db(tmp_path)
    restored = SharedCompletionManager(reopened).get(envelope.completion_event_id)
    assert restored is not None
    assert restored.envelope == envelope
    reopened.close()


def test_event_identity_collision_with_different_payload_fails_closed(tmp_path):
    db = _db(tmp_path)
    manager = SharedCompletionManager(db)
    assert manager.enqueue(_envelope()) is True
    assert manager.enqueue(_envelope(work_id="deleg-other")) is False
    assert manager.get("completion:event-1").envelope.work_id == "deleg-1"
    db.close()


def test_only_exact_origin_and_generation_can_claim(tmp_path):
    db = _db(tmp_path)
    manager = SharedCompletionManager(db)
    manager.enqueue(_envelope())

    assert manager.claim_next(
        origin_session_id="wrong-session",
        origin_session_generation="generation-1",
        claimant_id="consumer-wrong-session",
        lease_seconds=30,
    ) is None
    assert manager.claim_next(
        origin_session_id="session-origin",
        origin_session_generation="wrong-generation",
        claimant_id="consumer-wrong-generation",
        lease_seconds=30,
    ) is None

    claim = manager.claim_next(
        origin_session_id="session-origin",
        origin_session_generation="generation-1",
        claimant_id="consumer-right",
        lease_seconds=30,
    )
    assert claim is not None
    assert claim.event.envelope.completion_event_id == "completion:event-1"
    db.close()


def test_two_consumers_racing_claim_have_one_winner(tmp_path):
    db1 = _db(tmp_path)
    db2 = _db(tmp_path)
    SharedCompletionManager(db1).enqueue(_envelope())
    barrier = threading.Barrier(2)
    claims = []

    def claim(db, claimant):
        barrier.wait()
        claims.append(
            SharedCompletionManager(db).claim_next(
                origin_session_id="session-origin",
                origin_session_generation="generation-1",
                claimant_id=claimant,
                lease_seconds=30,
            )
        )

    threads = [
        threading.Thread(target=claim, args=(db1, "consumer-1")),
        threading.Thread(target=claim, args=(db2, "consumer-2")),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert sum(claim is not None for claim in claims) == 1
    db1.close()
    db2.close()


def test_expired_claim_is_replayed_with_a_new_claim_identity(tmp_path):
    db = _db(tmp_path)
    manager = SharedCompletionManager(db)
    manager.enqueue(_envelope())
    first = manager.claim_next(
        origin_session_id="session-origin",
        origin_session_generation="generation-1",
        claimant_id="consumer-1",
        lease_seconds=0.01,
    )
    assert first is not None
    time.sleep(0.02)

    second = manager.claim_next(
        origin_session_id="session-origin",
        origin_session_generation="generation-1",
        claimant_id="consumer-2",
        lease_seconds=30,
    )
    assert second is not None
    assert second.claim_id != first.claim_id
    assert second.event.envelope.completion_event_id == first.event.envelope.completion_event_id
    db.close()


def test_ack_requires_durable_disposition_and_message_commit_is_exactly_once(tmp_path):
    db = _db(tmp_path)
    manager = SharedCompletionManager(db)
    manager.enqueue(_envelope())
    claim = manager.claim_next(
        origin_session_id="session-origin",
        origin_session_generation="generation-1",
        claimant_id="consumer-1",
        lease_seconds=30,
    )
    assert claim is not None

    assert manager.ack("completion:event-1", claim.claim_id) is False
    assert manager.record_disposition(
        "completion:event-1",
        claim.claim_id,
        disposition="visible",
        message_id="message-1",
    ) is True
    # Replay after message commit but before ack may repeat the same commit only.
    assert manager.record_disposition(
        "completion:event-1",
        claim.claim_id,
        disposition="visible",
        message_id="message-1",
    ) is True
    assert manager.record_disposition(
        "completion:event-1",
        claim.claim_id,
        disposition="visible",
        message_id="message-2",
    ) is False
    assert manager.ack("completion:event-1", claim.claim_id) is True
    assert manager.ack("completion:event-1", claim.claim_id) is True

    event = manager.get("completion:event-1")
    assert event.delivery_state == "acknowledged"
    assert event.user_visible_disposition == "visible"
    assert event.message_id == "message-1"
    db.close()


@pytest.mark.parametrize(
    ("work_class", "owner_scope", "event_kind", "delivery_mode", "targets"),
    [
        ("finite_job", "session", "terminal", "session_inbox", ()),
        ("recurring_run", "system", "terminal", "configured_channel", ("telegram:42",)),
        ("service_lifecycle", "system", "lifecycle", "fanout", ("slack:ops", "local",)),
        ("watcher_result", "external", "occurrence", "reconnect_retrieval", ("operator-inbox",)),
        ("maintenance_job", "system", "terminal", "local_only", ()),
    ],
)
def test_generic_work_and_delivery_taxonomy_round_trips(
    tmp_path, work_class, owner_scope, event_kind, delivery_mode, targets
):
    db = _db(tmp_path)
    manager = SharedCompletionManager(db)
    session_owned = owner_scope == "session"
    envelope = _envelope(
        completion_event_id=f"completion:{work_class}",
        work_type="generic_completion",
        work_id=f"instance:{work_class}",
        producer_kind="test_producer",
        work_class=work_class,
        owner_scope=owner_scope,
        event_kind=event_kind,
        definition_id=f"definition:{work_class}",
        occurrence_id=f"occurrence:{work_class}",
        delivery_mode=delivery_mode,
        delivery_targets=targets,
        origin_session_id="session-origin" if session_owned else "",
        origin_session_generation="generation-1" if session_owned else "",
        spawn_turn_id="turn-1" if session_owned else "",
    )

    assert manager.enqueue(envelope) is True
    assert manager.get(envelope.completion_event_id).envelope == envelope
    db.close()


def test_taxonomy_is_part_of_immutable_identity_and_invalid_delivery_fails_closed(tmp_path):
    db = _db(tmp_path)
    manager = SharedCompletionManager(db)
    configured = _envelope(
        producer_kind="cron",
        work_class="recurring_run",
        owner_scope="system",
        event_kind="terminal",
        definition_id="cron-definition-1",
        occurrence_id="cron-run-1",
        delivery_mode="configured_channel",
        delivery_targets=("telegram:42",),
        origin_session_id="",
        origin_session_generation="",
        spawn_turn_id="",
    )
    assert manager.enqueue(configured) is True
    assert manager.enqueue(
        _envelope(
            producer_kind="cron",
            work_class="recurring_run",
            owner_scope="system",
            event_kind="terminal",
            definition_id="cron-definition-1",
            occurrence_id="cron-run-1",
            delivery_mode="local_only",
            delivery_targets=(),
            origin_session_id="",
            origin_session_generation="",
            spawn_turn_id="",
        )
    ) is False
    assert manager.enqueue(
        _envelope(
            completion_event_id="completion:invalid-fanout",
            producer_kind="service",
            work_class="service_lifecycle",
            owner_scope="system",
            event_kind="lifecycle",
            definition_id="service-1",
            occurrence_id="restart-1",
            delivery_mode="fanout",
            delivery_targets=("slack:ops",),
            origin_session_id="",
            origin_session_generation="",
            spawn_turn_id="",
        )
    ) is False
    db.close()


def test_existing_v1_completion_table_reconciles_v2_taxonomy_columns(tmp_path):
    db_path = tmp_path / "state.db"
    conn = sqlite3.connect(db_path)
    conn.execute(
        """CREATE TABLE completion_events (
            completion_event_id TEXT PRIMARY KEY,
            work_type TEXT NOT NULL,
            work_id TEXT NOT NULL,
            terminal_revision INTEGER NOT NULL,
            origin_session_id TEXT NOT NULL,
            origin_session_generation TEXT NOT NULL,
            spawn_turn_id TEXT NOT NULL,
            goal_id TEXT,
            epoch_id TEXT,
            terminal_state TEXT NOT NULL,
            outcome_reference_json TEXT NOT NULL,
            immutable_fingerprint TEXT NOT NULL,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            delivery_state TEXT NOT NULL DEFAULT 'pending',
            claim_id TEXT,
            claimant_id TEXT,
            claimed_at REAL,
            claim_expires_at REAL,
            delivery_attempts INTEGER NOT NULL DEFAULT 0,
            user_visible_disposition TEXT,
            message_id TEXT,
            disposed_at REAL,
            acknowledged_at REAL,
            last_error_category TEXT,
            cleanup_state TEXT,
            cleanup_updated_at REAL,
            cleanup_error_category TEXT
        )"""
    )
    conn.commit()
    conn.close()

    db = SessionDB(db_path=db_path)
    columns = {
        row["name"]
        for row in db._conn.execute("PRAGMA table_info(completion_events)").fetchall()
    }
    assert {
        "producer_kind", "work_class", "owner_scope", "event_kind",
        "definition_id", "occurrence_id", "delivery_mode", "delivery_targets_json",
    } <= columns
    manager = SharedCompletionManager(db)
    assert manager.enqueue(
        _envelope(
            completion_event_id="completion:maintenance-after-reconcile",
            producer_kind="checkpoint_maintenance",
            work_class="maintenance_job",
            owner_scope="system",
            event_kind="terminal",
            definition_id="checkpoint-prune",
            occurrence_id="run-1",
            delivery_mode="local_only",
            delivery_targets=(),
            origin_session_id="",
            origin_session_generation="",
            spawn_turn_id="",
        )
    ) is True
    db.close()
