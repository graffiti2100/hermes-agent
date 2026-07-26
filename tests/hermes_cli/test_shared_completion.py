from __future__ import annotations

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
