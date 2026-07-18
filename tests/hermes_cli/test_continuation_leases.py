import threading
import time

from hermes_state import SessionDB


def _db(tmp_path):
    return SessionDB(db_path=tmp_path / "state.db")


def _lease_args(**overrides):
    args = dict(
        lease_id="lease-1",
        session_id="conversation-1",
        goal_id="goal-1",
        epoch_id="epoch-1",
        owner_type="process_session",
        owner_id="proc-1",
        source="process_registry",
        event_type="completion",
        budget_remaining=3,
        expires_at=time.time() + 60,
    )
    args.update(overrides)
    return args


def test_schema_is_idempotent_and_lease_round_trips(tmp_path):
    db = _db(tmp_path)
    assert db.arm_continuation_lease(**_lease_args())
    assert not db.arm_continuation_lease(**_lease_args())
    row = db.get_continuation_lease("lease-1")
    assert row["state"] == "armed"
    assert row["goal_id"] == "goal-1"
    db.close()

    reopened = _db(tmp_path)
    assert reopened.get_continuation_lease("lease-1")["state"] == "armed"
    reopened.close()


def test_exact_event_is_required_and_terminal_state_is_immutable(tmp_path):
    db = _db(tmp_path)
    db.arm_continuation_lease(**_lease_args())
    assert not db.trigger_continuation_lease(
        session_id="conversation-1", owner_type="process_session", owner_id="proc-1",
        source="process_registry", event_type="watch_match", event_id="event-1",
    )
    assert db.trigger_continuation_lease(
        session_id="conversation-1", owner_type="process_session", owner_id="proc-1",
        source="process_registry", event_type="completion", event_id="event-1",
    )
    assert not db.claim_continuation_lease(
        session_id="conversation-1", goal_id="wrong", epoch_id="epoch-1",
        owner_type="process_session", owner_id="proc-1", source="process_registry",
        event_type="completion", event_id="event-1",
    )
    claimed = db.claim_continuation_lease(
        session_id="conversation-1", goal_id="goal-1", epoch_id="epoch-1",
        owner_type="process_session", owner_id="proc-1", source="process_registry",
        event_type="completion", event_id="event-1",
    )
    assert claimed and claimed["state"] == "claimed"
    assert db.mark_continuation_lease_running("lease-1")
    assert db.complete_continuation_lease("lease-1")
    assert not db.cancel_continuation_lease("lease-1", reason="too late")
    assert db.get_continuation_lease("lease-1")["state"] == "completed"
    db.close()


def test_expired_and_invalid_leases_fail_closed(tmp_path):
    db = _db(tmp_path)
    assert not db.arm_continuation_lease(**_lease_args(budget_remaining=0))
    assert not db.arm_continuation_lease(**_lease_args(lease_id="expired", expires_at=time.time() - 1))
    db.arm_continuation_lease(**_lease_args(lease_id="soon", expires_at=time.time() + 0.01))
    time.sleep(0.02)
    assert db.expire_continuation_leases() == 1
    assert not db.trigger_continuation_lease(
        session_id="conversation-1", owner_type="process_session", owner_id="proc-1",
        source="process_registry", event_type="completion", event_id="late",
    )
    assert db.get_continuation_lease("soon")["state"] == "expired"
    db.close()


def test_two_connections_racing_claim_have_one_winner(tmp_path):
    db1 = _db(tmp_path)
    db2 = _db(tmp_path)
    db1.arm_continuation_lease(**_lease_args())
    assert db1.trigger_continuation_lease(
        session_id="conversation-1", owner_type="process_session", owner_id="proc-1",
        source="process_registry", event_type="completion", event_id="event-race",
    )
    barrier = threading.Barrier(2)
    results = []

    def claim(db):
        barrier.wait()
        results.append(bool(db.claim_continuation_lease(
            session_id="conversation-1", goal_id="goal-1", epoch_id="epoch-1",
            owner_type="process_session", owner_id="proc-1", source="process_registry",
            event_type="completion", event_id="event-race",
        )))

    threads = [threading.Thread(target=claim, args=(db,)) for db in (db1, db2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sorted(results) == [False, True]
    db1.close()
    db2.close()


def test_domain_api_denies_exceptions_and_supports_cancellation(tmp_path):
    from hermes_cli.continuation_leases import ContinuationLeaseManager, EventType

    db = _db(tmp_path)
    manager = ContinuationLeaseManager(db)
    lease = manager.arm_process_session(
        session_id="conversation-1", goal_id="goal-1", epoch_id="epoch-1",
        process_session_id="proc-1", event_type=EventType.COMPLETION,
        budget_remaining=2, ttl_seconds=60,
    )
    assert lease is not None
    event = dict(
        session_id="conversation-1", owner_type="process_session", owner_id="proc-1",
        source="process_registry", event_type="completion", event_id="event-1",
    )
    assert manager.trigger(**event)
    denied = manager.authorize_and_claim(**event, goal_id="wrong", epoch_id="epoch-1")
    assert not denied.authorized
    allowed = manager.authorize_and_claim(**event, goal_id="goal-1", epoch_id="epoch-1")
    assert allowed.authorized and allowed.lease.lease_id == lease.lease_id
    assert manager.mark_running(lease.lease_id)
    assert manager.complete(lease.lease_id)

    manager.arm_process_session(
        session_id="conversation-1", goal_id="goal-1", epoch_id="epoch-1",
        process_session_id="proc-2", event_type=EventType.COMPLETION,
        budget_remaining=1, ttl_seconds=60,
    )
    assert manager.cancel_goal("conversation-1", "goal-1") == 1

    class BrokenDB:
        def claim_continuation_lease(self, **_kwargs):
            raise RuntimeError("db unavailable")

    result = ContinuationLeaseManager(BrokenDB()).authorize_and_claim(**event, goal_id="goal-1", epoch_id="epoch-1")
    assert not result.authorized and "error" in result.reason
    db.close()


def test_due_timers_and_stale_claim_recovery_are_deterministic(tmp_path):
    from hermes_cli.continuation_leases import ContinuationLeaseManager

    db = _db(tmp_path)
    manager = ContinuationLeaseManager(db)
    lease = manager.arm_timer(
        session_id="conversation-1",
        goal_id="goal-1",
        epoch_id="epoch-1",
        timer_id=f"timer:conversation-1:{time.time() - 1}",
        budget_remaining=2,
        ttl_seconds=60,
    )
    assert lease is not None
    due = manager.list_due_timers(session_id="conversation-1")
    assert [row.lease_id for row in due] == [lease.lease_id]
    event_id = manager.timer_event_id(lease)
    assert event_id
    assert manager.trigger(
        session_id="conversation-1",
        owner_type="timer",
        owner_id=lease.owner_id,
        source="goal_timer",
        event_type="timer",
        event_id=event_id,
    )
    claimed = manager.authorize_and_claim(
        session_id="conversation-1",
        goal_id="goal-1",
        epoch_id="epoch-1",
        owner_type="timer",
        owner_id=lease.owner_id,
        source="goal_timer",
        event_type="timer",
        event_id=event_id,
    )
    assert claimed.authorized
    db._execute_write(
        lambda conn: conn.execute(
            "UPDATE continuation_leases SET claimed_at = ? WHERE lease_id = ?",
            (time.time() - 120, lease.lease_id),
        ).rowcount
    )
    assert manager.release_stale_claims(session_id="conversation-1", stale_after_seconds=30) == 1
    assert db.get_continuation_lease(lease.lease_id)["state"] == "triggered"
    db.close()


def test_migrating_leases_cancels_conflicts_and_reanchors_owner_session(tmp_path):
    from hermes_cli.continuation_leases import ContinuationLeaseManager, EventType

    db = _db(tmp_path)
    manager = ContinuationLeaseManager(db)
    lease = manager.arm_process_session(
        session_id="parent",
        goal_id="goal-1",
        epoch_id="epoch-1",
        process_session_id="proc-1",
        event_type=EventType.COMPLETION,
        budget_remaining=1,
        ttl_seconds=60,
    )
    assert lease is not None
    assert manager.migrate_session("parent", "child")
    migrated = db.get_continuation_lease(lease.lease_id)
    assert migrated["session_id"] == "child"

    other = manager.arm_process_session(
        session_id="other-parent",
        goal_id="goal-2",
        epoch_id="epoch-2",
        process_session_id="proc-2",
        event_type=EventType.COMPLETION,
        budget_remaining=1,
        ttl_seconds=60,
    )
    child_live = manager.arm_process_session(
        session_id="other-child",
        goal_id="goal-3",
        epoch_id="epoch-3",
        process_session_id="proc-3",
        event_type=EventType.COMPLETION,
        budget_remaining=1,
        ttl_seconds=60,
    )
    assert other is not None and child_live is not None
    assert not manager.migrate_session("other-parent", "other-child")
    assert db.get_continuation_lease(other.lease_id)["state"] == "cancelled"
    assert db.get_continuation_lease(child_live.lease_id)["state"] == "cancelled"
    db.close()
