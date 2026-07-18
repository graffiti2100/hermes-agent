"""The 21-case controlled-continuation safety/workflow regression matrix.

Cases 1-13 exercise the durable lease gate and recovery contracts.  Cases 14-21
use deterministic adapters only; they never call GitHub, Vimeo, a browser, a
course site, or a production service.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Optional

import pytest

from hermes_cli.continuation_leases import ContinuationLeaseManager, EventType
from hermes_state import SessionDB


class ProReviewStatus(str, Enum):
    WAITING_FOR_MARKER = "waiting_for_marker"
    REPORTED = "reported"
    BLOCKED = "blocked"
    FAILED = "failed"


@dataclass
class ProReviewWorkflow:
    """Deterministic fake adapter: validates and reports each marker once."""

    expected_issue_id: str
    status: ProReviewStatus = ProReviewStatus.WAITING_FOR_MARKER
    reported_marker_ids: set[str] = field(default_factory=set)

    def process_marker(self, marker: Optional[dict[str, Any]], report: Callable[[dict[str, Any]], None]):
        if not isinstance(marker, dict):
            self.status = ProReviewStatus.BLOCKED
            return self.status
        marker_id = str(marker.get("marker_id") or "")
        issue_id = str(marker.get("issue_id") or "")
        result = marker.get("result")
        if not marker_id or issue_id != self.expected_issue_id or not isinstance(result, str) or not result.strip():
            self.status = ProReviewStatus.BLOCKED
            return self.status
        if marker_id in self.reported_marker_ids or marker.get("already_reported") is True:
            self.status = ProReviewStatus.REPORTED
            return self.status
        try:
            report(marker)
        except Exception:
            self.status = ProReviewStatus.FAILED
            return self.status
        self.reported_marker_ids.add(marker_id)
        self.status = ProReviewStatus.REPORTED
        return self.status


class CourseStatus(str, Enum):
    PLAY_REQUESTED = "play_requested"
    PLAYING = "playing"
    MEDIA_ENDED = "media_ended"
    PROGRESS_ACCEPTED = "progress_accepted"
    PROGRESS_REJECTED = "progress_rejected"
    PROGRESS_UNKNOWN = "progress_unknown"
    DONE = "done"
    BLOCKED = "blocked"


@dataclass
class CourseWorkflow:
    """Deterministic fake adapter for authoritative course completion rules."""

    status: CourseStatus = CourseStatus.PLAY_REQUESTED
    media_ended: bool = False
    audio_ready: bool = False
    progress_accepted: bool = False
    transcription_attempts: int = 0
    notes: Optional[str] = None

    def play(self):
        self.status = CourseStatus.PLAYING
        return self.status

    def mark_audio_ready(self):
        self.audio_ready = True
        return self.status

    def mark_media_ended(self):
        self.media_ended = True
        self.status = CourseStatus.MEDIA_ENDED
        return self.status

    def verify_progress(self, read_progress: Callable[[], Optional[bool]], *, max_attempts: int = 3):
        if not self.media_ended:
            self.status = CourseStatus.BLOCKED
            return self.status
        for _ in range(max(1, max_attempts)):
            result = read_progress()
            if result is True:
                self.progress_accepted = True
                self.status = CourseStatus.PROGRESS_ACCEPTED
                return self.status
            if result is False:
                self.status = CourseStatus.PROGRESS_REJECTED
                return self.status
        self.status = CourseStatus.PROGRESS_UNKNOWN
        return self.status

    def transcribe(self, transcriber: Callable[[], str], *, max_attempts: int = 2):
        if not (self.media_ended and self.progress_accepted and self.audio_ready):
            self.status = CourseStatus.BLOCKED
            return self.status
        if self.notes is not None:
            self.status = CourseStatus.DONE
            return self.status
        for _ in range(max(1, max_attempts)):
            self.transcription_attempts += 1
            try:
                notes = transcriber()
                if not isinstance(notes, str) or not notes.strip():
                    raise ValueError("empty transcription")
                self.notes = notes
                self.status = CourseStatus.DONE
                return self.status
            except Exception:
                pass
        self.status = CourseStatus.BLOCKED
        return self.status


def _db(tmp_path, name="state.db"):
    return SessionDB(db_path=tmp_path / name)


def _arm_process(manager, *, session="s", goal="g", epoch="e", process="p", budget=2):
    return manager.arm_process_session(
        session_id=session,
        goal_id=goal,
        epoch_id=epoch,
        process_session_id=process,
        event_type=EventType.COMPLETION,
        budget_remaining=budget,
        ttl_seconds=60,
    )


def _event(*, session="s", process="p", event_id="process:p:completion"):
    return dict(
        session_id=session,
        owner_type="process_session",
        owner_id=process,
        source="process_registry",
        event_type="completion",
        event_id=event_id,
    )


def _claim(manager, event, *, goal="g", epoch="e"):
    return manager.authorize_and_claim(**event, goal_id=goal, epoch_id=epoch)


# Safety gate -----------------------------------------------------------------


def test_matrix_01_no_goal_or_lease_completion_is_status_only_zero_turns():
    from tui_gateway import server

    turns = []
    status = ["process completed"]
    if server._notification_event_should_start_turn({"type": "completion"}):
        turns.append("unexpected")
    assert status == ["process completed"]
    assert turns == []


def test_matrix_02_active_goal_without_lease_is_denied_zero_turns(tmp_path):
    db = _db(tmp_path)
    result = _claim(ContinuationLeaseManager(db), _event(), goal="active-goal")
    assert result.authorized is False
    assert db.list_continuation_leases(session_id="s") == []
    db.close()


def test_matrix_03_matching_armed_lease_authorizes_exactly_one_turn(tmp_path):
    db = _db(tmp_path)
    manager = ContinuationLeaseManager(db)
    lease = _arm_process(manager)
    event = _event()
    assert lease is not None and manager.trigger(**event)
    first = _claim(manager, event)
    second = _claim(manager, event)
    assert first.authorized is True
    assert second.authorized is False
    assert manager.mark_running(lease.lease_id)
    assert manager.complete(lease.lease_id)
    db.close()


def test_matrix_04_mismatched_orphan_and_stale_events_are_denied(tmp_path):
    db = _db(tmp_path)
    manager = ContinuationLeaseManager(db)
    assert _arm_process(manager) is not None
    assert manager.trigger(**_event(process="orphan")) is False
    assert manager.trigger(**_event(event_id="stale")) is True
    assert _claim(manager, _event(event_id="different")).authorized is False
    db.close()


def test_matrix_05_duplicate_and_restart_replay_are_at_most_once(tmp_path):
    db = _db(tmp_path)
    manager = ContinuationLeaseManager(db)
    lease = _arm_process(manager)
    event = _event()
    assert lease is not None and manager.trigger(**event)
    assert _claim(manager, event).authorized
    assert manager.mark_running(lease.lease_id)
    assert manager.complete(lease.lease_id)
    db.close()

    reopened = _db(tmp_path)
    replay = ContinuationLeaseManager(reopened)
    assert replay.trigger(**event) is False
    assert _claim(replay, event).authorized is False
    reopened.close()


# Concurrency and preemption --------------------------------------------------


def test_matrix_06_completion_while_busy_is_queued_once_without_spin():
    from tui_gateway import server

    session = {"session_key": "s", "running": True, "history_lock": threading.Lock()}
    first = {"event_id": "one"}
    second = {"event_id": "two"}
    assert server._dispatch_background_event("r", "sid", session, first, "one", requeue_on_busy=True) is False
    assert server._dispatch_background_event("r", "sid", session, second, "two", requeue_on_busy=True) is False
    assert session["_queued_continuation_event"]["evt"] == first


@pytest.mark.parametrize("race_window", ["before_claim", "after_claim_before_running"])
def test_matrix_07_real_user_input_cancels_queued_authority_before_dispatch(tmp_path, race_window):
    db = _db(tmp_path, f"{race_window}.db")
    manager = ContinuationLeaseManager(db)
    lease = _arm_process(manager)
    event = _event()
    assert lease is not None and manager.trigger(**event)
    if race_window == "after_claim_before_running":
        assert _claim(manager, event).authorized is True
    assert manager.cancel_session("s", reason="user input preempted queued continuation") == 1
    assert _claim(manager, event).authorized is False
    assert manager.mark_running(lease.lease_id) is False
    assert db.get_continuation_lease(lease.lease_id)["state"] == "cancelled"
    db.close()


@pytest.mark.parametrize("mode", ["goal_pause_or_clear", "new_or_close", "expiry"])
def test_matrix_08_goal_or_session_lifecycle_and_expiry_cancel_wake(tmp_path, mode):
    db = _db(tmp_path, f"{mode}.db")
    manager = ContinuationLeaseManager(db)
    lease = _arm_process(manager)
    event = _event()
    assert lease is not None
    if mode == "goal_pause_or_clear":
        assert manager.cancel_goal("s", "g", reason="goal paused or cleared") == 1
    elif mode == "new_or_close":
        assert manager.cancel_session("s", reason="new or session close") == 1
    else:
        db._execute_write(
            lambda conn: conn.execute(
                "UPDATE continuation_leases SET expires_at=? WHERE lease_id=?",
                (time.time() - 1, lease.lease_id),
            ).rowcount
        )
        assert manager.expire() == 1
    assert manager.trigger(**event) is False
    assert _claim(manager, event).authorized is False
    db.close()


def test_matrix_09_compression_migration_preserves_exactly_one_owner(tmp_path):
    db = _db(tmp_path)
    manager = ContinuationLeaseManager(db)
    lease = _arm_process(manager, session="parent")
    assert lease is not None and manager.migrate_session("parent", "child")
    parent_event = _event(session="parent")
    child_event = _event(session="child")
    assert manager.trigger(**parent_event) is False
    assert manager.trigger(**child_event) is True
    assert _claim(manager, child_event).authorized is True
    assert _claim(manager, child_event).authorized is False
    db.close()


def test_matrix_10_chain_budget_exhaustion_stops_autonomously(monkeypatch, tmp_path):
    from hermes_cli import goals
    from hermes_cli.goals import GoalManager

    monkeypatch.setenv("HERMES_HOME", str(tmp_path / "home"))
    goals._DB_CACHE.clear()
    manager = GoalManager(session_id="budget", default_max_turns=2)
    state = manager.set("bounded", max_turns=2)
    state.continuation_epoch_id = "epoch"
    state.continuation_budget_remaining = 1
    goals.save_goal("budget", state)
    assert manager.consume_continuation_budget() is True
    assert manager.consume_continuation_budget() is False
    assert manager.state.status == "paused"
    assert manager.state.continuation_budget_remaining == 0
    for db in list(goals._DB_CACHE.values()):
        db.close()
    goals._DB_CACHE.clear()


# Restart durability ----------------------------------------------------------


def test_matrix_11_restart_before_event_recovers_persisted_lease_safely(tmp_path):
    db = _db(tmp_path)
    lease = _arm_process(ContinuationLeaseManager(db))
    assert lease is not None
    db.close()

    reopened = _db(tmp_path)
    manager = ContinuationLeaseManager(reopened)
    event = _event()
    assert manager.trigger(**event)
    assert _claim(manager, event).authorized
    reopened.close()


def test_matrix_12_restart_after_claim_reclaims_once_without_duplicate(tmp_path):
    db = _db(tmp_path)
    manager = ContinuationLeaseManager(db)
    lease = _arm_process(manager)
    event = _event()
    assert lease is not None and manager.trigger(**event)
    assert _claim(manager, event).authorized
    db._execute_write(
        lambda conn: conn.execute(
            "UPDATE continuation_leases SET claimed_at=? WHERE lease_id=?",
            (time.time() - 120, lease.lease_id),
        ).rowcount
    )
    db.close()

    reopened = _db(tmp_path)
    recovered = ContinuationLeaseManager(reopened)
    assert recovered.release_stale_claims(session_id="s", stale_after_seconds=30) == 1
    assert _claim(recovered, event).authorized
    assert _claim(recovered, event).authorized is False
    assert recovered.mark_running(lease.lease_id)
    reopened.close()


def test_matrix_13_corrupt_or_incomplete_state_fails_closed(tmp_path):
    class BrokenDB:
        def trigger_continuation_lease(self, **_kwargs):
            raise RuntimeError("corrupt state")

        def claim_continuation_lease(self, **_kwargs):
            raise RuntimeError("corrupt state")

    broken = ContinuationLeaseManager(BrokenDB())
    assert broken.trigger(**_event()) is False
    assert _claim(broken, _event()).authorized is False

    db = _db(tmp_path)
    assert db.arm_continuation_lease(
        lease_id="bad",
        session_id="",
        goal_id="g",
        epoch_id="e",
        owner_type="process_session",
        owner_id="p",
        source="process_registry",
        event_type="completion",
        budget_remaining=1,
        expires_at=time.time() + 60,
    ) is False
    db.close()


# Pro workflow fixture --------------------------------------------------------


def test_matrix_14_pro_marker_is_verified_reported_and_marked_once():
    reports = []
    workflow = ProReviewWorkflow(expected_issue_id="42")
    marker = {"marker_id": "m1", "issue_id": "42", "result": "review complete"}
    assert workflow.process_marker(marker, reports.append) == ProReviewStatus.REPORTED
    assert workflow.process_marker(marker, reports.append) == ProReviewStatus.REPORTED
    assert reports == [marker]
    assert workflow.reported_marker_ids == {"m1"}


@pytest.mark.parametrize(
    "marker",
    [None, {}, {"marker_id": "m1", "issue_id": "99", "result": "wrong issue"}],
)
def test_matrix_15_pro_missing_malformed_or_issue_mismatch_blocks(marker):
    reports = []
    workflow = ProReviewWorkflow(expected_issue_id="42")
    assert workflow.process_marker(marker, reports.append) == ProReviewStatus.BLOCKED
    assert reports == []


def test_matrix_16_pro_already_reported_marker_does_not_duplicate_report():
    reports = []
    workflow = ProReviewWorkflow(expected_issue_id="42")
    marker = {
        "marker_id": "m1",
        "issue_id": "42",
        "result": "already done",
        "already_reported": True,
    }
    assert workflow.process_marker(marker, reports.append) == ProReviewStatus.REPORTED
    assert reports == []


# Course workflow fixture/state machine --------------------------------------


def test_matrix_17_course_play_alone_never_completes_playback():
    workflow = CourseWorkflow()
    assert workflow.play() == CourseStatus.PLAYING
    assert workflow.media_ended is False
    assert workflow.status != CourseStatus.DONE


def test_matrix_18_course_audio_ready_without_vimeo_end_is_incomplete():
    workflow = CourseWorkflow()
    workflow.play()
    workflow.mark_audio_ready()
    assert workflow.transcribe(lambda: "notes") == CourseStatus.BLOCKED
    assert workflow.media_ended is False
    assert workflow.status != CourseStatus.DONE


def test_matrix_19_course_vimeo_end_unknown_progress_retries_then_unknown():
    attempts = []
    workflow = CourseWorkflow()
    workflow.mark_media_ended()

    def unresolved():
        attempts.append(1)
        return None

    assert workflow.verify_progress(unresolved, max_attempts=3) == CourseStatus.PROGRESS_UNKNOWN
    assert len(attempts) == 3
    assert workflow.status != CourseStatus.DONE


def test_matrix_20_course_progress_and_audio_chain_transcription_once():
    calls = []
    workflow = CourseWorkflow()
    workflow.mark_audio_ready()
    workflow.mark_media_ended()
    assert workflow.verify_progress(lambda: True) == CourseStatus.PROGRESS_ACCEPTED

    def transcribe():
        calls.append(1)
        return "verified notes"

    assert workflow.transcribe(transcribe) == CourseStatus.DONE
    assert workflow.transcribe(transcribe) == CourseStatus.DONE
    assert calls == [1]
    assert workflow.notes == "verified notes"


def test_matrix_21_course_transcription_failure_retries_then_blocks_not_done():
    workflow = CourseWorkflow()
    workflow.mark_audio_ready()
    workflow.mark_media_ended()
    assert workflow.verify_progress(lambda: True) == CourseStatus.PROGRESS_ACCEPTED

    def fail():
        raise RuntimeError("transcription unavailable")

    assert workflow.transcribe(fail, max_attempts=2) == CourseStatus.BLOCKED
    assert workflow.transcription_attempts == 2
    assert workflow.notes is None
    assert workflow.status != CourseStatus.DONE


def test_duplicate_claim_stress_has_one_winner_per_event(tmp_path):
    """Repeated two-connection races never produce two wake authorities."""
    db1 = _db(tmp_path)
    db2 = _db(tmp_path)
    try:
        for index in range(25):
            process_id = f"p-{index}"
            event_id = f"process:{process_id}:completion"
            manager = ContinuationLeaseManager(db1)
            lease = _arm_process(manager, process=process_id)
            event = _event(process=process_id, event_id=event_id)
            assert lease is not None and manager.trigger(**event)
            barrier = threading.Barrier(2)
            results = []

            def claim(db):
                barrier.wait()
                results.append(bool(db.claim_continuation_lease(
                    **event,
                    goal_id="g",
                    epoch_id="e",
                )))

            threads = [threading.Thread(target=claim, args=(db,)) for db in (db1, db2)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            assert sorted(results) == [False, True]
            assert db1.mark_continuation_lease_running(lease.lease_id)
            assert db1.complete_continuation_lease(lease.lease_id)
    finally:
        db1.close()
        db2.close()
