"""Durable Core terminal-outcome bridge over the shared completion rail.

Core execution truth is committed by :mod:`agent.core_runtime.repository` before
this module is called.  This bridge only projects that immutable terminal truth
into the existing completion outbox, marks the Core row after a successful
idempotent enqueue, and optionally emits a best-effort wake hint last.
"""

from __future__ import annotations

import hashlib
import logging
from typing import Callable

from agent.core_contracts import (
    ChildTerminalKey,
    ExecutionAdmissionEnvelope,
    ExecutionClass,
    ExecutionId,
    canonical_json_bytes,
)
from hermes_cli.shared_completion import CompletionEnvelope, SharedCompletionManager

from .models import ExecutionPhase, ExecutionProjection
from .repository import CoreExecutionRepository, RepositoryNotFound


logger = logging.getLogger(__name__)


class CompletionBridgeError(RuntimeError):
    """Base class for fail-closed Core completion bridge errors."""


class CompletionEnqueueDenied(CompletionBridgeError):
    """The shared completion rail rejected an envelope or identity collision."""


class OrphanManagedChildCompletion(CompletionBridgeError):
    """A durable terminal child has no durable parent to receive its outcome."""


def _terminal_key_value(envelope: ExecutionAdmissionEnvelope) -> dict[str, str]:
    if envelope.execution_class is ExecutionClass.MANAGED_CHILD:
        if envelope.parent_execution_id is None or envelope.child_invocation_id is None:
            raise CompletionBridgeError("managed child is missing its C1 terminal identity")
        key = ChildTerminalKey(
            envelope.parent_execution_id,
            envelope.child_invocation_id,
        )
        return {
            "parent_execution_id": str(key.parent_execution_id),
            "child_invocation_id": str(key.child_invocation_id),
        }
    return {"execution_id": str(envelope.execution_id)}


def deterministic_completion_event_id(
    envelope: ExecutionAdmissionEnvelope,
    *,
    terminal_revision: int,
) -> str:
    """Return the stable completion identity for one immutable terminal revision."""

    if type(envelope) is not ExecutionAdmissionEnvelope:
        raise TypeError("envelope must be an exact ExecutionAdmissionEnvelope")
    if type(terminal_revision) is not int or terminal_revision <= 0:
        raise ValueError("terminal_revision must be a positive integer")
    if envelope.execution_class is ExecutionClass.MANAGED_CHILD:
        terminal_key = ChildTerminalKey(
            envelope.parent_execution_id,
            envelope.child_invocation_id,
        )
        key_kind = "child_terminal"
    else:
        terminal_key = envelope.execution_id
        key_kind = "execution_terminal"
    key_digest = hashlib.sha256(canonical_json_bytes(terminal_key)).hexdigest()[:20]
    return (
        f"core_execution:{envelope.execution_id}:{key_kind}:"
        f"{terminal_revision}:{key_digest}"
    )


class CoreCompletionBridge:
    """Idempotently publish durable Core terminal truth to completion events."""

    def __init__(
        self,
        repository: CoreExecutionRepository,
        manager: SharedCompletionManager,
        *,
        wake_publisher: Callable[[str], None] | None = None,
    ) -> None:
        if type(repository) is not CoreExecutionRepository:
            raise TypeError("repository must be an exact CoreExecutionRepository")
        if type(manager) is not SharedCompletionManager:
            raise TypeError("manager must be an exact SharedCompletionManager")
        self._repository = repository
        self._manager = manager
        self._wake_publisher = wake_publisher

    @staticmethod
    def _origin_generation(projection: ExecutionProjection) -> str:
        fence = projection.envelope.execution_fence
        return (
            f"core-owner:{fence.owner_generation.value}:"
            f"agent:{fence.agent_generation.value}:epoch:{fence.runtime_epoch.value}"
        )

    def _root_projection(self, projection: ExecutionProjection) -> ExecutionProjection:
        """Resolve a managed child lineage to the durable managed root."""

        current = projection
        visited: set[str] = set()
        while current.envelope.execution_class is ExecutionClass.MANAGED_CHILD:
            execution_id = str(current.envelope.execution_id)
            if execution_id in visited or len(visited) >= 64:
                raise CompletionBridgeError("managed child lineage is cyclic or too deep")
            visited.add(execution_id)
            parent_id = current.envelope.parent_execution_id
            if parent_id is None:
                raise CompletionBridgeError("managed child is missing parent execution identity")
            parent = self._repository.query(parent_id)
            if parent is None:
                raise OrphanManagedChildCompletion(
                    "managed child parent execution is unavailable"
                )
            current = parent
        if current.envelope.execution_class is not ExecutionClass.MANAGED_ROOT:
            raise CompletionBridgeError("managed child lineage does not terminate at a managed root")
        return current

    def _root_delivery_mode(self, root: ExecutionProjection) -> str:
        seam = self._repository.execution_seam(root.envelope.execution_id)
        if seam in {"api_session_managed_root", "api_chat_completions_managed_root"}:
            return "reconnect_retrieval"
        return "session_inbox"

    def _delivery_fields(
        self, projection: ExecutionProjection
    ) -> tuple[str, str, str, str, str]:
        execution_class = projection.envelope.execution_class
        if execution_class is ExecutionClass.MANAGED_CHILD:
            try:
                root = self._root_projection(projection)
            except OrphanManagedChildCompletion:
                logger.error(
                    "Quarantining orphan managed-child completion as local-only: %s",
                    projection.envelope.execution_id,
                )
                return ("system", "local_only", "", "", "")
            thread_key = root.envelope.thread_key
            if thread_key is None:
                raise CompletionBridgeError("managed root has no durable thread key")
            delivery_mode = self._root_delivery_mode(root)
            return (
                "session",
                delivery_mode,
                str(thread_key),
                self._origin_generation(root),
                str(projection.envelope.request_id),
            )
        if execution_class is ExecutionClass.MANAGED_ROOT:
            root = self._root_projection(projection)
            thread_key = root.envelope.thread_key
            if thread_key is None:
                raise CompletionBridgeError("managed root has no durable thread key")
            delivery_mode = self._root_delivery_mode(root)
            return (
                "session",
                delivery_mode,
                str(thread_key),
                self._origin_generation(root),
                str(projection.envelope.request_id),
            )
        return ("system", "local_only", "", "", "")

    def _terminal_created_at(self, projection: ExecutionProjection) -> float:
        try:
            return self._repository.terminal_created_at(
                projection.envelope.execution_id
            )
        except RepositoryNotFound as exc:
            raise CompletionBridgeError(
                "terminal projection is no longer durable"
            ) from exc

    def build_envelope(self, projection: ExecutionProjection | None) -> CompletionEnvelope:
        """Build an immutable shared envelope without parsing prose."""

        if type(projection) is not ExecutionProjection:
            raise TypeError("projection must be an exact ExecutionProjection")
        if (
            projection.execution_phase is not ExecutionPhase.TERMINAL
            or projection.terminal_state is None
            or projection.outcome is None
            or projection.terminal_revision <= 0
        ):
            raise CompletionBridgeError("completion requires durable terminal Core truth")

        envelope = projection.envelope
        event_id = deterministic_completion_event_id(
            envelope,
            terminal_revision=projection.terminal_revision,
        )
        owner_scope, delivery_mode, origin_id, origin_generation, spawn_turn = (
            self._delivery_fields(projection)
        )
        outcome = projection.outcome
        outcome_reference = {
            "schema_version": 1,
            "kind": "core_execution_terminal",
            "execution_id": str(envelope.execution_id),
            "execution_class": envelope.execution_class.value,
            "request_id": str(envelope.request_id),
            "terminal_key": _terminal_key_value(envelope),
            "outcome": {
                "terminal_state": outcome.terminal_state.value,
                "summary": outcome.summary,
                "verification": list(outcome.verification),
                "blockers": list(outcome.blockers),
                "limitations": list(outcome.limitations),
                "decisions": list(outcome.decisions),
                "artifact_handles": list(outcome.artifact_handles),
            },
        }
        if outcome.result_message_id is not None:
            outcome_reference["outcome"].update(
                {
                    "result_message_id": outcome.result_message_id,
                    "result_sha256": outcome.result_sha256,
                    "result_utf8_bytes": outcome.result_utf8_bytes,
                }
            )
        return CompletionEnvelope(
            completion_event_id=event_id,
            work_type="core_execution",
            work_id=str(envelope.execution_id),
            terminal_revision=projection.terminal_revision,
            origin_session_id=origin_id,
            origin_session_generation=origin_generation,
            spawn_turn_id=spawn_turn,
            goal_id=None,
            epoch_id=str(envelope.execution_fence.runtime_epoch.value),
            terminal_state=projection.terminal_state.value,
            outcome_reference=outcome_reference,
            created_at=self._terminal_created_at(projection),
            producer_kind="core_runtime",
            work_class="finite_job",
            owner_scope=owner_scope,
            event_kind="terminal",
            definition_id="core_execution",
            occurrence_id=event_id,
            delivery_mode=delivery_mode,
            delivery_targets=(origin_id,) if delivery_mode == "reconnect_retrieval" else (),
        )

    def publish(self, execution_id: ExecutionId) -> CompletionEnvelope | None:
        """Enqueue one terminal execution and then durably mark it as enqueued."""

        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        projection = self._repository.query(execution_id)
        if projection is None:
            raise RepositoryNotFound(str(execution_id))
        if projection.execution_phase is not ExecutionPhase.TERMINAL:
            return None

        envelope = self.build_envelope(projection)
        if not self._manager.enqueue(envelope):
            raise CompletionEnqueueDenied(
                f"shared completion enqueue denied for {envelope.completion_event_id}"
            )
        self._repository.mark_completion_enqueued(
            execution_id,
            terminal_revision=projection.terminal_revision,
            completion_event_id=envelope.completion_event_id,
        )
        if self._wake_publisher is not None:
            try:
                self._wake_publisher(envelope.completion_event_id)
            except Exception as exc:  # wake hints never override durable truth
                logger.warning("Core completion wake hint failed: %s", exc)
        return envelope

    def reconcile_startup(self, *, limit: int = 100) -> list[str]:
        """Republish terminal rows whose durable Core marker is still missing."""

        recovered: list[str] = []
        for projection in self._repository.list_terminal_without_completion(limit=limit):
            envelope = self.publish(projection.envelope.execution_id)
            if envelope is not None:
                recovered.append(envelope.completion_event_id)
        return recovered
