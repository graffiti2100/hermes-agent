"""Agent-shaped projection adapter for ACP, CLI and Desktop/TUI surfaces."""

from __future__ import annotations

import hashlib
import time

from .encoding import canonical_json_bytes, canonical_sha256
from .types import (
    CONTRACT_VERSION,
    AdmitRequestV1,
    CancelReasonCodeV1,
    CancelRequestV1,
    CommandKeyV1,
    CommandKindV1,
    ControlHeaderV1,
    ExecutionClassV1,
)
from agent.core_projection_public import ProjectionEventKindV1, ProjectionEventQueryV1

from .projection_delivery import deliver_tool_projection_event


class CoreManagedSurfaceAgent:
    """Translate the legacy agent-shaped UI boundary into Core V1 commands."""

    _MAX_ADMISSION_INPUT_BYTES = 65_536

    def __init__(self, *, client, registered_executor_id: str, session_id: str, thread_key: str | None = None, model: str = "", platform: str = "", stream_delta_callback=None, tool_start_callback=None, tool_complete_callback=None, tool_failed_callback=None, tool_progress_callback=None, ephemeral_system_prompt: str | None = None, **_ignored) -> None:
        self._client = client
        self._executor_id = registered_executor_id
        self.session_id = session_id
        self._thread_key = thread_key or session_id
        self.model = model
        self.platform = platform
        self._stream_delta_callback = stream_delta_callback
        self.tool_start_callback = tool_start_callback
        self.tool_complete_callback = tool_complete_callback
        self.tool_failed_callback = tool_failed_callback
        self.tool_progress_callback = tool_progress_callback
        self._instructions = ephemeral_system_prompt
        self._operation_store = _ignored.get("session_db")
        self._core_execution_id: str | None = None
        self._execution_revision: int | None = None
        self.session_prompt_tokens = 0
        self.session_completion_tokens = 0
        self.session_total_tokens = 0

    def _header(self, capabilities, request_id: str) -> ControlHeaderV1:
        key = CommandKeyV1(capabilities.runtime_domain_id, request_id)
        return ControlHeaderV1(
            contract_version=CONTRACT_VERSION,
            contract_digest=capabilities.contract_digest,
            runtime_domain_id=capabilities.runtime_domain_id,
            expected_adoption_generation=capabilities.adoption_generation,
            expected_registry_digest=capabilities.registry_digest,
            command_key=key,
        )

    @staticmethod
    def _request_id(prefix: str, logical_operation_id: str) -> str:
        digest = hashlib.sha256(logical_operation_id.encode("utf-8")).hexdigest()[:40]
        return f"{prefix}-{digest}"

    @staticmethod
    def _validate_receipt(receipt, request, command_kind: CommandKindV1):
        if (
            receipt.command_key != request.header.command_key
            or receipt.command_kind is not command_kind
            or receipt.command_fingerprint != canonical_sha256(request)
        ):
            raise RuntimeError("Core command receipt does not match the attempted command")
        return receipt

    def _recover_receipt(
        self,
        command_key: CommandKeyV1,
        original: Exception,
        request,
        command_kind: CommandKindV1,
    ):
        if getattr(original, "code", None) is not None:
            raise original
        try:
            receipt = self._client.get_command_receipt(command_key)
        except Exception:
            raise original
        return self._validate_receipt(receipt, request, command_kind)

    def _emit_projection(self, event, callback) -> bool:
        data = event.public_data
        if event.kind is ProjectionEventKindV1.TEXT_DELTA:
            text = str(data.get("text") or "")
            if text and callable(callback):
                callback(text)
            return bool(text)
        deliver_tool_projection_event(
            event,
            tool_start_callback=self.tool_start_callback,
            tool_complete_callback=self.tool_complete_callback,
            tool_failed_callback=self.tool_failed_callback,
            tool_progress_callback=self.tool_progress_callback,
        )
        return False

    @staticmethod
    def _admission_history(conversation_history):
        """Copy replay messages without the local-storage timestamp field."""
        result = []
        for item in conversation_history or ():
            if type(item) is dict and "timestamp" in item:
                item = dict(item)
                item.pop("timestamp")
            result.append(item)
        return result

    @classmethod
    def _bounded_admission_payload(cls, payload):
        """Keep the newest complete user-turn suffix within the Core input cap."""
        if len(canonical_json_bytes(payload)) <= cls._MAX_ADMISSION_INPUT_BYTES:
            return payload
        history = payload.get("conversation_history") or []
        empty = dict(payload)
        empty["conversation_history"] = []
        history_budget = (
            cls._MAX_ADMISSION_INPUT_BYTES - len(canonical_json_bytes(empty)) + 2
        )
        used = 2  # canonical bytes for []
        count = 0
        start = None
        for index in range(len(history) - 1, -1, -1):
            item_size = len(canonical_json_bytes(history[index]))
            candidate = used + item_size + (1 if count else 0)
            if candidate > history_budget:
                break
            used = candidate
            count += 1
            item = history[index]
            if type(item) is dict and item.get("role") == "user":
                start = index
        bounded = dict(payload)
        bounded["conversation_history"] = history[start:] if start is not None else []
        return bounded

    def run_conversation(self, user_message: str, conversation_history=None, task_id: str | None = None, **_kwargs):
        capabilities = self._client.capabilities()
        self._client.projection_capabilities()
        payload = {
            "input": user_message,
            "conversation_history": self._admission_history(conversation_history),
            "session_id": self.session_id,
            "model": self.model or None,
            "instructions": self._instructions,
            "metadata": {"source": self._executor_id},
        }
        payload = {key: value for key, value in payload.items() if value is not None}
        payload = self._bounded_admission_payload(payload)
        payload_fingerprint = canonical_sha256(payload)
        logical_operation_id = _kwargs.get("logical_operation_id")
        recovered_pending = False
        if logical_operation_id is None and self._operation_store is not None:
            ingress = self.platform or self._executor_id
            operation_fingerprint = canonical_sha256({
                "input": user_message,
                "instructions": self._instructions,
                "model": self.model or None,
            })
            pending = self._operation_store.get_pending_surface_operation(
                ingress=ingress,
                session_id=self.session_id,
            )
            recovered_pending = pending is not None
            logical_operation_id = self._operation_store.reserve_surface_operation(
                ingress=ingress,
                session_id=self.session_id,
                request_fingerprint=operation_fingerprint,
            )
        if not logical_operation_id:
            raise RuntimeError("managed surface requires a durable logical operation identity")
        logical_operation_id = str(logical_operation_id)
        request_id = self._request_id(f"surface-{self._executor_id}", logical_operation_id)
        command_key = CommandKeyV1(capabilities.runtime_domain_id, request_id)
        request = AdmitRequestV1(
            header=self._header(capabilities, request_id),
            execution_class=ExecutionClassV1.MANAGED_ROOT,
            thread_key=self._thread_key,
            parent_execution_id=None,
            child_invocation_id=None,
            registered_executor_id=self._executor_id,
            input=payload,
            payload_fingerprint=payload_fingerprint,
        )
        receipt = None
        if recovered_pending:
            try:
                receipt = self._validate_receipt(
                    self._client.get_command_receipt(command_key),
                    request,
                    CommandKindV1.ADMIT,
                )
            except Exception as lookup_error:
                code = getattr(getattr(lookup_error, "code", None), "value", "")
                if code != "not_found":
                    raise
        if receipt is None:
            try:
                receipt = self._client.admit(request)
            except Exception as exc:
                receipt = self._recover_receipt(
                    command_key, exc, request, CommandKindV1.ADMIT
                )
        self._core_execution_id = receipt.execution_id
        self._execution_revision = receipt.execution_revision
        deadline = time.monotonic() + 600.0
        next_sequence = 0
        emitted_text = False
        callback = _kwargs.get("stream_callback") or self._stream_delta_callback or getattr(
            self, "stream_delta_callback", None
        )
        while time.monotonic() < deadline:
            page = self._client.read_projection_events(ProjectionEventQueryV1(
                execution_id=receipt.execution_id,
                limit=100,
                since_sequence=next_sequence,
            ))
            for event in page.events:
                emitted_text = self._emit_projection(event, callback) or emitted_text
            next_sequence = page.next_sequence
            if page.has_more:
                continue
            snapshot = self._client.get_execution(receipt.execution_id)
            self._execution_revision = snapshot.execution_revision
            if snapshot.terminal_state is not None:
                # Terminal fences later appends, so a final drain closes the
                # page-read/snapshot-read race without polling heuristics.
                while True:
                    final_page = self._client.read_projection_events(ProjectionEventQueryV1(
                        execution_id=receipt.execution_id,
                        limit=100,
                        since_sequence=next_sequence,
                    ))
                    for event in final_page.events:
                        emitted_text = self._emit_projection(event, callback) or emitted_text
                    next_sequence = final_page.next_sequence
                    if not final_page.has_more:
                        break
                summary = snapshot.summary or snapshot.terminal_state.value
                if callable(callback) and summary and not emitted_text:
                    callback(summary)
                if self._operation_store is not None:
                    self._operation_store.complete_surface_operation(
                        logical_operation_id,
                        execution_id=receipt.execution_id,
                    )
                failed = snapshot.terminal_state.value != "COMPLETED"
                return {
                    "final_response": summary,
                    "completed": not failed,
                    "failed": failed,
                    "error": summary if failed else None,
                    "session_id": self.session_id,
                    "core_execution_id": receipt.execution_id,
                    "messages": [],
                }
            time.sleep(0.05)
        raise TimeoutError("Core managed surface execution did not terminalize in time")

    def interrupt(self, reason: str = "user requested") -> bool:
        if self._core_execution_id is None:
            return False
        capabilities = self._client.capabilities()
        logical_id = f"cancel:{self._core_execution_id}:{hashlib.sha256(str(reason).encode('utf-8')).hexdigest()}"
        request_id = self._request_id("surface-cancel", logical_id)
        command_key = CommandKeyV1(capabilities.runtime_domain_id, request_id)
        request = CancelRequestV1(
            header=self._header(capabilities, request_id),
            execution_id=self._core_execution_id,
            reason_code=CancelReasonCodeV1.USER_REQUESTED,
            reason_detail=str(reason)[:512],
            expected_execution_revision=None,
        )
        try:
            self._client.cancel(request)
            return True
        except Exception as exc:
            self._recover_receipt(
                command_key, exc, request, CommandKindV1.CANCEL
            )
            return True

    def close(self) -> None:
        return None
