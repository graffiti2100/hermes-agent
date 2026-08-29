"""Agent-shaped projection adapter for ACP, CLI and Desktop/TUI surfaces."""

from __future__ import annotations

import time
import uuid

from .encoding import canonical_sha256
from .types import (
    CONTRACT_VERSION,
    AdmitRequestV1,
    CancelReasonCodeV1,
    CancelRequestV1,
    CommandKeyV1,
    ControlHeaderV1,
    ExecutionClassV1,
)


class CoreManagedSurfaceAgent:
    """Translate the legacy agent-shaped UI boundary into Core V1 commands."""

    def __init__(self, *, client, registered_executor_id: str, session_id: str, thread_key: str | None = None, model: str = "", platform: str = "", stream_delta_callback=None, ephemeral_system_prompt: str | None = None, **_ignored) -> None:
        self._client = client
        self._executor_id = registered_executor_id
        self.session_id = session_id
        self._thread_key = thread_key or session_id
        self.model = model
        self.platform = platform
        self._stream_delta_callback = stream_delta_callback
        self._instructions = ephemeral_system_prompt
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

    def run_conversation(self, user_message: str, conversation_history=None, task_id: str | None = None, **_kwargs):
        capabilities = self._client.capabilities()
        payload = {
            "input": user_message,
            "conversation_history": list(conversation_history or ()),
            "session_id": self.session_id,
            "model": self.model or None,
            "instructions": self._instructions,
            "metadata": {"source": self._executor_id},
        }
        payload = {key: value for key, value in payload.items() if value is not None}
        request_id = f"surface-{self._executor_id}-{uuid.uuid4().hex}"
        receipt = self._client.admit(AdmitRequestV1(
            header=self._header(capabilities, request_id),
            execution_class=ExecutionClassV1.MANAGED_ROOT,
            thread_key=self._thread_key,
            parent_execution_id=None,
            child_invocation_id=None,
            registered_executor_id=self._executor_id,
            input=payload,
            payload_fingerprint=canonical_sha256(payload),
        ))
        self._core_execution_id = receipt.execution_id
        self._execution_revision = receipt.execution_revision
        deadline = time.monotonic() + 600.0
        while time.monotonic() < deadline:
            snapshot = self._client.get_execution(receipt.execution_id)
            self._execution_revision = snapshot.execution_revision
            if snapshot.terminal_state is not None:
                summary = snapshot.summary or snapshot.terminal_state.value
                if callable(self._stream_delta_callback) and summary:
                    self._stream_delta_callback(summary)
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
        request_id = f"surface-cancel-{self._core_execution_id}-{uuid.uuid4().hex}"
        self._client.cancel(CancelRequestV1(
            header=self._header(capabilities, request_id),
            execution_id=self._core_execution_id,
            reason_code=CancelReasonCodeV1.USER_REQUESTED,
            reason_detail=str(reason)[:512],
            expected_execution_revision=self._execution_revision,
        ))
        return True

    def close(self) -> None:
        return None
