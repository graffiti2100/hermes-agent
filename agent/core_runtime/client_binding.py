"""Internal translation from the stable public V1 contract to accepted C1 values."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from agent.core_client_public import AdmitRequestV1, canonical_json_bytes
from agent.core_contracts import (
    ChildInvocationId,
    ExecutionClass,
    ExecutionId,
    RequestId,
    RuntimeDomainId,
    ThreadKey,
)


@dataclass(frozen=True, slots=True)
class BoundAdmitRequestV1:
    """Validated caller-owned admission intent before Core allocates authority fields."""

    runtime_domain_id: RuntimeDomainId
    request_id: RequestId
    execution_class: ExecutionClass
    thread_key: ThreadKey | None
    parent_execution_id: ExecutionId | None
    child_invocation_id: ChildInvocationId | None
    registered_executor_id: str
    input: Any
    input_bytes: bytes
    payload_fingerprint: str
    expected_adoption_generation: int
    expected_registry_digest: str
    contract_digest: str


def bind_admit_request(request: AdmitRequestV1) -> BoundAdmitRequestV1:
    """Translate public scalar identities without allocating Core-owned state."""
    if type(request) is not AdmitRequestV1:
        raise TypeError("request must be exactly AdmitRequestV1")
    return BoundAdmitRequestV1(
        runtime_domain_id=RuntimeDomainId(request.header.runtime_domain_id),
        request_id=RequestId(request.header.command_key.request_id),
        execution_class=ExecutionClass(request.execution_class.value),
        thread_key=ThreadKey(request.thread_key) if request.thread_key is not None else None,
        parent_execution_id=(
            ExecutionId(request.parent_execution_id)
            if request.parent_execution_id is not None
            else None
        ),
        child_invocation_id=(
            ChildInvocationId(request.child_invocation_id)
            if request.child_invocation_id is not None
            else None
        ),
        registered_executor_id=request.registered_executor_id,
        input=request.input,
        input_bytes=canonical_json_bytes(request.input),
        payload_fingerprint=request.payload_fingerprint,
        expected_adoption_generation=request.header.expected_adoption_generation,
        expected_registry_digest=request.header.expected_registry_digest,
        contract_digest=request.header.contract_digest,
    )
