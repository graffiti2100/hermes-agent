"""Process-neutral execution intent and immutable admission envelopes."""

from dataclasses import dataclass
from enum import Enum
import re

from .errors import ContractError, UnknownContractValue
from .identity import (
    ChildInvocationId,
    CanonicalContract,
    ExecutionFence,
    ExecutionId,
    RequestId,
    RuntimeDomainId,
    ThreadKey,
    sha256_bytes,
)
from .profile import (
    CapabilityManifestRevision,
    CredentialGrantRevision,
    ExecutionProfileRevision,
    ResourceBindingRevision,
)


EXECUTION_ENVELOPE_SCHEMA_VERSION = 1
_DIGEST = re.compile(r"[0-9a-f]{64}")


class ExecutionClass(str, Enum):
    MANAGED_ROOT = "managed_root"
    MANAGED_CHILD = "managed_child"
    DETACHED_JOB = "detached_job"
    MAINTENANCE_JOB = "maintenance_job"
    EPHEMERAL_READ_ONLY_PROPOSER = "ephemeral_read_only_proposer"
    PREVIEW_SANDBOX = "preview_sandbox"
    DIAGNOSTIC = "diagnostic"
    STANDALONE_ISOLATED = "standalone_isolated"


def parse_execution_class(value: str) -> ExecutionClass:
    try:
        return ExecutionClass(value)
    except (TypeError, ValueError) as exc:
        raise UnknownContractValue(f"unknown execution class: {value!r}") from exc


_DOMAIN_SCOPED_JOBS = frozenset(
    {
    ExecutionClass.DETACHED_JOB,
    ExecutionClass.MAINTENANCE_JOB,
    }
)
_ISOLATED_CLASSES = frozenset(
    {
    ExecutionClass.EPHEMERAL_READ_ONLY_PROPOSER,
    ExecutionClass.PREVIEW_SANDBOX,
    ExecutionClass.DIAGNOSTIC,
    ExecutionClass.STANDALONE_ISOLATED,
    }
)


@dataclass(frozen=True, slots=True)
class ExecutionAdmissionEnvelope(CanonicalContract):
    schema_version: int
    execution_class: ExecutionClass
    runtime_domain_id: RuntimeDomainId | None
    execution_id: ExecutionId
    request_id: RequestId
    thread_key: ThreadKey | None
    parent_execution_id: ExecutionId | None
    child_invocation_id: ChildInvocationId | None
    execution_fence: ExecutionFence
    execution_profile_revision: ExecutionProfileRevision
    resource_binding_revision: ResourceBindingRevision
    capability_manifest_revision: CapabilityManifestRevision
    credential_grant_revision: CredentialGrantRevision
    payload_fingerprint: str

    def __post_init__(self) -> None:
        if (
            type(self.schema_version) is not int
            or self.schema_version != EXECUTION_ENVELOPE_SCHEMA_VERSION
        ):
            raise ContractError(
                f"unsupported execution envelope schema: {self.schema_version!r}"
            )
        if type(self.execution_class) is not ExecutionClass:
            raise UnknownContractValue(
                f"unknown execution class: {self.execution_class!r}"
            )
        _require_type(self.execution_id, ExecutionId, "execution_id")
        _require_type(self.request_id, RequestId, "request_id")
        _require_type(self.execution_fence, ExecutionFence, "execution_fence")
        _require_type(
            self.execution_profile_revision,
            ExecutionProfileRevision,
            "execution_profile_revision",
        )
        _require_type(
            self.resource_binding_revision,
            ResourceBindingRevision,
            "resource_binding_revision",
        )
        _require_type(
            self.capability_manifest_revision,
            CapabilityManifestRevision,
            "capability_manifest_revision",
        )
        _require_type(
            self.credential_grant_revision,
            CredentialGrantRevision,
            "credential_grant_revision",
        )
        if (
            type(self.payload_fingerprint) is not str
            or _DIGEST.fullmatch(self.payload_fingerprint) is None
        ):
            raise ContractError("payload fingerprint must be lowercase SHA-256 hex")
        self._validate_lineage()

    def _validate_lineage(self) -> None:
        if self.execution_class is ExecutionClass.MANAGED_ROOT:
            _require_type(
                self.runtime_domain_id, RuntimeDomainId, "runtime_domain_id"
            )
            _require_type(self.thread_key, ThreadKey, "thread_key")
            _require_absent(self.parent_execution_id, "parent_execution_id")
            _require_absent(self.child_invocation_id, "child_invocation_id")
            return
        if self.execution_class is ExecutionClass.MANAGED_CHILD:
            _require_type(
                self.runtime_domain_id, RuntimeDomainId, "runtime_domain_id"
            )
            _require_absent(self.thread_key, "thread_key")
            _require_type(
                self.parent_execution_id, ExecutionId, "parent_execution_id"
            )
            _require_type(
                self.child_invocation_id, ChildInvocationId, "child_invocation_id"
            )
            return
        if self.execution_class in _DOMAIN_SCOPED_JOBS:
            _require_type(
                self.runtime_domain_id, RuntimeDomainId, "runtime_domain_id"
            )
            _require_absent(self.thread_key, "thread_key")
            _require_absent(self.parent_execution_id, "parent_execution_id")
            _require_absent(self.child_invocation_id, "child_invocation_id")
            return
        if self.execution_class in _ISOLATED_CLASSES:
            _require_absent(self.runtime_domain_id, "runtime_domain_id")
            _require_absent(self.thread_key, "thread_key")
            _require_absent(self.parent_execution_id, "parent_execution_id")
            _require_absent(self.child_invocation_id, "child_invocation_id")
            return
        raise UnknownContractValue(
            f"unclassified execution class: {self.execution_class!r}"
        )

    def verify_payload(self, payload: bytes) -> None:
        if sha256_bytes(payload) != self.payload_fingerprint:
            raise ContractError("payload fingerprint mismatch")


def _require_type(value: object, expected: type, label: str) -> None:
    if type(value) is not expected:
        raise ContractError(f"{label} must be exactly {expected.__name__}")


def _require_absent(value: object, label: str) -> None:
    if value is not None:
        raise ContractError(f"{label} is forbidden for this execution class")
