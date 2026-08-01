"""Fail-closed external executable compatibility admission without launcher wiring."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import re

from agent.core_contracts import (
    ExecutionFence,
    ExecutionId,
    ExtensionAdmissionDecision,
    ExtensionAdmissionRequest,
    ExtensionSourceKind,
    ExtensionTrustMode,
    OSIsolationAttestation,
    RPC_SCHEMA_VERSION,
    SerializedRPCEnvelope,
    TCBManifest,
    canonical_json_bytes,
    decide_extension_admission,
    sha256_bytes,
)


EXTERNAL_WORKER_SCHEMA_VERSION = 1
_DIGEST = re.compile(r"[0-9a-f]{64}")
_ENVIRONMENT_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")
_MODULE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_.]{0,255}")
_MAX_ARGUMENTS = 128
_MAX_ARGUMENT_LENGTH = 4096


class ExternalAdmissionError(ValueError):
    """An executable descriptor or serialized worker envelope is malformed."""


class WorkingDirectoryPolicy(str, Enum):
    """Reviewed policy for selecting an executable's working directory."""

    INHERIT_HOST = "inherit_host"
    ISOLATED_TEMPORARY = "isolated_temporary"
    REGISTERED_FIXED = "registered_fixed"


class CancellationCapability(str, Enum):
    """Cancellation behavior declared by the compatibility descriptor."""

    NONE = "none"
    AUTHENTICATED_RPC = "authenticated_rpc"
    SUPERVISED_PROCESS = "supervised_process"


def _require_identifier(value: object, label: str) -> None:
    if type(value) is not str or not value or value != value.strip():
        raise ExternalAdmissionError(f"{label} must be a normalized non-empty string")
    if len(value) > 256 or any(ord(character) < 32 for character in value):
        raise ExternalAdmissionError(f"{label} is invalid")


def _require_digest(value: object, label: str) -> None:
    if type(value) is not str or _DIGEST.fullmatch(value) is None:
        raise ExternalAdmissionError(f"{label} must be lowercase SHA-256 hex")


def _deny(reason: str) -> ExtensionAdmissionDecision:
    return ExtensionAdmissionDecision(
        allowed=False,
        mode=ExtensionTrustMode.DISABLED,
        reason=reason,
    )


@dataclass(frozen=True, slots=True)
class ExecutableAdmissionPolicy:
    """Freshness input supplied by the future Core host, not by the executable."""

    current_isolation_attestation_revision: str | None

    def __post_init__(self) -> None:
        revision = self.current_isolation_attestation_revision
        if revision is not None:
            _require_identifier(revision, "current isolation attestation revision")


@dataclass(frozen=True, slots=True)
class RegisteredExecutableDescriptor:
    """Immutable launch compatibility data; it contains no launcher or live handle."""

    executable_id: str
    module_name: str
    source_kind: ExtensionSourceKind
    requested_mode: ExtensionTrustMode
    source_digest: str
    reviewed_manifest_revision: str | None
    reviewed_tcb_manifest_digest: str | None
    argv_schema: tuple[str, ...]
    cwd_policy: WorkingDirectoryPolicy
    allowed_environment_names: tuple[str, ...]
    rpc_schema_version: int
    cancellation_capability: CancellationCapability
    isolation_attestation: OSIsolationAttestation | None
    isolation_attestation_revision: str | None

    def __post_init__(self) -> None:
        _require_identifier(self.executable_id, "executable_id")
        if type(self.module_name) is not str or _MODULE_NAME.fullmatch(
            self.module_name
        ) is None:
            raise ExternalAdmissionError("module_name is invalid")
        if type(self.source_kind) is not ExtensionSourceKind:
            raise ExternalAdmissionError("source_kind must be an exact ExtensionSourceKind")
        if type(self.requested_mode) is not ExtensionTrustMode:
            raise ExternalAdmissionError(
                "requested_mode must be an exact ExtensionTrustMode"
            )
        _require_digest(self.source_digest, "source_digest")
        if self.reviewed_manifest_revision is not None:
            _require_identifier(
                self.reviewed_manifest_revision, "reviewed_manifest_revision"
            )
        if self.reviewed_tcb_manifest_digest is not None:
            _require_digest(
                self.reviewed_tcb_manifest_digest, "reviewed_tcb_manifest_digest"
            )
        if type(self.argv_schema) is not tuple or not self.argv_schema:
            raise ExternalAdmissionError("argv_schema must be a non-empty immutable tuple")
        if len(self.argv_schema) > _MAX_ARGUMENTS:
            raise ExternalAdmissionError("argv_schema contains too many arguments")
        for argument in self.argv_schema:
            if (
                type(argument) is not str
                or not argument
                or len(argument) > _MAX_ARGUMENT_LENGTH
                or "\x00" in argument
            ):
                raise ExternalAdmissionError(
                    "argv_schema may contain only bounded non-empty strings"
                )
        if type(self.cwd_policy) is not WorkingDirectoryPolicy:
            raise ExternalAdmissionError(
                "cwd_policy must be an exact WorkingDirectoryPolicy"
            )
        if type(self.allowed_environment_names) is not tuple:
            raise ExternalAdmissionError(
                "allowed_environment_names must be an immutable tuple"
            )
        seen: set[str] = set()
        for name in self.allowed_environment_names:
            if type(name) is not str or _ENVIRONMENT_NAME.fullmatch(name) is None:
                raise ExternalAdmissionError("environment allowlist name is invalid")
            if name in seen:
                raise ExternalAdmissionError("environment allowlist names must be unique")
            seen.add(name)
        if (
            type(self.rpc_schema_version) is not int
            or self.rpc_schema_version != RPC_SCHEMA_VERSION
        ):
            raise ExternalAdmissionError("unsupported executable RPC schema")
        if type(self.cancellation_capability) is not CancellationCapability:
            raise ExternalAdmissionError(
                "cancellation_capability must be exact CancellationCapability"
            )
        if self.isolation_attestation is not None and type(
            self.isolation_attestation
        ) is not OSIsolationAttestation:
            raise ExternalAdmissionError(
                "isolation_attestation must be an exact OSIsolationAttestation"
            )
        if self.isolation_attestation_revision is not None:
            _require_identifier(
                self.isolation_attestation_revision,
                "isolation_attestation_revision",
            )

    def canonical_value(self) -> tuple[tuple[str, object], ...]:
        return (
            ("executable_id", self.executable_id),
            ("module_name", self.module_name),
            ("source_kind", self.source_kind.value),
            ("requested_mode", self.requested_mode.value),
            ("source_digest", self.source_digest),
            ("reviewed_manifest_revision", self.reviewed_manifest_revision),
            ("reviewed_tcb_manifest_digest", self.reviewed_tcb_manifest_digest),
            ("argv_schema", self.argv_schema),
            ("cwd_policy", self.cwd_policy.value),
            ("allowed_environment_names", self.allowed_environment_names),
            ("rpc_schema_version", self.rpc_schema_version),
            ("cancellation_capability", self.cancellation_capability.value),
            ("isolation_attestation", self.isolation_attestation),
            (
                "isolation_attestation_revision",
                self.isolation_attestation_revision,
            ),
        )

    def fingerprint(self) -> str:
        return sha256_bytes(canonical_json_bytes(self.canonical_value()))


def admit_registered_executable(
    descriptor: RegisteredExecutableDescriptor,
    tcb_manifest: TCBManifest,
    policy: ExecutableAdmissionPolicy,
) -> ExtensionAdmissionDecision:
    """Apply runtime freshness/review gates, then delegate trust to the C1 decision."""

    if type(descriptor) is not RegisteredExecutableDescriptor:
        return _deny("invalid registered executable descriptor")
    if type(tcb_manifest) is not TCBManifest:
        return _deny("invalid TCB manifest")
    if type(policy) is not ExecutableAdmissionPolicy:
        return _deny("invalid executable admission policy")

    if descriptor.requested_mode is ExtensionTrustMode.TRUSTED_FIRST_PARTY:
        if descriptor.reviewed_tcb_manifest_digest != tcb_manifest.manifest_digest:
            return _deny("descriptor is not bound to the reviewed TCB manifest")
        if descriptor.isolation_attestation is not None:
            return _deny("trusted first-party descriptor carries conflicting isolation")
    elif descriptor.requested_mode is ExtensionTrustMode.OS_ISOLATED_RPC:
        if descriptor.reviewed_tcb_manifest_digest is not None:
            return _deny("isolated descriptor cannot claim reviewed TCB membership")
        current_revision = policy.current_isolation_attestation_revision
        if (
            current_revision is None
            or descriptor.isolation_attestation_revision != current_revision
        ):
            return _deny("OS isolation attestation is absent or stale")
    else:
        return _deny("managed executable trust mode is disabled or unclassified")

    request = ExtensionAdmissionRequest(
        extension_id=descriptor.executable_id,
        module_name=descriptor.module_name,
        source_kind=descriptor.source_kind,
        requested_mode=descriptor.requested_mode,
        source_digest=descriptor.source_digest,
        reviewed_manifest_revision=descriptor.reviewed_manifest_revision,
        isolation_attestation=descriptor.isolation_attestation,
    )
    return decide_extension_admission(request, tcb_manifest)


@dataclass(frozen=True, slots=True)
class ExternalWorkerEnvelope:
    """Serialized RPC plus exact descriptor and attempt fences."""

    schema_version: int
    descriptor_fingerprint: str
    execution_id: ExecutionId
    fence: ExecutionFence
    rpc: SerializedRPCEnvelope

    def __post_init__(self) -> None:
        if (
            type(self.schema_version) is not int
            or self.schema_version != EXTERNAL_WORKER_SCHEMA_VERSION
        ):
            raise ExternalAdmissionError("unsupported external worker schema")
        _require_digest(self.descriptor_fingerprint, "descriptor fingerprint")
        if type(self.execution_id) is not ExecutionId:
            raise ExternalAdmissionError("execution_id must be an exact ExecutionId")
        if type(self.fence) is not ExecutionFence:
            raise ExternalAdmissionError("fence must be an exact ExecutionFence")
        if type(self.rpc) is not SerializedRPCEnvelope:
            raise ExternalAdmissionError("rpc must be an exact SerializedRPCEnvelope")

    def canonical_value(self) -> tuple[tuple[str, object], ...]:
        return (
            ("schema_version", self.schema_version),
            ("descriptor_fingerprint", self.descriptor_fingerprint),
            ("execution_id", self.execution_id),
            ("fence", self.fence),
            ("rpc", self.rpc),
        )

    def fingerprint(self) -> str:
        return sha256_bytes(canonical_json_bytes(self.canonical_value()))


def validate_external_worker_envelope(
    envelope: ExternalWorkerEnvelope,
    descriptor: RegisteredExecutableDescriptor,
    expected_fence: ExecutionFence,
) -> ExternalWorkerEnvelope:
    """Reject mismatched schema, registration, identity, or attempt observations."""

    if type(envelope) is not ExternalWorkerEnvelope:
        raise ExternalAdmissionError("worker envelope must be exact ExternalWorkerEnvelope")
    if type(descriptor) is not RegisteredExecutableDescriptor:
        raise ExternalAdmissionError("descriptor must be exact RegisteredExecutableDescriptor")
    if type(expected_fence) is not ExecutionFence:
        raise ExternalAdmissionError("expected fence must be exact ExecutionFence")
    if envelope.descriptor_fingerprint != descriptor.fingerprint():
        raise ExternalAdmissionError("descriptor fingerprint mismatch")
    if envelope.fence != expected_fence:
        raise ExternalAdmissionError("worker fence mismatch")
    if envelope.rpc.extension_id != descriptor.executable_id:
        raise ExternalAdmissionError("RPC extension identity mismatch")
    if envelope.rpc.schema_version != descriptor.rpc_schema_version:
        raise ExternalAdmissionError("RPC schema mismatch")
    return envelope
