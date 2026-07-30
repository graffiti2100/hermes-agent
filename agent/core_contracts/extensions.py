"""Fail-closed extension trust and serialized RPC contracts."""

from dataclasses import dataclass
from enum import Enum
import json
import re

from .errors import ContractError
from .identity import (
    CanonicalContract,
    ContractId,
    RequestId,
    canonical_json_bytes,
    sha256_bytes,
)


RPC_SCHEMA_VERSION = 1
_DIGEST = re.compile(r"[0-9a-f]{64}")
_MODULE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_.]{0,255}")
_METHOD_NAME = re.compile(r"[a-z][a-z0-9_.-]{0,127}")


@dataclass(frozen=True, slots=True)
class TCBModuleRecord(CanonicalContract):
    module_name: str
    source_digest: str
    reviewed_manifest_revision: str

    def __post_init__(self) -> None:
        if not isinstance(self.module_name, str) or _MODULE_NAME.fullmatch(
            self.module_name
        ) is None:
            raise ContractError("TCB module name is invalid")
        _require_digest(self.source_digest, "TCB source digest")
        ContractId(self.reviewed_manifest_revision)


def compute_tcb_manifest_digest(records: tuple[TCBModuleRecord, ...]) -> str:
    if not isinstance(records, tuple):
        raise ContractError("TCB records must be an immutable tuple")
    return sha256_bytes(canonical_json_bytes(records))


@dataclass(frozen=True, slots=True)
class TCBManifest(CanonicalContract):
    records: tuple[TCBModuleRecord, ...]
    manifest_digest: str

    def __post_init__(self) -> None:
        if not isinstance(self.records, tuple) or not self.records:
            raise ContractError("TCB manifest requires an immutable non-empty tuple")
        modules: set[str] = set()
        for record in self.records:
            if not isinstance(record, TCBModuleRecord):
                raise ContractError("TCB manifest contains an invalid record")
            if record.module_name in modules:
                raise ContractError(f"duplicate TCB module: {record.module_name}")
            modules.add(record.module_name)
        _require_digest(self.manifest_digest, "TCB manifest digest")
        if self.manifest_digest != compute_tcb_manifest_digest(self.records):
            raise ContractError("TCB manifest digest mismatch")


class ExtensionTrustMode(str, Enum):
    TRUSTED_FIRST_PARTY = "trusted_first_party"
    OS_ISOLATED_RPC = "os_isolated_rpc"
    DISABLED = "disabled"


class ExtensionSourceKind(str, Enum):
    FIRST_PARTY_TCB = "first_party_tcb"
    USER = "user"
    PROJECT = "project"
    PIP = "pip"
    DYNAMIC_PROVIDER = "dynamic_provider"
    PLATFORM_ADAPTER = "platform_adapter"
    ARBITRARY_TOOL = "arbitrary_tool"


@dataclass(frozen=True, slots=True)
class OSIsolationAttestation(CanonicalContract):
    os_identity: str
    canonical_db_access: bool
    vault_acl_access: bool
    authenticated_rpc: bool
    serialized_only: bool
    same_user_only: bool

    def __post_init__(self) -> None:
        ContractId(self.os_identity)
        for field_name in (
            "canonical_db_access",
            "vault_acl_access",
            "authenticated_rpc",
            "serialized_only",
            "same_user_only",
        ):
            if not isinstance(getattr(self, field_name), bool):
                raise ContractError(f"{field_name} must be boolean")

    def proves_required_isolation(self) -> bool:
        return (
            not self.canonical_db_access
            and not self.vault_acl_access
            and self.authenticated_rpc
            and self.serialized_only
            and not self.same_user_only
        )


@dataclass(frozen=True, slots=True)
class ExtensionAdmissionRequest(CanonicalContract):
    extension_id: str
    module_name: str
    source_kind: ExtensionSourceKind | str | None
    requested_mode: ExtensionTrustMode | str | None
    source_digest: str | None
    reviewed_manifest_revision: str | None
    isolation_attestation: OSIsolationAttestation | None = None

    def __post_init__(self) -> None:
        ContractId(self.extension_id)
        if not isinstance(self.module_name, str) or _MODULE_NAME.fullmatch(
            self.module_name
        ) is None:
            raise ContractError("extension module name is invalid")


@dataclass(frozen=True, slots=True)
class ExtensionAdmissionDecision(CanonicalContract):
    allowed: bool
    mode: ExtensionTrustMode
    reason: str


def decide_extension_admission(
    request: ExtensionAdmissionRequest, tcb_manifest: TCBManifest
) -> ExtensionAdmissionDecision:
    """Admit only exact pinned TCB or explicitly attested OS-isolated RPC."""

    deny = lambda reason: ExtensionAdmissionDecision(
        allowed=False, mode=ExtensionTrustMode.DISABLED, reason=reason
    )
    if not isinstance(request, ExtensionAdmissionRequest):
        return deny("invalid admission request")
    if not isinstance(tcb_manifest, TCBManifest):
        return deny("invalid TCB manifest")
    if not isinstance(request.source_kind, ExtensionSourceKind):
        return deny("unknown or missing extension source")
    if not isinstance(request.requested_mode, ExtensionTrustMode):
        return deny("unknown or missing extension trust mode")
    if request.requested_mode is ExtensionTrustMode.DISABLED:
        return deny("extension is disabled")

    if request.requested_mode is ExtensionTrustMode.TRUSTED_FIRST_PARTY:
        if request.source_kind is not ExtensionSourceKind.FIRST_PARTY_TCB:
            return deny("only first-party TCB source may run in-process")
        if request.source_digest is None or request.reviewed_manifest_revision is None:
            return deny("trusted source digest/review revision is missing")
        for record in tcb_manifest.records:
            if (
                record.module_name == request.module_name
                and record.source_digest == request.source_digest
                and record.reviewed_manifest_revision
                == request.reviewed_manifest_revision
            ):
                return ExtensionAdmissionDecision(
                    allowed=True,
                    mode=ExtensionTrustMode.TRUSTED_FIRST_PARTY,
                    reason="exact digest-pinned first-party TCB record",
                )
        return deny("module is not an exact digest-pinned TCB record")

    if request.requested_mode is ExtensionTrustMode.OS_ISOLATED_RPC:
        if request.source_kind is ExtensionSourceKind.FIRST_PARTY_TCB:
            return deny("first-party TCB source requested the wrong trust mode")
        if request.source_digest is None:
            return deny("extension source digest is missing")
        try:
            _require_digest(request.source_digest, "extension source digest")
        except ContractError:
            return deny("extension source digest is malformed")
        attestation = request.isolation_attestation
        if attestation is None or not isinstance(attestation, OSIsolationAttestation):
            return deny("OS isolation attestation is missing")
        if not attestation.proves_required_isolation():
            return deny("attestation does not prove required OS isolation")
        return ExtensionAdmissionDecision(
            allowed=True,
            mode=ExtensionTrustMode.OS_ISOLATED_RPC,
            reason="authenticated serialized RPC with no canonical DB/vault ACL",
        )

    return deny("unclassified trust mode")


def _reject_duplicate_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ContractError(f"duplicate RPC JSON key: {key}")
        result[key] = value
    return result


def _reject_non_finite_constant(value: str) -> None:
    raise ContractError(f"non-finite JSON constant is forbidden: {value}")


@dataclass(frozen=True, slots=True)
class SerializedRPCEnvelope(CanonicalContract):
    schema_version: int
    extension_id: str
    request_id: RequestId
    method: str
    payload_json: str
    payload_fingerprint: str

    def __post_init__(self) -> None:
        if self.schema_version != RPC_SCHEMA_VERSION:
            raise ContractError(f"unsupported RPC schema: {self.schema_version!r}")
        ContractId(self.extension_id)
        if not isinstance(self.request_id, RequestId):
            raise ContractError("RPC request ID must be typed")
        if not isinstance(self.method, str) or _METHOD_NAME.fullmatch(self.method) is None:
            raise ContractError("RPC method is invalid")
        if not isinstance(self.payload_json, str):
            raise ContractError("RPC payload must already be serialized JSON text")
        try:
            self.payload_json.encode("utf-8")
            json.loads(
                self.payload_json,
                object_pairs_hook=_reject_duplicate_object,
                parse_constant=_reject_non_finite_constant,
            )
        except ContractError:
            raise
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise ContractError("RPC payload is not valid UTF-8 JSON") from exc
        _require_digest(self.payload_fingerprint, "RPC payload fingerprint")
        if sha256_bytes(self.payload_json.encode("utf-8")) != self.payload_fingerprint:
            raise ContractError("RPC payload fingerprint mismatch")


def _require_digest(value: str, label: str) -> None:
    if not isinstance(value, str) or _DIGEST.fullmatch(value) is None:
        raise ContractError(f"{label} must be lowercase SHA-256 hex")
