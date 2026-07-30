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
_MAX_RPC_JSON_BYTES = 1_048_576
_MAX_RPC_JSON_DEPTH = 64
_MAX_SAFE_JSON_INTEGER = 9_007_199_254_740_991


@dataclass(frozen=True, slots=True)
class TCBModuleRecord(CanonicalContract):
    module_name: str
    source_digest: str
    reviewed_manifest_revision: str

    def __post_init__(self) -> None:
        if type(self.module_name) is not str or _MODULE_NAME.fullmatch(
            self.module_name
        ) is None:
            raise ContractError("TCB module name is invalid")
        _require_digest(self.source_digest, "TCB source digest")
        if type(self.reviewed_manifest_revision) is not str:
            raise ContractError("reviewed manifest revision must be exactly str")
        ContractId(self.reviewed_manifest_revision)


def compute_tcb_manifest_digest(records: tuple[TCBModuleRecord, ...]) -> str:
    if type(records) is not tuple:
        raise ContractError("TCB records must be an immutable tuple")
    if any(type(record) is not TCBModuleRecord for record in records):
        raise ContractError("TCB records must contain exact TCBModuleRecord values")
    return sha256_bytes(canonical_json_bytes(records))


@dataclass(frozen=True, slots=True)
class TCBManifest(CanonicalContract):
    records: tuple[TCBModuleRecord, ...]
    manifest_digest: str

    def __post_init__(self) -> None:
        if type(self.records) is not tuple or not self.records:
            raise ContractError("TCB manifest requires an immutable non-empty tuple")
        modules: set[str] = set()
        for record in self.records:
            if type(record) is not TCBModuleRecord:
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
        if type(self.os_identity) is not str:
            raise ContractError("OS identity must be exactly str")
        ContractId(self.os_identity)
        for field_name in (
            "canonical_db_access",
            "vault_acl_access",
            "authenticated_rpc",
            "serialized_only",
            "same_user_only",
        ):
            if type(object.__getattribute__(self, field_name)) is not bool:
                raise ContractError(f"{field_name} must be boolean")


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
        if type(self.extension_id) is not str:
            raise ContractError("extension ID must be exactly str")
        ContractId(self.extension_id)
        if type(self.module_name) is not str or _MODULE_NAME.fullmatch(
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
    if type(request) is not ExtensionAdmissionRequest:
        return deny("invalid admission request")
    if type(tcb_manifest) is not TCBManifest:
        return deny("invalid TCB manifest")
    if type(request.source_kind) is not ExtensionSourceKind:
        return deny("unknown or missing extension source")
    if type(request.requested_mode) is not ExtensionTrustMode:
        return deny("unknown or missing extension trust mode")
    if request.requested_mode is ExtensionTrustMode.DISABLED:
        return deny("extension is disabled")

    if request.requested_mode is ExtensionTrustMode.TRUSTED_FIRST_PARTY:
        if request.source_kind is not ExtensionSourceKind.FIRST_PARTY_TCB:
            return deny("only first-party TCB source may run in-process")
        if (
            type(request.source_digest) is not str
            or type(request.reviewed_manifest_revision) is not str
        ):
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
        if type(request.source_digest) is not str:
            return deny("extension source digest is missing")
        try:
            _require_digest(request.source_digest, "extension source digest")
        except ContractError:
            return deny("extension source digest is malformed")
        attestation = request.isolation_attestation
        if type(attestation) is not OSIsolationAttestation:
            return deny("OS isolation attestation is missing")
        if (
            attestation.canonical_db_access
            or attestation.vault_acl_access
            or not attestation.authenticated_rpc
            or not attestation.serialized_only
            or attestation.same_user_only
        ):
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


def _parse_bounded_json_integer(value: str) -> int:
    digits = value[1:] if value.startswith("-") else value
    if len(digits) > 16:
        raise ContractError("RPC JSON integer exceeds the safe numeric profile")
    try:
        parsed = int(value)
    except (ValueError, OverflowError) as exc:
        raise ContractError("RPC JSON integer is malformed") from exc
    if abs(parsed) > _MAX_SAFE_JSON_INTEGER:
        raise ContractError("RPC JSON integer exceeds the safe numeric profile")
    return parsed


def _reject_json_float(value: str) -> None:
    raise ContractError(f"floating-point RPC JSON numbers are forbidden: {value}")


def _validate_rpc_json_value(value: object, depth: int = 0) -> None:
    if depth > _MAX_RPC_JSON_DEPTH:
        raise ContractError("RPC JSON exceeds the maximum nesting depth")
    if value is None or type(value) in (bool, int):
        return
    if type(value) is str:
        try:
            value.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise ContractError("RPC JSON contains an invalid Unicode scalar") from exc
        return
    if type(value) is list:
        for item in value:
            _validate_rpc_json_value(item, depth + 1)
        return
    if type(value) is dict:
        for key, item in value.items():
            _validate_rpc_json_value(key, depth + 1)
            _validate_rpc_json_value(item, depth + 1)
        return
    raise ContractError("RPC JSON contains an unsupported value")


@dataclass(frozen=True, slots=True)
class SerializedRPCEnvelope(CanonicalContract):
    schema_version: int
    extension_id: str
    request_id: RequestId
    method: str
    payload_json: str
    payload_fingerprint: str

    def __post_init__(self) -> None:
        if type(self.schema_version) is not int or self.schema_version != RPC_SCHEMA_VERSION:
            raise ContractError(f"unsupported RPC schema: {self.schema_version!r}")
        if type(self.extension_id) is not str:
            raise ContractError("RPC extension ID must be exactly str")
        ContractId(self.extension_id)
        if type(self.request_id) is not RequestId:
            raise ContractError("RPC request ID must be exactly RequestId")
        if type(self.method) is not str or _METHOD_NAME.fullmatch(self.method) is None:
            raise ContractError("RPC method is invalid")
        if type(self.payload_json) is not str:
            raise ContractError("RPC payload must already be serialized JSON text")
        try:
            payload_bytes = self.payload_json.encode("utf-8")
            if len(payload_bytes) > _MAX_RPC_JSON_BYTES:
                raise ContractError("RPC JSON exceeds the maximum byte size")
            parsed = json.loads(
                self.payload_json,
                object_pairs_hook=_reject_duplicate_object,
                parse_constant=_reject_non_finite_constant,
                parse_int=_parse_bounded_json_integer,
                parse_float=_reject_json_float,
            )
            _validate_rpc_json_value(parsed)
        except ContractError:
            raise
        except (
            UnicodeError,
            json.JSONDecodeError,
            ValueError,
            OverflowError,
            RecursionError,
        ) as exc:
            raise ContractError("RPC payload is not valid UTF-8 JSON") from exc
        _require_digest(self.payload_fingerprint, "RPC payload fingerprint")
        if sha256_bytes(payload_bytes) != self.payload_fingerprint:
            raise ContractError("RPC payload fingerprint mismatch")


def _require_digest(value: str, label: str) -> None:
    if type(value) is not str or _DIGEST.fullmatch(value) is None:
        raise ContractError(f"{label} must be lowercase SHA-256 hex")
