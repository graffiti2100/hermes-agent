"""Strict loading and fail-closed admission for the reviewed Phase 4 manifest."""

from dataclasses import dataclass
from enum import Enum
import hashlib
import json
import re
from typing import Any

from .capability import CapabilityManifestSnapshot, CapabilityName, CapabilityScope
from .errors import ContractError, UnknownContractValue
from .identity import (
    CanonicalContract,
    ContractId,
    canonical_json_bytes,
    sha256_bytes,
)


REVIEWED_MANIFEST_SCHEMA_VERSION = 6
REVIEWED_MANIFEST_SHA256 = (
    "5aad6e830c26054031436e575959b1b69da63898ab2f964915ea4cc42021c84a"
)
_DIGEST = re.compile(r"[0-9a-f]{64}")
_ROW_COUNTS = (("execution", 22), ("extension", 6), ("read", 3))
_REQUIRED_STAGES = frozenset(f"C{number}" for number in range(1, 10))
_REQUIRED_CLASSES = frozenset(
    {
        "managed_root",
        "managed_child",
        "detached_job",
        "maintenance_job",
        "ephemeral_read_only_proposer",
        "preview_sandbox",
        "diagnostic",
        "standalone_isolated",
    }
)
_REQUIRED_ABSENCE = frozenset({"constructor", "import", "trigger", "product_path"})
_GRANT_TEST_IDS = frozenset(
    {
        "GRANT_REVOKE_BEFORE_DISPATCH_DENIES_CLAIM",
        "GRANT_DISPATCH_CLAIM_BEFORE_REVOKE_FENCES_LATE_AUTHORITY",
        "GRANT_RESULT_BEFORE_REVOKE_ACCEPTED_UNDER_ORIGINAL_SNAPSHOT",
        "GRANT_RESULT_AFTER_REVOKE_RECONCILED_OR_QUARANTINED",
        "GRANT_REVOCATION_CANCEL_ACK_LOSS_REMAINS_FENCED",
        "GRANT_REVOCATION_POSSIBLE_EXTERNAL_EFFECT_OUTCOME_UNKNOWN",
        "GRANT_REVOCATION_NEVER_SILENTLY_REBINDS_REVISION",
    }
)


class ManifestRowKind(str, Enum):
    EXECUTION = "execution"
    EXTENSION = "extension"
    READ = "read"


@dataclass(frozen=True, slots=True)
class _Policy(CanonicalContract):
    kind: ManifestRowKind
    classification: str
    stage: str
    test_kinds: tuple[str, str]
    target_disposition: str | None = None


_EXECUTION_POLICY_BUILD: dict[str, _Policy] = {
    "creator.acp.session": _Policy(ManifestRowKind.EXECUTION, "managed_root", "C7", ("target_behavior", "policy_rejection"), "runtime_client_or_reject_adopted_managed_keys"),
    "creator.background_review": _Policy(ManifestRowKind.EXECUTION, "removed", "C8", ("structural_absence", "reintroduction_rejected"), "remove_not_migrate"),
    "creator.batch": _Policy(ManifestRowKind.EXECUTION, "standalone_isolated", "C7", ("target_behavior", "policy_rejection"), "deny_adopted_managed_keys"),
    "creator.cli_alias": _Policy(ManifestRowKind.EXECUTION, "registered_factory_alias_only", "C7", ("factory_alias_resolution", "direct_construction_rejected"), "registered_factory_only"),
    "creator.cli_background": _Policy(ManifestRowKind.EXECUTION, "detached_job", "C7", ("target_behavior", "policy_rejection"), "job_manager_or_agent_control"),
    "creator.cli_interactive": _Policy(ManifestRowKind.EXECUTION, "managed_root", "C7", ("target_behavior", "policy_rejection"), "runtime_client_or_namespace_isolation"),
    "creator.cron": _Policy(ManifestRowKind.EXECUTION, "detached_job", "C7", ("target_behavior", "policy_rejection"), "job_manager_no_parent_continuation"),
    "creator.curator": _Policy(ManifestRowKind.EXECUTION, "removed", "C8", ("structural_absence", "reintroduction_rejected"), "retire_autonomous_path_and_obsolete_archive_contract"),
    "creator.delegate_child": _Policy(ManifestRowKind.EXECUTION, "managed_child", "C4", ("target_behavior", "policy_rejection"), "root_agent_control+fenced_result"),
    "creator.feishu_comment": _Policy(ManifestRowKind.EXECUTION, "detached_job", "C7", ("target_behavior", "policy_rejection"), "typed_host_api_no_raw_store"),
    "creator.gateway_background": _Policy(ManifestRowKind.EXECUTION, "detached_job", "C7", ("target_behavior", "policy_rejection"), "job_manager_or_agent_control"),
    "creator.gateway_hygiene": _Policy(ManifestRowKind.EXECUTION, "maintenance_job", "C7", ("target_behavior", "policy_rejection"), "explicit_core_command"),
    "creator.gateway_messaging": _Policy(ManifestRowKind.EXECUTION, "managed_root", "C7", ("target_behavior", "policy_rejection"), "runtime_client_to_core"),
    "creator.oneshot": _Policy(ManifestRowKind.EXECUTION, "standalone_isolated", "C7", ("target_behavior", "policy_rejection"), "explicit_mode_and_managed_key_denial"),
    "creator.preview_restart": _Policy(ManifestRowKind.EXECUTION, "preview_sandbox", "C7", ("target_behavior", "policy_rejection"), "typed_preview_factory"),
    "creator.prompt_size": _Policy(ManifestRowKind.EXECUTION, "diagnostic", "C7", ("target_behavior", "policy_rejection"), "diagnostic_factory_no_production_store"),
    "creator.pwa_api": _Policy(ManifestRowKind.EXECUTION, "managed_root", "C7", ("target_behavior", "policy_rejection"), "runtime_client_to_core"),
    "creator.run_agent": _Policy(ManifestRowKind.EXECUTION, "standalone_isolated", "C7", ("target_behavior", "policy_rejection"), "deny_managed_production_ids"),
    "creator.slash_compress": _Policy(ManifestRowKind.EXECUTION, "maintenance_job", "C7", ("target_behavior", "policy_rejection"), "explicit_core_command"),
    "creator.tool_search_livetest": _Policy(ManifestRowKind.EXECUTION, "diagnostic", "C7", ("target_behavior", "policy_rejection"), "isolated_temp_home"),
    "creator.tui_background": _Policy(ManifestRowKind.EXECUTION, "detached_job", "C7", ("target_behavior", "policy_rejection"), "job_manager_or_agent_control_single_terminal_rail"),
    "creator.tui_foreground": _Policy(ManifestRowKind.EXECUTION, "managed_root", "C7", ("target_behavior", "policy_rejection"), "runtime_client_to_core"),
}
_EXTENSION_POLICY_BUILD: dict[str, _Policy] = {
    "seam.acp_factory_restore": _Policy(ManifestRowKind.EXTENSION, "factory+restore", "C7", ("extension_contract_behavior", "extension_policy_rejection")),
    "seam.cached_agents": _Policy(ManifestRowKind.EXTENSION, "cache/reuse", "C7", ("extension_contract_behavior", "extension_policy_rejection")),
    "seam.completion_rails": _Policy(ManifestRowKind.EXTENSION, "completion/deserialization", "C4", ("completion_acceptance", "conflicting_completion_rejected")),
    "seam.dynamic_plugins": _Policy(ManifestRowKind.EXTENSION, "plugin/provider dynamic import", "C3", ("isolated_extension_admission", "unisolated_extension_rejected")),
    "seam.resume_self_heal": _Policy(ManifestRowKind.EXTENSION, "resume/import/self-heal", "C7", ("extension_contract_behavior", "extension_policy_rejection")),
    "seam.subprocess": _Policy(ManifestRowKind.EXTENSION, "registered/unregistered subprocess", "C3", ("isolated_extension_admission", "unisolated_extension_rejected")),
}
_READ_POLICY_BUILD: dict[str, _Policy] = {
    "read.legacy_session_api": _Policy(ManifestRowKind.READ, "query_projection", "C6", ("query_projection", "write_side_effect_rejected")),
    "read.pwa_threads": _Policy(ManifestRowKind.READ, "query_projection", "C6", ("query_projection", "write_side_effect_rejected")),
    "startup.pwa": _Policy(ManifestRowKind.READ, "query_projection", "C6", ("query_projection", "write_side_effect_rejected")),
}
_EXECUTION_POLICIES = tuple(_EXECUTION_POLICY_BUILD.items())
_EXTENSION_POLICIES = tuple(_EXTENSION_POLICY_BUILD.items())
_READ_POLICIES = tuple(_READ_POLICY_BUILD.items())
_ALL_POLICIES = _EXECUTION_POLICIES + _EXTENSION_POLICIES + _READ_POLICIES
_EXPECTED_ROWS = tuple(sorted(row_id for row_id, _ in _ALL_POLICIES))
del _EXECUTION_POLICY_BUILD
del _EXTENSION_POLICY_BUILD
del _READ_POLICY_BUILD


def _policy_lookup(
    policies: tuple[tuple[str, _Policy], ...], row_id: str
) -> _Policy | None:
    for candidate_id, policy in policies:
        if candidate_id == row_id:
            return policy
    return None


def _policy_ids(policies: tuple[tuple[str, _Policy], ...]) -> set[str]:
    return {row_id for row_id, _ in policies}


def _row_count(kind: ManifestRowKind) -> int:
    for name, count in _ROW_COUNTS:
        if name == kind.value:
            return count
    raise ContractError(f"unclassified manifest row kind: {kind.value}")


@dataclass(frozen=True, slots=True)
class ReviewedManifest(CanonicalContract):
    """Validated manifest report; never bearer evidence for admission."""

    schema_version: int
    digest: str
    rows: tuple[str, ...]

    def __post_init__(self) -> None:
        if (
            type(self.schema_version) is not int
            or self.schema_version != REVIEWED_MANIFEST_SCHEMA_VERSION
        ):
            raise ContractError(
                "reviewed manifest loader requires schema exactly 6"
            )
        if (
            type(self.digest) is not str
            or self.digest != REVIEWED_MANIFEST_SHA256
        ):
            raise ContractError("reviewed manifest loader requires exact digest")
        if type(self.rows) is not tuple or self.rows != _EXPECTED_ROWS:
            raise ContractError(
                "reviewed manifest loader requires the exact row registry"
            )


@dataclass(frozen=True, slots=True)
class RequestedCapability(CanonicalContract):
    name: CapabilityName
    scope: CapabilityScope

    def __post_init__(self) -> None:
        if type(self.name) is not CapabilityName:
            raise UnknownContractValue(f"unknown capability name: {self.name!r}")
        if type(self.scope) is not CapabilityScope:
            raise UnknownContractValue(f"unknown capability scope: {self.scope!r}")


@dataclass(frozen=True, slots=True)
class ManifestAdmissionRequest(CanonicalContract):
    row_id: str
    row_kind: ManifestRowKind
    classification: str
    implementation_stage: str
    requested_capabilities: tuple[RequestedCapability, ...] = ()

    def __post_init__(self) -> None:
        ContractId(self.row_id)
        if type(self.row_kind) is not ManifestRowKind:
            raise UnknownContractValue(f"unknown manifest row kind: {self.row_kind!r}")
        ContractId(self.classification)
        if (
            type(self.implementation_stage) is not str
            or self.implementation_stage not in _REQUIRED_STAGES
        ):
            raise UnknownContractValue(
                f"unknown implementation stage: {self.implementation_stage!r}"
            )
        if type(self.requested_capabilities) is not tuple:
            raise ContractError("requested capabilities must be an immutable tuple")
        if any(
            type(capability) is not RequestedCapability
            for capability in self.requested_capabilities
        ):
            raise ContractError("requested capability is malformed")
        keys = tuple(
            (
                capability.name.value,
                capability.scope.kind.value,
                capability.scope.scope_id,
            )
            for capability in self.requested_capabilities
        )
        if len(keys) != len(set(keys)):
            raise ContractError("duplicate requested capability")


@dataclass(frozen=True, slots=True)
class ManifestAdmissionDecision(CanonicalContract):
    allowed: bool
    reason: str
    reviewed_manifest_digest: str
    row_id: str
    requested_capabilities_fingerprint: str


def load_reviewed_manifest_bytes(
    raw_bytes: bytes, expected_digest: str
) -> ReviewedManifest:
    """Load only explicit bytes bound to the one independently reviewed digest."""

    if type(raw_bytes) is not bytes:
        raise ContractError("manifest input must be bytes")
    _require_reviewed_digest(expected_digest)
    actual_digest = hashlib.sha256(raw_bytes).hexdigest()
    if actual_digest != expected_digest:
        raise ContractError(
            f"reviewed manifest digest mismatch: expected={expected_digest} actual={actual_digest}"
        )
    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ContractError("manifest must be UTF-8") from exc
    try:
        data = json.loads(text, object_pairs_hook=_reject_duplicate_object)
    except ContractError:
        raise
    except (
        json.JSONDecodeError,
        ValueError,
        OverflowError,
        RecursionError,
    ) as exc:
        raise ContractError("manifest is malformed JSON") from exc
    if not isinstance(data, dict):
        raise ContractError("manifest root must be an object")
    try:
        errors = _validate_manifest_data(data)
    except (AttributeError, KeyError, TypeError) as exc:
        raise ContractError("manifest contains malformed nested data") from exc
    if errors:
        raise ContractError("reviewed manifest validation failed: " + "; ".join(errors))
    return ReviewedManifest(
        schema_version=REVIEWED_MANIFEST_SCHEMA_VERSION,
        digest=actual_digest,
        rows=_EXPECTED_ROWS,
    )


def load_reviewed_manifest_path(
    path: str, expected_digest: str
) -> ReviewedManifest:
    """Load one caller-selected path; there is no default or environment lookup."""

    if type(path) is not str:
        raise ContractError("manifest path must be an explicit string")
    ContractId(path)
    try:
        with open(path, "rb") as manifest_file:
            raw_bytes = manifest_file.read()
    except OSError as exc:
        raise ContractError(f"cannot read explicit manifest path: {path}") from exc
    return load_reviewed_manifest_bytes(raw_bytes, expected_digest)


def decide_manifest_admission(
    reviewed_manifest_bytes: bytes,
    request: ManifestAdmissionRequest,
    capability_manifest: CapabilityManifestSnapshot,
) -> ManifestAdmissionDecision:
    """Derive admission from exact reviewed bytes, never a bearer DTO."""

    empty_fingerprint = sha256_bytes(canonical_json_bytes(()))

    def deny(
        reason: str,
        reviewed_manifest_digest: str = "",
        row_id: str = "",
    ) -> ManifestAdmissionDecision:
        return ManifestAdmissionDecision(
            False,
            reason,
            reviewed_manifest_digest,
            row_id,
            empty_fingerprint,
        )

    if type(request) is not ManifestAdmissionRequest:
        return deny("invalid admission request")
    if type(capability_manifest) is not CapabilityManifestSnapshot:
        return deny("invalid capability manifest", row_id=request.row_id)
    if type(reviewed_manifest_bytes) is not bytes:
        return deny("invalid reviewed manifest", row_id=request.row_id)
    try:
        manifest = load_reviewed_manifest_bytes(
            reviewed_manifest_bytes,
            REVIEWED_MANIFEST_SHA256,
        )
    except ContractError:
        return deny("invalid reviewed manifest", row_id=request.row_id)
    policy = _policy_lookup(_ALL_POLICIES, request.row_id)
    if policy is None or request.row_id not in manifest.rows:
        return deny("unknown row", manifest.digest, request.row_id)
    if request.row_kind is not policy.kind:
        return deny("row kind mismatch", manifest.digest, request.row_id)
    if request.classification != policy.classification:
        return deny(
            "row classification mismatch",
            manifest.digest,
            request.row_id,
        )
    if request.implementation_stage != policy.stage:
        return deny("row stage mismatch", manifest.digest, request.row_id)
    for requested in request.requested_capabilities:
        try:
            capability_manifest.require(requested.name, requested.scope)
        except UnknownContractValue:
            return deny(
                "requested capability is not granted for exact scope",
                manifest.digest,
                request.row_id,
            )
    fingerprint = sha256_bytes(canonical_json_bytes(request.requested_capabilities))
    return ManifestAdmissionDecision(
        True,
        "exact reviewed row and capability scope",
        manifest.digest,
        request.row_id,
        fingerprint,
    )


def _reject_duplicate_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ContractError(f"duplicate manifest JSON key: {key}")
        result[key] = value
    return result


def _require_reviewed_digest(expected_digest: str) -> None:
    if (
        type(expected_digest) is not str
        or _DIGEST.fullmatch(expected_digest) is None
    ):
        raise ContractError("expected digest must be lowercase SHA-256 hex")
    if expected_digest != REVIEWED_MANIFEST_SHA256:
        raise ContractError("expected digest is not the independently reviewed digest")


def _nonempty(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _safe_unique_strings(values: Any, label: str, errors: list[str]) -> set[str]:
    if not isinstance(values, list):
        errors.append(f"{label} must be a list")
        return set()
    strings: list[str] = []
    for value in values:
        if not isinstance(value, str):
            errors.append(f"{label} entries must be strings")
            continue
        strings.append(value)
    if len(strings) != len(set(strings)):
        errors.append(f"{label} contains duplicates")
    return set(strings)


def _validate_test_specs(
    row: dict[str, Any], policy: _Policy, row_id: str, errors: list[str]
) -> tuple[str, ...]:
    positive = row.get("planned_positive_test_id")
    negative = row.get("planned_negative_test_id")
    if not _nonempty(positive) or not _nonempty(negative):
        errors.append(f"{row_id}: planned test IDs must be non-empty strings")
        return ()
    specs = row.get("planned_test_specs")
    expected = (
        (positive, policy.test_kinds[0]),
        (negative, policy.test_kinds[1]),
    )
    if (
        not isinstance(specs, list)
        or len(specs) != 2
        or any(not isinstance(spec, dict) for spec in specs)
        or tuple((spec.get("id"), spec.get("kind")) for spec in specs) != expected
    ):
        errors.append(f"{row_id}: structured test kind/ID policy mismatch")
    return (positive, negative)


def _validate_manifest_data(data: dict[str, Any]) -> list[str]:
    """Translate the reviewed validator-owned schema-v6 admission rules."""

    errors: list[str] = []
    if data.get("schema_version") != REVIEWED_MANIFEST_SCHEMA_VERSION:
        errors.append("schema_version must be 6")
    if data.get("c1_authorized") is not False:
        errors.append("c1_authorized must remain false")
    semantics = data.get("manifest_semantics")
    declared = semantics.get("target_normative_classes") if isinstance(semantics, dict) else None
    if _safe_unique_strings(declared, "target_normative_classes", errors) != _REQUIRED_CLASSES:
        errors.append("target normative class registry mismatch")

    stages = data.get("stage_registry")
    if not isinstance(stages, list) or any(not isinstance(stage, dict) for stage in stages):
        errors.append("stage registry must contain objects")
        stage_objects: list[dict[str, Any]] = []
    else:
        stage_objects = stages
    stage_ids = _safe_unique_strings(
        [stage.get("id") for stage in stage_objects], "stage IDs", errors
    )
    if stage_ids != _REQUIRED_STAGES:
        errors.append("stage registry mismatch")
    dependencies: dict[str, tuple[str, ...]] = {}
    for stage in stage_objects:
        stage_id = stage.get("id")
        raw_dependencies = stage.get("depends_on")
        if not isinstance(stage_id, str) or not isinstance(raw_dependencies, list):
            errors.append("malformed stage dependency")
            continue
        dependency_set = _safe_unique_strings(
            raw_dependencies, f"{stage_id} dependencies", errors
        )
        if not dependency_set.issubset(_REQUIRED_STAGES):
            errors.append(f"{stage_id}: unknown dependency")
        dependencies[stage_id] = tuple(
            dependency
            for dependency in raw_dependencies
            if isinstance(dependency, str)
        )
    visiting: set[str] = set()
    visited: set[str] = set()

    def visit(stage_id: str) -> None:
        if stage_id in visiting:
            errors.append(f"stage dependency cycle at {stage_id}")
            return
        if stage_id in visited:
            return
        visiting.add(stage_id)
        for dependency in dependencies.get(stage_id, ()):
            if dependency in dependencies:
                visit(dependency)
        visiting.remove(stage_id)
        visited.add(stage_id)

    for stage_id in tuple(stage_ids):
        visit(stage_id)

    groups = (
        ("execution_paths", ManifestRowKind.EXECUTION, _EXECUTION_POLICIES),
        ("open_ended_extension_seams", ManifestRowKind.EXTENSION, _EXTENSION_POLICIES),
        ("read_and_startup_paths", ManifestRowKind.READ, _READ_POLICIES),
    )
    discovered_rows: set[str] = set()
    tests: dict[str, tuple[str, str]] = {}
    for group_name, kind, policies in groups:
        rows = data.get(group_name)
        if not isinstance(rows, list):
            errors.append(f"{group_name} must be a list")
            continue
        if len(rows) != _row_count(kind):
            errors.append(f"{group_name} cardinality mismatch")
        group_ids: list[str] = []
        for index, row in enumerate(rows):
            if not isinstance(row, dict):
                errors.append(f"{group_name}[{index}] must be an object")
                continue
            row_id = row.get("id")
            if not isinstance(row_id, str) or not row_id.strip():
                errors.append(f"{group_name}[{index}] has malformed row id")
                continue
            group_ids.append(row_id)
            if row_id in discovered_rows:
                errors.append(f"duplicate row id: {row_id}")
            discovered_rows.add(row_id)
            policy = _policy_lookup(policies, row_id)
            if policy is None:
                errors.append(f"unknown {kind.value} row: {row_id}")
                continue
            if row.get("implementation_owner") != policy.stage:
                errors.append(f"{row_id}: implementation stage drift")
            if row.get("acceptance_gate") != policy.stage:
                errors.append(f"{row_id}: acceptance gate drift")
            contract_owner = row.get("contract_owner")
            if (
                not isinstance(contract_owner, str)
                or contract_owner not in _REQUIRED_STAGES
            ):
                errors.append(f"{row_id}: unknown contract owner")
            if kind is ManifestRowKind.EXECUTION:
                target = row.get("target_normative_class")
                disposition = row.get("non_execution_disposition")
                classification = target if target is not None else disposition
                if classification != policy.classification:
                    errors.append(f"{row_id}: execution classification drift")
                if row.get("target_disposition") != policy.target_disposition:
                    errors.append(f"{row_id}: target disposition drift")
                if (target is None) == (disposition is None):
                    errors.append(f"{row_id}: execution target/disposition XOR violated")
                if disposition == "removed":
                    absence = _safe_unique_strings(
                        row.get("required_absence"),
                        f"{row_id} required absence",
                        errors,
                    )
                    if not _REQUIRED_ABSENCE.issubset(absence):
                        errors.append(f"{row_id}: removal absence incomplete")
                elif "required_absence" in row:
                    errors.append(f"{row_id}: non-removed row has removal semantics")
            elif kind is ManifestRowKind.EXTENSION:
                if row.get("class") != policy.classification:
                    errors.append(f"{row_id}: extension classification drift")
                if not _nonempty(row.get("target")):
                    errors.append(f"{row_id}: extension target missing")
            else:
                if not _nonempty(row.get("target")):
                    errors.append(f"{row_id}: read/startup target missing")
            for test_id in _validate_test_specs(row, policy, row_id, errors):
                if test_id in tests:
                    errors.append(f"duplicate test id: {test_id}")
                tests[test_id] = (row_id, policy.stage)
        if set(group_ids) != _policy_ids(policies):
            errors.append(f"{group_name} row registry mismatch")

    contracts = data.get("cross_cutting_contracts")
    if not isinstance(contracts, list) or len(contracts) != 1:
        errors.append("cross-cutting contract cardinality must be exactly one")
        contracts = []
    if contracts:
        contract = contracts[0]
        if not isinstance(contract, dict):
            errors.append("cross-cutting contract must be an object")
        else:
            contract_id = contract.get("id")
            if contract_id != "contract.credential_grant_revocation":
                errors.append("credential grant revocation contract is required")
            if (
                contract.get("contract_owner"),
                contract.get("implementation_owner"),
                contract.get("acceptance_gate"),
            ) != ("C1", "C4", "C4"):
                errors.append("credential grant ownership/stage mismatch")
            planned = _safe_unique_strings(
                contract.get("planned_test_ids"), "grant test IDs", errors
            )
            if planned != _GRANT_TEST_IDS:
                errors.append("credential grant race suite mismatch")
            specs = contract.get("planned_test_specs")
            actual_specs = (
                {
                    (spec.get("id"), spec.get("kind"))
                    for spec in specs
                    if isinstance(spec, dict)
                }
                if isinstance(specs, list)
                else set()
            )
            expected_specs = {
                (test_id, "credential_revocation_race")
                for test_id in _GRANT_TEST_IDS
            }
            if actual_specs != expected_specs or len(actual_specs) != 7:
                errors.append("credential grant structured test suite mismatch")
            for test_id in planned:
                if test_id in tests:
                    errors.append(f"duplicate test id: {test_id}")
                tests[test_id] = ("contract.credential_grant_revocation", "C4")

    ownership = data.get("test_ownership")
    if not isinstance(ownership, dict):
        errors.append("test ownership must be an object")
    else:
        if len(ownership) != 69 or set(ownership) != set(tests):
            errors.append("test ownership cardinality/key mismatch")
        for test_id, expected in tests.items():
            record = ownership.get(test_id)
            if not isinstance(record, dict):
                errors.append(f"{test_id}: ownership record missing")
                continue
            if (record.get("row_id"), record.get("acceptance_gate")) != expected:
                errors.append(f"{test_id}: ownership mismatch")

    identity = data.get("canonical_identity_contract")
    if not isinstance(identity, dict):
        errors.append("canonical identity contract missing")
    else:
        if identity.get("child_terminal_key_components") != [
            "ParentExecutionId",
            "ChildInvocationId",
        ]:
            errors.append("child terminal key components mismatch")
        if identity.get("child_terminal_key") != (
            "(ParentExecutionId, ChildInvocationId)"
        ):
            errors.append("child terminal key display mismatch")

    isolation = data.get("tcb_isolation_contract")
    if not isinstance(isolation, dict):
        errors.append("TCB isolation contract missing")
    else:
        for field in (
            "core_tcb",
            "untrusted_extension",
            "same_user_subprocess",
            "contract_shape",
        ):
            if not _nonempty(isolation.get(field)):
                errors.append(f"TCB isolation field missing: {field}")
        if "not structural isolation" not in str(
            isolation.get("same_user_subprocess", "")
        ):
            errors.append("same-user subprocess isolation claim is invalid")

    profile = data.get("profile_revision_contract")
    if not isinstance(profile, dict):
        errors.append("profile revision contract missing")
    else:
        for field in (
            "admission_snapshot",
            "grant_fence",
            "linearization_point",
            "revoke_before_dispatch",
            "claim_before_revoke",
            "result_after_revoke",
            "revocation",
        ):
            if not profile.get(field):
                errors.append(f"profile revision field missing: {field}")
    return errors
