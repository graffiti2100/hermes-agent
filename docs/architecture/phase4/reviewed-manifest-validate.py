#!/usr/bin/env python
"""Validate Phase 4 P0-E manifest schema and gate semantics.

This planning-only validator owns immutable registries. The manifest under test
cannot authorize a new class by editing its own allowlist.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

ROW_GROUPS = ("execution_paths", "open_ended_extension_seams", "read_and_startup_paths")
EXPECTED_COUNTS = {"execution_paths": 22, "open_ended_extension_seams": 6, "read_and_startup_paths": 3}
EXPECTED_CROSS_CUTTING_CONTRACTS = 1
EXPECTED_PLANNED_TESTS = 69
REQUIRED_STAGES = frozenset(f"C{i}" for i in range(1, 10))
REQUIRED_NORMATIVE_CLASSES = frozenset(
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
REQUIRED_NON_EXECUTION_DISPOSITIONS = frozenset({"removed", "registered_factory_alias_only"})
REQUIRED_EXTENSION_CLASSES = frozenset(
    {
        "factory+restore",
        "cache/reuse",
        "resume/import/self-heal",
        "plugin/provider dynamic import",
        "registered/unregistered subprocess",
        "completion/deserialization",
    }
)
REQUIRED_ABSENCE_DIMENSIONS = frozenset({"constructor", "import", "trigger", "product_path"})
REQUIRED_GRANT_RACE_TEST_IDS = frozenset(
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
EXECUTION_POLICY = {
    "creator.acp.session": ("managed_root", None, "runtime_client_or_reject_adopted_managed_keys", "C7", ("target_behavior", "policy_rejection")),
    "creator.background_review": (None, "removed", "remove_not_migrate", "C8", ("structural_absence", "reintroduction_rejected")),
    "creator.batch": ("standalone_isolated", None, "deny_adopted_managed_keys", "C7", ("target_behavior", "policy_rejection")),
    "creator.cli_alias": (None, "registered_factory_alias_only", "registered_factory_only", "C7", ("factory_alias_resolution", "direct_construction_rejected")),
    "creator.cli_background": ("detached_job", None, "job_manager_or_agent_control", "C7", ("target_behavior", "policy_rejection")),
    "creator.cli_interactive": ("managed_root", None, "runtime_client_or_namespace_isolation", "C7", ("target_behavior", "policy_rejection")),
    "creator.cron": ("detached_job", None, "job_manager_no_parent_continuation", "C7", ("target_behavior", "policy_rejection")),
    "creator.curator": (None, "removed", "retire_autonomous_path_and_obsolete_archive_contract", "C8", ("structural_absence", "reintroduction_rejected")),
    "creator.delegate_child": ("managed_child", None, "root_agent_control+fenced_result", "C4", ("target_behavior", "policy_rejection")),
    "creator.feishu_comment": ("detached_job", None, "typed_host_api_no_raw_store", "C7", ("target_behavior", "policy_rejection")),
    "creator.gateway_background": ("detached_job", None, "job_manager_or_agent_control", "C7", ("target_behavior", "policy_rejection")),
    "creator.gateway_hygiene": ("maintenance_job", None, "explicit_core_command", "C7", ("target_behavior", "policy_rejection")),
    "creator.gateway_messaging": ("managed_root", None, "runtime_client_to_core", "C7", ("target_behavior", "policy_rejection")),
    "creator.oneshot": ("standalone_isolated", None, "explicit_mode_and_managed_key_denial", "C7", ("target_behavior", "policy_rejection")),
    "creator.preview_restart": ("preview_sandbox", None, "typed_preview_factory", "C7", ("target_behavior", "policy_rejection")),
    "creator.prompt_size": ("diagnostic", None, "diagnostic_factory_no_production_store", "C7", ("target_behavior", "policy_rejection")),
    "creator.pwa_api": ("managed_root", None, "runtime_client_to_core", "C7", ("target_behavior", "policy_rejection")),
    "creator.run_agent": ("standalone_isolated", None, "deny_managed_production_ids", "C7", ("target_behavior", "policy_rejection")),
    "creator.slash_compress": ("maintenance_job", None, "explicit_core_command", "C7", ("target_behavior", "policy_rejection")),
    "creator.tool_search_livetest": ("diagnostic", None, "isolated_temp_home", "C7", ("target_behavior", "policy_rejection")),
    "creator.tui_background": ("detached_job", None, "job_manager_or_agent_control_single_terminal_rail", "C7", ("target_behavior", "policy_rejection")),
    "creator.tui_foreground": ("managed_root", None, "runtime_client_to_core", "C7", ("target_behavior", "policy_rejection")),
}
EXTENSION_POLICY = {
    "seam.acp_factory_restore": ("factory+restore", "C7", ("extension_contract_behavior", "extension_policy_rejection")),
    "seam.cached_agents": ("cache/reuse", "C7", ("extension_contract_behavior", "extension_policy_rejection")),
    "seam.completion_rails": ("completion/deserialization", "C4", ("completion_acceptance", "conflicting_completion_rejected")),
    "seam.dynamic_plugins": ("plugin/provider dynamic import", "C3", ("isolated_extension_admission", "unisolated_extension_rejected")),
    "seam.resume_self_heal": ("resume/import/self-heal", "C7", ("extension_contract_behavior", "extension_policy_rejection")),
    "seam.subprocess": ("registered/unregistered subprocess", "C3", ("isolated_extension_admission", "unisolated_extension_rejected")),
}
READ_POLICY = {
    "read.legacy_session_api": ("C6", ("query_projection", "write_side_effect_rejected")),
    "read.pwa_threads": ("C6", ("query_projection", "write_side_effect_rejected")),
    "startup.pwa": ("C6", ("query_projection", "write_side_effect_rejected")),
}
BASE_ROW_FIELDS = (
    "id",
    "contract_owner",
    "implementation_owner",
    "acceptance_gate",
    "planned_enforcement_point",
    "planned_positive_test_id",
    "planned_negative_test_id",
)
OWNER_FIELDS = ("contract_owner", "implementation_owner", "acceptance_gate")


def _nonempty_string(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _validate_test_specs(item: dict[str, Any], item_id: str, expected_kinds: tuple[str, str], errors: list[str]) -> None:
    specs = item.get("planned_test_specs")
    expected_ids = (item.get("planned_positive_test_id"), item.get("planned_negative_test_id"))
    if not isinstance(specs, list) or len(specs) != 2 or any(not isinstance(spec, dict) for spec in specs):
        errors.append(f"{item_id}: planned_test_specs must contain exactly two objects")
        return
    actual = tuple((spec.get("id"), spec.get("kind")) for spec in specs)
    expected = tuple(zip(expected_ids, expected_kinds))
    if actual != expected:
        errors.append(f"{item_id}: structured test specs must exactly match validator-owned IDs/order/kinds")


def _reachable(stage: str, dependency: str, deps: dict[str, list[str]]) -> bool:
    seen: set[str] = set()
    stack = list(deps.get(stage, []))
    while stack:
        current = stack.pop()
        if current == dependency:
            return True
        if current in seen:
            continue
        seen.add(current)
        stack.extend(deps.get(current, []))
    return False


def _validate_owners(
    item: dict[str, Any], item_id: str, stage_ids: set[str], deps: dict[str, list[str]], errors: list[str]
) -> None:
    if "stage_owner" in item:
        errors.append(f"{item_id}: obsolete stage_owner field is forbidden")
    for field in OWNER_FIELDS:
        value = item.get(field)
        if value not in stage_ids:
            errors.append(f"{item_id}: {field} references unknown stage {value!r}")
        if isinstance(value, str) and ("+" in value or " then " in value.lower()):
            errors.append(f"{item_id}: {field} must be one stage, not a composite")
    contract = item.get("contract_owner")
    impl = item.get("implementation_owner")
    gate = item.get("acceptance_gate")
    if isinstance(impl, str) and isinstance(contract, str) and impl != contract:
        if not _reachable(impl, contract, deps):
            errors.append(f"{item_id}: implementation_owner {impl} does not depend on contract_owner {contract}")
    if gate != impl:
        errors.append(f"{item_id}: acceptance_gate must uniquely equal implementation_owner")


def validate(data: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    if data.get("schema_version") != 6:
        errors.append("schema_version must be 6")
    if data.get("c1_authorized") is not False:
        errors.append("c1_authorized must remain false before independent PASS")

    declared_normative = data.get("manifest_semantics", {}).get("target_normative_classes")
    if not isinstance(declared_normative, list) or set(declared_normative) != REQUIRED_NORMATIVE_CLASSES:
        errors.append("manifest target_normative_classes must exactly match validator-owned registry")

    stages = data.get("stage_registry")
    if not isinstance(stages, list):
        return errors + ["stage_registry must be a list"]
    if any(not isinstance(stage, dict) for stage in stages):
        errors.append("every stage entry must be an object")
    stage_objects = [stage for stage in stages if isinstance(stage, dict)]
    stage_ids_list = [stage.get("id") for stage in stage_objects]
    if len(stage_ids_list) != len(set(stage_ids_list)):
        errors.append("duplicate stage id")
    stage_ids = {sid for sid in stage_ids_list if isinstance(sid, str)}
    if stage_ids != REQUIRED_STAGES:
        errors.append(f"stage registry must contain exactly {sorted(REQUIRED_STAGES)}")

    deps: dict[str, list[str]] = {}
    for stage in stage_objects:
        sid = stage.get("id")
        if not isinstance(sid, str):
            errors.append("stage id must be a string")
            continue
        raw_deps = stage.get("depends_on")
        if not isinstance(raw_deps, list) or not all(isinstance(x, str) for x in raw_deps):
            errors.append(f"{sid}: depends_on must be a string list")
            continue
        deps[sid] = raw_deps
        for dep in raw_deps:
            if dep not in stage_ids:
                errors.append(f"{sid}: unknown dependency {dep}")

    visiting: set[str] = set()
    visited: set[str] = set()

    def dfs(sid: str) -> None:
        if sid in visiting:
            errors.append(f"stage dependency cycle at {sid}")
            return
        if sid in visited:
            return
        visiting.add(sid)
        for dep in deps.get(sid, []):
            if dep in deps:
                dfs(dep)
        visiting.remove(sid)
        visited.add(sid)

    for sid in stage_ids:
        dfs(sid)

    grouped_rows: list[tuple[str, dict[str, Any]]] = []
    for group in ROW_GROUPS:
        group_rows = data.get(group)
        if not isinstance(group_rows, list):
            errors.append(f"{group} must be a list")
            continue
        if len(group_rows) != EXPECTED_COUNTS[group]:
            errors.append(f"{group}: expected {EXPECTED_COUNTS[group]} rows, got {len(group_rows)}")
        for index, row in enumerate(group_rows):
            if not isinstance(row, dict):
                errors.append(f"{group}[{index}]: row must be an object")
                continue
            grouped_rows.append((group, row))

    row_ids = [row.get("id") for _, row in grouped_rows]
    if len(row_ids) != len(set(row_ids)):
        errors.append("duplicate row id")

    tests: dict[str, tuple[str, str]] = {}
    for group, row in grouped_rows:
        rid = str(row.get("id", "<missing>"))
        for field in BASE_ROW_FIELDS:
            if not _nonempty_string(row.get(field)):
                errors.append(f"{rid}: missing/non-string {field}")
        _validate_owners(row, rid, stage_ids, deps, errors)

        if group == "execution_paths":
            for field in ("target_disposition", "target_normative_class", "non_execution_disposition"):
                if field not in row:
                    errors.append(f"{rid}: execution row missing key {field}")
            if not _nonempty_string(row.get("target_disposition")):
                errors.append(f"{rid}: execution row requires target_disposition")
            target = row.get("target_normative_class")
            disposition = row.get("non_execution_disposition")
            if (target is None) == (disposition is None):
                errors.append(f"{rid}: exactly one target_normative_class or non_execution_disposition is required")
            if target is not None and target not in REQUIRED_NORMATIVE_CLASSES:
                errors.append(f"{rid}: unknown target normative class {target!r}")
            if disposition is not None and disposition not in REQUIRED_NON_EXECUTION_DISPOSITIONS:
                errors.append(f"{rid}: unknown non-execution disposition {disposition!r}")
            policy = EXECUTION_POLICY.get(rid)
            if policy is None:
                errors.append(f"{rid}: execution row is not in validator-owned policy")
            else:
                expected_target, expected_disposition, expected_target_disposition, expected_stage, expected_kinds = policy
                actual_policy = (target, disposition, row.get("target_disposition"), row.get("implementation_owner"))
                if actual_policy != (expected_target, expected_disposition, expected_target_disposition, expected_stage):
                    errors.append(f"{rid}: execution target/disposition/stage drifted from validator-owned policy")
                _validate_test_specs(row, rid, expected_kinds, errors)
            if disposition == "removed":
                absence = row.get("required_absence")
                if not isinstance(absence, list) or not all(_nonempty_string(x) for x in absence):
                    errors.append(f"{rid}: removed path requires structured required_absence list")
                elif not REQUIRED_ABSENCE_DIMENSIONS.issubset(set(absence)):
                    errors.append(f"{rid}: required_absence must include {sorted(REQUIRED_ABSENCE_DIMENSIONS)}")
                if row.get("acceptance_gate") != "C8":
                    errors.append(f"{rid}: removed legacy path must be accepted by C8")
            elif "required_absence" in row:
                errors.append(f"{rid}: non-removed path must not carry removal absence semantics")
        elif group == "open_ended_extension_seams":
            if not _nonempty_string(row.get("class")):
                errors.append(f"{rid}: extension seam requires class")
            elif row.get("class") not in REQUIRED_EXTENSION_CLASSES:
                errors.append(f"{rid}: unknown extension class {row.get('class')!r}")
            if not _nonempty_string(row.get("target")):
                errors.append(f"{rid}: extension seam requires target")
            policy = EXTENSION_POLICY.get(rid)
            if policy is None:
                errors.append(f"{rid}: extension seam is not in validator-owned policy")
            else:
                expected_class, expected_stage, expected_kinds = policy
                if (row.get("class"), row.get("implementation_owner")) != (expected_class, expected_stage):
                    errors.append(f"{rid}: extension class/stage drifted from validator-owned policy")
                _validate_test_specs(row, rid, expected_kinds, errors)
        elif group == "read_and_startup_paths":
            if not _nonempty_string(row.get("target")):
                errors.append(f"{rid}: read/startup row requires target")
            policy = READ_POLICY.get(rid)
            if policy is None:
                errors.append(f"{rid}: read/startup row is not in validator-owned policy")
            else:
                expected_stage, expected_kinds = policy
                if row.get("implementation_owner") != expected_stage:
                    errors.append(f"{rid}: read/startup stage drifted from validator-owned policy")
                _validate_test_specs(row, rid, expected_kinds, errors)

        for field in ("planned_positive_test_id", "planned_negative_test_id"):
            tid = row.get(field)
            if not _nonempty_string(tid):
                continue
            assert isinstance(tid, str)
            if tid in tests:
                errors.append(f"duplicate test id {tid}")
            else:
                tests[tid] = (rid, str(row.get("acceptance_gate")))

    contracts = data.get("cross_cutting_contracts")
    if not isinstance(contracts, list) or not contracts:
        errors.append("cross_cutting_contracts must be a non-empty list")
        contracts = []
    if len(contracts) != EXPECTED_CROSS_CUTTING_CONTRACTS:
        errors.append(f"cross_cutting_contracts must contain exactly {EXPECTED_CROSS_CUTTING_CONTRACTS} contract")
    contract_ids: list[Any] = []
    for index, contract in enumerate(contracts):
        if not isinstance(contract, dict):
            errors.append(f"cross_cutting_contracts[{index}] must be an object")
            continue
        cid = contract.get("id")
        contract_ids.append(cid)
        if not _nonempty_string(cid):
            errors.append(f"cross_cutting_contracts[{index}] missing id")
            cid = f"<contract-{index}>"
        assert isinstance(cid, str)
        for field in (*OWNER_FIELDS, "linearization_rule", "planned_enforcement_point"):
            if not _nonempty_string(contract.get(field)):
                errors.append(f"{cid}: missing/non-string {field}")
        _validate_owners(contract, cid, stage_ids, deps, errors)
        planned = contract.get("planned_test_ids")
        if not isinstance(planned, list) or not planned or not all(_nonempty_string(x) for x in planned):
            errors.append(f"{cid}: planned_test_ids must be a non-empty string list")
            continue
        for tid in planned:
            assert isinstance(tid, str)
            if tid in tests:
                errors.append(f"duplicate test id {tid}")
            else:
                tests[tid] = (cid, str(contract.get("acceptance_gate")))
    if len(contract_ids) != len(set(contract_ids)):
        errors.append("duplicate cross-cutting contract id")
    if "contract.credential_grant_revocation" not in contract_ids:
        errors.append("credential grant revocation cross-cutting contract is required")
    else:
        grant_contract = next(
            contract
            for contract in contracts
            if isinstance(contract, dict) and contract.get("id") == "contract.credential_grant_revocation"
        )
        if grant_contract.get("contract_owner") != "C1":
            errors.append("credential grant revocation contract_owner must be C1")
        if grant_contract.get("implementation_owner") != "C4":
            errors.append("credential grant revocation implementation_owner must be C4")
        if grant_contract.get("acceptance_gate") != "C4":
            errors.append("credential grant revocation acceptance_gate must be C4")
        if set(grant_contract.get("planned_test_ids", [])) != REQUIRED_GRANT_RACE_TEST_IDS:
            errors.append("credential grant revocation tests must exactly match validator-owned race suite")
        grant_specs = grant_contract.get("planned_test_specs")
        if not isinstance(grant_specs, list) or len(grant_specs) != len(REQUIRED_GRANT_RACE_TEST_IDS):
            errors.append("credential grant revocation structured test specs must contain exactly seven tests")
        else:
            actual_grant_specs = {(spec.get("id"), spec.get("kind")) for spec in grant_specs if isinstance(spec, dict)}
            expected_grant_specs = {(tid, "credential_revocation_race") for tid in REQUIRED_GRANT_RACE_TEST_IDS}
            if actual_grant_specs != expected_grant_specs:
                errors.append("credential grant revocation structured test specs must exactly match validator-owned IDs/kind")

    ownership = data.get("test_ownership")
    if not isinstance(ownership, dict):
        errors.append("test_ownership must be an object")
    else:
        if len(ownership) != EXPECTED_PLANNED_TESTS:
            errors.append(f"test_ownership must contain exactly {EXPECTED_PLANNED_TESTS} tests")
        if set(ownership) != set(tests):
            errors.append("test_ownership keys must exactly match all planned row/contract test IDs")
        for tid, expected in tests.items():
            record = ownership.get(tid)
            if not isinstance(record, dict):
                errors.append(f"{tid}: missing ownership record")
                continue
            actual = (str(record.get("row_id")), str(record.get("acceptance_gate")))
            if actual != expected:
                errors.append(f"{tid}: ownership mismatch expected={expected} actual={actual}")

    isolation = data.get("tcb_isolation_contract")
    if not isinstance(isolation, dict):
        errors.append("tcb_isolation_contract is required")
    else:
        for field in ("core_tcb", "untrusted_extension", "same_user_subprocess", "contract_shape"):
            if not _nonempty_string(isolation.get(field)):
                errors.append(f"tcb_isolation_contract missing {field}")
        if "not structural isolation" not in str(isolation.get("same_user_subprocess", "")):
            errors.append("same-user subprocess must not be claimed as structural isolation")

    identity = data.get("canonical_identity_contract", {})
    child_components = identity.get("child_terminal_key_components")
    if child_components != ["ParentExecutionId", "ChildInvocationId"]:
        errors.append("child terminal key components must exactly equal [ParentExecutionId, ChildInvocationId]")
    if identity.get("child_terminal_key") != "(ParentExecutionId, ChildInvocationId)":
        errors.append("child terminal key display string must exactly match typed components")

    profile = data.get("profile_revision_contract")
    if not isinstance(profile, dict):
        errors.append("profile_revision_contract is required")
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
                errors.append(f"profile_revision_contract missing {field}")

    return errors


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("manifest", type=Path)
    args = parser.parse_args()
    data = json.loads(args.manifest.read_text(encoding="utf-8"))
    errors = validate(data)
    result = {
        "manifest": str(args.manifest),
        "schema_version": data.get("schema_version"),
        "stages": len(data.get("stage_registry", [])),
        "rows": sum(len(data.get(group, [])) for group in ROW_GROUPS),
        "cross_cutting_contracts": len(data.get("cross_cutting_contracts", [])),
        "planned_tests": len(data.get("test_ownership", {})),
        "errors": errors,
        "result": "PASS" if not errors else "FAIL",
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if not errors else 1


if __name__ == "__main__":
    sys.exit(main())
