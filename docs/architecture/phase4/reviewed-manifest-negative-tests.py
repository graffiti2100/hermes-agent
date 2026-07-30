#!/usr/bin/env python
"""Saved adversarial mutation suite for the Phase 4 P0-E manifest validator."""
from __future__ import annotations

import copy
import importlib.util
import json
import sys
from pathlib import Path
from typing import Callable

ROOT = Path(__file__).resolve().parent
MANIFEST = ROOT / "2026-07-30-phase4-expanded-p0-manifest.json"
VALIDATOR = ROOT / "phase4_p0e_manifest_validate.py"

spec = importlib.util.spec_from_file_location("p0e_validator", VALIDATOR)
assert spec and spec.loader
validator = importlib.util.module_from_spec(spec)
spec.loader.exec_module(validator)
BASE = json.loads(MANIFEST.read_text(encoding="utf-8"))

Mutator = Callable[[dict], None]
CASES: list[tuple[str, str, Mutator]] = []


def case(name: str, expected: str):
    def register(fn: Mutator) -> Mutator:
        CASES.append((name, expected, fn))
        return fn
    return register


@case("self_declared_evil_class", "target_normative_classes must exactly match")
def _(x):
    x["manifest_semantics"]["target_normative_classes"].append("evil_class")
    x["execution_paths"][0]["target_normative_class"] = "evil_class"


@case("missing_extension_target", "extension seam requires target")
def _(x):
    x["open_ended_extension_seams"][0].pop("target")


@case("missing_read_target", "read/startup row requires target")
def _(x):
    x["read_and_startup_paths"][0].pop("target")


@case("unknown_extension_class", "unknown extension class")
def _(x):
    x["open_ended_extension_seams"][0]["class"] = "evil_extension"


@case("non_object_row", "row must be an object")
def _(x):
    x["read_and_startup_paths"][0] = "not-an-object"


@case("missing_execution_target_key", "execution row missing key target_normative_class")
def _(x):
    x["execution_paths"][0].pop("target_normative_class")


@case("both_execution_targets", "exactly one target_normative_class")
def _(x):
    x["execution_paths"][0]["non_execution_disposition"] = "removed"


@case("incomplete_structured_absence", "required_absence must include")
def _(x):
    next(r for r in x["execution_paths"] if r["id"] == "creator.background_review")["required_absence"] = ["trigger"]


@case("unknown_stage", "references unknown stage")
def _(x):
    x["execution_paths"][0]["implementation_owner"] = "C99"


@case("stage_cycle", "stage dependency cycle")
def _(x):
    next(s for s in x["stage_registry"] if s["id"] == "C1")["depends_on"] = ["C9"]


@case("duplicate_test", "duplicate test id")
def _(x):
    x["execution_paths"][1]["planned_positive_test_id"] = x["execution_paths"][0]["planned_positive_test_id"]


@case("missing_revocation_linearization", "profile_revision_contract missing linearization_point")
def _(x):
    x["profile_revision_contract"].pop("linearization_point")


@case("missing_revocation_contract", "cross_cutting_contracts must be a non-empty list")
def _(x):
    x["cross_cutting_contracts"] = []


@case("drop_grant_race_test", "tests must exactly match validator-owned race suite")
def _(x):
    c = x["cross_cutting_contracts"][0]
    tid = c["planned_test_ids"].pop()
    c["planned_test_specs"] = [s for s in c["planned_test_specs"] if s["id"] != tid]
    x["test_ownership"].pop(tid)


@case("rename_grant_race_test", "tests must exactly match validator-owned race suite")
def _(x):
    c = x["cross_cutting_contracts"][0]
    old, new = c["planned_test_ids"][0], "ARBITRARY_TEST"
    c["planned_test_ids"][0] = new
    next(s for s in c["planned_test_specs"] if s["id"] == old)["id"] = new
    x["test_ownership"][new] = x["test_ownership"].pop(old)


@case("move_grant_contract_to_C7", "implementation_owner must be C4")
def _(x):
    c = x["cross_cutting_contracts"][0]
    c["implementation_owner"] = c["acceptance_gate"] = "C7"
    for tid in c["planned_test_ids"]:
        x["test_ownership"][tid]["acceptance_gate"] = "C7"


def child_extra(name: str) -> Mutator:
    def mutate(x):
        x["canonical_identity_contract"]["child_terminal_key_components"] = ["ParentExecutionId", "ChildInvocationId", name]
        x["canonical_identity_contract"]["child_terminal_key"] = f"(ParentExecutionId, ChildInvocationId, {name})"
    return mutate


CASES.extend([
    ("child_extra_RuntimeEpoch", "components must exactly equal", child_extra("RuntimeEpoch")),
    ("child_extra_ExecutionAttemptId", "components must exactly equal", child_extra("ExecutionAttemptId")),
    ("child_extra_lowercase_generation", "components must exactly equal", child_extra("agent_generation")),
])


@case("child_components_reordered", "components must exactly equal")
def _(x):
    x["canonical_identity_contract"]["child_terminal_key_components"] = ["ChildInvocationId", "ParentExecutionId"]
    x["canonical_identity_contract"]["child_terminal_key"] = "(ChildInvocationId, ParentExecutionId)"


@case("child_components_missing", "components must exactly equal")
def _(x):
    x["canonical_identity_contract"]["child_terminal_key_components"] = ["ChildInvocationId"]
    x["canonical_identity_contract"]["child_terminal_key"] = "(ChildInvocationId)"


@case("br_removed_to_alias_mismatch", "target/disposition/stage drifted")
def _(x):
    next(r for r in x["execution_paths"] if r["id"] == "creator.background_review")["non_execution_disposition"] = "registered_factory_alias_only"


@case("executable_with_remove_target", "target/disposition/stage drifted")
def _(x):
    next(r for r in x["execution_paths"] if r["id"] == "creator.acp.session")["target_disposition"] = "remove_not_migrate"


@case("br_disabled_only_test_kind", "structured test specs must exactly match")
def _(x):
    r = next(r for r in x["execution_paths"] if r["id"] == "creator.background_review")
    old, new = r["planned_positive_test_id"], "BR_DISABLED_NO_SPAWN"
    r["planned_positive_test_id"] = new
    r["planned_test_specs"][0] = {"id": new, "kind": "disabled_only"}
    x["test_ownership"][new] = x["test_ownership"].pop(old)


@case("second_contract_and_70th_test", "cross_cutting_contracts must contain exactly 1")
def _(x):
    x["cross_cutting_contracts"].append({
        "id": "contract.extra",
        "contract_owner": "C1",
        "implementation_owner": "C4",
        "acceptance_gate": "C4",
        "linearization_rule": "extra",
        "planned_enforcement_point": "extra",
        "planned_test_ids": ["EXTRA_TEST"],
        "planned_test_specs": [{"id": "EXTRA_TEST", "kind": "credential_revocation_race"}],
    })
    x["test_ownership"]["EXTRA_TEST"] = {"row_id": "contract.extra", "acceptance_gate": "C4"}


@case("dynamic_plugin_stage_C3_to_C7", "extension class/stage drifted")
def _(x):
    r = next(r for r in x["open_ended_extension_seams"] if r["id"] == "seam.dynamic_plugins")
    r["implementation_owner"] = r["acceptance_gate"] = "C7"
    for tid in (r["planned_positive_test_id"], r["planned_negative_test_id"]):
        x["test_ownership"][tid]["acceptance_gate"] = "C7"


@case("read_stage_C6_to_C7", "read/startup stage drifted")
def _(x):
    r = x["read_and_startup_paths"][0]
    r["implementation_owner"] = r["acceptance_gate"] = "C7"
    for tid in (r["planned_positive_test_id"], r["planned_negative_test_id"]):
        x["test_ownership"][tid]["acceptance_gate"] = "C7"


@case("curator_stage_C8_to_C7", "target/disposition/stage drifted")
def _(x):
    r = next(r for r in x["execution_paths"] if r["id"] == "creator.curator")
    r["implementation_owner"] = r["acceptance_gate"] = "C7"
    for tid in (r["planned_positive_test_id"], r["planned_negative_test_id"]):
        x["test_ownership"][tid]["acceptance_gate"] = "C7"


def main() -> int:
    canonical_errors = validator.validate(copy.deepcopy(BASE))
    results = {}
    for name, expected, mutate in CASES:
        candidate = copy.deepcopy(BASE)
        mutate(candidate)
        errors = validator.validate(candidate)
        results[name] = {
            "rejected": bool(errors),
            "expected_rule_hit": any(expected in error for error in errors),
            "first_errors": errors[:3],
        }
    ok = not canonical_errors and all(r["rejected"] and r["expected_rule_hit"] for r in results.values())
    print(json.dumps({
        "canonical_errors": canonical_errors,
        "cases": len(CASES),
        "all_rejected_by_expected_rule": ok,
        "results": results,
    }, ensure_ascii=False, indent=2))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
