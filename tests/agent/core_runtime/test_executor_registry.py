from __future__ import annotations

from dataclasses import FrozenInstanceError, replace
from types import MappingProxyType

import pytest

from agent.core_contracts import ExecutionClass, ExecutionProfileRevision
from agent.core_runtime.executor_registry import (
    ExecutorDefinition,
    ExecutorRegistry,
    ExecutorRegistryConflict,
    RegisteredExecutorProfile,
    UnknownRegisteredExecutor,
)


DIGEST = "a" * 64


def _factory(bound, context):
    return (bound, context)


def _definition(
    executor_id: str = "managed_agent",
    *,
    factory=_factory,
) -> ExecutorDefinition:
    return ExecutorDefinition(
        registered_executor_id=executor_id,
        execution_classes=(ExecutionClass.MANAGED_ROOT,),
        lane="agent_io",
        profile=RegisteredExecutorProfile(
            execution_profile_revision=ExecutionProfileRevision(
                "managed-profile", 3, DIGEST
            ),
            responsibility_profile="managed_agent",
        ),
        factory_generation=7,
        factory=factory,
    )


def test_registry_digest_is_deterministic_and_contents_are_immutable_copies():
    source = [_definition("z_executor"), _definition("a_executor")]
    first = ExecutorRegistry(source)
    second = ExecutorRegistry(tuple(reversed(source)))

    assert first.digest == second.digest
    assert isinstance(first.definitions, MappingProxyType)
    assert tuple(first.definitions) == ("a_executor", "z_executor")
    source.clear()
    assert tuple(first.definitions) == ("a_executor", "z_executor")
    with pytest.raises(TypeError):
        first.definitions["other"] = _definition("other")  # type: ignore[index]
    with pytest.raises(FrozenInstanceError):
        first.definitions["a_executor"].lane = "maintenance"  # type: ignore[misc]


def test_duplicate_rebound_and_post_construction_mutation_fail_closed():
    original = _definition()
    with pytest.raises(ExecutorRegistryConflict):
        ExecutorRegistry((original, replace(original, lane="maintenance")))

    registry = ExecutorRegistry((original,))
    object.__setattr__(
        registry.definitions["managed_agent"],
        "factory",
        lambda _bound, _context: object(),
    )
    with pytest.raises(ExecutorRegistryConflict):
        registry.resolve("managed_agent", ExecutionClass.MANAGED_ROOT)


def test_unknown_executor_and_class_or_profile_mismatch_fail_closed():
    registry = ExecutorRegistry((_definition(),))
    with pytest.raises(UnknownRegisteredExecutor):
        registry.resolve("unknown", ExecutionClass.MANAGED_ROOT)
    with pytest.raises(ExecutorRegistryConflict):
        registry.resolve("managed_agent", ExecutionClass.MAINTENANCE_JOB)

    rebound = registry.definitions["managed_agent"]
    object.__setattr__(
        rebound,
        "profile",
        RegisteredExecutorProfile(
            ExecutionProfileRevision("other-profile", 1, "b" * 64),
            "other",
        ),
    )
    with pytest.raises(ExecutorRegistryConflict):
        registry.resolve("managed_agent", ExecutionClass.MANAGED_ROOT)
