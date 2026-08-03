"""Immutable reviewed executor definitions owned by the Core runtime."""

from __future__ import annotations

from dataclasses import dataclass, replace
from types import MappingProxyType
from typing import Callable, Mapping, TYPE_CHECKING

from agent.core_client_public import canonical_sha256
from agent.core_contracts import ExecutionClass, ExecutionProfileRevision

from .workers import BoundedWorkerLanes

if TYPE_CHECKING:
    from .client_binding import BoundAdmitRequestV1
    from .service import WorkerAdapter


class ExecutorRegistryError(RuntimeError):
    """Base class for fail-closed executor registry errors."""


class UnknownRegisteredExecutor(ExecutorRegistryError):
    """The requested executor is not in the reviewed registry."""


class ExecutorRegistryConflict(ExecutorRegistryError):
    """A definition is duplicate, mismatched, rebound, or mutated."""


@dataclass(frozen=True, slots=True)
class RegisteredExecutorProfile:
    """Registry-owned execution profile; callers cannot supply or override it."""

    execution_profile_revision: ExecutionProfileRevision
    responsibility_profile: str

    def __post_init__(self) -> None:
        if type(self.execution_profile_revision) is not ExecutionProfileRevision:
            raise TypeError(
                "execution_profile_revision must be an exact ExecutionProfileRevision"
            )
        if (
            type(self.responsibility_profile) is not str
            or not self.responsibility_profile
            or self.responsibility_profile != self.responsibility_profile.strip()
        ):
            raise ValueError("responsibility_profile must be a normalized non-empty string")


@dataclass(frozen=True, slots=True)
class ExecutorFactoryContext:
    """Core-owned authority passed to a reviewed adapter factory."""

    execution_id: object
    fence: object
    lane: str
    execution_profile_revision: ExecutionProfileRevision
    resource_binding_revision: object
    capability_manifest_revision: object
    credential_grant_revision: object


ExecutorFactory = Callable[
    ["BoundAdmitRequestV1", ExecutorFactoryContext], "WorkerAdapter"
]


@dataclass(frozen=True, slots=True)
class ExecutorDefinition:
    """One reviewed executor-to-factory/lane/profile binding."""

    registered_executor_id: str
    execution_classes: tuple[ExecutionClass, ...]
    lane: str
    profile: RegisteredExecutorProfile
    factory_generation: int
    factory: ExecutorFactory

    def __post_init__(self) -> None:
        identifier = self.registered_executor_id
        if (
            type(identifier) is not str
            or not identifier
            or len(identifier) > 64
            or not identifier[0].islower()
            or any(
                character not in "abcdefghijklmnopqrstuvwxyz0123456789_.-"
                for character in identifier
            )
        ):
            raise ValueError("registered_executor_id is invalid")
        if (
            type(self.execution_classes) is not tuple
            or not self.execution_classes
            or not all(type(item) is ExecutionClass for item in self.execution_classes)
            or len(set(self.execution_classes)) != len(self.execution_classes)
        ):
            raise ValueError("execution_classes must be a non-empty unique exact tuple")
        if tuple(sorted(item.value for item in self.execution_classes)) != tuple(
            item.value for item in self.execution_classes
        ):
            raise ValueError("execution_classes must be sorted by value")
        if self.lane not in BoundedWorkerLanes.REQUIRED_LANES:
            raise ValueError(f"unknown worker lane: {self.lane}")
        if type(self.profile) is not RegisteredExecutorProfile:
            raise TypeError("profile must be an exact RegisteredExecutorProfile")
        if type(self.factory_generation) is not int or self.factory_generation < 1:
            raise ValueError("factory_generation must be a positive integer")
        if not callable(self.factory):
            raise TypeError("factory must be callable")

    def digest_value(self) -> dict[str, object]:
        revision = self.profile.execution_profile_revision
        return {
            "registered_executor_id": self.registered_executor_id,
            "execution_classes": tuple(item.value for item in self.execution_classes),
            "lane": self.lane,
            "profile": {
                "profile_id": revision.profile_id,
                "revision": revision.revision,
                "digest": revision.digest,
                "metadata": revision.metadata,
                "responsibility_profile": self.profile.responsibility_profile,
            },
            "factory_generation": self.factory_generation,
        }


class ExecutorRegistry:
    """Immutable defensive registry with a deterministic reviewed digest."""

    __slots__ = ("__definitions", "__digest", "__integrity")

    def __init__(self, definitions: tuple[ExecutorDefinition, ...] | list[ExecutorDefinition]):
        if type(definitions) not in (tuple, list):
            raise TypeError("definitions must be an exact tuple or list")
        copied: dict[str, ExecutorDefinition] = {}
        for definition in definitions:
            if type(definition) is not ExecutorDefinition:
                raise TypeError("registry entries must be exact ExecutorDefinition values")
            if definition.registered_executor_id in copied:
                raise ExecutorRegistryConflict(
                    f"duplicate registered executor: {definition.registered_executor_id}"
                )
            profile = replace(definition.profile)
            copied[definition.registered_executor_id] = replace(
                definition,
                execution_classes=tuple(definition.execution_classes),
                profile=profile,
            )
        ordered = dict(sorted(copied.items()))
        integrity = {
            identifier: (definition.digest_value(), definition.factory)
            for identifier, definition in ordered.items()
        }
        self.__definitions: Mapping[str, ExecutorDefinition] = MappingProxyType(ordered)
        self.__integrity = MappingProxyType(integrity)
        self.__digest = canonical_sha256(
            tuple(definition.digest_value() for definition in ordered.values())
        )

    @property
    def definitions(self) -> Mapping[str, ExecutorDefinition]:
        return self.__definitions

    @property
    def digest(self) -> str:
        self._verify_integrity()
        return self.__digest

    def _verify_integrity(self) -> None:
        for identifier, definition in self.__definitions.items():
            expected_value, expected_factory = self.__integrity[identifier]
            if (
                definition.digest_value() != expected_value
                or definition.factory is not expected_factory
            ):
                raise ExecutorRegistryConflict(
                    f"registered executor definition was rebound or mutated: {identifier}"
                )
        current_digest = canonical_sha256(
            tuple(item.digest_value() for item in self.__definitions.values())
        )
        if current_digest != self.__digest:
            raise ExecutorRegistryConflict("executor registry digest changed after review")

    def resolve(
        self, registered_executor_id: str, execution_class: ExecutionClass
    ) -> ExecutorDefinition:
        self._verify_integrity()
        definition = self.__definitions.get(registered_executor_id)
        if definition is None:
            raise UnknownRegisteredExecutor(registered_executor_id)
        if type(execution_class) is not ExecutionClass:
            raise TypeError("execution_class must be an exact ExecutionClass")
        if execution_class not in definition.execution_classes:
            raise ExecutorRegistryConflict(
                f"executor/class mismatch: {registered_executor_id}/{execution_class.value}"
            )
        return definition
