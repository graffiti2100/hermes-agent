"""Typed V1 public failures with code-selected bounded details."""

from __future__ import annotations

# Public validation failures intentionally share ValueError semantics while
# exposing a stable contract-specific name to callers.
ContractValidationError = ValueError

from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Mapping

from .types import (
    CONTRACT_VERSION,
    MAX_INT64,
    CommandKeyV1,
    CoreErrorCodeV1,
    SameCommandKeyV1,
    _digest,
    _enum,
    _opaque,
    _text,
    _uint,
    freeze_json,
)

_DETAIL_FIELDS: dict[CoreErrorCodeV1, frozenset[str]] = {
    CoreErrorCodeV1.INVALID_REQUEST: frozenset(("field", "reason")),
    CoreErrorCodeV1.UNAUTHENTICATED: frozenset(),
    CoreErrorCodeV1.FORBIDDEN: frozenset(),
    CoreErrorCodeV1.UNSUPPORTED_CONTRACT: frozenset(("supported_versions",)),
    CoreErrorCodeV1.CONTRACT_DIGEST_MISMATCH: frozenset(("current_contract_digest",)),
    CoreErrorCodeV1.REGISTRY_DIGEST_MISMATCH: frozenset(("current_registry_digest",)),
    CoreErrorCodeV1.AUTHORITY_GENERATION_STALE: frozenset(("current_adoption_generation",)),
    CoreErrorCodeV1.AUTHORITY_TRANSITION: frozenset(("transition_phase", "retry_after_ms")),
    CoreErrorCodeV1.OWNER_CONFLICT: frozenset(("current_owner_revision", "current_runtime_epoch", "lease_state")),
    CoreErrorCodeV1.NOT_FOUND: frozenset(("resource",)),
    CoreErrorCodeV1.CONFLICT: frozenset(("reason",)),
    CoreErrorCodeV1.ALREADY_TERMINAL: frozenset(("terminal_state", "terminal_revision")),
    CoreErrorCodeV1.APPROVAL_NOT_PENDING: frozenset(("state",)),
    CoreErrorCodeV1.APPROVAL_REVISION_STALE: frozenset(("current_approval_revision",)),
    CoreErrorCodeV1.NOT_ACCEPTING: frozenset(("reason", "retry_after_ms")),
    CoreErrorCodeV1.CAPACITY_EXHAUSTED: frozenset(("retry_after_ms",)),
    CoreErrorCodeV1.UNAVAILABLE: frozenset(("reason", "retry_after_ms")),
    CoreErrorCodeV1.CURSOR_INVALID: frozenset(("reason",)),
    CoreErrorCodeV1.CURSOR_AHEAD: frozenset(("current_watermark",)),
}

_EXPECTED_POLICY: dict[CoreErrorCodeV1, tuple[bool, SameCommandKeyV1]] = {
    CoreErrorCodeV1.INVALID_REQUEST: (False, SameCommandKeyV1.NEVER),
    CoreErrorCodeV1.UNAUTHENTICATED: (False, SameCommandKeyV1.NOT_APPLICABLE),
    CoreErrorCodeV1.FORBIDDEN: (False, SameCommandKeyV1.NOT_APPLICABLE),
    CoreErrorCodeV1.UNSUPPORTED_CONTRACT: (False, SameCommandKeyV1.AFTER_REFRESH),
    CoreErrorCodeV1.CONTRACT_DIGEST_MISMATCH: (False, SameCommandKeyV1.AFTER_REFRESH),
    CoreErrorCodeV1.REGISTRY_DIGEST_MISMATCH: (False, SameCommandKeyV1.AFTER_REFRESH),
    CoreErrorCodeV1.AUTHORITY_GENERATION_STALE: (False, SameCommandKeyV1.AFTER_REFRESH),
    CoreErrorCodeV1.AUTHORITY_TRANSITION: (True, SameCommandKeyV1.REQUIRED),
    CoreErrorCodeV1.OWNER_CONFLICT: (False, SameCommandKeyV1.AFTER_REFRESH),
    CoreErrorCodeV1.NOT_FOUND: (False, SameCommandKeyV1.NOT_APPLICABLE),
    CoreErrorCodeV1.CONFLICT: (False, SameCommandKeyV1.NEVER),
    CoreErrorCodeV1.ALREADY_TERMINAL: (False, SameCommandKeyV1.NEVER),
    CoreErrorCodeV1.APPROVAL_NOT_PENDING: (False, SameCommandKeyV1.NEVER),
    CoreErrorCodeV1.APPROVAL_REVISION_STALE: (False, SameCommandKeyV1.AFTER_REFRESH),
    CoreErrorCodeV1.NOT_ACCEPTING: (True, SameCommandKeyV1.REQUIRED),
    CoreErrorCodeV1.CAPACITY_EXHAUSTED: (True, SameCommandKeyV1.REQUIRED),
    CoreErrorCodeV1.UNAVAILABLE: (True, SameCommandKeyV1.REQUIRED),
    CoreErrorCodeV1.CURSOR_INVALID: (False, SameCommandKeyV1.NOT_APPLICABLE),
    CoreErrorCodeV1.CURSOR_AHEAD: (False, SameCommandKeyV1.NOT_APPLICABLE),
}

_ALLOWED: dict[tuple[CoreErrorCodeV1, str], frozenset[Any]] = {
    (CoreErrorCodeV1.INVALID_REQUEST, "reason"): frozenset(("missing", "unknown", "type", "format", "range", "size", "noncanonical", "lineage")),
    (CoreErrorCodeV1.AUTHORITY_TRANSITION, "transition_phase"): frozenset(("freezing", "draining", "promoting", "blocked")),
    (CoreErrorCodeV1.OWNER_CONFLICT, "lease_state"): frozenset(("vacant", "active", "expired", "handoff_pending")),
    (CoreErrorCodeV1.NOT_FOUND, "resource"): frozenset(("execution", "approval", "command", "thread", "compression")),
    (CoreErrorCodeV1.CONFLICT, "reason"): frozenset(("command_fingerprint", "execution_revision", "lineage_generation", "state", "compression_in_progress")),
    (CoreErrorCodeV1.ALREADY_TERMINAL, "terminal_state"): frozenset(("COMPLETED", "FAILED", "CANCELLED", "INTERRUPTED")),
    (CoreErrorCodeV1.APPROVAL_NOT_PENDING, "state"): frozenset(("resolved", "invalidated")),
    (CoreErrorCodeV1.NOT_ACCEPTING, "reason"): frozenset(("service_stopping", "owner_lease_missing", "worker_unavailable")),
    (CoreErrorCodeV1.UNAVAILABLE, "reason"): frozenset(("database", "service", "worker", "dependency")),
    (CoreErrorCodeV1.CURSOR_INVALID, "reason"): frozenset(("malformed", "signature", "version", "expired", "principal", "domain", "scope", "route", "key", "snapshot_history")),
}


@dataclass(frozen=True, slots=True)
class CoreClientErrorV1(Exception):
    contract_version: str
    code: CoreErrorCodeV1
    message: str
    retryable: bool
    same_command_key: SameCommandKeyV1
    command_key: CommandKeyV1 | None
    execution_id: str | None
    current_adoption_generation: int | None
    details: Mapping[str, Any]

    def __post_init__(self) -> None:
        if self.contract_version != CONTRACT_VERSION:
            raise ValueError("unsupported contract_version")
        object.__setattr__(self, "code", _enum(self.code, CoreErrorCodeV1, "code"))
        _text(self.message, "message", 4096)
        if type(self.retryable) is not bool:
            raise ValueError("retryable must be boolean")
        object.__setattr__(self, "same_command_key", _enum(self.same_command_key, SameCommandKeyV1, "same_command_key"))
        if (self.retryable, self.same_command_key) != _EXPECTED_POLICY[self.code]:
            raise ValueError("retry policy does not match error code")
        if self.command_key is not None and type(self.command_key) is not CommandKeyV1:
            raise ValueError("command_key must be CommandKeyV1 or null")
        if self.execution_id is not None:
            _opaque(self.execution_id, "execution_id")
        if self.current_adoption_generation is not None:
            _uint(self.current_adoption_generation, "current_adoption_generation", positive=True)
        frozen = freeze_json(dict(self.details)) if type(self.details) in (dict, MappingProxyType) else None
        if type(frozen) is not MappingProxyType:
            raise ValueError("details must be an exact object")
        _validate_details(self.code, frozen)
        object.__setattr__(self, "details", frozen)
        Exception.__init__(self, self.message)


def _validate_details(code: CoreErrorCodeV1, details: Mapping[str, Any]) -> None:
    if frozenset(details) != _DETAIL_FIELDS[code]:
        raise ValueError(f"details fields do not match {code.value}")
    for (detail_code, field), allowed in _ALLOWED.items():
        if code is detail_code and details[field] not in allowed:
            raise ValueError(f"details.{field} has an unsupported value")
    for field in ("retry_after_ms", "current_owner_revision", "current_runtime_epoch", "terminal_revision", "current_approval_revision"):
        if field in details:
            _uint(details[field], f"details.{field}", positive=field == "current_approval_revision")
    if code is CoreErrorCodeV1.INVALID_REQUEST:
        if details["field"] is not None:
            _text(details["field"], "details.field", 4096)
    elif code is CoreErrorCodeV1.UNSUPPORTED_CONTRACT:
        if details["supported_versions"] != ("1",):
            raise ValueError("supported_versions must be exactly ['1']")
    elif code is CoreErrorCodeV1.CONTRACT_DIGEST_MISMATCH:
        _digest(details["current_contract_digest"], "details.current_contract_digest")
    elif code is CoreErrorCodeV1.REGISTRY_DIGEST_MISMATCH:
        _digest(details["current_registry_digest"], "details.current_registry_digest")
    elif code is CoreErrorCodeV1.AUTHORITY_GENERATION_STALE:
        _uint(details["current_adoption_generation"], "details.current_adoption_generation", positive=True)
    elif code is CoreErrorCodeV1.CURSOR_AHEAD:
        if details["current_watermark"] is not None:
            _uint(details["current_watermark"], "details.current_watermark")
