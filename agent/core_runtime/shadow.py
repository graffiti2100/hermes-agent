"""Separate, non-authoritative Core shadow evidence values."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

from agent.core_client_public import canonical_sha256


class ShadowState(str, Enum):
    OBSERVED = "observed"
    RUNNING = "running"
    TERMINAL = "terminal"
    MISMATCH = "mismatch"


@dataclass(frozen=True, slots=True)
class ShadowObservation:
    """Bounded evidence only; never an execution, command, attempt, or completion."""

    correlation_id: str
    legacy_run_id: str
    runtime_domain_id: str
    observed_adoption_generation: int
    contract_digest: str
    registry_digest: str
    payload_fingerprint: str
    state: ShadowState
    legacy_phase: str
    legacy_cancel_phase: str
    legacy_terminal_state: str | None
    observation_id: str | None = None
    proposed_execution_id: str | None = None
    legacy_observed_at: str | None = None
    mismatch_category: str | None = None
    expected_fingerprint: str | None = None
    observed_fingerprint: str | None = None
    mismatch_public_detail: str | None = None

    def __post_init__(self) -> None:
        for label in ("correlation_id", "legacy_run_id", "runtime_domain_id"):
            value = getattr(self, label)
            if type(value) is not str or not value or len(value) > 128:
                raise ValueError(f"{label} must be a bounded non-empty string")
        if type(self.observed_adoption_generation) is not int or self.observed_adoption_generation < 1:
            raise ValueError("observed_adoption_generation must be positive")
        for label in ("contract_digest", "registry_digest", "payload_fingerprint"):
            value = getattr(self, label)
            if type(value) is not str or len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
                raise ValueError(f"{label} must be lowercase SHA-256")
        if type(self.state) is not ShadowState:
            raise TypeError("state must be an exact ShadowState")
        for label in ("legacy_phase", "legacy_cancel_phase"):
            value = getattr(self, label)
            if type(value) is not str or not value or len(value) > 128:
                raise ValueError(f"{label} must be bounded")
        if self.legacy_terminal_state is not None and (
            type(self.legacy_terminal_state) is not str
            or not self.legacy_terminal_state
            or len(self.legacy_terminal_state) > 128
        ):
            raise ValueError("legacy_terminal_state must be bounded or None")
        for label in (
            "observation_id",
            "proposed_execution_id",
            "legacy_observed_at",
            "mismatch_category",
            "mismatch_public_detail",
        ):
            value = getattr(self, label)
            if value is not None and (
                type(value) is not str or not value or len(value) > 256
            ):
                raise ValueError(f"{label} must be bounded or None")
        for label in ("expected_fingerprint", "observed_fingerprint"):
            value = getattr(self, label)
            if value is not None and (
                type(value) is not str
                or len(value) != 64
                or any(character not in "0123456789abcdef" for character in value)
            ):
                raise ValueError(f"{label} must be lowercase SHA-256 or None")
        mismatch_values = (
            self.mismatch_category,
            self.expected_fingerprint,
            self.observed_fingerprint,
            self.mismatch_public_detail,
        )
        if self.state is ShadowState.MISMATCH and any(value is None for value in mismatch_values):
            raise ValueError("mismatch evidence must be complete")

    def canonical_value(self) -> dict[str, object]:
        return {
            "correlation_id": self.correlation_id,
            "legacy_run_id": self.legacy_run_id,
            "runtime_domain_id": self.runtime_domain_id,
            "observed_adoption_generation": self.observed_adoption_generation,
            "contract_digest": self.contract_digest,
            "registry_digest": self.registry_digest,
            "payload_fingerprint": self.payload_fingerprint,
            "state": self.state.value,
            "legacy_phase": self.legacy_phase,
            "legacy_cancel_phase": self.legacy_cancel_phase,
            "legacy_terminal_state": self.legacy_terminal_state,
            "observation_id": self.observation_id,
            "proposed_execution_id": self.proposed_execution_id,
            "legacy_observed_at": self.legacy_observed_at,
            "mismatch_category": self.mismatch_category,
            "expected_fingerprint": self.expected_fingerprint,
            "observed_fingerprint": self.observed_fingerprint,
            "mismatch_public_detail": self.mismatch_public_detail,
        }

    def fingerprint(self) -> str:
        return canonical_sha256(self.canonical_value())

    def root_fingerprint(self) -> str:
        return canonical_sha256(
            {
                "correlation_id": self.correlation_id,
                "legacy_run_id": self.legacy_run_id,
                "runtime_domain_id": self.runtime_domain_id,
                "observed_adoption_generation": self.observed_adoption_generation,
                "contract_digest": self.contract_digest,
                "registry_digest": self.registry_digest,
                "payload_fingerprint": self.payload_fingerprint,
                "proposed_execution_id": self.proposed_execution_id,
            }
        )


@dataclass(frozen=True, slots=True)
class ShadowReceipt:
    correlation_id: str
    observation_id: str
    sequence: int
    evidence_fingerprint: str
    exact_duplicate: bool = False
