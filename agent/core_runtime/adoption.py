"""Durable generation-fenced Core adoption and finite legacy-drain coordination."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import json
from types import MappingProxyType
from typing import Mapping

from agent.core_client_public import canonical_json_bytes, canonical_sha256
from agent.core_runtime.repository import CoreExecutionRepository


class AdoptionError(RuntimeError):
    pass


class AdoptionConflict(AdoptionError):
    """An expected-current, owner, generation, or completeness predicate failed."""


class AdoptionMode(str, Enum):
    LEGACY_AUTHORITY = "LEGACY_AUTHORITY"
    CORE_SHADOW = "CORE_SHADOW"
    CORE_AUTHORITY = "CORE_AUTHORITY"


OWNER_LEASE_SECONDS = 30
OWNER_RENEWAL_WRITE_MAX_RETRIES = 3


class TransitionPhase(str, Enum):
    STABLE = "stable"
    FREEZING = "freezing"
    DRAINING = "draining"
    BLOCKED = "blocked"


class AcquisitionReason(str, Enum):
    BOOTSTRAP = "bootstrap"
    EXPIRED_TAKEOVER = "expired_takeover"
    EXPLICIT_HANDOFF = "explicit_handoff"


@dataclass(frozen=True, slots=True)
class DomainState:
    runtime_domain_id: str
    mode: AdoptionMode
    transition_phase: TransitionPhase
    adoption_generation: int
    contract_digest: str
    registry_digest: str
    owner_instance_id: str | None
    runtime_epoch: int
    owner_lease_expires_at: str | None
    owner_revision: int
    legacy_source_generation: int | None
    legacy_capture_digest: str | None
    promotion_blocker_count: int
    revision: int
    updated_at: str


OwnerBinding = DomainState


@dataclass(frozen=True, slots=True)
class CreatorManifestRow:
    creator_id: str
    creator_kind: str
    required_ack: bool
    source_ref: str

    def canonical_value(self) -> dict[str, object]:
        return {
            "creator_id": self.creator_id,
            "creator_kind": self.creator_kind,
            "required_ack": self.required_ack,
            "source_ref": self.source_ref,
        }


@dataclass(frozen=True, slots=True)
class DrainCapture:
    legacy_execution_id: str
    creator_id: str
    creator_instance_id: str
    captured_source_generation: int
    legacy_execution_fence: str
    authority_kind: str
    adapter_version: int
    adapter_registry_digest: str
    durable_control_locator: Mapping[str, object]
    can_query: bool
    can_cancel: bool
    can_respond_approval: bool

    def __post_init__(self) -> None:
        locator = dict(self.durable_control_locator)
        if set(locator) != {"adapter_version", "creator_id", "locator_id"}:
            raise ValueError("durable_control_locator has invalid fields")
        if locator["adapter_version"] != self.adapter_version:
            raise ValueError("locator adapter_version mismatch")
        if locator["creator_id"] != self.creator_id:
            raise ValueError("locator creator_id mismatch")
        object.__setattr__(self, "durable_control_locator", MappingProxyType(locator))

    def canonical_value(self) -> dict[str, object]:
        return {
            "legacy_execution_id": self.legacy_execution_id,
            "creator_id": self.creator_id,
            "creator_instance_id": self.creator_instance_id,
            "captured_source_generation": self.captured_source_generation,
            "legacy_execution_fence": self.legacy_execution_fence,
            "authority_kind": self.authority_kind,
            "adapter_version": self.adapter_version,
            "adapter_registry_digest": self.adapter_registry_digest,
            "durable_control_locator": dict(self.durable_control_locator),
            "can_query": self.can_query,
            "can_cancel": self.can_cancel,
            "can_respond_approval": self.can_respond_approval,
        }


@dataclass(frozen=True, slots=True)
class OwnerHandoff:
    runtime_domain_id: str
    handoff_id: str
    candidate_owner_instance_id: str
    state: str
    expires_at: str
    revision: int


@dataclass(frozen=True, slots=True)
class LegacyDrainState:
    runtime_domain_id: str
    target_adoption_generation: int
    legacy_execution_id: str
    state: str
    terminal_state: str | None
    terminal_identity: str | None
    terminal_revision: int | None
    completion_reconciled_at: str | None
    transcript_receipt: str | None
    push_receipt: str | None
    retirement_disposition: str | None
    revision: int


def _handoff(row) -> OwnerHandoff:
    return OwnerHandoff(
        runtime_domain_id=row["runtime_domain_id"],
        handoff_id=row["handoff_id"],
        candidate_owner_instance_id=row["candidate_owner_instance_id"],
        state=row["state"],
        expires_at=row["expires_at"],
        revision=int(row["revision"]),
    )


def _drain_state(row) -> LegacyDrainState:
    return LegacyDrainState(
        runtime_domain_id=row["runtime_domain_id"],
        target_adoption_generation=int(row["target_adoption_generation"]),
        legacy_execution_id=row["legacy_execution_id"],
        state=row["state"],
        terminal_state=row["terminal_state"],
        terminal_identity=row["terminal_identity"],
        terminal_revision=row["terminal_revision"],
        completion_reconciled_at=row["completion_reconciled_at"],
        transcript_receipt=row["transcript_receipt"],
        push_receipt=row["push_receipt"],
        retirement_disposition=row["retirement_disposition"],
        revision=int(row["revision"]),
    )


def _state(row) -> DomainState:
    return DomainState(
        runtime_domain_id=row["runtime_domain_id"],
        mode=AdoptionMode(row["mode"]),
        transition_phase=TransitionPhase(row["transition_phase"]),
        adoption_generation=int(row["adoption_generation"]),
        contract_digest=row["contract_digest"],
        registry_digest=row["registry_digest"],
        owner_instance_id=row["owner_instance_id"],
        runtime_epoch=int(row["runtime_epoch"]),
        owner_lease_expires_at=row["owner_lease_expires_at"],
        owner_revision=int(row["owner_revision"]),
        legacy_source_generation=row["legacy_source_generation"],
        legacy_capture_digest=row["legacy_capture_digest"],
        promotion_blocker_count=int(row["promotion_blocker_count"]),
        revision=int(row["revision"]),
        updated_at=row["updated_at"],
    )


def _expected_values(expected: DomainState) -> tuple[object, ...]:
    return (
        expected.runtime_domain_id,
        expected.mode.value,
        expected.transition_phase.value,
        expected.adoption_generation,
        expected.contract_digest,
        expected.registry_digest,
        expected.owner_instance_id,
        expected.runtime_epoch,
        expected.owner_revision,
        expected.promotion_blocker_count,
        expected.revision,
    )


_EXPECTED_SQL = """
 runtime_domain_id=? AND mode=? AND transition_phase=?
 AND adoption_generation=? AND contract_digest=? AND registry_digest=?
 AND owner_instance_id IS ? AND runtime_epoch=? AND owner_revision=?
 AND promotion_blocker_count=? AND revision=?
"""


class AdoptionCoordinator:
    """Single-transaction adoption coordinator over the authoritative SessionDB."""

    def __init__(self, repository: CoreExecutionRepository) -> None:
        if type(repository) is not CoreExecutionRepository:
            raise TypeError("repository must be an exact CoreExecutionRepository")
        self._repository = repository
        self._db = repository._db

    def get_domain(self, runtime_domain_id: str) -> DomainState:
        with self._db._lock:
            row = self._db._conn.execute(
                "SELECT * FROM core_adoption_domains WHERE runtime_domain_id=?",
                (runtime_domain_id,),
            ).fetchone()
        if row is None:
            raise AdoptionConflict("adoption domain not found")
        return _state(row)

    def initialize_domain(
        self,
        runtime_domain_id: str,
        *,
        mode: AdoptionMode,
        contract_digest: str,
        registry_digest: str,
    ) -> DomainState:
        if type(mode) is not AdoptionMode:
            raise TypeError("mode must be an exact AdoptionMode")

        def write(conn):
            now = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')"
            ).fetchone()[0]
            conn.execute(
                "INSERT OR IGNORE INTO core_adoption_domains "
                "(runtime_domain_id,mode,transition_phase,adoption_generation,"
                "contract_digest,registry_digest,updated_at) VALUES (?,?,?,?,?,?,?)",
                (
                    runtime_domain_id,
                    mode.value,
                    TransitionPhase.STABLE.value,
                    1,
                    contract_digest,
                    registry_digest,
                    now,
                ),
            )
            row = conn.execute(
                "SELECT * FROM core_adoption_domains WHERE runtime_domain_id=?",
                (runtime_domain_id,),
            ).fetchone()
            if (
                row["mode"] != mode.value
                or row["contract_digest"] != contract_digest
                or row["registry_digest"] != registry_digest
            ):
                raise AdoptionConflict("domain initialization conflicts with durable truth")
            return _state(row)

        return self._db._execute_write(write)

    def acquire_owner(
        self,
        runtime_domain_id: str,
        *,
        candidate_owner_instance_id: str,
        reason: AcquisitionReason,
        expected: DomainState,
    ) -> OwnerBinding:
        if type(reason) is not AcquisitionReason:
            raise TypeError("reason must be an exact AcquisitionReason")

        def write(conn):
            row = conn.execute(
                "SELECT *, owner_lease_expires_at <= strftime('%Y-%m-%dT%H:%M:%fZ','now') "
                "AS lease_expired FROM core_adoption_domains WHERE runtime_domain_id=?",
                (runtime_domain_id,),
            ).fetchone()
            if row is None or _state(row) != expected:
                raise AdoptionConflict("owner expected-current tuple changed")
            permitted = reason is AcquisitionReason.BOOTSTRAP and row["owner_instance_id"] is None
            if reason is AcquisitionReason.EXPIRED_TAKEOVER:
                permitted = row["owner_instance_id"] is not None and bool(row["lease_expired"])
            if reason is AcquisitionReason.EXPLICIT_HANDOFF:
                handoff = conn.execute(
                    "SELECT * FROM core_owner_handoffs WHERE runtime_domain_id=? "
                    "AND state='pending' AND candidate_owner_instance_id=? "
                    "AND current_owner_instance_id=? AND current_runtime_epoch=? "
                    "AND current_owner_revision=? "
                    "AND expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now')",
                    (
                        runtime_domain_id,
                        candidate_owner_instance_id,
                        row["owner_instance_id"],
                        row["runtime_epoch"],
                        row["owner_revision"],
                    ),
                ).fetchone()
                permitted = handoff is not None
            if not permitted:
                raise AdoptionConflict("owner acquisition predicate failed")
            now, expiry = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now'), "
                f"strftime('%Y-%m-%dT%H:%M:%fZ','now','+{OWNER_LEASE_SECONDS} seconds')"
            ).fetchone()
            changed = conn.execute(
                "UPDATE core_adoption_domains SET owner_instance_id=?, "
                "runtime_epoch=runtime_epoch+1, owner_lease_expires_at=?, "
                "owner_revision=owner_revision+1, revision=revision+1, updated_at=? "
                f"WHERE {_EXPECTED_SQL}",
                (candidate_owner_instance_id, expiry, now, *_expected_values(expected)),
            ).rowcount
            if changed != 1:
                raise AdoptionConflict("owner CAS lost")
            if reason is AcquisitionReason.EXPLICIT_HANDOFF:
                conn.execute(
                    "UPDATE core_owner_handoffs SET state='consumed', consumed_at=? "
                    "WHERE runtime_domain_id=? AND state='pending'",
                    (now, runtime_domain_id),
                )
            return _state(
                conn.execute(
                    "SELECT * FROM core_adoption_domains WHERE runtime_domain_id=?",
                    (runtime_domain_id,),
                ).fetchone()
            )

        result = self._db._execute_write(write)
        self._db.bind_core_authority(result)
        return result

    def release_owner(self, binding: OwnerBinding) -> DomainState:
        def write(conn):
            now = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')"
            ).fetchone()[0]
            changed = conn.execute(
                "UPDATE core_adoption_domains SET owner_instance_id=NULL, "
                "owner_lease_expires_at=NULL, owner_revision=owner_revision+1, "
                "revision=revision+1, updated_at=? WHERE " + _EXPECTED_SQL,
                (now, *_expected_values(binding)),
            ).rowcount
            if changed != 1:
                raise AdoptionConflict("owner release CAS lost")
            return _state(
                conn.execute(
                    "SELECT * FROM core_adoption_domains WHERE runtime_domain_id=?",
                    (binding.runtime_domain_id,),
                ).fetchone()
            )

        result = self._db._execute_write(write)
        self._db.clear_core_authority()
        return result

    def renew_owner(self, binding: OwnerBinding) -> OwnerBinding:
        def write(conn):
            now, expiry = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now'), "
                f"strftime('%Y-%m-%dT%H:%M:%fZ','now','+{OWNER_LEASE_SECONDS} seconds')"
            ).fetchone()
            changed = conn.execute(
                "UPDATE core_adoption_domains SET owner_lease_expires_at=?, "
                "owner_revision=owner_revision+1, revision=revision+1, updated_at=? "
                "WHERE " + _EXPECTED_SQL + " AND owner_lease_expires_at>?",
                (expiry, now, *_expected_values(binding), now),
            ).rowcount
            if changed != 1:
                raise AdoptionConflict("owner renewal fence failed")
            return _state(
                conn.execute(
                    "SELECT * FROM core_adoption_domains WHERE runtime_domain_id=?",
                    (binding.runtime_domain_id,),
                ).fetchone()
            )

        result = self._db._execute_write(
            write,
            max_retries=OWNER_RENEWAL_WRITE_MAX_RETRIES,
        )
        self._db.bind_core_authority(result)
        return result

    def create_handoff(
        self,
        binding: OwnerBinding,
        *,
        handoff_id: str,
        candidate_owner_instance_id: str,
        requested_by_principal_id: str,
        ttl_seconds: int,
    ) -> OwnerHandoff:
        if type(ttl_seconds) is not int or ttl_seconds < 1 or ttl_seconds > 300:
            raise ValueError("ttl_seconds must be between 1 and 300")

        def write(conn):
            row = conn.execute(
                "SELECT * FROM core_adoption_domains WHERE " + _EXPECTED_SQL,
                _expected_values(binding),
            ).fetchone()
            if row is None or binding.owner_instance_id is None:
                raise AdoptionConflict("handoff owner fence failed")
            existing = conn.execute(
                "SELECT * FROM core_owner_handoffs WHERE runtime_domain_id=?",
                (binding.runtime_domain_id,),
            ).fetchone()
            if existing is not None and existing["state"] == "pending":
                raise AdoptionConflict("a handoff is already pending")
            now, expiry = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now'), "
                "strftime('%Y-%m-%dT%H:%M:%fZ','now',?)",
                (f"+{ttl_seconds} seconds",),
            ).fetchone()
            conn.execute(
                "INSERT INTO core_owner_handoffs "
                "(runtime_domain_id,handoff_id,current_owner_instance_id,current_runtime_epoch,"
                "current_owner_revision,candidate_owner_instance_id,requested_by_principal_id,"
                "state,expires_at,created_at,revision) VALUES (?,?,?,?,?,?,?,'pending',?,?,1) "
                "ON CONFLICT(runtime_domain_id) DO UPDATE SET handoff_id=excluded.handoff_id,"
                "current_owner_instance_id=excluded.current_owner_instance_id,"
                "current_runtime_epoch=excluded.current_runtime_epoch,"
                "current_owner_revision=excluded.current_owner_revision,"
                "candidate_owner_instance_id=excluded.candidate_owner_instance_id,"
                "requested_by_principal_id=excluded.requested_by_principal_id,state='pending',"
                "expires_at=excluded.expires_at,created_at=excluded.created_at,consumed_at=NULL,"
                "revision=core_owner_handoffs.revision+1",
                (
                    binding.runtime_domain_id,
                    handoff_id,
                    binding.owner_instance_id,
                    binding.runtime_epoch,
                    binding.owner_revision,
                    candidate_owner_instance_id,
                    requested_by_principal_id,
                    expiry,
                    now,
                ),
            )
            return _handoff(
                conn.execute(
                    "SELECT * FROM core_owner_handoffs WHERE runtime_domain_id=?",
                    (binding.runtime_domain_id,),
                ).fetchone()
            )

        return self._db._execute_write(write)

    def get_handoff(self, runtime_domain_id: str) -> OwnerHandoff:
        with self._db._lock:
            row = self._db._conn.execute(
                "SELECT * FROM core_owner_handoffs WHERE runtime_domain_id=?",
                (runtime_domain_id,),
            ).fetchone()
        if row is None:
            raise AdoptionConflict("handoff not found")
        return _handoff(row)

    def revoke_handoff(self, binding: OwnerBinding, *, handoff_id: str) -> OwnerHandoff:
        def write(conn):
            now = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')"
            ).fetchone()[0]
            if conn.execute(
                "SELECT 1 FROM core_adoption_domains WHERE " + _EXPECTED_SQL,
                _expected_values(binding),
            ).fetchone() is None:
                raise AdoptionConflict("handoff revoke owner fence failed")
            changed = conn.execute(
                "UPDATE core_owner_handoffs SET state='revoked',revision=revision+1 "
                "WHERE runtime_domain_id=? AND handoff_id=? AND state='pending' AND expires_at>?",
                (binding.runtime_domain_id, handoff_id, now),
            ).rowcount
            if changed != 1:
                raise AdoptionConflict("handoff revoke predicate failed")
            return _handoff(conn.execute(
                "SELECT * FROM core_owner_handoffs WHERE runtime_domain_id=?",
                (binding.runtime_domain_id,),
            ).fetchone())

        return self._db._execute_write(write)

    def register_legacy_adapter(
        self,
        *,
        authority_kind: str,
        adapter_version: int,
        creator_id: str,
        registry_digest: str,
    ) -> None:
        def write(conn):
            conn.execute(
                "INSERT OR IGNORE INTO core_legacy_authority_adapters "
                "(authority_kind,adapter_version,creator_id,registry_digest) VALUES (?,?,?,?)",
                (authority_kind, adapter_version, creator_id, registry_digest),
            )

        self._db._execute_write(write)

    def set_legacy_adapter_enabled(
        self,
        *,
        authority_kind: str,
        adapter_version: int,
        creator_id: str,
        registry_digest: str,
        enabled: bool,
    ) -> None:
        if type(enabled) is not bool:
            raise TypeError("enabled must be bool")

        def write(conn):
            if not enabled and conn.execute(
                "SELECT 1 FROM core_legacy_drain_executions WHERE authority_kind=? "
                "AND adapter_version=? AND creator_id=? AND adapter_registry_digest=? "
                "AND state!='retired' LIMIT 1",
                (authority_kind, adapter_version, creator_id, registry_digest),
            ).fetchone() is not None:
                raise AdoptionConflict("adapter is referenced by a non-retired drain")
            changed = conn.execute(
                "UPDATE core_legacy_authority_adapters SET enabled=?,revision=revision+1 "
                "WHERE authority_kind=? AND adapter_version=? AND creator_id=? "
                "AND registry_digest=?",
                (int(enabled), authority_kind, adapter_version, creator_id, registry_digest),
            ).rowcount
            if changed != 1:
                raise AdoptionConflict("legacy adapter not found")

        self._db._execute_write(write)

    def freeze(
        self, binding: OwnerBinding, *, creators: tuple[CreatorManifestRow, ...]
    ) -> DomainState:
        if binding.mode is not AdoptionMode.CORE_SHADOW or binding.transition_phase is not TransitionPhase.STABLE:
            raise AdoptionConflict("freeze requires CORE_SHADOW/stable")
        target = binding.adoption_generation + 1
        required_ack_count = sum(1 for creator in creators if creator.required_ack)

        def write(conn):
            now = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')"
            ).fetchone()[0]
            changed = conn.execute(
                "UPDATE core_adoption_domains SET transition_phase='freezing', "
                "adoption_generation=?, legacy_source_generation=?, legacy_capture_digest=NULL, "
                "promotion_blocker_count=?, revision=revision+1, updated_at=? WHERE "
                + _EXPECTED_SQL,
                (
                    target,
                    binding.adoption_generation,
                    required_ack_count,
                    now,
                    *_expected_values(binding),
                ),
            ).rowcount
            if changed != 1:
                raise AdoptionConflict("freeze CAS lost")
            for creator in creators:
                conn.execute(
                    "INSERT INTO core_adoption_creators "
                    "(runtime_domain_id,adoption_generation,creator_id,creator_kind,"
                    "required_ack,source_ref,registry_digest) VALUES (?,?,?,?,?,?,?)",
                    (
                        binding.runtime_domain_id,
                        target,
                        creator.creator_id,
                        creator.creator_kind,
                        int(creator.required_ack),
                        creator.source_ref,
                        binding.registry_digest,
                    ),
                )
            return _state(
                conn.execute(
                    "SELECT * FROM core_adoption_domains WHERE runtime_domain_id=?",
                    (binding.runtime_domain_id,),
                ).fetchone()
            )

        result = self._db._execute_write(write)
        self._db.bind_core_authority(result)
        return result

    def ack_creator(
        self,
        binding: OwnerBinding,
        *,
        creator_id: str,
        creator_instance_id: str,
        creator_fence: str,
        last_legacy_admission_serial: int,
        drains: tuple[DrainCapture, ...],
    ) -> None:
        if binding.transition_phase is not TransitionPhase.FREEZING:
            raise AdoptionConflict("ACK requires freezing")
        ordered = tuple(sorted(drains, key=lambda item: item.legacy_execution_id))
        digest = canonical_sha256(tuple(item.canonical_value() for item in ordered))

        def write(conn):
            row = conn.execute(
                "SELECT * FROM core_adoption_domains WHERE runtime_domain_id=?",
                (binding.runtime_domain_id,),
            ).fetchone()
            if row is None or _state(row) != binding:
                raise AdoptionConflict("ACK owner/generation changed")
            creator = conn.execute(
                "SELECT * FROM core_adoption_creators WHERE runtime_domain_id=? "
                "AND adoption_generation=? AND creator_id=?",
                (binding.runtime_domain_id, binding.adoption_generation, creator_id),
            ).fetchone()
            if creator is None:
                raise AdoptionConflict("unknown creator")
            existing = conn.execute(
                "SELECT * FROM core_adoption_fence_acks WHERE runtime_domain_id=? "
                "AND target_adoption_generation=? AND creator_id=?",
                (binding.runtime_domain_id, binding.adoption_generation, creator_id),
            ).fetchone()
            values = (
                binding.legacy_source_generation,
                creator_instance_id,
                creator_fence,
                last_legacy_admission_serial,
                digest,
                len(ordered),
            )
            if existing is not None:
                if tuple(existing[key] for key in (
                    "source_adoption_generation","creator_instance_id","creator_fence",
                    "last_legacy_admission_serial","admitted_set_digest","admitted_execution_count"
                )) != values:
                    raise AdoptionConflict("creator ACK conflicts")
                return
            if not bool(creator["required_ack"]):
                raise AdoptionConflict("creator does not require an ACK")
            now = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')"
            ).fetchone()[0]
            for drain in ordered:
                if drain.creator_id != creator_id:
                    raise AdoptionConflict("drain belongs to another creator")
                enabled = conn.execute(
                    "SELECT 1 FROM core_legacy_authority_adapters WHERE authority_kind=? "
                    "AND adapter_version=? AND creator_id=? AND registry_digest=? AND enabled=1",
                    (
                        drain.authority_kind,
                        drain.adapter_version,
                        drain.creator_id,
                        drain.adapter_registry_digest,
                    ),
                ).fetchone()
                if enabled is None:
                    raise AdoptionConflict("legacy adapter is unavailable")
                conn.execute(
                    "INSERT INTO core_legacy_drain_executions "
                    "(runtime_domain_id,target_adoption_generation,legacy_execution_id,creator_id,"
                    "creator_instance_id,captured_source_generation,legacy_execution_fence,"
                    "authority_kind,adapter_version,adapter_registry_digest,durable_control_locator,"
                    "can_query,can_cancel,can_respond_approval,state,revision,captured_at,updated_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?, 'captured',1,?,?)",
                    (
                        binding.runtime_domain_id,
                        binding.adoption_generation,
                        drain.legacy_execution_id,
                        drain.creator_id,
                        drain.creator_instance_id,
                        drain.captured_source_generation,
                        drain.legacy_execution_fence,
                        drain.authority_kind,
                        drain.adapter_version,
                        drain.adapter_registry_digest,
                        canonical_json_bytes(dict(drain.durable_control_locator)).decode("utf-8"),
                        int(drain.can_query),
                        int(drain.can_cancel),
                        int(drain.can_respond_approval),
                        now,
                        now,
                    ),
                )
            conn.execute(
                "INSERT INTO core_adoption_fence_acks "
                "(runtime_domain_id,target_adoption_generation,source_adoption_generation,"
                "creator_id,creator_instance_id,creator_fence,last_legacy_admission_serial,"
                "admitted_set_digest,admitted_execution_count,acknowledged_at,revision) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,1)",
                (
                    binding.runtime_domain_id,
                    binding.adoption_generation,
                    binding.legacy_source_generation,
                    creator_id,
                    creator_instance_id,
                    creator_fence,
                    last_legacy_admission_serial,
                    digest,
                    len(ordered),
                    now,
                ),
            )

        self._db._execute_write(write)

    def capture_complete(self, binding: OwnerBinding) -> DomainState:
        def write(conn):
            row = conn.execute(
                "SELECT * FROM core_adoption_domains WHERE runtime_domain_id=?",
                (binding.runtime_domain_id,),
            ).fetchone()
            if row is None or _state(row) != binding or binding.transition_phase is not TransitionPhase.FREEZING:
                raise AdoptionConflict("capture expected-current tuple changed")
            missing = conn.execute(
                "SELECT 1 FROM core_adoption_creators c WHERE c.runtime_domain_id=? "
                "AND c.adoption_generation=? AND c.required_ack=1 AND NOT EXISTS "
                "(SELECT 1 FROM core_adoption_fence_acks a WHERE a.runtime_domain_id=c.runtime_domain_id "
                "AND a.target_adoption_generation=c.adoption_generation AND a.creator_id=c.creator_id) LIMIT 1",
                (binding.runtime_domain_id, binding.adoption_generation),
            ).fetchone()
            if missing is not None:
                raise AdoptionConflict("required creator ACK is missing")
            acks = conn.execute(
                "SELECT creator_id,admitted_set_digest,admitted_execution_count FROM "
                "core_adoption_fence_acks WHERE runtime_domain_id=? AND target_adoption_generation=? "
                "ORDER BY creator_id",
                (binding.runtime_domain_id, binding.adoption_generation),
            ).fetchall()
            for ack in acks:
                drains = conn.execute(
                    "SELECT * FROM core_legacy_drain_executions WHERE runtime_domain_id=? "
                    "AND target_adoption_generation=? AND creator_id=? "
                    "ORDER BY legacy_execution_id",
                    (binding.runtime_domain_id, binding.adoption_generation, ack["creator_id"]),
                ).fetchall()
                if len(drains) != ack["admitted_execution_count"]:
                    raise AdoptionConflict("ACK drain count changed")
                canonical_drains = []
                for drain in drains:
                    if (
                        drain["captured_source_generation"] > binding.legacy_source_generation
                        or drain["adapter_registry_digest"] != binding.registry_digest
                    ):
                        raise AdoptionConflict("drain source generation or registry changed")
                    enabled = conn.execute(
                        "SELECT 1 FROM core_legacy_authority_adapters WHERE authority_kind=? "
                        "AND adapter_version=? AND creator_id=? AND registry_digest=? AND enabled=1",
                        (
                            drain["authority_kind"],
                            drain["adapter_version"],
                            drain["creator_id"],
                            drain["adapter_registry_digest"],
                        ),
                    ).fetchone()
                    if enabled is None:
                        raise AdoptionConflict("drain adapter is no longer enabled")
                    canonical_drains.append(
                        {
                            "legacy_execution_id": drain["legacy_execution_id"],
                            "creator_id": drain["creator_id"],
                            "creator_instance_id": drain["creator_instance_id"],
                            "captured_source_generation": drain["captured_source_generation"],
                            "legacy_execution_fence": drain["legacy_execution_fence"],
                            "authority_kind": drain["authority_kind"],
                            "adapter_version": drain["adapter_version"],
                            "adapter_registry_digest": drain["adapter_registry_digest"],
                            "durable_control_locator": json.loads(drain["durable_control_locator"]),
                            "can_query": bool(drain["can_query"]),
                            "can_cancel": bool(drain["can_cancel"]),
                            "can_respond_approval": bool(drain["can_respond_approval"]),
                        }
                    )
                if canonical_sha256(tuple(canonical_drains)) != ack["admitted_set_digest"]:
                    raise AdoptionConflict("ACK drain digest changed")
            capture_digest = canonical_sha256(
                tuple((ack["creator_id"], ack["admitted_set_digest"], ack["admitted_execution_count"]) for ack in acks)
            )
            now = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')"
            ).fetchone()[0]
            changed = conn.execute(
                "UPDATE core_adoption_domains SET transition_phase='draining', "
                "legacy_capture_digest=?, promotion_blocker_count=0, "
                "revision=revision+1, updated_at=? WHERE " + _EXPECTED_SQL,
                (capture_digest, now, *_expected_values(binding)),
            ).rowcount
            if changed != 1:
                raise AdoptionConflict("capture CAS lost")
            return _state(conn.execute(
                "SELECT * FROM core_adoption_domains WHERE runtime_domain_id=?",
                (binding.runtime_domain_id,),
            ).fetchone())

        result = self._db._execute_write(write)
        self._db.bind_core_authority(result)
        return result

    def return_to_shadow(self, binding: OwnerBinding, *, reason: str) -> DomainState:
        """Abort an unpromoted retirement window without reopening an old generation.

        Creator ACK and drain rows remain as immutable audit evidence.  A later
        freeze advances to another generation, so a fenced creator can never
        resume admission under the source or aborted target generation.
        """

        if (
            binding.mode is not AdoptionMode.CORE_SHADOW
            or binding.transition_phase not in {TransitionPhase.FREEZING, TransitionPhase.DRAINING}
            or type(reason) is not str
            or not reason
            or len(reason) > 256
        ):
            raise AdoptionConflict("return to shadow predicates failed")

        def write(conn):
            now = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')"
            ).fetchone()[0]
            changed = conn.execute(
                "UPDATE core_adoption_domains SET transition_phase='stable', "
                "legacy_source_generation=NULL, legacy_capture_digest=NULL, "
                "promotion_blocker_count=0, revision=revision+1, updated_at=? WHERE "
                + _EXPECTED_SQL,
                (now, *_expected_values(binding)),
            ).rowcount
            if changed != 1:
                raise AdoptionConflict("return to shadow CAS lost")
            return _state(
                conn.execute(
                    "SELECT * FROM core_adoption_domains WHERE runtime_domain_id=?",
                    (binding.runtime_domain_id,),
                ).fetchone()
            )

        result = self._db._execute_write(write)
        self._db.bind_core_authority(result)
        return result

    def promote(self, binding: OwnerBinding) -> DomainState:
        if (
            binding.mode is not AdoptionMode.CORE_SHADOW
            or binding.transition_phase is not TransitionPhase.DRAINING
            or binding.legacy_capture_digest is None
            or binding.promotion_blocker_count != 0
        ):
            raise AdoptionConflict("promotion predicates failed")

        def write(conn):
            open_mismatch = conn.execute(
                "SELECT 1 FROM core_shadow_mismatches m JOIN core_shadow_executions s "
                "ON s.correlation_id=m.correlation_id WHERE s.runtime_domain_id=? "
                "AND m.mismatch_state='open' LIMIT 1",
                (binding.runtime_domain_id,),
            ).fetchone()
            if open_mismatch is not None:
                raise AdoptionConflict("open shadow mismatch blocks promotion")
            now = conn.execute(
                "SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')"
            ).fetchone()[0]
            changed = conn.execute(
                "UPDATE core_adoption_domains SET mode='CORE_AUTHORITY', transition_phase='stable', "
                "revision=revision+1, updated_at=? WHERE " + _EXPECTED_SQL,
                (now, *_expected_values(binding)),
            ).rowcount
            if changed != 1:
                raise AdoptionConflict("promotion CAS lost")
            return _state(conn.execute(
                "SELECT * FROM core_adoption_domains WHERE runtime_domain_id=?",
                (binding.runtime_domain_id,),
            ).fetchone())

        result = self._db._execute_write(write)
        self._db.bind_core_authority(result)
        return result

    def _get_drain_for_update(self, conn, binding, legacy_execution_id: str):
        if conn.execute(
            "SELECT 1 FROM core_adoption_domains WHERE " + _EXPECTED_SQL,
            _expected_values(binding),
        ).fetchone() is None:
            raise AdoptionConflict("legacy drain owner fence failed")
        row = conn.execute(
            "SELECT * FROM core_legacy_drain_executions WHERE runtime_domain_id=? "
            "AND target_adoption_generation=? AND legacy_execution_id=?",
            (binding.runtime_domain_id, binding.adoption_generation, legacy_execution_id),
        ).fetchone()
        if row is None:
            raise AdoptionConflict("legacy drain not found")
        return row

    def record_legacy_terminal(
        self,
        binding: OwnerBinding,
        *,
        legacy_execution_id: str,
        expected_revision: int,
        terminal_state: str,
        terminal_identity: str,
        terminal_revision: int,
    ) -> LegacyDrainState:
        def write(conn):
            row = self._get_drain_for_update(conn, binding, legacy_execution_id)
            identity = (terminal_state, terminal_identity, terminal_revision)
            durable = (row["terminal_state"], row["terminal_identity"], row["terminal_revision"])
            if row["terminal_identity"] is not None:
                if durable != identity:
                    raise AdoptionConflict("legacy terminal identity conflicts")
                return _drain_state(row)
            if int(row["revision"]) != expected_revision or row["state"] == "retired":
                raise AdoptionConflict("legacy terminal revision conflicts")
            now = conn.execute("SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')").fetchone()[0]
            conn.execute(
                "UPDATE core_legacy_drain_executions SET state='terminal_unreconciled',"
                "terminal_state=?,terminal_identity=?,terminal_revision=?,revision=revision+1,"
                "updated_at=? WHERE runtime_domain_id=? AND target_adoption_generation=? "
                "AND legacy_execution_id=? AND revision=?",
                (terminal_state, terminal_identity, terminal_revision, now,
                 binding.runtime_domain_id, binding.adoption_generation,
                 legacy_execution_id, expected_revision),
            )
            return _drain_state(self._get_drain_for_update(conn, binding, legacy_execution_id))

        return self._db._execute_write(write)

    def record_legacy_reconciliation(
        self,
        binding: OwnerBinding,
        *,
        legacy_execution_id: str,
        expected_revision: int,
        transcript_receipt: str,
        push_receipt: str,
    ) -> LegacyDrainState:
        def write(conn):
            row = self._get_drain_for_update(conn, binding, legacy_execution_id)
            if row["state"] != "terminal_unreconciled" or int(row["revision"]) != expected_revision:
                raise AdoptionConflict("legacy reconciliation predicate failed")
            now = conn.execute("SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')").fetchone()[0]
            conn.execute(
                "UPDATE core_legacy_drain_executions SET state='terminal_reconciled',"
                "completion_reconciled_at=?,transcript_receipt=?,push_receipt=?,"
                "revision=revision+1,updated_at=? WHERE runtime_domain_id=? "
                "AND target_adoption_generation=? AND legacy_execution_id=? AND revision=?",
                (now, transcript_receipt, push_receipt, now, binding.runtime_domain_id,
                 binding.adoption_generation, legacy_execution_id, expected_revision),
            )
            return _drain_state(self._get_drain_for_update(conn, binding, legacy_execution_id))

        return self._db._execute_write(write)

    def retire_legacy_execution(
        self,
        binding: OwnerBinding,
        *,
        legacy_execution_id: str,
        expected_revision: int,
        disposition: str,
    ) -> LegacyDrainState:
        def write(conn):
            row = self._get_drain_for_update(conn, binding, legacy_execution_id)
            if (
                row["state"] != "terminal_reconciled"
                or int(row["revision"]) != expected_revision
                or row["terminal_identity"] is None
                or row["completion_reconciled_at"] is None
                or row["transcript_receipt"] is None
                or row["push_receipt"] is None
            ):
                raise AdoptionConflict("legacy retirement receipts are incomplete")
            now = conn.execute("SELECT strftime('%Y-%m-%dT%H:%M:%fZ','now')").fetchone()[0]
            conn.execute(
                "UPDATE core_legacy_drain_executions SET state='retired',"
                "retirement_disposition=?,retired_at=?,revision=revision+1,updated_at=? "
                "WHERE runtime_domain_id=? AND target_adoption_generation=? "
                "AND legacy_execution_id=? AND revision=?",
                (disposition, now, now, binding.runtime_domain_id,
                 binding.adoption_generation, legacy_execution_id, expected_revision),
            )
            return _drain_state(self._get_drain_for_update(conn, binding, legacy_execution_id))

        return self._db._execute_write(write)

    def list_non_retired_drains(self, runtime_domain_id: str) -> tuple[DrainCapture, ...]:
        with self._db._lock:
            rows = self._db._conn.execute(
                "SELECT * FROM core_legacy_drain_executions WHERE runtime_domain_id=? "
                "AND state!='retired' ORDER BY legacy_execution_id",
                (runtime_domain_id,),
            ).fetchall()
        return tuple(
            DrainCapture(
                legacy_execution_id=row["legacy_execution_id"],
                creator_id=row["creator_id"],
                creator_instance_id=row["creator_instance_id"],
                captured_source_generation=row["captured_source_generation"],
                legacy_execution_fence=row["legacy_execution_fence"],
                authority_kind=row["authority_kind"],
                adapter_version=row["adapter_version"],
                adapter_registry_digest=row["adapter_registry_digest"],
                durable_control_locator=json.loads(row["durable_control_locator"]),
                can_query=bool(row["can_query"]),
                can_cancel=bool(row["can_cancel"]),
                can_respond_approval=bool(row["can_respond_approval"]),
            )
            for row in rows
        )
