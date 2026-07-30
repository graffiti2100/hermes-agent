from dataclasses import FrozenInstanceError, dataclass, make_dataclass
from enum import Enum

import pytest

from agent.core_contracts.errors import ContractConflict, ContractError
from agent.core_contracts.identity import (
    AgentGeneration,
    ChildInvocationId,
    ChildTerminalKey,
    CommandKey,
    ContinuationKey,
    ContinuationKind,
    ExecutionAttemptId,
    ExecutionFence,
    ExecutionId,
    OwnerGeneration,
    PayloadDisposition,
    RequestId,
    RuntimeDomainId,
    RuntimeEpoch,
    CanonicalContract,
    assert_payload_compatible,
    canonical_json_bytes,
    sha256_fingerprint,
)


@pytest.mark.parametrize("value", ["", " ", "\tvalue", "value\n", "a\x00b"])
def test_identity_rejects_empty_or_non_normalized_values(value):
    with pytest.raises(ContractError):
        RuntimeDomainId(value)


def test_identity_is_immutable():
    identity = RequestId("request-1")
    with pytest.raises(FrozenInstanceError):
        identity.value = "request-2"


def test_child_terminal_key_contains_only_stable_logical_identity():
    key = ChildTerminalKey(
        parent_execution_id=ExecutionId("parent-1"),
        child_invocation_id=ChildInvocationId("child-1"),
    )

    assert tuple(type(component).__name__ for component in key.components()) == (
        "ExecutionId",
        "ChildInvocationId",
    )
    assert set(key.__dataclass_fields__) == {
        "parent_execution_id",
        "child_invocation_id",
    }


def test_fences_cannot_be_passed_as_child_logical_key_fields():
    with pytest.raises(TypeError):
        ChildTerminalKey(
            parent_execution_id=ExecutionId("parent-1"),
            child_invocation_id=ChildInvocationId("child-1"),
            runtime_epoch=RuntimeEpoch(1),
        )


def test_same_child_across_different_fences_has_same_keys():
    terminal = ChildTerminalKey(ExecutionId("parent-1"), ChildInvocationId("child-1"))
    continuation = ContinuationKey(
        ExecutionId("parent-1"),
        ChildInvocationId("child-1"),
        ContinuationKind.CHILD_TERMINAL,
    )
    first_fence = ExecutionFence(
        ExecutionAttemptId("attempt-1"),
        RuntimeEpoch(1),
        OwnerGeneration(1),
        AgentGeneration(1),
    )
    second_fence = ExecutionFence(
        ExecutionAttemptId("attempt-2"),
        RuntimeEpoch(2),
        OwnerGeneration(2),
        AgentGeneration(2),
    )

    assert first_fence != second_fence
    assert terminal == ChildTerminalKey(
        ExecutionId("parent-1"), ChildInvocationId("child-1")
    )
    assert continuation == ContinuationKey(
        ExecutionId("parent-1"),
        ChildInvocationId("child-1"),
        ContinuationKind.CHILD_TERMINAL,
    )


def test_same_logical_key_with_different_payload_conflicts():
    key = CommandKey(RuntimeDomainId("domain-1"), RequestId("request-1"))
    first = sha256_fingerprint(key)
    second = "0" * 64

    assert (
        assert_payload_compatible(key, first, first)
        is PayloadDisposition.EXACT_DUPLICATE
    )
    with pytest.raises(ContractConflict):
        assert_payload_compatible(key, first, second)


def test_canonical_json_and_fingerprint_are_deterministic_utf8():
    key = ContinuationKey(
        ExecutionId("父執行"),
        ChildInvocationId("child-1"),
        ContinuationKind.CHILD_TERMINAL,
    )

    expected = (
        '{"child_invocation_id":"child-1",'
        '"continuation_kind":"child_terminal",'
        '"parent_execution_id":"父執行"}'
    ).encode()
    assert canonical_json_bytes(key) == expected
    assert canonical_json_bytes(key) == canonical_json_bytes(key)
    assert sha256_fingerprint(key) == sha256_fingerprint(key)


@dataclass(frozen=True)
class _MutableFieldContract:
    values: list[str]


@dataclass(frozen=True)
class _SecretFieldContract:
    raw_token: str


@dataclass(frozen=True)
class _UnapprovedContract:
    label: str


@dataclass(frozen=True)
class _SelfAdmittedContract(CanonicalContract):
    authorization_header: str


class _StatefulTuple(tuple):
    def __new__(cls, values):
        instance = super().__new__(cls, values)
        instance.reverse_next = False
        return instance

    def __iter__(self):
        self.reverse_next = not self.reverse_next
        values = tuple.__iter__(self)
        if self.reverse_next:
            return values
        return reversed(tuple(values))


class _StringSubclass(str):
    pass


class _IntegerSubclass(int):
    pass


class _UnapprovedEnum(str, Enum):
    VALUE = "value"


class _DerivedRuntimeDomainId(RuntimeDomainId):
    pass


@pytest.mark.parametrize(
    "value",
    [
        {"mutable": "mapping"},
        ["mutable"],
        _MutableFieldContract(["mutable"]),
        _SecretFieldContract("secret"),
        lambda: None,
        float("nan"),
        float("inf"),
    ],
)
def test_canonical_encoding_rejects_mutable_secret_live_or_float_values(value):
    with pytest.raises(ContractError):
        canonical_json_bytes(value)


@pytest.mark.parametrize(
    "factory",
    [
        lambda: ExecutionFence("attempt", 1, 1, 1),
        lambda: ExecutionFence(
            RequestId("attempt"),
            RuntimeEpoch(1),
            OwnerGeneration(1),
            AgentGeneration(1),
        ),
        lambda: CommandKey("domain", "request"),
        lambda: CommandKey(RequestId("request"), RuntimeDomainId("domain")),
        lambda: CommandKey(
            _DerivedRuntimeDomainId("domain"), RequestId("request")
        ),
        lambda: ChildTerminalKey("parent", "child"),
        lambda: ChildTerminalKey(
            ChildInvocationId("child"), ExecutionId("parent")
        ),
        lambda: ContinuationKey(
            ExecutionId("parent"),
            ChildInvocationId("child"),
            "child_terminal",
        ),
    ],
)
def test_composite_identities_and_fences_require_exact_nested_types(factory):
    with pytest.raises(ContractError):
        factory()


@pytest.mark.parametrize(
    "field_name",
    [
        "access_token",
        "refresh_token",
        "bearer_token",
        "auth_token",
        "client_secret",
        "secret_key",
        "credential_value",
        "raw_credential",
        "private_key",
        "api_key",
    ],
)
def test_canonical_encoding_rejects_delimited_secret_field_names(field_name):
    contract_type = make_dataclass(
        "SecretProbe",
        [(field_name, str)],
        frozen=True,
    )
    with pytest.raises(ContractError, match="secret-like field"):
        canonical_json_bytes(contract_type("SECRET"))


def test_canonical_encoding_rejects_unapproved_frozen_dataclass():
    with pytest.raises(ContractError, match="approved canonical contract"):
        canonical_json_bytes(_UnapprovedContract("not-approved"))


@pytest.mark.parametrize(
    "value",
    [
        _SelfAdmittedContract("Bearer SECRET"),
        _StatefulTuple((1, 2)),
        _StringSubclass("value"),
        _IntegerSubclass(1),
        _UnapprovedEnum.VALUE,
    ],
)
def test_canonical_encoding_rejects_unregistered_and_builtin_subclass_values(value):
    with pytest.raises(ContractError):
        canonical_json_bytes(value)


def test_payload_compatibility_requires_a_typed_logical_key():
    with pytest.raises(ContractError):
        assert_payload_compatible("raw-key", "a" * 64, "a" * 64)
