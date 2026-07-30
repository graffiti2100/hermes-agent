from dataclasses import FrozenInstanceError, dataclass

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
