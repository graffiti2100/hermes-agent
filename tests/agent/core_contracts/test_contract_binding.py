from pathlib import Path

from agent.core_contracts.contract_binding import (
    CONTRACT_AUTHORITY_EVIDENCE_COMMIT,
    CONTRACT_CORPUS_MANIFEST_SHA256,
    CONTRACT_DIGEST,
    CONTRACT_VERSION,
    CORE_CONTRACT_BINDING_V1,
)


ROOT = Path(__file__).resolve().parents[3]
STALE_CONTRACT_DIGEST = (
    "a7601130ef348b09c29fa42f78edbf8e"
    "a99bf28b843cf2d52a1d748c590482b7"
)
RUNTIME_BINDING_PATHS = (
    "agent/core_runtime/compression.py",
    "agent/core_runtime/delegation.py",
    "agent/core_runtime/detached.py",
    "agent/core_runtime/managed_root.py",
)


def test_contract_binding_matches_accepted_r15_authority():
    assert CONTRACT_VERSION == "1"
    assert CONTRACT_DIGEST == (
        "8f4720e562ab72eaf9e4c6a4678a871c4dc979d52a7f720e35b86b10c4541612"
    )
    assert CONTRACT_AUTHORITY_EVIDENCE_COMMIT == (
        "357df5149b3ef797d7aee4f31bf3fa0e6973c489"
    )
    assert CONTRACT_CORPUS_MANIFEST_SHA256 == (
        "5a966e656d1bd4e7829b9fc77659fe3da505bd62dff8019a96f419f85eaf2796"
    )
    assert CORE_CONTRACT_BINDING_V1.contract_digest == CONTRACT_DIGEST


def test_runtime_adapters_import_binding_without_stale_literal():
    for relative_path in RUNTIME_BINDING_PATHS:
        source = (ROOT / relative_path).read_text(encoding="utf-8")
        assert "agent.core_contracts.contract_binding import CONTRACT_DIGEST" in source
        assert STALE_CONTRACT_DIGEST not in source
