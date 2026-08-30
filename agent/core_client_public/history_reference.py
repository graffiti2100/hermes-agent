"""Deterministic durable-history references for managed surface admission."""

from __future__ import annotations

from collections.abc import Mapping

from .encoding import canonical_sha256


def normalized_durable_history(history: object) -> list[dict[str, object]]:
    """Copy model history while excluding local-only storage timestamps."""
    normalized: list[dict[str, object]] = []
    for item in history or ():
        if not isinstance(item, Mapping):
            continue
        copied = dict(item)
        copied.pop("timestamp", None)
        normalized.append(copied)
    return normalized


def durable_history_descriptor(history: object) -> dict[str, object]:
    """Return the exact count and digest a Core worker must verify."""
    normalized = normalized_durable_history(history)
    return {
        "history_count": len(normalized),
        "history_digest": canonical_sha256(normalized),
    }
