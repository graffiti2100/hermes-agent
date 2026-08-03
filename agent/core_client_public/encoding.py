"""V1 canonical JSON decoding, encoding, and SHA-256 fingerprints."""

from __future__ import annotations

from dataclasses import fields, is_dataclass
from enum import Enum
import hashlib
import json
from types import MappingProxyType
from typing import Any, Mapping
import unicodedata

from .types import MAX_INT64, MIN_INT64, freeze_json


def canonical_json_bytes(value: Any) -> bytes:
    """Encode a public DTO or canonical JSON value as exact V1 UTF-8 bytes."""
    normalized = _wire_value(value)
    try:
        text = json.dumps(
            normalized,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
            sort_keys=True,
        )
        return text.encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise ValueError("value cannot be encoded as V1 canonical JSON") from exc


def canonical_sha256(value: Any) -> str:
    return hashlib.sha256(canonical_json_bytes(value)).hexdigest()


def decode_canonical_json(payload: bytes) -> Any:
    """Strictly decode UTF-8 V1 JSON and return recursively frozen values."""
    if type(payload) is not bytes:
        raise ValueError("payload must be bytes")
    if payload.startswith(b"\xef\xbb\xbf"):
        raise ValueError("UTF-8 BOM is forbidden")
    try:
        text = payload.decode("utf-8", errors="strict")
        raw = json.loads(
            text,
            object_pairs_hook=_unique_object,
            parse_float=_reject_float,
            parse_constant=_reject_float,
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("payload is not strict V1 JSON") from exc
    frozen = freeze_json(raw)
    if canonical_json_bytes(frozen) != payload:
        raise ValueError("payload is not canonical V1 JSON")
    return frozen


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    normalized_seen: set[str] = set()
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate object key")
        normalized = unicodedata.normalize("NFC", key)
        if normalized in normalized_seen:
            raise ValueError("object keys collide after NFC normalization")
        normalized_seen.add(normalized)
        result[key] = value
    return result


def _reject_float(value: str) -> Any:
    raise ValueError(f"floating-point JSON is forbidden: {value}")


def _wire_value(value: Any) -> Any:
    value_type = type(value)
    if value is None or value_type is bool:
        return value
    if value_type is int:
        if not MIN_INT64 <= value <= MAX_INT64:
            raise ValueError("integer is outside signed 64-bit range")
        return value
    if value_type is str:
        normalized = freeze_json(value)
        return normalized
    if isinstance(value, Enum):
        return _wire_value(value.value)
    if is_dataclass(value) and not isinstance(value, type):
        return {field.name: _wire_value(getattr(value, field.name)) for field in fields(value)}
    if value_type in (tuple, list):
        return [_wire_value(item) for item in value]
    if value_type in (dict, MappingProxyType):
        result: dict[str, Any] = {}
        for key, item in value.items():
            if type(key) is not str:
                raise ValueError("canonical object keys must be strings")
            normalized = unicodedata.normalize("NFC", key)
            if normalized in result:
                raise ValueError("object keys collide after NFC normalization")
            result[normalized] = _wire_value(item)
        return result
    if isinstance(value, Mapping):
        raise ValueError("only exact immutable/public mappings are supported")
    raise ValueError(f"unsupported canonical value: {value_type.__name__}")
