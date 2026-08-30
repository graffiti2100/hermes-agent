"""Canonical JSON freezing shared by public Core contracts."""

from __future__ import annotations

from types import MappingProxyType
from typing import Any
import unicodedata


MAX_INT64 = 9_223_372_036_854_775_807
MIN_INT64 = -9_223_372_036_854_775_808


def validate_unicode(value: str, label: str) -> None:
    for char in value:
        code = ord(char)
        if (
            0xD800 <= code <= 0xDFFF
            or 0xFDD0 <= code <= 0xFDEF
            or (code & 0xFFFF) in (0xFFFE, 0xFFFF)
        ):
            raise ValueError(f"{label} contains a forbidden Unicode scalar")


def freeze_json(value: Any) -> Any:
    """Validate and recursively freeze a canonical JSON value."""
    if value is None or type(value) is bool:
        return value
    if type(value) is int:
        if not MIN_INT64 <= value <= MAX_INT64:
            raise ValueError("integer is outside signed 64-bit range")
        return value
    if type(value) is str:
        normalized = unicodedata.normalize("NFC", value)
        validate_unicode(normalized, "string")
        return normalized
    if type(value) in (tuple, list):
        return tuple(freeze_json(item) for item in value)
    if type(value) is dict or type(value) is MappingProxyType:
        result: dict[str, Any] = {}
        for key, item in value.items():
            if type(key) is not str:
                raise ValueError("canonical object keys must be strings")
            normalized = unicodedata.normalize("NFC", key)
            validate_unicode(normalized, "object key")
            if normalized in result:
                raise ValueError("object keys collide after NFC normalization")
            result[normalized] = freeze_json(item)
        return MappingProxyType(result)
    raise ValueError(f"unsupported canonical JSON value: {type(value).__name__}")
