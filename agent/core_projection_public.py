"""Opt-in projection event extension; intentionally outside Core V1 digest DTOs."""

from __future__ import annotations

from dataclasses import dataclass, fields
from enum import Enum
from typing import Any, Mapping, TypeVar

from agent.core_client_public.types import freeze_json


PROJECTION_PROTOCOL_VERSION = "projection_events_v1"


class ProjectionEventKindV1(str, Enum):
    TEXT_DELTA = "projection.text_delta"
    TOOL_STARTED = "projection.tool_started"
    TOOL_COMPLETED = "projection.tool_completed"
    TOOL_FAILED = "projection.tool_failed"
    TRUNCATED = "projection.truncated"


@dataclass(frozen=True, slots=True)
class ProjectionCapabilitiesV1:
    protocol_version: str
    max_page_size: int
    max_text_bytes: int
    max_events_per_execution: int
    max_bytes_per_execution: int

    def __post_init__(self) -> None:
        if self.protocol_version != PROJECTION_PROTOCOL_VERSION:
            raise ValueError("unsupported projection protocol")
        for name in (
            "max_page_size",
            "max_text_bytes",
            "max_events_per_execution",
            "max_bytes_per_execution",
        ):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be positive")


@dataclass(frozen=True, slots=True)
class ProjectionEventQueryV1:
    execution_id: str
    since_sequence: int
    limit: int

    def __post_init__(self) -> None:
        if type(self.execution_id) is not str or not self.execution_id:
            raise ValueError("execution_id is required")
        if type(self.since_sequence) is not int or self.since_sequence < 0:
            raise ValueError("since_sequence must be non-negative")
        if type(self.limit) is not int or not 1 <= self.limit <= 100:
            raise ValueError("limit must be between 1 and 100")


@dataclass(frozen=True, slots=True)
class ProjectionExecutionEventV1:
    event_id: str
    execution_id: str
    sequence: int
    execution_revision: int
    kind: ProjectionEventKindV1
    created_at: str
    public_data: Mapping[str, Any]

    def __post_init__(self) -> None:
        if not self.event_id or not self.execution_id:
            raise ValueError("projection event identities are required")
        if type(self.sequence) is not int or self.sequence < 1:
            raise ValueError("sequence must be positive")
        if type(self.execution_revision) is not int or self.execution_revision < 1:
            raise ValueError("execution_revision must be positive")
        object.__setattr__(self, "kind", ProjectionEventKindV1(self.kind))
        data = freeze_json(self.public_data)
        expected = {
            ProjectionEventKindV1.TEXT_DELTA: {"text"},
            ProjectionEventKindV1.TOOL_STARTED: {"tool_call_id", "tool_name", "preview"},
            ProjectionEventKindV1.TOOL_COMPLETED: {"tool_call_id", "tool_name", "preview"},
            ProjectionEventKindV1.TOOL_FAILED: {"tool_call_id", "tool_name", "preview"},
            ProjectionEventKindV1.TRUNCATED: {"reason"},
        }[self.kind]
        if set(data) != expected:
            raise ValueError("projection public_data fields mismatch")
        object.__setattr__(self, "public_data", data)


@dataclass(frozen=True, slots=True)
class ProjectionEventPageV1:
    execution_id: str
    read_watermark: int
    next_sequence: int
    events: tuple[ProjectionExecutionEventV1, ...]
    has_more: bool

    def __post_init__(self) -> None:
        if type(self.execution_id) is not str or not self.execution_id:
            raise ValueError("execution_id is required")
        if type(self.read_watermark) is not int or self.read_watermark < 0:
            raise ValueError("read_watermark must be non-negative")
        if (
            type(self.next_sequence) is not int
            or self.next_sequence < 0
            or self.next_sequence > self.read_watermark
        ):
            raise ValueError("next_sequence is invalid")
        events = tuple(self.events)
        if len(events) > 100 or any(
            type(event) is not ProjectionExecutionEventV1 for event in events
        ):
            raise ValueError("projection event page is invalid")
        if any(event.execution_id != self.execution_id for event in events):
            raise ValueError("projection event execution mismatch")
        if type(self.has_more) is not bool:
            raise ValueError("has_more must be boolean")
        object.__setattr__(self, "events", events)


T = TypeVar("T")


def projection_dto_from_dict(cls: type[T], value: Mapping[str, Any]) -> T:
    if type(value) is not dict:
        raise ValueError(f"{cls.__name__} requires an object")
    expected = {field.name for field in fields(cls)}
    if set(value) != expected:
        raise ValueError(f"{cls.__name__} fields mismatch")
    data = dict(value)
    if cls is ProjectionEventPageV1:
        raw_events = data["events"]
        if type(raw_events) is not list:
            raise ValueError("events must be an array")
        data["events"] = tuple(
            projection_dto_from_dict(ProjectionExecutionEventV1, event)
            for event in raw_events
        )
    return cls(**data)
