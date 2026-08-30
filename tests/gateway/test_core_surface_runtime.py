from __future__ import annotations

import pytest

from agent.core_runtime.managed_root import PRODUCTION_SURFACE_EXECUTORS
from agent.core_surface_runtime import (
    PRODUCTION_ROUTE_CLOSURE_ADOPTION_GENERATION,
    validate_surface_input,
)


def test_production_route_closure_generation_matches_durable_authority_baseline():
    assert PRODUCTION_ROUTE_CLOSURE_ADOPTION_GENERATION == 2


def test_reviewed_surface_executor_set_is_complete_and_distinct():
    assert PRODUCTION_SURFACE_EXECUTORS == tuple(sorted(PRODUCTION_SURFACE_EXECUTORS))
    assert len(PRODUCTION_SURFACE_EXECUTORS) == len(set(PRODUCTION_SURFACE_EXECUTORS)) == 6


def test_surface_input_accepts_bounded_projection_fields():
    value = {"input": "hello", "session_id": "thread-1", "cwd": "C:/work", "metadata": {"source": "desktop"}}
    assert validate_surface_input("tui_foreground_managed_root", value) is value


@pytest.mark.parametrize("field", ["api_key", "credential", "executor", "factory", "lane", "profile", "registered_executor_id"])
def test_surface_input_rejects_caller_selected_authority(field):
    with pytest.raises(ValueError):
        validate_surface_input("api_session_managed_root", {"input": "hello", "session_id": "thread-1", field: "bad"})
