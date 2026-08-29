"""Reviewed production-surface runtime definitions shared by Core clients."""

from __future__ import annotations

from collections.abc import Mapping

from agent.core_runtime.managed_root import PRODUCTION_SURFACE_EXECUTORS

PRODUCTION_ROUTE_CLOSURE_ADOPTION_GENERATION = 3

SURFACE_FOR_EXECUTOR = {
    "acp_managed_root": "acp",
    "api_chat_completions_managed_root": "api_chat_completions",
    "api_responses_managed_root": "api_responses",
    "api_session_managed_root": "api_session",
    "cli_managed_root": "cli",
    "tui_foreground_managed_root": "tui_foreground",
}

ALLOWED_INPUT_FIELDS = frozenset(
    ("conversation_history", "cwd", "input", "instructions", "metadata", "model", "session_id", "workdir")
)
FORBIDDEN_INPUT_FIELDS = frozenset(
    ("api_key", "credential", "credential_grant", "executor", "factory", "lane", "profile", "registered_executor_id")
)


def validate_surface_input(registered_executor_id: str, value: object) -> Mapping[str, object]:
    """Validate the bounded caller-selected DTO before worker construction."""
    if registered_executor_id not in PRODUCTION_SURFACE_EXECUTORS:
        raise ValueError("registered production-surface executor is unknown")
    if not isinstance(value, Mapping):
        raise ValueError("managed surface input must be an object")
    fields = frozenset(str(key) for key in value)
    forbidden = sorted(fields & FORBIDDEN_INPUT_FIELDS)
    unknown = sorted(fields - ALLOWED_INPUT_FIELDS)
    if forbidden or unknown:
        raise ValueError(f"managed surface input fields rejected; forbidden={forbidden}, unknown={unknown}")
    if not value.get("input") or not value.get("session_id"):
        raise ValueError("managed surface input requires input and session_id")
    metadata = value.get("metadata", {})
    if not isinstance(metadata, Mapping):
        raise ValueError("managed surface metadata must be an object")
    if any(str(key).lower() in FORBIDDEN_INPUT_FIELDS for key in metadata):
        raise ValueError("managed surface metadata contains an authority field")
    return value


def create_local_core_http_client():
    """Create the single reviewed loopback client without a new config surface."""
    import os

    from agent.core_client_public import CoreHTTPClientV1
    from agent.core_contracts import CONTRACT_DIGEST
    from agent.core_runtime.managed_root import REGISTRY_DIGEST

    token = os.environ.get("API_SERVER_KEY", "")
    if not token:
        raise RuntimeError("API_SERVER_KEY is required for managed surface execution")
    return CoreHTTPClientV1(
        base_url="http://127.0.0.1:8642",
        bearer_token=token,
        expected_contract_digest=CONTRACT_DIGEST,
        expected_registry_digest=REGISTRY_DIGEST,
        expected_adoption_generation=PRODUCTION_ROUTE_CLOSURE_ADOPTION_GENERATION,
    )
