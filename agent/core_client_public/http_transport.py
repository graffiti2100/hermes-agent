"""Authenticated fail-closed HTTP transport for Core V1 surface clients."""

from __future__ import annotations

from dataclasses import dataclass
import json
from typing import Callable
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

from .encoding import canonical_json_bytes, decode_canonical_json
from .errors import CoreClientErrorV1
from .types import (
    CONTRACT_VERSION,
    AdmitRequestV1,
    AdoptionModeV1,
    ApprovalPageV1,
    ApprovalQueryV1,
    CancelRequestV1,
    CommandKeyV1,
    CompressionQueryV1,
    CompressionSnapshotV1,
    ControlReceiptV1,
    CoreCapabilitiesV1,
    CoreErrorCodeV1,
    ExecutionEventPageV1,
    ExecutionEventQueryV1,
    ExecutionSnapshotV1,
    FeatureV1,
    RespondApprovalRequestV1,
    SameCommandKeyV1,
    ThreadExecutionPageV1,
    ThreadExecutionQueryV1,
    dto_from_dict,
)
from agent.core_projection_public import (
    PROJECTION_PROTOCOL_VERSION,
    ProjectionCapabilitiesV1,
    ProjectionEventPageV1,
    ProjectionEventQueryV1,
    projection_dto_from_dict,
)


@dataclass(frozen=True, slots=True)
class HTTPResult:
    status: int
    body: bytes


Requester = Callable[[str, str, dict[str, str], bytes | None, float], HTTPResult]


def _urllib_request(method: str, url: str, headers: dict[str, str], body: bytes | None, timeout: float) -> HTTPResult:
    request = Request(url, data=body, headers=headers, method=method)
    try:
        with urlopen(request, timeout=timeout) as response:  # noqa: S310 - loopback URL is validated below
            return HTTPResult(int(response.status), response.read())
    except HTTPError as exc:
        return HTTPResult(int(exc.code), exc.read())
    except (URLError, TimeoutError, OSError) as exc:
        raise CoreHTTPUnavailable("Core transport is unavailable") from exc


class CoreHTTPUnavailable(RuntimeError):
    """Transport failed before a typed Core response was available."""


class CoreHTTPClientV1:
    """Pure-stdlib Core V1 client with immutable capability expectations."""

    def __init__(
        self,
        *,
        base_url: str,
        bearer_token: str,
        expected_contract_digest: str,
        expected_registry_digest: str,
        expected_adoption_generation: int,
        required_features: tuple[FeatureV1, ...] = (FeatureV1.APPROVAL, FeatureV1.CURSOR),
        timeout: float = 10.0,
        requester: Requester = _urllib_request,
    ) -> None:
        normalized = base_url.rstrip("/")
        if not (normalized.startswith("http://127.0.0.1:") or normalized.startswith("http://[::1]:")):
            raise ValueError("Core HTTP transport must use an authenticated loopback URL")
        if not bearer_token:
            raise ValueError("bearer_token must not be empty")
        if len(expected_contract_digest) != 64 or len(expected_registry_digest) != 64:
            raise ValueError("expected digests must be SHA-256 hex")
        if type(expected_adoption_generation) is not int or expected_adoption_generation < 1:
            raise ValueError("expected_adoption_generation must be positive")
        self._base_url = normalized
        self._token = bearer_token
        self._contract_digest = expected_contract_digest
        self._registry_digest = expected_registry_digest
        self._generation = expected_adoption_generation
        self._features = frozenset(required_features)
        self._timeout = float(timeout)
        self._requester = requester

    def __repr__(self) -> str:
        return f"CoreHTTPClientV1(base_url={self._base_url!r}, bearer_token=<redacted>)"

    @staticmethod
    def _error(value: dict[str, object]) -> CoreClientErrorV1:
        key = value.get("command_key")
        command_key = None if key is None else dto_from_dict(CommandKeyV1, key)
        return CoreClientErrorV1(
            contract_version=str(value["contract_version"]),
            code=CoreErrorCodeV1(str(value["code"])),
            message=str(value["message"]),
            retryable=bool(value["retryable"]),
            same_command_key=SameCommandKeyV1(str(value["same_command_key"])),
            command_key=command_key,
            execution_id=None if value.get("execution_id") is None else str(value["execution_id"]),
            current_adoption_generation=value.get("current_adoption_generation"),
            details=dict(value.get("details") or {}),
        )

    def _request(self, method: str, path: str, cls: type[object], body: object | None = None) -> object:
        payload = None if body is None else canonical_json_bytes(body)
        headers = {"accept": "application/json", "authorization": f"Bearer {self._token}"}
        if payload is not None:
            headers["content-type"] = "application/json"
        result = self._requester(method, f"{self._base_url}{path}", headers, payload, self._timeout)
        try:
            decode_canonical_json(result.body)
            value = json.loads(result.body.decode("utf-8"))
        except Exception as exc:
            raise CoreHTTPUnavailable("Core returned malformed JSON") from exc
        if result.status >= 400:
            raise self._error(value)
        return dto_from_dict(cls, value)

    def capabilities(self) -> CoreCapabilitiesV1:
        result = self._request("GET", "/v1/core/capabilities", CoreCapabilitiesV1)
        assert isinstance(result, CoreCapabilitiesV1)
        if result.contract_version != CONTRACT_VERSION or result.contract_digest != self._contract_digest:
            raise CoreHTTPUnavailable("Core contract identity mismatch")
        if result.registry_digest != self._registry_digest:
            raise CoreHTTPUnavailable("Core registry identity mismatch")
        if result.adoption_generation != self._generation or result.adoption_mode is not AdoptionModeV1.CORE_AUTHORITY:
            raise CoreHTTPUnavailable(
                "Core authority identity mismatch: "
                f"expected generation={self._generation} mode={AdoptionModeV1.CORE_AUTHORITY.value}; "
                f"observed generation={result.adoption_generation} mode={result.adoption_mode.value}"
            )
        if not self._features.issubset(result.features):
            raise CoreHTTPUnavailable("Core required feature is unavailable")
        return result

    def get_execution(self, execution_id: str) -> ExecutionSnapshotV1:
        return self._request("GET", f"/v1/core/executions/{quote(execution_id, safe='')}", ExecutionSnapshotV1)

    def list_thread(self, query: ThreadExecutionQueryV1) -> ThreadExecutionPageV1:
        args = {"thread_key": query.thread_key, "limit": query.limit}
        if query.cursor is not None:
            args["cursor"] = query.cursor
        return self._request("GET", f"/v1/core/executions?{urlencode(args)}", ThreadExecutionPageV1)

    def read_events(self, query: ExecutionEventQueryV1) -> ExecutionEventPageV1:
        args = {"limit": query.limit}
        if query.cursor is not None:
            args["cursor"] = query.cursor
        return self._request("GET", f"/v1/core/executions/{quote(query.execution_id, safe='')}/events?{urlencode(args)}", ExecutionEventPageV1)

    def projection_capabilities(self) -> ProjectionCapabilitiesV1:
        result = self._projection_request(
            "/v1/core/projection/capabilities",
            ProjectionCapabilitiesV1,
        )
        assert isinstance(result, ProjectionCapabilitiesV1)
        if result.protocol_version != PROJECTION_PROTOCOL_VERSION:
            raise CoreHTTPUnavailable("Core projection protocol mismatch")
        return result

    def read_projection_events(
        self, query: ProjectionEventQueryV1
    ) -> ProjectionEventPageV1:
        args = {"since_sequence": query.since_sequence, "limit": query.limit}
        result = self._projection_request(
            f"/v1/core/executions/{quote(query.execution_id, safe='')}/projection-events?{urlencode(args)}",
            ProjectionEventPageV1,
        )
        assert isinstance(result, ProjectionEventPageV1)
        return result

    def _projection_request(self, path: str, cls: type[object]) -> object:
        headers = {
            "accept": "application/json",
            "authorization": f"Bearer {self._token}",
        }
        result = self._requester(
            "GET",
            f"{self._base_url}{path}",
            headers,
            None,
            self._timeout,
        )
        try:
            decode_canonical_json(result.body)
            value = json.loads(result.body.decode("utf-8"))
        except Exception as exc:
            raise CoreHTTPUnavailable("Core returned malformed JSON") from exc
        if result.status >= 400:
            raise self._error(value)
        return projection_dto_from_dict(cls, value)

    def list_approvals(self, query: ApprovalQueryV1) -> ApprovalPageV1:
        args = {"state": query.state.value, "limit": query.limit}
        if query.cursor is not None:
            args["cursor"] = query.cursor
        return self._request("GET", f"/v1/core/executions/{quote(query.execution_id, safe='')}/approvals?{urlencode(args)}", ApprovalPageV1)

    def get_current_compression(self, query: CompressionQueryV1) -> CompressionSnapshotV1:
        return self._request("GET", f"/v1/core/compressions/current?{urlencode({'lineage_root_id': query.lineage_root_id})}", CompressionSnapshotV1)

    def get_command_receipt(self, command_key: CommandKeyV1) -> ControlReceiptV1:
        return self._request("GET", f"/v1/core/commands/{quote(command_key.runtime_domain_id, safe='')}/{quote(command_key.request_id, safe='')}", ControlReceiptV1)

    def admit(self, request: AdmitRequestV1) -> ControlReceiptV1:
        self.capabilities()
        return self._request("POST", "/v1/core/commands/admit", ControlReceiptV1, request)

    def cancel(self, request: CancelRequestV1) -> ControlReceiptV1:
        self.capabilities()
        return self._request("POST", "/v1/core/commands/cancel", ControlReceiptV1, request)

    def respond_approval(self, request: RespondApprovalRequestV1) -> ControlReceiptV1:
        self.capabilities()
        return self._request("POST", "/v1/core/commands/respond-approval", ControlReceiptV1, request)
