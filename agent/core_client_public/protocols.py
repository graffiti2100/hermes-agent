"""Transport-neutral typed query and control client protocols."""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from .types import (
    AdmitRequestV1,
    ApprovalPageV1,
    ApprovalQueryV1,
    CancelRequestV1,
    CommandKeyV1,
    CompressionQueryV1,
    CompressionSnapshotV1,
    ControlReceiptV1,
    CoreCapabilitiesV1,
    ExecutionEventPageV1,
    ExecutionEventQueryV1,
    ExecutionSnapshotV1,
    RespondApprovalRequestV1,
    ThreadExecutionPageV1,
    ThreadExecutionQueryV1,
)


@runtime_checkable
class CoreQueryClientV1(Protocol):
    def capabilities(self) -> CoreCapabilitiesV1: ...

    def get_execution(self, execution_id: str) -> ExecutionSnapshotV1: ...

    def list_thread(self, query: ThreadExecutionQueryV1) -> ThreadExecutionPageV1: ...

    def read_events(self, query: ExecutionEventQueryV1) -> ExecutionEventPageV1: ...

    def list_approvals(self, query: ApprovalQueryV1) -> ApprovalPageV1: ...

    def get_current_compression(self, query: CompressionQueryV1) -> CompressionSnapshotV1: ...

    def get_command_receipt(self, command_key: CommandKeyV1) -> ControlReceiptV1: ...


@runtime_checkable
class CoreControlClientV1(Protocol):
    def admit(self, request: AdmitRequestV1) -> ControlReceiptV1: ...

    def cancel(self, request: CancelRequestV1) -> ControlReceiptV1: ...

    def respond_approval(self, request: RespondApprovalRequestV1) -> ControlReceiptV1: ...
