"""Serialized non-blocking Core control service over bounded worker lanes."""

from __future__ import annotations

from concurrent.futures import Future
from dataclasses import dataclass
from enum import Enum
from itertools import count
import json
from queue import Empty, Full, Queue
from threading import BoundedSemaphore, Event, Lock, Thread, current_thread
import time
from typing import Callable, Mapping, Protocol

from agent.core_contracts import (
    CommandKey,
    ExecutionAdmissionEnvelope,
    ExecutionFence,
    ExecutionId,
    RequestId,
    canonical_json_bytes,
    sha256_bytes,
)

from .models import (
    CancelPhase,
    CommandKind,
    CoreCommand,
    ExecutionPhase,
    ExecutionProjection,
    TerminalOutcome,
    TerminalState,
    WorkerObservation,
    WorkerObservationKind,
)
from .repository import (
    CoreExecutionRepository,
    RepositoryConflict,
    StaleAttemptFence,
    TerminalImmutable,
)
from .workers import (
    BoundedWorkerLanes,
    LaneCapacityExceeded,
    LaneLimits,
    LaneNotAccepting,
    WorkerLane,
)


DEFAULT_LANE_LIMITS = {
    "agent_io": LaneLimits(max_active=4, max_queued=8),
    "maintenance": LaneLimits(max_active=1, max_queued=2),
    "external_io": LaneLimits(max_active=2, max_queued=4),
}


class CoreServiceError(RuntimeError):
    """Base class for Core service failures."""


class ServiceNotStarted(CoreServiceError):
    """The service has not started its serialized control loop."""


class ServiceNotAccepting(CoreServiceError):
    """The service is stopping and rejects new admissions or commands."""


class ControlQueueFull(CoreServiceError):
    """The bounded serialized control queue is exhausted."""


class ServiceControlFailed(CoreServiceError):
    """The serialized control owner failed or could not complete shutdown."""


@dataclass(frozen=True, slots=True)
class DurableControlResult:
    """Internal durable receipt data persisted in the existing command row."""

    command_key: CommandKey
    request_fingerprint: str
    command_kind: CommandKind
    execution_id: ExecutionId
    execution_revision: int
    adoption_generation: int
    accepted_at: float
    terminal_state: TerminalState | None
    exact_duplicate: bool = False


@dataclass(frozen=True, slots=True)
class ServiceHealthIssue:
    category: str
    execution_id: ExecutionId | None
    error_type: str
    detail: str


class WorkerAdapter(Protocol):
    def start(
        self,
        context: WorkerContext,
        observation_sink: Callable[[WorkerObservation], ExecutionProjection],
    ) -> None: ...

    def request_cancel(
        self, context: WorkerContext, reason: str
    ) -> WorkerObservation: ...

    def close(self) -> None: ...


@dataclass(frozen=True, slots=True)
class WorkerContext:
    execution_id: ExecutionId
    fence: ExecutionFence
    lane: str
    worker_id: str


@dataclass(frozen=True, slots=True)
class AdapterSpec:
    adapter_id: str
    lane: str
    adapter: WorkerAdapter

    def __post_init__(self) -> None:
        if type(self.adapter_id) is not str or not self.adapter_id:
            raise ValueError("adapter_id must be non-empty")
        if self.lane not in BoundedWorkerLanes.REQUIRED_LANES:
            raise ValueError(f"unknown worker lane: {self.lane}")
        for method in ("start", "request_cancel", "close"):
            if not callable(getattr(self.adapter, method, None)):
                raise TypeError(f"adapter must provide callable {method}()")


@dataclass(slots=True)
class _ControlCall:
    function: Callable[[], object]
    future: Future[object]
    ordinary: bool


@dataclass(slots=True)
class _StopRequest:
    future: Future[None]
    shutdown_ready: Event


class _LifecycleState(str, Enum):
    STOPPED = "stopped"
    RUNNING = "running"
    STOPPING = "stopping"


@dataclass(slots=True)
class _WorkerRecord:
    spec: AdapterSpec
    context: WorkerContext


class CoreExecutionService:
    """One serialized authority; workers can report observations but own no truth."""

    def __init__(
        self,
        repository: CoreExecutionRepository,
        *,
        lane_limits: Mapping[str, LaneLimits] | None = None,
        control_queue_capacity: int = 128,
    ):
        if type(repository) is not CoreExecutionRepository:
            raise TypeError("repository must be an exact CoreExecutionRepository")
        if type(control_queue_capacity) is not int or control_queue_capacity < 1:
            raise ValueError("control_queue_capacity must be positive")
        self._repository = repository
        self._lane_limits = dict(lane_limits or DEFAULT_LANE_LIMITS)
        # ``control_queue_capacity`` remains the ordinary burst capacity. The
        # physical FIFO also reserves one ingress permit for every bounded
        # active worker, cancel producer, and the shutdown producer. Ordinary
        # callers cannot consume those permits.
        signal_workers = max(1, sum(item.max_active for item in self._lane_limits.values()))
        self._ordinary_control_capacity = control_queue_capacity
        self._reserved_control_capacity = (2 * signal_workers) + 1
        self._ordinary_control_permits = BoundedSemaphore(control_queue_capacity)
        self._control_queue: Queue[_ControlCall | _StopRequest] = Queue(
            maxsize=control_queue_capacity + self._reserved_control_capacity
        )
        self._control_thread: Thread | None = None
        self._lifecycle_lock = Lock()
        self._lifecycle_state = _LifecycleState.STOPPED
        self._started_once = False
        self._stop_future: Future[None] | None = None
        self._stop_shutdown_ready: Event | None = None
        self._stop_deadline: float | None = None
        self._stop_retirement_failure: ServiceControlFailed | None = None
        self._stop_enqueued = False
        self._control_exit_cause: str | None = None
        self._accepting = False
        self._lanes: BoundedWorkerLanes | None = None
        self._signal_limits = LaneLimits(signal_workers, signal_workers)
        self._signals: WorkerLane | None = None
        self._workers: dict[str, _WorkerRecord] = {}
        self._signaled_cancel_commands: set[str] = set()
        self._observation_ids = count(1)
        self._health_issues: list[ServiceHealthIssue] = []

    @property
    def _running(self) -> bool:
        """Compatibility/readback view; lifecycle decisions use the enum."""

        return self._lifecycle_state is _LifecycleState.RUNNING

    def health_issues(self) -> tuple[ServiceHealthIssue, ...]:
        with self._lifecycle_lock:
            return tuple(self._health_issues)

    def _record_health_issue(
        self,
        category: str,
        context: WorkerContext | None,
        error: BaseException,
    ) -> None:
        issue = ServiceHealthIssue(
            category=category,
            execution_id=(context.execution_id if context is not None else None),
            error_type=type(error).__name__,
            detail=str(error),
        )
        with self._lifecycle_lock:
            if len(self._health_issues) >= 128:
                del self._health_issues[0]
            self._health_issues.append(issue)

    def start(self) -> None:
        with self._lifecycle_lock:
            if self._lifecycle_state is _LifecycleState.RUNNING:
                return
            if self._lifecycle_state is _LifecycleState.STOPPING:
                raise ServiceNotAccepting("Core service shutdown is still in progress")
            if self._control_thread is not None and self._control_thread.is_alive():
                raise ServiceControlFailed("prior Core control owner is still alive")
            if not self._control_queue.empty():
                raise ServiceControlFailed("stale Core control items remain before start")
            self._lanes = BoundedWorkerLanes(self._lane_limits)
            self._signals = WorkerLane("signals", self._signal_limits)
            self._lifecycle_state = _LifecycleState.RUNNING
            self._started_once = True
            self._stop_future = None
            self._stop_shutdown_ready = None
            self._stop_deadline = None
            self._stop_retirement_failure = None
            self._stop_enqueued = False
            self._control_exit_cause = None
            self._accepting = True
            self._signaled_cancel_commands.clear()
            self._control_thread = Thread(
                target=self._control_loop,
                name="core-control",
                daemon=True,
            )
            self._control_thread.start()

    def _control_loop(self) -> None:
        exit_error: BaseException | None = None
        normal_retirement_complete = False
        try:
            while True:
                item = self._control_queue.get()
                try:
                    if type(item) is _StopRequest:
                        self._interrupt_unreturned_workers()
                        self._workers.clear()
                        item.shutdown_ready.wait()
                        with self._lifecycle_lock:
                            retirement_failure = self._stop_retirement_failure
                        if retirement_failure is not None:
                            raise retirement_failure
                        normal_retirement_complete = True
                        return
                    assert type(item) is _ControlCall
                    if item.ordinary:
                        self._ordinary_control_permits.release()
                    if item.future.set_running_or_notify_cancel():
                        try:
                            item.future.set_result(item.function())
                        except BaseException as exc:
                            item.future.set_exception(exc)
                finally:
                    self._control_queue.task_done()
        except BaseException as exc:
            exit_error = exc
        finally:
            with self._lifecycle_lock:
                self._lifecycle_state = _LifecycleState.STOPPING
                self._accepting = False
                self._stop_enqueued = True
                if self._stop_future is None:
                    self._stop_future = Future()
                if self._stop_shutdown_ready is None:
                    self._stop_shutdown_ready = Event()
                lanes = self._lanes
                signals = self._signals
                cleanup_deadline = self._stop_deadline
                if cleanup_deadline is None:
                    cleanup_deadline = time.monotonic() + 0.05
                    self._stop_deadline = cleanup_deadline
                stop_future = self._stop_future

            cleanup_errors: list[BaseException] = []
            if exit_error is not None:
                self._record_health_issue("control-owner-exited", None, exit_error)
            if not normal_retirement_complete:
                try:
                    self._interrupt_unreturned_workers()
                except BaseException as cleanup_error:
                    cleanup_errors.append(cleanup_error)
                    self._record_health_issue(
                        "control-owner-interrupt-failed", None, cleanup_error
                    )
                if lanes is not None:
                    try:
                        lanes.shutdown(
                            drain=False,
                            timeout=max(0.0, cleanup_deadline - time.monotonic()),
                            _deadline=cleanup_deadline,
                        )
                    except BaseException as cleanup_error:
                        cleanup_errors.append(cleanup_error)
                        self._record_health_issue(
                            "control-owner-lane-retirement-failed", None, cleanup_error
                        )
                if signals is not None:
                    try:
                        signals.shutdown(
                            drain=False,
                            timeout=max(0.0, cleanup_deadline - time.monotonic()),
                            _deadline=cleanup_deadline,
                        )
                    except BaseException as cleanup_error:
                        cleanup_errors.append(cleanup_error)
                        self._record_health_issue(
                            "control-owner-signal-retirement-failed", None, cleanup_error
                        )

            failure = ServiceControlFailed(
                "Core control owner exited"
                + (f": {type(exit_error).__name__}" if exit_error is not None else "")
                + (
                    "; cleanup failed: "
                    + ", ".join(type(error).__name__ for error in cleanup_errors)
                    if cleanup_errors
                    else ""
                )
            )
            self._fail_pending_control_calls(failure)
            disposal_required = bool(cleanup_errors)
            if not disposal_required:
                self._workers.clear()
            with self._lifecycle_lock:
                self._control_exit_cause = (
                    type(exit_error).__name__ if exit_error is not None else "stopped"
                )
                self._control_thread = None
                if disposal_required:
                    self._lifecycle_state = _LifecycleState.STOPPING
                    self._accepting = False
                    self._stop_enqueued = True
                else:
                    self._lifecycle_state = _LifecycleState.STOPPED
                    self._stop_enqueued = False
                    self._lanes = None
                    self._signals = None
                    self._stop_deadline = None
            if not stop_future.done():
                if exit_error is None and not disposal_required:
                    stop_future.set_result(None)
                else:
                    stop_future.set_exception(failure)

    def _fail_pending_control_calls(self, failure: ServiceControlFailed) -> None:
        while True:
            try:
                item = self._control_queue.get_nowait()
            except Empty:
                return
            try:
                if type(item) is _ControlCall:
                    if item.ordinary:
                        self._ordinary_control_permits.release()
                    if not item.future.done():
                        item.future.set_exception(failure)
                elif type(item) is not _StopRequest and not item.future.done():
                    item.future.set_exception(failure)
            finally:
                self._control_queue.task_done()

    def _call(
        self,
        function: Callable[[], object],
        *,
        allow_stopped: bool = False,
        internal: bool = False,
    ):
        if self._control_thread is not None and current_thread() is self._control_thread:
            return function()
        run_direct = False
        future: Future[object] | None = None
        with self._lifecycle_lock:
            state = self._lifecycle_state
            if state is _LifecycleState.STOPPED:
                if allow_stopped:
                    run_direct = True
                elif self._started_once:
                    raise ServiceNotAccepting("Core service has stopped accepting commands")
                else:
                    raise ServiceNotStarted("Core service is not running")
            elif state is _LifecycleState.STOPPING and (
                not internal or self._stop_enqueued
            ):
                raise ServiceNotAccepting("Core service shutdown is in progress")
            else:
                ordinary = not internal
                if ordinary and not self._ordinary_control_permits.acquire(blocking=False):
                    raise ControlQueueFull("Core ordinary control capacity exhausted")
                future = Future()
                try:
                    self._control_queue.put_nowait(
                        _ControlCall(function, future, ordinary)
                    )
                except Full as exc:
                    if ordinary:
                        self._ordinary_control_permits.release()
                        raise ControlQueueFull(
                            "Core ordinary control capacity exhausted"
                        ) from exc
                    raise ServiceControlFailed(
                        "reserved Core internal control capacity exhausted"
                    ) from exc
        if run_direct:
            return function()
        assert future is not None
        return future.result()

    @staticmethod
    def _admission_fingerprint(
        envelope: ExecutionAdmissionEnvelope, spec: AdapterSpec
    ) -> str:
        return sha256_bytes(
            canonical_json_bytes((envelope, spec.adapter_id, spec.lane))
        )

    @staticmethod
    def _queue_command(
        envelope: ExecutionAdmissionEnvelope, command_key: CommandKey, spec: AdapterSpec
    ) -> CoreCommand:
        request_id = RequestId(f"queue-{envelope.request_id}")
        return CoreCommand(
            command_key=CommandKey(command_key.runtime_domain_id, request_id),
            execution_id=envelope.execution_id,
            kind=CommandKind.QUEUE,
            request_fingerprint=sha256_bytes(
                canonical_json_bytes(
                    (envelope.execution_id, spec.adapter_id, spec.lane)
                )
            ),
        )

    def admit(
        self,
        envelope: ExecutionAdmissionEnvelope,
        adapter_spec: AdapterSpec,
        command_key: CommandKey,
    ) -> ExecutionProjection:
        if type(envelope) is not ExecutionAdmissionEnvelope:
            raise TypeError("envelope must be an exact ExecutionAdmissionEnvelope")
        if type(adapter_spec) is not AdapterSpec:
            raise TypeError("adapter_spec must be an exact AdapterSpec")
        if type(command_key) is not CommandKey:
            raise TypeError("command_key must be an exact CommandKey")
        return self._call(
            lambda: self._admit_on_control(envelope, adapter_spec, command_key)
        )

    def _admit_on_control(
        self,
        envelope: ExecutionAdmissionEnvelope,
        spec: AdapterSpec,
        command_key: CommandKey,
        *,
        request_fingerprint: str | None = None,
    ) -> ExecutionProjection:
        if not self._accepting or self._lanes is None:
            raise ServiceNotAccepting("Core service is not accepting admissions")
        admit_command = CoreCommand(
            command_key=command_key,
            execution_id=envelope.execution_id,
            kind=CommandKind.ADMIT,
            request_fingerprint=(
                self._admission_fingerprint(envelope, spec)
                if request_fingerprint is None
                else request_fingerprint
            ),
        )
        existing = self._repository.query(envelope.execution_id)
        if existing is not None:
            self._repository.admit(
                envelope,
                admit_command,
                responsibility_profile="core_service",
                seam=spec.adapter_id,
            )
            latest = self._repository.query(envelope.execution_id) or existing
            if latest.execution_phase is ExecutionPhase.TERMINAL:
                return latest
            if str(envelope.execution_id) not in self._workers:
                raise RepositoryConflict(
                    "durable execution exists without a process-local worker"
                )
            return latest
        reservation = self._lanes.reserve(spec.lane)
        try:
            queue_command = self._queue_command(envelope, command_key, spec)
            projection, _attempt = self._repository.admit_queued_attempt(
                envelope,
                admit_command,
                queue_command,
                responsibility_profile="core_service",
                seam=spec.adapter_id,
                lane=spec.lane,
                worker_id=spec.adapter_id,
            )
            context = WorkerContext(
                execution_id=envelope.execution_id,
                fence=envelope.execution_fence,
                lane=spec.lane,
                worker_id=spec.adapter_id,
            )
            self._workers[str(envelope.execution_id)] = _WorkerRecord(spec, context)
            try:
                self._lanes.submit_reserved(
                    reservation, lambda: self._run_adapter(spec, context)
                )
            except BaseException as exc:
                self._workers.pop(str(envelope.execution_id), None)
                self._repository.apply_observation(
                    self._system_observation(
                        context,
                        WorkerObservationKind.INTERRUPTED,
                        detail=type(exc).__name__,
                        outcome=TerminalOutcome(
                            TerminalState.INTERRUPTED,
                            "worker submission failed after durable admission",
                            blockers=("no process-local worker accepted the durable attempt",),
                            limitations=(type(exc).__name__,),
                            decisions=("rerun may be required",),
                        ),
                    )
                )
                raise
            return projection
        except BaseException:
            reservation.cancel()
            raise

    @staticmethod
    def _public_result_json(result: DurableControlResult) -> str:
        return json.dumps(
            {
                "adoption_generation": result.adoption_generation,
                "command_kind": result.command_kind.value,
                "execution_id": str(result.execution_id),
                "execution_revision": result.execution_revision,
                "terminal_state": (
                    None
                    if result.terminal_state is None
                    else result.terminal_state.value
                ),
            },
            sort_keys=True,
            separators=(",", ":"),
        )

    def _command_row_on_control(self, command_key: CommandKey):
        key_text = canonical_json_bytes(command_key).decode("utf-8")
        return self._repository._db._conn.execute(
            "SELECT * FROM core_execution_commands WHERE command_key=?",
            (key_text,),
        ).fetchone()

    def _lookup_public_result_on_control(
        self,
        command_key: CommandKey,
        request_fingerprint: str,
        command_kind: CommandKind,
    ) -> DurableControlResult | None:
        row = self._command_row_on_control(command_key)
        if row is None:
            return None
        if (
            row["request_fingerprint"] != request_fingerprint
            or row["command_kind"] != command_kind.value
        ):
            raise RepositoryConflict("command identity conflicts with durable truth")
        try:
            value = json.loads(row["result_json"])
            if set(value) != {
                "adoption_generation",
                "command_kind",
                "execution_id",
                "execution_revision",
                "terminal_state",
            }:
                raise ValueError("durable public result is incomplete")
            if value["command_kind"] != command_kind.value:
                raise ValueError("durable public command kind changed")
            terminal = (
                None
                if value["terminal_state"] is None
                else TerminalState(value["terminal_state"])
            )
            return DurableControlResult(
                command_key=command_key,
                request_fingerprint=request_fingerprint,
                command_kind=command_kind,
                execution_id=ExecutionId(value["execution_id"]),
                execution_revision=value["execution_revision"],
                adoption_generation=value["adoption_generation"],
                accepted_at=float(row["created_at"]),
                terminal_state=terminal,
                exact_duplicate=True,
            )
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            raise RepositoryConflict(
                "durable command has no valid public receipt"
            ) from exc

    def _persist_public_result_on_control(
        self, result: DurableControlResult
    ) -> DurableControlResult:
        key_text = canonical_json_bytes(result.command_key).decode("utf-8")
        result_json = self._public_result_json(result)

        def update(conn):
            changed = conn.execute(
                "UPDATE core_execution_commands SET result_json=? "
                "WHERE command_key=? AND result_json='{}'",
                (result_json, key_text),
            ).rowcount
            row = conn.execute(
                "SELECT result_json FROM core_execution_commands WHERE command_key=?",
                (key_text,),
            ).fetchone()
            if row is None or (changed == 0 and row["result_json"] != result_json):
                raise RepositoryConflict("durable public receipt conflicts")

        self._repository._db._execute_write(update)
        return result

    def replay_public_command(
        self,
        command_key: CommandKey,
        request_fingerprint: str,
        command_kind: CommandKind,
    ) -> DurableControlResult | None:
        """Check durable identity before callers resolve mutable registry policy."""

        if type(command_key) is not CommandKey:
            raise TypeError("command_key must be an exact CommandKey")
        if type(command_kind) is not CommandKind:
            raise TypeError("command_kind must be an exact CommandKind")
        return self._call(
            lambda: self._lookup_public_result_on_control(
                command_key, request_fingerprint, command_kind
            )
        )

    def admit_registered(
        self,
        command_key: CommandKey,
        request_fingerprint: str,
        adoption_generation: int,
        prepare: Callable[[], tuple[ExecutionAdmissionEnvelope, AdapterSpec]],
    ) -> DurableControlResult:
        """Resolve and admit one registered executor inside the sole control FIFO."""

        if type(command_key) is not CommandKey:
            raise TypeError("command_key must be an exact CommandKey")
        if type(adoption_generation) is not int or adoption_generation < 1:
            raise ValueError("adoption_generation must be positive")
        if not callable(prepare):
            raise TypeError("prepare must be callable")

        def apply() -> DurableControlResult:
            existing = self._lookup_public_result_on_control(
                command_key, request_fingerprint, CommandKind.ADMIT
            )
            if existing is not None:
                return existing
            prepared = prepare()
            if type(prepared) is not tuple or len(prepared) != 2:
                raise TypeError("prepare must return an exact envelope/spec tuple")
            envelope, spec = prepared
            if (
                type(envelope) is not ExecutionAdmissionEnvelope
                or type(spec) is not AdapterSpec
            ):
                raise TypeError("prepare returned invalid Core admission values")
            if envelope.request_id != command_key.request_id:
                raise ValueError("envelope request_id must equal command_key.request_id")
            if envelope.execution_fence.owner_generation.value != adoption_generation:
                raise ValueError("allocation owner generation does not match authority")
            projection = self._admit_on_control(
                envelope,
                spec,
                command_key,
                request_fingerprint=request_fingerprint,
            )
            row = self._command_row_on_control(command_key)
            if row is None:
                raise ServiceControlFailed("admission command receipt was not persisted")
            state_revision = self._repository.execution_state_revision(
                envelope.execution_id
            )
            if state_revision is None:
                raise ServiceControlFailed("admitted execution state revision is unavailable")
            return self._persist_public_result_on_control(
                DurableControlResult(
                    command_key=command_key,
                    request_fingerprint=request_fingerprint,
                    command_kind=CommandKind.ADMIT,
                    execution_id=envelope.execution_id,
                    execution_revision=state_revision,
                    adoption_generation=adoption_generation,
                    accepted_at=float(row["created_at"]),
                    terminal_state=projection.terminal_state,
                )
            )

        return self._call(apply)

    def _system_observation(
        self,
        context: WorkerContext,
        kind: WorkerObservationKind,
        *,
        detail: str = "",
        outcome: TerminalOutcome | None = None,
    ) -> WorkerObservation:
        serial = next(self._observation_ids)
        return WorkerObservation(
            observation_id=RequestId(
                f"core-{kind.value}-{context.execution_id}-{serial}"
            ),
            execution_id=context.execution_id,
            fence=context.fence,
            kind=kind,
            detail=detail,
            outcome=outcome,
        )

    def _emit_system(
        self,
        context: WorkerContext,
        kind: WorkerObservationKind,
        *,
        detail: str = "",
        outcome: TerminalOutcome | None = None,
    ) -> ExecutionProjection:
        return self._call(
            lambda: self._repository.apply_observation(
                self._system_observation(
                    context, kind, detail=detail, outcome=outcome
                )
            ),
            internal=True,
        )

    def _run_adapter(self, spec: AdapterSpec, context: WorkerContext) -> None:
        try:
            self._emit_system(context, WorkerObservationKind.STARTING)
            self._emit_system(context, WorkerObservationKind.RUNNING)
            spec.adapter.start(context, self.submit_worker_observation)
            projection = self._call(
                lambda: self._repository.query(context.execution_id), internal=True
            )
            if projection is not None and projection.execution_phase is not ExecutionPhase.TERMINAL:
                self._emit_system(
                    context,
                    WorkerObservationKind.FAILED,
                    detail="adapter returned without terminal outcome",
                    outcome=TerminalOutcome(
                        TerminalState.FAILED,
                        "worker adapter returned without terminal outcome",
                    ),
                )
        except (ServiceNotStarted, ServiceNotAccepting) as exc:
            self._record_health_issue("worker-callback-rejected", context, exc)
        except TerminalImmutable:
            pass
        except BaseException as exc:
            try:
                projection = self._call(
                    lambda: self._repository.query(context.execution_id), internal=True
                )
                if projection is not None and projection.execution_phase is not ExecutionPhase.TERMINAL:
                    self._emit_system(
                        context,
                        WorkerObservationKind.FAILED,
                        detail=type(exc).__name__,
                        outcome=TerminalOutcome(
                            TerminalState.FAILED,
                            f"worker adapter failed: {type(exc).__name__}",
                        ),
                    )
            except BaseException as fallback_error:
                self._record_health_issue(
                    "adapter-failure-disposition-failed", context, fallback_error
                )
        finally:
            try:
                spec.adapter.close()
            except BaseException as close_error:
                self._record_health_issue("adapter-close-failed", context, close_error)
            try:
                self._call(
                    lambda: self._workers.pop(str(context.execution_id), None),
                    internal=True,
                )
            except CoreServiceError as cleanup_error:
                self._record_health_issue(
                    "worker-cleanup-rejected", context, cleanup_error
                )

    def create_approval(
        self,
        *,
        execution_id: ExecutionId,
        approval_id: str,
        fence: ExecutionFence,
        choices: tuple[str, ...],
        public_detail: str,
    ):
        """Create/replay one durable approval through the sole control FIFO."""

        return self._call(
            lambda: self._repository.create_approval(
                execution_id=execution_id,
                approval_id=approval_id,
                fence=fence,
                choices=choices,
                public_detail=public_detail,
            )
        )

    def respond_approval(
        self,
        *,
        execution_id: ExecutionId,
        approval_id: str,
        approval_revision: int,
        expected_execution_revision: int,
        command_key: CommandKey,
        choice: str,
    ):
        """Resolve/replay one approval through the sole canonical command identity."""

        return self._call(
            lambda: self._repository.respond_approval(
                execution_id=execution_id,
                approval_id=approval_id,
                approval_revision=approval_revision,
                expected_execution_revision=expected_execution_revision,
                command_key=command_key,
                choice=choice,
            )
        )

    def respond_approval_registered(
        self,
        *,
        execution_id: ExecutionId,
        approval_id: str,
        approval_revision: int,
        expected_execution_revision: int,
        command_key: CommandKey,
        choice: str,
        request_fingerprint: str,
        adoption_generation: int,
    ) -> DurableControlResult:
        """Resolve an approval with one durable public command receipt."""

        def apply() -> DurableControlResult:
            result = self._repository.respond_approval_command(
                execution_id=execution_id,
                approval_id=approval_id,
                approval_revision=approval_revision,
                expected_execution_revision=expected_execution_revision,
                command_key=command_key,
                choice=choice,
                request_fingerprint=request_fingerprint,
                adoption_generation=adoption_generation,
            )
            return DurableControlResult(
                command_key=command_key,
                request_fingerprint=result.request_fingerprint,
                command_kind=CommandKind.RESPOND_APPROVAL,
                execution_id=execution_id,
                execution_revision=result.approval.execution_revision,
                adoption_generation=result.adoption_generation,
                accepted_at=result.accepted_at,
                terminal_state=None,
                exact_duplicate=result.exact_duplicate,
            )

        return self._call(apply)

    def record_shadow(self, observation):
        """Serialize one shadow-only evidence write through the Core control FIFO."""

        from .shadow import ShadowObservation

        if type(observation) is not ShadowObservation:
            raise TypeError("observation must be an exact ShadowObservation")
        return self._call(lambda: self._repository.record_shadow(observation))

    def record_shadow_start(self, observation):
        from .shadow import ShadowObservation

        if type(observation) is not ShadowObservation:
            raise TypeError("observation must be an exact ShadowObservation")
        return self._call(lambda: self._repository.record_shadow_start(observation))

    def record_shadow_observation(self, observation):
        from .shadow import ShadowObservation

        if type(observation) is not ShadowObservation:
            raise TypeError("observation must be an exact ShadowObservation")
        return self._call(lambda: self._repository.record_shadow_observation(observation))

    def record_shadow_terminal(self, observation):
        from .shadow import ShadowObservation

        if type(observation) is not ShadowObservation:
            raise TypeError("observation must be an exact ShadowObservation")
        return self._call(lambda: self._repository.record_shadow_terminal(observation))

    def query(self, execution_id: ExecutionId) -> ExecutionProjection | None:
        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        return self._call(
            lambda: self._repository.query(execution_id), allow_stopped=True
        )

    def submit_worker_observation(
        self, observation: WorkerObservation
    ) -> ExecutionProjection:
        if type(observation) is not WorkerObservation:
            raise TypeError("observation must be an exact WorkerObservation")
        return self._call(
            lambda: self._repository.apply_observation(observation), internal=True
        )

    def append_projection_event(
        self,
        execution_id: ExecutionId,
        fence: ExecutionFence,
        *,
        event_id: str,
        event_kind: str,
        public_data: dict[str, object],
    ) -> str:
        """Persist a bounded worker projection on the serialized control owner."""

        return self._call(
            lambda: self._repository.append_projection_event(
                execution_id,
                fence,
                event_id=event_id,
                event_kind=event_kind,
                public_data=public_data,
            ),
            internal=True,
        )

    def request_cancel(
        self,
        execution_id: ExecutionId,
        command_key: CommandKey,
        request_id: RequestId,
        *,
        reason: str = "requested",
    ) -> ExecutionProjection:
        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        if type(command_key) is not CommandKey or type(request_id) is not RequestId:
            raise TypeError("command_key and request_id must be exact C1 identities")
        if type(reason) is not str or not reason:
            raise ValueError("reason must be non-empty")
        return self._call(
            lambda: self._cancel_on_control(
                execution_id,
                command_key,
                reason,
                request_fingerprint=sha256_bytes(
                    canonical_json_bytes((request_id, reason))
                ),
            )
        )

    def cancel_registered(
        self,
        execution_id: ExecutionId,
        command_key: CommandKey,
        request_fingerprint: str,
        adoption_generation: int,
        *,
        reason: str,
        expected_execution_revision: int | None,
    ) -> DurableControlResult:
        """Apply a public cancel through the FIFO using one canonical identity."""

        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        if type(command_key) is not CommandKey:
            raise TypeError("command_key must be an exact CommandKey")
        if type(adoption_generation) is not int or adoption_generation < 1:
            raise ValueError("adoption_generation must be positive")
        if expected_execution_revision is not None and (
            type(expected_execution_revision) is not int
            or expected_execution_revision < 0
        ):
            raise ValueError("expected_execution_revision must be non-negative")
        if type(reason) is not str or not reason:
            raise ValueError("reason must be non-empty")

        def apply() -> DurableControlResult:
            existing = self._lookup_public_result_on_control(
                command_key, request_fingerprint, CommandKind.REQUEST_CANCEL
            )
            if existing is not None:
                return existing
            before_revision = self._repository.execution_state_revision(execution_id)
            if before_revision is None:
                raise RepositoryConflict(f"execution not found: {execution_id}")
            if (
                expected_execution_revision is not None
                and before_revision != expected_execution_revision
            ):
                raise RepositoryConflict("execution revision conflicts with durable truth")
            projection = self._cancel_on_control(
                execution_id,
                command_key,
                reason,
                request_fingerprint=request_fingerprint,
            )
            row = self._command_row_on_control(command_key)
            if row is None:
                raise ServiceControlFailed("cancel command receipt was not persisted")
            state_revision = self._repository.execution_state_revision(execution_id)
            if state_revision is None:
                raise ServiceControlFailed("cancelled execution state revision is unavailable")
            return self._persist_public_result_on_control(
                DurableControlResult(
                    command_key=command_key,
                    request_fingerprint=request_fingerprint,
                    command_kind=CommandKind.REQUEST_CANCEL,
                    execution_id=execution_id,
                    execution_revision=state_revision,
                    adoption_generation=adoption_generation,
                    accepted_at=float(row["created_at"]),
                    terminal_state=projection.terminal_state,
                )
            )

        return self._call(apply)

    def request_cancel_command(
        self,
        execution_id: ExecutionId,
        command_key: CommandKey,
        *,
        reason: str = "requested",
    ) -> ExecutionProjection:
        """Canonical cancel seam: CommandKey is the sole request identity."""

        if type(execution_id) is not ExecutionId:
            raise TypeError("execution_id must be an exact ExecutionId")
        if type(command_key) is not CommandKey:
            raise TypeError("command_key must be an exact CommandKey")
        if type(reason) is not str or not reason:
            raise ValueError("reason must be non-empty")
        return self._call(
            lambda: self._cancel_on_control(
                execution_id, command_key, reason
            )
        )

    def _cancel_on_control(
        self,
        execution_id: ExecutionId,
        command_key: CommandKey,
        reason: str,
        *,
        request_fingerprint: str | None = None,
    ) -> ExecutionProjection:
        if not self._accepting:
            raise ServiceNotAccepting("Core service is not accepting commands")
        record = self._workers.get(str(execution_id))
        command = CoreCommand(
            command_key=command_key,
            execution_id=execution_id,
            kind=CommandKind.REQUEST_CANCEL,
            request_fingerprint=(
                sha256_bytes(canonical_json_bytes((command_key, reason)))
                if request_fingerprint is None
                else request_fingerprint
            ),
        )
        before = self._repository.query(execution_id)
        projection = self._repository.apply_command(command)
        command_fingerprint = command.fingerprint()
        if command_fingerprint in self._signaled_cancel_commands:
            return projection
        if before is not None and before.cancel_phase in {
            CancelPhase.CANCEL_REQUESTED,
            CancelPhase.CANCELLING,
        }:
            return projection
        if record is None:
            return projection
        self._signaled_cancel_commands.add(command_fingerprint)
        projection = self._repository.apply_observation(
            self._system_observation(
                record.context,
                WorkerObservationKind.CANCEL_STARTED,
                detail=reason,
            )
        )
        if self._signals is None:
            return projection
        try:
            self._signals.submit(
                lambda: self._signal_cancel(record, reason)
            )
        except (LaneCapacityExceeded, LaneNotAccepting):
            projection = self._repository.apply_observation(
                self._system_observation(
                    record.context,
                    WorkerObservationKind.CANCEL_FAILED,
                    detail="cancel signal capacity exhausted",
                )
            )
        return projection

    def _signal_cancel(self, record: _WorkerRecord, reason: str) -> None:
        try:
            observation = record.spec.adapter.request_cancel(record.context, reason)
            self.submit_worker_observation(observation)
        except (TerminalImmutable, StaleAttemptFence, ServiceNotStarted):
            return
        except ServiceNotAccepting as shutdown_error:
            self._record_health_issue(
                "cancel-callback-rejected", record.context, shutdown_error
            )
        except BaseException:
            try:
                self._emit_system(
                    record.context,
                    WorkerObservationKind.CANCEL_FAILED,
                    detail="cancel signal failed",
                )
            except BaseException as fallback_error:
                self._record_health_issue(
                    "cancel-failure-disposition-failed",
                    record.context,
                    fallback_error,
                )

    def wait_terminal(
        self,
        execution_id: ExecutionId,
        *,
        timeout: float,
        poll_interval: float = 0.01,
    ) -> ExecutionProjection:
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            projection = self.query(execution_id)
            if projection is None:
                raise RepositoryConflict(f"execution not found: {execution_id}")
            if projection.execution_phase is ExecutionPhase.TERMINAL:
                return projection
            if time.monotonic() >= deadline:
                raise TimeoutError(f"execution did not become terminal: {execution_id}")
            time.sleep(poll_interval)

    def stop(self, *, drain: bool, timeout: float) -> None:
        deadline = time.monotonic() + max(0.0, timeout)
        if self._control_thread is not None and current_thread() is self._control_thread:
            raise ServiceControlFailed("Core stop cannot wait on its control owner")

        leader = False
        lanes: BoundedWorkerLanes | None = None
        signals: WorkerLane | None = None
        with self._lifecycle_lock:
            if self._lifecycle_state is _LifecycleState.STOPPED:
                return
            if self._lifecycle_state is _LifecycleState.RUNNING:
                self._lifecycle_state = _LifecycleState.STOPPING
                self._accepting = False
                self._stop_future = Future()
                self._stop_shutdown_ready = Event()
                self._stop_deadline = deadline
                leader = True
                lanes = self._lanes
                signals = self._signals
                try:
                    self._control_queue.put_nowait(
                        _StopRequest(self._stop_future, self._stop_shutdown_ready)
                    )
                except Full as exc:
                    failure = ServiceControlFailed(
                        "reserved Core shutdown ingress exhausted"
                    )
                    self._stop_future.set_exception(failure)
                    self._stop_shutdown_ready.set()
                    raise failure from exc
                self._stop_enqueued = True
            stop_future = self._stop_future
            shutdown_ready = self._stop_shutdown_ready
        assert stop_future is not None
        assert shutdown_ready is not None

        if leader:
            try:
                if lanes is not None:
                    remaining = max(0.0, deadline - time.monotonic())
                    finalization_reserve = min(0.05, remaining / 2)
                    lanes.shutdown(
                        drain=drain,
                        timeout=(remaining - finalization_reserve) if drain else 0.0,
                        _deadline=deadline - finalization_reserve,
                    )
                if signals is not None:
                    signals.shutdown(drain=False, timeout=0.0, _deadline=deadline)
            except BaseException as exc:
                failure = ServiceControlFailed(
                    f"Core owner retirement failed: {type(exc).__name__}"
                )
                with self._lifecycle_lock:
                    if (
                        self._lifecycle_state is _LifecycleState.STOPPING
                        and self._stop_future is stop_future
                        and self._stop_retirement_failure is None
                    ):
                        self._stop_retirement_failure = failure
                raise failure from exc
            finally:
                shutdown_ready.set()

        remaining = deadline - time.monotonic()
        if remaining <= 0 and not stop_future.done():
            raise TimeoutError("Core service did not stop before its deadline")
        try:
            stop_future.result(timeout=max(0.0, remaining))
        except TimeoutError as exc:
            raise TimeoutError("Core service did not stop before its deadline") from exc

    def _interrupt_unreturned_workers(self) -> None:
        failures: list[BaseException] = []
        for record in tuple(self._workers.values()):
            try:
                projection = self._repository.query(record.context.execution_id)
                if (
                    projection is None
                    or projection.execution_phase is ExecutionPhase.TERMINAL
                ):
                    continue
                self._repository.apply_observation(
                    self._system_observation(
                        record.context,
                        WorkerObservationKind.INTERRUPTED,
                        detail="bounded Core shutdown",
                        outcome=TerminalOutcome(
                            TerminalState.INTERRUPTED,
                            "execution interrupted during bounded Core shutdown",
                            limitations=("worker thread was not claimed to be killed",),
                        ),
                    )
                )
            except (TerminalImmutable, StaleAttemptFence):
                continue
            except BaseException as exc:
                failures.append(exc)
                self._record_health_issue(
                    "worker-interruption-failed",
                    record.context,
                    exc,
                )
        if failures:
            raise ServiceControlFailed(
                f"failed to interrupt {len(failures)} Core worker(s)"
            )
