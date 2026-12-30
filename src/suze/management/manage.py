"""Async pipeline manager and state observer.

One event loop owns the manager. Pipelines are ``asyncio.Task`` objects.
Progress comes from ``PipelineObserver``, which is bound via contextvar and
fires from inside ``DataSource.fetch`` — no monitor thread, lock polling, or
state inference.

Results are returned by the task rather than retained in the status model.
For debugging, construct ``PipelineManager(capture_results=True)`` (or pass
``capture_result=True`` to ``start_pipeline`` / ``run_pipeline``) and consume
the retained result with ``take_pipeline_result``.
"""

import asyncio
import copy
import traceback
from collections import deque, defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Tuple

from suze.meta.observe import Observer, set_observer, reset_observer
from suze.meta.log import get_logger
from suze.core.request import DataRequest

logger = get_logger("manage")


class NodeStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    SKIPPED = "skipped"


class PipelineStatus(Enum):
    CREATED = "created"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


@dataclass
class NodeState:
    request_id: str
    source_id: str
    status: NodeStatus = NodeStatus.PENDING
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    error: Optional[str] = None
    dependencies: List[str] = field(default_factory=list)
    dependents: List[str] = field(default_factory=list)
    metadata: Dict[str, Any] = field(default_factory=dict)
    last_updated: datetime = field(default_factory=datetime.now)

    def to_dict(self) -> Dict[str, Any]:
        # Results are intentionally never included in node metadata. Copy all
        # mutable values so callers/listeners cannot mutate manager state.
        safe_meta = {
            key: copy.deepcopy(value)
            for key, value in self.metadata.items()
            if key != "result"
        }
        return {
            "request_id": self.request_id,
            "source_id": self.source_id,
            "status": self.status.value,
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "end_time": self.end_time.isoformat() if self.end_time else None,
            "duration": (
                (self.end_time - self.start_time).total_seconds()
                if self.start_time and self.end_time
                else None
            ),
            "error": self.error,
            "dependencies": copy.deepcopy(self.dependencies),
            "dependents": copy.deepcopy(self.dependents),
            "last_updated": self.last_updated.isoformat(),
            "metadata": safe_meta,
        }


@dataclass
class PipelineState:
    pipeline_id: str
    tail_request_id: str
    status: PipelineStatus = PipelineStatus.CREATED
    created_at: datetime = field(default_factory=datetime.now)
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    total_nodes: int = 0
    completed_nodes: int = 0
    failed_nodes: int = 0
    cancelled_nodes: int = 0
    execution_order: List[List[str]] = field(default_factory=list)
    node_states: Dict[str, NodeState] = field(default_factory=dict)
    # Populated only when result capture is explicitly enabled.
    result: Any = field(default=None, repr=False, compare=False)
    result_available: bool = field(default=False, repr=False, compare=False)
    error: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        completed_or_skipped = sum(
            1
            for ns in self.node_states.values()
            if ns.status in (NodeStatus.COMPLETED, NodeStatus.SKIPPED)
        )
        return {
            "pipeline_id": self.pipeline_id,
            "tail_request_id": self.tail_request_id,
            "status": self.status.value,
            "created_at": self.created_at.isoformat(),
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "completed_at": (
                self.completed_at.isoformat() if self.completed_at else None
            ),
            "duration": (
                (self.completed_at - self.started_at).total_seconds()
                if self.started_at and self.completed_at
                else None
            ),
            "progress": {
                "total": self.total_nodes,
                "completed": completed_or_skipped,
                "failed": self.failed_nodes,
                "cancelled": self.cancelled_nodes,
                "percentage": (
                    completed_or_skipped / self.total_nodes * 100
                    if self.total_nodes
                    else 0
                ),
            },
            "error": self.error,
            "node_summary": {
                nid: ns.to_dict() for nid, ns in self.node_states.items()
            },
            "execution_order": copy.deepcopy(self.execution_order),
            "metadata": copy.deepcopy(self.metadata),
        }


# can't be in observer.py because NodeStatus creates a cyclic dep
class PipelineObserver(Observer):
    """Receives ``fetch`` events and mutates ``PipelineState``. Single writer."""

    def __init__(self, manager: "PipelineManager", pipeline_id: str):
        self.manager = manager
        self.pipeline_id = pipeline_id
        self.state = manager.pipelines[pipeline_id]
        self.pause_event = asyncio.Event()
        self.pause_event.set()  # starts unpaused

    # --- pause checkpoint ---
    async def before_node(self, request):
        await self.pause_event.wait()

    # --- cache hit (short-circuit made visible) ---
    def cache_hit(self, request, value):
        self._mark_completed(request, cached=True)

    def node_started(self, request):
        node = self.state.node_states.get(request.request_id)
        if node is None or node.status in (
            NodeStatus.RUNNING,
            NodeStatus.COMPLETED,
            NodeStatus.SKIPPED,
            NodeStatus.FAILED,
            NodeStatus.CANCELLED,
        ):
            return
        now = datetime.now()
        node.status = NodeStatus.RUNNING
        node.start_time = now
        node.last_updated = now
        self.manager._notify(self.pipeline_id)

    def node_completed(self, request, result):
        self._mark_completed(request, cached=False)

    def node_failed(self, request, exc):
        node = self.state.node_states.get(request.request_id)
        if node is None or node.status in (
            NodeStatus.COMPLETED,
            NodeStatus.SKIPPED,
            NodeStatus.FAILED,
            NodeStatus.CANCELLED,
        ):
            return

        now = datetime.now()
        node.end_time = now
        node.last_updated = now
        node.error = str(exc) or type(exc).__name__
        if isinstance(exc, asyncio.CancelledError):
            node.status = NodeStatus.CANCELLED
            self.state.cancelled_nodes += 1
        else:
            node.status = NodeStatus.FAILED
            node.metadata["error_details"] = {
                "traceback": "".join(
                    traceback.format_exception(type(exc), exc, exc.__traceback__)
                ),
                "exception_type": type(exc).__name__,
                "timestamp": now.isoformat(),
            }
            self.state.failed_nodes += 1
        self.manager._notify(self.pipeline_id)

    def node_deduplicated(self, request, existing_task):
        node = self.state.node_states.get(request.request_id)
        if node is None:
            return
        node.metadata["deduplicated"] = True
        node.last_updated = datetime.now()
        self.manager._notify(self.pipeline_id)

    def _mark_completed(self, request, cached: bool):
        node = self.state.node_states.get(request.request_id)
        if node is None or node.status in (
            NodeStatus.SKIPPED,
            NodeStatus.FAILED,
            NodeStatus.CANCELLED,
            NodeStatus.COMPLETED,
        ):
            return

        now = datetime.now()
        node.status = NodeStatus.COMPLETED
        node.end_time = now
        node.last_updated = now
        # A previous manager version stored every node's full result here.
        # Remove that reserved key if an old/injected state is being reused.
        node.metadata.pop("result", None)
        if cached:
            node.metadata["cached"] = True
        if self.state.completed_nodes < self.state.total_nodes:
            self.state.completed_nodes += 1
        self.manager._notify(self.pipeline_id)


class PipelineManager:
    def __init__(self, capture_results: bool = False):
        self.pipelines: Dict[str, PipelineState] = {}
        # Tasks are retained only while they are running. The Task returned by
        # start_pipeline remains awaitable and carries its result for its owner.
        self._tasks: Dict[str, asyncio.Task] = {}
        self._observers: Dict[str, PipelineObserver] = {}
        self._status_listeners: List[Callable] = []
        # Requests are pipeline-scoped: request IDs may legitimately be reused
        # by independent pipelines without overwriting one another.
        self._requests: Dict[str, Dict[str, DataRequest]] = {}
        self.capture_results = capture_results
        self._capture_results_for: Dict[str, bool] = {}
        logger.info("PipelineManager initialized")

    # ---------- registration ----------

    def register_pipeline(self, tail_request: DataRequest) -> str:
        pipeline_id = tail_request.request_id
        if pipeline_id in self.pipelines:
            raise ValueError(
                f"Pipeline {pipeline_id} is already registered; "
                "remove it before registering another pipeline with that ID"
            )

        node_states, execution_order, requests = self._build_dag(tail_request)
        state = PipelineState(
            pipeline_id=pipeline_id,
            tail_request_id=tail_request.request_id,
            total_nodes=len(node_states),
            execution_order=execution_order,
            metadata={
                "request_id": tail_request.request_id,
                "stages": list(tail_request.stages.keys()),
                "cache_key": node_states[tail_request.request_id].metadata["cache_key"],
            },
        )
        state.node_states = node_states
        state.completed_nodes = sum(
            1
            for ns in node_states.values()
            if ns.status in (NodeStatus.COMPLETED, NodeStatus.SKIPPED)
        )

        self.pipelines[pipeline_id] = state
        self._requests[pipeline_id] = requests

        logger.info(
            f"Pipeline {pipeline_id} registered: {len(node_states)} nodes, "
            f"{state.completed_nodes} already cached"
        )
        self._notify(pipeline_id)
        return pipeline_id

    def _build_dag(
        self, request: DataRequest
    ) -> Tuple[Dict[str, NodeState], List[List[str]], Dict[str, DataRequest]]:
        node_states: Dict[str, NodeState] = {}
        adjacency: Dict[str, List[str]] = defaultdict(list)
        reverse: Dict[str, List[str]] = defaultdict(list)
        requests: Dict[str, DataRequest] = {}

        queue = deque([request])
        visited = set()
        while queue:
            current = queue.popleft()
            if current.request_id in visited:
                continue
            visited.add(current.request_id)
            current.validate()
            requests[current.request_id] = current
            node_states[current.request_id] = NodeState(
                request_id=current.request_id,
                source_id=current.source.source_id if current.source else "unknown",
                metadata={
                    "stages": list(current.stages),
                },
            )

            for dep in current.dependency_requirements:
                adjacency[dep.request_id].append(current.request_id)
                reverse[current.request_id].append(dep.request_id)
                node_states[current.request_id].dependencies.append(dep.request_id)
                if dep.request_id not in visited:
                    queue.append(dep)
                if dep.request_id not in node_states:
                    node_states[dep.request_id] = NodeState(
                        request_id=dep.request_id,
                        source_id=(dep.source.source_id if dep.source else "unknown"),
                        metadata={
                            "stages": list(dep.stages),
                        },
                    )

        for nid, deps in reverse.items():
            for dep_id in deps:
                node_states[dep_id].dependents.append(nid)

        # Validate the graph before hashing requests. Some request hash
        # implementations include dependency structure; hashing a cyclic
        # graph first can recurse forever (or raise RecursionError), masking
        # the actionable cycle diagnostic.
        order = self._calculate_execution_levels(adjacency, node_states.keys())
        for request_id, current in requests.items():
            node_states[request_id].metadata["cache_key"] = hash(current)
        return node_states, order, requests

    def _calculate_execution_levels(
        self, adjacency: Dict[str, List[str]], node_ids
    ) -> List[List[str]]:
        node_ids = list(node_ids)
        in_degree = {nid: 0 for nid in node_ids}
        for neighbors in adjacency.values():
            for neighbor in neighbors:
                in_degree[neighbor] = in_degree.get(neighbor, 0) + 1

        levels: List[List[str]] = []
        current = [nid for nid in node_ids if in_degree[nid] == 0]
        visited_count = 0
        while current:
            levels.append(current.copy())
            visited_count += len(current)
            nxt = []
            for nid in current:
                for neighbor in adjacency.get(nid, []):
                    in_degree[neighbor] -= 1
                    if in_degree[neighbor] == 0:
                        nxt.append(neighbor)
            current = nxt

        if visited_count != len(in_degree):
            blocked = [nid for nid, degree in in_degree.items() if degree > 0]
            raise ValueError(
                "Dependency cycle detected (or nodes blocked by a cycle): "
                + ", ".join(map(str, blocked))
            )
        return levels

    # ---------- execution ----------

    def start_pipeline(
        self, pipeline_id: str, *, capture_result: Optional[bool] = None
    ) -> asyncio.Task:
        """Schedule a pipeline and return its Task.

        Await the returned task to obtain the pipeline result. By default the
        manager does not keep a second reference to that result. Set
        ``capture_result=True`` to retain it for later debugging and retrieve it
        with ``take_pipeline_result``.
        """
        if pipeline_id not in self.pipelines:
            raise ValueError(f"Pipeline {pipeline_id} not found")
        existing = self._tasks.get(pipeline_id)
        if existing is not None:
            if not existing.done():
                raise RuntimeError(f"Pipeline {pipeline_id} already running")
            # A completed task's done callback may not have run yet. Finish
            # its cleanup before this ID is reused for another execution.
            self._on_task_done(pipeline_id, existing)

        state = self.pipelines[pipeline_id]
        self._reset_for_run(state)
        state.status = PipelineStatus.RUNNING
        state.started_at = datetime.now()
        state.completed_at = None
        state.error = None

        observer = PipelineObserver(self, pipeline_id)
        self._observers[pipeline_id] = observer
        should_capture = (
            self.capture_results if capture_result is None else capture_result
        )
        self._capture_results_for[pipeline_id] = should_capture

        task = asyncio.create_task(self._run(pipeline_id, observer))
        self._tasks[pipeline_id] = task
        task.add_done_callback(
            lambda finished, pid=pipeline_id: self._on_task_done(pid, finished)
        )
        self._notify(pipeline_id)
        return task

    async def run_pipeline(
        self, pipeline_id: str, *, capture_result: Optional[bool] = None
    ) -> Any:
        return await self.start_pipeline(
            pipeline_id, capture_result=capture_result
        )

    async def wait(self, pipeline_id: str, timeout: Optional[float] = None) -> Any:
        """Wait for a currently running pipeline.

        After completion, the returned Task from ``start_pipeline`` is the
        authoritative result handle. If debug capture was enabled, the stored
        result can instead be inspected with ``take_pipeline_result``.
        """
        task = self._tasks.get(pipeline_id)
        if task is None:
            state = self.pipelines.get(pipeline_id)
            if state is None:
                raise ValueError(f"Pipeline {pipeline_id} not found")
            if state.result_available:
                return state.result
            raise RuntimeError(
                f"Pipeline {pipeline_id} has no active task; await the Task "
                "returned by start_pipeline to retrieve its result"
            )
        return await asyncio.wait_for(asyncio.shield(task), timeout=timeout)

    async def _run(self, pipeline_id: str, observer: PipelineObserver):
        state = self.pipelines[pipeline_id]
        token = None
        tail = None
        try:
            token = set_observer(observer)
            tail = self._requests[pipeline_id][state.tail_request_id]
            result = await tail.fetch()
            state.status = PipelineStatus.COMPLETED
            if self._capture_results_for.get(pipeline_id, False):
                state.result = result
                state.result_available = True
            return result
        except asyncio.CancelledError as exc:
            state.status = PipelineStatus.CANCELLED
            state.error = str(exc) or state.error or "Cancelled"
            self._cancel_unfinished_nodes(state, state.error)
            raise
        except Exception as exc:
            state.status = PipelineStatus.FAILED
            state.error = str(exc) or type(exc).__name__
            # Data sources are expected to notify the observer, but a source
            # that raises before doing so must not leave its node PENDING.
            already_failed = any(
                node.status == NodeStatus.FAILED
                for node in state.node_states.values()
            )
            running_ids = {
                node_id
                for node_id, node in state.node_states.items()
                if node.status == NodeStatus.RUNNING
            }
            # A request fetch commonly marks its parent RUNNING before it
            # starts fetching dependencies. Thus one failing dependency can
            # coexist with one or more RUNNING ancestors. The unambiguous
            # candidates are RUNNING nodes whose own dependencies have all
            # reached terminal states. Ancestors waiting on unfinished
            # dependencies are excluded. Exactly one candidate can be
            # attributed; multiple candidates remain intentionally ambiguous.
            terminal_node_statuses = {
                NodeStatus.COMPLETED,
                NodeStatus.SKIPPED,
                NodeStatus.FAILED,
                NodeStatus.CANCELLED,
            }
            running_frontier = [
                node_id
                for node_id in running_ids
                if all(
                    state.node_states[dependency_id].status
                    in terminal_node_statuses
                    for dependency_id in state.node_states[node_id].dependencies
                )
            ]
            if not already_failed and len(running_frontier) == 1:
                failed_request = self._requests[pipeline_id].get(
                    running_frontier[0]
                )
                if failed_request is not None:
                    observer.node_failed(failed_request, exc)
            elif not already_failed and not running_ids and tail is not None:
                # Covers failures before a source emitted node_started().
                tail_node = state.node_states.get(state.tail_request_id)
                if tail_node is not None and tail_node.status not in (
                    NodeStatus.COMPLETED,
                    NodeStatus.SKIPPED,
                    NodeStatus.FAILED,
                    NodeStatus.CANCELLED,
                ):
                    observer.node_failed(tail, exc)
            # If several independent frontier nodes are still RUNNING and
            # none reported a failure, the observer contract does not provide
            # enough information to attribute the exception safely. See the
            # xfailed regression test.
            logger.error(f"Pipeline {pipeline_id} failed: {exc}")
            logger.error(traceback.format_exc())
            return None
        finally:
            if token is not None:
                reset_observer(token)
            state.completed_at = datetime.now()
            self._finalize(pipeline_id)
            self._notify(pipeline_id)
            # Task/result and observer references are released by the done
            # callback, which also handles cancellation before this coroutine
            # gets its first step.

    def _on_task_done(self, pipeline_id: str, task: asyncio.Task) -> None:
        """Finalize fallback state and release references for this exact Task."""
        # An older Task's callback must never clean up a newer run that reused
        # the same pipeline ID.
        if self._tasks.get(pipeline_id) is not task:
            return
        state = self.pipelines.get(pipeline_id)
        if state is not None and state.status in (
            PipelineStatus.RUNNING,
            PipelineStatus.PAUSED,
        ):
            if task.cancelled():
                state.status = PipelineStatus.CANCELLED
                state.error = state.error or "Cancelled"
                self._cancel_unfinished_nodes(state, state.error)
            else:
                exc = task.exception()
                state.status = PipelineStatus.FAILED if exc else PipelineStatus.COMPLETED
                if exc is not None:
                    state.error = str(exc) or type(exc).__name__
            state.completed_at = datetime.now()
            self._finalize(pipeline_id)
            self._notify(pipeline_id)

        self._tasks.pop(pipeline_id, None)
        self._observers.pop(pipeline_id, None)
        self._capture_results_for.pop(pipeline_id, None)

    def _reset_for_run(self, state: PipelineState) -> None:
        """Preserve successful/cached nodes and reset failed/skipped nodes for retry."""
        state.completed_nodes = 0
        state.failed_nodes = 0
        state.cancelled_nodes = 0
        state.result = None
        state.result_available = False

        for node in state.node_states.values():
            if node.status in (
                NodeStatus.FAILED,
                NodeStatus.CANCELLED,
                NodeStatus.SKIPPED,
            ):
                node.status = NodeStatus.PENDING
                node.start_time = None
                node.end_time = None
                node.error = None
                node.metadata.pop("error_details", None)
                node.metadata.pop("cached", None)
                node.metadata.pop("deduplicated", None)
                node.last_updated = datetime.now()
            elif node.status == NodeStatus.COMPLETED:
                state.completed_nodes += 1

    def _finalize(self, pipeline_id: str):
        state = self.pipelines[pipeline_id]
        if state.status == PipelineStatus.FAILED:
            self._mark_failed_descendants(pipeline_id)
        logger.info(
            f"Pipeline {pipeline_id} finalized: {state.status.value} "
            f"({state.completed_nodes} ok / {state.failed_nodes} failed / "
            f"{state.cancelled_nodes} cancelled / "
            f"{self._count_skipped(pipeline_id)} skipped)"
        )

    def _mark_failed_descendants(self, pipeline_id: str):
        state = self.pipelines[pipeline_id]
        failed = {
            nid
            for nid, node in state.node_states.items()
            if node.status == NodeStatus.FAILED
        }
        if not failed:
            return

        to_skip = set()
        for failed_id in failed:
            queue = deque(state.node_states[failed_id].dependents)
            while queue:
                dependent_id = queue.popleft()
                if dependent_id not in to_skip:
                    to_skip.add(dependent_id)
                    queue.extend(state.node_states[dependent_id].dependents)

        now = datetime.now()
        failed_label = ", ".join(sorted(map(str, failed)))
        for node_id in to_skip:
            node = state.node_states[node_id]
            if node.status in (NodeStatus.PENDING, NodeStatus.RUNNING):
                node.status = NodeStatus.SKIPPED
                node.error = f"Dependency failed: {failed_label}"
                node.end_time = now
                node.last_updated = now

    def _count_skipped(self, pipeline_id: str) -> int:
        return sum(
            1
            for node in self.pipelines[pipeline_id].node_states.values()
            if node.status == NodeStatus.SKIPPED
        )

    def _cancel_unfinished_nodes(self, state: PipelineState, reason: str) -> None:
        now = datetime.now()
        for node in state.node_states.values():
            if node.status in (NodeStatus.PENDING, NodeStatus.RUNNING):
                node.status = NodeStatus.CANCELLED
                node.error = reason
                node.end_time = now
                node.last_updated = now
                state.cancelled_nodes += 1

    # ---------- control ----------

    def pause_pipeline(self, pipeline_id: str):
        observer = self._observers.get(pipeline_id)
        if observer is None:
            raise ValueError(f"Pipeline {pipeline_id} not running")
        observer.pause_event.clear()
        self.pipelines[pipeline_id].status = PipelineStatus.PAUSED
        self._notify(pipeline_id)

    def resume_pipeline(self, pipeline_id: str):
        observer = self._observers.get(pipeline_id)
        if observer is None:
            raise ValueError(f"Pipeline {pipeline_id} not running")
        observer.pause_event.set()
        self.pipelines[pipeline_id].status = PipelineStatus.RUNNING
        self._notify(pipeline_id)

    async def cancel_pipeline(self, pipeline_id: str, reason: str = "Cancelled"):
        task = self._tasks.get(pipeline_id)
        state = self.pipelines.get(pipeline_id)
        if task is None or state is None or task.done():
            return

        state.error = reason
        task.cancel(reason)
        try:
            await task
        except asyncio.CancelledError:
            pass
        except Exception:
            # _run normally contains pipeline exceptions; keep cancellation
            # cleanup deterministic if a future implementation lets one out.
            logger.exception(f"Unexpected task error while cancelling {pipeline_id}")

        # A task can be cancelled before its coroutine gets its first turn.
        # In that case _run's finally block is never entered.
        if state.status in (PipelineStatus.RUNNING, PipelineStatus.PAUSED):
            state.status = PipelineStatus.CANCELLED
            state.error = reason
            self._cancel_unfinished_nodes(state, reason)
            state.completed_at = datetime.now()
            self._finalize(pipeline_id)
            self._notify(pipeline_id)
        if self._tasks.get(pipeline_id) is task:
            self._tasks.pop(pipeline_id, None)
            self._observers.pop(pipeline_id, None)
            self._capture_results_for.pop(pipeline_id, None)

    stop_pipeline = cancel_pipeline

    # ---------- introspection ----------

    def get_pipeline_status(self, pipeline_id: str) -> Dict[str, Any]:
        state = self.pipelines.get(pipeline_id)
        if state is None:
            raise ValueError(f"Pipeline {pipeline_id} not found")
        return state.to_dict()

    def get_all_pipelines_status(self) -> Dict[str, Any]:
        return {
            "total": len(self.pipelines),
            "pipelines": {
                pipeline_id: state.to_dict()
                for pipeline_id, state in self.pipelines.items()
            },
        }

    def get_node_details(self, pipeline_id: str, node_id: str) -> Dict[str, Any]:
        state = self.pipelines.get(pipeline_id)
        if state is None:
            raise ValueError(f"Pipeline {pipeline_id} not found")
        node = state.node_states.get(node_id)
        if node is None:
            raise ValueError(f"Node {node_id} not found")
        details = node.to_dict()
        details["pipeline_id"] = pipeline_id
        details["pipeline_status"] = state.status.value
        return details

    def take_pipeline_result(self, pipeline_id: str) -> Any:
        """Return and release an explicitly captured pipeline result."""
        state = self.pipelines.get(pipeline_id)
        if state is None:
            raise ValueError(f"Pipeline {pipeline_id} not found")
        if not state.result_available:
            raise ValueError(
                f"No retained result for pipeline {pipeline_id}; "
                "enable capture_results to retain it for debugging"
            )
        result = state.result
        state.result = None
        state.result_available = False
        return result

    def get_pipeline_visualization_data(self, pipeline_id: str) -> Dict[str, Any]:
        state = self.pipelines.get(pipeline_id)
        if state is None:
            raise ValueError(f"Pipeline {pipeline_id} not found")
        nodes = [
            {
                "id": node_id,
                "label": f"{node.source_id}\n{node_id[:8]}",
                "status": node.status.value,
                "source_id": node.source_id,
            }
            for node_id, node in state.node_states.items()
        ]
        edges = [
            {"from": dependency, "to": node_id}
            for node_id, node in state.node_states.items()
            for dependency in node.dependencies
        ]
        timeline = [
            {
                "batch": index + 1,
                "nodes": copy.deepcopy(batch),
                "status": self._batch_status(state, batch),
            }
            for index, batch in enumerate(state.execution_order)
        ]
        return {
            "pipeline_id": pipeline_id,
            "status": state.status.value,
            "nodes": nodes,
            "edges": edges,
            "timeline": timeline,
        }

    def _batch_status(self, state: PipelineState, batch: List[str]) -> str:
        statuses = [state.node_states[node_id].status for node_id in batch]
        if any(status == NodeStatus.FAILED for status in statuses):
            return "failed"
        if all(
            status in (NodeStatus.COMPLETED, NodeStatus.SKIPPED)
            for status in statuses
        ):
            return "completed"
        if any(status == NodeStatus.RUNNING for status in statuses):
            return "running"
        if any(status == NodeStatus.CANCELLED for status in statuses):
            return "cancelled"
        return "pending"

    def register_status_listener(self, callback: Callable) -> Callable[[], None]:
        """Register a listener and return an unsubscribe function."""
        self._status_listeners.append(callback)

        def unsubscribe() -> None:
            self.unregister_status_listener(callback)

        return unsubscribe

    def unregister_status_listener(self, callback: Callable) -> bool:
        try:
            self._status_listeners.remove(callback)
        except ValueError:
            return False
        return True

    def _notify(self, pipeline_id: str):
        state = self.pipelines.get(pipeline_id)
        if state is None:
            return
        snapshot = state.to_dict()
        for callback in tuple(self._status_listeners):
            try:
                # Isolate listeners from both internal state and one another.
                callback(pipeline_id, copy.deepcopy(snapshot))
            except Exception as exc:
                logger.error(f"Status listener failed: {exc}")

    def remove_pipeline(self, pipeline_id: str) -> None:
        """Forget a finished pipeline and release its retained request graph."""
        state = self.pipelines.get(pipeline_id)
        if state is None:
            raise ValueError(f"Pipeline {pipeline_id} not found")
        task = self._tasks.get(pipeline_id)
        if task is not None and not task.done():
            raise RuntimeError(f"Pipeline {pipeline_id} is still running")

        self._tasks.pop(pipeline_id, None)
        self._observers.pop(pipeline_id, None)
        self._requests.pop(pipeline_id, None)
        self._capture_results_for.pop(pipeline_id, None)
        self.pipelines.pop(pipeline_id, None)


def sync_run(request: DataRequest) -> Any:
    """Blocking convenience for scripts and REPLs."""

    async def _run():
        manager = PipelineManager()
        pipeline_id = manager.register_pipeline(request)
        result = await manager.run_pipeline(pipeline_id)
        state = manager.pipelines[pipeline_id]
        if state.status != PipelineStatus.COMPLETED:
            raise RuntimeError(
                f"Pipeline {pipeline_id} ended with {state.status.value}: {state.error}"
            )
        return result

    return asyncio.run(_run())
