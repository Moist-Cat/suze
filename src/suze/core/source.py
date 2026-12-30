"""Data Source Abstraction Framework for Asynchronous Data Processing.

This module provides a flexible, extensible framework for defining data sources
with support for caching, rate limiting, transformation pipelines, and multiple
data formats. It implements a stage-based execution model where data flows through
configurable processing stages.

Key Components:
    - DataSource: Abstract base class defining the core data fetching pipeline
    - Multiplexer: Merges data from multiple dependencies
    - Demultiplexer: Splits one request into multiple parallel requests
    - WebDataSource: HTTP/HTTPS data source with session management
    - FileDataSource: Local file data source with format detection

The framework supports:
    - Asynchronous operations with asyncio
    - Multi-stage data processing pipelines
    - Pluggable caching backends (memory, filesystem)
    - Rate limiting and concurrency control
    - Comprehensive metrics collection
    - Extensible stage registries
"""

from abc import ABC
from dataclasses import replace
from typing import Any, Dict, Optional, Callable, ClassVar, TYPE_CHECKING
from pathlib import Path
import asyncio
import time
import functools
import logging
import traceback
import inspect

try:
    import aiohttp
except ImportError:
    aiohttp = None
from opentelemetry import trace, metrics
from opentelemetry.trace import StatusCode, NoOpTracerProvider
from opentelemetry.metrics import Counter, Histogram, ObservableGauge, NoOpMeterProvider

from suze.core.cache import CacheBackend, FileCache, NoCache
from suze.builtins.search import (
    binary_search,
    linear_search,
    text_search,
    html_search,
)
from suze.config import CACHE_DIR, instance_name
from suze.builtins.loaders import (
    flatten,
    select,
    merge_all,
    split_loader,
    http_loader,
    pipe_loader,
)
from suze.builtins.transform import drop_transform, rename_transform
from suze.builtins.file_io import FileLoader
from suze.builtins.formats import Format
from suze.builtins.storage import Storage
from suze.builtins.utils import rolling_hash
from suze.builtins.enforce import validate_stage
from suze.builtins.sink import pipe_sink
from suze.core.rate import WindowRateLimiter
from suze.core.registries import Registry
from suze.core.request import DataRequest
from suze.meta.log import get_logger, logged
from suze.meta.metrics import start_noop_span
from suze.meta.observe import get_observer
from suze.core import mod_name

if TYPE_CHECKING:
    from suze.warehouse.base import Warehouse


file_name = mod_name.derive("source", "file")
logger_name = file_name.derive("logger")

logger = get_logger(logger_name.v)


# Decorators for instrumentation
@logged
class DataSource(ABC):
    """Abstract base class for all data sources with comprehensive logging.

    This class implements a stage-based data processing pipeline with built-in
    caching, rate limiting, and metrics collection. It provides a flexible
    framework for fetching and processing data from various sources.

    Attributes:
        cache: Shared memory cache instance for all data sources
        source_id: Unique identifier for this data source
        rate_limiter: Controls request concurrency and rate limiting
        lock: Asynchronous lock for thread-safe operations
        logger: Logger instance for this data source
        stages: List of stage names in the processing pipeline
        regs: Dictionary of stage registries for pluggable functionality
        metrics: Dictionary containing performance and operational metrics

    Example:
        >>> class MyDataSource(DataSource):
        ...     def __init__(self, source_id: str):
        ...         super().__init__(source_id)
        ...         # Register custom loaders, searchers, etc.
        ...
        >>> ds = MyDataSource("my-api")
        >>> result = await ds.fetch(request)
    """

    # nothing is cached by default
    cache = NoCache()
    _source_counter: ClassVar[int] = 0

    def __new__(cls, *args, **kwargs):
        instance = super().__new__(cls)
        if not hasattr(cls, "cls_name"):
            cls.cls_name = file_name.derive(instance.__class__.__name__, "class")

        return instance

    def __init__(
        self,
        source_id: str | None = None,
        cache: Optional[CacheBackend] = None,
        rate_limiter=None,
        stages=None,
    ):
        """Initialize a data source with caching and rate limiting support.

        Args:
            source_id: Unique identifier for this data source (used in logging
                       and cache paths)
            cache: Cache backend instance. If None, uses the shared memory cache.
                   Can be FileCache for persistent storage or MemCache for
                   in-memory caching.
            rate_limiter: Rate limiter instance controlling request frequency.
                         Defaults to asyncio.Semaphore(1) for serial execution.

        """

        if not source_id:
            cls = type(self)
            if "_source_counter" not in cls.__dict__:
                cls._source_counter = 0
            n = cls._source_counter
            cls._source_counter += 1
            source_id = f"{cls.__name__}{n}"

        self.source_id = source_id
        if cache is not None:
            self.cache = cache
        # only one instance requesting data at the time
        if rate_limiter is None:
            self.rate_limiter = asyncio.Semaphore(1)
        else:
            self.rate_limiter = rate_limiter
        self.lock = asyncio.Lock()
        self._inflight: Dict[int, asyncio.Future] = {}

        # load from external source
        # filter (might change dimension size)
        # validate against schema (might change dimension size if errors are not fatal)
        # make changes (should not change dimension size)
        # drop irrelevant data
        # rename columns to comply with the next API
        # pipe the results to another source
        self.stages = []
        default_stages = stages or [
            "load",
            "search",
            "validate",
            "transform",
            "drop",
            "rename",
            "pipe",
        ]

        # Initialize metrics collection
        self.metrics = {
            "requests_total": 0,
            "requests_failed": 0,
            "total_execution_time": 0.0,
            "dependency_resolution_time": 0.0,
            "rate_limit_wait_time": 0.0,
            "stage_times": {},
            "stage_counts": {},
        }

        # Initialize stage definitions
        self.regs = {}
        for stage_name in default_stages:
            self.register_stage(stage_name)

        self.regs["load"].register("default", pipe_loader)
        self.regs["validate"].register("default", validate_stage)
        self.regs["drop"].register("default", drop_transform)
        self.regs["rename"].register("default", rename_transform)
        self.regs["pipe"].register("default", pipe_sink)

        self._tracer = trace.get_tracer(self.__class__.__name__)
        self._meter = metrics.get_meter(self.__class__.__name__)
        self._init_metrics()

        # Log initialization with telemetry context
        self.logger.debug(
            f"Initialized data source: {source_id}",
            extra={
                "datasource_id": source_id,
                "cache_type": self.cache.__class__.__name__,
                "stages": self.stages,
            },
        )

    def _init_metrics(self):
        """Initialize OpenTelemetry metrics for this datasource"""
        # Request counters
        self._requests_total_counter = self._meter.create_counter(
            name="datasource.requests.total",
            description="Total number of data source requests",
            unit="1",
        )

        self._requests_failed_counter = self._meter.create_counter(
            name="datasource.requests.failed",
            description="Number of failed data source requests",
            unit="1",
        )

        # Execution time histograms
        self._total_execution_time_histogram = self._meter.create_histogram(
            name="datasource.execution.time",
            description="Total execution time per request",
            unit="s",
        )

        self._total_result_size_bytes = self._meter.create_histogram(
            name="datasource.result.size",
            description="Total result size per request",
            unit="bytes",
        )

        self._total_result_count = self._meter.create_histogram(
            name="datasource.result.count",
            description="Total number of items per request",
            unit="1",
        )

        self._stage_time_histogram = self._meter.create_histogram(
            name="datasource.stage.time",
            description="Execution time per stage",
            unit="s",
        )

        self._dependency_resolution_histogram = self._meter.create_histogram(
            name="datasource.dependency.resolution.time",
            description="Time spent resolving dependencies",
            unit="s",
        )

        self._rate_limit_wait_histogram = self._meter.create_histogram(
            name="datasource.rate_limit.wait.time",
            description="Time spent waiting due to rate limiting",
            unit="s",
        )

    def _record_metric(
        self, metric_name: str, value: float = 1, attributes: Dict[str, Any] = None
    ):
        """Record a metric with OpenTelemetry"""
        metric_attr = {"datasource.id": self.source_id, "component": "datasource"}
        if attributes:
            metric_attr.update(attributes)

        metric = getattr(self, f"_{metric_name}")
        if isinstance(metric, Counter):
            metric.add(value, metric_attr)
        elif isinstance(metric, Histogram):
            metric.record(value, metric_attr)

    def __str__(self):
        """Return string representation of the data source.

        Returns:
            String in format "<ClassName>" to avoid cache key collisions
            with detailed string representations.
        """
        return f"<{self.__class__.__name__}>"

    # necessary to avoid cache misses
    __repr__ = __str__

    def __hash__(self):
        return rolling_hash(self.source_id)

    def register_stage(self, stage_name, after=None, default=None):
        """Register a new stage in the processing pipeline.

        Args:
            stage_name: Name of the stage to register
            after: Name of the stage after which to insert the new stage.
                   If None, appends to the end of the pipeline.

        Example:
            >>> ds = DataSource("test")
            >>> ds.register_stage("enrich", after="load")
            >>> # Now stages are: ["load", "enrich", "search", ...]
        """
        if after is None:
            idx = len(self.stages)
        else:
            idx = self.stages.index(after) + 1
        self.stages.insert(idx, stage_name)
        self.metrics["stage_times"][stage_name] = 0.0
        self.metrics["stage_counts"][stage_name] = 0
        self.regs[stage_name] = Registry()

        if default is not None:
            self.register_strategy(stage_name, default)

    def register_strategy(self, stage_name, fn, label="default"):
        self.regs[stage_name].register(label, fn)

    async def _execute_stage(
        self,
        stage_name: str,
        data: Optional[Any],
        request: DataRequest,
        dependencies: dict,
    ) -> Any:
        """Execute a single stage in the processing pipeline.

        This method orchestrates the execution of a specific stage, handling
        parameter resolution, function lookup, and execution. It supports
        class-level overrides and request-specific configurations.

        Args:
            stage_name: Name of the stage to execute
            data: Input data from previous stage (None for first stage)
            request: DataRequest containing stage configurations
            dependencies: Dictionary of resolved dependencies from other
                         data sources

        Returns:
            Processed data from this stage

        Raises:
            KeyError: If required parameters are missing
            TypeError: If the stage function is not callable
            RuntimeError: If stage execution fails
        """
        stage_start = time.time()

        # Add stage-specific attributes to span
        current_span = trace.get_current_span()
        if current_span:
            current_span.set_attribute("datasource.request.stage", stage_name)
            current_span.set_attribute(
                "datasource.request.stage_number",
                list(request.stages).index(stage_name),
            )

        if stage_name not in request.stages:
            return data
        stage = request.stages[stage_name]
        user_strategy = stage.strategy
        kwargs = dict(stage.parameters)  # copy, handlers mutate
        data_format = "default"

        # Class-level overrides still apply for type and param preparation
        get_type = f"get_{stage_name}_type"
        get_params = f"get_{stage_name}_params"
        if hasattr(self, get_type):
            data_format = await getattr(self, get_type)(kwargs, dependencies)
        if hasattr(self, get_params):
            kwargs = await getattr(self, get_params)(kwargs, dependencies)

        # A user-specified strategy wins over dynamic format detection
        if user_strategy is not None and isinstance(user_strategy, str):
            func = self.regs[stage_name].get(user_strategy)
        elif user_strategy and isinstance(user_strategy, Callable):
            func = user_strategy
        else:
            func = self.regs[stage_name].get(data_format)

        if func is None:
            self.logger.debug(
                "No executor defined for stage %s of %s",
                stage_name,
                self.source_id,
            )
            if kwargs:
                raise ValueError(
                    f"({self.source_id}, {request.request_id}) Parameters provided for {stage_name} but no strategy set"
                )
            return data
        # Prepare arguments
        # For load stage, no input data, and await
        name: str = "(default or lambda)"
        if hasattr(func, "__name__") and func.__name__ != "<lambda>":
            name = func.__name__
            current_span.set_attribute("datasource.stage.strategy", func.__name__)

        self.logger.info(
            "EXEC: %s, %s, %s, %s", self.source_id, request.request_id, stage_name, name
        )

        if stage_name == "load":
            if inspect.iscoroutinefunction(func):
                result = await func(**kwargs)
            else:
                result = func(**kwargs)
        elif stage_name == "pipe" and inspect.iscoroutinefunction(func):
            result = await func(data, dependencies, **kwargs)
        else:
            # All other stages receive data from previous stage
            # and dependencies, and operations are done in-memory
            if inspect.iscoroutinefunction(func):
                raise ValueError(
                    f"({func}) async functions are not allowed outside load/sink"
                )
            parameters = inspect.signature(func).parameters

            if len(parameters) == 1:
                result = func(data)
            else:
                result = func(data, dependencies, **kwargs)

        # Record stage metrics
        stage_time = time.time() - stage_start
        if stage_name not in self.metrics["stage_times"]:
            self.metrics["stage_times"][stage_name] = 0
            self.metrics["stage_counts"][stage_name] = 0
        self.metrics["stage_times"][stage_name] += stage_time
        self.metrics["stage_counts"][stage_name] += 1

        if request.enable_telemetry:
            self._record_metric(
                "stage_time_histogram",
                stage_time,
                {"stage": stage_name, "status": "success"},
            )

        return result

    async def fetch(self, request: DataRequest = None) -> Any:
        """Fetch data with caching support and detailed logging.

        This is the main entry point for data retrieval. It implements:
        1. Cache lookup with cache key based on request hash
        2. Dependency resolution
        3. Stage-by-stage pipeline execution
        4. Result caching
        5. Comprehensive metrics collection

        Args:
            request: DataRequest object containing stage configurations and
                    dependencies. Can also be a dict which will be converted
                    to a DataRequest.

        Returns:
            The processed data from the pipeline

        Raises:
            Exception: Any exception raised during data fetching, with
                      detailed logging context

        Example:
            >>> ds = DataSource("test")
            >>> request = DataRequest(stages={
            ...     "load": {"strategy": "default", "parameters": {...}},
            ...     "search": {"strategy": "linear", "parameters": {...}}
            ... })
            >>> result = await ds.fetch(request)
        """

        if isinstance(request, dict):
            request = DataRequest(stages=request)
        elif request is None:
            request = DataRequest(stages={})

        request.bind(self)

        obs = get_observer()
        if obs is not None:
            await obs.before_node(request)

        request_id = request.request_id

        self.logger.info("BEGIN %s request from %s", request_id, self.source_id)

        # Record request start
        fetch_start = time.time()
        self.metrics["requests_total"] += 1

        cache_key = hash(request)

        log_context = {
            "datasource_id": self.source_id,
            "cache_key": cache_key,
            "request_id": request_id,
            "parameters": {
                k: v
                for k, v in request.stages.items()
                if k not in {"password", "api_key"}
            },
        }

        # Try cache first
        if self.cache is not None:
            cached = self.cache.get(cache_key)
            if cached is not None:
                if obs is not None:
                    obs.cache_hit(request, cached)
                if request.enable_telemetry:
                    self._record_metric(
                        "total_execution_time_histogram",
                        time.time() - fetch_start,
                        {"status": "cache_hit", "request.id": request_id},
                    )
                return cached

        # ---- singleflight: deduplicate in-flight work for this key ----
        # This is what makes `gather`/`TaskGroup` safe: when the same logical
        # request appears on multiple DAG branches, exactly one pipeline runs
        # and the rest await its result. The cache check above is a fast path;
        # this is the actual correctness guarantee.
        async with self.lock:
            fut = self._inflight.get(cache_key)
            is_leader = fut is None
            if is_leader:
                fut = asyncio.get_running_loop().create_future()
                self._inflight[cache_key] = fut
                # Consume exception to suppress "Future exception was never
                # retrieved" if every waiter ends up cancelled.
                fut.add_done_callback(lambda f: f.cancelled() or f.exception())

        if not is_leader:
            result = await fut
            if obs is not None:
                obs.cache_hit(request, result)  # effectively a dedup hit
            if request.enable_telemetry:
                self._record_metric(
                    "total_execution_time_histogram",
                    time.time() - fetch_start,
                    {"status": "cache_hit", "request.id": request_id},
                )
            return result

        try:
            result = await self._do_fetch(request, cache_key, fetch_start, obs)
            if not fut.done():
                fut.set_result(result)
            return result
        except asyncio.CancelledError:
            if not fut.done():
                fut.cancel()
            raise
        except BaseException as e:
            if not fut.done():
                fut.set_exception(e)
            raise
        finally:
            async with self.lock:
                self._inflight.pop(cache_key, None)

    async def _do_fetch(
        self,
        request: DataRequest,
        cache_key: int,
        fetch_start: float,
        obs,
    ) -> Any:
        """Leader path: span tree + dependency resolution + pipeline."""
        request_id = request.request_id
        log_context = {
            "datasource_id": self.source_id,
            "cache_key": cache_key,
            "request_id": request_id,
            "parameters": {
                k: v
                for k, v in request.stages.items()
                if k not in {"password", "api_key"}
            },
        }

        # Start parent span BEFORE dependency resolution so that
        # each dependency's `datasource.fetch` span nests under this one,
        # making the DAG visible in the trace tree.
        span_instance = start_noop_span()
        if request.enable_telemetry:
            self._record_metric("requests_total_counter", 1)
            span_instance = self._tracer.start_as_current_span("datasource.fetch")

        with span_instance as span:
            span.set_attribute("datasource.id", self.source_id)
            span.set_attribute("datasource.request.id", str(request_id))
            span.set_attribute(
                "datasource.request.num_dependencies",
                len(request.dependency_requirements),
            )

            # Fetch dependencies after checking our own cache
            # to avoid unecessary loads
            #
            # ---- dependencies: concurrent via TaskGroup ----
            # Contextvars propagate into each task, so each dep's
            # `datasource.fetch` span nests under the parent span above.
            dependencies: dict = {}
            dep_resolution_time = 0.0
            if request.dependency_requirements:
                dep_resolution_start = time.time()
                tasks = []
                async with asyncio.TaskGroup() as tg:
                    for dep_req in request.dependency_requirements:
                        tasks.append(tg.create_task(dep_req.fetch()))

                for dep_req, task in zip(request.dependency_requirements, tasks):
                    rid = dep_req.request_id
                    if rid in dependencies:
                        msg = (f"Duplicate request {rid} on {self.source_id}",)
                        raise ValueError(msg)
                    dependencies[rid] = task.result()

                dep_resolution_time = time.time() - dep_resolution_start
                self.metrics["dependency_resolution_time"] += dep_resolution_time
                if request.enable_telemetry:
                    self._record_metric(
                        "dependency_resolution_histogram",
                        dep_resolution_time,
                        {
                            "num_dependencies": len(request.dependency_requirements),
                            "request.id": request_id,
                        },
                    )

            rate_limit_start = time.time()

            # Fetch from source with rate limiting
            async with self.rate_limiter:
                # Start time after deps have been resolved
                # And we are not blocked by the rate limiter
                # To measure our performance in isolation
                rate_limit_wait = time.time() - rate_limit_start
                self.metrics["rate_limit_wait_time"] += rate_limit_wait

                if request.enable_telemetry:
                    self._record_metric(
                        "rate_limit_wait_histogram", rate_limit_wait, {}
                    )

                execution_start = time.time()
                stage_name = None
                if obs is not None:
                    obs.node_started(request)

                try:
                    self.logger.info(
                        "FETCH: %s, %s",
                        self.source_id,
                        request.request_id,
                        extra=log_context,
                    )

                    data = None
                    for stage_name in request.stages:
                        stage_span_instance = start_noop_span()
                        if request.enable_telemetry:
                            stage_span_instance = self._tracer.start_as_current_span(
                                f"datasource.request.stage.{stage_name}"
                            )

                        with stage_span_instance as stage_span:
                            stage_span.set_attribute(
                                "datasource.request.stage", stage_name
                            )
                            stage_span.set_attribute(
                                "datasource.request.stage_number",
                                list(request.stages).index(stage_name),
                            )

                            data = await self._execute_stage(
                                stage_name, data, request, dependencies
                            )
                            if data is not None:
                                try:
                                    data_size = len(str(data))
                                    stage_span.set_attribute("result.size", data_size)
                                except Exception:
                                    pass

                    # Cache the result
                    if self.cache is not None:
                        self.cache.set(cache_key, data)
                    else:
                        self.logger.warning("No cache set for %s", self.source_id)

                    execution_time = time.time() - execution_start
                    total_time = time.time() - fetch_start

                    self.metrics["total_execution_time"] += execution_time

                    if request.enable_telemetry:
                        self._record_metric(
                            "total_execution_time_histogram",
                            execution_time,
                            {
                                "status": "success",
                                "cache_hit": False,
                                "request.id": request_id,
                            },
                        )

                    # final data_size not stage data_size
                    data_size = len(str(data)) if data else 0
                    m = "bytes"

                    if request.enable_telemetry:
                        self._record_metric(
                            "total_result_size_bytes",
                            data.__sizeof__(),
                            {"request.id": request_id},
                        )

                        if hasattr(data, "__len__") and not isinstance(data, str):
                            data_size = len(data)
                            m = "records"
                            self._record_metric(
                                "total_result_count",
                                len(data),
                                {"request.id": request_id},
                            )

                    self.logger.info(
                        f"Successfully fetched {data_size} {m} from {self.source_id} "
                        f"in {total_time:.2f}s (execution: {execution_time:.2f}s)",
                        extra={
                            **log_context,
                            "data_size": data_size,
                            "total_time": total_time,
                            "execution_time": execution_time,
                            "cache_hit": False,
                            "num_stages": len(self.stages),
                            "dependency_resolution_time": (
                                dep_resolution_time
                                if "dep_resolution_time" in locals()
                                else 0
                            ),
                            "rate_limit_wait": rate_limit_wait,
                        },
                    )

                    if obs is not None:
                        obs.node_completed(request, data)

                    self.logger.info("END %s, %s", self.source_id, request_id)
                    return data

                except Exception as e:
                    self.metrics["requests_failed"] += 1
                    execution_time = time.time() - execution_start
                    total_time = time.time() - fetch_start

                    self._record_metric(
                        "requests_failed_counter",
                        1,
                        {"error.type": e.__class__.__name__},
                    )
                    self._record_metric(
                        "total_execution_time_histogram",
                        execution_time,
                        {"status": "error", "error.type": e.__class__.__name__},
                    )

                    self.logger.error(
                        f"({self.source_id}, {request_id}) Failed after {total_time:.2f}s: '{str(e)}' at {stage_name}",
                        extra={
                            **log_context,
                            "total_time": total_time,
                            "execution_time": execution_time,
                            "stage_name": stage_name,
                            "error": str(e),
                            "error_type": e.__class__.__name__,
                            "stack_trace": (traceback.format_exc()),
                        },
                        exc_info=True,
                    )
                    if obs is not None:
                        obs.node_failed(request, e)
                    raise


class Multiplexer(DataSource):
    """Data source that merges data from multiple dependencies.

    This data source specializes in combining data from multiple upstream
    sources using the merge_loader. It's useful for scenarios where data
    needs to be aggregated from multiple APIs, databases, or files.

    Inherits all capabilities from DataSource and adds:
    - Default merge_loader for the load stage
    - Support for HTML and linear search strategies
    - Automatic dependency parameter handling

    Example:
        >>> mux = Multiplexer("combined-data")
        >>> # Configure with multiple dependency requests
        >>> result = await mux.fetch(request_with_dependencies)
    """

    def __init__(self, *args, **kwargs):
        """Initialize a Multiplexer data source."""
        super().__init__(*args, **kwargs)

        self.regs["load"].register("default", flatten)
        self.regs["load"].register("flatten", flatten)
        self.regs["load"].register("select", select)
        self.regs["load"].register("merge", merge_all)

        self.regs["search"].register("html", html_search)
        self.regs["search"].register("default", linear_search)

    async def get_load_params(self, params, dependencies):
        """Prepare parameters for the merge loader.

        Combines the resolved dependencies with any additional parameters
        specified in the request.

        Args:
            params: Original parameters from the request
            dependencies: Resolved dependencies from upstream sources

        Returns:
            Dictionary of parameters for merge_loader
        """
        assert (
            "sources" not in params
        ), f"'sources' is a reserved word of {self.__class__.__name__}"
        return {"sources": dependencies} | params


class Demultiplexer(DataSource):
    """
    Data source that splits one data request into many parallel requests.

    This is useful for making many similar HTTP requests (e.g., paginated APIs,
    batch processing) with shared search parameters and rate limiting. It
    parallelizes the execution of multiple requests.

    Inherits all capabilities from DataSource and adds:
    - Default split_loader for the load stage
    - Support for HTML and linear search strategies
    - Dynamic request generation from dependencies

    Example:
        >>> demux = Demultiplexer("batch-processor")
        >>> # Configure with a list of requests or a request generator
        >>> result = await demux.fetch({
        ...     "load": {
        ...         "parameters": {
        ...             "requests": lambda deps: [
        ...                 DataRequest(..., cache_key=f"https://api.example.com/item/{i}")
        ...                 for i in range(10)
        ...             ]
        ...         }
        ...     }
        ... })
    """

    def __init__(self, *args, **kwargs):
        """Initialize a Demultiplexer data source."""
        super().__init__(*args, **kwargs)

        self.regs["load"].register("default", split_loader)

        self.regs["search"].register("default", linear_search)
        self.regs["search"].register("html", html_search)

    async def get_load_params(self, params, dependencies):
        """Prepare parameters for the split loader.

        For large batches, only a small deterministic sample of requests
        retains telemetry. This is decided *before* execution so metric
        and span allocation is bounded (no OOM from thousands of
        sub-requests each recording OTEL metrics).

        Sampling is index-strided and therefore deterministic/idempotent
        across runs. Request objects are copied via `dataclasses.replace`
        so we never mutate caller-owned state.
        """
        if isinstance(params["requests"], Callable):
            params["requests"] = params["requests"](dependencies)

        requests = list(params["requests"])
        n = len(requests)

        if n > 10:
            # Target ~10 traced sub-requests regardless of batch size.
            sample_size = 10
            stride = max(1, n // sample_size)
            params["requests"] = [
                replace(r, enable_telemetry=(i % stride) == 0)
                for i, r in enumerate(requests)
            ]
        else:
            params["requests"] = requests

        return {**params}


class WebDataSource(DataSource):
    """
    HTTP/HTTPS data source with async session management and logging.

    This specialized data source handles HTTP operations with built-in:
    - Connection pooling and session management
    - Automatic retry and timeout handling
    - Configurable rate limiting
    - HTML content parsing support

    You typically want to download the entire content and parse it in
    subsequent stages (search, transform, etc.).

    Attributes:
        base_headers: Default HTTP headers for all requests
        _session: Internal aiohttp.ClientSession instance

    Example:
        >>> web_ds = WebDataSource("api-service")
        >>> result = await web_ds.fetch({
        ...     "load": {
        ...         "parameters": {
        ...             "url": "https://api.example.com/data",
        ...             "method": "GET",
        ...             "headers": {"Authorization": "Bearer token"}
        ...         }
        ...     }
        ... })
    """

    def __init__(
        self,
        source_id: str = None,
        cache: Optional[CacheBackend] = None,
        rate_limiter=None,
        base_headers: Dict = None,
        cookies: Dict = None,
        lazy_session=None,
        **kwargs,
    ):
        """Initialize a WebDataSource.

        Args:
            source_id: Unique identifier for this web data source
            cache: Cache backend. If True (default), creates a FileCache
                   in CACHE_DIR/source_id. If False, disables caching.
                   Can also be a custom CacheBackend instance.
            rate_limiter: Rate limiter for controlling request frequency.
                         Defaults to WindowRateLimiter(1/5) = 1 request every 5 seconds.
            base_headers: Default HTTP headers applied to all requests

        Note:
            The default rate limiter allows 1 request
            every 5 seconds. Adjust based on API rate limits.
        """
        if rate_limiter is None:
            rate_limiter = WindowRateLimiter(1 / 5)  # per-instance
        super().__init__(source_id, cache, rate_limiter, **kwargs)
        self.base_headers = base_headers or {}
        self.cookies = cookies or {}

        self.lazy_session = lazy_session
        self._session = None
        self._session_lock = asyncio.Lock()

        self.regs["load"].register("default", http_loader)

        self.regs["search"].register("default", html_search)

        self.logger.debug(f"Web data source configured with rate limit: {rate_limiter}")

    async def _ensure_session(self):
        """Ensure session exists (async version).

        Creates a new aiohttp.ClientSession if one doesn't exist, with
        connection pooling and timeout configuration.

        Returns:
            Existing or newly created aiohttp.ClientSession

        Note:
            Sessions are created lazily on first request to avoid unnecessary
            connection overhead.
        """
        async with self._session_lock:
            if self._session is None and self.lazy_session is None:
                if aiohttp is None:
                    raise ImportError(
                        "pip install aiohttp # for suze.core.source.WebDataSource automatic session"
                    )
                self._session = aiohttp.ClientSession(
                    headers=self.base_headers,
                    timeout=aiohttp.ClientTimeout(total=30),
                    cookies=self.cookies,
                )
                self.logger.debug("Created new async HTTP session")
            elif self._session is None and self.lazy_session is not None:
                self._session = self.lazy_session()
                self.logger.debug("Created new async HTTP session (custom)")

        return self._session

    async def get_load_params(self, params, dependencies):
        """Prepare parameters for the HTTP loader.

        Extracts HTTP-specific parameters and ensures a session exists.
        Combines base headers with request-specific headers.

        Args:
            params: Original parameters from the request
            dependencies: Unused in WebDataSource (kept for API consistency)

        Returns:
            Dictionary of parameters for http_loader

        Raises:
            KeyError: If 'url' parameter is missing
        """
        del dependencies
        request_data = {}
        for key, value in params.items():
            if key not in {"url", "session", "method", "headers", "raw"}:
                request_data[key] = value

        session = params.get("session")
        if not session:
            session = await self._ensure_session()

        return {
            "session": session,
            "url": params["url"],
            "method": params.get("method", "GET"),
            "request_data": request_data,
            "headers": {**self.base_headers, **params.get("headers", {})},
            "raw": params.get("raw", False),
        }

    async def close(self):
        """Close the session when done.

        Properly closes the aiohttp session to free resources. Should be
        called when the data source is no longer needed.

        Example:
            >>> web_ds = WebDataSource("api")
            >>> try:
            ...     result = await web_ds.fetch(request)
            ... finally:
            ...     await web_ds.close()
        """
        if self._session:
            await self._session.close()
            self._session = None
            self.logger.debug("Closed HTTP session")

    async def __aenter__(self):
        """Support async context manager protocol.

        Returns:
            Self, for use in async with statements
        """
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Support async context manager protocol.

        Automatically closes the session when exiting the context.
        """
        await self.close()


class _UnsetType:
    """Sentinel for "argument not supplied".

    Distinct from ``None``, which is a valid value at the FileLoader boundary
    meaning "raw bytes" (for ``format``) or "single file" (for ``glob``).
    """

    __slots__ = ()

    def __repr__(self):
        return "_UNSET"


_UNSET: _UnsetType = _UnsetType()


class FileDataSource(DataSource):
    """File-backed source. One instance per storage endpoint.

    Owns the storage client (and its connection pool), rate limiter, and
    cache. Path / format / glob are per-request.

    Why per-endpoint, not per-file: an S3 client is expensive to recreate,
    API quotas are per endpoint, and cache keys should include the source
    identity (otherwise two sources sharing a cache directory collide).

    Default rate limiter is `Semaphore(1)` (sequential). Override with
    `rate_limiter=asyncio.Semaphore(N)` if your endpoint tolerates parallel
    fetches. `max_concurrency` bounds parallel *file* reads within one fetch
    (via `FileLoader`); the source limiter bounds parallel *fetches*.

    Bronze (raw bytes, format=None) and silver (decoded records) are the
    same source with different `format=`:

        # Bronze — read raw bytes, no decode
        fs = FileDataSource(storage)
        req = DataRequest(source=fs, stages={
            "load": {"parameters": {"path": "bronze/", "glob": "*.bin"}}
        })  # -> list[bytes]

        # Silver — decode
        fs = FileDataSource(storage, format=PARQUET)
        req = DataRequest(source=fs, stages={
            "load": {"parameters": {"path": "silver/data.parquet"}}
        })  # -> list[dict]

    Per-request overrides (source defaults are defaults, not bindings):

        req = DataRequest(source=fs, stages={
            "load": {"parameters": {
                "path": "bronze/2024-01/",
                "glob": "*.json",
                "format": JSON,  # overrides source default
            }}
        })

    List without loading (drives a sharded Demultiplexer):

        list_req = DataRequest(source=fs, stages={
            "load": {"strategy": "list", "parameters": {"path": "bronze/"}}
        })
    """

    def __init__(
        self,
        storage: Storage,
        *,
        format: Format | None = None,
        glob: str | None = None,
        max_concurrency: int = 50,
        source_id: str | None = None,
        cache=None,
        rate_limiter=None,
    ):
        super().__init__(
            source_id=source_id,
            cache=cache,
            rate_limiter=rate_limiter,
        )
        self.storage = storage
        self.default_format = format
        self.default_glob = glob
        self.max_concurrency = max_concurrency
        self.regs["load"].register("default", self._load)
        self.regs["load"].register("list", self._list)

    async def _load(
        self,
        *,
        path: str,
        format: Format | None | _UnsetType = _UNSET,
        glob: str | None | _UnsetType = _UNSET,
    ):
        """Load one file or a directory.

        ``format`` and ``glob`` default to ``_UNSET``, meaning "use the source's
        default." Passing ``None`` explicitly overrides to:

          - ``format=None`` → raw bytes (no decoding). If the source default is
            a ``Format``, this is how you bypass it.
          - ``glob=None`` → single file (no directory scan). If the source default
            is a directory glob, this is how you bypass it.

        All four combinations work:

            source(default=JSON), request(omitted)    → JSON
            source(default=JSON), request(None)       → raw bytes
            source(default=None), request(omitted)    → raw bytes
            source(default=None), request(JSON)       → JSON
        """
        fmt = self.default_format if format is _UNSET else format
        g = self.default_glob if glob is _UNSET else glob

        loader = FileLoader(
            self.storage,
            path,
            format=fmt,
            glob=g,
            max_concurrency=self.max_concurrency,
        )
        return await loader.load()

    async def _list(self, *, path: str, glob: str = "*"):
        return await self.storage.list_paths(path, glob)


class DBDataSource(DataSource):
    """Read-only source backed by a Warehouse.

    Reads go through `Warehouse.query()`. **No write paths exist here.**
    Warehouse writes are `SatelliteSink` / `BackfillSink` only — keeping
    arbitrary SQL execution out of `pipe` is the safety boundary that
    protects your warehouse from a pipeline that "just needs to fix one
    row". Satellite writes enforce the temporal schema (valid_from/to,
    hub rows, close-old-version); raw SQL would not.

    No caching by default. Query results depend on warehouse state that
    changes between pipeline runs; caching would be surprising. Pass an
    explicit cache if you read a frozen table.

    Default rate limiter is `Semaphore(1)` (sequential). DBs on internal
    networks have fast I/O — parallel reads mostly add DB load without
    speeding things up.

    Sharding for large reads:

        # defined at import time — not dynamically per run
        shards = [
            DataRequest(source=db, stages={
                "load": {"parameters": {
                    "sql": f"SELECT * FROM gold_sales WHERE id % 100 = {i}"
                }}
            })
            for i in range(100)
        ]

        result = await Demultiplexer("sales-shards").fetch(DataRequest(
            stages={"load": {"parameters": {"requests": shards}}}
        ))

    Defining shards statically is what makes them cacheable, debuggable,
    and Ouroboros-safe: a dynamic generator would recompute its shard
    layout on every run and invalidate caches.

    Reading from an *external* DB (not the suze warehouse) is a different
    flow — use `db_loader` in the load stage parameters instead.
    """

    def __init__(
        self,
        warehouse: "Warehouse",
        *,
        source_id: str | None = None,
        cache=None,
        rate_limiter=None,
    ):
        super().__init__(
            source_id=source_id,
            cache=cache,
            rate_limiter=rate_limiter,
        )
        self.warehouse = warehouse
        self.regs["load"].register("default", self._load)

    async def _load(self, *, query: str):
        # `Warehouse.query` is contractually read-only; this source exposes
        # no write API. Writes go through SatelliteSink/BackfillSink, which
        # enforce the temporal schema invariants — a raw SQL path would
        # bypass those guarantees.
        #
        # `to_thread` offloads the sync query; DBs are internal-network
        # where I/O is fast, so serial execution is acceptable.
        return await asyncio.to_thread(self.warehouse.query, query)
