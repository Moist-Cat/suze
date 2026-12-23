"""Materialized micro-batch partitions of a DataRequest DAG.

A partition is a *new DataRequest*: a copy of the parent with every
Demultiplexer's ``requests`` list sliced to a single shard (or a batch of
shards). Its ``hash()`` differs from every other shard's, so the existing
cache and pipeline identity models work per-shard with no changes.

Constraints (v1):
  - All Demultiplexers in the DAG must have *static* ``requests`` lists.
    Callables require dep resolution before shard count is known and are
    rejected at partition time.
  - ``aligned`` strategy requires every Demux in the DAG to have the
    same shard count.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from itertools import product
from typing import Optional


@dataclass
class PartitionConfig:
    """Caller-supplied partitioning policy.

    Passed to ``Coordinator.add(..., partition=PartitionConfig(...))``.
    Not stored on ``DataRequest`` — the request stays a pure description
    of *what* to fetch; partitioning is a scheduling concern.
    """

    enabled: bool = True
    strategy: str = "aligned"       # "aligned" | "cartesian"
    batch_size: int = 1             # shards materialized into one request
    max_parallel: int | None = 1    # None = unlimited, 1 = sequential


@dataclass
class Partition:
    """One unit of scheduling: a materialized shard of the parent DAG."""

    parent_id: str
    shard_index: int            # 0-based index within this partition set
    shard_total: int            # total partitions (for progress reporting)
    request: "DataRequest"      # materialized: Demux requests sliced
    demux_ids: list[str]        # which Demuxes were sliced, for debugging

    @property
    def pipeline_id(self) -> str:
        """Suggested pipeline id when the Coordinator registers this shard."""
        return f"{self.parent_id}#shard-{self.shard_index}"


class Partitioner:
    """Walks a ``DataRequest`` DAG and produces materialized partitions.

    Usage::

        plan = Partitioner(strategy="aligned").plan(request)
        for p in plan:
            await p.request.fetch()

    For the "no Demultiplexer" case, returns a single partition whose
    ``request`` is the original object (identity preserved, hash unchanged).
    """

    def __init__(self, strategy: str = "aligned", batch_size: int = 1):
        if strategy not in ("aligned", "cartesian"):
            raise ValueError(f"unknown partition strategy: {strategy!r}")
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        self.strategy = strategy
        self.batch_size = batch_size

    # ---- public ----

    def plan(self, request: "DataRequest") -> list[Partition]:
        demuxes = self._find_demuxes(request)
        if not demuxes:
            return [Partition(
                parent_id=request.request_id,
                shard_index=0,
                shard_total=1,
                request=request,
                demux_ids=[],
            )]

        counts = {d.request_id: self._shard_count(d) for d in demuxes}

        if self.strategy == "aligned":
            if len(set(counts.values())) > 1:
                raise ValueError(
                    f"aligned strategy requires equal shard counts across "
                    f"Demuxes; got {counts}. Use 'cartesian' or align counts."
                )
            total = next(iter(counts.values()))
            # Group shards in batches of ``batch_size``.
            batch = self.batch_size
            n_batches = (total + batch - 1) // batch
            partitions: list[Partition] = []
            for bi in range(n_batches):
                start = bi * batch
                end = min(start + batch, total)
                slice_spec = {d.request_id: (start, end) for d in demuxes}
                partitions.append(Partition(
                    parent_id=request.request_id,
                    shard_index=bi,
                    shard_total=n_batches,
                    request=self._materialize(request, slice_spec),
                    demux_ids=[d.request_id for d in demuxes],
                ))
            return partitions

        # ---- cartesian: one partition per (shard combination) ----
        demux_ids = list(counts)
        ranges = [range(counts[d]) for d in demux_ids]
        combos = list(product(*ranges))
        # Each combination is its own materialized request (batch_size=1
        # for cartesian — combining combinations into one request only makes
        # sense for aligned).
        partitions = []
        for ci, combo in enumerate(combos):
            slice_spec = {
                d_id: (shard, shard + 1)
                for d_id, shard in zip(demux_ids, combo)
            }
            partitions.append(Partition(
                parent_id=request.request_id,
                shard_index=ci,
                shard_total=len(combos),
                request=self._materialize(request, slice_spec),
                demux_ids=demux_ids,
            ))
        return partitions

    # ---- DAG walk ----

    def _find_demuxes(self, request, visited=None):
        from suze.core.source import Demultiplexer

        if visited is None:
            visited = set()
        if request.request_id in visited:
            return []
        visited.add(request.request_id)

        found = []
        if isinstance(request.source, Demultiplexer):
            found.append(request)
        for dep in request.dependency_requirements:
            found.extend(self._find_demuxes(dep, visited))
        return found

    def _shard_count(self, demux: "DataRequest") -> int:
        load = demux.stages.get("load")
        if load is None:
            raise ValueError(
                f"Demux {demux.request_id} has no 'load' stage; "
                f"cannot determine shard count"
            )
        requests = load.parameters.get("requests")
        if requests is None:
            raise ValueError(
                f"Demux {demux.request_id} has no 'requests' parameter"
            )
        if not isinstance(requests, list):
            raise ValueError(
                f"Demux {demux.request_id} has non-list 'requests' "
                f"(got {type(requests).__name__}); partitioning requires "
                f"static requests. Move the callable to a prep stage or "
                f"resolve it before building the DAG."
            )
        if len(requests) == 0:
            raise ValueError(f"Demux {demux.request_id} has empty 'requests'")
        return len(requests)

    # ---- materialization ----

    def _materialize(
        self,
        request: "DataRequest",
        slice_spec: dict[str, tuple[int, int]],
    ) -> "DataRequest":
        """Return a copy of ``request`` with each Demux's requests sliced.

        Recurses through ``dependency_requirements``. Returns the original
        object unchanged if the subtree has no affected Demuxes — preserving
        object identity for unchanged branches.
        """
        new_deps = [
            self._materialize(dep, slice_spec)
            for dep in request.dependency_requirements
        ]
        my_slice = slice_spec.get(request.request_id)

        if my_slice is None and new_deps == request.dependency_requirements:
            return request

        new_stages = dict(request.stages)
        if my_slice is not None:
            load = new_stages.get("load")
            if load is None:
                raise ValueError(
                    f"Demux {request.request_id} lost its 'load' stage "
                    f"during materialization"
                )
            params = dict(load.parameters)
            requests = params["requests"]
            start, end = my_slice
            params["requests"] = requests[start:end]
            new_stages["load"] = _replace_stage(load, parameters=params)

        # ``dataclasses.replace`` re-runs ``__post_init__`` (re-validates)
        # and — crucially — drops the cached ``_hash_cache`` because the
        # field has ``init=False``. The new request's hash is therefore
        # computed fresh with the sliced ``requests``.
        return replace(
            request,
            stages=new_stages,
            dependency_requirements=new_deps,
        )


def _replace_stage(stage, **kwargs):
    """Replace fields on a StageConfig regardless of dataclass vs Pydantic."""
    if hasattr(stage, "model_copy"):
        return stage.model_copy(update=kwargs)
    return replace(stage, **kwargs)
