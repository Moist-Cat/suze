"""Materialized micro-batch partitions of a DataRequest DAG.

A partition is a *new DataRequest*: a copy of the parent with every
Demultiplexer's ``requests`` list sliced. Its ``request_id`` is rewritten
to ``{parent_id}#shard-{index}`` (and, since ``request_id`` is not part of
``__hash__``, its hash differs from every other shard's via the sliced
stages alone). The existing cache and pipeline identity models therefore
work per-shard with no changes, and the daemon's manager / Temporal
schedules get unique keys out of the box.

Strategies
----------
``aligned``
    Proportional slicing into exactly ``partitions`` shards. Partition
    ``i`` of ``k`` receives ``[i * c // k, (i + 1) * c // k)`` of every
    top-level Demultiplexer whose ``requests`` list has length ``c``.
    Counts need **not** be equal; every partition receives the same
    relative window of each demux. ``1 <= partitions <= min(counts)`` is
    validated up front so no shard is ever empty.

Invariants (both strategies)
----------------------------
1. **Static requests.** Every top-level Demultiplexer must carry a
   ``list`` in ``load.parameters["requests"]``. Callables are rejected —
   their shard count is runtime-unknown and cannot be pre-sliced. If a
   demux's batch size is derived from a runtime value, represent that
   derivation as a top-level dependency so the DAG shape is explicit
   before partitioning.

2. **Non-empty slices (aligned).** ``partitions <= min(counts)`` is
   enforced, so ``floor(c / k) >= 1`` for every demux and every partition
   receives at least one shard from each demux. No silently dropped
   demuxes.

3. **No index correlation.** Proportional slicing assumes demuxes are
   independent: demux A's shard ``j`` is not required to pair with demux
   B's shard ``j``. If such pairing exists, B's requests must be
   *generated from* A's output — represent B as a dependency of A, not
   as a second top-level demux. (This is the "stacked demux" case.)

4. **Composable results.** ``plan`` produces partial requests; the
   caller is responsible for merging their results. The merge must be
   associative/commutative (list concatenation via ``flatten`` /
   ``merge_all``, etc.). Non-associative reductions (dedup, sort-then-
   limit, average) cannot be partitioned by any strategy.

Scope limitations
-----------------
- **Nested demuxes are not sliced.** A sub-request inside another
  demux's ``requests`` list may itself be a ``Demultiplexer`` (or depend
  on one that is not reachable from the top-level
  ``dependency_requirements``). Such demuxes are invisible to
  ``_find_demuxes`` and therefore never get a ``slice_spec``. They pass
  through unchanged and may have different shard counts per outer shard.

  The partitioner **probes one sub-request per demux** (``requests[0]``)
  and emits a warning if it finds an unsliced Demultiplexer. Probing the
  whole sub-request list at planning time would be O(total_requests ×
  DAG_size) per pipeline registration; the probe is a single subtree
  walk. **Only ``requests[0]`` is checked** — if a nested demux lives
  only at ``requests[5]``, the warning does not fire. The right fix is
  to extract the demux as a top-level dependency so partitioning sees it
  and the DAG shape is explicit.

- **``partitions == 1`` is a no-op.** Returns a single unsliced
  partition whose ``request`` is the original object (identity
  preserved, ``request_id`` unchanged, hash unchanged). This is a
  safety default so that ``Partitioner()`` (all defaults) does not
  silently fragment.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from itertools import product
from typing import Optional

from suze.core.source import Demultiplexer
from suze.meta.log import get_logger

logger = get_logger("partition")


@dataclass
class Partition:
    """One unit of scheduling: a materialized shard of the parent DAG."""

    parent_id: str
    shard_index: int  # 0-based index within this partition set
    shard_total: int  # total partitions (for progress reporting)
    request: "DataRequest"  # materialized: Demux requests sliced
    demux_ids: list[str]  # which Demuxes were sliced, for debugging

    @property
    def pipeline_id(self) -> str:
        """Pipeline key the manager and coordinator register this shard under.

        Delegates to ``request.request_id``, which is rewritten during
        materialization to ``{parent_id}#shard-{index}`` for sliced
        partitions and left as the parent's id for the no-partition case.
        """
        return self.request.request_id


class Partitioner:
    """Walks a ``DataRequest`` DAG and produces materialized partitions.

    See module docstring for the slicing semantics, invariants, and
    scope limitations.

    Usage::

        plan = Partitioner(strategy="aligned", partitions=4).plan(request)
        for p in plan:
            await p.request.fetch()
    """

    def __init__(self, strategy: str = "aligned", partitions: int = 1):
        if strategy not in ("aligned",):
            raise ValueError(f"unknown partition strategy: {strategy!r}")
        if partitions < 1:
            raise ValueError("partitions must be >= 1")
        self.strategy = strategy
        self.partitions = partitions

    # ---- public ----

    def plan(self, request: "DataRequest") -> list[Partition]:
        demuxes = self._find_demuxes(request)
        if not demuxes or self.partitions == 1:
            # No demux to slice, or explicit opt-out: identity preserved.
            return [
                Partition(
                    parent_id=request.request_id,
                    shard_index=0,
                    shard_total=1,
                    request=request,
                    demux_ids=[],
                )
            ]

        counts = {d.request_id: self._shard_count(d) for d in demuxes}

        if self.strategy == "aligned":
            return self._plan_aligned(request, demuxes, counts)

    def _plan_aligned(
        self,
        request: "DataRequest",
        demuxes: list,
        counts: dict[str, int],
    ) -> list[Partition]:
        """Proportional slicing into exactly ``self.partitions`` shards.

        Partition i gets ``[i * c // k, (i + 1) * c // k)`` of every demux
        with count c. ``k <= min(counts)`` is enforced so every partition
        receives at least one shard from every demux.
        """
        k = self.partitions
        min_count = min(counts.values())
        if k > min_count:
            raise ValueError(
                f"partitions={k} exceeds smallest demux shard count "
                f"{min_count} (counts={counts}). Reduce partitions or "
                f"increase the smallest demux's request list."
            )

        probe_state: set = set()
        partitions: list[Partition] = []
        for i in range(k):
            slice_spec = {
                d.request_id: (
                    i * counts[d.request_id] // k,
                    (i + 1) * counts[d.request_id] // k,
                )
                for d in demuxes
            }
            materialized = self._materialize(
                request,
                slice_spec,
                probe_state,
                request_id=f"{request.request_id}#shard-{i}",
            )
            partitions.append(
                Partition(
                    parent_id=request.request_id,
                    shard_index=i,
                    shard_total=k,
                    request=materialized,
                    demux_ids=[d.request_id for d in demuxes],
                )
            )
        return partitions

    # ---- DAG walk ----

    def _find_demuxes(self, request, visited=None):
        """Find top-level Demultiplexers reachable via dependency_requirements.

        Does NOT descend into a demux's ``requests`` list — nested demuxes
        are deliberately invisible here; see module docstring.
        """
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
            raise ValueError(f"Demux {demux.request_id} has no 'requests' parameter")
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

    def _find_nested_demux(self, request, visited=None):
        """Return the first Demultiplexer in ``request``'s dependency
        subtree, or None.

        Does not recurse into a nested demux's ``requests`` list — one
        level of nesting is enough to emit the warning; deeper nesting
        is the same structural problem.
        """
        if visited is None:
            visited = set()
        if request.request_id in visited:
            return None
        visited.add(request.request_id)
        if isinstance(request.source, Demultiplexer):
            return request
        for dep in request.dependency_requirements:
            found = self._find_nested_demux(dep, visited)
            if found is not None:
                return found
        return None

    # ---- materialization ----

    def _materialize(
        self,
        request: "DataRequest",
        slice_spec: dict[str, tuple[int, int]],
        probe_state: Optional[set] = None,
        *,
        request_id: Optional[str] = None,
    ) -> "DataRequest":
        """Return a copy of ``request`` with each Demux's requests sliced.

        Recurses through ``dependency_requirements`` *and* — for a demux
        being sliced — through its ``requests`` list, so that sub-requests
        which themselves depend on a sliced top-level demux get updated
        references.

        Identity is preserved for subtrees with no affected Demuxes.

        ``request_id``, when supplied, overrides the root's id (used to
        stamp the shard suffix during ``plan``). Recursive calls never
        pass it, so sub-requests keep their original ids. Because
        ``request_id`` is not part of ``__hash__``, overriding it does
        not affect hashing — the sliced stages alone differentiate shards.

        Probing: once per demux (across all partitions of a plan), checks
        whether ``requests[0]``'s subtree contains an unsliced
        Demultiplexer and logs a warning if so. Only ``requests[0]`` is
        probed — see module docstring.
        """
        if probe_state is None:
            probe_state = set()

        new_deps = [
            self._materialize(dep, slice_spec, probe_state)
            for dep in request.dependency_requirements
        ]
        my_slice = slice_spec.get(request.request_id)

        if (
            my_slice is None
            and new_deps == request.dependency_requirements
            and request_id is None
        ):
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

            # Probe once per demux: nested demux in requests[0]'s subtree.
            # Guarded by probe_state so we don't re-walk on every partition.
            if request.request_id not in probe_state:
                probe_state.add(request.request_id)
                if requests:
                    nested = self._find_nested_demux(requests[0])
                    if nested is not None and nested.request_id not in slice_spec:
                        logger.warning(
                            "Demux %s: sub-request %s contains an unsliced "
                            "Demultiplexer %s. Nested demuxes are not "
                            "partitioned (their shard counts may differ per "
                            "outer shard). Extract the demux as a top-level "
                            "dependency so partitioning sees it and the DAG "
                            "shape is explicit. (Only requests[0] is probed.)",
                            request.request_id,
                            requests[0].request_id,
                            nested.request_id,
                        )

            start, end = my_slice
            params["requests"] = [
                self._materialize(sub, slice_spec, probe_state)
                for sub in requests[start:end]
            ]
            new_stages["load"] = _replace_stage(load, parameters=params)

        # ``dataclasses.replace`` re-runs ``__post_init__`` (re-validates)
        # and — crucially — drops the cached ``_hash_cache`` because the
        # field has ``init=False``. The new request's hash is therefore
        # computed fresh with the sliced ``requests``.
        return replace(
            request,
            stages=new_stages,
            dependency_requirements=new_deps,
            request_id=request_id if request_id is not None else request.request_id,
        )


def _replace_stage(stage, **kwargs):
    """Replace fields on a StageConfig regardless of dataclass vs Pydantic."""
    if hasattr(stage, "model_copy"):
        return stage.model_copy(update=kwargs)
    return replace(stage, **kwargs)
