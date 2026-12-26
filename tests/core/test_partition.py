"""Tests for suze.core.partition — pure functions, no I/O.

Each ``DataRequest`` in these tests carries a real ``Demultiplexer`` as
its source (cheap: no network, OTEL defaults to no-op) so that
``isinstance(request.source, Demultiplexer)`` holds — that's the marker
``_find_demuxes`` and ``_find_nested_demux`` key off.
"""

from __future__ import annotations

from dataclasses import dataclass

import pytest

from suze.core.partition import Partitioner, Partition, _replace_stage
from suze.core.request import DataRequest
from suze.core.source import Demultiplexer


# ---------- helpers ----------
def _gen(n):
    return [DataRequest(request_id=i) if not isinstance(i, DataRequest) else i for i in n]


def _load_stage(requests):
    """The stage dict shape `build_stage_config` accepts."""
    return {"strategy": "default", "parameters": {"requests": _gen(requests)}}


def _demux(source_id="demux"):
    return Demultiplexer(source_id)


def _demux_request(request_id, requests, deps=None, source=None):
    """A ``DataRequest`` whose source is a ``Demultiplexer``."""
    source = source or _demux(f"demux-{request_id}")
    return DataRequest(
        source=source,
        request_id=request_id,
        stages={"load": _load_stage(requests)},
        dependency_requirements=list(deps or []),
    )


def _plain(request_id, deps=None):
    """A ``DataRequest`` with no source and no stages — valid, unvalidated."""
    return DataRequest(
        source=None,
        request_id=request_id,
        stages={},
        dependency_requirements=list(deps or []),
    )


def _sliced_requests(partition):
    """The ``requests`` list a partition's demux ended up with."""
    return partition.request.stages["load"].parameters["requests"]


def _capture_warnings(monkeypatch):
    """Replace ``partition.logger.warning``; return the list of call arg tuples."""
    import suze.core.partition as partition_mod

    captured: list[tuple] = []
    monkeypatch.setattr(
        partition_mod.logger,
        "warning",
        lambda *args, **kw: captured.append(args),
    )
    return captured


# ---------- Partition dataclass ----------


class TestPartition:
    def test_pipeline_id_returns_request_id(self):
        req = _demux_request("parent#shard-0", [0, 1])
        p = Partition(
            parent_id="parent",
            shard_index=0,
            shard_total=2,
            request=req,
            demux_ids=["parent"],
        )
        assert p.pipeline_id == "parent#shard-0"

    def test_pipeline_id_identity_case(self):
        req = _demux_request("parent", [0, 1])
        p = Partition(
            parent_id="parent",
            shard_index=0,
            shard_total=1,
            request=req,
            demux_ids=[],
        )
        # No suffix in the identity case — request_id is preserved.
        assert p.pipeline_id == "parent"


# ---------- Partitioner init ----------


class TestPartitionerInit:
    def test_invalid_strategy(self):
        with pytest.raises(ValueError, match="unknown partition strategy"):
            Partitioner(strategy="bogus")

    @pytest.mark.parametrize("n", [0, -1, -100])
    def test_partitions_must_be_positive(self, n):
        with pytest.raises(ValueError, match="partitions must be >= 1"):
            Partitioner(partitions=n)


# ---------- plan: identity cases ----------


class TestPlanIdentity:
    def test_no_demux(self):
        req = _plain("parent")
        parts = Partitioner(partitions=4).plan(req)
        assert len(parts) == 1
        assert parts[0].request is req
        assert parts[0].parent_id == "parent"
        assert parts[0].shard_index == 0
        assert parts[0].shard_total == 1
        assert parts[0].demux_ids == []

    def test_no_demux_but_deps(self):
        leaf = _plain("leaf")
        root = _plain("root", deps=[leaf])
        parts = Partitioner(partitions=4).plan(root)
        assert len(parts) == 1
        assert parts[0].request is root

    def test_partitions_1_with_demux_is_identity(self):
        """partitions=1 is the safety default — no slicing, no suffix."""
        req = _demux_request("parent", [0, 1, 2, 3])
        parts = Partitioner(partitions=1).plan(req)
        assert len(parts) == 1
        assert parts[0].request is req
        assert parts[0].request.request_id == "parent"
        assert parts[0].demux_ids == []


# ---------- plan: aligned ----------


class TestPlanAligned:
    def test_proportional_sizes_10_into_4(self):
        req = _demux_request("parent", list(range(10)))
        parts = Partitioner(partitions=4).plan(req)
        assert [len(_sliced_requests(p)) for p in parts] == [2, 3, 2, 3]

    def test_exact_division(self):
        req = _demux_request("parent", list(range(12)))
        parts = Partitioner(partitions=3).plan(req)
        assert [len(_sliced_requests(p)) for p in parts] == [4, 4, 4]

    def test_single_item_per_partition(self):
        req = _demux_request("parent", [0, 1, 2, 3, 4])
        parts = Partitioner(partitions=5).plan(req)
        assert [len(_sliced_requests(p)) for p in parts] == [1, 1, 1, 1, 1]

    def test_covers_all_requests_exactly_once(self):
        """Union of slices == original list; no drops, no duplicates, in order."""
        req = _demux_request("parent", list(range(10)))
        parts = Partitioner(partitions=4).plan(req)
        collected = []
        for p in parts:
            collected.extend(_sliced_requests(p))
        assert collected == _gen(list(range(10)))

    def test_shard_metadata(self):
        req = _demux_request("parent", list(range(6)))
        parts = Partitioner(partitions=3).plan(req)
        for i, p in enumerate(parts):
            assert p.parent_id == "parent"
            assert p.shard_index == i
            assert p.shard_total == 3
            assert p.demux_ids == ["parent"]

    def test_request_id_rewritten(self):
        req = _demux_request("parent", list(range(4)))
        parts = Partitioner(partitions=2).plan(req)
        assert parts[0].request.request_id == "parent#shard-0"
        assert parts[1].request.request_id == "parent#shard-1"

    def test_request_id_not_rewritten_on_original(self):
        req = _demux_request("parent", list(range(4)))
        Partitioner(partitions=2).plan(req)
        assert req.request_id == "parent"

    def test_two_demuxes_proportional_windows_independently(self):
        """Counts need not be equal — each demux gets its own i/k window."""
        d1 = _demux_request("d1", list(range(10)))
        d2 = _demux_request("d2", list(range(6)))
        root = _plain("root", deps=[d1, d2])
        parts = Partitioner(partitions=4).plan(root)

        d1_sizes = [len(_sliced_requests_by_id(p, "d1")) for p in parts]
        d2_sizes = [len(_sliced_requests_by_id(p, "d2")) for p in parts]
        assert d1_sizes == [2, 3, 2, 3]
        assert d2_sizes == [1, 2, 1, 2]

    def test_partitions_exceeds_min_count_raises(self):
        d1 = _demux_request("d1", list(range(10)))
        d2 = _demux_request("d2", list(range(3)))
        root = _plain("root", deps=[d1, d2])
        with pytest.raises(ValueError, match="exceeds smallest demux"):
            Partitioner(partitions=4).plan(root)

    def test_min_count_boundary_ok(self):
        """partitions == min_count is allowed."""
        d1 = _demux_request("d1", list(range(5)))
        d2 = _demux_request("d2", list(range(3)))
        root = _plain("root", deps=[d1, d2])
        parts = Partitioner(partitions=3).plan(root)
        assert len(parts) == 3

    def test_does_not_mutate_original_requests(self):
        original = list(range(10))
        req = _demux_request("parent", original)
        Partitioner(partitions=4).plan(req)
        assert req.stages["load"].parameters["requests"] == _gen(range(10))


def _sliced_requests_by_id(partition, request_id):
    """Find the sliced `requests` for a specific demux inside a partition."""

    # Walk deps depth-first; match by request_id.
    def _walk(node):
        if node.request_id == request_id:
            return node.stages["load"].parameters["requests"]
        for d in node.dependency_requirements:
            r = _walk(d)
            if r is not None:
                return r
        return None

    return _walk(partition.request)


# ---------- _find_demuxes ----------


class TestFindDemuxes:
    def _p(self):
        return Partitioner()

    def test_no_demux(self):
        req = _plain("leaf")
        assert self._p()._find_demuxes(req) == []

    def test_root_is_demux(self):
        req = _demux_request("d", [0, 1])
        found = self._p()._find_demuxes(req)
        assert [r.request_id for r in found] == ["d"]

    def test_demux_in_deps(self):
        d = _demux_request("d", [0, 1])
        root = _plain("root", deps=[d])
        assert [r.request_id for r in self._p()._find_demuxes(root)] == ["d"]

    def test_multiple_demuxes(self):
        d1 = _demux_request("d1", [0, 1])
        d2 = _demux_request("d2", [0, 1, 2])
        root = _plain("root", deps=[d1, d2])
        ids = {r.request_id for r in self._p()._find_demuxes(root)}
        assert ids == {"d1", "d2"}

    def test_nested_demux_in_requests_list_is_not_found(self):
        """Key invariant: demuxes inside another demux's requests are invisible."""
        inner = _demux_request("inner", [0, 1])
        sub = _plain("sub", deps=[inner])
        outer = _demux_request("outer", [sub, sub])
        found = self._p()._find_demuxes(outer)
        assert [r.request_id for r in found] == ["outer"]
        assert "inner" not in [r.request_id for r in found]

    def test_cycle_protection(self):
        """A circular dep must not loop forever; visited-set prevents revisit."""
        a = _plain("a")
        b = _plain("b", deps=[a])
        a.dependency_requirements.append(b)
        # Should not hang; result is empty (no demux in the cycle).
        assert self._p()._find_demuxes(a) == []


# ---------- _shard_count ----------


class TestShardCount:
    def _p(self):
        return Partitioner()

    def test_valid_list(self):
        req = _demux_request("d", [0, 1, 2, 3, 4])
        assert self._p()._shard_count(req) == 5

    def test_missing_load_stage(self):
        # Construct a demux request with no load stage.
        req = DataRequest(
            source=_demux(),
            request_id="d",
            stages={},
        )
        with pytest.raises(ValueError, match="no 'load' stage"):
            self._p()._shard_count(req)

    def test_missing_requests_param(self):
        req = DataRequest(
            source=_demux(),
            request_id="d",
            stages={"load": {"strategy": "default", "parameters": {}}},
        )
        with pytest.raises(ValueError, match="no 'requests' parameter"):
            self._p()._shard_count(req)

    def test_callable_requests_rejected(self):
        req = DataRequest(
            source=_demux(),
            request_id="d",
            stages={
                "load": {
                    "strategy": "default",
                    "parameters": {"requests": lambda deps: [1, 2, 3]},
                }
            },
        )
        with pytest.raises(ValueError, match="non-list 'requests'"):
            self._p()._shard_count(req)

    def test_empty_requests_list(self):
        req = _demux_request("d", [])
        with pytest.raises(ValueError, match="empty 'requests'"):
            self._p()._shard_count(req)

    def test_tuple_requests_rejected(self):
        req = DataRequest(
            source=_demux(),
            request_id="d",
            stages={
                "load": {
                    "strategy": "default",
                    "parameters": {"requests": (1, 2, 3)},
                }
            },
        )
        with pytest.raises(ValueError, match="non-list 'requests'"):
            self._p()._shard_count(req)


# ---------- _find_nested_demux ----------


class TestFindNestedDemux:
    def _p(self):
        return Partitioner()

    def test_none_when_no_demux(self):
        req = _plain("leaf")
        assert self._p()._find_nested_demux(req) is None

    def test_root_is_demux(self):
        req = _demux_request("d", [0, 1])
        found = self._p()._find_nested_demux(req)
        assert found is req

    def test_demux_in_deps(self):
        d = _demux_request("d", [0, 1])
        root = _plain("root", deps=[d])
        found = self._p()._find_nested_demux(root)
        assert found is d

    def test_returns_first_found(self):
        d1 = _demux_request("d1", [0, 1])
        d2 = _demux_request("d2", [0, 1])
        root = _plain("root", deps=[d1, d2])
        found = self._p()._find_nested_demux(root)
        assert found is d1  # first in dep order

    def test_cycle_protection(self):
        a = _plain("a")
        b = _plain("b", deps=[a])
        a.dependency_requirements.append(b)
        assert self._p()._find_nested_demux(a) is None


# ---------- _materialize ----------


class TestMaterialize:
    def _p(self):
        return Partitioner()

    def test_identity_when_nothing_changes(self):
        req = _plain("leaf")
        result = self._p()._materialize(req, {}, set())
        assert result is req

    def test_slices_matching_demux(self):
        req = _demux_request("d", [0, 1, 2, 3, 4])
        result = self._p()._materialize(req, {"d": (1, 3)}, set())
        assert result.stages["load"].parameters["requests"] == _gen([1, 2])
        assert result is not req

    def test_override_applies_only_to_root(self):
        d1 = _demux_request("d1", [0, 1, 2, 3])
        d2 = _demux_request("d2", [0, 1, 2, 3])
        root = _plain("root", deps=[d1, d2])
        slice_spec = {"d1": (0, 2), "d2": (0, 2)}
        result = self._p()._materialize(
            root, slice_spec, set(), request_id="root#shard-0"
        )
        assert result.request_id == "root#shard-0"
        # deps keep their original ids
        assert result.dependency_requirements[0].request_id == "d1"
        assert result.dependency_requirements[1].request_id == "d2"

    def test_recurses_through_deps(self):
        d = _demux_request("d", [0, 1, 2, 3])
        mid = _plain("mid", deps=[d])
        root = _plain("root", deps=[mid])
        result = self._p()._materialize(root, {"d": (0, 2)}, set())
        # walk to the sliced d through mid
        sliced_d = result.dependency_requirements[0].dependency_requirements[0]
        assert sliced_d.stages["load"].parameters["requests"] == _gen([0, 1])

    def test_identity_preserved_for_untouched_branch(self):
        """A dep with no slice_spec match and no affected deps is reused."""
        d = _demux_request("d", [0, 1, 2, 3])
        other = _plain("other")
        root = _plain("root", deps=[d, other])
        result = self._p()._materialize(root, {"d": (0, 2)}, set())
        assert result.dependency_requirements[1] is other

    def test_probe_state_prevents_duplicate_warning(self, monkeypatch):
        """Warning fires once per demux per plan, not once per partition."""
        inner = _demux_request("inner", [0, 1, 2])
        sub = _plain("sub", deps=[inner])
        outer = _demux_request("outer", [sub] * 6)

        captured = _capture_warnings(monkeypatch)
        Partitioner(partitions=3).plan(outer)
        assert len(captured) == 1

    def test_nested_demux_warning_fires(self, monkeypatch):
        inner = _demux_request("inner", [0, 1, 2])
        sub = _plain("sub", deps=[inner])
        outer = _demux_request("outer", [sub] * 4)

        captured = _capture_warnings(monkeypatch)
        Partitioner(partitions=2).plan(outer)

        assert len(captured) == 1
        args = captured[0]
        # first arg is the format string
        assert "unsliced Demultiplexer" in args[0]
        # subsequent args are %-formatted values
        assert args[1] == "outer"
        assert args[3] == "inner"

    def test_no_warning_when_nested_demux_is_also_top_level(self, monkeypatch):
        """If the nested demux IS in slice_spec, no warning — it's handled."""
        inner = _demux_request("inner", [0, 1, 2])
        sub = _plain("sub", deps=[inner])
        outer = _demux_request("outer", [sub] * 4)
        root = _plain("root", deps=[outer, inner])

        captured = _capture_warnings(monkeypatch)
        Partitioner(partitions=2).plan(root)

        assert captured == []

    def test_does_not_mutate_original_parameters(self):
        req = _demux_request("d", [0, 1, 2, 3])
        self._p()._materialize(req, {"d": (1, 3)}, set())
        assert req.stages["load"].parameters["requests"] == _gen([0, 1, 2, 3])

    def test_slicing_changes_hash(self):
        """Sliced request's hash differs from parent's (sliced stages)."""
        req = _demux_request("d", [0, 1, 2, 3])
        sliced = self._p()._materialize(req, {"d": (0, 2)}, set())
        # Cache is per-instance; hash of sliced != hash of parent because
        # `stages` differ in `requests` content.
        assert hash(sliced) != hash(req)


# ---------- _replace_stage ----------


class TestReplaceStage:
    def test_uses_model_copy_when_available(self):
        calls = []

        class FakePydantic:
            def model_copy(self, update):
                calls.append(update)
                return "copied"

        result = _replace_stage(FakePydantic(), parameters={"x": 1})
        assert result == "copied"
        assert calls == [{"parameters": {"x": 1}}]

    def test_uses_dataclasses_replace_otherwise(self):
        @dataclass
        class FakeDC:
            parameters: dict
            strategy: str = "default"

        original = FakeDC(parameters={"x": 1}, strategy="default")
        result = _replace_stage(original, parameters={"y": 2})

        assert result.parameters == {"y": 2}
        assert result.strategy == "default"
        # original untouched
        assert original.parameters == {"x": 1}
        assert result is not original


# ---------- End-to-end with a real Demultiplexer ----------


def test_plan_with_real_demultiplexer():
    """Smoke: full plan() against a real Demultiplexer (not a stub)."""
    demux = Demultiplexer("real-demux")
    req = DataRequest(
        source=demux,
        request_id="real-req",
        stages={"load": _load_stage([0, 1, 2, 3])},
    )

    parts = Partitioner(partitions=2).plan(req)

    assert len(parts) == 2
    assert parts[0].request.request_id == "real-req#shard-0"
    assert parts[1].request.request_id == "real-req#shard-1"
    assert parts[0].request.stages["load"].parameters["requests"] == _gen([0, 1])
    assert parts[1].request.stages["load"].parameters["requests"] == _gen([2, 3])
    assert parts[0].parent_id == "real-req"
    assert parts[1].parent_id == "real-req"
    # Original untouched
    assert req.request_id == "real-req"
    assert req.stages["load"].parameters["requests"] == _gen([0, 1, 2, 3])
