"""loaders.py pure logic (merge, flatten, select, join) + bug documentation."""

import pytest

from suze.builtins.loaders import (
    ConflictPolicy, flatten, join_two, merge_all, select,
)


class TestFlatten:
    def test_single_list_source(self):
        assert flatten({"a": [1, 2, 3]}) == [1, 2, 3]

    def test_multiple_sources_concatenated_in_order(self):
        result = flatten({"a": [1, 2], "b": [3]})
        assert result == [1, 2, 3]

    def test_selector_filters(self):
        result = flatten({"a": [1], "b": [2]}, selector=["a"])
        assert result == [1]

    def test_empty_sources(self):
        assert flatten({}) == []

    def test_empty_lists(self):
        assert flatten({"a": [], "b": []}) == []

    @pytest.mark.xfail(
        reason="BUG: flatten references undefined variable `rec` in the "
               "non-list branch — NameError on any tuple/generator/dict source",
        strict=True,
    )
    def test_non_list_source_does_not_crash(self):
        result = flatten({"a": (1, 2, 3)})
        assert result == [1, 2, 3]


class TestSelect:
    def test_filters_keys(self):
        result = select({"a": [1], "b": [2], "c": [3]}, ["a", "c"])
        assert result == {"a": [1], "c": [3]}

    def test_missing_key_ignored(self):
        assert select({"a": [1]}, ["a", "b"]) == {"a": [1]}


class TestJoinTwo:
    def test_left_join_basic(self):
        left = [{"id": 1, "x": "a"}]
        right = [{"id": 1, "y": "b"}]
        result = join_two(left, right, on="id", how="left")
        assert result == [{"id": 1, "x": "a", "y": "b"}]

    def test_inner_drops_unmatched_left(self):
        left = [{"id": 1, "x": "a"}, {"id": 2, "x": "b"}]
        right = [{"id": 1, "y": "c"}]
        result = join_two(left, right, on="id", how="inner")
        assert result == [{"id": 1, "x": "a", "y": "c"}]

    def test_outer_keeps_both_sides(self):
        left = [{"id": 1, "x": "a"}]
        right = [{"id": 2, "y": "b"}]
        result = join_two(left, right, on="id", how="outer")
        assert {"id": 1, "x": "a"} in result
        assert {"id": 2, "y": "b"} in result

    def test_conflict_aggregate(self):
        left = [{"id": 1, "v": "a"}]
        right = [{"id": 1, "v": "b"}]
        result = join_two(left, right, on="id", conflict=ConflictPolicy.AGGREGATE)
        assert result[0]["v"] == ["a", "b"]

    def test_conflict_raise(self):
        left = [{"id": 1, "v": "a"}]
        right = [{"id": 1, "v": "b"}]
        with pytest.raises(ValueError, match="Conflict"):
            join_two(left, right, on="id", conflict=ConflictPolicy.RAISE)

    def test_duplicate_keys_cross_product(self):
        left = [{"id": 1, "lx": "a"}, {"id": 1, "lx": "b"}]
        right = [{"id": 1, "rx": "c"}]
        result = join_two(left, right, on="id", how="inner")
        assert len(result) == 2

    def test_does_not_mutate_inputs(self):
        left = [{"id": 1, "v": "a"}]
        right = [{"id": 1, "v": "b"}]
        orig_left = dict(left[0])
        orig_right = dict(right[0])
        join_two(left, right, on="id")
        assert left[0] == orig_left
        assert right[0] == orig_right

    def test_null_keys_do_not_match(self):
        left = [{"id": None, "x": "a"}]
        right = [{"id": None, "y": "b"}]
        result = join_two(left, right, on="id", how="inner", on_missing="null")
        assert result == []


class TestMergeAll:
    def test_basic_fold(self):
        sources = {
            "a": [{"id": 1, "x": "a1"}],
            "b": [{"id": 1, "y": "b1"}],
        }
        result = merge_all(sources, on="id", how="left")
        assert result == [{"id": 1, "x": "a1", "y": "b1"}]

    def test_master_pinned_first(self):
        sources = {
            "a": [{"id": 1}],
            "b": [{"id": 1, "v": "x"}, {"id": 2, "v": "y"}],
        }
        # With master="b", "b" records survive even in left-join
        result = merge_all(sources, on="id", master="b", how="left")
        ids = {r["id"] for r in result}
        assert 2 in ids

    def test_missing_master_raises(self):
        with pytest.raises(KeyError):
            merge_all({"a": [{"id": 1}]}, on="id", master="nope")

    def test_right_join_rejected(self):
        with pytest.raises(ValueError, match="right"):
            merge_all({"a": [{"id": 1}]}, on="id", how="right")

    @pytest.mark.xfail(
        reason="BUG: merge_all returns `sources` (a dict) when sources is "
               "empty — callers expect list[dict]",
        strict=True,
    )
    def test_empty_sources_returns_list(self):
        result = merge_all({}, on="id")
        assert isinstance(result, list)
