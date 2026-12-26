"""transform.py + utils.py."""

import pytest

from suze.builtins.transform import (
    drop_transform, field_transform, rename_transform,
)
from suze.builtins.utils import distance, rolling_hash


class TestFieldTransform:
    def test_adds_target(self):
        items = [{"a": 1, "b": 2}]
        result = field_transform(items, None, "sum", ["a", "b"], lambda x, y: x + y)
        assert result[0]["sum"] == 3

    def test_skips_items_missing_keys(self):
        items = [{"a": 1, "b": 2}, {"a": 5}]
        result = field_transform(items, None, "sum", ["a", "b"], lambda x, y: x + y)
        assert "sum" not in result[1]

    def test_returns_input_when_disabled(self):
        items = [{"a": 1}]
        assert field_transform(items, None) is items


class TestDropTransform:
    def test_blacklist_single_item(self):
        items = [{"a": 1, "b": 2, "c": 3}]
        drop_transform(items, None, blacklist=["c"])
        assert items == [{"a": 1, "b": 2}]

    def test_whitelist_single_item(self):
        items = [{"a": 1, "b": 2, "c": 3}]
        drop_transform(items, None, whitelist=["a", "b"])
        assert items == [{"a": 1, "b": 2}]

    def test_empty_input(self):
        assert drop_transform([], None, blacklist=["a"]) == []

    @pytest.mark.xfail(
        reason="BUG: drop_transform whitelist uses items[0].keys() to build "
               "the augmentation set — a record with different keys isn't "
               "filtered per its own schema",
        strict=True,
    )
    def test_whitelist_respects_per_record_keys(self):
        items = [{"a": 1, "b": 2}, {"a": 3, "c": 4}]
        drop_transform(items, None, whitelist=["a"])
        # `c` is not in the whitelist and should be dropped
        assert items == [{"a": 1}, {"a": 3}]


class TestRenameTransform:
    def test_basic_rename(self):
        items = [{"old": 1, "keep": 2}]
        rename_transform(items, None, {"old": "new"})
        assert items == [{"new": 1, "keep": 2}]

    def test_missing_field_ignored(self):
        items = [{"a": 1}]
        rename_transform(items, None, {"b": "c"})
        assert items == [{"a": 1}]

    def test_no_alias_passthrough(self):
        items = [{"a": 1}]
        assert rename_transform(items, None) is items

    @pytest.mark.xfail(
        reason="BUG: rename_transform applies aliases sequentially — chained "
               "renames `{'a': 'b', 'b': 'c'}` drop the original `b` value "
               "(documented as 'eager, in order' but silently lossy)",
        strict=True,
    )
    def test_chained_rename_preserves_both_values(self):
        items = [{"a": 1, "b": 2}]
        rename_transform(items, None, {"a": "b", "b": "c"})
        # Either `{b: 1, c: 2}` (both preserved) or an explicit error
        assert 2 in items[0].values()


class TestRollingHash:
    def test_deterministic(self):
        assert rolling_hash("abc") == rolling_hash("abc")

    def test_different_strings_differ(self):
        assert rolling_hash("abc") != rolling_hash("abd")

    def test_empty_string(self):
        assert rolling_hash("") == 0


class TestDistance:
    def test_empty_prefix(self):
        # Empty string is trivially a prefix of anything
        assert distance("", "abc") == 0

    def test_full_prefix(self):
        assert distance("cat", "catch") == 0

    def test_delete_remaining(self):
        assert distance("catch", "cat") == 2

    def test_substitutions(self):
        # full prefix after two transforms
        assert distance("kitten", "sitting") == 2
