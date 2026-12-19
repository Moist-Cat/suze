"""Test cases for the merge_all function."""

import pytest
import asyncio
from typing import Dict, List, Any
from unittest.mock import patch

from suze.builtins.loaders import flatten, merge_all, select


class TestMergeLoader:
    """Test suite for merge_all function."""

    # Helper method to run async tests
    @pytest.fixture
    def event_loop(self):
        """Create event loop for async tests."""
        loop = asyncio.get_event_loop_policy().new_event_loop()
        yield loop
        loop.close()

    def test_basic_merge_two_sources(self):
        """Test basic merge operation with two data sources."""
        data_dict = {
            "users": [
                {"id": 1, "name": "Alice", "age": 30},
                {"id": 2, "name": "Bob", "age": 25},
            ],
            "scores": [{"id": 1, "score": 95}, {"id": 2, "score": 88}],
        }

        result = merge_all(data_dict, on="id")

        expected = [
            {"id": 1, "name": "Alice", "age": 30, "score": 95},
            {"id": 2, "name": "Bob", "age": 25, "score": 88},
        ]
        assert result == expected
        assert len(result) == 2

    def test_merge_multiple_sources(self):
        """Test merge with three different data sources."""
        data_dict = {
            "base": [{"id": 1, "name": "Item1"}, {"id": 2, "name": "Item2"}],
            "details": [{"id": 1, "color": "red"}, {"id": 2, "color": "blue"}],
            "pricing": [{"id": 1, "price": 100}, {"id": 2, "price": 200}],
        }

        result = merge_all(data_dict, on="id")

        expected = [
            {"id": 1, "name": "Item1", "color": "red", "price": 100},
            {"id": 2, "name": "Item2", "color": "blue", "price": 200},
        ]
        assert result == expected

    def test_merge_no_target_flatten(self):
        """Test merge without target field - should flatten all records."""
        data_dict = {"source1": [{"a": 1}, {"b": 2}], "source2": [{"c": 3}, {"d": 4}]}

        result = flatten(data_dict)

        expected = [{"a": 1}, {"b": 2}, {"c": 3}, {"d": 4}]
        assert result == expected
        assert len(result) == 4

    def test_merge_with_selector(self):
        """Test merge using selector to include only specific sources."""
        data_dict = {
            "users": [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}],
            "scores": [{"id": 1, "score": 95}, {"id": 2, "score": 88}],
            "logs": [{"id": 1, "log": "active"}, {"id": 2, "log": "inactive"}],
        }

        result = merge_all(
            select(data_dict, ["users", "scores"]), on="id"
        )

        # Should only include users and scores, not logs
        expected = [
            {"id": 1, "name": "Alice", "score": 95},
            {"id": 2, "name": "Bob", "score": 88},
        ]
        assert result == expected
        assert "log" not in result[0]

    def test_merge_strategies(self):
        """Test different merge strategies for field conflicts."""

        # Test aggregate strategy (default)
        data_dict_aggregate = {
            "source1": [{"id": 1, "status": "active"}],
            "source2": [{"id": 1, "status": "pending"}],
        }

        result_aggregate = merge_all(
            data_dict_aggregate, on="id", conflict="aggregate"
        )
        assert result_aggregate[0]["status"] == ["active", "pending"]

        # Test overwrite strategy
        result_overwrite = merge_all(
            data_dict_aggregate, on="id", conflict="overwrite"
        )
        assert result_overwrite[0]["status"] == "pending"  # Last source wins

        # Test ignore strategy
        result_ignore = merge_all(
            data_dict_aggregate, on="id", conflict="ignore"
        )
        assert result_ignore[0]["status"] == "active"  # First source preserved

    def test_custom_merge_strategy(self):
        """Test merge with custom callable strategy."""

        def custom_merge(old_val, new_val, field, merged_record, new_record):
            """Custom strategy: concatenate string values."""
            if isinstance(old_val, str) and isinstance(new_val, str):
                return f"{old_val},{new_val}"
            return new_val  # fallback to overwrite

        data_dict = {
            "source1": [{"id": 1, "tags": "python"}],
            "source2": [{"id": 1, "tags": "async"}],
        }

        result = merge_all(data_dict, on="id", conflict=custom_merge)

        assert result[0]["tags"] == "python,async"

    def test_strict_mode(self):
        """Test strict mode behavior."""
        # With strict=True (default), only merge records that exist in master table
        data_dict = {
            "master": [{"id": 1, "name": "Alice"}],  # First source is master
            "other": [
                {"id": 1, "score": 95},  # This will merge
                {"id": 2, "score": 88},  # This won't merge (not in master)
            ],
        }

        # Strict mode (default)
        result_strict = merge_all(data_dict, on="id")
        assert len(result_strict) == 1  # Only one merged record
        assert result_strict[0]["id"] == 1

        # With strict=False
        result_not_strict = merge_all(data_dict, on="id", how="outer")
        assert len(result_not_strict) == 2  # Both records included

    def test_missing_target_field(self):
        """Test behavior when target field is missing and auto_index=False."""
        data_dict = {
            "source1": [{"id": 1, "name": "Alice"}],
            "source2": [{"name": "Bob"}],  # Missing 'id' field
        }

        with patch("suze.builtins.loaders.logger") as mock_logger:
            result = merge_all(data_dict, on="id", on_missing="skip")

            # Should log error for missing target field
            mock_logger.debug.assert_called()

        # Only first record should be in result
        assert len(result) == 1
        assert result[0]["id"] == 1

    def test_target_field_none(self):
        """Test handling when target field value is None."""
        data_dict = {
            "source1": [{"id": None, "name": "Alice"}, {"id": 2, "name": "Bob"}],
            "source2": [{"id": 2, "score": 95}],
        }

        result = merge_all(data_dict, on="id", on_missing="skip")

        # Record with id=None should be skipped
        assert len(result) == 1
        assert result[0]["id"] == 2
        assert result[0]["name"] == "Bob"
        assert result[0]["score"] == 95

    def test_target_field_is_list(self):
        """Test that ValueError is raised when target field contains a list."""
        data_dict = {
            "source1": [{"id": [1, 2], "name": "Invalid"}],
            "source2": [{"id": [1, 2], "score": 100}],
        }

        with pytest.raises(ValueError, match="Key field 'id' must be hashable"):
            merge_all(data_dict, on="id")

    def test_empty_data_dict(self):
        """Test merge with empty input dictionary."""
        result = merge_all({}, on="id")
        assert result == {}

        result_no_target = merge_all({}, on=None)
        assert result_no_target == {}

    def test_single_source(self):
        """Test merge with only one data source."""
        data_dict = {"users": [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]}

        result = merge_all(data_dict, on="id")

        # Should return the same data (no merging needed)
        assert result == data_dict["users"]

    def test_nested_field_conflicts(self):
        """Test merge with multiple conflicting fields."""
        data_dict = {
            "source1": [{"id": 1, "name": "Alice", "status": "active"}],
            "source2": [{"id": 1, "name": "Alicia", "status": "pending", "score": 95}],
        }

        result = merge_all(data_dict, on="id", conflict="aggregate")

        assert result[0]["id"] == 1
        assert result[0]["name"] == ["Alice", "Alicia"]
        assert result[0]["status"] == ["active", "pending"]
        assert result[0]["score"] == 95

    def test_unicode_and_special_chars(self):
        """Test merge with unicode and special characters in data."""
        data_dict = {
            "source1": [
                {"id": 1, "name": " café", "emoji": "🎉"},
                {"id": 2, "name": "crème brûlée", "emoji": "🚀"},
            ],
            "source2": [
                {"id": 1, "description": "café with 🎉"},
                {"id": 2, "description": "crème brûlée 🚀"},
            ],
        }

        result = merge_all(data_dict, on="id")

        assert len(result) == 2
        assert result[0]["name"] == " café"
        assert result[0]["emoji"] == "🎉"
        assert result[0]["description"] == "café with 🎉"
        assert result[1]["name"] == "crème brûlée"

    def test_complex_nested_values(self):
        """Test merge with complex nested data structures as values."""
        data_dict = {
            "source1": [
                {"id": 1, "metadata": {"tags": ["python", "async"], "priority": 1}}
            ],
            "source2": [
                {
                    "id": 1,
                    "metadata": {"status": "active", "priority": 2},
                    "history": [{"date": "2023-01-01", "action": "create"}],
                }
            ],
        }

        result = merge_all(data_dict, on="id")

        # Metadata field should be aggregated
        assert isinstance(result[0]["metadata"], list)
        assert len(result[0]["metadata"]) == 2
        assert "history" in result[0]


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
