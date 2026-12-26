"""search.py — matches_query, linear, binary, text, html."""

import pytest

from suze.builtins.search import (
    binary_search, linear_search, matches_query, text_search,
)


class TestMatchesQuery:
    def test_matches_by_key(self):
        assert matches_query({"a": "hello world"}, "hello", "a") is True

    def test_no_match(self):
        assert matches_query({"a": "hello"}, "xyz", "a") is False

    def test_matches_all_columns_when_key_none(self):
        assert matches_query({"a": "x", "b": "hello"}, "hello", None) is True

    def test_case_sensitive(self):
        assert matches_query({"a": "Hello"}, "hello", "a", case_sensitive=True) is False
        assert matches_query({"a": "Hello"}, "hello", "a", case_sensitive=False) is True

    @pytest.mark.xfail(
        reason="BUG: matches_query returns early on first None value "
               "(`return query is None`) instead of skipping that column — "
               "any None field before the match aborts the scan",
        strict=True,
    )
    def test_none_in_first_field_does_not_abort_scan(self):
        item = {"a": None, "b": "hello"}
        assert matches_query(item, "hello", None) is True

    @pytest.mark.xfail(
        reason="BUG: matches_query calls .lower() on the field value without "
               "type check — non-string values (int, bool, etc.) crash",
        strict=True,
    )
    def test_non_string_field_values_do_not_crash(self):
        assert matches_query({"n": 42}, "42", "n") is True


class TestLinearSearch:
    def test_empty_query_returns_all(self):
        data = [{"a": "x"}, {"a": "y"}]
        assert linear_search(data, None, query=None) == data

    def test_basic_match(self):
        data = [{"a": "foo"}, {"a": "bar"}]
        assert linear_search(data, None, query="foo", key="a") == [{"a": "foo"}]

    def test_callable_query(self):
        data = [{"a": "x"}, {"a": "y"}]
        def q(key, deps):
            return ["x"]
        assert linear_search(data, None, query=q, key="a") == [{"a": "x"}]

    def test_remove_duplicates_breaks_early(self):
        data = [{"a": "x"}, {"a": "x"}, {"a": "y"}]
        result = linear_search(
            data, None, query="x", key="a", remove_duplicates=True
        )
        assert result == [{"a": "x"}]

    @pytest.mark.xfail(
        reason="BUG: linear_search passes query=None to matches_query when a "
               "callable query returns None — re.compile(None) raises TypeError",
        strict=True,
    )
    def test_callable_returning_none_does_not_crash(self):
        def q(key, deps):
            return None
        # Should treat as "no query" → return data unchanged
        assert linear_search([{"a": "x"}], None, query=q, key="a") == [{"a": "x"}]


class TestBinarySearch:
    def test_empty_query_returns_all(self):
        data = [{"k": 1}, {"k": 2}]
        assert binary_search(data, None, query=None, key="k") == data

    def test_sorted_data_matches(self):
        data = [{"k": 1}, {"k": 2}, {"k": 3}]
        assert binary_search(data, None, query=2, key="k") == [{"k": 2}]

    def test_multiple_matches(self):
        data = [{"k": 1}, {"k": 2}, {"k": 2}, {"k": 3}]
        result = binary_search(data, None, query=2, key="k")
        assert len(result) == 2

    def test_missing_value_returns_empty(self):
        data = [{"k": 1}, {"k": 3}]
        assert binary_search(data, None, query=2, key="k") == []

    @pytest.mark.xfail(
        reason="BUG: binary_search assumes sorted input with no check — "
               "unsorted data silently returns wrong/empty results",
    )
    def test_unsorted_data_is_detected_or_handled(self):
        data = [{"k": 3}, {"k": 1}, {"k": 2}]  # NOT sorted
        result = binary_search(data, None, query=2, key="k")
        assert result == [{"k": 2}]


class TestTextSearch:
    def test_string_input(self):
        data = "line one\nline two\nline three"
        assert text_search(data, None, query="two") == ["line two"]

    def test_list_input(self):
        data = ["alpha", "beta", "gamma"]
        assert text_search(data, None, query="et") == ["beta"]

    def test_empty_query_returns_data(self):
        assert text_search("x", None, query=None) == "x"

    def test_non_string_lines_skipped(self):
        data = ["hello", 42, "world"]
        assert text_search(data, None, query="hello") == ["hello"]


# ---------- html_search: skip if libs missing ----------

bs4 = pytest.importorskip("bs4")
selectolax = pytest.importorskip("selectolax")

from suze.builtins.search import html_search


class TestHtmlSearch:
    def test_bs4_basic(self):
        html = "<html><body><a href='x'>text</a></body></html>"
        result = html_search(
            html, None, "a", get_attrs=["href"], tree_builder="bs4"
        )
        assert result == [{"href": "x"}]

    def test_selectolax_basic(self):
        html = "<html><body><a href='x'>text</a></body></html>"
        result = html_search(
            html, None, "a", get_attrs=["href"], tree_builder="selectolax"
        )
        assert result == [{"href": "x"}]

    def test_fill_when_no_matches(self):
        html = "<div></div>"
        result = html_search(
            html, None, "a", get_attrs=["href"], fill=True, tree_builder="bs4"
        )
        assert result == [{}]

    def test_invalid_tree_builder_raises(self):
        with pytest.raises(ValueError, match="tree_builder"):
            html_search("<div/>", None, "a", tree_builder="nonsense")
