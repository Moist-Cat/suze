import bisect
from typing import Any, Dict, Callable
import operator
import re

try:
    from bs4 import BeautifulSoup
except ImportError:
    pass

try:
    from selectolax.lexbor import LexborHTMLParser
except ImportError:
    pass

from suze.meta.log import get_logger
from suze.meta.deps import requires


logger = get_logger("search")


def matches_query(
    item: Any,
    query: str,
    key: str,
    dependencies: Dict | None = None,
    accessor=None,
    case_sensitive=False,
) -> bool:
    del dependencies  # default doesn't use it
    if query is None:
        return True

    accessor = accessor or item.__getitem__
    if key:
        search_columns = [key]
    else:
        if hasattr(item, "keys"):
            search_columns = item.keys()
        else:
            # the whole item
            search_columns = [item]

    query = re.compile(query)

    for column in search_columns:
        val = accessor(column)
        if val is None or not isinstance(val, str):
            continue
        if not case_sensitive:
            val = val.lower()

        if re.search(query, val):
            return True
    return False


# linear
def linear_search(
    data: Any,
    dependencies,
    query: Any = None,
    key: str = None,
    match_function=None,
    remove_duplicates=False,
):
    """
    Perform a linear search on `data`. Add a result
    if `item` in `key` matches the query.
    `remove_duplicates` breaks early when finding a match.
    """
    match_function = match_function or matches_query
    if not query:
        return data

    if isinstance(query, Callable):
        query = query(key, dependencies)
    if not isinstance(query, list):
        query = [query]

    results = []
    for req in query:
        for item in data:
            if not item:
                logger.warning("Empty item found")
                continue
            if match_function(item, req, key, dependencies):
                results.append(item)
                if remove_duplicates:
                    break

    # search might remove items
    logger.info("Matched %d results", len(results))
    return results


def text_search(data: str, dependencies, query=None, key=None) -> list:
    """Substring search over a string or list of strings.

    Complements `linear_search` (which requires list[dict]). Used by
    FileDataSource for .txt and .log files.
    """
    del dependencies, key
    if not query:
        return data
    if isinstance(data, str):
        lines = data.splitlines()
    else:
        lines = list(data)
    return [line for line in lines if isinstance(line, str) and query in line]


def binary_search(data, dependencies, query: Any = None, key: str = None):
    """
    Assumes the items are sorted
    """
    if not query or not key:
        return data

    if isinstance(query, Callable):
        query = query(key, dependencies)
    if not isinstance(query, list):
        query = [query]

    # Binary search for efficient lookup
    results = []
    for req in query:
        idx = bisect.bisect_left(data, req, key=operator.itemgetter(key))
        idx_end = bisect.bisect_right(data, req, key=operator.itemgetter(key))
        # guard for 0 and end of array cases
        if idx < len(data) and data[idx][key] == req:
            if idx + 1 != idx_end:
                results.extend(data[idx:idx_end])
            else:
                results.append(data[idx])
    logger.info("Matched %d results", len(results))
    return results


_VALID_BUILDERS = ("bs4", "selectolax")


@requires(lambda p: ("selectolax",) if p.get("tree_builder") != "bs4" else ("bs4",))
def html_search(
    data: str | list[str],
    dependencies,
    get_attrs=None,
    search_attrs=None,
    query=None,
    fill=True,
    parser=None,
    bs4_parser="html.parser",
    tree_builder="selectolax",
    **kwargs,
) -> list:
    """
    Search strategy for HTML ASTs.

    tree_builder: "bs4" (default, backward compatible) or "selectolax".

    With selectolax, the 'name` kwarg be a tag name and `kwargs` must be
    CSS-expressible attributes (string values or True for existence).
    Regexes / callables / lists fall back to a manual predicate scan
    (correct but slower than native CSS).
    """
    del dependencies

    if tree_builder not in _VALID_BUILDERS:
        raise ValueError(f"tree_builder must be one of {_VALID_BUILDERS}")

    if not kwargs and not get_attrs:
        return data

    get_text = "full_text"
    if not get_attrs:
        get_attrs = [get_text]
    if not search_attrs:
        search_attrs = []

    if query is not None and not (len(search_attrs) == 1):
        raise ValueError(
            "query is only supported for requests that only fetch the text present in the page."
            "One query that covers multiple (or no) attributes is ambiguous."
        )
    # matches_query(item, ..., accessor=None) uses item[attr]; selectolax
    # Nodes don't support __getitem__, so query only works for the text case.
    if (
        query is not None
        and tree_builder == "selectolax"
        and search_attrs != [get_text]
    ):
        raise NotImplementedError(
            "selectolax tree_builder with query requires search_attrs == ['full_text']"
        )

    fetch_all = "*" in get_attrs

    if not isinstance(data, list):
        data = [data]

    results: list = []
    for page in data:
        tree = _parse_tree(page, tree_builder, bs4_parser)
        res = _tree_find_all(tree, tree_builder, **kwargs)

        if not res and fill:
            results.append({})

        for item in res:
            itemey: dict = {}
            if fetch_all:
                itemey = _tree_attrs(item, tree_builder).copy()
                itemey[get_text] = _tree_text(item, tree_builder)
            elif parser is not None:
                itemey = parser(item)
            else:
                if search_attrs == [get_text]:
                    accessor = lambda it: _tree_text(it, tree_builder)
                else:
                    accessor = None

                if query and not matches_query(
                    item, query, search_attrs, accessor=accessor
                ):
                    continue

                attrs = _tree_attrs(item, tree_builder)
                for attr in get_attrs:
                    itemey[attr] = (
                        _tree_text(item, tree_builder)
                        if attr == get_text
                        else attrs[attr]
                    )

            results.append(itemey)
    return results


# ---------------------------------------------------------------------------
# Tree-builder dispatch
# ---------------------------------------------------------------------------


def _parse_tree(page, tree_builder: str, bs4_parser: str):
    if tree_builder == "bs4":
        return BeautifulSoup(page, bs4_parser)
    return LexborHTMLParser(page)


def _tree_attrs(item, tree_builder: str) -> dict:
    return item.attrs if tree_builder == "bs4" else item.attributes


def _tree_text(item, tree_builder: str) -> str:
    return item.text if tree_builder == "bs4" else item.text()


def _tree_find_all(tree, tree_builder: str, **kwargs):
    name = kwargs.pop("name", None)
    if name is None:
        args = []
    else:
        args = [name]

    if tree_builder == "bs4":
        return tree.find_all(*args, **kwargs)
    selector = _css_from_find_args(args, kwargs)
    if selector is not None:
        return tree.css(selector)
    return _iterate_and_filter(tree, args, kwargs)


def _css_from_find_args(args, kwargs):
    """Translate bs4 find_all(*args, **kwargs) to a CSS selector, or None."""
    tag_parts: list[str] = []
    # do not modify params
    kwargs = kwargs.copy()
    for a in list(args):
        if isinstance(a, str):
            tag_parts.append(a)
        elif isinstance(a, (list, tuple)):
            for t in a:
                if not isinstance(t, str):
                    return None
                tag_parts.append(t)
        else:
            return None
    tag_sel = ",".join(tag_parts) if tag_parts else "*"

    attr_parts: list[str] = []
    for k, v in kwargs.items():
        if k == "attrs":
            if not isinstance(v, dict):
                return None
            for ak, av in v.items():
                p = _css_attr(ak, av)
                if p is None:
                    return None
                attr_parts.append(p)
        else:
            p = _css_attr(k, v)
            if p is None:
                return None
            attr_parts.append(p)

    return tag_sel + "".join(attr_parts)


def _css_attr(key: str, value) -> str | None:
    if key == "class_":
        key = "class"
    if value is True:
        return f"[{key}]"
    if isinstance(value, str):
        if key == "class":
            return f'[class~="{value}"]'
        return f'[{key}="{value}"]'
    return None


# ---------------------------------------------------------------------------
# Manual fallback: full bs4-compatible predicate scan (rarely hit)
# ---------------------------------------------------------------------------


def _iterate_and_filter(tree, args, kwargs):
    return [n for n in tree.iter() if _node_matches(n, args, kwargs)]


def _node_matches(node, args, kwargs) -> bool:
    if args:
        tag = node.tag or ""
        if not any(_tag_matches(tag, a) for a in args):
            return False
    for k, v in kwargs.items():
        if k == "attrs":
            if not isinstance(v, dict):
                return False
            for ak, av in v.items():
                if not _attr_match(node, ak, av):
                    return False
        elif not _attr_match(node, k, v):
            return False
    return True


def _tag_matches(tag: str, arg) -> bool:
    if isinstance(arg, str):
        return tag == arg
    if isinstance(arg, (list, tuple)):
        return tag in arg
    if callable(arg):
        try:
            return bool(arg(tag))
        except Exception:
            return False
    if hasattr(arg, "search"):
        return bool(arg.search(tag))
    return False


def _attr_match(node, key: str, value) -> bool:
    if key == "class_":
        key = "class"
    attrs = node.attributes
    if value is True:
        return key in attrs
    if value is False:
        return key not in attrs
    if key not in attrs:
        return False
    actual = attrs[key]
    if isinstance(value, str):
        return value in (actual or "").split() if key == "class" else actual == value
    if callable(value):
        try:
            return bool(value(actual))
        except Exception:
            return False
    if hasattr(value, "search"):
        return bool(value.search(actual or ""))
    if isinstance(value, (list, tuple)):
        return (
            any(v in (actual or "").split() for v in value)
            if key == "class"
            else actual in value
        )
    return False
