"""Optional dependency declarations for strategies and framework features.

Maintainers declare requirements with `@requires`:

    @requires("polars")
    class ParquetSink(Sink): ...

    @requires(lambda p: ("pandas",) if p.get("pand_schema") else ())
    def validate_stage(...): ...

Users get a clear error at `DataRequest` bind time — before any I/O runs —
listing every missing package across all stages of the request.
"""

from __future__ import annotations

import importlib.util
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Callable, Iterable, Sequence

from suze.meta.log import get_logger

_REQ_ATTR = "__suze_requires__"
_HINT_ATTR = "__suze_requires_hint__"
_REQ_ALIAS = "__suze_requires__alias"

_collecting: ContextVar[bool] = ContextVar("suze_collecting", default=False)

logger = get_logger("deps")

@contextmanager
def collecting():
    """Suppress missing-dependency errors; used by `suze freeze`."""
    token = _collecting.set(True)
    try:
        yield
    finally:
        _collecting.reset(token)


def collect_requires(
    target,
    *,
    params: dict | None = None,
    _out: list[str] | None = None,
) -> list[str]:
    """Append resolved requirement names to `_out` (or a new list)."""
    out = _out if _out is not None else []
    out.extend(resolve_requires(target, params))
    return out


def collect_value_requires(
    value: Any,
    *,
    _out: list[str] | None = None,
    _seen: set[int] | None = None,
) -> list[str]:
    out = _out if _out is not None else []
    if _seen is None:
        _seen = set()
    if isinstance(value, (str, int, float, bool, bytes, type(None))):
        return out
    if id(value) in _seen:
        return out
    _seen.add(id(value))

    if isinstance(value, dict):
        for v in value.values():
            collect_value_requires(v, _out=out, _seen=_seen)
        return out
    if isinstance(value, (list, tuple, set, frozenset)):
        for v in value:
            collect_value_requires(v, _out=out, _seen=_seen)
        return out

    cls = value if isinstance(value, type) else type(value)
    if get_requires(cls):
        collect_requires(cls, _out=out)
    if get_requires(value):
        collect_requires(value, _out=out)
    return out


def requires(*items, hint: str | None = None, alias: str | None = None):
    """Declare optional dependencies on a function or class.

    Args:
        *items: Each item is either
            - a ``str`` package name (checked via ``importlib.util.find_spec``), or
            - a ``Callable[[dict], Iterable[str] | str]`` that receives the
              stage's parameter dict and returns package name(s). Use this
              when the requirement depends on parameter values.
        hint: Optional installation hint shown in the error message.
    """
    def decorator(target):
        existing = getattr(target, _REQ_ATTR, ())
        setattr(target, _REQ_ATTR, tuple(existing) + tuple(items))
        if hint is not None:
            setattr(target, _HINT_ATTR, hint)
        if alias is not None:
            setattr(target, _REQ_ALIAS, alias)
        return target
    return decorator


def get_requires(target) -> tuple:
    """Return the raw requirement items declared on ``target``."""
    alias = getattr(target, _REQ_ALIAS, {})
    _reqs = tuple(getattr(target, _REQ_ATTR, ()))
    reqs = []
    for req in _reqs:
        reqs.append(alias.get(req, req))
    return reqs


def resolve_requires(target, params: dict | None = None) -> list[str]:
    """Resolve requirement items into concrete package names.

    Callables are invoked with ``params`` (a dict, or ``{}`` if none) and may
    return a single string or an iterable of strings.
    """
    items = get_requires(target)
    if not items:
        return []
    params = params or {}
    out: list[str] = []
    for item in items:
        if callable(item):
            result = item(params)
            if isinstance(result, str):
                out.append(result)
            else:
                out.extend(result)
        else:
            out.append(item)
    return list(dict.fromkeys(out))  # dedupe, preserve order


def missing_packages(packages: Sequence[str]) -> list[str]:
    """Return the subset of ``packages`` that cannot be imported."""
    return [p for p in packages if importlib.util.find_spec(p) is None]


def missing_dep(missing, context, hint):
    missing = list(missing)
    context = context
    install = f"pip install {' '.join(missing)}"
    lines = [
        f"Missing optional dependencies for {context}:",
        f"  {', '.join(missing)}",
        f"  - {hint or install}",
    ]
    return "\n".join(lines)


def _target_name(target) -> str:
    name = getattr(target, "__name__", None)
    if isinstance(name, str):
        return name
    return type(target).__name__
