"""Collect optional dependencies for pipeline entry points.

Walks each DataRequest DAG (the same traversal `validate()` performs) but
collects `@requires` package names instead of checking them. Runs under
`deps.collecting()` so factories that bind their requests don't log missing-
dependency errors.

Limitations:
  - String strategies are resolved via `source.regs[stage].get(name)`. If the
    request is unbound (`source is None`), those are skipped with a warning.
  - Dynamic `dependency_requirements` (built at fetch time, not construction
    time) are invisible here. Keep the DAG static.
  - Version pinning is out of scope: we only know package *names*.
"""

from __future__ import annotations

import importlib
from typing import Iterable, List, Optional, Set
from pathlib import Path

# this should be extracted
from suze.management.daemon import _resolve, load_config
from suze.core.request import DataRequest
from suze.meta.deps import (
    collecting,
    collect_requires,
    collect_value_requires,
)
from suze.meta.log import get_logger

logger = get_logger("freeze")


def _collect_stage(request: DataRequest, stage_name: str, cfg) -> Set[str]:
    pkgs: Set[str] = set()
    strategy = cfg.strategy or "default"

    if callable(strategy):
        pkgs.update(collect_requires(strategy, params=cfg.parameters))
    elif request.source is not None and stage_name in request.source.regs:
        reg = request.source.regs[stage_name]
        fn = reg.get(strategy)
        if fn is not None:
            pkgs.update(collect_requires(fn, params=cfg.parameters))
        spec = reg.spec(strategy)
        if spec is not None and getattr(spec, "params_model", None) is not None:
            pkgs.update(collect_requires(spec.params_model))
    else:
        logger.warning(
            "freeze: cannot resolve stage %r strategy %r on unbound/unknown "
            "request; skipping", stage_name, strategy,
        )

    for pval in cfg.parameters.values():
        pkgs.update(collect_value_requires(pval))
    return pkgs


def collect_request(
    request: DataRequest, *, _seen: Optional[Set[str]] = None
) -> Set[str]:
    """All `@requires` packages reachable from one DataRequest DAG."""
    pkgs: Set[str] = set()
    if _seen is None:
        _seen = set()
    if request.request_id in _seen:
        return pkgs
    _seen.add(request.request_id)

    # The DataRequest subclass itself may be decorated.
    pkgs.update(collect_requires(type(request)))

    # The source (DataSource instance) may be decorated.
    if request.source is not None:
        pkgs.update(collect_requires(type(request.source)))

    for stage_name, cfg in request.stages.items():
        pkgs.update(_collect_stage(request, stage_name, cfg))

    for dep in request.dependency_requirements:
        pkgs.update(collect_request(dep, _seen=_seen))

    return pkgs


def freeze(config_paths: Iterable[str]) -> List[str]:
    """Return sorted, deduped package names for the given entry points."""
    paths = [Path(p) for p in config_paths]
    cfg = load_config(paths)
    requests = [p.request for p in cfg.pipelines]

    all_pkgs: Set[str] = set()
    with collecting():
        for request in requests:
            all_pkgs.update(collect_request(request))
    return sorted(all_pkgs)
