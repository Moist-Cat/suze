"""Data loading utilities for various file formats and network sources.

This module provides asynchronous data loaders for text files, structured data
formats (JSON, CSV, TSV), log files, HTTP resources, YouTube content, and
data transformation operations.
"""

import json
import csv
from collections import defaultdict
from enum import Enum
from pathlib import Path
import asyncio
from typing import Any, Callable, Iterable, Literal, Mapping, Sequence
import importlib
import logging

for name in ("aiohttp", "aiofiles", "sqlalchemy"):
    try:
        globals()[name] = importlib.import_module(name)
    except ImportError:
        pass

from suze.meta.log import get_logger
from suze.core.retry import with_retry, RetryConfig
from suze.meta.deps import requires


logger = get_logger("loader")


# I/O
# file system
@requires("aiofiles", hint="pip install aiofiles # for suze.builtins.loaders.text_loader, default loader for text files")
async def text_loader(file_path: Path) -> str:
    """Asynchronously loads a text file.

    Args:
        file_path: Path to the text file to load.

    Returns:
        The file contents as a string.

    Raises:
        IOError: If the file cannot be read.

    Example:
        >>> content = await text_loader(Path("data.txt"))
    """
    logger.debug(f"Loading text file: {file_path}")
    try:
        async with aiofiles.open(file_path, mode="r", encoding="utf8") as fd:
            return await fd.read()
    except (IOError, UnicodeDecodeError) as e:
        logger.error(f"Failed to read file {file_path}: {e}")
        raise


async def json_loader(file_path: Path):
    """Asynchronously loads and parses a JSON file.

    Args:
        file_path: Path to the JSON file to load.

    Returns:
        Parsed JSON data (typically dict or list).

    Raises:
        IOError: If the file cannot be read.
        json.JSONDecodeError: If the file contains invalid JSON.

    Example:
        >>> data = await json_loader(Path("config.json"))
    """
    logger.debug(f"Loading JSON file: {file_path}")
    content = await text_loader(file_path)
    try:
        data = json.loads(content)
        logger.debug(f"Successfully parsed JSON from {file_path}")
        return data
    except json.JSONDecodeError as e:
        logger.error(f"Failed to parse JSON from {file_path}: {str(e)}")
        raise


async def mloader(file_path: Path, glob: str, loader, max_concurrency: int = 50):
    logger.debug(
        "Loading all files that match %s in %s with %s",
        glob,
        str(file_path),
        loader.__name__,
    )

    sem = asyncio.Semaphore(max_concurrency)

    async def _limited(path: Path):
        async with sem:  # only N loaders in flight at once
            return await loader(path)

    reqs = [_limited(p) for p in file_path.glob(glob)]
    data = await asyncio.gather(*reqs)
    logger.debug("Successfully parsed data from %s", str(file_path))
    return data


async def tsv_loader(file_path: Path):
    """Asynchronously loads and parses a TSV (Tab-Separated Values) file.

    Args:
        file_path: Path to the TSV file to load.

    Returns:
        List of dictionaries where each dictionary represents a row,
        with column names as keys.

    Raises:
        IOError: If the file cannot be read.
        csv.Error: If the TSV format is invalid.

    Example:
        >>> rows = await tsv_loader(Path("data.tsv"))
        >>> # rows[0] = {'col1': 'value1', 'col2': 'value2', ...}
    """
    logger.debug(f"Loading TSV file: {file_path}")
    content = await text_loader(file_path)
    try:
        data = list(csv.DictReader(content.splitlines(), delimiter="\t", quotechar='"'))
        logger.debug(f"Successfully parsed {len(data)} rows from TSV file {file_path}")
        return data
    except Exception as e:
        logger.error(f"Failed to parse TSV from {file_path}: {str(e)}")
        raise


async def csv_loader(file_path: Path):
    """Asynchronously loads and parses a CSV (Comma-Separated Values) file.

    Args:
        file_path: Path to the CSV file to load.

    Returns:
        List of dictionaries where each dictionary represents a row,
        with column names as keys. Uses comma as delimiter.

    Raises:
        IOError: If the file cannot be read.
        csv.Error: If the CSV format is invalid.

    Example:
        >>> rows = await csv_loader(Path("data.csv"))
        >>> # rows[0] = {'col1': 'value1', 'col2': 'value2', ...}
    """
    logger.debug(f"Loading CSV file: {file_path}")
    content = await text_loader(file_path)
    try:
        data = list(csv.DictReader(content.splitlines(), quotechar='"'))
        logger.debug(f"Successfully parsed {len(data)} rows from CSV file {file_path}")
        return data
    except Exception as e:
        logger.error(f"Failed to parse CSV from {file_path}: {str(e)}")
        raise


async def log_loader(file_path: Path):
    """Asynchronously loads a log file, splitting it into lines.

    Args:
        file_path: Path to the log file to load.

    Returns:
        List of strings, where each string is a line from the log file.

    Example:
        >>> lines = await log_loader(Path("app.log"))
        >>> # lines = ['2023-01-01 INFO: Starting app', ...]
    """
    logger.debug(f"Loading log file: {file_path}")
    content = await text_loader(file_path)
    lines = content.splitlines()
    logger.debug(f"Loaded {len(lines)} lines from log file {file_path}")
    return lines


# db
@requires("sqlalchemy", hint="pip install sqlalchemy # for suze.builtins.loader.db_loader")
async def db_loader(uri: str, query: str):
    engine = sqlalchemy.create_engine(uri)

    with engine.begin() as conn:
        conn.execute(sqlalchemy.text("SET TRANSACTION READ ONLY"))
        result = conn.execute(sqlalchemy.text(query))
        return [dict(row._mapping) for row in result]


# net
@with_retry(RetryConfig(max_attempts=10))
async def http_loader(
    session, url, method, request_data, headers, raw=False
) -> dict | str:
    """Asynchronously loads data from an HTTP endpoint.

    Args:
        session: aiohttp.ClientSession instance for making requests.
        url: The URL to request.
        method: HTTP method (e.g., 'GET', 'POST').
        request_data: Dictionary of request parameters (passed to aiohttp).
        headers: Dictionary of HTTP headers.
        raw: If True, returns the raw aiohttp response object.
            If False (default), processes the response based on content type.

    Returns:
        If raw=True: aiohttp.ClientResponse object.
        If raw=False and content-type is JSON: parsed JSON data.
        If raw=False and content-type is not JSON: response text as string.

    Raises:
        aiohttp.ClientResponseError: For HTTP error status codes (≥400).
        aiohttp.ClientError: For network or connection errors.

    Example:
        >>> session = aiohttp.ClientSession()
        >>> data = await http_loader(
        ...     session=session,
        ...     url="https://api.example.com/data",
        ...     method="GET",
        ...     request_data={},
        ...     headers={"Authorization": "Bearer token"}
        ... )
    """
    logger.debug(f"Making HTTP {method} request to: {url}")
    logger.debug(f"Request headers: {headers}")
    logger.debug(f"Request data: {request_data}")

    try:
        async with session.request(
            method=method, url=url, headers=headers, **request_data
        ) as response:
            if raw:
                return response
            # Get response content
            content = await response.read()
            content_length = len(content)

            logger.debug(
                f"Response status: {response.status}, Content length: {content_length} bytes"
            )

            if response.status >= 400:
                logger.warning(f"HTTP error {response.status} for URL: {url}")
                # Raise HTTP error for error status codes
                raise aiohttp.ClientResponseError(
                    request_info=response.request_info,
                    history=response.history,
                    status=response.status,
                    message=f"HTTP {response.status}",
                    headers=response.headers,
                )

            # Return appropriate format based on content type
            content_type = response.headers.get("content-type", "").lower()
            logger.debug(f"Response content-type: {content_type}")

            if "application/json" in content_type:
                logger.debug("Parsing response as JSON")
                return await response.json()
            else:
                logger.debug("Returning response as text")
                return content.decode("utf-8")

    except Exception as e:
        logger.error(f"HTTP request failed for {url}: {str(e)}")
        raise


# in memory
class ConflictPolicy(str, Enum):
    """How to resolve a field that is present in both matched records.

    Only ``AGGREGATE`` and ``RAISE`` are associative; ``OVERWRITE`` and
    ``IGNORE`` depend on the order of the fold (i.e. on source order).
    """

    AGGREGATE = "aggregate"   # collect conflicting values into a list
    OVERWRITE = "overwrite"   # incoming (right) value wins
    IGNORE = "ignore"         # existing (left) value wins
    RAISE = "raise"           # error on any field conflict


#: Custom handler.  Receives ``(old_value, new_value, field, merged_record,
#: incoming_record)`` and returns the resolved value.  Mirrors the old
#: ``merge_strategy`` callable signature.
ConflictCallable = Callable[[Any, Any, str, dict, dict], Any]

ConflictSpec = ConflictPolicy | ConflictCallable
OnMissing = Literal["error", "skip", "null"]
JoinHow = Literal["inner", "left", "right", "outer"]

_SKIP = object()


# ---------------------------------------------------------------------------
# Internals
# ---------------------------------------------------------------------------

def _extract_key(
    record: Any,
    on: str,
    on_missing: OnMissing,
    side: str,
) -> Any:
    """Return the join key of ``record``, or ``_SKIP`` if it must be dropped.

    ``None`` is returned as-is when ``on_missing == "null"``; ``None`` keys
    are never matched (SQL ``NULL`` semantics).
    """
    if not isinstance(record, dict):
        if on_missing == "error":
            raise TypeError(
                f"Expected dict record from {side!r}, got {type(record).__name__}"
            )
        logger.debug("Skipping non-dict record from %s: %r", side, record)
        return _SKIP

    if on not in record:
        if on_missing == "error":
            raise KeyError(
                f"Key field {on!r} missing from {side!r} record: {record!r}"
            )
        if on_missing == "skip":
            logger.debug(
                "Skipping %s record without key %r: %r", side, on, record
            )
            return _SKIP
        if on_missing == "null":
            return None
        raise ValueError(f"Unknown on_missing value: {on_missing!r}")

    value = record[on]
    if value is None:
        if on_missing == "error":
            raise ValueError(
                f"Null key for field {on!r} in {side!r} record: {record!r}"
            )
        if on_missing == "skip":
            logger.debug(
                "Skipping %s record with null key %r: %r", side, on, record
            )
            return _SKIP
        return None

    try:
        hash(value)
    except TypeError as exc:
        raise ValueError(
            f"Key field {on!r} must be hashable, got {value!r}"
        ) from exc

    return value


def _resolve_conflict(
    policy: ConflictSpec,
    old: Any,
    new: Any,
    field: str,
    merged: dict,
    incoming: dict,
) -> Any:
    if callable(policy):
        return policy(old, new, field, merged, incoming)

    if policy == ConflictPolicy.AGGREGATE:
        # Match old behavior: promote scalar→list on first conflict,
        # then extend.  Uses ``+`` (not ``.append``) so inputs are never
        # mutated in place.
        if isinstance(old, list):
            return old + [new]
        return [old, new]

    if policy == ConflictPolicy.OVERWRITE:
        return new

    if policy == ConflictPolicy.IGNORE:
        return old

    if policy == ConflictPolicy.RAISE:
        raise ValueError(f"Conflict on field {field!r}: {old!r} vs {new!r}")

    raise ValueError(f"Unknown conflict policy: {policy!r}")


def _merge_pair(
    left: dict,
    right: dict,
    on: str,
    conflict: ConflictSpec,
    conflict_per_field: Mapping[str, ConflictSpec] | None,
) -> dict:
    """Merge one matched ``(left, right)`` pair into a new dict.

    The key field ``on`` is written once from ``left`` and never participates
    in conflict resolution.  Inputs are not mutated.
    """
    merged = dict(left)
    overrides = conflict_per_field or {}

    for field, value in right.items():
        if field == on:
            # Left is authoritative for the key.  (In a valid record the
            # left side always carries the key, so this branch is a no-op.)
            continue
        if field not in merged:
            merged[field] = value
            continue
        policy = overrides.get(field, conflict)
        merged[field] = _resolve_conflict(
            policy, merged[field], value, field, merged, right
        )

    return merged


# ---------------------------------------------------------------------------
# Binary join
# ---------------------------------------------------------------------------

def join_two(
    left: Sequence[dict],
    right: Sequence[dict],
    *,
    on: str,
    how: JoinHow = "left",
    conflict: ConflictSpec = ConflictPolicy.AGGREGATE,
    conflict_per_field: Mapping[str, ConflictSpec] | None = None,
    on_missing: OnMissing = "error",
) -> list[dict]:
    """SQL-like join of two record sequences on a shared key.

    Duplicate keys *within* one side produce a cross-product (multiple
    output rows), matching SQL.  If you need within-source aggregation,
    preprocess the source before joining.

    Args:
        left: Left record list.
        right: Right record list.
        on: Name of the join key field.
        how: Join type: ``"inner"``, ``"left"``, ``"right"``, or ``"outer"``.
        conflict: Default policy for fields present in both matched records.
        conflict_per_field: Optional per-field overrides.  Fields not listed
            fall back to ``conflict``.
        on_missing: What to do when a record lacks ``on`` or has ``None``:
            ``"error"`` (raise), ``"skip"`` (drop the record), or
            ``"null"`` (treat key as ``None``; null keys never match).

    Returns:
        A new list of dicts.  Inputs are not mutated.

    Notes:
        * The key field is written once (from the left side on matched rows,
          from whichever side supplied it on unmatched rows) and is never
          subject to ``conflict``.
        * ``how="right"`` keeps every right record; ``conflict`` semantics
          are unchanged (right is still the "incoming" side for ``OVERWRITE``).
        * ``on_missing="null"`` is the SQL-consistent option for records
          that legitimately carry a null key.
    """
    if how not in ("inner", "left", "right", "outer"):
        raise ValueError(f"Unknown join type: {how!r}")

    # Index right records by key.  Null keys are excluded from the index
    # (they never match) but retained in ``right_records`` for outer/right.
    right_by_key: dict[Any, list[tuple[int, dict]]] = defaultdict(list)
    right_records: list[tuple[int, dict, Any]] = []
    for idx, rec in enumerate(right):
        key = _extract_key(rec, on, on_missing, side="right")
        if key is _SKIP:
            continue
        right_records.append((idx, rec, key))
        if key is not None:
            right_by_key[key].append((idx, rec))

    result: list[dict] = []
    matched_right: set[int] = set()

    for lrec in left:
        lkey = _extract_key(lrec, on, on_missing, side="left")
        if lkey is _SKIP:
            continue

        matches = right_by_key.get(lkey, ()) if lkey is not None else ()

        if matches:
            for ridx, rrec in matches:
                matched_right.add(ridx)
                result.append(
                    _merge_pair(lrec, rrec, on, conflict, conflict_per_field)
                )
        elif how in ("left", "outer"):
            # Unmatched left record — appears as-is (null keys included)
            result.append(dict(lrec))

    if how in ("right", "outer"):
        for ridx, rrec, _key in right_records:
            if ridx not in matched_right:
                result.append(dict(rrec))

    return result


# ---------------------------------------------------------------------------
# N-way fold
# ---------------------------------------------------------------------------

def merge_all(
    sources: Mapping[str, Sequence[dict]],
    *,
    on: str,
    master: str,
    how: Literal["inner", "left", "outer"] = "left",
    conflict: ConflictSpec = ConflictPolicy.AGGREGATE,
    conflict_per_field: Mapping[str, ConflictSpec] | None = None,
    on_missing: OnMissing = "error",
) -> list[dict]:
    """Left-fold every source onto ``master`` via :func:`join_two`.

    Args:
        sources: Mapping of source-id → record sequence.
        on: Join key field name.
        master: Source id used as the initial left table.  Must be a key
            in ``sources``.
        how: Uniform join type applied at every fold step.  ``"right"`` is
            rejected: right-joining along a fold produces incoherent
            semantics (the master drifts).  Use ``join_two`` directly if
            you need right-join patterns.
        conflict, conflict_per_field, on_missing: As in :func:`join_two`.

    Returns:
        Merged record list.

    Notes:
        * The fold is ``reduce(join_two, [sources[k] for k in sources if k
          != master], initializer=sources[master])``.  Source order beyond
          ``master`` affects results only for non-associative conflict
          policies (``OVERWRITE`` / ``IGNORE``).
        * For per-step strategies, call :func:`join_two` yourself inside
          ``functools.reduce`` — that is the escape hatch.
    """
    if master not in sources:
        raise KeyError(
            f"Master source {master!r} not in sources: {list(sources)}"
        )
    if how == "right":
        raise ValueError(
            "merge_all does not support how='right'; "
            "use join_two directly if you need right-join fold semantics."
        )
    if how not in ("inner", "left", "outer"):
        raise ValueError(f"Unknown join type: {how!r}")

    ordered = [master] + [k for k in sources if k != master]
    acc = list(sources[master])

    for src in ordered[1:]:
        acc = join_two(
            acc,
            sources[src],
            on=on,
            how=how,
            conflict=conflict,
            conflict_per_field=conflict_per_field,
            on_missing=on_missing,
        )

    return acc

# ---------------------------------------------------------------------------
# Preprocessing / flattening escape hatches
# ---------------------------------------------------------------------------

def select(
    sources: Mapping[str, Sequence[dict]],
    keys: Iterable[str],
) -> dict[str, list[dict]]:
    """Filter ``sources`` to the given identifiers.

    Escape hatch for the old ``selector`` argument.  Returns a new dict;
    input is not mutated.
    """
    wanted = set(keys)
    return {k: list(v) for k, v in sources.items() if k in wanted}


def align_by_position(
    sources: Mapping[str, Sequence[dict]],
    *,
    key: str,
    require_equal_lengths: bool = True,
) -> dict[str, list[dict]]:
    """Synthesize ``key`` from list position where it is absent.

    Escape hatch for the old ``auto_index=True`` behavior.  This is a
    normalization step — run it *before* joining so the join itself only
    ever sees a well-formed key column.

    Args:
        sources: Source records.
        key: Name of the key field to fill in.
        require_equal_lengths: If ``True`` (default, matching the old
            ``assert``), raise if any two sources have different lengths.
            Set ``False`` to allow ragged sources.

    Returns:
        A new mapping.  Records that already carry ``key`` are passed
        through by reference; records that do not are shallow-copied so
        the caller's data is not mutated.
    """
    lengths = {name: len(recs) for name, recs in sources.items()}
    if require_equal_lengths and len(set(lengths.values())) > 1:
        raise ValueError(f"Sources have mismatched lengths: {lengths}")

    out: dict[str, list[dict]] = {}
    for name, records in sources.items():
        aligned: list[dict] = []
        for i, rec in enumerate(records):
            if not isinstance(rec, dict):
                logger.debug(
                    "align_by_position: skipping non-dict record from %s: %r",
                    name, rec,
                )
                continue
            if key in rec:
                aligned.append(rec)
            else:
                new_rec = dict(rec)
                new_rec[key] = i
                aligned.append(new_rec)
        out[name] = aligned
    return out


def flatten(
    sources: Mapping[str, Iterable[dict]],
    *,
    selector: Iterable[str] | None = None,
) -> list[dict]:
    """Concatenate all records from selected sources into one list.

    Escape hatch for the old ``merge_loader(target=None)`` path.  Does
    not perform any joining or conflict resolution.

    Args:
        sources: Mapping of source-id → iterable of records.
        selector: Optional subset of source ids to include.  If ``None``,
            all sources are included.

    Returns:
        A list of records in source-iteration order.
    """
    wanted = set(selector) if selector is not None else None
    result: list[dict] = []
    for name, records in sources.items():
        if wanted is not None and name not in wanted:
            continue
        for rec in records:
            if not isinstance(rec, dict):
                logger.debug(
                    "flatten: skipping non-dict record from %s: %r", name, rec
                )
                continue
            result.append(rec)
    return result


async def split_loader(requests, return_exceptions=False):
    """Executes multiple data loading requests concurrently.

    This function is useful for parallelizing independent data loading operations.

    Args:
        requests: List of request objects that have a `fetch()` method.
            Each request should return awaitable data.

    Returns:
        List of results from all requests, in the same order as the input.

    Example:
        >>> requests = [HttpRequest(url1), HttpRequest(url2), FileRequest(path)]
        >>> results = await split_loader(requests)
        >>> # results = [data_from_url1, data_from_url2, file_contents]
    """
    # split_loader is important as well
    logger.info(f"Starting split loader with {len(requests)} requests")
    logger.debug(f"Request details: %s", requests)

    tasks = [req.fetch() for req in requests]
    results = await asyncio.gather(*tasks, return_exceptions=return_exceptions)
    logger.info(f"Successfully processed {len(results)} requests in split loader")
    return results
