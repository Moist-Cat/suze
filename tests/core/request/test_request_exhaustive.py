"""Exhaustive enumeration over small feature spaces.

Every combination is enumerated — no sampling.
"""

import itertools
from typing import Any

import pytest

from suze.core.request import DataRequest, _types_compatible

from conftest import StageStub, PermissiveSource, TypedSource, TypedSpec


def _is_subsequence(sub, seq):
    it = iter(seq)
    return all(s in it for s in sub)


# ---------------------------------------------------------------------------
# E1 — stage ordering permutations
# ---------------------------------------------------------------------------

SOURCE_STAGES = ["a", "b", "c"]

_ALL_REQUEST_STAGES = list(
    itertools.chain.from_iterable(
        itertools.permutations(SOURCE_STAGES, r)
        for r in range(1, len(SOURCE_STAGES) + 1)
    )
)


@pytest.mark.parametrize("request_stages", _ALL_REQUEST_STAGES)
def test_stage_ordering_exhaustive(request_stages):
    source = PermissiveSource(source_id="s", stages=SOURCE_STAGES)
    stages = {name: StageStub() for name in request_stages}

    if _is_subsequence(request_stages, SOURCE_STAGES):
        DataRequest(source=source, request_id="x", stages=stages)
    else:
        with pytest.raises(ValueError, match="not in source order"):
            DataRequest(source=source, request_id="x", stages=stages)


# ---------------------------------------------------------------------------
# E2 — cache_key normalization matrix
# ---------------------------------------------------------------------------

CACHE_KEYS = [
    None,
    0,
    1,
    -1,
    2**64,
    2**128,
    "",
    "a",
    "b",
    ["a"],
    ["b"],
    ["a", "b"],
]


@pytest.mark.parametrize("key", CACHE_KEYS)
def test_cache_key_normalization_matrix(key):
    r = DataRequest(cache_key=key)
    h = hash(r)
    assert isinstance(h, int)
    assert 0 <= h < 2**32


# ---------------------------------------------------------------------------
# E3 — type-chain compatibility matrix
# ---------------------------------------------------------------------------

TYPES = [str, int, float, list, dict, Any, object, None]


def _expected_compatible(out_t, in_t):
    if out_t is None or in_t is None:
        return True
    if out_t is Any or in_t is Any:
        return True
    if out_t is object or in_t is object:
        return True
    try:
        return issubclass(out_t, in_t)
    except TypeError:
        return True


@pytest.mark.parametrize("out_t,in_t", list(itertools.product(TYPES, TYPES)))
def test_type_chain_matrix_via_validate(out_t, in_t):
    """Test type chain compatibility through the public validate surface."""
    source = TypedSource(
        stages=["a", "b"],
        specs={
            "a": {"default": TypedSpec(output_type=out_t)},
            "b": {"default": TypedSpec(input_type=in_t)},
        },
    )
    stages = {
        "a": StageStub(strategy="default"),
        "b": StageStub(strategy="default"),
    }
    if _expected_compatible(out_t, in_t):
        DataRequest(source=source, request_id="x", stages=stages)
    else:
        with pytest.raises(TypeError):
            DataRequest(source=source, request_id="x", stages=stages)


# ---------------------------------------------------------------------------
# E4 — DataRequest field-existence matrix
# ---------------------------------------------------------------------------


def test_all_fields_distinguish_hashes():
    """Changing exactly one field must change the hash."""
    source = PermissiveSource(source_id="s", stages=[])

    base = DataRequest(
        source=source,
        request_id="r",
        stages={"a": StageStub(strategy="default")},
        dependency_requirements=[],
    )
    h_base = hash(base)

    # Change one stage's strategy
    changed_stage = DataRequest(
        source=source,
        request_id="r",
        stages={"a": StageStub(strategy="alt")},
        dependency_requirements=[],
    )
    assert hash(changed_stage) != h_base

    # Add a dependency
    dep = DataRequest(source=source, request_id="dep", cache_key=7)
    changed_deps = DataRequest(
        source=source,
        request_id="r",
        stages={"a": StageStub(strategy="default")},
        dependency_requirements=[dep],
    )
    assert hash(changed_deps) != h_base


# ---------------------------------------------------------------------------
# E5 — cache_key int round-trip
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("key", list(range(0, 100)) + [2**63, 2**64 - 1])
def test_int_cache_key_round_trip(key):
    r = DataRequest(cache_key=key)
    assert hash(r) == key % (2**31)
