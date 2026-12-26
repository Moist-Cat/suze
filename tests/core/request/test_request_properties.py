"""Hypothesis property tests for DataRequest invariants."""

import pytest
from hypothesis import given, settings, strategies as st, assume

from suze.core.request import DataRequest

from conftest import StageStub, PermissiveSource


# ---------------------------------------------------------------------------
# Generators
# ---------------------------------------------------------------------------


@st.composite
def cache_keys(draw):
    return draw(
        st.one_of(
            st.none(),
            st.integers(min_value=0, max_value=2**64 - 1),
            st.text(max_size=20),
            st.lists(st.text(max_size=5), max_size=4),
        )
    )


@st.composite
def stage_dicts(draw):
    return draw(
        st.dictionaries(
            keys=st.text(alphabet="abcdefgh", min_size=1, max_size=4),
            values=st.builds(
                StageStub,
                strategy=st.sampled_from([None, "default", "alt"]),
                parameters=st.just({}),
            ),
            max_size=3,
        )
    )


def fresh_source(source_id="s"):
    return PermissiveSource(source_id=source_id, stages=[])


# ---------------------------------------------------------------------------
# P1/P2 — cache_key idempotence
# ---------------------------------------------------------------------------


@given(key=cache_keys())
def test_cache_key_idempotent(key):
    r1 = DataRequest(cache_key=key)
    r2 = DataRequest(cache_key=key)
    assert hash(r1) == hash(r2)


@given(key=cache_keys())
def test_hash_stable_under_repeat(key):
    r = DataRequest(cache_key=key)
    assert hash(r) == hash(r)


# ---------------------------------------------------------------------------
# P3 — hash range
# ---------------------------------------------------------------------------


@given(key=st.text(max_size=20))
def test_hash_in_range_for_string_key(key):
    r = DataRequest(cache_key=key)
    assert 0 <= hash(r) < 2**31


@given(key=st.lists(st.text(max_size=5), max_size=4))
def test_hash_in_range_for_list_key(key):
    r = DataRequest(cache_key=key)
    assert 0 <= hash(r) < 2**31


# ---------------------------------------------------------------------------
# P4 — structural equality
# ---------------------------------------------------------------------------


@given(
    source_id=st.text(min_size=1, max_size=8),
    stages=stage_dicts(),
)
@settings(max_examples=200)
def test_structural_equality(source_id, stages):
    source = fresh_source(source_id)
    # Build fresh StageStub instances so the two requests don't share objects
    s1 = {
        k: StageStub(strategy=v.strategy, parameters=v.parameters)
        for k, v in stages.items()
    }
    s2 = {
        k: StageStub(strategy=v.strategy, parameters=v.parameters)
        for k, v in stages.items()
    }
    r1 = DataRequest(source=source, request_id="r1", stages=s1)
    r2 = DataRequest(source=source, request_id="r2", stages=s2)
    assert hash(r1) == hash(r2)


# ---------------------------------------------------------------------------
# P5 — stage dict order independence
# ---------------------------------------------------------------------------


@given(stages=stage_dicts())
@settings(max_examples=100)
def test_stage_dict_order_independent(stages):
    source = fresh_source()
    reversed_stages = dict(reversed(list(stages.items())))
    s1 = {
        k: StageStub(strategy=v.strategy, parameters=v.parameters)
        for k, v in stages.items()
    }
    s2 = {
        k: StageStub(strategy=v.strategy, parameters=v.parameters)
        for k, v in reversed_stages.items()
    }
    r1 = DataRequest(source=source, request_id="r1", stages=s1)
    r2 = DataRequest(source=source, request_id="r2", stages=s2)
    assert hash(r1) == hash(r2)


# ---------------------------------------------------------------------------
# P6 — dependency order independence
# ---------------------------------------------------------------------------


@given(n=st.integers(min_value=0, max_value=5))
@settings(max_examples=50)
def test_dep_order_independent(n):
    source = fresh_source()
    deps = [
        DataRequest(source=source, request_id=f"d{i}", cache_key=i + 1)
        for i in range(n)
    ]
    r1 = DataRequest(source=source, request_id="r1", dependency_requirements=deps)
    r2 = DataRequest(
        source=source,
        request_id="r2",
        # prefer random.choice or equivalent
        dependency_requirements=list(reversed(deps)),
    )
    assert hash(r1) == hash(r2)


# ---------------------------------------------------------------------------
# P7 — class discrimination
# ---------------------------------------------------------------------------


@given(stages=stage_dicts())
@settings(max_examples=50)
def test_class_discrimination(stages):
    source = fresh_source()

    class A(DataRequest):
        pass

    class B(DataRequest):
        pass

    s1 = {
        k: StageStub(strategy=v.strategy, parameters=v.parameters)
        for k, v in stages.items()
    }
    s2 = {
        k: StageStub(strategy=v.strategy, parameters=v.parameters)
        for k, v in stages.items()
    }
    ra = A(source=source, request_id="r", stages=s1)
    rb = B(source=source, request_id="r", stages=s2)
    # Distinct class names => distinct hashes (collision probability 2^-31)
    assert hash(ra) != hash(rb)


# ---------------------------------------------------------------------------
# P8/P9 — bind invariants
# ---------------------------------------------------------------------------


@given(key=st.integers(min_value=1, max_value=2**32))
def test_bind_idempotent_and_preserves_hash(key):
    source = fresh_source()
    r = DataRequest(cache_key=key)
    h_before = hash(r)
    r.bind(source)
    r.bind(source)  # must not raise, must not change hash
    assert hash(r) == h_before


@given(
    s1_id=st.text(min_size=1, max_size=4),
    s2_id=st.text(min_size=1, max_size=4),
)
@settings(max_examples=50)
def test_bind_mismatch_raises(s1_id, s2_id):
    assume(s1_id != s2_id)
    s1 = fresh_source(s1_id)
    s2 = fresh_source(s2_id)
    r = DataRequest(cache_key=1)
    r.bind(s1)
    with pytest.raises(ValueError):
        r.bind(s2)


# ---------------------------------------------------------------------------
# P10 — validate ordering semantics
# ---------------------------------------------------------------------------


def _is_subsequence(sub, seq):
    it = iter(seq)
    return all(s in it for s in sub)


@given(
    source_stages=st.lists(
        st.text(alphabet="abcd", min_size=1, max_size=2),
        min_size=1,
        max_size=5,
        unique=True,
    ),
    subset=st.lists(
        st.text(alphabet="abcd", min_size=1, max_size=2),
        min_size=0,
        max_size=5,
        unique=True,
    ),
)
@settings(max_examples=200)
def test_validate_ordering(source_stages, subset):
    """validate passes iff request stages (as a subsequence) are ordered."""
    # Only test subsets of source_stages that are actually subsets
    if not set(subset).issubset(set(source_stages)):
        return
    source = PermissiveSource(source_id="s", stages=source_stages)
    stages = {name: StageStub() for name in subset}

    if _is_subsequence(subset, source_stages):
        DataRequest(source=source, request_id="x", stages=stages)
    else:
        with pytest.raises(ValueError):
            DataRequest(source=source, request_id="x", stages=stages)


# ---------------------------------------------------------------------------
# P12 — callable cache_key rejected
# ---------------------------------------------------------------------------


@given(x=st.integers())
def test_any_callable_cache_key_rejected(x):
    with pytest.raises(TypeError):
        DataRequest(cache_key=lambda: x)
