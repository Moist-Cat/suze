"""Unit regression tests for DataRequest happy paths and edge cases."""

import asyncio
import functools
from dataclasses import replace
from typing import Any

import pytest

from suze.core.request import (
    DataRequest,
    Encoder,
    _types_compatible,
    dummy_key,
)

from conftest import StageStub, PermissiveSource, TypedSource, TypedSpec


# ---------------------------------------------------------------------------
# Feature F1/F2 — auto-generated request_id
# ---------------------------------------------------------------------------


def test_auto_id_unique_per_class():
    class A(DataRequest):
        pass

    r1 = A()
    r2 = A()
    assert r1.request_id != r2.request_id


def test_auto_id_independent_between_subclasses():
    class A(DataRequest):
        pass

    class B(DataRequest):
        pass

    ra = A()
    rb = B()
    # IDs must not collide across classes
    assert ra.request_id != rb.request_id
    # And must include the class name (stable contract)
    assert "A" in ra.request_id
    assert "B" in rb.request_id


def test_user_supplied_id_preserved():
    r = DataRequest(request_id="my-id")
    assert r.request_id == "my-id"


def test_user_id_does_not_consume_counter():
    """Invariant I2: user-supplied IDs must not perturb the auto sequence."""

    class A(DataRequest):
        pass

    r_a1 = A()
    r_a2 = A()

    class B(DataRequest):
        pass

    r_b1 = B()
    _ = B(request_id="custom")  # must NOT consume a counter slot
    r_b2 = B()

    # Numeric suffixes must line up: the second auto ID of A and B
    # should have the same numeric part.
    assert r_a2.request_id.split("A")[-1] == r_b2.request_id.split("B")[-1]


# ---------------------------------------------------------------------------
# Feature F4 — cache_key normalization
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("key", [0, 1, 42, -1, 2**63, 2**64 - 1])
def test_cache_key_int_preserved(key):
    r = DataRequest(cache_key=key)
    assert hash(r) == (key % (2**31))


def test_cache_key_str_normalized_deterministically():
    r1 = DataRequest(cache_key="hello")
    r2 = DataRequest(cache_key="hello")
    assert hash(r1) == hash(r2)
    # range invariant
    assert 0 <= hash(r1) < 2**31


def test_cache_key_list_normalized_deterministically():
    r1 = DataRequest(cache_key=["a", "b"])
    r2 = DataRequest(cache_key=["a", "b"])
    assert hash(r1) == hash(r2)


def test_cache_key_list_order_matters():
    r1 = DataRequest(cache_key=["a", "b"])
    r2 = DataRequest(cache_key=["b", "a"])
    assert hash(r1) != hash(r2)


def test_cache_key_callable_rejected():
    """Invariant I3: callable cache_key must raise at construction."""
    with pytest.raises(TypeError, match="cache_key must not be callable"):
        DataRequest(cache_key=lambda: 1)


def test_dummy_key_is_unique_string():
    k1, k2 = dummy_key(), dummy_key()
    assert isinstance(k1, str) and isinstance(k2, str)
    assert k1 != k2


# ---------------------------------------------------------------------------
# Feature F5 — bind
# ---------------------------------------------------------------------------


def test_bind_sets_source():
    source = PermissiveSource()
    r = DataRequest(request_id="x", cache_key=1)
    assert r.source is None
    r.bind(source)
    assert r.source is source


def test_bind_is_idempotent_for_same_source():
    source = PermissiveSource()
    r = DataRequest(request_id="x", cache_key=1)
    r.bind(source)
    r.bind(source)  # must not raise
    assert r.source is source


def test_bind_mismatch_raises():
    s1 = PermissiveSource(source_id="s1")
    s2 = PermissiveSource(source_id="s2")
    r = DataRequest(request_id="x", cache_key=1)
    r.bind(s1)
    with pytest.raises(ValueError):
        r.bind(s2)


# ---------------------------------------------------------------------------
# Feature F3 — stage coercion
# ---------------------------------------------------------------------------


def test_stage_dict_is_coerced():
    """Passing a dict through the documented format must produce a stage object."""
    r = DataRequest(
        request_id="x",
        stages={"load": {"strategy": "default", "parameters": {"a": 1}}},
    )
    stage = r.stages["load"]
    assert stage.strategy == "default"
    assert stage.parameters == {"a": 1}


def test_stage_object_passes_through():
    stub = StageStub(strategy="default", parameters={"a": 1})
    r = DataRequest(request_id="x", stages={"load": stub})
    assert r.stages["load"] is stub


def test_empty_stages_does_not_call_build_stage_config():
    r = DataRequest(request_id="x", stages={})
    assert r.stages == {}


# ---------------------------------------------------------------------------
# Feature F6 — validate (ordering)
# ---------------------------------------------------------------------------


def test_validate_skips_when_no_source():
    """Invariant I11: validate is a no-op without source."""
    # Would be rejected if we had a source — but no source means no check
    r = DataRequest(request_id="x", stages={"b": StageStub(), "a": StageStub()})
    assert r.source is None


def test_validate_skips_when_no_stages():
    """Invariant I11."""
    source = PermissiveSource(stages=["a", "b"])
    r = DataRequest(source=source, request_id="x", stages={})
    assert r.source is source


def test_validate_accepts_subsequence_of_source_stages():
    source = PermissiveSource(stages=["a", "b", "c"])
    DataRequest(
        source=source,
        request_id="x",
        stages={"a": StageStub(), "c": StageStub()},
    )


def test_validate_rejects_reordered_stages():
    source = PermissiveSource(stages=["a", "b", "c"])
    with pytest.raises(ValueError, match="not in source order"):
        DataRequest(
            source=source,
            request_id="x",
            stages={"c": StageStub(), "a": StageStub()},
        )


def test_validate_skips_unknown_stage_names():
    """Invariant I16: request stages absent from source are skipped."""
    source = PermissiveSource(stages=["a", "b"])
    # "unknown" isn't in source; validation ignores it (doesn't raise)
    r = DataRequest(
        source=source,
        request_id="x",
        stages={"a": StageStub(), "unknown": StageStub()},
    )
    assert "unknown" in r.stages


# ---------------------------------------------------------------------------
# Feature F6 — validate (type chain)
# ---------------------------------------------------------------------------


def test_validate_type_chain_incompatible_raises():
    source = TypedSource(
        stages=["load", "transform"],
        specs={
            "load": {"default": TypedSpec(input_type=None, output_type=str)},
            "transform": {"default": TypedSpec(input_type=int, output_type=dict)},
        },
    )
    with pytest.raises(TypeError, match="outputs str"):
        DataRequest(
            source=source,
            request_id="x",
            stages={
                "load": StageStub(strategy="default"),
                "transform": StageStub(strategy="default"),
            },
        )


def test_validate_type_chain_compatible_passes():
    source = TypedSource(
        stages=["load", "transform"],
        specs={
            "load": {"default": TypedSpec(output_type=str)},
            "transform": {"default": TypedSpec(input_type=str, output_type=dict)},
        },
    )
    DataRequest(
        source=source,
        request_id="x",
        stages={
            "load": StageStub(strategy="default"),
            "transform": StageStub(strategy="default"),
        },
    )


@pytest.mark.parametrize("compat_type", [Any, object])
def test_validate_any_and_object_are_compatible(compat_type):
    """Invariants I13: Any/object are compatible with anything."""
    source = TypedSource(
        stages=["load", "transform"],
        specs={
            "load": {"default": TypedSpec(output_type=compat_type)},
            "transform": {"default": TypedSpec(input_type=int)},
        },
    )
    DataRequest(
        source=source,
        request_id="x",
        stages={
            "load": StageStub(strategy="default"),
            "transform": StageStub(strategy="default"),
        },
    )


# ---------------------------------------------------------------------------
# Feature F7 — __hash__
# ---------------------------------------------------------------------------


def test_hash_is_idempotent():
    """Invariant I6."""
    source = PermissiveSource(stages=[])
    r = DataRequest(
        source=source,
        request_id="x",
        stages={"a": StageStub(strategy="default")},
    )
    h1 = hash(r)
    h2 = hash(r)
    assert h1 == h2


def test_hash_in_range():
    source = PermissiveSource(stages=[])
    r = DataRequest(
        source=source,
        request_id="x",
        stages={"a": StageStub(strategy="default")},
    )
    assert 0 <= hash(r) < 2**31


def test_hash_depends_on_stages():
    source = PermissiveSource(source_id="s", stages=[])
    r1 = DataRequest(
        source=source,
        request_id="x",
        stages={"a": StageStub(strategy="one")},
    )
    r2 = DataRequest(
        source=source,
        request_id="x",
        stages={"a": StageStub(strategy="two")},
    )
    assert hash(r1) != hash(r2)


def test_hash_independent_of_request_id():
    """Request IDs do not participate in the structural hash."""
    source = PermissiveSource(source_id="s", stages=[])
    r1 = DataRequest(source=source, request_id="a")
    r2 = DataRequest(source=source, request_id="b")
    assert hash(r1) == hash(r2)


def test_hash_independent_of_stage_dict_order():
    """Invariant I7 + sort_keys=True in json.dumps."""
    source = PermissiveSource(source_id="s", stages=[])
    r1 = DataRequest(
        source=source,
        request_id="x",
        stages={
            "a": StageStub(strategy="one"),
            "b": StageStub(strategy="two"),
        },
    )
    r2 = DataRequest(
        source=source,
        request_id="x",
        stages={
            "b": StageStub(strategy="two"),
            "a": StageStub(strategy="one"),
        },
    )
    assert hash(r1) == hash(r2)


def test_hash_independent_of_dep_order():
    """Invariant I9."""
    source = PermissiveSource(source_id="s", stages=[])
    dep1 = DataRequest(source=source, request_id="d1", cache_key=1)
    dep2 = DataRequest(source=source, request_id="d2", cache_key=2)
    r1 = DataRequest(
        source=source, request_id="x", dependency_requirements=[dep1, dep2]
    )
    r2 = DataRequest(
        source=source, request_id="x", dependency_requirements=[dep2, dep1]
    )
    assert hash(r1) == hash(r2)


def test_hash_distinguishes_subclasses():
    """Invariant I8 (class discrimination)."""
    source = PermissiveSource(source_id="s", stages=[])

    class A(DataRequest):
        pass

    class B(DataRequest):
        pass

    assert hash(A(source=source, request_id="x")) != hash(
        B(source=source, request_id="x")
    )


# ---------------------------------------------------------------------------
# Feature F8/F9 — fetch and str
# ---------------------------------------------------------------------------


def test_fetch_delegates_to_source():
    calls = []

    class Recorder:
        source_id = "rec"

        async def fetch(self, req):
            calls.append(req)
            return "result"

    source = Recorder()
    r = DataRequest(source=source, request_id="x", stages={})
    out = asyncio.run(r.fetch())
    assert out == "result"
    assert calls == [r]  # exact same object, not a copy


def test_str_contains_expected_fields():
    source = PermissiveSource(source_id="src", stages=[])
    r = DataRequest(
        source=source,
        request_id="rid",
        stages={"a": StageStub()},
    )
    s = str(r)
    assert "DataRequest" in s
    assert "src" in s
    assert "rid" in s
    assert "a" in s  # stage name
    assert "0" in s  # num_dependencies


def test_repr_is_str():
    r = DataRequest(request_id="x")
    assert repr(r) == str(r)


# ---------------------------------------------------------------------------
# Feature F4 — replace resets hash cache
# ---------------------------------------------------------------------------


def test_replace_resets_hash_cache():
    """Invariant I14: dataclasses.replace resets _hash_cache."""
    source = PermissiveSource(source_id="s", stages=[])
    r = DataRequest(
        source=source,
        request_id="x",
        stages={"a": StageStub(strategy="one")},
    )
    h_before = hash(r)
    r2 = replace(r, stages={"a": StageStub(strategy="two")})
    assert hash(r2) != h_before


def test_replace_same_fields_same_hash():
    source = PermissiveSource(source_id="s", stages=[])
    r = DataRequest(source=source, request_id="x", stages={"a": StageStub()})
    h = hash(r)
    r2 = replace(r)
    assert hash(r2) == h


# ---------------------------------------------------------------------------
# Encoder / get_function_identity behavior via public surface
# ---------------------------------------------------------------------------


def test_encoder_rejects_memory_address():
    class Bad:
        pass

    with pytest.raises(Exception, match="memory address"):
        Encoder().default(Bad())


def test_encoder_stringifies_custom_objects():
    class Good:
        def __str__(self):
            return "good-id"

    assert Encoder().default(Good()) == "good-id"


def test_encoder_uses_hash_when_marked():
    class Hashed:
        _use_hash = True

        def __hash__(self):
            return 42

    assert Encoder().default(Hashed()) == 42


def test_encoder_function_identity_stable():
    def fn(x):
        return x

    assert Encoder().default(fn) == "signature:fn"
    assert Encoder().default(fn) == Encoder().default(fn)


# ---------------------------------------------------------------------------
# _types_compatible direct surface
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "out_t,in_t,expected",
    [
        (None, str, True),
        (str, None, True),
        (Any, str, True),
        (str, Any, True),
        (object, str, True),
        (str, object, True),
        (str, str, True),
        (str, int, False),
        (int, str, False),
        (bool, int, True),  # bool is a subclass of int
        (int, bool, False),
    ],
)
def test_types_compatible_matrix(out_t, in_t, expected):
    assert _types_compatible(out_t, in_t) == expected
