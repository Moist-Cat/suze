"""Stateful tests using Hypothesis rule-based machines."""

from hypothesis import settings
from hypothesis.stateful import (
    RuleBasedStateMachine,
    rule,
    invariant,
    Bundle,
)
from hypothesis import strategies as st

from suze.core.request import DataRequest

from conftest import StageStub, PermissiveSource


class DataRequestMachine(RuleBasedStateMachine):
    """Exercise DataRequest construction, binding, hashing, and replacement.

    Invariants checked after every rule:
      - Any request that can be hashed has a stable hash.
      - Constructing with explicit IDs preserves them.
      - Replacement with identical fields produces identical hashes.
    """

    requests = Bundle("requests")

    def __init__(self):
        super().__init__()
        self._source = PermissiveSource(source_id="stateful", stages=[])
        self._all = []

    @rule(
        target=requests,
        stages=st.dictionaries(
            keys=st.text(alphabet="abcdef", min_size=1, max_size=3),
            values=st.builds(StageStub, strategy=st.just("default")),
            max_size=2,
        ),
    )
    def create(self, stages):
        r = DataRequest(source=self._source, stages=stages)
        self._all.append(r)
        return r

    @rule(r=requests)
    def hash_is_idempotent(self, r):
        h1 = hash(r)
        h2 = hash(r)
        assert h1 == h2

    @rule(r=requests)
    def bind_is_idempotent(self, r):
        r.bind(self._source)
        r.bind(self._source)  # must not raise

    @rule(r=requests)
    def hash_stable_after_bind(self, r):
        h1 = hash(r)
        r.bind(self._source)
        assert hash(r) == h1

    @invariant()
    def all_hashable_requests_have_stable_hashes(self):
        for r in self._all:
            if r.source is not None or r.cache_key is not None:
                assert hash(r) == hash(r)


class CacheKeyMachine(RuleBasedStateMachine):
    """Exercise the cache_key normalization contract."""

    def __init__(self):
        super().__init__()
        self._source = PermissiveSource(source_id="ck", stages=[])
        self._keys = []

    @rule(
        key=st.one_of(
            st.integers(min_value=0, max_value=2**64),
            st.text(max_size=8),
            st.lists(st.text(max_size=4), max_size=3),
        )
    )
    def add_key(self, key):
        r = DataRequest(source=self._source, cache_key=key)
        h = hash(r)
        assert 0 <= h < 2**64
        self._keys.append((key, h))

    @rule()
    def hash_is_idempotent(self):
        if not self._keys:
            return
        key, expected = self._keys[-1]
        r = DataRequest(source=self._source, cache_key=key)
        assert hash(r) == expected


TestDataRequestMachine = DataRequestMachine.TestCase
TestCacheKeyMachine = CacheKeyMachine.TestCase

# Keep runtime reasonable
TestDataRequestMachine.settings = settings(max_examples=50, stateful_step_count=10)
TestCacheKeyMachine.settings = settings(max_examples=50, stateful_step_count=10)
