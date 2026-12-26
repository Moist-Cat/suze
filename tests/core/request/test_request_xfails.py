"""Known-bug tests, all marked xfail(strict=True).

When the underlying bug is fixed, the corresponding test will XPASS, and
strict=True forces a review: remove the marker (and update the plan).
"""

import pytest

from suze.core.request import DataRequest

from conftest import StageStub, PermissiveSource


@pytest.mark.xfail(
    strict=True,
    reason="BUG-3: all lambdas share identity 'signature:<lambda>', "
    "so two requests with different lambdas in stage params collide.",
)
def test_different_lambdas_produce_different_hashes():
    source = PermissiveSource(source_id="s", stages=[])
    r1 = DataRequest(
        source=source,
        request_id="r1",
        stages={"transform": StageStub(parameters={"fn": lambda x: x + 1})},
    )
    r2 = DataRequest(
        source=source,
        request_id="r2",
        stages={"transform": StageStub(parameters={"fn": lambda x: x + 2})},
    )
    assert hash(r1) != hash(r2)


@pytest.mark.xfail(
    strict=True,
    reason="BUG-4: distinct functions with the same __name__ collide in "
    "cache key, causing cross-module cache poisoning.",
)
def test_same_name_functions_produce_different_hashes():
    source = PermissiveSource(source_id="s", stages=[])

    def make_fn():
        def same(x):
            return x

        return same

    fn1 = make_fn()
    fn2 = make_fn()
    assert fn1 is not fn2
    assert fn1.__name__ == fn2.__name__ == "same"

    r1 = DataRequest(
        source=source,
        request_id="r1",
        stages={"transform": StageStub(parameters={"fn": fn1})},
    )
    r2 = DataRequest(
        source=source,
        request_id="r2",
        stages={"transform": StageStub(parameters={"fn": fn2})},
    )
    assert hash(r1) != hash(r2)
