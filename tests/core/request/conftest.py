"""Shared test doubles for DataRequest tests.

These fakes satisfy only the surface that ``DataRequest.validate`` and
``DataRequest.__hash__`` touch. They are *not* mocks of internals — every
test asserts on public behavior.
"""

from __future__ import annotations


class StageStub:
    """Minimal StageConfig test double.

    Only the surface used by ``DataRequest`` is provided:
      - ``.strategy`` (str | callable | None)
      - ``.parameters`` (mutable dict)
      - ``.model_dump()`` (used by ``__hash__``)
    """

    def __init__(self, strategy=None, parameters=None):
        self.strategy = strategy
        self.parameters = dict(parameters) if parameters else {}

    def model_dump(self):
        return {"strategy": self.strategy, "parameters": dict(self.parameters)}

    def __repr__(self):
        return f"StageStub(strategy={self.strategy!r}, parameters={self.parameters!r})"


class PermissiveRegistry:
    """Registry whose ``spec`` and ``get`` always return ``None``.

    With this registry, ``validate`` performs no strategy/param/type checks.
    Useful for isolating hash and ID behavior.
    """

    def spec(self, label):
        return None

    def get(self, label):
        return None


class PermissiveSource:
    """Minimal DataSource test double.

    With ``stages=[]`` (the default), ``validate`` skips every request stage
    (documented leniency — see invariant I16), so any stage dict passes
    validation. This is what lets us test hash/str/bind in isolation.
    """

    def __init__(self, source_id: str = "test", stages=None):
        self.source_id = source_id
        self.stages = list(stages) if stages is not None else []
        self.regs = {s: PermissiveRegistry() for s in self.stages}

    def __repr__(self):
        return f"PermissiveSource(source_id={self.source_id!r}, stages={self.stages!r})"


class TypedSpec:
    """Spec stub carrying input/output types for type-chain tests."""

    def __init__(self, input_type=str, output_type=str, params_model=None):
        self.input_type = input_type
        self.output_type = output_type
        self.params_model = params_model


class TypedRegistry:
    """Registry with typed specs but no registered functions.

    ``spec`` returns the registered spec; ``get`` returns ``None`` so
    ``check_requires`` is skipped.
    """

    def __init__(self, specs=None):
        self._specs = specs or {}

    def spec(self, label):
        return self._specs.get(label)

    def get(self, label):
        return None


class TypedSource:
    """Source with typed specs for type-chain validation tests."""

    def __init__(self, source_id: str = "typed", stages=None, specs=None):
        self.source_id = source_id
        self.stages = list(stages) if stages is not None else []
        specs = specs or {}
        self.regs = {s: TypedRegistry(specs.get(s, {})) for s in self.stages}
