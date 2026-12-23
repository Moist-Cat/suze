from typing import ClassVar
from suze.quality.types import QualityWarning, Severity
from suze.quality.checks import Check, Disposition

from pydantic import BaseModel, ConfigDict, Field, model_validator


class CoreItem(BaseModel):
    """The unified format. Satellites *must* extend a subclass of this.

    Kept deliberately minimal — every field here is a field every consumer
    of every app can rely on. App-specific fields belong on the app's
    `Application.schema` subclass, not here.
    """

    model_config = ConfigDict(extra="forbid")

    id: str

    quarantined: bool = False
    warnings: list[QualityWarning] = Field(default_factory=list)
    __checks__: ClassVar[list[Check]] = []

    def __init_subclass__(cls, **kw):
        super().__init_subclass__(**kw)
        cls.__checks__ = tuple(
            v.__check__ for v in cls.__dict__.values() if hasattr(v, "__check__")
        )

    def model_post_init(self, __context) -> None:
        # Canonical order so model equality is order-insensitive for
        # list-typed fields. Idempotent on rows already stored sorted.
        self.warnings.sort(key=lambda w: w.code)

    @model_validator(mode="after")
    def _run_checks(self):
        codes = set()
        # don't re-add warnings
        for warn in self.warnings:
            codes.add(warn.code)

        quarantine = False
        for check in type(self).__checks__:
            if not check.predicate(self):
                warn = check.to_warning(self)
                if check.severity == Severity.ERROR:
                    raise ValueError(warn)
                if warn.code not in codes:
                    self.warnings.append(warn)
                codes.add(warn.code)
                if check.disposition == Disposition.QUARANTINE:
                    quarantine = True
        # overrides previous value
        self.quarantined = quarantine
        return self
