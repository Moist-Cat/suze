from enum import Enum

from suze.quality.types import Severity, QualityWarning

class Disposition(str, Enum):
    KEEP       = "keep"
    QUARANTINE = "quarantine"

def check(code, message, severity=Severity.ERROR, fields=(), disposition=Disposition.KEEP):
    def deco(fn):
        fn.__check__ = Check(code, severity, fn, message, fields, disposition)
        return fn

    return deco


class Check:
    def __init__(
        self,
        code,
        severity,
        predicate,
        message,
        fields=(),
        disposition=Disposition.KEEP,
    ):
        self.code = code
        self.severity = severity
        self.predicate = predicate
        self.message = message
        self.fields = fields
        self.disposition = disposition

    def to_warning(self, record):
        return QualityWarning(
            code=self.code,
            severity=self.severity,
            message=self.message,
            fields=self.fields,
            details={
                f: getattr(record, f) for f in self.fields
            },
        )
