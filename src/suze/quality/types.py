from enum import Enum
from typing import Any
from pydantic import BaseModel, Field


class Severity(str, Enum):
    ERROR = "error"  # record kept but marked untrusted; CI gate fails
    WARNING = "warning"  # record kept; prevalence is tracked; CI fails on regression
    INFO = "info"  # audit trail only


class QualityWarning(BaseModel):
    # e.g., "salary.reversed_range"
    code: str
    severity: Severity
    message: str
    fields: list[str] = Field(default_factory=list)
    details: dict[str, Any] = Field(default_factory=dict)
