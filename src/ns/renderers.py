"""
Renderers: logical name -> target-specific string.

A renderer owns presentation: separator, casing, character substitution,
prefix/suffix, per-category suffixes. The logical path is target-agnostic;
a renderer is applied at the boundary where a name is emitted.

Contract:
  transform_segment(s)  case + obvious substitutions (may lose info)
  render(segments, category=...)  -> str  (best-effort, always returns)
  validate(segments, category=...) -> list[str]  (empty == valid)

Renderers are registered on a NameRegistry under a target name. Use
``registry.check_collisions(target)`` to catch losses from substitution
and ``registry.validate(target)`` to get the full violation list.
"""

from __future__ import annotations
import re


class Renderer:
    name: str = "default"
    separator: str = "."

    def __init__(self, prefix: str = "", suffix: str = ""):
        self.prefix = prefix
        self.suffix = suffix

    def transform_segment(self, segment: str) -> str:
        return segment

    def render(self, segments: tuple[str, ...], *, category: str = "") -> str:
        body = self.separator.join(self.transform_segment(s) for s in segments)
        return f"{self.prefix}{body}{self.suffix}"

    def validate(self, segments: tuple[str, ...], *, category: str = "") -> list[str]:
        return []


# ---------------------------------------------------------------------------
# Observability targets
# ---------------------------------------------------------------------------

class DefaultRenderer(Renderer):
    """Backwards-compatible: dotted, preserves declared segment casing."""
    name = "default"


class OtelRenderer(Renderer):
    """
    OpenTelemetry attribute / span / instrumentation-scope names.
    Spec: [a-zA-Z][a-zA-Z0-9_.-]*, max 255 chars. Convention: lowercase, dotted.
    """
    name = "otel"
    _VALID = re.compile(r"^[a-z][a-z0-9_.-]*$")

    def __init__(self, prefix: str = "", suffix: str = "", max_length: int = 255):
        super().__init__(prefix, suffix)
        self.max_length = max_length

    def transform_segment(self, segment: str) -> str:
        return segment.lower()

    def validate(self, segments, *, category=""):
        r = self.render(segments, category=category)
        errs = []
        if len(r) > self.max_length:
            errs.append(f"OTel name {r!r} exceeds {self.max_length} chars")
        if not self._VALID.match(r):
            errs.append(f"OTel name {r!r} must match {self._VALID.pattern}")
        return errs


class PrometheusRenderer(Renderer):
    """
    Prometheus / OpenMetrics metric names.
    Convention: snake_case, [a-z_][a-z0-9_]*, optional per-category suffix
    (e.g. counter -> "_total", info -> "_info", duration -> "_seconds").
    """
    name = "prometheus"
    separator = "_"
    _VALID = re.compile(r"^[a-z_][a-z0-9_]*$")

    def __init__(
        self,
        category_suffixes: dict[str, str] | None = None,
        prefix: str = "",
        suffix: str = "",
    ):
        super().__init__(prefix, suffix)
        self.category_suffixes = category_suffixes or {}

    def transform_segment(self, segment: str) -> str:
        return re.sub(r"[^A-Za-z0-9]", "_", segment).lower()

    def render(self, segments, *, category=""):
        body = self.separator.join(self.transform_segment(s) for s in segments)
        cat_suffix = self.category_suffixes.get(category, "")
        return f"{self.prefix}{body}{self.suffix}{cat_suffix}"

    def validate(self, segments, *, category=""):
        r = self.render(segments, category=category)
        if not self._VALID.match(r):
            return [f"Prometheus metric {r!r} must match {self._VALID.pattern}"]
        return []


class LoggerRenderer(Renderer):
    """Python logging logger names. Dotted, lowercase, valid identifiers."""
    name = "logger"
    _VALID = re.compile(r"^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)*$")

    def transform_segment(self, segment: str) -> str:
        return segment.lower()

    def validate(self, segments, *, category=""):
        r = self.render(segments, category=category)
        if not self._VALID.match(r):
            return [f"Logger name {r!r} must match {self._VALID.pattern}"]
        return []


class CloudEventsRenderer(Renderer):
    """
    CloudEvents ``type`` attribute. Reverse-DNS; each segment [a-z][a-z0-9]*.
    No substitution -- invalid segments are reported, not hidden.
    """
    name = "cloudevents"
    _VALID_SEG = re.compile(r"^[a-z][a-z0-9]*$")

    def transform_segment(self, segment: str) -> str:
        return segment.lower()

    def validate(self, segments, *, category=""):
        return [
            f"CloudEvents segment {s!r} must match {self._VALID_SEG.pattern}"
            for s in segments if not self._VALID_SEG.match(s.lower())
        ]


# ---------------------------------------------------------------------------
# Configuration / runtime targets
# ---------------------------------------------------------------------------

class EnvRenderer(Renderer):
    """
    POSIX environment variable names.
    POSIX: [A-Za-z_][A-Za-z0-9_]*; convention: UPPER_SNAKE_CASE.
    Use ``prefix`` for an application prefix (e.g. "SZ_").
    """
    name = "env"
    separator = "_"
    _VALID = re.compile(r"^[A-Z_][A-Z0-9_]*$")

    def __init__(self, prefix: str = "", suffix: str = ""):
        super().__init__(prefix, suffix)
        if prefix and not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", prefix):
            raise ValueError(f"Invalid env prefix {prefix!r}")

    def transform_segment(self, segment: str) -> str:
        return re.sub(r"[^A-Za-z0-9]", "_", segment).upper()

    def validate(self, segments, *, category=""):
        r = self.render(segments, category=category)
        if not self._VALID.match(r):
            return [f"Env var {r!r} must match {self._VALID.pattern}"]
        return []


class ShellRenderer(EnvRenderer):
    """Alias: shell variable names follow POSIX env rules."""
    name = "shell"


class JsonKeyRenderer(Renderer):
    """JSON / Python config keys. Convention: snake_case."""
    name = "json"
    separator = "_"
    _VALID = re.compile(r"^[a-z_][a-z0-9_]*$")

    def transform_segment(self, segment: str) -> str:
        return re.sub(r"[^A-Za-z0-9]", "_", segment).lower()

    def validate(self, segments, *, category=""):
        r = self.render(segments, category=category)
        if not self._VALID.match(r):
            return [f"JSON key {r!r} must match {self._VALID.pattern}"]
        return []


class CliRenderer(Renderer):
    """CLI flags. Convention: --kebab-case."""
    name = "cli"
    separator = "-"
    _VALID = re.compile(r"^--[a-z][a-z0-9]*(-[a-z0-9]+)*$")

    def __init__(self, prefix: str = "", suffix: str = ""):
        # The leading '--' is part of the flag; prefix is for extra namespacing.
        super().__init__(prefix, suffix)

    def transform_segment(self, segment: str) -> str:
        return re.sub(r"[^A-Za-z0-9]", "-", segment).lower().strip("-")

    def render(self, segments, *, category=""):
        body = self.separator.join(self.transform_segment(s) for s in segments)
        return f"--{self.prefix}{body}{self.suffix}"

    def validate(self, segments, *, category=""):
        r = self.render(segments, category=category)
        if not self._VALID.match(r):
            return [f"CLI flag {r!r} must match {self._VALID.pattern}"]
        return []


# ---------------------------------------------------------------------------
# Messaging / network targets
# ---------------------------------------------------------------------------

class KafkaRenderer(Renderer):
    """
    Kafka topic names. Allowed: [a-zA-Z0-9._-], max 249 chars,
    cannot be "." or "..". Convention: lowercase.
    """
    name = "kafka"
    _VALID = re.compile(r"^[a-zA-Z0-9._-]+$")

    def __init__(self, separator: str = ".", prefix: str = "",
                 suffix: str = "", max_length: int = 249):
        if separator not in (".", "-", "_"):
            raise ValueError(f"Unsupported Kafka separator {separator!r}")
        super().__init__(prefix, suffix)
        self.separator = separator
        self.max_length = max_length

    def transform_segment(self, segment: str) -> str:
        return re.sub(r"[^A-Za-z0-9]", self.separator, segment).lower()

    def validate(self, segments, *, category=""):
        r = self.render(segments, category=category)
        errs = []
        if len(r) > self.max_length:
            errs.append(f"Kafka topic {r!r} exceeds {self.max_length} chars")
        if r in (".", ".."):
            errs.append(f"Kafka topic {r!r} is reserved")
        if not self._VALID.match(r):
            errs.append(f"Kafka topic {r!r} contains invalid chars")
        return errs


class NatsRenderer(Renderer):
    """
    NATS subject names. Tokens separated by '.', allowed [a-zA-Z0-9_-],
    no empty tokens. Wildcards (* and >) are for subscriptions only.
    """
    name = "nats"
    _VALID = re.compile(r"^[a-zA-Z0-9_-]+(\.[a-zA-Z0-9_-]+)*$")

    def transform_segment(self, segment: str) -> str:
        return re.sub(r"[^A-Za-z0-9_-]", "_", segment).lower()

    def validate(self, segments, *, category=""):
        r = self.render(segments, category=category)
        errs = []
        if not r:
            errs.append("NATS subject cannot be empty")
        if not self._VALID.match(r):
            errs.append(f"NATS subject {r!r} must match {self._VALID.pattern}")
        if "*" in r or ">" in r:
            errs.append(f"NATS subject {r!r} must not contain wildcards")
        return errs


class DnsRenderer(Renderer):
    """
    DNS labels. Allowed: [a-z0-9-], max 63 chars per label,
    no leading/trailing '-'. Use ``suffix`` for the zone (e.g. ".example.com").
    """
    name = "dns"
    _VALID = re.compile(r"^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")

    def transform_segment(self, segment: str) -> str:
        return re.sub(r"[^A-Za-z0-9-]", "-", segment).lower().strip("-")

    def validate(self, segments, *, category=""):
        errs = []
        for s in segments:
            t = self.transform_segment(s)
            if not t:
                errs.append(f"DNS label from segment {s!r} is empty")
            elif len(t) > 63:
                errs.append(f"DNS label {t!r} exceeds 63 chars")
            elif not self._VALID.match(t):
                errs.append(f"DNS label {t!r} must match {self._VALID.pattern}")
        return errs


class PathRenderer(Renderer):
    """Filesystem paths. '/' separator, case preserved."""
    name = "path"
    separator = "/"

    def transform_segment(self, segment: str) -> str:
        return segment.replace("/", "_")

    def validate(self, segments, *, category=""):
        return [
            f"Path segment {s!r} contains '/'" for s in segments if "/" in s
        ]
