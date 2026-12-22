from pathlib import Path
import os, sys, logging, logging.config

from opentelemetry import trace, metrics
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter
from opentelemetry.sdk.metrics.export import (
    PeriodicExportingMetricReader, ConsoleMetricExporter,
)

from ns.main import Name, NameRegistry
from ns.renderers import (
    DefaultRenderer, OtelRenderer, PrometheusRenderer,
    EnvRenderer, LoggerRenderer, JsonKeyRenderer,
)

EXPORT_TIMEOUT_SEC = 2
EXPORT_TIMEOUT_MS = 2_000

# -- registry ----------------------------------------------------------------
root_registry = NameRegistry("root")
root_registry.register_renderer("default", DefaultRenderer())
root_registry.register_renderer("otel", OtelRenderer())
root_registry.register_renderer("prometheus", PrometheusRenderer(
    category_suffixes={"counter": "_total", "histogram": "_seconds", "info": "_info"},
))
root_registry.register_renderer("env", EnvRenderer())
root_registry.register_renderer("logger", LoggerRenderer())
root_registry.register_renderer("json", JsonKeyRenderer())

# -- names (one logical tree; every target renders from it) ------------------
root_name = root_registry.root(
    "suze", "library", verbose_name="Suze - E.T.L. pipeline orchestrator",
)
instance_name = root_name.derive("instance", "runtime-object")

configs = root_name.derive("configs", "module")
debug_var = configs.derive("debug", "variable")
disable_var = configs.derive("disabletelemetry", "variable")
cachedir_var = configs.derive("cachedir", "variable")

# -- config (rendered at the boundary) ---------------------------------------
APP_NAME = root_name.render("otel")           # "suze"
APP_VERBOSE_NAME = root_name.verbose_name
BASE_DIR = Path(__file__).parent
CACHE_DIR = Path(os.getenv(cachedir_var.render("env"), BASE_DIR / "cache"))
DEBUG = os.getenv(debug_var.render("env"), "false").lower() == "true"
DISABLE = os.getenv(disable_var.render("env"), "false").lower() == "true"

# -- OTel init ---------------------------------------------------------------
_otel_initialized = False

def init_opentelemetry(service_name: str = APP_NAME):
    global _otel_initialized
    if _otel_initialized:
        return
    resource = Resource.create({
        "service.name": service_name,
        "service.version": "1.0.0",
        "telemetry.sdk.name": "opentelemetry",
        "telemetry.sdk.language": "python",
    })
    if not DISABLE:
        tp = TracerProvider(resource=resource)
        span_exporter = (OTLPSpanExporter(timeout=EXPORT_TIMEOUT_SEC)
                         if not DEBUG else ConsoleSpanExporter())
        tp.add_span_processor(BatchSpanProcessor(
            span_exporter,
            max_queue_size=2_048, schedule_delay_millis=2_000,
            max_export_batch_size=512, export_timeout_millis=EXPORT_TIMEOUT_MS,
        ))
        trace.set_tracer_provider(tp)

        metric_exporter = (OTLPMetricExporter(timeout=EXPORT_TIMEOUT_SEC)
                           if not DEBUG else ConsoleMetricExporter())
        reader = PeriodicExportingMetricReader(
            metric_exporter,
            export_interval_millis=30_000,
            export_timeout_millis=EXPORT_TIMEOUT_MS,
        )
        metrics.set_meter_provider(
            MeterProvider(resource=resource, metric_readers=[reader])
        )
    _otel_initialized = True

init_opentelemetry()

# Logging
LOGGERS = {
    "version": 1,
    "disable_existing_loggers": False,
    "formatters": {
        "basic": {
            "style": "{",
            "format": "{asctime:s} [{levelname:s}] -- {name:s}: {message:s}",
        },
        "detailed": {
            "style": "{",
            "format": "{asctime:s} [{levelname:s}] [{name:s}] [{funcName:s}:{lineno:d}] -- {message:s}",
        },
    },
    "handlers": {
        "console": {
            "class": "logging.StreamHandler",
            "stream": sys.stderr,
            "formatter": "basic",
            "level": "DEBUG" if DEBUG else "INFO",
        },
    },
    "loggers": {
        "global": {
            "handlers": ["console"],
            "level": "DEBUG" if DEBUG else "INFO",
            "propagate": False,
        },
        "user_info": {
            "handlers": ["console"],
            "level": "DEBUG" if DEBUG else "INFO",
            "propagate": False,
        },
        "audit": {
            "handlers": ["console"],
            "level": "INFO",
            "propagate": False,
        },
    },
    "root": {
        "handlers": ["console"],
        "level": "WARNING",
    },
}
#
logging.config.dictConfig(LOGGERS)

# equivalent to get_logger(root_name, "global")
global_logger = logging.getLogger(f"global.{root_name}")

# -- env var listing (category filter, rendered per target) ------------------
variables = [n.render("env") for n in configs.walk() if n.category == "variable"]
global_logger.info("Available configuration variables: %s", variables)
