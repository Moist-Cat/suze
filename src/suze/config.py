from pathlib import Path
import os
import sys
import logging
import logging.config

from opentelemetry import trace, metrics
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter
from opentelemetry.sdk.metrics.export import (
    PeriodicExportingMetricReader,
    ConsoleMetricExporter,
)

from suze.core.utils import Name, NameRegistry

EXPORT_TIMEOUT_SEC = 2  # gRPC call timeout (seconds)
EXPORT_TIMEOUT_MS = 2_000  # processor/reader timeout (ms)

root_registry = NameRegistry("root")
root_name = Name(
    "suze", "library", separator=".", verbose_name="Suze - E.T.L. pipeline generator"
)
# logical instances in the program (as opposed to class metadata)
instance_name = Name("instance", "runtime-object")

CONFIG_NAME = root_name.derive(
    "config", "library-configuration-variables", separator="_", transform=str.upper
)

APP_VERBOSE_NAME = root_name.verbose_name
APP_NAME = root_name.name
BASE_DIR = Path(__file__).parent
CACHE_DIR = Path(
    os.getenv(CONFIG_NAME.derive("cachedir", "variable").v, BASE_DIR / "cache")
)

# Config
DEBUG = os.getenv(CONFIG_NAME.derive("debug", "variable").v, False)
FILE_LOGGING = os.getenv(CONFIG_NAME.derive("filelogging", "variable").v, True)
if isinstance(FILE_LOGGING, str) and not FILE_LOGGING.strip():
    FILE_LOGGING = False
DISABLE = os.getenv(CONFIG_NAME.derive("disabletelemetry").v, False)

# Initialize OpenTelemetry once (singleton pattern)
_otel_initialized = False


def init_opentelemetry(service_name: str = root_name):
    """Initialize OpenTelemetry with OTLP exporter"""
    global _otel_initialized

    if _otel_initialized:
        return

    # Create resource
    resource = Resource.create(
        {
            "service.name": service_name,
            "service.version": "1.0.0",
            "telemetry.sdk.name": "opentelemetry",
            "telemetry.sdk.language": "python",
        }
    )

    # Initialize tracing
    if not DISABLE:
        trace_provider = TracerProvider(resource=resource)
        span_exporter = (
            OTLPSpanExporter(timeout=EXPORT_TIMEOUT_SEC)
            if DEBUG is False
            else ConsoleSpanExporter()
        )
        trace_provider.add_span_processor(
            BatchSpanProcessor(
                span_exporter,
                max_queue_size=2_048,  # bounded queue -> drops instead of blocking
                schedule_delay_millis=2_000,
                max_export_batch_size=512,
                export_timeout_millis=EXPORT_TIMEOUT_MS,  # default 30_000!
            )
        )
        trace.set_tracer_provider(trace_provider)

        # Initialize metrics
        metric_exporter = (
            OTLPMetricExporter(timeout=EXPORT_TIMEOUT_SEC)
            if DEBUG is False
            else ConsoleMetricExporter()
        )
        reader = PeriodicExportingMetricReader(
            metric_exporter,
            export_interval_millis=30_000,  # don't hammer a dead collector
            export_timeout_millis=EXPORT_TIMEOUT_MS,  # default 30_000!
        )
        meter_provider = MeterProvider(resource=resource, metric_readers=[reader])
        metrics.set_meter_provider(meter_provider)

    # asyncio

    _otel_initialized = True


init_opentelemetry(service_name=APP_NAME)

LOG_DIR = BASE_DIR / "logs"
if not LOG_DIR.exists():
    LOG_DIR.mkdir(parents=True)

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
        "audit_file": (
            {
                "class": "logging.handlers.RotatingFileHandler",
                "maxBytes": 5000000,
                "backupCount": 5,
                "filename": LOG_DIR / "api.error.log",
                "encoding": "utf-8",
                "formatter": "detailed",
                "level": "ERROR",
                # for read-only filesystems
            }
            if FILE_LOGGING
            else {
                "class": "logging.StreamHandler",
                "stream": sys.stderr,
                "formatter": "basic",
                "level": "ERROR",
            }
        ),
    },
    "loggers": {
        "global": {
            "handlers": ["console", "audit_file"],
            "level": "DEBUG" if DEBUG else "INFO",
            "propagate": False,
        },
        "user_info": {
            "handlers": ["console", "audit_file"],
            "level": "DEBUG" if DEBUG else "INFO",
            "propagate": False,
        },
        "audit": {
            "handlers": ["audit_file", "console"] if DEBUG else ["audit_file"],
            "level": "INFO",
            "propagate": False,
        },
    },
    "root": {
        "handlers": ["console"],
        "level": "WARNING",
    },
}

logging.config.dictConfig(LOGGERS)

global_logger = logging.getLogger("global")

variables = []
for var in root_name.walk(["config"]):
    variables.append(var.v)
global_logger.info("Available configuration variables: %s", variables)
