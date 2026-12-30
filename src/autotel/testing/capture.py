"""Test code that calls ``init()`` itself."""

import logging
import sys
from collections.abc import Iterator, Sequence
from contextlib import ExitStack, contextmanager
from importlib import import_module
from unittest.mock import patch
from weakref import WeakSet

from opentelemetry import logs as otel_logs
from opentelemetry import metrics as otel_metrics
from opentelemetry import trace
from opentelemetry.logs import _internal as logs_state
from opentelemetry.metrics import _internal as metrics_state
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.util.types import Attributes

# import_module, because `autotel.init` and others are also functions on the package
_init = import_module("autotel.init")
_shutdown = import_module("autotel.shutdown")
_events = import_module("autotel.events")
_logging = import_module("autotel.logging")

# Read at import, so nested captures share the originals
_sdk_get_tracer = TracerProvider.get_tracer
_sdk_get_logger = LoggerProvider.get_logger

# An object, one of its attributes, and the value the block gives it
_Patch = tuple[object, str, object]


class _UntilShutdown(SpanExporter):
    """One ``init()``'s way into the shared exporter. The next ``init()`` gets its own."""

    def __init__(self, exporter: InMemorySpanExporter) -> None:
        self.exporter = exporter
        self.stopped = False

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        return SpanExportResult.FAILURE if self.stopped else self.exporter.export(spans)

    def shutdown(self) -> None:
        self.stopped = True


@contextmanager
def capture_telemetry() -> Iterator[InMemorySpanExporter]:
    """
    Collect the spans of code that calls ``init()`` itself.

    ``init()`` runs with the options your code gives it, and autotel keeps the telemetry in
    memory. Telemetry you set up before the block pauses, then resumes when the block ends.

    Call ``init()`` inside the block. Subscribers, processors and metric readers you pass to
    it run as usual, so give tests fake ones.

    Example:
        >>> with capture_telemetry() as exporter:
        ...     handler(event, None)  # calls init(preset=datadog_preset(...))
        >>> assert_trace_succeeded(exporter, "handle-order")
    """
    exporter = InMemorySpanExporter()
    root = logging.getLogger()
    running_deliveries = _events._deliveries

    # Exits run last to first: the block's telemetry closes before the earlier one resumes
    with ExitStack() as stack:
        for handler in _logging._output_handlers:
            handler.addFilter(_reject)
            stack.callback(handler.removeFilter, _reject)
        stack.callback(root.setLevel, root.level)
        stack.callback(logging.setLogRecordFactory, logging.getLogRecordFactory())
        for owner, name, value in [*_paused_pipelines(), *_new_process_state(exporter)]:
            stack.enter_context(patch.object(owner, name, value))
        stack.callback(_uninstrument_pydantic_ai)

        # A module first imported in the block keeps its Event()
        stack.callback(lambda: running_deliveries.update(_events._deliveries))
        stack.callback(_remove_log_handlers)
        stack.callback(_shut_down_providers)
        stack.enter_context(_follow_the_current_provider())
        yield exporter


def _paused_pipelines() -> list[_Patch]:
    """Pause the running providers, which tracers, instruments and loggers hold on to."""
    paused: list[_Patch] = []
    tracers, meters = trace.get_tracer_provider(), otel_metrics.get_meter_provider()
    loggers = otel_logs.get_logger_provider()
    if isinstance(tracers, TracerProvider):
        paused.append((tracers._active_span_processor, "_span_processors", ()))
    if isinstance(meters, MeterProvider):
        paused.append((meters._measurement_consumer, "consume_measurement", lambda _: None))
    if isinstance(loggers, LoggerProvider):
        paused.append((loggers._multi_log_record_processor, "_log_record_processors", ()))
    return paused


def _new_process_state(exporter: InMemorySpanExporter) -> list[_Patch]:
    """What ``init()`` sets for the whole process, as it is before the first ``init()``."""
    meter_proxies = metrics_state._PROXY_METER_PROVIDER
    meters = metrics_state._METER_PROVIDER
    if isinstance(meters, MeterProvider):
        # init() replaces an SDK provider in place, so existing meters stay on theirs
        meters = MeterProvider(shutdown_on_exit=False)
    state: list[_Patch] = [
        (trace, "_TRACER_PROVIDER", None),
        (trace, "_TRACER_PROVIDER_SET_ONCE", trace.Once()),
        (metrics_state, "_METER_PROVIDER", meters),
        (metrics_state, "_METER_PROVIDER_SET_ONCE", metrics_state.Once()),
        (meter_proxies, "_real_meter_provider", meter_proxies._real_meter_provider),
        (logs_state, "_LOGGER_PROVIDER", None),
        (logs_state, "_LOGGER_PROVIDER_SET_ONCE", logs_state.Once()),
        (_init, "_INITIALIZED", False),
        (_init, "_capture_exporter", lambda: _UntilShutdown(exporter)),
        (_shutdown, "_event_instance", None),
        (_shutdown, "_metrics_instance", None),
        (_shutdown, "_meter_provider", None),
        (_shutdown, "_logger_provider", None),
        (_shutdown, "_shutdown_complete", False),
        (_events, "_deliveries", WeakSet()),
        (_logging, "_undo_forwarding", []),
        (_logging, "_output_handlers", []),
        (_logging, "_structlog_handler", None),
        (import_module("autotel.track"), "_event", None),
        (import_module("autotel.metrics"), "_global_metrics", None),
        (import_module("autotel.redaction"), "_enabled", False),
        (import_module("autotel.validation"), "_global_validator", None),
        (import_module("autotel.debug"), "_debug_printer", None),
    ]
    if "pydantic_ai" in sys.modules:
        state.append((sys.modules["pydantic_ai"].Agent, "_instrument_default", False))
    return state


@contextmanager
def _follow_the_current_provider() -> Iterator[None]:
    """
    Let tracers and loggers outlive the provider they were made with.

    OpenTelemetry's proxies bind to the first provider they see. In the block they look it up
    on each call, and the block's providers hand out proxies, so both bind afterwards.
    """

    def tracer(proxy: trace.ProxyTracer) -> trace.Tracer:
        provider = trace._TRACER_PROVIDER
        if not isinstance(provider, TracerProvider):
            return proxy._noop_tracer
        return _sdk_get_tracer(
            provider,
            proxy._instrumenting_module_name,
            proxy._instrumenting_library_version,
            proxy._schema_url,
            proxy._attributes,
        )

    def logger(proxy: logs_state.ProxyLogger) -> otel_logs.Logger:
        provider = logs_state._LOGGER_PROVIDER
        if not isinstance(provider, LoggerProvider):
            return proxy._noop_logger
        return _sdk_get_logger(
            provider, proxy._name, proxy._version, proxy._schema_url, proxy._attributes
        )

    def get_tracer(
        provider: TracerProvider,
        instrumenting_module_name: str,
        instrumenting_library_version: str | None = None,
        schema_url: str | None = None,
        attributes: Attributes = None,
    ) -> trace.Tracer:
        name, version = instrumenting_module_name, instrumenting_library_version
        if provider is trace._TRACER_PROVIDER:
            return trace.ProxyTracer(name, version, schema_url, attributes)
        return _sdk_get_tracer(provider, name, version, schema_url, attributes)

    def get_logger(
        provider: LoggerProvider,
        name: str,
        version: str | None = None,
        schema_url: str | None = None,
        attributes: Attributes = None,
    ) -> otel_logs.Logger:
        if provider is logs_state._LOGGER_PROVIDER:
            return logs_state.ProxyLogger(name, version, schema_url, attributes)
        return _sdk_get_logger(provider, name, version, schema_url, attributes)

    with (
        patch.object(trace.ProxyTracer, "_tracer", property(tracer)),
        patch.object(logs_state.ProxyLogger, "_logger", property(logger)),
        patch.object(TracerProvider, "get_tracer", get_tracer),
        patch.object(LoggerProvider, "get_logger", get_logger),
    ):
        yield


def _shut_down_providers() -> None:
    for provider in (
        trace.get_tracer_provider(),
        otel_metrics.get_meter_provider(),
        otel_logs.get_logger_provider(),
    ):
        if isinstance(provider, TracerProvider | MeterProvider | LoggerProvider):
            provider.shutdown()


def _remove_log_handlers() -> None:
    for undo in _logging._undo_forwarding:
        undo()
    for handler in _logging._output_handlers:
        logging.getLogger().removeHandler(handler)
        handler.close()


def _uninstrument_pydantic_ai() -> None:
    """For a ``pydantic_ai`` first imported in the block."""
    if "pydantic_ai" in sys.modules:
        sys.modules["pydantic_ai"].Agent.instrument_all(False)


def _reject(_record: logging.LogRecord) -> bool:
    return False
