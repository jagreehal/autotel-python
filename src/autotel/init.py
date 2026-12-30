"""Initialize autotel with OpenTelemetry SDK."""

import logging
from collections.abc import Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from importlib import import_module
from inspect import Parameter, signature
from typing import Any, Literal

from opentelemetry import logs as otel_logs
from opentelemetry import metrics as otel_metrics
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter as HTTPLogExporter
from opentelemetry.exporter.otlp.proto.http.metric_exporter import (
    OTLPMetricExporter as HTTPMetricExporter,
)
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter as HTTPExporter
from opentelemetry.sdk.logs import LoggerProvider, LogRecordProcessor, ReadWriteLogRecord
from opentelemetry.sdk.logs.export import (
    BatchLogRecordProcessor,
    InMemoryLogRecordExporter,
    SimpleLogRecordProcessor,
)
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import (
    InMemoryMetricReader,
    MetricReader,
    PeriodicExportingMetricReader,
)
from opentelemetry.sdk.resources import SERVICE_NAME, SERVICE_VERSION, Resource
from opentelemetry.sdk.trace import SynchronousMultiSpanProcessor, TracerProvider
from opentelemetry.sdk.trace.export import (
    BatchSpanProcessor,
    SimpleSpanProcessor,
    SpanExporter,
    SpanProcessor,
)

# gRPC exporter is optional
try:
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (
        OTLPSpanExporter as GRPCExporter,
    )
except ImportError:
    GRPCExporter = None  # type: ignore[assignment, misc]

try:
    from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import (
        OTLPMetricExporter as GRPCMetricExporter,
    )
except ImportError:
    GRPCMetricExporter = None  # type: ignore[assignment, misc]

try:
    from opentelemetry.exporter.otlp.proto.grpc.log_exporter import (
        OTLPLogExporter as GRPCLogExporter,
    )
except ImportError:
    GRPCLogExporter = None  # type: ignore[assignment, misc]


from .env_config import (
    parse_otlp_headers,
    parse_resource_attributes,
    resolve_config_from_env,
    signal_disabled,
)
from .events import EventSubscriber
from .logging import LogFile, configure_log_output
from .redaction import RedactPiiLogProcessor, RedactPiiProcessor, redact_url, set_redact_pii
from .sampling import AdaptiveSampler, AdaptiveSamplingProcessor
from .span_processors import (
    AttributeRedactingProcessor,
    AttributeRedactor,
    AttributeRedactorConfig,
    AttributeRedactorPreset,
    FilteringSpanProcessor,
    SpanFilter,
    SpanNameNormalizer,
    SpanNameNormalizerPreset,
    SpanNameNormalizingProcessor,
)

_INITIALIZED = False

# autotel.testing.capture_telemetry() sets this to keep telemetry in memory.
_capture_exporter: Callable[[], SpanExporter] | None = None

_logger = logging.getLogger("autotel")


def is_initialized() -> bool:
    """True once ``init()`` has run, so integrations don't replace the app's setup."""
    return _INITIALIZED


@dataclass(frozen=True)
class DevtoolsConfig:
    """Resolved local autotel-devtools config."""

    enabled: bool
    endpoint: str | None
    host: str
    port: int


def _resolve_devtools_config(config: bool | Mapping[str, Any] | None) -> DevtoolsConfig:
    """Resolve the ``devtools`` local OTLP shortcut."""
    default_host = "127.0.0.1"
    default_port = 4318

    if not config:
        return DevtoolsConfig(
            enabled=False,
            endpoint=None,
            host=default_host,
            port=default_port,
        )

    if config is True:
        return DevtoolsConfig(
            enabled=True,
            endpoint=f"http://{default_host}:{default_port}",
            host=default_host,
            port=default_port,
        )

    enabled = bool(config.get("enabled", True))
    host = str(config.get("host", default_host))
    port = int(config.get("port", default_port))
    endpoint = str(config.get("endpoint", f"http://{host}:{port}"))

    return DevtoolsConfig(
        enabled=enabled,
        endpoint=endpoint if enabled else None,
        host=host,
        port=port,
    )


def _format_endpoint_url(
    endpoint: str,
    signal: Literal["traces", "metrics", "logs"],
    protocol: Literal["http", "grpc"],
) -> str:
    """Format an OTLP endpoint for the selected protocol."""
    if protocol == "grpc":
        for suffix in ("/v1/traces", "/v1/metrics", "/v1/logs", "/traces", "/metrics", "/logs"):
            if endpoint.endswith(suffix):
                return endpoint[: -len(suffix)]
        return endpoint

    suffix = f"/v1/{signal}"
    if endpoint.endswith(suffix):
        return endpoint
    return f"{endpoint.rstrip('/')}{suffix}"


def _signal_url(
    env_config: Mapping[str, Any],
    signal: Literal["traces", "metrics", "logs"],
    configured: str,
    protocol: Literal["http", "grpc"],
) -> str:
    """The URL for one signal. The spec uses ``OTEL_EXPORTER_OTLP_{SIGNAL}_ENDPOINT`` as is."""
    return env_config.get(f"{signal}_endpoint") or _format_endpoint_url(
        configured, signal, protocol
    )


def _instrument_pydantic_ai(settings: bool | Mapping[str, Any] = True) -> None:
    """Enable Pydantic AI's built-in OpenTelemetry hooks when installed.

    Must run after the tracer provider is set: Pydantic AI resolves the global
    provider when it builds its InstrumentationSettings.
    """
    try:
        pydantic_ai_module = import_module("pydantic_ai")
    except ImportError as exc:
        raise ImportError(
            "Pydantic AI instrumentation requires the pydantic-ai extra. "
            "Install with: pip install 'autotel[pydantic-ai]'"
        ) from exc

    from pydantic_ai.models.instrumented import InstrumentationSettings

    # Format 6 sends tool results with role "tool", as the GenAI conventions do.
    options = {"version": 6, **(settings if isinstance(settings, Mapping) else {})}
    pydantic_ai_module.Agent.instrument_all(InstrumentationSettings(**options))


def _wrap_span_processor(
    processor: SpanProcessor,
    *,
    span_filter: SpanFilter | None,
    span_name_normalizer: SpanNameNormalizer | SpanNameNormalizerPreset | None,
    attribute_redactor: AttributeRedactorConfig
    | AttributeRedactorPreset
    | AttributeRedactor
    | None,
    redact_pii: bool,
) -> SpanProcessor:
    """Apply safety/migration processors around a sink processor."""
    wrapped = RedactPiiProcessor(processor) if redact_pii else processor
    if attribute_redactor is not None:
        wrapped = AttributeRedactingProcessor(wrapped, attribute_redactor)
    if span_filter is not None:
        wrapped = FilteringSpanProcessor(wrapped, span_filter)
    if span_name_normalizer is not None:
        wrapped = SpanNameNormalizingProcessor(wrapped, span_name_normalizer)
    return wrapped


def _add_span_processors(
    provider: TracerProvider,
    processors: list[SpanProcessor],
    *,
    llm_usage: bool | Literal["events"],
    baggage: bool | str | None,
) -> None:
    """Register the pipeline, behind the usage totals when they are on."""
    if llm_usage:
        from .gen_ai_usage import LlmUsageProcessor, UsageEvents

        pipeline = SynchronousMultiSpanProcessor()  # type: ignore[no-untyped-call]
        for processor in processors:
            pipeline.add_span_processor(processor)
        events = UsageEvents(_baggage_prefix(baggage)) if llm_usage == "events" else None
        processors = [LlmUsageProcessor(pipeline, events)]
    for processor in processors:
        provider.add_span_processor(processor)


@dataclass
class _Sinks:
    """Where each signal goes. ``init()`` adds its own exporters to these."""

    spans: list[SpanProcessor]
    metrics: list[MetricReader]
    logs: list[LogRecordProcessor]


def _given_sinks(
    span_processors: list[SpanProcessor] | None,
    span_processor: SpanProcessor | None,
    metric_readers: list[MetricReader] | None,
    log_record_processors: list[LogRecordProcessor] | None,
) -> _Sinks:
    """The sinks passed to ``init()``. ``span_processors`` wins over ``span_processor``."""
    single = [span_processor] if span_processor else []
    return _Sinks(
        spans=list(span_processors or single),
        metrics=list(metric_readers or []),
        logs=list(log_record_processors or []),
    )


def _capture_in_memory(
    sinks: _Sinks, exporter: SpanExporter, *, logs: bool | Literal["auto"] | None
) -> None:
    """Send every signal to memory, for ``capture_telemetry()``."""
    sinks.spans.append(SimpleSpanProcessor(exporter))
    # A Metric() reuses this provider, whether or not init() turned metrics on
    sinks.metrics.append(InMemoryMetricReader())
    if logs and not signal_disabled("logs"):
        sinks.logs.append(SimpleLogRecordProcessor(InMemoryLogRecordExporter()))


class _ShutdownWithoutTimeout(LogRecordProcessor):
    """Accepts the shutdown timeout for a processor written as ``shutdown(self)``."""

    def __init__(self, inner: LogRecordProcessor) -> None:
        self.inner = inner

    def on_emit(self, log_record: ReadWriteLogRecord) -> None:
        self.inner.on_emit(log_record)

    def shutdown(self, timeout_millis: float = 30000, **_kwargs: Any) -> None:  # noqa: ARG002
        self.inner.shutdown()

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return self.inner.force_flush(timeout_millis)


def _with_shutdown_timeout(processor: LogRecordProcessor) -> LogRecordProcessor:
    """A processor whose ``shutdown()`` takes the timeout OpenTelemetry passes."""
    parameters = signature(processor.shutdown).parameters
    takes_timeout = "timeout_millis" in parameters or any(
        parameter.kind is Parameter.VAR_KEYWORD for parameter in parameters.values()
    )
    return processor if takes_timeout else _ShutdownWithoutTimeout(processor)


def _add_log_processors(
    provider: LoggerProvider,
    processors: list[LogRecordProcessor],
    *,
    baggage: bool | str | None,
    redact_pii: bool,
) -> None:
    """Register the pipeline. Enrichment comes first, so redaction sees what it added."""
    prefix = _baggage_prefix(baggage)
    if prefix is not None:
        from .baggage_span_processor import BaggageLogProcessor

        provider.add_log_record_processor(BaggageLogProcessor(prefix))
    if redact_pii:
        provider.add_log_record_processor(RedactPiiLogProcessor())
    for processor in processors:
        provider.add_log_record_processor(_with_shutdown_timeout(processor))


def _baggage_prefix(baggage: bool | str | None) -> str | None:
    """``True`` means ``baggage.``, a string is its own prefix, ``""`` is bare keys. None is off."""
    if isinstance(baggage, str):
        return f"{baggage}." if baggage else ""
    return "baggage." if baggage else None


def init(
    # NOTE: This function MUST remain synchronous (not async) for compatibility
    # with synchronous initialization patterns and framework integrations
    service: str | None = None,  # Now optional, can be set via OTEL_SERVICE_NAME
    *,
    # Event subscribers
    subscribers: list[EventSubscriber] | None = None,
    # Logger (bring your own)
    logger: Any | None = None,  # Any logger (logging, structlog, loguru, etc.)
    # Built-in instrumentation toggles
    instrumentation: list[str] | None = None,
    # OTLP configuration (can be set via env vars)
    endpoint: str | None = None,  # OTEL_EXPORTER_OTLP_ENDPOINT
    traces_endpoint: str | None = None,  # OTEL_EXPORTER_OTLP_TRACES_ENDPOINT
    metrics_endpoint: str | None = None,  # OTEL_EXPORTER_OTLP_METRICS_ENDPOINT
    logs_endpoint: str | None = None,  # OTEL_EXPORTER_OTLP_LOGS_ENDPOINT
    protocol: Literal["http", "grpc"] | None = None,  # OTEL_EXPORTER_OTLP_PROTOCOL
    headers: dict[str, str] | str | None = None,  # OTEL_EXPORTER_OTLP_HEADERS
    insecure: bool = True,  # Allow HTTP in dev
    devtools: bool | Mapping[str, Any] | None = None,
    # Service configuration
    service_version: str | None = None,
    environment: str | None = None,
    resource: Resource | None = None,
    resource_attributes: dict[str, str] | str | None = None,  # OTEL_RESOURCE_ATTRIBUTES
    # Advanced configuration
    batch_timeout: int = 5000,  # 5s batch timeout
    max_queue_size: int = 2048,
    max_export_batch_size: int = 512,
    export_timeout: float | None = None,  # OTLP export timeout (seconds)
    span_processor_mode: Literal["batch", "simple"] = "batch",
    span_processor: SpanProcessor | None = None,  # For testing/custom configs
    span_processors: list[SpanProcessor] | None = None,  # Multiple processors
    span_exporters: list[SpanExporter] | None = None,  # Multiple exporters
    metric_readers: list[MetricReader] | None = None,  # Multiple metric readers
    log_record_processors: list[LogRecordProcessor] | None = None,  # Multiple log processors
    sampler: AdaptiveSampler | None = None,  # Adaptive sampling
    debug: bool | None = None,  # Console span output; opt-in (None/False = off)
    auto_flush: bool = False,  # Auto-flush for serverless
    preset: dict[str, Any] | None = None,  # Preset configuration (Datadog, Honeycomb)
    validation: dict[str, Any] | None = None,  # Validation configuration (ValidationConfig)
    metrics: bool | dict[str, Any] | None = None,  # Metrics configuration
    logs: bool | Literal["auto"] | None = None,  # OTLP logs configuration
    span_filter: SpanFilter | None = None,  # Drop unwanted spans before export
    span_name_normalizer: SpanNameNormalizer | SpanNameNormalizerPreset | None = None,
    attribute_redactor: AttributeRedactorConfig
    | AttributeRedactorPreset
    | AttributeRedactor
    | None = None,
    openllmetry: dict[str, Any] | None = None,  # OpenLLMetry configuration
    pydantic_ai: bool | Mapping[str, Any] = False,  # Instrument all Pydantic AI agents
    baggage: bool | str | None = None,  # Auto-copy baggage to span attributes
    llm_usage: bool | Literal["events"] = False,  # Usage totals and cost; "events" tracks them
    redact_pii: bool = False,  # Scrub spans, logs and events at export
    log_file: LogFile | None = None,  # Rolling log files (or AUTOTEL_LOG_FILE_DIR)
    json_logs: bool = False,  # JSON lines with trace_id on stdout
) -> None:
    """
    Initialize autotel with OpenTelemetry SDK.

    Configuration priority (highest to lowest):
    1. A preset's endpoint and protocol
    2. Environment variables (OTEL_SERVICE_NAME, OTEL_EXPORTER_OTLP_ENDPOINT, etc.)
    3. Explicit parameters
    4. Defaults

    Setting an endpoint turns on traces, metrics and logs. Pass ``metrics=False`` or
    ``logs=False``, or set ``OTEL_METRICS_EXPORTER=none``, to leave one out.

    Example:
        >>> from autotel import init
        >>> init(service="my-app", endpoint="http://localhost:4318")

    Example with environment variables:
        >>> # Set OTEL_SERVICE_NAME=my-app and OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
        >>> init()  # Reads from environment variables

    Args:
        service: Service name (or set OTEL_SERVICE_NAME)
        subscribers: Event subscribers (PostHog, Mixpanel, etc.)
        endpoint: Shared OTLP endpoint URL (or set OTEL_EXPORTER_OTLP_ENDPOINT)
        traces_endpoint: Trace-specific OTLP endpoint.
        metrics_endpoint: Metric-specific OTLP endpoint.
        logs_endpoint: Log-specific OTLP endpoint.
        protocol: OTLP protocol (or set OTEL_EXPORTER_OTLP_PROTOCOL)
        headers: Optional HTTP headers (or set OTEL_EXPORTER_OTLP_HEADERS).
            Accepts a dict or the standard comma-separated OTEL string format.
        insecure: Allow insecure connections (HTTP)
        devtools: Local autotel-devtools shortcut. True defaults to http://127.0.0.1:4318.
            Pass {"port": 4319} when 4318 is already in use.
        instrumentation: Enable built-in instrumentation modules (e.g., ["mcp"])
        service_version: Service version
        environment: Environment name
        resource: Existing OpenTelemetry resource to merge with autotel service metadata.
        resource_attributes: Additional resource attributes (or set OTEL_RESOURCE_ATTRIBUTES).
            Accepts a dict or the standard comma-separated OTEL string format.
        batch_timeout: Batch timeout in milliseconds
        max_queue_size: Maximum queue size
        max_export_batch_size: Maximum export batch size
        export_timeout: OTLP export timeout in seconds for span/metric/log exporters
            and batch processors. ``None`` uses the OpenTelemetry SDK default (10s)
            in ``batch`` mode. In ``simple`` mode the default is ``2.0`` so a down
            unreachable collector cannot stall each ``span.end()`` for long.
            Override with ``OTEL_EXPORTER_OTLP_TIMEOUT`` when this is left ``None``
            and you are not in simple mode.
        span_processor_mode: "batch" for production export, "simple" for immediate
            export in notebooks, scripts, and local demos.
        span_processor: Custom span processor (single, legacy param)
        span_processors: Multiple span processors (mutually exclusive with span_exporters)
        span_exporters: Multiple span exporters (wrapped in BatchSpanProcessor)
        metric_readers: Custom metric readers (e.g., OTLP + Prometheus)
        log_record_processors: Custom log record processors for OTEL logs
        sampler: Adaptive sampler
        debug: Enable console span output. Opt-in: pass ``debug=True`` to print
            spans to the console. Defaults to off (``None``/``False``) so a
            plain ``init()`` in notebooks, scripts, and CLIs stays quiet.
        auto_flush: Auto-flush for serverless environments
        preset: Preset configuration (from presets module)
        validation: Validation configuration
        metrics: Metrics configuration. True creates an OTLP metric reader from endpoint.
            Defaults to True when an endpoint or devtools is set, unless a preset is used.
        logs: True creates an OTLP log processor from endpoint.
            Defaults to True when an endpoint or devtools is set, unless a preset is used.
        span_filter: Predicate returning True to keep a completed span.
        span_name_normalizer: Normalizer function or preset ("rest-api", "graphql", "minimal").
        attribute_redactor: Redaction preset/config/callable for span attributes.
        openllmetry: OpenLLMetry configuration
        pydantic_ai: Instrument all Pydantic AI agents via Agent.instrument_all().
            True uses Pydantic AI's defaults; a mapping is passed to
            InstrumentationSettings, e.g. {"include_content": False} to keep
            prompts and completions out of the exported spans.
        llm_usage: Price every span with ``gen_ai.usage.*`` from ``register_model_pricing``,
            and total tokens and cost on the spans around it as ``gen_ai.aggregated_usage.*``.
            ``"events"`` also tracks each model call as ``gen_ai.usage``, for ``subscribers``.
        baggage: Automatically copy baggage entries to span and log attributes.
            - True: adds baggage with 'baggage.' prefix (e.g. baggage.tenant.id)
            - str: uses custom prefix (e.g. 'ctx' → ctx.tenant.id, '' → tenant.id)
            - None/False: disabled (default)
        redact_pii: Scrub emails, Luhn-valid card numbers, bearer tokens and passwords
            from span attributes, span events, logs and ``track()`` events at export.
            Hides ``url.query`` values and URL credentials, and drops client IPs.
        log_file: Write rolling log files, such as ``LogFile("logs", rotation="hourly")``.
            ``AUTOTEL_LOG_FILE_DIR`` turns this on with no code.
        json_logs: Print JSON lines with ``trace_id`` and ``span_id`` to stdout.
    """
    global _INITIALIZED

    # Resolve environment variables (standard OTEL env vars)
    env_config = resolve_config_from_env()

    # OTEL_* variables beat code, so a deployment changes behaviour with no code change.
    service = env_config.get("service", service)
    endpoint = env_config.get("endpoint", endpoint)
    traces_endpoint = env_config.get("traces_endpoint", traces_endpoint)
    metrics_endpoint = env_config.get("metrics_endpoint", metrics_endpoint)
    logs_endpoint = env_config.get("logs_endpoint", logs_endpoint)
    protocol = env_config.get("protocol", protocol)
    if isinstance(headers, str):
        headers = parse_otlp_headers(headers)
    headers = env_config.get("headers", headers)

    if isinstance(resource_attributes, str):
        resource_attributes = parse_resource_attributes(resource_attributes)

    resolved_devtools = _resolve_devtools_config(devtools)
    if resolved_devtools.enabled and endpoint is None:
        endpoint = resolved_devtools.endpoint
    if resolved_devtools.enabled and metrics is None:
        metrics = True
    if resolved_devtools.enabled and logs is None:
        logs = True

    # Merge resource attributes
    env_resource_attrs = env_config.get("resource_attributes", {})
    if resource_attributes:
        resource_attributes = {**resource_attributes, **env_resource_attrs}
    elif env_resource_attrs:
        resource_attributes = env_resource_attrs

    # Validate service name after environment variable resolution
    if service is None:
        raise ValueError(
            "Service name is required. Either pass service='my-app' "
            "or set OTEL_SERVICE_NAME environment variable."
        )

    # Apply preset configuration if provided (overrides env vars)
    if preset:
        endpoint = preset.get("endpoint", endpoint)
        protocol = preset.get("protocol", protocol)
        insecure = preset.get("insecure", insecure)
        preset_headers = preset.get("headers", {})
        if isinstance(headers, str):
            headers = parse_otlp_headers(headers)
        headers = {**preset_headers, **headers} if headers else preset_headers
        preset_resource_attrs = preset.get("resource_attributes", {})
        resource_attributes = (
            {**preset_resource_attrs, **resource_attributes}
            if resource_attributes
            else preset_resource_attrs
        )
        if logs is None:
            logs = preset.get("logs")
    else:
        # An endpoint turns on every signal it serves. A preset decides for itself, since
        # not every vendor takes all three. metrics=False and logs=False opt out.
        if metrics is None and (endpoint or metrics_endpoint):
            metrics = True
        if logs is None and (endpoint or logs_endpoint):
            logs = True

    sinks = _given_sinks(span_processors, span_processor, metric_readers, log_record_processors)
    if _capture_exporter is not None:
        _capture_in_memory(sinks, _capture_exporter(), logs=logs)
        metrics = {"namespace": service} if metrics is True else metrics
        logs, openllmetry, auto_flush = False, None, False

    # simple mode exports inside span.end(), so keep the wait short by default
    resolved_export_timeout = export_timeout
    if resolved_export_timeout is None and span_processor_mode == "simple":
        resolved_export_timeout = 2.0
    exporter_timeout_kwargs: dict[str, Any] = {}
    processor_timeout_kwargs: dict[str, Any] = {}
    if resolved_export_timeout is not None:
        exporter_timeout_kwargs["timeout"] = resolved_export_timeout
        processor_timeout_kwargs["export_timeout_millis"] = int(resolved_export_timeout * 1000)

    set_redact_pii(redact_pii)
    configure_log_output(service, log_file, json_logs)

    # Set up validation if provided
    if validation:
        from .validation import ValidationConfig, Validator, set_validator

        validator = Validator(
            ValidationConfig(**validation) if isinstance(validation, dict) else validation
        )
        set_validator(validator)

    # Set up debug mode
    from .debug import DebugPrinter, set_debug_printer, should_enable_debug

    debug_enabled = should_enable_debug(debug)
    if debug_enabled:
        debug_printer = DebugPrinter(enabled=True)
        set_debug_printer(debug_printer)
    # Allow re-initialization for testing - shutdown existing provider if needed
    if _INITIALIZED:
        # Try to shutdown existing provider to allow re-initialization
        try:
            existing_provider = trace.get_tracer_provider()
            if isinstance(existing_provider, TracerProvider):
                # Force flush all spans before shutdown
                with suppress(Exception):
                    # Get all span processors and flush them
                    if hasattr(existing_provider, "_span_processors"):
                        for processor in existing_provider._span_processors:  # noqa: SLF001
                            with suppress(Exception):
                                processor.force_flush(timeout_millis=1000)
                    existing_provider.shutdown()
                # Clear internal state to allow override (for testing)
                # This allows re-initialization in test environments
                with suppress(Exception):
                    if hasattr(trace, "_TRACER_PROVIDER"):
                        trace._TRACER_PROVIDER = None  # noqa: SLF001
            current_meter_provider = otel_metrics.get_meter_provider()
            if isinstance(current_meter_provider, MeterProvider):
                with suppress(Exception):
                    current_meter_provider.shutdown()

            current_logger_provider = otel_logs.get_logger_provider()
            if isinstance(current_logger_provider, LoggerProvider):
                with suppress(Exception):
                    current_logger_provider.shutdown()
        except Exception:
            pass  # Ignore errors during shutdown

    # Build resource attributes
    attrs: dict[str, str] = {
        SERVICE_NAME: service,
    }
    if service_version:
        attrs[SERVICE_VERSION] = service_version
    if environment:
        attrs["deployment.environment"] = environment
    if resource_attributes:
        attrs.update(resource_attributes)
    attrs[SERVICE_NAME] = env_config.get("service", attrs[SERVICE_NAME])

    autotel_resource = Resource(attributes=attrs)
    resource = resource.merge(autotel_resource) if resource is not None else autotel_resource

    tracer_provider_kwargs: dict[str, Any] = {"resource": resource}
    if sampler:
        tracer_provider_kwargs["sampler"] = sampler.get_sampler()
    provider = TracerProvider(**tracer_provider_kwargs)

    # Build span processor pipeline (supports multiple processors/exporters)
    processors = sinks.spans
    exporting: list[str] = []

    # Track if we should create a default OTLP exporter
    # Skip if debug mode is enabled and no explicit endpoint was provided
    # (user only wants console output, not OTLP export to localhost)
    endpoint_was_explicitly_set = endpoint is not None or traces_endpoint is not None

    if not processors:
        exporter_list: list[SpanExporter] = []

        if span_exporters:
            exporter_list.extend(span_exporters)
        elif signal_disabled("traces"):
            pass
        elif endpoint_was_explicitly_set or not debug_enabled:
            # Only create default OTLP exporter if:
            # 1. Endpoint was explicitly provided, OR
            # 2. Debug mode is NOT enabled (need some exporter)
            # Set default endpoint if not provided
            if endpoint is None:
                endpoint = "http://localhost:4318"

            # Set default protocol if not provided
            if protocol is None:
                protocol = "http"

            trace_export_endpoint = traces_endpoint or endpoint
            exporter_endpoint = _signal_url(env_config, "traces", trace_export_endpoint, protocol)

            # Create default exporter
            if protocol == "http":
                exporter: Any = HTTPExporter(
                    endpoint=exporter_endpoint,
                    headers=headers or {},
                    **exporter_timeout_kwargs,
                )
            else:
                if GRPCExporter is None:
                    raise ImportError(
                        "gRPC exporter not available. Install with: "
                        "pip install opentelemetry-exporter-otlp-proto-grpc"
                    )
                exporter = GRPCExporter(
                    endpoint=exporter_endpoint,
                    headers=headers or {},
                    insecure=insecure,
                    **exporter_timeout_kwargs,
                )

            exporter_list.append(exporter)
            exporting.append(f"traces to {exporter_endpoint}")

        for exporter_item in exporter_list:
            if span_processor_mode == "simple":
                processors.append(SimpleSpanProcessor(exporter_item))
            else:
                processors.append(
                    BatchSpanProcessor(
                        exporter_item,
                        max_queue_size=max_queue_size,
                        schedule_delay_millis=batch_timeout,
                        max_export_batch_size=max_export_batch_size,
                        **processor_timeout_kwargs,
                    )
                )

    # Wrap processors with adaptive sampling if configured
    if sampler and processors:
        processors = [AdaptiveSamplingProcessor(sampler, processor) for processor in processors]

    # Add baggage span processor if enabled
    # baggage can be True, a string (including empty string ""), or False/None
    baggage_prefix = _baggage_prefix(baggage)
    if baggage_prefix is not None:
        from .baggage_span_processor import BaggageSpanProcessor

        baggage_processor = BaggageSpanProcessor(prefix=baggage_prefix)
        processors.append(baggage_processor)

    # Add console exporter when debug is enabled (in addition to other processors)
    if debug_enabled:
        from .exporters import ConsoleSpanExporter

        processors.append(SimpleSpanProcessor(ConsoleSpanExporter()))

    wrapped = [
        _wrap_span_processor(
            processor,
            span_filter=span_filter,
            span_name_normalizer=span_name_normalizer,
            attribute_redactor=attribute_redactor,
            redact_pii=redact_pii,
        )
        for processor in processors
    ]
    _add_span_processors(provider, wrapped, llm_usage=llm_usage, baggage=baggage)

    # Set provider - use internal API for test re-initialization
    # OpenTelemetry doesn't allow overriding via set_tracer_provider(), so we bypass it in tests
    current_provider = trace.get_tracer_provider()
    is_sdk_provider = isinstance(current_provider, TracerProvider)

    if _INITIALIZED or is_sdk_provider:
        # Force override for testing by directly setting internal state
        # This bypasses OpenTelemetry's "no override" check
        with suppress(Exception):
            if hasattr(trace, "_TRACER_PROVIDER"):
                # Directly set the provider to bypass the override check
                trace._TRACER_PROVIDER = provider
            else:
                # Fallback to normal method if internal API not available
                trace.set_tracer_provider(provider)
    else:
        # Normal initialization - use standard API
        trace.set_tracer_provider(provider)

    resolved_endpoint = endpoint or "http://localhost:4318"
    resolved_protocol: Literal["http", "grpc"] = protocol or "http"

    meter_provider: MeterProvider | None = None
    resolved_metric_readers = sinks.metrics
    if metrics is True and not signal_disabled("metrics"):
        metric_exporter_endpoint = _signal_url(
            env_config, "metrics", metrics_endpoint or resolved_endpoint, resolved_protocol
        )
        if resolved_protocol == "grpc":
            if GRPCMetricExporter is None:
                raise ImportError(
                    "gRPC metric exporter not available. Install with: "
                    "pip install opentelemetry-exporter-otlp-proto-grpc"
                )
            metric_exporter: Any = GRPCMetricExporter(
                endpoint=metric_exporter_endpoint,
                headers=headers or {},
                insecure=insecure,
                **exporter_timeout_kwargs,
            )
        else:
            metric_exporter = HTTPMetricExporter(
                endpoint=metric_exporter_endpoint,
                headers=headers or {},
                **exporter_timeout_kwargs,
            )
        resolved_metric_readers.append(
            PeriodicExportingMetricReader(metric_exporter, **processor_timeout_kwargs)
        )
        exporting.append(f"metrics to {metric_exporter_endpoint}")

    if resolved_metric_readers:
        meter_provider = MeterProvider(resource=resource, metric_readers=resolved_metric_readers)
        # OpenTelemetry won't replace a meter provider that is already set, so a
        # second init() swaps the global as it does for traces and logs.
        if isinstance(otel_metrics.get_meter_provider(), MeterProvider):
            from opentelemetry.metrics import _internal as otel_metrics_internal

            with suppress(Exception):
                otel_metrics_internal._METER_PROVIDER = meter_provider
        else:
            otel_metrics.set_meter_provider(meter_provider)
        from .shutdown import set_meter_provider_for_shutdown

        set_meter_provider_for_shutdown(meter_provider)

    logger_provider: LoggerProvider | None = None
    resolved_log_processors = sinks.logs
    if (logs is True or logs == "auto") and not signal_disabled("logs"):
        log_exporter_endpoint = _signal_url(
            env_config, "logs", logs_endpoint or resolved_endpoint, resolved_protocol
        )
        if resolved_protocol == "grpc":
            if GRPCLogExporter is None:
                raise ImportError(
                    "gRPC log exporter not available. Install with: "
                    "pip install opentelemetry-exporter-otlp-proto-grpc"
                )
            log_exporter: Any = GRPCLogExporter(
                endpoint=log_exporter_endpoint,
                headers=headers or {},
                insecure=insecure,
                **exporter_timeout_kwargs,
            )
        else:
            log_exporter = HTTPLogExporter(
                endpoint=log_exporter_endpoint,
                headers=headers or {},
                **exporter_timeout_kwargs,
            )
        resolved_log_processors.append(
            BatchLogRecordProcessor(log_exporter, **processor_timeout_kwargs)
        )
        exporting.append(f"logs to {log_exporter_endpoint}")

    if resolved_log_processors:
        logger_provider = LoggerProvider(resource=resource)
        _add_log_processors(
            logger_provider, resolved_log_processors, baggage=baggage, redact_pii=redact_pii
        )
        # OpenTelemetry won't replace a logger provider that is already set, so
        # a second init() swaps the global on the module get_logger_provider()
        # reads, as it does for the tracer provider above.
        if isinstance(otel_logs.get_logger_provider(), LoggerProvider):
            from opentelemetry.logs import _internal as otel_logs_internal

            with suppress(Exception):
                otel_logs_internal._LOGGER_PROVIDER = logger_provider
        else:
            otel_logs.set_logger_provider(logger_provider)
        from .shutdown import set_logger_provider_for_shutdown

        set_logger_provider_for_shutdown(logger_provider)

        # Export records from stdlib logging (and a passed structlog/loguru
        # logger) through the same pipeline.
        from .logging import forward_logging_to_otlp

        forward_logging_to_otlp(logger_provider, logger)

    # Initialize event tracking if subscribers provided
    if subscribers:
        from .events import Event
        from .track import set_event

        event = Event(subscribers=subscribers)
        set_event(event)

        # Register for shutdown
        from .shutdown import set_event_for_shutdown

        set_event_for_shutdown(event)

    # metrics=True reuses the MeterProvider set up above; a dict configures Metric directly
    if isinstance(metrics, dict) or (metrics is True and meter_provider is not None):
        from .metrics import Metric, set_metrics

        if isinstance(metrics, dict):
            metrics_instance = Metric(**metrics)
        else:
            metrics_instance = Metric(
                namespace=service or "default",
                endpoint=resolved_endpoint,
            )
        set_metrics(metrics_instance)
        # Register for shutdown
        from .shutdown import set_metrics_for_shutdown

        set_metrics_for_shutdown(metrics_instance)

    # Instrument logger if provided (bring your own logger)
    if logger:
        from .logging import instrument_logger

        instrument_logger(logger)

    # Set up OpenLLMetry if provided
    if openllmetry:
        from .openllmetry import configure_openllmetry

        configure_openllmetry(
            api_endpoint=openllmetry.get("api_endpoint", "https://api.traceloop.com"),
            api_key=openllmetry.get("api_key"),
            enabled=openllmetry.get("enabled", True),
        )

    # `pydantic_ai={}` means default settings, so test for a mapping as well.
    if pydantic_ai or isinstance(pydantic_ai, Mapping):
        _instrument_pydantic_ai(pydantic_ai)

    # Enable built-in instrumentation
    if instrumentation and "mcp" in instrumentation:
        from .mcp import enable_mcp_auto_instrumentation

        enable_mcp_auto_instrumentation(logger=logger)

    # Set up auto-flush for serverless
    if auto_flush:
        from .serverless import auto_flush_if_serverless
        from .shutdown import shutdown_sync

        auto_flush_if_serverless(shutdown_sync)

    # New providers need their own shutdown()
    from .shutdown import reset_shutdown_state

    reset_shutdown_state()
    _INITIALIZED = True

    if exporting:
        destinations = ", ".join(
            f"{signal} {redact_url(url)}" for signal, url in (d.rsplit(" ", 1) for d in exporting)
        )
        _logger.info("%s: exporting %s over %s", service, destinations, resolved_protocol)
    elif not processors:
        _logger.info("%s: nothing is exported. Set OTEL_EXPORTER_OTLP_ENDPOINT to export", service)
