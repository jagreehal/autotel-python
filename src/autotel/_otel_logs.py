"""The OpenTelemetry logs API and SDK, wherever the installed version keeps them.

OpenTelemetry 1.46 made these modules public. Third-party notices are in NOTICE.
"""

from inspect import Parameter, signature
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from opentelemetry import logs as logs_api
    from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter
    from opentelemetry.logs import _internal as logs_state
    from opentelemetry.sdk.logs import (
        LoggerProvider,
        LogRecordProcessor,
        ReadableLogRecord,
        ReadWriteLogRecord,
    )
    from opentelemetry.sdk.logs.export import (
        BatchLogRecordProcessor,
        InMemoryLogRecordExporter,
        SimpleLogRecordProcessor,
    )
else:
    try:
        from opentelemetry import logs as logs_api
        from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter
        from opentelemetry.logs import _internal as logs_state
        from opentelemetry.sdk.logs import (
            LoggerProvider,
            LogRecordProcessor,
            ReadableLogRecord,
            ReadWriteLogRecord,
        )
        from opentelemetry.sdk.logs.export import (
            BatchLogRecordProcessor,
            InMemoryLogRecordExporter,
            SimpleLogRecordProcessor,
        )
    except ImportError:  # OpenTelemetry < 1.46
        from opentelemetry import _logs as logs_api
        from opentelemetry._logs import _internal as logs_state
        from opentelemetry.exporter.otlp.proto.http._log_exporter import OTLPLogExporter
        from opentelemetry.sdk._logs import (
            LoggerProvider,
            LogRecordProcessor,
            ReadableLogRecord,
            ReadWriteLogRecord,
        )
        from opentelemetry.sdk._logs.export import (
            BatchLogRecordProcessor,
            InMemoryLogRecordExporter,
            SimpleLogRecordProcessor,
        )

# The gRPC exporter is optional.
GRPCLogExporter: Any
try:
    from opentelemetry.exporter.otlp.proto.grpc.log_exporter import (
        OTLPLogExporter as GRPCLogExporter,
    )
except ImportError:
    try:  # OpenTelemetry < 1.46
        from opentelemetry.exporter.otlp.proto.grpc._log_exporter import (
            OTLPLogExporter as GRPCLogExporter,
        )
    except ImportError:
        GRPCLogExporter = None


class _ShutdownWithoutTimeout(LogRecordProcessor):
    """Lets a processor written for OpenTelemetry 1.45 shut down on 1.46."""

    def __init__(self, inner: LogRecordProcessor) -> None:
        self.inner = inner

    def on_emit(self, log_record: ReadWriteLogRecord) -> None:
        self.inner.on_emit(log_record)

    def shutdown(self, timeout_millis: float = 30000, **_kwargs: Any) -> None:  # noqa: ARG002
        self.inner.shutdown()

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return self.inner.force_flush(timeout_millis)


def with_shutdown_timeout(processor: LogRecordProcessor) -> LogRecordProcessor:
    """A processor whose ``shutdown()`` takes the timeout OpenTelemetry 1.46 passes."""
    if "timeout_millis" not in signature(LogRecordProcessor.shutdown).parameters:
        return processor  # this is 1.45
    parameters = signature(processor.shutdown).parameters
    takes_timeout = "timeout_millis" in parameters or any(
        parameter.kind is Parameter.VAR_KEYWORD for parameter in parameters.values()
    )
    return processor if takes_timeout else _ShutdownWithoutTimeout(processor)


__all__ = [
    "GRPCLogExporter",
    "BatchLogRecordProcessor",
    "InMemoryLogRecordExporter",
    "LogRecordProcessor",
    "LoggerProvider",
    "OTLPLogExporter",
    "ReadWriteLogRecord",
    "ReadableLogRecord",
    "SimpleLogRecordProcessor",
    "logs_api",
    "logs_state",
    "with_shutdown_timeout",
]
