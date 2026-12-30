"""Pytest configuration and fixtures."""

from contextlib import suppress
from importlib import import_module
from typing import Any

import pytest
from opentelemetry import logs as logs_api
from opentelemetry import metrics, trace
from opentelemetry.logs import _internal as logs_state
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.trace import TracerProvider


@pytest.fixture(autouse=True)
def clean_otel() -> Any:
    """Reset OpenTelemetry state between tests."""
    # Reset global state BEFORE test runs
    # `autotel.init` is also the init() function, so ask for the module by name
    init_module = import_module("autotel.init")

    init_module._INITIALIZED = False  # noqa: SLF001
    _reset_metrics_and_logs()

    yield

    # Cleanup AFTER test runs - flush and shutdown existing provider
    try:
        # Get current provider and shutdown/flush it
        current_provider = trace.get_tracer_provider()
        if isinstance(current_provider, TracerProvider):
            with suppress(Exception):
                # Force flush all spans before shutdown
                if hasattr(current_provider, "_span_processors"):
                    for processor in current_provider._span_processors:  # noqa: SLF001
                        with suppress(Exception):
                            processor.force_flush(timeout_millis=1000)
                current_provider.shutdown()

        # Force reset provider using internal API (for testing only)
        # OpenTelemetry doesn't allow overriding, so we need to use internal state
        # We clear the internal state but DON'T set a new provider
        # Let the next test's fixture do that
        with suppress(Exception):
            # Clear the internal provider state to allow re-initialization
            if hasattr(trace, "_TRACER_PROVIDER"):
                trace._TRACER_PROVIDER = None  # noqa: SLF001
                trace._TRACER_PROVIDER_SET_ONCE = trace.Once()  # noqa: SLF001

        # Reset initialization flag
        init_module._INITIALIZED = False  # noqa: SLF001
        _reset_metrics_and_logs()
    except Exception:
        # If reset fails, that's okay for tests
        pass


def _reset_metrics_and_logs() -> None:
    """Reset OTel metrics/logs globals so tests can reinitialize cleanly."""
    with suppress(Exception):
        current_meter_provider = metrics.get_meter_provider()
        if isinstance(current_meter_provider, MeterProvider):
            current_meter_provider.shutdown()
    with suppress(Exception):
        current_logger_provider = logs_api.get_logger_provider()
        if isinstance(current_logger_provider, LoggerProvider):
            current_logger_provider.shutdown()  # type: ignore[no-untyped-call]

    with suppress(Exception):
        metrics._internal._METER_PROVIDER = None  # noqa: SLF001
        metrics._internal._METER_PROVIDER_SET_ONCE = metrics._internal.Once()  # noqa: SLF001
        metrics._internal._PROXY_METER_PROVIDER._real_meter_provider = None  # noqa: SLF001
        metrics._internal._PROXY_METER_PROVIDER._meters.clear()  # noqa: SLF001
    with suppress(Exception):
        logs_state._LOGGER_PROVIDER = None  # noqa: SLF001
        logs_state._LOGGER_PROVIDER_SET_ONCE = logs_state.Once()  # noqa: SLF001
