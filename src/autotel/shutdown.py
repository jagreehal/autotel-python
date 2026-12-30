"""Graceful shutdown for autotel."""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import threading
from collections.abc import Iterable
from contextlib import suppress
from types import FrameType

from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.metrics import MeterProvider

from .events import Event, _Delivery, all_deliveries
from .metrics import Metric

logger = logging.getLogger(__name__)

_event_instance: Event | None = None
_metrics_instance: Metric | None = None
_meter_provider = None
_logger_provider = None
_shutdown_complete = False


def set_event_for_shutdown(event: Event) -> None:
    """Set event instance for shutdown (internal use)."""
    global _event_instance
    _event_instance = event


def set_metrics_for_shutdown(metrics: Metric) -> None:
    """Set metrics instance for shutdown (internal use)."""
    global _metrics_instance
    _metrics_instance = metrics


def set_meter_provider_for_shutdown(provider: MeterProvider) -> None:
    """Set meter provider for shutdown (internal use)."""
    global _meter_provider
    _meter_provider = provider


def set_logger_provider_for_shutdown(provider: LoggerProvider) -> None:
    """Set logger provider for shutdown (internal use)."""
    global _logger_provider
    _logger_provider = provider


def reset_shutdown_state() -> None:
    """Allow shutdown() to run again after a re-init (internal use)."""
    global _shutdown_complete
    _shutdown_complete = False


def flush(timeout: float = 5.0) -> None:
    """
    Force-export everything buffered, keeping autotel running.

    Call it at the end of a Lambda handler so batched spans, logs and tracked events
    leave before the runtime freezes the container. Unlike ``shutdown()``, it leaves
    the providers running for the next invocation on a warm container.

    It blocks. In async code, ``await Event().flush()`` waits for events without blocking.

    Args:
        timeout: Maximum time to wait per provider, in seconds.
    """
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider

    timeout_millis = int(timeout * 1000)
    provider = trace.get_tracer_provider()
    providers = [
        provider if isinstance(provider, TracerProvider) else None,
        _meter_provider,
        _logger_provider,
    ]
    for target in providers:
        if target is None:
            continue
        try:
            target.force_flush(timeout_millis=timeout_millis)
        except Exception as e:
            logger.error(f"Error flushing {type(target).__name__}: {e}", exc_info=True)
    _flush_events(timeout)


def _flush_events(timeout: float) -> None:
    for delivery in all_deliveries():
        if not delivery.flush_sync(timeout):
            logger.warning(f"Events still being sent after {timeout}s")


def install_signal_handlers(
    signals: Iterable[int] = (signal.SIGTERM,), timeout: float = 5.0
) -> None:
    """
    Flush telemetry on SIGTERM, then carry on as the process would have.

    A SIGTERM kills a bare Python process without running ``atexit``, which loses
    the last batch. Servers like uvicorn and gunicorn handle it themselves, so you
    only need this for workers and scripts. Any handler already installed still
    runs. Call from the main thread.

    Args:
        signals: Signals to handle.
        timeout: Maximum time to wait per provider, in seconds.
    """

    def install(signum: int) -> None:
        previous = signal.getsignal(signum)

        def handler(number: int, frame: FrameType | None) -> None:
            # On a thread, because this handler may have interrupted the main thread
            # while it held an exporter lock that flush() needs.
            flusher = threading.Thread(target=flush, args=(timeout,), daemon=True)
            flusher.start()
            flusher.join(timeout * 3)
            if callable(previous):
                previous(number, frame)
            elif previous != signal.SIG_IGN:
                signal.signal(number, signal.SIG_DFL)
                os.kill(os.getpid(), number)

        signal.signal(signum, handler)

    for signum in signals:
        install(signum)


def _shutdown_otel_providers(timeout: float) -> None:
    """Flush and shut down meter/logger/tracer providers (sync)."""
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider

    timeout_millis = int(timeout * 1000)

    if _meter_provider:
        try:
            _meter_provider.force_flush(timeout_millis=timeout_millis)
            _meter_provider.shutdown()
        except Exception as e:
            logger.error(f"Error shutting down meter provider: {e}", exc_info=True)

    if _logger_provider:
        try:
            _logger_provider.force_flush(timeout_millis=timeout_millis)
            _logger_provider.shutdown()
        except Exception as e:
            logger.error(f"Error shutting down logger provider: {e}", exc_info=True)

    provider = trace.get_tracer_provider()
    if isinstance(provider, TracerProvider):
        try:
            provider.force_flush(timeout_millis=timeout_millis)
            provider.shutdown()
        except Exception as e:
            logger.error(f"Error shutting down tracer provider: {e}", exc_info=True)


async def _shutdown_async_aux(
    timeout: float, event: Event | None, metrics: Metric | None, deliveries: list[_Delivery]
) -> None:
    """Drain the Event and Metric helpers.

    They are arguments because this can run as a task, after another init() has replaced them.
    """
    for delivery in deliveries:
        if event is None or delivery is not event.delivery:
            with suppress(TimeoutError):
                await asyncio.wait_for(delivery.flush(), timeout=timeout)

    if event:
        try:
            await asyncio.wait_for(event.shutdown(), timeout=timeout)
        except TimeoutError:
            logger.warning(f"Event shutdown timed out after {timeout}s")
        except Exception as e:
            logger.error(f"Error shutting down events: {e}", exc_info=True)

    if metrics:
        try:
            await asyncio.wait_for(metrics.shutdown(), timeout=timeout)
        except TimeoutError:
            logger.warning(f"Metrics shutdown timed out after {timeout}s")
        except Exception as e:
            logger.error(f"Error shutting down metrics: {e}", exc_info=True)


async def shutdown(timeout: float = 5.0) -> None:
    """
    Gracefully shutdown autotel.

    This function:
    1. Stops accepting new events
    2. Drains event queue (waits for pending sends)
    3. Shuts down event subscribers
    4. Flushes spans to exporter
    5. Cleans up resources

    Args:
        timeout: Maximum time to wait for shutdown in seconds
    """
    global _shutdown_complete
    if _shutdown_complete:
        logger.info("autotel shutdown skipped (already completed)")
        return

    await _shutdown_async_aux(timeout, _event_instance, _metrics_instance, all_deliveries())
    _shutdown_otel_providers(timeout)

    _shutdown_complete = True
    logger.info("autotel shutdown complete")


def shutdown_sync(timeout: float = 5.0) -> None:
    """
    Synchronous version of shutdown.

    Inside a running event loop, OTel providers flush and shut down
    synchronously, and the async event/metric drains run as a task on that loop.

    Args:
        timeout: Maximum time to wait for shutdown in seconds
    """
    global _shutdown_complete
    if _shutdown_complete:
        logger.info("autotel shutdown skipped (already completed)")
        return

    try:
        running_loop = asyncio.get_running_loop()
    except RuntimeError:
        running_loop = None

    if running_loop is not None:
        _shutdown_otel_providers(timeout)
        running_loop.create_task(
            _shutdown_async_aux(timeout, _event_instance, _metrics_instance, all_deliveries())
        )
        _shutdown_complete = True
        logger.info("autotel shutdown complete")
        return

    asyncio.run(shutdown(timeout))
