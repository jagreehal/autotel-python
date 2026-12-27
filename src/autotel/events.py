"""Event tracking system for autotel."""

import asyncio
import logging
import os
import queue
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import Context
from dataclasses import dataclass, field
from time import monotonic, sleep
from typing import Any, Protocol
from weakref import WeakSet

from opentelemetry import trace
from opentelemetry.util.types import AnyValue

from .circuit_breaker import CircuitBreaker
from .redaction import redact_attributes, redact_pii_enabled

logger = logging.getLogger(__name__)


class EventSubscriber(Protocol):
    """
    Base protocol for event subscribers.

    Event subscribers receive product events and forward them to external platforms.
    """

    async def send(self, event: str, properties: dict[str, Any]) -> None:
        """Send event to destination."""
        ...

    async def shutdown(self) -> None:
        """Shutdown subscriber."""
        ...


@dataclass
class _Tracked:
    name: str
    properties: dict[str, AnyValue]
    # The subscribers that have had it, whether or not they accepted it.
    offered: list[EventSubscriber] = field(default_factory=list)


_background: asyncio.AbstractEventLoop | None = None
_background_lock = threading.Lock()


def _background_loop() -> asyncio.AbstractEventLoop:
    """The loop subscribers run on, in a daemon thread started on first use."""
    global _background
    with _background_lock:
        if _background is None:
            _background = asyncio.new_event_loop()
            threading.Thread(
                target=_background.run_forever, name="autotel-events", daemon=True
            ).start()
        return _background


_POLL_SECONDS = 0.005

# So flush() reaches the ones built outside init() too.
_deliveries: WeakSet["_Delivery"] = WeakSet()


class _Delivery:
    """A queue and the subscribers it empties into."""

    def __init__(
        self, subscribers: list[EventSubscriber], queue_size: int, circuit_breaker_threshold: int
    ) -> None:
        self.subscribers = subscribers
        self.queue: queue.Queue[_Tracked] = queue.Queue(maxsize=queue_size)
        self.task: asyncio.Task[None] | None = None
        self._circuit_breakers: dict[EventSubscriber, CircuitBreaker] = {
            subscriber: CircuitBreaker(failure_threshold=circuit_breaker_threshold)
            for subscriber in subscribers
        }
        _deliveries.add(self)

    @property
    def pending(self) -> bool:
        """True while an event is queued or being sent."""
        return self.queue.unfinished_tasks > 0

    def add(self, event: _Tracked) -> None:
        try:
            self.queue.put_nowait(event)
        except queue.Full:
            logger.warning("Event queue full, dropping event")
        # An empty context keeps the caller's span and baggage out of the subscriber's own.
        _background_loop().call_soon_threadsafe(self._ensure_running, context=Context())

    def _ensure_running(self) -> None:
        if self.task is None or self.task.done():
            self.task = asyncio.get_running_loop().create_task(self._drain())

    async def _drain(self) -> None:
        """Send until the queue is empty."""
        while True:
            try:
                event = self.queue.get_nowait()
            except queue.Empty:
                return
            try:
                await self._send(event)
            finally:
                self.queue.task_done()

    async def flush(self) -> None:
        """Wait until every event has been offered to its subscribers."""
        while self.pending:
            await asyncio.sleep(_POLL_SECONDS)

    def flush_sync(self, timeout: float) -> bool:
        """``flush()`` that blocks this thread. False when time ran out."""
        deadline = monotonic() + timeout
        while self.pending:
            if monotonic() > deadline:
                return False
            sleep(_POLL_SECONDS)
        return True

    async def close(self) -> None:
        """Send what is pending, then shut the subscribers down where they ran."""
        await self.flush()
        closing = asyncio.run_coroutine_threadsafe(self._shut_down(), _background_loop())
        await asyncio.wrap_future(closing)

    async def _shut_down(self) -> None:
        for subscriber in self.subscribers:
            try:
                await subscriber.shutdown()
            except Exception as e:
                logger.error(f"Error shutting down subscriber: {e}", exc_info=True)

    def send_sync(self, event: _Tracked) -> None:
        """Send to the subscribers that implement send_sync()."""
        for subscriber in self.subscribers:
            send_sync = getattr(subscriber, "send_sync", None)
            if callable(send_sync):
                with self._offer(event, subscriber) as accepting:
                    if accepting:
                        send_sync(event.name, event.properties)

    async def _send(self, event: _Tracked) -> None:
        for subscriber in self.subscribers:
            if subscriber not in event.offered:
                with self._offer(event, subscriber) as accepting:
                    if accepting:
                        await subscriber.send(event.name, event.properties)

    @contextmanager
    def _offer(self, event: _Tracked, subscriber: EventSubscriber) -> Iterator[bool]:
        """Record the outcome. Yields False while the subscriber's circuit breaker is open."""
        event.offered.append(subscriber)
        breaker = self._circuit_breakers[subscriber]
        if breaker.is_open():
            yield False
            return
        try:
            yield True
            breaker.record_success()
        # A cancelled request counts as a failure, and delivery carries on.
        except (Exception, asyncio.CancelledError) as e:
            breaker.record_failure()
            logger.error(f"Event subscriber failed: {e}", exc_info=True)


def all_deliveries() -> list[_Delivery]:
    return list(_deliveries)


def _after_fork_in_child() -> None:
    """Start with an empty queue and a new thread. The parent sends what it queued."""
    global _background, _background_lock
    _background, _background_lock = None, threading.Lock()
    for delivery in all_deliveries():
        delivery.task = None
        delivery.queue = queue.Queue(maxsize=delivery.queue.maxsize)


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork_in_child)


class Event:
    """
    Event tracking class for product events.

    Sends events to configured subscribers (PostHog, Mixpanel, Amplitude, etc.)
    with automatic enrichment from trace context.

    For OpenTelemetry metrics, use the Metric class from metrics.py.
    """

    def __init__(
        self,
        subscribers: list[EventSubscriber] | None = None,
        *,
        queue_size: int = 1000,
        flush_interval: float = 1.0,  # noqa: ARG002
        circuit_breaker_threshold: int = 5,
    ):
        """
        Initialize event tracking system.

        Args:
            subscribers: Event subscribers. Without any, this is the same pipeline as
                ``track()``: the subscribers and queue ``init()`` set up.
            queue_size: Maximum queue size
            flush_interval: Kept for existing callers. Events go out as you track them.
            circuit_breaker_threshold: Failure threshold for circuit breakers
        """
        self._inherits = subscribers is None
        self._own = _Delivery(subscribers or [], queue_size, circuit_breaker_threshold)

    @property
    def delivery(self) -> _Delivery:
        # Looked up on use, because modules often build an Event() before init() runs.
        from .track import get_event

        configured = get_event() if self._inherits else None
        return configured._own if configured else self._own

    @property
    def subscribers(self) -> list[EventSubscriber]:
        return self.delivery.subscribers

    async def start(self) -> None:
        """Kept for existing callers. Events go out as you track them."""

    async def flush(self) -> None:
        """Wait until every tracked event has been offered to its subscribers."""
        await self.delivery.flush()

    async def shutdown(self) -> None:
        """Send what is pending, then shut the subscribers down."""
        await self.delivery.close()

    def trackEvent(self, event: str, properties: dict[str, Any] | None = None) -> None:
        """
        Track event without blocking.

        The subscribers' ``send()`` runs in the background. In sync code, a
        subscriber's ``send_sync()`` runs now instead.

        Auto-enriches with:
        - trace_id
        - span_id
        - operation.name (from operation context)

        Args:
            event: Event name
            properties: Event properties
        """
        props = dict(properties or {})

        # Auto-enrich with telemetry context
        span = trace.get_current_span()
        if span and span.is_recording():
            span_context = span.get_span_context()
            props.setdefault("trace_id", format(span_context.trace_id, "032x"))
            props.setdefault("span_id", format(span_context.span_id, "016x"))

        # Get operation name from operation context (set by @trace decorator)
        from .operation_context import get_operation_context

        operation_name = get_operation_context()
        if operation_name:
            props["operation.name"] = operation_name
        else:
            # Fallback: Try to get operation name from span
            if span and span.is_recording():
                try:
                    if hasattr(span, "name"):
                        props["operation.name"] = span.name
                except Exception:
                    pass  # Graceful degradation if name not available

        if redact_pii_enabled():
            props = redact_attributes(props)

        item = _Tracked(event, props)
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            self.delivery.send_sync(item)
            if len(item.offered) == len(self.subscribers):
                return
        self.delivery.add(item)
