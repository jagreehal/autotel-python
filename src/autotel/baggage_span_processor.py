"""
Processors that copy baggage entries to span and log attributes.

This makes baggage visible in trace UIs without manual attribute setting.
Enabled via init(baggage=True) or init(baggage='custom-prefix')

Third-party notices are in NOTICE.
"""

from collections.abc import Mapping
from typing import Any

from opentelemetry import context
from opentelemetry.baggage import propagation
from opentelemetry.sdk.trace import Span, SpanProcessor
from opentelemetry.util.types import AnyValue

from ._otel_logs import LogRecordProcessor, ReadWriteLogRecord
from .constants import AUTOTEL_DEBUG_BAGGAGE_KEY

# Baggage can come from a caller's headers and lands on every span, so keep it small.
MAX_BAGGAGE_VALUE_LENGTH = 1000

# autotel works out token totals, costs and sampling from these names. Callers can set
# the ones that identify them or ask for a debug trace.
_RESERVED = ("gen_ai.", "autotel.")
_CALLERS = frozenset({"gen_ai.agent.name", "gen_ai.conversation.id", AUTOTEL_DEBUG_BAGGAGE_KEY})


def baggage_attributes(
    parent_context: context.Context | None, existing: Mapping[str, AnyValue], prefix: str
) -> dict[str, str]:
    """The baggage as attributes for a record that already has ``existing``.

    A caller's baggage never overwrites what the record says about itself: the
    clashing entry goes under ``baggage_conflict.``. So does one with a name that
    autotel works from, which is often recorded later.
    """
    found: dict[str, str] = {}
    for name, value in propagation.get_all(parent_context).items():
        key, text = f"{prefix}{name}", str(value)[:MAX_BAGGAGE_VALUE_LENGTH]
        reserved = key.startswith(_RESERVED) and key not in _CALLERS
        if reserved or existing.get(key, text) != text:
            key = f"baggage_conflict.{key}"
        found[key] = text
    return found


class BaggageSpanProcessor(SpanProcessor):
    """
    Span processor that automatically copies baggage entries to span attributes.

    This makes baggage visible in trace UIs (Jaeger, Grafana, DataDog, etc.)
    without manually calling ctx.set_attribute() for each baggage entry.

    Example:
        Enable in init()
        ```python
        init(
            service='my-app',
            baggage=True  # Uses default 'baggage.' prefix
        )

        # Now baggage automatically appears as span attributes
        with with_baggage({'tenant.id': 't1', 'user.id': 'u1'}):
            # Span has baggage.tenant.id and baggage.user.id attributes!
            pass
        ```

    Example:
        Custom prefix
        ```python
        init(
            service='my-app',
            baggage='ctx'  # Uses 'ctx.' prefix
        )
        # Creates attributes: ctx.tenant.id, ctx.user.id
        ```
    """

    def __init__(self, prefix: str = "baggage.") -> None:
        """
        Initialize the baggage span processor.

        Args:
            prefix: Prefix for baggage attributes (default: 'baggage.')
        """
        self._prefix = prefix

    def on_start(self, span: Span, parent_context: context.Context | None = None) -> None:
        """Copy baggage entries to span attributes when span starts."""
        span.set_attributes(baggage_attributes(parent_context, span.attributes or {}, self._prefix))

    def on_end(self, span: Any) -> None:
        """No-op when span ends."""
        pass

    def shutdown(self) -> None:
        """No-op shutdown."""
        pass

    def force_flush(self, _timeout_millis: int = 30000) -> bool:
        """No-op force flush."""
        return True


class BaggageLogProcessor(LogRecordProcessor):
    """Copies baggage entries to log attributes. Register it before the exporting processor."""

    def __init__(self, prefix: str = "baggage.") -> None:
        self._prefix = prefix

    def on_emit(self, log_record: ReadWriteLogRecord) -> None:
        record = log_record.log_record
        existing = record.attributes or {}
        added = baggage_attributes(record.context, existing, self._prefix)
        if added:
            record.attributes = {**existing, **added}

    def shutdown(self, timeout_millis: float = 30000, **_kwargs: Any) -> None:
        """No-op. OpenTelemetry 1.46 passes ``timeout_millis``; 1.45 passes nothing."""

    def force_flush(self, timeout_millis: int = 30000) -> bool:  # noqa: ARG002
        """No-op force flush."""
        return True
