"""Operation context for auto-capturing operation names in events events."""

import logging
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

from opentelemetry import context as otel_context

logger = logging.getLogger(__name__)

# Internal: ContextVar for operation name
_operation_context: ContextVar[str | None] = ContextVar("operation", default=None)


@contextmanager
def run_in_operation_context(operation_name: str) -> Any:
    """
    Store operation name in async context.

    Automatically captured in events events as 'operation.name'.

    Example:
        >>> with run_in_operation_context("user.create"):
        ...     track("user_created", {"user_id": "123"})
        ...     # Analytics event will include operation.name="user.create"
    """
    token = _operation_context.set(operation_name)
    try:
        yield
    finally:
        _operation_context.reset(token)


def get_operation_context() -> str | None:
    """
    Get current operation name from context.

    Returns:
        Operation name if set, None otherwise

    Example:
        >>> operation = get_operation_context()
        >>> if operation:
        ...     print(f"Current operation: {operation}")
    """
    return _operation_context.get()


def set_operation_context(operation_name: str) -> None:
    """
    Set operation name in context (internal use).

    Used by @trace decorator to auto-set operation context.
    """
    _operation_context.set(operation_name)


_AGENT_NAME = otel_context.create_key("autotel.gen_ai.agent_name")


def current_agent_name(ctx: otel_context.Context | None = None) -> str | None:
    """The name of the innermost agent running in ``ctx``, if it has one."""
    name = otel_context.get_value(_AGENT_NAME, ctx)
    return name if isinstance(name, str) else None


def with_agent_name(
    name: str | None, ctx: otel_context.Context | None = None
) -> otel_context.Context:
    """``ctx`` with the current agent's name set, or cleared for an unnamed agent."""
    return otel_context.set_value(_AGENT_NAME, name, ctx)
