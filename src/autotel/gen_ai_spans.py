"""Context managers for GenAI agent / tool spans (OTel GenAI conventions)."""

from __future__ import annotations

import json
import time
import warnings
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Any

from opentelemetry import context as otel_context
from opentelemetry import trace as otel_trace
from opentelemetry.trace import SpanKind, StatusCode
from opentelemetry.util.types import AttributeValue

from . import semconv_genai as sc
from .context import TraceContext
from .gen_ai_events import record_tool_call
from .gen_ai_metrics import histogram
from .operation_context import current_agent_name, run_in_operation_context, with_agent_name


def attribute_value(value: AttributeValue) -> AttributeValue:
    """``value`` as a span attribute: primitives and lists of them as they are, else JSON."""
    if isinstance(value, str | bool | int | float):
        return value
    if isinstance(value, list | tuple) and all(
        isinstance(v, str | bool | int | float) for v in value
    ):
        return list(value)
    try:
        return json.dumps(value, default=str)
    except (TypeError, ValueError):
        return str(value)


@contextmanager
def _gen_ai_span(
    operation: str,
    target: str | None,
    attributes: Mapping[str, AttributeValue],
    duration_metric: str,
) -> Iterator[TraceContext]:
    """An INTERNAL span named ``{operation} {target}`` that records its duration metric."""
    attributes = {k: attribute_value(v) for k, v in attributes.items() if v is not None}
    attributes[sc.GEN_AI_OPERATION_NAME] = operation
    name = f"{operation} {target}" if target else operation
    tracer = otel_trace.get_tracer(__name__)
    metric_attributes = {
        k: v for k, v in attributes.items() if k in _METRIC_ATTRIBUTES[duration_metric]
    }
    started = time.perf_counter()
    with (
        run_in_operation_context(name),
        tracer.start_as_current_span(
            name, kind=SpanKind.INTERNAL, attributes=attributes, record_exception=False
        ) as span,
    ):
        try:
            yield TraceContext(span)
        except BaseException as exc:
            error_type = type(exc).__qualname__
            span.set_attribute(sc.ERROR_TYPE, error_type)
            span.record_exception(exc)
            span.set_status(StatusCode.ERROR, str(exc))
            metric_attributes[sc.ERROR_TYPE] = error_type
            raise
        finally:
            histogram(duration_metric).record(time.perf_counter() - started, metric_attributes)


_METRIC_ATTRIBUTES = {
    sc.GEN_AI_INVOKE_AGENT_DURATION: {
        sc.GEN_AI_AGENT_INVOCATION_ROOT,
        sc.GEN_AI_OPERATION_NAME,
        sc.GEN_AI_AGENT_NAME,
        sc.GEN_AI_REQUEST_MODEL,
    },
    sc.GEN_AI_EXECUTE_TOOL_DURATION: {
        sc.GEN_AI_TOOL_NAME,
        sc.GEN_AI_TOOL_TYPE,
        sc.GEN_AI_AGENT_NAME,
    },
}


# Marks an agent invocation in progress in this process, so a nested one isn't the root.
_INVOCATION = otel_context.create_key("autotel.gen_ai.agent_invocation")


def in_agent_invocation(ctx: otel_context.Context | None = None) -> bool:
    """Whether ``ctx`` (default: the current context) is inside an agent invocation."""
    return bool(otel_context.get_value(_INVOCATION, ctx))


def with_agent_invocation(ctx: otel_context.Context | None = None) -> otel_context.Context:
    """``ctx`` marked as inside an agent invocation, for frameworks with their own agent spans."""
    return otel_context.set_value(_INVOCATION, True, ctx)


@contextmanager
def invoke_agent(
    name: str | None = None,
    *,
    agent_name: str | None = None,
    agent_id: str | None = None,
    model: str | None = None,
    conversation_id: str | None = None,
    system: str | None = None,
) -> Iterator[Any]:
    """
    Span for one in-process agent run, named ``invoke_agent {agent_name}``.

    Records ``gen_ai.invoke_agent.duration``. The provider belongs on the
    agent's inference spans, not here: the conventions leave
    ``gen_ai.provider.name`` off in-process agent spans.

    Example:
        >>> from autotel import invoke_agent
        >>> with invoke_agent(agent_name="support", model="gpt-4o") as ctx:
        ...     ...
    """
    if system is not None:
        warnings.warn(
            "invoke_agent(system=...) is ignored: the GenAI conventions record the provider "
            "on inference spans, not on in-process agent spans",
            DeprecationWarning,
            stacklevel=3,
        )
    root = True if not in_agent_invocation() else None  # set only on the outermost
    token = otel_context.attach(with_agent_name(agent_name, with_agent_invocation()))
    try:
        with _gen_ai_span(
            "invoke_agent",
            name or agent_name,
            {
                sc.GEN_AI_AGENT_INVOCATION_ROOT: root,
                sc.GEN_AI_AGENT_NAME: agent_name,
                sc.GEN_AI_AGENT_ID: agent_id,
                sc.GEN_AI_REQUEST_MODEL: model,
                sc.GEN_AI_CONVERSATION_ID: conversation_id,
            },
            sc.GEN_AI_INVOKE_AGENT_DURATION,
        ) as ctx:
            yield ctx
    finally:
        otel_context.detach(token)


@contextmanager
def execute_tool(
    tool_name: str,
    *,
    tool_call_id: str | None = None,
    tool_type: str | None = None,
    description: str | None = None,
    agent_name: str | None = None,
    arguments: AttributeValue = None,
    record_event: bool = False,
) -> Iterator[Any]:
    """
    Span for one tool call, named ``execute_tool {tool_name}``.

    Records ``gen_ai.execute_tool.duration``. ``arguments`` is the opt-in
    ``gen_ai.tool.call.arguments`` attribute, so leave it out for payloads
    that may contain personal data. Set a result with
    ``ctx.set_attribute("gen_ai.tool.call.result", ...)``.

    Example:
        >>> from autotel import execute_tool
        >>> with execute_tool("refund_lookup", tool_type="function") as ctx:
        ...     result = lookup(...)
    """
    with _gen_ai_span(
        "execute_tool",
        tool_name,
        {
            sc.GEN_AI_TOOL_NAME: tool_name,
            sc.GEN_AI_TOOL_CALL_ID: tool_call_id,
            sc.GEN_AI_TOOL_TYPE: tool_type,
            sc.GEN_AI_TOOL_DESCRIPTION: description,
            sc.GEN_AI_AGENT_NAME: agent_name or current_agent_name(),
            sc.GEN_AI_TOOL_CALL_ARGUMENTS: arguments,
        },
        sc.GEN_AI_EXECUTE_TOOL_DURATION,
    ) as ctx:
        if record_event:
            record_tool_call(ctx, tool_name=tool_name, tool_call_id=tool_call_id)
        yield ctx
