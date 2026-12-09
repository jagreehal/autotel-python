"""MCP instrumentation following the OTel MCP semantic conventions.

Spans are named ``{mcp.method.name} {target}``, CLIENT on the sender and SERVER on
the receiver, and each one records ``mcp.client.operation.duration`` or
``mcp.server.operation.duration``. Trace context travels in ``params._meta``
(SEP-414), so the client span is the parent of the server span on any transport.

With the ``mcp`` SDK 2.x, ``enable_mcp_auto_instrumentation`` traces the SDK itself:
every request and notification either side sends, every message a server handles,
and client and server session durations. ``instrument_mcp_client`` / ``instrument_mcp_server``
wrap other clients and servers (older SDKs, fastmcp-style ``register_tool``).

Tool arguments, tool results and prompt variables may hold personal data, so they
are recorded only when ``capture_args`` / ``capture_results`` are set.
"""

from __future__ import annotations

import inspect
import time
from collections.abc import Callable, Iterator, Mapping, MutableMapping
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from functools import partial
from types import MethodType
from typing import TYPE_CHECKING, Any, TypedDict, TypeVar
from urllib.parse import urlsplit

from opentelemetry import context as otel_context
from opentelemetry import trace
from opentelemetry.propagate import extract, inject
from opentelemetry.trace import Link, SpanKind, StatusCode
from opentelemetry.util.types import AttributeValue
from pydantic_core import to_jsonable_python

from . import semconv_genai as sc
from .gen_ai_metrics import histogram
from .gen_ai_spans import attribute_value

if TYPE_CHECKING:
    from types import ModuleType, TracebackType

    from mcp import StdioServerParameters
    from mcp.client import Transport
    from mcp.client.client import Client
    from mcp.server.connection import Connection
    from mcp.server.lowlevel.server import Server
    from mcp.server.mcpserver import MCPServer
    from mcp.shared.dispatcher import CallOptions, Dispatcher

R = TypeVar("R")

TraceAttributes = Mapping[str, str | int | float | bool]

# JSON-RPC codes for a bad request, which are the caller's error rather than the server's.
_CALLER_ERRORS = frozenset({-32700, -32600, -32601, -32602, -32002})
_INVALID_PARAMS = -32602
_RESOURCE_METHODS = frozenset(
    {
        "resources/read",
        "resources/subscribe",
        "resources/unsubscribe",
        "notifications/resources/updated",
    }
)
_SERVER_METRIC_ATTRIBUTES = frozenset(
    {
        sc.MCP_METHOD_NAME,
        sc.MCP_PROTOCOL_VERSION,
        sc.GEN_AI_OPERATION_NAME,
        sc.GEN_AI_TOOL_NAME,
        sc.GEN_AI_PROMPT_NAME,
        sc.ERROR_TYPE,
        sc.RPC_STATUS_CODE,
        sc.NETWORK_TRANSPORT,
        sc.NETWORK_PROTOCOL_NAME,
        sc.NETWORK_PROTOCOL_VERSION,
        sc.JSONRPC_PROTOCOL_VERSION,
    }
)
_CLIENT_METRIC_ATTRIBUTES = _SERVER_METRIC_ATTRIBUTES | {sc.SERVER_ADDRESS, sc.SERVER_PORT}
# The duration metric each side records, and the attributes it carries.
_OPERATION_METRICS = {
    SpanKind.CLIENT: (sc.MCP_CLIENT_OPERATION_DURATION, _CLIENT_METRIC_ATTRIBUTES),
    SpanKind.SERVER: (sc.MCP_SERVER_OPERATION_DURATION, _SERVER_METRIC_ATTRIBUTES),
}
_SESSION_METRIC_ATTRIBUTES = frozenset(
    {
        sc.MCP_PROTOCOL_VERSION,
        sc.NETWORK_PROTOCOL_NAME,
        sc.JSONRPC_PROTOCOL_VERSION,
        sc.ERROR_TYPE,
        sc.SERVER_ADDRESS,
        sc.SERVER_PORT,
    }
)


class McpTraceMeta(TypedDict, total=False):
    """Metadata field for W3C Trace Context propagation."""

    traceparent: str
    tracestate: str
    baggage: str


@dataclass
class McpInstrumentationConfig:
    """Configuration options for MCP instrumentation.

    ``capture_args`` records ``gen_ai.tool.call.arguments`` and
    ``gen_ai.prompt.variables``; ``capture_results`` records
    ``gen_ai.tool.call.result``. Both are opt-in in the conventions.
    """

    capture_args: bool = False
    capture_results: bool = False
    capture_errors: bool = True
    custom_attributes: Callable[[dict[str, Any]], TraceAttributes] | None = None


DEFAULT_CONFIG = McpInstrumentationConfig()


def inject_otel_context_to_meta(ctx: otel_context.Context | None = None) -> McpTraceMeta:
    """
    Inject OpenTelemetry context into an MCP-compatible _meta structure.

    Uses the configured propagators, so ``traceparent``, ``tracestate`` and
    ``baggage`` are written unprefixed as SEP-414 specifies.
    """
    carrier: dict[str, str] = {}
    inject(carrier, context=ctx)
    meta: McpTraceMeta = {}
    if "traceparent" in carrier:
        meta["traceparent"] = carrier["traceparent"]
    if "tracestate" in carrier:
        meta["tracestate"] = carrier["tracestate"]
    if "baggage" in carrier:
        meta["baggage"] = carrier["baggage"]
    return meta


def extract_otel_context_from_meta(meta: Mapping[str, Any] | None = None) -> otel_context.Context:
    """Extract an OpenTelemetry context from an MCP _meta field."""
    if not meta:
        return otel_context.get_current()
    carrier = {k: v for k, v in meta.items() if isinstance(v, str)}
    return extract(carrier, context=otel_context.get_current())


def activate_trace_context(meta: Mapping[str, Any] | None = None) -> otel_context.Context:
    """Extract and return a trace context from _meta for activation."""
    return extract_otel_context_from_meta(meta)


class _CallInfo(TypedDict):
    """What ``custom_attributes`` is told about an operation."""

    type: str
    method: str
    name: AttributeValue
    args: AttributeValue


class _Operation:
    """One MCP request or notification in flight."""

    def __init__(
        self,
        span: trace.Span,
        kind: SpanKind,
        method: str,
        metric_attributes: dict[str, AttributeValue],
        config: McpInstrumentationConfig,
        info: _CallInfo,
    ) -> None:
        self.span = span
        self._kind = kind
        self._method = method
        self._metric_attributes = metric_attributes
        self._config = config
        self._info = info

    def set(self, key: str, value: AttributeValue) -> None:
        self.span.set_attribute(key, value)
        _, allowed = _OPERATION_METRICS[self._kind]
        if key in allowed:
            self._metric_attributes[key] = value

    def finish(self, result: R) -> R:
        """Record what the peer answered: a tool error, and the result when opted in."""
        if self._method == "tools/call":
            is_error = (
                result.get("isError")
                if isinstance(result, Mapping)
                else getattr(result, "is_error", getattr(result, "isError", False))
            )
            if is_error is True:
                self.set(sc.ERROR_TYPE, "_OTHER")
                self.span.set_status(StatusCode.ERROR)
            if self._config.capture_results:
                self._capture(result)
        if self._config.custom_attributes:
            _set_all(self.span, self._config.custom_attributes({**self._info, "result": result}))
        return result

    def _capture(self, result: R) -> None:
        try:
            data = to_jsonable_python(
                result, by_alias=True, exclude_none=True, serialize_unknown=True
            )
        except ValueError:  # circular, or bytes that aren't text
            data = str(result)
        payload = _tool_payload(data)
        if payload is not None:
            self.span.set_attribute(sc.GEN_AI_TOOL_CALL_RESULT, attribute_value(payload))

    def fail(self, exc: BaseException) -> None:
        code, message = _jsonrpc_error(exc)
        if code is not None:
            self.set(sc.RPC_STATUS_CODE, str(code))
            caller_error = self._kind is SpanKind.SERVER and code in _CALLER_ERRORS
            if not caller_error:
                self.set(sc.ERROR_TYPE, str(code))
                self.span.set_status(StatusCode.ERROR, message)
            return
        if _is_validation_error(exc):
            self.set(sc.RPC_STATUS_CODE, str(_INVALID_PARAMS))
            if self._kind is SpanKind.CLIENT:
                self.set(sc.ERROR_TYPE, type(exc).__qualname__)
                self.span.set_status(StatusCode.ERROR, "Invalid request parameters")
            return
        self.set(sc.ERROR_TYPE, type(exc).__qualname__)
        if self._config.capture_errors:
            self.span.record_exception(exc)
        self.span.set_status(StatusCode.ERROR, str(exc))


@contextmanager
def _mcp_operation(
    kind: SpanKind,
    method: str,
    params: Mapping[str, AttributeValue] | None,
    config: McpInstrumentationConfig,
    *,
    attributes: Mapping[str, AttributeValue] | None = None,
    parent: otel_context.Context | None = None,
) -> Iterator[_Operation]:
    params = params or {}
    target = params.get("name")
    metric, allowed = _OPERATION_METRICS[kind]
    span_attributes = _request_attributes(method, params, attributes or {})
    metric_attributes = {k: v for k, v in span_attributes.items() if k in allowed}
    if config.capture_args:
        span_attributes.update(_content_attributes(method, params.get("arguments")))

    info = _call_info(kind, method, params)
    tracer = trace.get_tracer(__name__)
    started = time.perf_counter()
    with tracer.start_as_current_span(
        f"{method} {target}" if target else method,
        context=parent,
        kind=kind,
        attributes=span_attributes,
        links=_ambient_links(parent),
        record_exception=False,
        set_status_on_exception=False,
    ) as span:
        operation = _Operation(span, kind, method, metric_attributes, config, info)
        if config.custom_attributes:
            _set_all(span, config.custom_attributes({**info}))
        try:
            yield operation
        except BaseException as exc:
            operation.fail(exc)
            raise
        finally:
            histogram(metric).record(time.perf_counter() - started, metric_attributes)


def _call_info(kind: SpanKind, method: str, params: Mapping[str, AttributeValue]) -> _CallInfo:
    return {
        "type": "client" if kind is SpanKind.CLIENT else _server_kind(method),
        "method": method,
        "name": params.get("name") or params.get("uri"),
        "args": params.get("arguments"),
    }


def _request_attributes(
    method: str, params: Mapping[str, AttributeValue], connection: Mapping[str, AttributeValue]
) -> dict[str, AttributeValue]:
    """What the conventions record about a request and its connection, short of its content."""
    attributes: dict[str, AttributeValue] = {sc.MCP_METHOD_NAME: method}
    name = params.get("name")
    if method == "tools/call":
        attributes[sc.GEN_AI_OPERATION_NAME] = "execute_tool"
        if name is not None:
            attributes[sc.GEN_AI_TOOL_NAME] = name
    elif method == "prompts/get" and name is not None:
        attributes[sc.GEN_AI_PROMPT_NAME] = name
    if method in _RESOURCE_METHODS and params.get("uri") is not None:
        attributes[sc.MCP_RESOURCE_URI] = str(params["uri"])
    attributes.update({k: v for k, v in connection.items() if v is not None})
    return attributes


def _content_attributes(method: str, arguments: AttributeValue) -> dict[str, AttributeValue]:
    """The opt-in content of a request: tool arguments or prompt variables."""
    if method == "tools/call" and arguments is not None:
        return {sc.GEN_AI_TOOL_CALL_ARGUMENTS: attribute_value(arguments)}
    if method == "prompts/get" and arguments:
        return {sc.GEN_AI_PROMPT_VARIABLES: attribute_value(arguments)}
    return {}


def _ambient_links(parent: otel_context.Context | None) -> list[Link] | None:
    """A server span's parent is the client's context from _meta; the ambient
    context (a transport span, say) becomes a link."""
    ambient = trace.get_current_span().get_span_context()
    return [Link(ambient)] if parent is not None and ambient.is_valid else None


def _server_kind(method: str) -> str:
    return {"tools/call": "tool", "prompts/get": "prompt", "resources/read": "resource"}.get(
        method, method
    )


def _tool_payload(data: AttributeValue) -> AttributeValue:
    """What a tool answered: an MCP result's content, or a bare handler return value whole."""
    if not isinstance(data, Mapping) or not data.keys() & {
        "content",
        "structuredContent",
        "isError",
    }:
        return data
    # fastmcp's client result is a dataclass, so its fields are snake_case.
    for key in ("structuredContent", "structured_content", "content"):
        if data.get(key) is not None:
            return data[key]
    return None


def _jsonrpc_error(exc: BaseException) -> tuple[int | None, str]:
    """The JSON-RPC error code and message of an MCP error (``MCPError`` / ``McpError``)."""
    error = getattr(exc, "error", None)
    code = getattr(error, "code", None)
    if isinstance(code, int) and not isinstance(code, bool):
        return code, str(getattr(error, "message", exc))
    return None, str(exc)


def _is_validation_error(exc: BaseException) -> bool:
    return type(exc).__name__ == "ValidationError" and type(exc).__module__.startswith("pydantic")


def _set_all(span: trace.Span, attributes: Mapping[str, AttributeValue]) -> None:
    for key, value in attributes.items():
        if value is not None:
            span.set_attribute(key, value)


# Where a client's dispatcher keeps its connection attributes: set when a
# ``mcp.Client`` connects, read by every request it sends.
_CONNECTION_ATTR = "__autotel_mcp_connection__"
_SDK_INSTALLED = False
# What the SDK seams capture; enable_mcp_auto_instrumentation sets it.
_SDK_CONFIG = DEFAULT_CONFIG


class McpServerMiddleware:
    """``mcp`` SDK server middleware that traces each inbound message by the conventions.

    ``enable_mcp_auto_instrumentation`` puts it in place of the SDK's own
    ``OpenTelemetryMiddleware`` on every ``mcp.server.lowlevel.Server``.
    """

    def __init__(self, config: McpInstrumentationConfig | None = None) -> None:
        self.config = config

    async def __call__(self, ctx: Any, call_next: Callable[[Any], Any]) -> Any:
        attributes: dict[str, AttributeValue] = {sc.MCP_PROTOCOL_VERSION: ctx.protocol_version}
        if ctx.request_id is not None:
            attributes[sc.JSONRPC_REQUEST_ID] = str(ctx.request_id)
        request = getattr(ctx, "request", None)
        if request is not None:  # Streamable HTTP
            attributes[sc.NETWORK_TRANSPORT] = "tcp"
            attributes[sc.NETWORK_PROTOCOL_NAME] = "http"
            http_version = request.scope.get("http_version")
            if http_version:
                attributes[sc.NETWORK_PROTOCOL_VERSION] = str(http_version)
            attributes[sc.MCP_SESSION_ID] = request.headers.get("mcp-session-id")
            if request.client:
                attributes[sc.CLIENT_ADDRESS] = request.client.host
                attributes[sc.CLIENT_PORT] = request.client.port

        parent = _sdk_extract(ctx.meta)
        with _mcp_operation(
            SpanKind.SERVER,
            ctx.method,
            ctx.params,
            self.config or _SDK_CONFIG,
            attributes=attributes,
            parent=parent,
        ) as operation:
            return operation.finish(await call_next(ctx))


def _sdk_extract(meta: Mapping[str, AttributeValue] | None) -> otel_context.Context | None:
    from mcp.shared._otel import extract_trace_context

    return extract_trace_context(meta)


def _install_sdk_instrumentation(config: McpInstrumentationConfig) -> bool:
    """Trace the ``mcp`` SDK 2.x at its seams. False when that SDK isn't installed."""
    global _SDK_INSTALLED, _SDK_CONFIG
    _SDK_CONFIG = config
    if _SDK_INSTALLED:
        return True
    try:
        import mcp.server.runner as runner
        import mcp.shared._otel as sdk_otel
        from mcp.client.client import Client
        from mcp.server._otel import OpenTelemetryMiddleware
        from mcp.server.lowlevel.server import Server
        from mcp.shared.direct_dispatcher import DirectDispatcher
        from mcp.shared.jsonrpc_dispatcher import JSONRPCDispatcher
    except ImportError:
        return False

    # autotel's spans replace the SDK's; the SDK still injects context.
    sdk_otel._tracer = trace.NoOpTracer()

    for dispatcher in (JSONRPCDispatcher, DirectDispatcher):
        _trace_dispatcher(dispatcher)

    _trace_server(Server, OpenTelemetryMiddleware)
    _trace_server_sessions(runner)
    _trace_client_sessions(Client)

    _SDK_INSTALLED = True
    return True


def _trace_server(server: type[Server[Any]], sdk_middleware: type) -> None:
    """Put autotel's middleware in place of the SDK's on every server made from now on."""
    server_init = server.__init__

    def traced_server_init(self: Server[Any], *args: Any, **kwargs: Any) -> None:
        server_init(self, *args, **kwargs)
        self.middleware[:] = [
            McpServerMiddleware() if isinstance(m, sdk_middleware) else m for m in self.middleware
        ]

    server.__init__ = traced_server_init  # type: ignore[method-assign]


def _trace_server_sessions(runner: ModuleType) -> None:
    """Record ``mcp.server.session.duration`` for stateful sessions."""
    serve_connection = runner.serve_connection

    async def traced_serve_connection(
        server: Server[Any], dispatcher: Dispatcher[Any], *, connection: Connection, **kwargs: Any
    ) -> None:
        started = time.perf_counter()
        attributes: dict[str, AttributeValue] = {sc.NETWORK_PROTOCOL_NAME: "http"}
        try:
            await serve_connection(server, dispatcher, connection=connection, **kwargs)
        except Exception as exc:
            attributes[sc.ERROR_TYPE] = type(exc).__qualname__
            raise
        finally:
            if connection.session_id is not None and connection.initialized.is_set():
                attributes[sc.MCP_PROTOCOL_VERSION] = connection.protocol_version
                histogram(sc.MCP_SERVER_SESSION_DURATION).record(
                    time.perf_counter() - started, attributes
                )

    runner.serve_connection = traced_serve_connection  # type: ignore[attr-defined]


def _trace_client_sessions(client: type[Client]) -> None:
    """Label each client's dispatcher, and record ``mcp.client.session.duration``."""
    client_enter = client.__aenter__
    client_exit = client.__aexit__
    sessions: dict[int, tuple[float, dict[str, AttributeValue]]] = {}

    async def traced_client_enter(self: Client) -> Client:
        started = time.perf_counter()
        entered = await client_enter(self)
        connection = _connection_attributes(self.server)
        with suppress(Exception):  # reading the version needs a live session
            connection[sc.MCP_PROTOCOL_VERSION] = self.protocol_version
            # On the dispatcher, not the task: one task can use several clients.
            setattr(self.session._dispatcher, _CONNECTION_ATTR, connection)
        sessions[id(self)] = (started, connection)
        return entered

    async def traced_client_exit(
        self: Client,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        started, connection = sessions.pop(id(self), (None, {}))
        try:
            await client_exit(self, exc_type, exc, tb)
        finally:
            if started is not None:
                attributes = {
                    k: v for k, v in connection.items() if k in _SESSION_METRIC_ATTRIBUTES
                }
                if exc_type is not None:
                    attributes[sc.ERROR_TYPE] = exc_type.__qualname__
                histogram(sc.MCP_CLIENT_SESSION_DURATION).record(
                    time.perf_counter() - started, attributes
                )

    client.__aenter__ = traced_client_enter  # type: ignore[method-assign]
    client.__aexit__ = traced_client_exit  # type: ignore[method-assign,assignment]


def _trace_dispatcher(dispatcher: type[Dispatcher[Any]]) -> None:
    """Trace what a ``mcp`` SDK dispatcher sends: requests and notifications, either side."""
    send_raw_request = dispatcher.send_raw_request
    notify = dispatcher.notify

    async def traced_send_raw_request(
        self: Dispatcher[Any],
        method: str,
        params: Mapping[str, AttributeValue] | None,
        opts: CallOptions | None = None,
        **kwargs: Any,
    ) -> Mapping[str, AttributeValue]:
        attributes = dict(getattr(self, _CONNECTION_ATTR, {}))
        if hasattr(self, "_allocate_id"):  # JSON-RPC: choose the id, so the span can carry it
            opts = {**(opts or {})}
            if opts.get("request_id") is None:
                opts["request_id"] = self._allocate_id()
            attributes[sc.JSONRPC_REQUEST_ID] = str(opts["request_id"])
        with _mcp_operation(
            SpanKind.CLIENT, method, params, _SDK_CONFIG, attributes=attributes
        ) as operation:
            return operation.finish(
                await send_raw_request(self, method, _with_trace_meta(params), opts, **kwargs)
            )

    async def traced_notify(
        self: Dispatcher[Any],
        method: str,
        params: Mapping[str, AttributeValue] | None,
        opts: CallOptions | None = None,
        **kwargs: Any,
    ) -> None:
        with _mcp_operation(
            SpanKind.CLIENT,
            method,
            params,
            _SDK_CONFIG,
            attributes=getattr(self, _CONNECTION_ATTR, None),
        ):
            await notify(self, method, _with_trace_meta(params), opts, **kwargs)

    dispatcher.send_raw_request = traced_send_raw_request  # type: ignore[method-assign,assignment]
    dispatcher.notify = traced_notify  # type: ignore[method-assign,assignment]


def _with_trace_meta(params: Mapping[str, AttributeValue] | None) -> dict[str, AttributeValue]:
    """``params`` with the current trace context in ``_meta`` (SEP-414)."""
    params = dict(params or {})
    params["_meta"] = _merge_meta(params.get("_meta"), inject_otel_context_to_meta())
    return params


def _connection_attributes(
    server: Server[Any] | MCPServer | Transport | StdioServerParameters | str,
) -> dict[str, AttributeValue]:
    """Transport attributes for what a ``mcp.Client`` connects to."""
    if isinstance(server, str):  # a Streamable HTTP URL
        url = urlsplit(server)
        port = url.port or (443 if url.scheme == "https" else 80)
        return {
            sc.SERVER_ADDRESS: url.hostname,
            sc.SERVER_PORT: port,
            sc.NETWORK_TRANSPORT: "tcp",
            sc.NETWORK_PROTOCOL_NAME: "http",
        }
    if type(server).__name__ == "StdioServerParameters":
        return {sc.NETWORK_TRANSPORT: "pipe"}
    return {}


_CLIENT_METHODS = {
    "call_tool": "tools/call",
    "read_resource": "resources/read",
    "get_prompt": "prompts/get",
}
_SERVER_METHODS = {"tool": "tools/call", "resource": "resources/read", "prompt": "prompts/get"}


def instrument_mcp_client(
    client: Any,
    config: McpInstrumentationConfig | None = None,
) -> Any:
    """
    Instrument an MCP client to trace outbound calls and inject context.

    Supports both camelCase and snake_case method names:
    - call_tool / callTool
    - read_resource / readResource
    - get_prompt / getPrompt

    A ``mcp`` SDK 2.x client is already traced by ``enable_mcp_auto_instrumentation``
    and is returned unchanged once that is on.
    """
    if _SDK_INSTALLED and type(client).__module__.startswith("mcp."):
        return client
    cfg = config or DEFAULT_CONFIG

    _wrap_client_method(client, ("call_tool", "callTool"), "call_tool", cfg, allow_string_name=True)
    _wrap_client_method(client, ("read_resource", "readResource"), "read_resource", cfg)
    _wrap_client_method(client, ("get_prompt", "getPrompt"), "get_prompt", cfg)

    client.__autotel_mcp_client__ = True
    return client


def instrument_mcp_server(
    server: Any,
    config: McpInstrumentationConfig | None = None,
) -> Any:
    """
    Instrument an MCP server to trace incoming requests and extract context.

    Supports both camelCase and snake_case registration methods:
    - register_tool / registerTool
    - register_resource / registerResource
    - register_prompt / registerPrompt
    """
    if _SDK_INSTALLED and type(server).__module__.startswith("mcp."):
        return server
    cfg = config or DEFAULT_CONFIG

    _wrap_server_registration(server, ("register_tool", "registerTool"), "tool", cfg)
    _wrap_server_registration(server, ("register_resource", "registerResource"), "resource", cfg)
    _wrap_server_registration(server, ("register_prompt", "registerPrompt"), "prompt", cfg)

    server.__autotel_mcp_server__ = True
    return server


def enable_mcp_auto_instrumentation(
    logger: Any | None = None, config: McpInstrumentationConfig | None = None
) -> None:
    """
    Instrument MCP clients and servers made from now on.

    With the ``mcp`` SDK 2.x this traces the SDK itself (see the module
    docstring). Otherwise, if popular MCP packages are installed, their
    Client/Server classes are patched so new instances are wrapped. Both are
    transport-agnostic (stdio, Streamable HTTP, SSE).
    """
    global _MCP_PATCHED
    if _MCP_PATCHED:
        return

    _MCP_PATCHED = True
    cfg = config or DEFAULT_CONFIG

    try:
        if _install_sdk_instrumentation(cfg):
            return

        import importlib

        modules: list[Any] = []
        for name in (
            "mcp",
            "mcp.server",
            "mcp.client",
            # fastmcp / agents.mcp (used by fastmcp-distributed-tracing examples)
            "agents.mcp",
            "fastmcp",
            "fastmcp.client",
            "fastmcp.server",
        ):
            try:
                modules.append(importlib.import_module(name))
            except Exception:  # noqa: BLE001 - optional packages
                continue

        for module in modules:
            _patch_mcp_class(
                module,
                ("Client", "MCPClient"),
                lambda client: instrument_mcp_client(client, cfg),
            )
            _patch_mcp_class(
                module,
                ("Server", "MCPServer", "MCPServerStdio"),
                lambda server: instrument_mcp_server(server, cfg),
            )
    except Exception as exc:  # pragma: no cover - defensive guardrail
        if logger and hasattr(logger, "warning"):
            logger.warning(
                "autotel: failed to enable MCP auto-instrumentation",
                exc_info=exc,
            )


# Internal state
_MCP_PATCHED = False


def _patch_mcp_class(
    module: Any, names: tuple[str, ...], instrumenter: Callable[[Any], Any]
) -> None:
    """Patch MCP classes to instrument instances after construction."""
    for name in names:
        cls = getattr(module, name, None)
        if cls is None or not inspect.isclass(cls):
            continue

        target: Any = cls

        if getattr(target, "__autotel_mcp_patched__", False):
            continue

        original_init = target.__init__

        def patched_init(
            self: Any,
            *args: Any,
            __original_init: Callable[..., Any] = original_init,
            **kwargs: Any,
        ) -> None:
            __original_init(self, *args, **kwargs)
            instrumenter(self)

        patched_init.__signature__ = getattr(original_init, "__signature__", None)  # type: ignore[attr-defined]
        target.__init__ = patched_init
        target.__autotel_mcp_patched__ = True


def _wrap_client_method(
    client: Any,
    names: tuple[str, ...],
    operation: str,
    config: McpInstrumentationConfig,
    *,
    allow_string_name: bool = False,
) -> None:
    """Wrap a client method if it exists."""
    for name in names:
        original = getattr(client, name, None)
        if original is None or not callable(original):
            continue

        if getattr(original, "__autotel_mcp_wrapped__", False):
            return

        is_async = inspect.iscoroutinefunction(original)
        wrapped = _make_client_wrapper(original, operation, config, allow_string_name, is_async)
        wrapped.__autotel_mcp_wrapped__ = True  # type: ignore[attr-defined]

        setattr(client, name, MethodType(wrapped, client))
        return


def _make_client_wrapper(
    original: Callable[..., Any],
    operation: str,
    config: McpInstrumentationConfig,
    allow_string_name: bool,
    is_async: bool,
) -> Callable[..., Any]:
    """Create a client wrapper preserving sync/async behaviour."""
    meta_kwarg = _meta_kwarg_name(original)
    method = _CLIENT_METHODS[operation]

    @contextmanager
    def traced(call: partial[R]) -> Iterator[tuple[_Operation, partial[R]]]:
        name, arguments = _client_target(call, allow_string_name)
        key = "uri" if method == "resources/read" else "name"
        params = {key: name, "arguments": arguments}
        with _mcp_operation(SpanKind.CLIENT, method, params, config) as op:
            # Inject inside the client span, so it is the server span's parent.
            meta = inject_otel_context_to_meta()
            yield op, _with_meta(call, meta, allow_string_name, meta_kwarg)

    async def async_wrapper(_self: Any, *args: Any, **kwargs: Any) -> Any:
        with traced(partial(original, *args, **kwargs)) as (op, call):
            return op.finish(await call())

    def sync_wrapper(_self: Any, *args: Any, **kwargs: Any) -> Any:
        with traced(partial(original, *args, **kwargs)) as (op, call):
            return op.finish(call())

    return async_wrapper if is_async else sync_wrapper


def _meta_kwarg_name(method: Callable[..., Any]) -> str | None:
    """Return the keyword that carries request ``_meta`` for ``method``, if any.

    mcp>=2 (protocol 2026-07-28) takes ``meta=`` and serializes it to ``params._meta``,
    adding W3C trace context itself (SEP-414). Older clients took ``_meta=``.
    """
    try:
        params = inspect.signature(method).parameters
    except (TypeError, ValueError):
        return "_meta"
    if "meta" in params:
        return "meta"
    if "_meta" in params or any(p.kind is p.VAR_KEYWORD for p in params.values()):
        return "_meta"
    return None


# A client takes its request as one params mapping, or as a name (or uri) and arguments.


def _client_target(call: partial[R], allow_string_name: bool) -> tuple[str | None, AttributeValue]:
    """The tool/prompt name (or resource uri) and arguments of a client call."""
    params = {**_positional_params(call, allow_string_name), **call.keywords}
    names = (params.get("name"), params.get("uri"))
    return next((n for n in names if isinstance(n, str)), None), params.get("arguments")


def _positional_params(call: partial[R], allow_string_name: bool) -> Mapping[str, AttributeValue]:
    if not call.args:
        return {}
    first, *rest = call.args
    if isinstance(first, Mapping):
        return first
    if not isinstance(first, str):
        return {}
    if allow_string_name and rest and isinstance(rest[0], Mapping):
        return {"name": first, "arguments": rest[0]}
    return {"name": first}


def _with_meta(
    call: partial[R], meta: McpTraceMeta, allow_string_name: bool, meta_kwarg: str | None
) -> partial[R]:
    """``call`` with ``meta`` merged into its request ``_meta``."""
    args, kwargs = list(call.args), dict(call.keywords)
    index = _meta_index(call, allow_string_name, meta_kwarg)
    if index is not None:
        args[index] = {**args[index], "_meta": _merge_meta(args[index].get("_meta"), meta)}
    elif meta_kwarg:
        kwargs[meta_kwarg] = _merge_meta(kwargs.get(meta_kwarg), meta)
    return partial(call.func, *args, **kwargs)


def _meta_index(call: partial[R], allow_string_name: bool, meta_kwarg: str | None) -> int | None:
    """The positional argument that carries ``_meta``, if one does."""
    args = call.args
    if args and isinstance(args[0], MutableMapping):
        return 0
    # A ``meta`` parameter carries request meta, so tool arguments stay as the caller sent them.
    if not allow_string_name or meta_kwarg == "meta" or len(args) < 2:
        return None
    return 1 if isinstance(args[0], str) and isinstance(args[1], MutableMapping) else None


def _wrap_server_registration(
    server: Any,
    names: tuple[str, ...],
    kind: str,
    config: McpInstrumentationConfig,
) -> None:
    """Wrap MCP server registration methods."""
    for name in names:
        original = getattr(server, name, None)
        if original is None or not callable(original):
            continue

        if getattr(original, "__autotel_mcp_wrapped__", False):
            return

        is_async = inspect.iscoroutinefunction(original)
        wrapped = _make_server_registration_wrapper(original, kind, config, is_async)
        wrapped.__autotel_mcp_wrapped__ = True  # type: ignore[attr-defined]

        setattr(server, name, MethodType(wrapped, server))
        return


def _make_server_registration_wrapper(
    original: Callable[..., Any],
    kind: str,
    config: McpInstrumentationConfig,
    is_async: bool,
) -> Callable[..., Any]:
    """Wrap register_* calls to wrap handlers with tracing."""

    async def async_registration(_self: Any, *args: Any, **kwargs: Any) -> Any:
        wrapped_args, wrapped_kwargs = _wrap_handler_in_registration(kind, args, kwargs, config)
        return await original(*wrapped_args, **wrapped_kwargs)

    def sync_registration(_self: Any, *args: Any, **kwargs: Any) -> Any:
        wrapped_args, wrapped_kwargs = _wrap_handler_in_registration(kind, args, kwargs, config)
        return original(*wrapped_args, **wrapped_kwargs)

    return async_registration if is_async else sync_registration


def _wrap_handler_in_registration(
    kind: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    config: McpInstrumentationConfig,
) -> tuple[list[Any], dict[str, Any]]:
    args_list = list(args)
    kwargs_copy = dict(kwargs)

    name = _infer_registration_name(args_list, kwargs_copy)
    handler, handler_index, handler_key = _find_handler(args_list, kwargs_copy)

    if handler is None:
        return args_list, kwargs_copy

    wrapped_handler = _wrap_handler(kind, name, handler, config)

    if handler_index is not None:
        args_list[handler_index] = wrapped_handler
    elif handler_key:
        kwargs_copy[handler_key] = wrapped_handler

    return args_list, kwargs_copy


def _wrap_handler(
    kind: str,
    name: str,
    handler: Callable[..., Any],
    config: McpInstrumentationConfig,
) -> Callable[..., Any]:
    """Wrap tool/resource/prompt handlers to extract context and trace execution."""
    method = _SERVER_METHODS[kind]

    @contextmanager
    def traced(*args: Any, **kwargs: Any) -> Iterator[_Operation]:
        meta = _extract_meta(args, kwargs)
        parent = extract_otel_context_from_meta(meta) if meta else None
        arguments = args[0] if args and isinstance(args[0], Mapping) else None
        key = "uri" if method == "resources/read" else "name"
        with _mcp_operation(
            SpanKind.SERVER, method, {key: name, "arguments": arguments}, config, parent=parent
        ) as op:
            yield op

    async def async_handler(*args: Any, **kwargs: Any) -> Any:
        with traced(*args, **kwargs) as op:
            return op.finish(await handler(*args, **kwargs))

    def sync_handler(*args: Any, **kwargs: Any) -> Any:
        with traced(*args, **kwargs) as op:
            return op.finish(handler(*args, **kwargs))

    return async_handler if inspect.iscoroutinefunction(handler) else sync_handler


def _extract_meta(args: tuple[Any, ...], kwargs: dict[str, Any]) -> Mapping[str, Any] | None:
    """Find a _meta mapping in args/kwargs."""
    meta = kwargs.get("_meta")
    if isinstance(meta, Mapping):
        return meta

    for arg in reversed(args):
        if isinstance(arg, Mapping) and isinstance(arg.get("_meta"), Mapping):
            return dict(arg["_meta"])
    return None


def _find_handler(
    args: list[Any],
    kwargs: dict[str, Any],
) -> tuple[Callable[..., Any] | None, int | None, str | None]:
    """Locate a handler callable in args or kwargs."""
    for key in ("handler", "read_callback", "callback"):
        candidate = kwargs.get(key)
        if callable(candidate):
            return candidate, None, key

    for index in range(len(args) - 1, -1, -1):
        if callable(args[index]):
            return args[index], index, None

    return None, None, None


def _infer_registration_name(args: list[Any], kwargs: dict[str, Any]) -> str:
    """Infer a tool/resource/prompt name from registration arguments."""
    name = kwargs.get("name")
    if isinstance(name, str):
        return name

    if args and isinstance(args[0], str):
        return args[0]

    for key in ("uri", "resource", "prompt"):
        candidate = kwargs.get(key)
        if isinstance(candidate, str):
            return candidate

    return "unknown"


def _merge_meta(existing: Any, meta: Mapping[str, Any]) -> dict[str, Any]:
    """Merge existing _meta with injected trace context."""
    base: dict[str, Any] = dict(existing) if isinstance(existing, Mapping) else {}
    base.update(meta)
    return base
