"""The mcp SDK 2.x, traced at its seams, by the MCP semantic conventions."""

from typing import Any

import pytest
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.trace import SpanKind, StatusCode

import autotel.mcp as autotel_mcp
from autotel import init
from autotel.exporters import InMemorySpanExporter
from autotel.mcp import McpInstrumentationConfig
from autotel.processors import SimpleSpanProcessor

mcp = pytest.importorskip("mcp")
pytest.importorskip("mcp.server.mcpserver")


@pytest.fixture
def telemetry(monkeypatch: pytest.MonkeyPatch) -> tuple[InMemorySpanExporter, InMemoryMetricReader]:
    exporter = InMemorySpanExporter()
    reader = InMemoryMetricReader()
    init(service="mcp-sdk", span_processor=SimpleSpanProcessor(exporter), metric_readers=[reader])
    assert autotel_mcp._install_sdk_instrumentation(autotel_mcp.DEFAULT_CONFIG)  # noqa: SLF001
    monkeypatch.setattr(autotel_mcp, "_SDK_CONFIG", autotel_mcp.DEFAULT_CONFIG)
    return exporter, reader


def _server() -> Any:
    from mcp.server.mcpserver import MCPServer

    server = MCPServer("weather")

    @server.tool()
    def get_weather(location: str) -> dict[str, object]:
        return {"location": location, "temperature_f": 72}

    @server.tool()
    def broken() -> str:
        raise ValueError("no forecast")

    @server.prompt()
    def analyze(user_name: str) -> str:
        return f"Summarize the weather for {user_name}."

    @server.resource("file:///weather/seattle.json")
    def seattle() -> str:
        return "{}"

    return server


async def _exercise(server: Any) -> None:
    async with mcp.Client(server) as client:
        await client.call_tool("get_weather", {"location": "Seattle"})
        await client.call_tool("broken", {})
        await client.get_prompt("analyze", {"user_name": "Alice"})
        await client.read_resource("file:///weather/seattle.json")


def _metric(reader: InMemoryMetricReader, name: str) -> list[dict[str, Any]]:
    data = reader.get_metrics_data()
    return [
        dict(point.attributes or {})
        for resource in data.resource_metrics
        for scope in resource.scope_metrics
        for metric in scope.metrics
        if metric.name == name
        for point in metric.data.data_points
    ]


@pytest.mark.asyncio
async def test_each_request_is_a_client_span_parenting_a_server_span(
    telemetry: tuple[InMemorySpanExporter, InMemoryMetricReader],
) -> None:
    exporter, _ = telemetry

    await _exercise(_server())

    spans = exporter.get_finished_spans()
    clients = {s.name: s for s in spans if s.kind is SpanKind.CLIENT}
    servers = {s.name: s for s in spans if s.kind is SpanKind.SERVER}
    names = {"tools/call get_weather", "tools/call broken", "prompts/get analyze", "resources/read"}
    assert names <= set(clients)
    assert set(clients) == set(servers)
    for name, server_span in servers.items():
        assert server_span.parent is not None
        assert server_span.parent.span_id == clients[name].context.span_id
    assert not any(s.name.startswith("MCP send") for s in spans)  # the SDK's own spans are off


@pytest.mark.asyncio
async def test_spans_carry_the_conventions_attributes(
    telemetry: tuple[InMemorySpanExporter, InMemoryMetricReader],
) -> None:
    exporter, _ = telemetry

    await _exercise(_server())

    spans = {(s.kind, s.name): s for s in exporter.get_finished_spans()}
    tool = spans[(SpanKind.SERVER, "tools/call get_weather")].attributes or {}
    assert tool["mcp.method.name"] == "tools/call"
    assert tool["gen_ai.operation.name"] == "execute_tool"
    assert tool["gen_ai.tool.name"] == "get_weather"
    assert tool["mcp.protocol.version"]
    assert "jsonrpc.request.id" in tool
    assert "gen_ai.tool.call.arguments" not in tool  # opt-in
    prompt = spans[(SpanKind.CLIENT, "prompts/get analyze")].attributes or {}
    assert prompt["gen_ai.prompt.name"] == "analyze"
    assert "gen_ai.operation.name" not in prompt
    resource = spans[(SpanKind.CLIENT, "resources/read")].attributes or {}
    assert resource["mcp.resource.uri"] == "file:///weather/seattle.json"


@pytest.mark.asyncio
async def test_a_tool_error_result_is_other_on_both_sides(
    telemetry: tuple[InMemorySpanExporter, InMemoryMetricReader],
) -> None:
    exporter, reader = telemetry

    await _exercise(_server())

    broken = [s for s in exporter.get_finished_spans() if s.name == "tools/call broken"]
    assert len(broken) == 2
    for span in broken:
        assert span.status.status_code is StatusCode.ERROR
        assert (span.attributes or {})["error.type"] == "_OTHER"
    errors = [p for p in _metric(reader, "mcp.client.operation.duration") if "error.type" in p]
    assert errors == [
        {
            "mcp.method.name": "tools/call",
            "gen_ai.operation.name": "execute_tool",
            "gen_ai.tool.name": "broken",
            "mcp.protocol.version": errors[0]["mcp.protocol.version"],
            "error.type": "_OTHER",
        }
    ]


@pytest.mark.asyncio
async def test_operation_and_session_metrics(
    telemetry: tuple[InMemorySpanExporter, InMemoryMetricReader],
) -> None:
    _, reader = telemetry

    await _exercise(_server())

    for name in ("mcp.client.operation.duration", "mcp.server.operation.duration"):
        methods = {p["mcp.method.name"] for p in _metric(reader, name)}
        assert {"tools/call", "prompts/get", "resources/read"} <= methods
        assert not any("jsonrpc.request.id" in p for p in _metric(reader, name))
        assert not any("mcp.resource.uri" in p for p in _metric(reader, name))
    (session,) = _metric(reader, "mcp.client.session.duration")
    assert session["mcp.protocol.version"]


@pytest.mark.asyncio
async def test_content_is_recorded_when_opted_in(
    telemetry: tuple[InMemorySpanExporter, InMemoryMetricReader],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    exporter, _ = telemetry
    monkeypatch.setattr(
        autotel_mcp,
        "_SDK_CONFIG",
        McpInstrumentationConfig(capture_args=True, capture_results=True),
    )

    await _exercise(_server())

    spans = {(s.kind, s.name): s.attributes or {} for s in exporter.get_finished_spans()}
    for kind in (SpanKind.CLIENT, SpanKind.SERVER):
        tool = spans[(kind, "tools/call get_weather")]
        assert tool["gen_ai.tool.call.arguments"] == '{"location": "Seattle"}'
        assert tool["gen_ai.tool.call.result"] == '{"location": "Seattle", "temperature_f": 72}'
        assert spans[(kind, "prompts/get analyze")]["gen_ai.prompt.variables"] == (
            '{"user_name": "Alice"}'
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("inner_still_open", [True, False])
async def test_outer_client_keeps_its_connection_attributes(
    telemetry: tuple[InMemorySpanExporter, InMemoryMetricReader],
    monkeypatch: pytest.MonkeyPatch,
    inner_still_open: bool,
) -> None:
    exporter, _ = telemetry
    outer_server, inner_server = _server(), _server()
    # Label in-process peers to exercise routing without an HTTP listener.
    monkeypatch.setattr(
        autotel_mcp,
        "_connection_attributes",
        lambda server: {"server.address": "outer" if server is outer_server else "inner"},
    )
    async with mcp.Client(outer_server) as outer:
        async with mcp.Client(inner_server):
            if inner_still_open:
                await outer.call_tool("get_weather", {"location": "Seattle"})
        if not inner_still_open:
            await outer.call_tool("get_weather", {"location": "Seattle"})

    (call,) = [
        span
        for span in exporter.get_finished_spans()
        if span.kind is SpanKind.CLIENT and span.name == "tools/call get_weather"
    ]
    assert call.attributes["server.address"] == "outer"
