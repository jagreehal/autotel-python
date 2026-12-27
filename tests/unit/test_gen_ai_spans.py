"""GenAI invoke_agent / execute_tool spans follow the GenAI semantic conventions."""

import pytest
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.trace import SpanKind, StatusCode

from autotel import GenAiMetrics, execute_tool, init, invoke_agent, trace_llm
from autotel.exporters import InMemorySpanExporter
from autotel.processors import SimpleSpanProcessor


def _setup() -> tuple[InMemorySpanExporter, InMemoryMetricReader]:
    exporter = InMemorySpanExporter()
    reader = InMemoryMetricReader()
    init(service="test", span_processor=SimpleSpanProcessor(exporter), metric_readers=[reader])
    return exporter, reader


def _points(reader: InMemoryMetricReader, name: str) -> list[dict[str, object]]:
    data = reader.get_metrics_data()
    return [
        dict(point.attributes or {})
        for resource in data.resource_metrics
        for scope in resource.scope_metrics
        for metric in scope.metrics
        if metric.name == name
        for point in metric.data.data_points
    ]


def test_invoke_agent_is_an_internal_span_named_for_the_agent() -> None:
    exporter, reader = _setup()

    with invoke_agent(agent_name="support", model="llama3.2"):
        pass

    (span,) = exporter.get_finished_spans()
    assert span.name == "invoke_agent support"
    assert span.kind is SpanKind.INTERNAL
    assert dict(span.attributes or {}) == {
        "gen_ai.operation.name": "invoke_agent",
        "gen_ai.agent.invocation.root": True,
        "gen_ai.agent.name": "support",
        "gen_ai.request.model": "llama3.2",
    }
    assert _points(reader, "gen_ai.invoke_agent.duration") == [
        {
            "gen_ai.agent.invocation.root": True,
            "gen_ai.operation.name": "invoke_agent",
            "gen_ai.agent.name": "support",
            "gen_ai.request.model": "llama3.2",
        }
    ]


def test_only_the_outermost_invocation_is_the_root() -> None:
    exporter, _ = _setup()

    with invoke_agent(agent_name="planner"), invoke_agent(agent_name="researcher"):
        pass

    spans = {span.name: dict(span.attributes or {}) for span in exporter.get_finished_spans()}
    assert spans["invoke_agent planner"]["gen_ai.agent.invocation.root"] is True
    assert "gen_ai.agent.invocation.root" not in spans["invoke_agent researcher"]


def test_invoke_agent_system_is_deprecated_and_not_recorded() -> None:
    exporter, _ = _setup()

    with pytest.warns(DeprecationWarning), invoke_agent(system="ollama"):
        pass

    (span,) = exporter.get_finished_spans()
    assert span.name == "invoke_agent"
    assert "gen_ai.provider.name" not in span.attributes
    assert "gen_ai.system" not in span.attributes


def test_execute_tool_span_records_arguments_and_its_duration() -> None:
    exporter, reader = _setup()

    with execute_tool(
        "refund_lookup", tool_call_id="call-1", tool_type="function", arguments={"order_id": "1"}
    ):
        pass

    (span,) = exporter.get_finished_spans()
    assert span.name == "execute_tool refund_lookup"
    assert span.kind is SpanKind.INTERNAL
    assert span.attributes["gen_ai.operation.name"] == "execute_tool"
    assert span.attributes["gen_ai.tool.call.id"] == "call-1"
    assert span.attributes["gen_ai.tool.call.arguments"] == '{"order_id": "1"}'
    assert span.events == ()
    assert _points(reader, "gen_ai.execute_tool.duration") == [
        {"gen_ai.tool.name": "refund_lookup", "gen_ai.tool.type": "function"}
    ]


def test_a_failed_tool_records_error_type_on_span_and_metric() -> None:
    exporter, reader = _setup()

    with pytest.raises(TimeoutError), execute_tool("refund_lookup"):
        raise TimeoutError

    (span,) = exporter.get_finished_spans()
    assert span.status.status_code is StatusCode.ERROR
    assert span.attributes["error.type"] == "TimeoutError"
    assert _points(reader, "gen_ai.execute_tool.duration") == [
        {"gen_ai.tool.name": "refund_lookup", "error.type": "TimeoutError"}
    ]


def test_calls_carry_the_innermost_agents_name_and_an_unnamed_agent_clears_it() -> None:
    exporter, reader = _setup()

    @trace_llm("gpt-4o", name="call")
    def call() -> None:
        GenAiMetrics().record_success("chat", "openai", "gpt-4o", 1, 1, duration=0.1)

    with invoke_agent(agent_name="planner"):
        call()
        with execute_tool("lookup"):
            pass
        with invoke_agent():
            call()

    spans = [
        (s.name, (s.attributes or {}).get("gen_ai.agent.name"))
        for s in exporter.get_finished_spans()
    ]
    assert spans == [
        ("call", "planner"),
        ("execute_tool lookup", "planner"),
        ("call", None),
        ("invoke_agent", None),
        ("invoke_agent planner", "planner"),
    ]
    names = [
        p.get("gen_ai.agent.name") for p in _points(reader, "gen_ai.client.inference.duration")
    ]
    assert sorted(names, key=str) == [None, "planner"]
