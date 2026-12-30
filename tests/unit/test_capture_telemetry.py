"""capture_telemetry() runs the app's own init(), then restores the earlier telemetry."""

import asyncio
import logging
import sys
from importlib import import_module
from types import SimpleNamespace
from typing import Any

import pytest
from opentelemetry import logs as logs_api
from opentelemetry import metrics, trace
from opentelemetry.sdk.logs.export import InMemoryLogRecordExporter, SimpleLogRecordProcessor
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from autotel import flush, init, shutdown_sync, span, track, with_baggage
from autotel.exporters import InMemorySpanExporter
from autotel.metrics import Metric
from autotel.presets import datadog_preset
from autotel.processors import SimpleSpanProcessor
from autotel.testing import assert_trace_created, capture_telemetry

init_module = import_module("autotel.init")


def app_init(**options: Any) -> None:
    init(service="app", preset=datadog_preset(api_key="k", enable_logs=True), **options)


def process_state() -> dict[str, Any]:
    """Everything init() changes for the process."""
    state = {
        f"{module_name}.{name}": list(value) if isinstance(value, list) else value
        for module_name, module in list(sys.modules.items())
        if module_name.startswith("autotel.")
        for name, value in vars(module).items()
        if name.startswith("_") and not name.startswith("__")
    }
    root = logging.getLogger()
    return state | {
        "tracer": trace.get_tracer_provider(),
        "meter": metrics.get_meter_provider(),
        "logger": logs_api.get_logger_provider(),
        "handlers": list(root.handlers),
        "level": root.level,
        "factory": logging.getLogRecordFactory(),
    }


@pytest.fixture
def no_otlp(monkeypatch: pytest.MonkeyPatch) -> None:
    """Raise when anything builds a network exporter."""

    def refuse(*_args: Any, **_kwargs: Any) -> None:
        raise AssertionError("built an OTLP exporter")

    for name in ("HTTPExporter", "HTTPMetricExporter", "HTTPLogExporter"):
        monkeypatch.setattr(init_module, name, refuse)
    monkeypatch.setattr(import_module("autotel.metrics"), "OTLPMetricExporter", refuse)


@pytest.mark.usefixtures("no_otlp")
@pytest.mark.parametrize("metrics_option", [None, True, {"namespace": "app"}])
def test_the_apps_own_init_is_captured_and_nothing_is_sent(metrics_option: Any) -> None:
    for _ in range(2):
        with capture_telemetry() as exporter:
            app_init(baggage=True, metrics=metrics_option)
            with with_baggage({"client.id": "42"}), span("work"):
                logging.getLogger("app").info("working")
            Metric().get_meter()

        assert_trace_created(exporter, "work")
        [work] = exporter.get_finished_spans()
        assert work.attributes["baggage.client.id"] == "42"


def test_everything_init_changes_is_put_back_even_after_an_error(tmp_path: Any) -> None:
    from autotel.logging import LogFile

    app_logger = logging.getLogger("capture-test")
    before = process_state()

    with pytest.raises(RuntimeError), capture_telemetry():
        app_init(
            logger=app_logger,
            subscribers=[],
            metrics=True,
            redact_pii=True,
            debug=True,
            validation={},
            log_file=LogFile(tmp_path),
            json_logs=True,
        )
        raise RuntimeError

    after = process_state()
    assert {key for key in before if before[key] != after[key]} == set()
    assert app_logger.level == logging.NOTSET
    assert app_logger.handlers == []


def test_telemetry_that_was_already_running_carries_on() -> None:
    running = InMemorySpanExporter()
    init(
        service="running",
        span_processor=SimpleSpanProcessor(running),
        preset=datadog_preset(api_key="k", enable_logs=True),
    )
    before = process_state()

    with capture_telemetry() as exporter:
        app_init()
        with span("inside"):
            pass
    with span("after"):
        pass

    assert [s.name for s in exporter.get_finished_spans()] == ["inside"]
    assert [s.name for s in running.get_finished_spans()] == ["after"]
    after = process_state()
    assert {key for key in before if before[key] != after[key]} == set()


def test_pydantic_ai_agents_are_captured_then_left_uninstrumented() -> None:
    pytest.importorskip("pydantic_ai")
    from pydantic_ai import Agent
    from pydantic_ai.models.test import TestModel

    default = Agent._instrument_default
    with capture_telemetry() as exporter:
        app_init(pydantic_ai={"include_content": False})
        assert Agent._instrument_default.version == 6
        Agent(TestModel()).run_sync("hi")

    names = [s.name for s in exporter.get_finished_spans()]
    assert any(name.startswith("chat ") for name in names)
    assert any(name.startswith("invoke_agent") for name in names)
    assert Agent._instrument_default is default


def test_capture_keeps_logs_out_of_the_previous_pipeline() -> None:
    running = InMemoryLogRecordExporter()
    init(
        service="running",
        span_exporters=[InMemorySpanExporter()],
        log_record_processors=[SimpleLogRecordProcessor(running)],
    )
    app_logger = logging.getLogger("capture-isolation")

    with capture_telemetry():
        app_init()
        app_logger.warning("inside capture")
    app_logger.warning("after capture")

    assert [entry.log_record.body for entry in running.get_finished_logs()] == ["after capture"]


def test_capture_keeps_spans_across_reinitialization() -> None:
    with capture_telemetry() as exporter:
        app_init()
        with span("before reinit"):
            pass
        app_init()
        with span("after reinit"):
            pass

    assert [item.name for item in exporter.get_finished_spans()] == [
        "before reinit",
        "after reinit",
    ]


def test_capture_leaves_no_serverless_shutdown_hook(monkeypatch: pytest.MonkeyPatch) -> None:
    from autotel import serverless

    registered = set()
    monkeypatch.setenv("AWS_LAMBDA_FUNCTION_NAME", "handler")
    monkeypatch.setattr(
        serverless,
        "atexit",
        SimpleNamespace(register=registered.add, unregister=registered.discard),
    )

    with capture_telemetry():
        app_init(auto_flush=True)

    assert shutdown_sync not in registered


def test_running_telemetry_gets_nothing_from_the_block_and_survives_it() -> None:
    pytest.importorskip("pydantic_ai")
    from pydantic_ai import Agent
    from pydantic_ai.models.test import TestModel

    from autotel.metrics import get_metrics

    spans, logs, events = InMemorySpanExporter(), InMemoryLogRecordExporter(), _Subscriber()
    init(
        service="running",
        span_processor=SimpleSpanProcessor(spans),
        log_record_processors=[SimpleLogRecordProcessor(logs)],
        subscribers=[events],
        metrics={"namespace": "running"},
        pydantic_ai=True,
    )

    def use_everything(name: str) -> None:
        with span(name):
            logging.getLogger("app").warning(name)
            track(name)
            Agent(TestModel()).run_sync(name)

    with capture_telemetry():
        use_everything("before init")
        for _ in range(2):
            init(service="app")
            use_everything("inside")
            assert get_metrics() is None
        shutdown_sync()
    assert (spans.get_finished_spans(), logs.get_finished_logs()) == ((), ())

    use_everything("after")
    event_instance = import_module("autotel.track")._event
    assert event_instance.delivery.flush_sync(5)
    assert "after" in [s.name for s in spans.get_finished_spans()]
    assert any(s.name.startswith("invoke_agent") for s in spans.get_finished_spans())
    assert [entry.log_record.body for entry in logs.get_finished_logs()] == ["after"]
    assert events.calls == ["after"]


def test_spans_after_the_app_shuts_down_are_lost_as_they_would_be_for_real() -> None:
    with capture_telemetry() as exporter:
        app_init()
        shutdown_sync()
        with span("too late"):
            pass

    assert exporter.get_finished_spans() == ()


class _Subscriber:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def send(self, event: str, _properties: dict[str, Any]) -> None:
        self.calls.append(event)

    async def shutdown(self) -> None:
        self.calls.append("shutdown")


async def test_shutdown_scheduled_in_the_block_only_closes_the_blocks_subscribers() -> None:
    running, captured = _Subscriber(), _Subscriber()
    init(service="running", subscribers=[running])

    with capture_telemetry():
        app_init(subscribers=[captured])
        shutdown_sync()  # schedules a task on the running loop
    others = asyncio.all_tasks() - {asyncio.current_task()}
    await asyncio.wait_for(asyncio.gather(*others), 5)

    assert captured.calls == ["shutdown"]
    assert running.calls == []


def test_flush_in_the_block_leaves_running_deliveries_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from autotel.events import Event, _Delivery

    flushed = []
    monkeypatch.setattr(
        _Delivery, "flush_sync", lambda self, _timeout: flushed.append(self) or True
    )
    running = Event(subscribers=[_Subscriber()])

    with capture_telemetry():
        made_in_block = Event(subscribers=[_Subscriber()])
        flush()
        assert flushed == [made_in_block.delivery]
    flush()

    assert {running.delivery, made_in_block.delivery} <= set(flushed[1:])


def test_instruments_and_tracers_the_app_already_holds_send_nothing_from_the_block() -> None:
    reader, spans, logs = (
        InMemoryMetricReader(),
        InMemorySpanExporter(),
        InMemoryLogRecordExporter(),
    )
    init(
        service="running",
        span_processor=SimpleSpanProcessor(spans),
        metric_readers=[reader],
        log_record_processors=[SimpleLogRecordProcessor(logs)],
    )
    counter = metrics.get_meter("app").create_counter("orders")
    tracer = trace.get_tracer("app")
    otel_logger = logs_api.get_logger("app")

    def use(name: str) -> None:
        counter.add(1)
        tracer.start_span(name).end()
        otel_logger.emit(body=name)

    use("before")
    with capture_telemetry():
        use("before init")
        app_init(metrics=True)
        use("inside")
    use("after")

    [point] = (
        reader.get_metrics_data().resource_metrics[0].scope_metrics[0].metrics[0].data.data_points
    )
    assert point.value == 2
    assert [item.name for item in spans.get_finished_spans()] == ["before", "after"]
    assert [entry.log_record.body for entry in logs.get_finished_logs()] == ["before", "after"]


def test_tracer_created_before_init_records_in_every_capture() -> None:
    tracer = trace.get_tracer("imported-before-init")

    for name in ("first", "second"):
        with capture_telemetry() as exporter:
            init(service="app", span_processor=SimpleSpanProcessor(InMemorySpanExporter()))
            tracer.start_span(name).end()

        assert [span.name for span in exporter.get_finished_spans()] == [name]


def test_logger_created_before_init_still_emits_after_capture() -> None:
    otel_logger = logs_api.get_logger("imported-before-init")

    with capture_telemetry():
        init(
            service="app",
            logs=True,
            span_processor=SimpleSpanProcessor(InMemorySpanExporter()),
        )
        otel_logger.emit(body="inside")

    logs = InMemoryLogRecordExporter()
    init(
        service="after",
        logs=False,
        span_processor=SimpleSpanProcessor(InMemorySpanExporter()),
        log_record_processors=[SimpleLogRecordProcessor(logs)],
    )
    otel_logger.emit(body="after")

    assert [entry.log_record.body for entry in logs.get_finished_logs()] == ["after"]


def test_tracers_and_loggers_first_made_in_the_block_work_after_it() -> None:
    """The case where a handler imports a module lazily."""
    with capture_telemetry() as exporter:
        app_init()
        tracer, otel_logger = trace.get_tracer("lazy"), logs_api.get_logger("lazy")
        tracer.start_span("first").end()
        app_init()
        tracer.start_span("again").end()
        otel_logger.emit(body="first")
    assert [item.name for item in exporter.get_finished_spans()] == ["first", "again"]

    with capture_telemetry() as exporter:
        app_init()
        tracer.start_span("second").end()
    assert [item.name for item in exporter.get_finished_spans()] == ["second"]

    spans, logs = InMemorySpanExporter(), InMemoryLogRecordExporter()
    init(
        service="after",
        span_processor=SimpleSpanProcessor(spans),
        log_record_processors=[SimpleLogRecordProcessor(logs)],
    )
    tracer.start_span("after").end()
    otel_logger.emit(body="after")
    assert [item.name for item in spans.get_finished_spans()] == ["after"]
    assert [entry.log_record.body for entry in logs.get_finished_logs()] == ["after"]


def test_a_module_level_tracer_in_use_before_the_block_is_captured_then_goes_back() -> None:
    tracer = trace.get_tracer("module-level")
    running = InMemorySpanExporter()
    init(service="running", span_processor=SimpleSpanProcessor(running))
    tracer.start_span("before").end()

    with capture_telemetry() as exporter:
        app_init()
        with capture_telemetry() as nested:
            app_init()
            tracer.start_span("nested").end()
        tracer.start_span("inside").end()
    tracer.start_span("after").end()

    assert [item.name for item in nested.get_finished_spans()] == ["nested"]
    assert [item.name for item in exporter.get_finished_spans()] == ["inside"]
    assert [item.name for item in running.get_finished_spans()] == ["before", "after"]


def test_a_block_that_never_calls_init_leaves_running_telemetry_working() -> None:
    class Reader(InMemoryMetricReader):
        closed = False

        def shutdown(self, timeout_millis: float = 30_000, **kwargs: Any) -> None:
            self.closed = True
            super().shutdown(timeout_millis, **kwargs)

    reader, spans = Reader(), InMemorySpanExporter()
    init(service="running", span_processor=SimpleSpanProcessor(spans), metric_readers=[reader])
    counter = metrics.get_meter("app").create_counter("orders")

    with capture_telemetry() as exporter, span("inside"):
        counter.add(1)
    with span("after"):
        counter.add(1)

    data = reader.get_metrics_data()
    assert data is not None
    [point] = data.resource_metrics[0].scope_metrics[0].metrics[0].data.data_points
    assert point.value == 1
    assert not reader.closed
    assert exporter.get_finished_spans() == ()
    assert [item.name for item in spans.get_finished_spans()] == ["after"]
