"""Baggage copied to spans and logs by init(baggage=True)."""

import logging

from opentelemetry import baggage, context, trace
from opentelemetry import logs as logs_api
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.logs.export import InMemoryLogRecordExporter, SimpleLogRecordProcessor

from autotel import init
from autotel.exporters import InMemorySpanExporter
from autotel.processors import SimpleSpanProcessor


def test_baggage_reaches_logs_and_is_redacted_with_them() -> None:
    exporter = InMemoryLogRecordExporter()
    init(
        service="test",
        baggage=True,
        redact_pii=True,
        log_record_processors=[SimpleLogRecordProcessor(exporter)],
    )
    ctx = baggage.set_baggage("tenant.id", "c-1")
    token = context.attach(baggage.set_baggage("who", "ann@example.com", ctx))
    try:
        logging.getLogger("app").warning("parsed")
    finally:
        context.detach(token)

    attributes = exporter.get_finished_logs()[-1].log_record.attributes or {}
    assert attributes["baggage.tenant.id"] == "c-1"
    assert attributes["baggage.who"] == "[REDACTED]"


def test_a_callers_baggage_cannot_overwrite_or_bloat_the_span() -> None:
    exporter = InMemorySpanExporter()
    init(service="test", baggage="", span_processor=SimpleSpanProcessor(exporter))
    ctx = baggage.set_baggage("http.route", "/spoofed")
    ctx = baggage.set_baggage("long", "x" * 5000, ctx)

    trace.get_tracer("t").start_span("s", ctx, attributes={"http.route": "/real"}).end()

    attributes = exporter.get_finished_spans()[0].attributes or {}
    assert attributes["http.route"] == "/real"
    assert attributes["baggage_conflict.http.route"] == "/spoofed"
    assert len(str(attributes["long"])) == 1000


def test_a_callers_baggage_cannot_change_token_totals_or_hide_a_call() -> None:
    exporter = InMemorySpanExporter()
    init(service="t", baggage="", llm_usage=True, span_processor=SimpleSpanProcessor(exporter))
    ctx = context.Context()
    ours = (
        "gen_ai.aggregated_usage.input_tokens",
        "gen_ai.response.cached",
        "autotel.evidence.cost",
        "autotel.sampling.tail.keep",
    )
    for name in (*ours, "gen_ai.conversation.id", "autotel.debug"):
        ctx = baggage.set_baggage(name, "1", ctx)

    tracer = trace.get_tracer("t")
    job = tracer.start_span("job", ctx)
    call = tracer.start_span("call", trace.set_span_in_context(job, ctx))
    call.set_attribute("gen_ai.usage.input_tokens", 10)
    call.end()
    job.end()

    attributes = exporter.get_finished_spans()[-1].attributes or {}
    assert attributes["gen_ai.aggregated_usage.input_tokens"] == 10
    assert [attributes[f"baggage_conflict.{name}"] for name in ours] == ["1"] * len(ours)
    assert not attributes.keys() & set(ours[1:])
    assert attributes["gen_ai.conversation.id"] == attributes["autotel.debug"] == "1"


def test_shutdown_reaches_every_log_processor_whichever_opentelemetry_it_was_written_for() -> None:
    class For145(SimpleLogRecordProcessor):
        stopped = False

        def shutdown(self) -> None:
            self.stopped = True

    class For146(SimpleLogRecordProcessor):
        stopped = False

        def shutdown(self, timeout_millis: float = 30000, **_kwargs: object) -> None:
            self.stopped = True

    old, new = For145(InMemoryLogRecordExporter()), For146(InMemoryLogRecordExporter())
    init(service="test", baggage=True, redact_pii=True, log_record_processors=[old, new])

    provider = logs_api.get_logger_provider()
    assert isinstance(provider, LoggerProvider)
    provider.shutdown()

    assert (old.stopped, new.stopped) == (True, True)
