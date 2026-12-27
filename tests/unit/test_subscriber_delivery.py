"""A user's own subscriber gets every event, in sync and async code alike."""

import asyncio
import os
import threading
import time
from typing import Any

import pytest
from opentelemetry import context, trace
from opentelemetry.baggage import get_all, set_baggage

from autotel import Event, flush, init, register_model_pricing, shutdown, span, track
from autotel.exporters import InMemorySpanExporter
from autotel.gen_ai_cost import ModelPricing
from autotel.processors import SimpleSpanProcessor
from autotel.subscribers import EventSubscriber


class Mine(EventSubscriber):
    """The least a user has to write."""

    def __init__(self, delay: float = 0) -> None:
        self.delay = delay
        self.got: list[tuple[str, dict[str, Any]]] = []
        self.loops: set[int] = set()

    async def send(self, event: str, properties: dict[str, Any]) -> None:
        await asyncio.sleep(self.delay)
        self.loops.add(id(asyncio.get_running_loop()))
        self.got.append((event, properties))

    @property
    def names(self) -> list[str]:
        return [name for name, _ in self.got]


def setup(*subscribers: EventSubscriber, **options: Any) -> None:
    exporter = SimpleSpanProcessor(InMemorySpanExporter())
    init(service="test", span_processor=exporter, subscribers=list(subscribers), **options)


def test_flush_delivers_from_sync_code_on_one_loop() -> None:
    mine = Mine()
    setup(mine)

    # Two warm Lambda invocations: a pooled connection must survive to the second.
    for name in ("first", "second"):
        track(name)
        flush()

    assert mine.names == ["first", "second"]
    assert len(mine.loops) == 1


def wait_for(mine: Mine, count: int) -> None:
    deadline = time.monotonic() + 5
    while len(mine.got) < count and time.monotonic() < deadline:
        time.sleep(0.005)


def test_long_running_sync_code_needs_no_flush() -> None:
    mine = Mine()
    setup(mine)
    track("event")
    wait_for(mine, 1)

    assert mine.names == ["event"]


def test_async_apps_deliver_from_the_loop_and_from_worker_threads() -> None:
    mine = Mine()
    setup(mine)

    async def app() -> None:
        # First from a thread, as a FastAPI `def` route does.
        await asyncio.to_thread(track, "on a worker thread")
        track("on the loop")
        await asyncio.to_thread(wait_for, mine, 2)

    asyncio.run(app())
    assert mine.names == ["on a worker thread", "on the loop"]


def test_an_event_outlives_the_apps_loop_and_keeps_its_own() -> None:
    mine = Mine(delay=0.02)
    setup(mine)

    async def app(name: str) -> None:
        await Event().start()
        track(name)

    asyncio.run(app("first"))
    asyncio.run(app("second"))
    flush()

    assert mine.names == ["first", "second"]
    assert len(mine.loops) == 1


@pytest.mark.parametrize("init_inside_the_loop", [True, False])
def test_flush_and_shutdown_wait_inside_an_async_app(init_inside_the_loop: bool) -> None:
    mine = Mine(delay=0.02)
    if not init_inside_the_loop:
        setup(mine)

    async def app() -> None:
        if init_inside_the_loop:
            setup(mine)
        track("flushed")
        flush()
        assert mine.names == ["flushed"]
        track("shut down")
        await shutdown()

    asyncio.run(app())
    assert mine.names == ["flushed", "shut down"]


def test_a_subscribers_own_spans_do_not_join_the_callers_trace() -> None:
    seen: list[Any] = []

    class Tracing(EventSubscriber):
        async def send(self, event: str, properties: dict[str, Any]) -> None:
            seen.append((trace.get_current_span().get_span_context().is_valid, get_all()))

    setup(Tracing())
    token = context.attach(set_baggage("tenant", "t-1"))
    with span("request"):
        track("event")
    context.detach(token)
    flush()

    assert seen == [(False, {})]


def test_a_slow_subscriber_cannot_hold_flush_past_its_timeout() -> None:
    mine = Mine(delay=0.2)
    setup(mine)
    track("slow")

    flush(timeout=0.01)
    assert mine.names == []
    flush()
    assert mine.names == ["slow"]


def test_event_without_subscribers_is_the_same_pipeline_as_track() -> None:
    mine = Mine(delay=0.02)
    setup(mine)

    async def app() -> None:
        track("flushed")
        await Event().flush()
        assert mine.names == ["flushed"]
        track("shut down")
        await Event().shutdown()
        assert mine.names == ["flushed", "shut down"]

    asyncio.run(app())


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
def test_a_forked_worker_sends_its_own_events_only() -> None:
    mine = Mine(delay=0.05)
    setup(mine)
    track("parent")
    time.sleep(0.01)  # being sent as the process forks, as under a preloading server

    read, write = os.pipe()
    child = os.fork()
    if child == 0:
        track("child")
        flush(timeout=2)
        os.write(write, ",".join(mine.names).encode())
        os._exit(0)
    os.waitpid(child, 0)

    assert os.read(read, 100) == b"child"
    flush()
    assert mine.names == ["parent"]


def test_event_uses_inits_subscribers_or_its_own() -> None:
    earlier, shared, own = Mine(), Mine(), Mine()
    # As in a module imported before init() runs, or before it runs again.
    inherited, overridden = Event(), Event(subscribers=[own])
    setup(earlier)
    setup(shared)

    inherited.trackEvent("shared")
    overridden.trackEvent("own")
    flush()

    assert (earlier.names, shared.names, own.names) == ([], ["shared"], ["own"])


@pytest.mark.parametrize("error", [ConnectionError("down"), asyncio.CancelledError()])
def test_a_failing_subscriber_stops_neither_the_others_nor_later_events(
    error: BaseException,
) -> None:
    class Broken(EventSubscriber):
        async def send(self, event: str, properties: dict[str, Any]) -> None:
            raise error

    mine = Mine()
    setup(Broken(), mine)
    track("event")
    track("later")
    flush()

    assert mine.names == ["event", "later"]


def test_tracking_leaves_the_callers_properties_alone() -> None:
    setup(Mine())
    properties = {"id": 1}
    with span("job"):
        track("event", properties)

    assert properties == {"id": 1}


def model_call(**attributes: Any) -> str:
    with span("chat") as ctx:
        ctx.set_attribute("gen_ai.operation.name", "chat")
        ctx.set_attribute("gen_ai.request.model", "m-1")
        ctx.set_attribute("gen_ai.usage.input_tokens", 1000)
        ctx.set_attribute("gen_ai.input.messages", "the prompt text")
        return ctx.span_id


@pytest.mark.parametrize(("baggage", "key"), [(True, "baggage.tenant.id"), ("", "tenant.id")])
def test_usage_reaches_a_subscriber_per_call_even_when_the_job_fails(
    monkeypatch: pytest.MonkeyPatch, baggage: Any, key: str
) -> None:
    monkeypatch.setattr("autotel.gen_ai_cost._registered", {})
    register_model_pricing({"m-1": ModelPricing(1, 1)})
    mine = Mine()
    setup(mine, baggage=baggage, llm_usage="events")

    token = context.attach(set_baggage("tenant.id", "c-1"))
    try:
        with pytest.raises(ValueError), span("job"):
            span_id = model_call()
            raise ValueError("no valid answer")
    finally:
        context.detach(token)
    flush()

    [(name, properties)] = mine.got
    assert name == "gen_ai.usage"
    assert properties[key] == "c-1"
    assert properties["gen_ai.usage.input_tokens"] == 1000
    assert properties["gen_ai.usage.cost.usd"] == 0.001
    assert properties["span_id"] == span_id
    assert "the prompt text" not in str(properties)


def test_usage_totals_alone_send_no_events() -> None:
    mine = Mine()
    setup(mine, llm_usage=True)
    model_call()
    flush()

    assert mine.got == []


def test_tracking_from_many_threads_loses_nothing() -> None:
    mine = Mine()
    setup(mine)
    threads = [threading.Thread(target=lambda: [track("e") for _ in range(50)]) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    flush()

    assert len(mine.got) == 400
