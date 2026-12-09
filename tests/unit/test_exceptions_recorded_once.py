"""A failing call records its exception once on the span, whichever API traced it."""

import asyncio
import inspect
from collections.abc import Callable
from typing import Any

import pytest
from opentelemetry.trace import StatusCode

from autotel import functional, init, trace, trace_db, trace_http, trace_llm, trace_messaging
from autotel.db import instrument_database
from autotel.exporters import InMemorySpanExporter
from autotel.http import http_instrumented
from autotel.messaging import trace_batch_consumer, trace_consumer, trace_producer
from autotel.processors import SimpleSpanProcessor
from autotel.webhook import InMemoryTraceContextStore, create_parking_lot
from autotel.workflow import Saga, SagaFailed, Workflow
from autotel.workflow_distributed import trace_distributed_step, trace_distributed_workflow


@pytest.fixture
def exporter() -> InMemorySpanExporter:
    exporter = InMemorySpanExporter()
    init(service="test", span_processor=SimpleSpanProcessor(exporter))
    return exporter


def _exceptions(exporter: InMemorySpanExporter) -> dict[str, list[Any]]:
    return {
        span.name: [
            e.attributes["exception.type"].split(".")[-1]
            for e in span.events
            if e.name == "exception"
        ]
        for span in exporter.get_finished_spans()
    }


def _fail() -> None:
    raise ValueError("boom")


async def _fail_async() -> None:
    raise ValueError("boom")


def _run(call: Callable[[], Any]) -> None:
    result = call()
    if inspect.iscoroutine(result):
        asyncio.run(result)


def _callback(fn: Callable[..., Any]) -> Callable[..., Any]:
    lot = create_parking_lot(InMemoryTraceContextStore())
    return lot.trace_callback("callback", correlation_key_from=lambda: "key")(fn)


def _database(fn: Callable[..., Any]) -> Callable[..., Any]:
    class Database:
        execute = staticmethod(fn)

    db = Database()
    instrument_database(db, db_system="postgresql")
    return db.execute


def _http_client(fn: Callable[..., Any]) -> Callable[..., Any]:
    if inspect.iscoroutinefunction(fn):

        @http_instrumented()
        class AsyncClient:
            async def get_user(self) -> None:
                await fn()

        return AsyncClient().get_user

    @http_instrumented()
    class Client:
        def get_user(self) -> None:
            fn()

    return Client().get_user


DECORATORS: dict[str, Callable[[Callable[..., Any]], Callable[..., Any]]] = {
    "trace": trace,
    "trace_llm": trace_llm(model="m"),
    "trace_db": trace_db(system="postgresql"),
    "trace_http": trace_http(method="GET"),
    "trace_messaging": trace_messaging(system="kafka"),
    "trace_consumer": trace_consumer("kafka", "orders"),
    "trace_batch_consumer": trace_batch_consumer("kafka", "orders"),
    "trace_producer": trace_producer("kafka", "orders"),
    "distributed_workflow": trace_distributed_workflow("order", workflow_id_from=lambda: "1"),
    "distributed_step": trace_distributed_step("charge"),
    "functional": lambda fn: lambda: functional.trace(fn),
    "callback": _callback,
    "database": _database,
    "http_client": _http_client,
}


@pytest.mark.parametrize("fn", [_fail, _fail_async], ids=["sync", "async"])
@pytest.mark.parametrize("decorator", DECORATORS.values(), ids=DECORATORS)
def test_decorators(
    exporter: InMemorySpanExporter,
    decorator: Callable[[Callable[..., Any]], Callable[..., Any]],
    fn: Callable[..., Any],
) -> None:
    with pytest.raises(ValueError, match="boom"):
        _run(decorator(fn))

    (span,) = exporter.get_finished_spans()
    assert list(_exceptions(exporter).values()) == [["ValueError"]]
    assert span.status.status_code is StatusCode.ERROR
    assert span.status.description == "ValueError: boom"


def test_an_error_returned_from_functional_trace(exporter: InMemorySpanExporter) -> None:
    with pytest.raises(ValueError, match="boom"):
        functional.trace(lambda: (None, ValueError("boom")), name="pair")

    assert _exceptions(exporter) == {"pair": ["ValueError"]}


def test_a_callback_that_requires_a_parked_context(exporter: InMemorySpanExporter) -> None:
    lot = create_parking_lot(InMemoryTraceContextStore())
    callback = lot.trace_callback("cb", lambda: "key", require_parked_context=True)(_fail_async)

    with pytest.raises(RuntimeError):
        _run(callback)

    assert _exceptions(exporter) == {"cb": ["RuntimeError"]}


async def _run_workflow(compensation: Callable[[Any], Any] | None = None) -> None:
    workflow = Workflow("order")
    async with workflow.run():
        await workflow.step("reserve", lambda _ctx: None, compensation=compensation)
        await workflow.step("charge", lambda _ctx: _fail())


def _run_workflow_sync() -> None:
    workflow = Workflow("order")
    with workflow.run_sync():
        workflow.step_sync("reserve", lambda _ctx: None)
        workflow.step_sync("charge", lambda _ctx: _fail())


@pytest.mark.parametrize("run", [_run_workflow, _run_workflow_sync])
def test_workflow(exporter: InMemorySpanExporter, run: Callable[[], Any]) -> None:
    with pytest.raises(ValueError, match="boom"):
        _run(run)

    failed = {name: types for name, types in _exceptions(exporter).items() if types}
    assert sorted(failed.values()) == [["ValueError"], ["ValueError"]]


def test_workflow_keeps_the_error_when_a_compensation_is_cancelled(
    exporter: InMemorySpanExporter,
) -> None:
    async def cancelled(_ctx: Any) -> None:
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        _run(lambda: _run_workflow(cancelled))

    assert _exceptions(exporter)["order"] == ["ValueError"]


@pytest.mark.parametrize("execute", ["execute", "execute_sync"])
def test_saga(exporter: InMemorySpanExporter, execute: str) -> None:
    saga = Saga("order")
    saga.add_step("charge", lambda _ctx: _fail(), lambda _ctx: None)

    with pytest.raises(SagaFailed):
        _run(getattr(saga, execute))

    assert _exceptions(exporter)["order"] == ["SagaFailed"]
