"""Tests for init(llm_usage=True) and registered model prices."""

import gc
import threading
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from typing import Any

import pytest
from opentelemetry import trace

from autotel import (
    ModelPricing,
    estimate_llm_cost,
    flush,
    gen_ai_cost,
    init,
    invoke_agent,
    register_model_pricing,
    span,
)
from autotel.exporters import InMemorySpanExporter
from autotel.gen_ai_usage import _key
from autotel.processors import SimpleSpanProcessor
from autotel.sampling import AdaptiveSampler
from autotel.subscribers import EventSubscriber

MODEL = "openai.gpt-oss-120b-1:0"
PRICE = ModelPricing(input_per_1m=1, output_per_1m=2, as_of="2026-12-26")


@pytest.fixture(autouse=True)
def no_registered_prices(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gen_ai_cost, "_registered", {})


@pytest.fixture
def attributes() -> Callable[[], dict[str, dict[str, Any]]]:
    exporter = InMemorySpanExporter()
    init(service="test", span_processor=SimpleSpanProcessor(exporter), llm_usage=True)
    return lambda: {s.name: dict(s.attributes or {}) for s in exporter.get_finished_spans()}


def llm_call(name: str, input_tokens: int, output_tokens: int, model: str = MODEL) -> None:
    with span(name) as ctx:
        ctx.set_attribute("gen_ai.operation.name", "chat")
        ctx.set_attribute("gen_ai.request.model", model)
        ctx.set_attribute("gen_ai.usage.input_tokens", input_tokens)
        ctx.set_attribute("gen_ai.usage.output_tokens", output_tokens)


def test_totals_reach_every_ancestor_once_even_when_the_job_fails(attributes: Any) -> None:
    register_model_pricing({"gpt-oss-120b": PRICE})

    with pytest.raises(ValueError), span("job"):
        with span("agent") as agent:
            llm_call("first", 1000, 100)
            llm_call("retry", 2000, 200)
            # What an agent framework sets itself: the same tokens again.
            agent.set_attribute("gen_ai.operation.name", "invoke_agent")
            agent.set_attribute("gen_ai.usage.input_tokens", 3000)
        raise ValueError("no valid answer")

    spans = attributes()
    assert spans["first"]["gen_ai.usage.cost.usd"] == 0.0012
    assert spans["first"]["gen_ai.usage.cost.price_as_of"] == "2026-12-26"
    assert "gen_ai.aggregated_usage.input_tokens" not in spans["first"]
    for name in ("agent", "job"):
        assert spans[name]["gen_ai.aggregated_usage.input_tokens"] == 3000
        assert spans[name]["gen_ai.aggregated_usage.output_tokens"] == 300
        assert spans[name]["gen_ai.aggregated_usage.cost.usd"] == 0.0036


def test_without_registered_prices_only_tokens_are_recorded(attributes: Any) -> None:
    with span("job"):
        llm_call("call", 10, 5, model="gpt-4o")  # has a built-in list price

    spans = attributes()
    assert spans["job"] == {
        "gen_ai.aggregated_usage.input_tokens": 10,
        "gen_ai.aggregated_usage.output_tokens": 5,
    }
    assert not [key for key in spans["call"] if "cost" in key]


def test_a_model_nobody_priced_is_named_on_the_call_and_the_job(attributes: Any) -> None:
    register_model_pricing({"gpt-oss-120b": PRICE})

    with span("job"):
        llm_call("priced", 1000, 0)
        llm_call("unpriced", 1000, 0, model="gpt-4o")

    spans = attributes()
    assert "gen_ai.usage.cost.usd" not in spans["unpriced"]
    assert spans["unpriced"]["autotel.evidence.cost"] == "unobservable"
    assert spans["unpriced"]["gen_ai.usage.cost.unpriced_model"] == "gpt-4o"
    assert spans["job"]["gen_ai.usage.cost.unpriced_model"] == ("gpt-4o",)


def test_cache_tokens_inside_input_are_billed_once_at_their_own_rates(attributes: Any) -> None:
    register_model_pricing(
        {"gpt-oss": ModelPricing(10, 0, cached_input_per_1m=0, cache_write_per_1m=20)}
    )

    with span("call") as ctx:
        ctx.set_attribute("gen_ai.request.model", MODEL)
        ctx.set_attribute("gen_ai.usage.input_tokens", 1000)
        ctx.set_attribute("gen_ai.usage.cache_read.input_tokens", 500)
        ctx.set_attribute("gen_ai.usage.cache_creation.input_tokens", 100)

    # 400 at 10, 500 free, 100 at 20
    assert attributes()["call"]["gen_ai.usage.cost.usd"] == 0.006


@pytest.mark.parametrize(
    "model",
    [MODEL, f"eu.{MODEL}", f"arn:aws:bedrock:eu-west-1:1:inference-profile/eu.{MODEL}"],
)
def test_one_family_price_covers_every_bedrock_spelling(model: str) -> None:
    register_model_pricing({"gpt-oss-120b": PRICE})

    assert estimate_llm_cost(model, {"input_tokens": 1_000_000}) == 1


def test_a_vendor_name_with_a_digit_is_still_a_vendor() -> None:
    price = {"jamba-1.5-large": PRICE}
    model = "eu.ai21.jamba-1.5-large-v1:0"

    assert estimate_llm_cost(model, {"input_tokens": 1_000_000}, pricing=price) == 1


def test_a_version_is_not_mistaken_for_a_vendor_prefix() -> None:
    assert estimate_llm_cost("gpt-9.1-mini", {}, pricing={"1-mini": PRICE}) is None


@pytest.mark.parametrize(
    "repeats_usage",
    [
        {"gen_ai.operation.name": "fetch_response"},
        {"gen_ai.operation.name": "chat", "gen_ai.response.cached": True},
    ],
)
def test_usage_no_model_ran_for_is_not_counted(attributes: Any, repeats_usage: Any) -> None:
    register_model_pricing({"gpt-oss-120b": PRICE})

    with span("job"):
        llm_call("call", 1000, 100)
        with span("repeat") as ctx:
            for key, value in {**repeats_usage, "gen_ai.request.model": MODEL}.items():
                ctx.set_attribute(key, value)
            ctx.set_attribute("gen_ai.usage.input_tokens", 1000)

    spans = attributes()
    assert spans["job"]["gen_ai.aggregated_usage.input_tokens"] == 1000
    assert "gen_ai.usage.cost.usd" not in spans["repeat"]


def test_a_job_that_ends_while_a_call_is_being_added_waits_for_it(attributes: Any) -> None:
    updating, resume = threading.Event(), threading.Event()

    class SlowTotals(Counter[str]):
        def __setitem__(self, name: str, value: Any) -> None:
            updating.set()
            resume.wait(2)
            super().__setitem__(name, value)

    tracer = trace.get_tracer("t")
    job = tracer.start_span("job")
    processor = trace.get_tracer_provider()._active_span_processor._span_processors[0]  # type: ignore[attr-defined]
    processor._spans[_key(job.get_span_context())].totals = SlowTotals()
    call = tracer.start_span("call", trace.set_span_in_context(job))
    call.set_attribute("gen_ai.usage.input_tokens", 10)
    call.set_attribute("gen_ai.usage.output_tokens", 5)

    ends = [threading.Thread(target=call.end), threading.Thread(target=job.end)]
    ends[0].start()
    assert updating.wait(2)
    ends[1].start()
    ends[1].join(0.05)
    resume.set()
    for end in ends:
        end.join(2)

    assert attributes()["job"] == {
        "gen_ai.aggregated_usage.input_tokens": 10,
        "gen_ai.aggregated_usage.output_tokens": 5,
    }


@pytest.mark.parametrize("starts_late", [False, True])
def test_a_call_that_outlives_its_agent_still_reaches_the_job(
    attributes: Any, starts_late: bool
) -> None:
    tracer = trace.get_tracer("t")
    job = tracer.start_span("job")
    agent = tracer.start_span("agent", trace.set_span_in_context(job))
    under_agent = trace.set_span_in_context(agent)
    if starts_late:
        agent.end()
    call = tracer.start_span("call", under_agent)
    call.set_attribute("gen_ai.usage.input_tokens", 10)
    if not starts_late:
        agent.end()
    call.end()
    job.end()

    assert attributes()["job"] == {"gen_ai.aggregated_usage.input_tokens": 10}
    assert attributes()["agent"] == {}


def test_a_job_that_ends_while_a_call_is_being_priced_waits_for_it(
    attributes: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    pricing, resume = threading.Event(), threading.Event()

    def slow_price(_: Any) -> dict[str, Any]:
        pricing.set()
        resume.wait(2)
        return {}

    monkeypatch.setattr("autotel.gen_ai_usage._price", slow_price)
    tracer = trace.get_tracer("t")
    job = tracer.start_span("job")
    call = tracer.start_span("call", trace.set_span_in_context(job))
    call.set_attribute("gen_ai.usage.input_tokens", 10)

    ends = [threading.Thread(target=call.end), threading.Thread(target=job.end)]
    ends[0].start()
    assert pricing.wait(2)
    ends[1].start()
    ends[1].join(0.05)
    resume.set()
    for end in ends:
        end.join(2)

    assert attributes()["job"] == {"gen_ai.aggregated_usage.input_tokens": 10}


def test_a_call_in_a_trace_the_sampler_drops_still_sends_its_usage() -> None:
    sent: list[Any] = []

    class Recorder(EventSubscriber):
        async def send(self, event: str, properties: dict[str, Any]) -> None:
            sent.append(properties["gen_ai.usage.input_tokens"])

    exporter = InMemorySpanExporter()
    init(
        service="test",
        span_processor=SimpleSpanProcessor(exporter),
        sampler=AdaptiveSampler.errors_only(),
        subscribers=[Recorder()],
        llm_usage="events",
    )
    with span("job"), span("call") as ctx:
        ctx.set_attribute("gen_ai.usage.input_tokens", 10)
    flush()

    assert not exporter.get_finished_spans()
    assert sent == [10]


@pytest.mark.parametrize(
    "ends", [("outer", "inner", "call"), ("outer", "call", "inner"), ("call", "outer", "inner")]
)
def test_nested_wrappers_count_a_streamed_call_once_in_any_order(
    attributes: Any, ends: tuple[str, ...]
) -> None:
    tracer = trace.get_tracer("t")
    job = tracer.start_span("job")
    outer = tracer.start_span("outer", trace.set_span_in_context(job))
    inner = tracer.start_span("inner", trace.set_span_in_context(outer))
    call = tracer.start_span("call", trace.set_span_in_context(inner))
    spans = {"outer": outer, "inner": inner, "call": call}
    for name in ends:
        spans[name].set_attribute("gen_ai.usage.input_tokens", 10)
        spans[name].end()
    job.end()

    assert attributes()["job"] == {"gen_ai.aggregated_usage.input_tokens": 10}


@pytest.mark.parametrize("named_as", ["gen_ai.request.model", "gen_ai.response.model"])
@pytest.mark.parametrize(("operation", "cost"), [("chat", 1.0), ("invoke_agent", None)])
def test_a_call_without_a_model_is_priced_by_the_model_span_around_it(
    attributes: Any, operation: str, cost: float | None, named_as: str
) -> None:
    register_model_pricing({"m-1": ModelPricing(input_per_1m=1, output_per_1m=1, as_of="2026")})
    with span("job"), span("outer") as outer:
        outer.set_attribute("gen_ai.operation.name", operation)
        outer.set_attribute(named_as, "m-1")
        with span("client") as client:
            client.set_attribute("gen_ai.usage.input_tokens", 1_000_000)
        outer.set_attribute("gen_ai.usage.input_tokens", 1_000_000)

    job = attributes()["job"]
    assert job["gen_ai.aggregated_usage.input_tokens"] == 1_000_000
    assert job.get("gen_ai.aggregated_usage.cost.usd") == cost
    assert job.get("gen_ai.usage.cost.unpriced_model") == (None if cost else ("unknown",))


def test_a_streamed_call_is_priced_after_its_wrapper_is_gone(attributes: Any) -> None:
    register_model_pricing({"m-1": ModelPricing(input_per_1m=1, output_per_1m=1, as_of="2026")})
    tracer = trace.get_tracer("t")

    def stream() -> trace.Span:
        with span("wrapper") as wrapper:
            wrapper.set_attribute("gen_ai.request.model", "m-1")
            return tracer.start_span("call")

    with span("job"):
        call = stream()
        gc.collect()
        call.set_attribute("gen_ai.usage.input_tokens", 1_000_000)
        call.end()

    assert attributes()["job"]["gen_ai.aggregated_usage.cost.usd"] == 1.0


def test_an_agents_total_includes_its_sub_agents_with_pydantic_ai() -> None:
    pytest.importorskip("pydantic_ai")
    from pydantic_ai import Agent
    from pydantic_ai.models.test import TestModel

    exporter = InMemorySpanExporter()
    exporting = SimpleSpanProcessor(exporter)
    init(service="test", span_processor=exporting, llm_usage=True, pydantic_ai=True)
    inner, outer = Agent(TestModel(), name="inner"), Agent(TestModel(), name="outer")

    @outer.tool_plain
    async def ask_inner(question: str) -> str:
        return (await inner.run(question)).output

    with span("job"):
        outer.run_sync("hi")

    spans = {s.name: s.attributes or {} for s in exporter.get_finished_spans()}
    for total in ("gen_ai.aggregated_usage.input_tokens", "gen_ai.aggregated_usage.output_tokens"):
        assert spans["invoke_agent outer"][total] == spans["job"][total]
        assert spans["invoke_agent inner"][total] < spans["job"][total]  # type: ignore[operator]


@pytest.mark.parametrize(
    ("inside", "total"),
    [
        (None, 10),
        ({"gen_ai.usage.input_tokens": 4}, 4),
        ({"gen_ai.usage.input_tokens": 10, "gen_ai.response.cached": True}, None),
    ],
)
def test_an_agents_own_usage_counts_when_it_is_the_only_record(
    attributes: Any, inside: dict[str, Any] | None, total: int | None
) -> None:
    register_model_pricing({"m-1": ModelPricing(input_per_1m=1, output_per_1m=1, as_of="2026")})
    with span("job"), invoke_agent(agent_name="remote", model="m-1") as agent:
        if inside:
            with span("call") as call:
                for name, value in inside.items():
                    call.set_attribute(name, value)
        agent.set_attribute("gen_ai.usage.input_tokens", 10)

    job = attributes()["job"]
    assert job.get("gen_ai.aggregated_usage.input_tokens") == total
    assert ("gen_ai.aggregated_usage.cost.usd" in job) == (inside is None)


def test_every_operation_that_reports_usage_counts(attributes: Any) -> None:
    with span("job"), span("image") as ctx:
        ctx.set_attribute("gen_ai.operation.name", "image_generation")
        ctx.set_attribute("gen_ai.usage.input_tokens", 10)

    assert attributes()["job"]["gen_ai.aggregated_usage.input_tokens"] == 10


def test_a_wrapper_around_an_instrumented_client_counts_once(attributes: Any) -> None:
    with span("job"), span("wrapper") as wrapper:
        llm_call("client", 10, 5)
        wrapper.set_attribute("gen_ai.usage.input_tokens", 10)
        wrapper.set_attribute("gen_ai.usage.output_tokens", 5)

    assert attributes()["job"]["gen_ai.aggregated_usage.input_tokens"] == 10


@pytest.mark.parametrize("reports_last_call_only", [True, False])
def test_a_wrapper_that_retries_counts_its_calls_once(
    attributes: Any, reports_last_call_only: bool
) -> None:
    with span("job"), span("wrapper") as wrapper:
        llm_call("first", 10, 5)
        llm_call("retry", 20, 6)
        wrapper.set_attribute("gen_ai.usage.input_tokens", 20 if reports_last_call_only else 30)
        wrapper.set_attribute("gen_ai.usage.output_tokens", 6 if reports_last_call_only else 11)

    assert attributes()["job"]["gen_ai.aggregated_usage.input_tokens"] == 30


def test_a_model_call_that_makes_another_counts_both(attributes: Any) -> None:
    register_model_pricing({"gpt-oss-120b": PRICE, "embedder": PRICE})

    with span("job"), span("chat") as chat:
        llm_call("embed", 1000, 0, model="embedder")
        chat.set_attribute("gen_ai.request.model", MODEL)
        chat.set_attribute("gen_ai.usage.input_tokens", 2000)
        chat.set_attribute("gen_ai.usage.output_tokens", 10)

    spans = attributes()
    assert spans["chat"]["gen_ai.usage.cost.usd"] == 0.00202
    assert spans["job"]["gen_ai.aggregated_usage.input_tokens"] == 3000
    assert spans["job"]["gen_ai.aggregated_usage.cost.usd"] == 0.00302


@pytest.mark.parametrize(("outer_id", "total"), [("r-1", 10), ("r-2", 20)])
def test_response_ids_tell_a_wrapper_from_a_call_with_the_same_tokens(
    attributes: Any, outer_id: str, total: int
) -> None:
    with span("job"), span("outer") as outer:
        with span("inner") as inner:
            inner.set_attribute("gen_ai.usage.input_tokens", 10)
            inner.set_attribute("gen_ai.response.id", "r-1")
        outer.set_attribute("gen_ai.usage.input_tokens", 10)
        outer.set_attribute("gen_ai.response.id", outer_id)

    assert attributes()["job"]["gen_ai.aggregated_usage.input_tokens"] == total


def test_a_family_price_does_not_bill_a_different_model(attributes: Any) -> None:
    register_model_pricing({"gpt-4.1": PRICE})

    llm_call("same", 1000, 0, model="gpt-4.1-2025-04-14")
    llm_call("sibling", 1000, 0, model="gpt-4.1-mini")

    spans = attributes()
    assert spans["same"]["gen_ai.usage.cost.usd"] == 0.001
    assert spans["sibling"]["gen_ai.usage.cost.unpriced_model"] == "gpt-4.1-mini"


def test_a_job_keeps_its_tokens_when_a_price_is_invalid(attributes: Any) -> None:
    from_env: Any = "0.18"
    register_model_pricing({"gpt-oss-120b": ModelPricing(from_env, from_env)})
    with span("job"):
        llm_call("call", 10, 5)

    assert attributes()["job"] == {
        "gen_ai.aggregated_usage.input_tokens": 10,
        "gen_ai.aggregated_usage.output_tokens": 5,
        "gen_ai.usage.cost.unpriced_model": (MODEL,),
    }


def test_the_span_goes_out_when_accounting_raises(
    attributes: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("autotel.gen_ai_usage._reports_usage", None)
    llm_call("call", 10, 5)

    assert attributes()["call"]["gen_ai.usage.input_tokens"] == 10


def test_a_processor_still_hears_that_a_span_is_ending() -> None:
    ending: list[str] = []

    class Hooked(SimpleSpanProcessor):
        def _on_ending(self, span: Any) -> None:
            ending.append(span.name)

    init(service="test", span_processor=Hooked(InMemorySpanExporter()), llm_usage=True)
    with span("job"):
        pass

    assert ending == ["job"]


def test_totals_survive_pii_redaction() -> None:
    exporter = InMemorySpanExporter()
    init(
        service="test",
        span_processor=SimpleSpanProcessor(exporter),
        llm_usage=True,
        redact_pii=True,
    )

    with span("job"):
        llm_call("call", 10, 5)

    job = exporter.get_finished_spans()[-1]
    assert job.attributes == {
        "gen_ai.aggregated_usage.input_tokens": 10,
        "gen_ai.aggregated_usage.output_tokens": 5,
    }


def test_concurrent_calls_all_reach_the_job(attributes: Any) -> None:
    with span("job"), ThreadPoolExecutor(8) as pool:
        for _ in range(200):
            pool.submit(copy_context().run, llm_call, "call", 10, 1)

    assert attributes()["job"]["gen_ai.aggregated_usage.input_tokens"] == 2000
