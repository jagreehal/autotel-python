"""Cost on every LLM span, and usage totals on the spans around it.

Enabled via ``init(llm_usage=True)``. Third-party notices are in NOTICE.
"""

from __future__ import annotations

import logging
import weakref
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, field
from threading import RLock
from typing import NamedTuple

from opentelemetry.context import Context
from opentelemetry.sdk.trace import ReadableSpan, Span, SpanProcessor
from opentelemetry.trace import SpanContext
from opentelemetry.util.types import AttributeValue

from . import semconv_genai as sc
from .baggage_span_processor import baggage_attributes
from .gen_ai_cost import (
    COST_EVIDENCE_ATTRIBUTE,
    GEN_AI_COST_ATTRIBUTE,
    UNPRICED_MODEL_ATTRIBUTE,
    TokenUsage,
    record_cost,
    registered_model_pricing,
    registered_price,
)
from .span_processors import copy_span
from .track import track

logger = logging.getLogger(__name__)

Attributes = Mapping[str, AttributeValue]

# Pydantic AI already puts the token names on its agent spans.
_INPUT_TOTAL = "gen_ai.aggregated_usage.input_tokens"
_OUTPUT_TOTAL = "gen_ai.aggregated_usage.output_tokens"
_TOTALS = {
    sc.GEN_AI_USAGE_INPUT_TOKENS: _INPUT_TOTAL,
    sc.GEN_AI_USAGE_OUTPUT_TOKENS: _OUTPUT_TOTAL,
    GEN_AI_COST_ATTRIBUTE: "gen_ai.aggregated_usage.cost.usd",
}

_EVENT_FIELDS = frozenset(
    {
        sc.GEN_AI_OPERATION_NAME,
        sc.GEN_AI_PROVIDER_NAME,
        sc.GEN_AI_REQUEST_MODEL,
        sc.GEN_AI_RESPONSE_MODEL,
        sc.GEN_AI_RESPONSE_ID,
        sc.GEN_AI_AGENT_NAME,
        sc.GEN_AI_CONVERSATION_ID,
        sc.ERROR_TYPE,
        COST_EVIDENCE_ATTRIBUTE,
    }
)


class _Call(NamedTuple):
    """What tells one model call from another."""

    response_id: AttributeValue
    input_tokens: float
    output_tokens: float

    @classmethod
    def read(cls, attributes: Attributes) -> _Call:
        return cls(
            attributes.get(sc.GEN_AI_RESPONSE_ID),
            _number(attributes, sc.GEN_AI_USAGE_INPUT_TOKENS) or 0,
            _number(attributes, sc.GEN_AI_USAGE_OUTPUT_TOKENS) or 0,
        )

    def same_as(self, other: _Call) -> bool:
        """By response id when both have one, by token counts otherwise."""
        if self.response_id and other.response_id:
            return self.response_id == other.response_id
        return self[1:] == other[1:]


@dataclass(eq=False)
class _SpanUsage:
    # The nearest ancestor that was open when this span started.
    parent: _SpanUsage | None
    # Keeps the entry for as long as the span, so calls can start under it after it ends.
    ref: weakref.ref[Span]
    baggage: Mapping[str, str] = field(default_factory=dict)
    ended: bool = False
    # The model this span named by its end, for the calls inside it.
    model: AttributeValue = None
    # This span's own model call, once counted.
    counted: _Call | None = None
    # The latest model call counted below this span.
    last_call: _Call | None = None
    # Whether a span below this one reported usage, counted or not.
    usage_below: bool = False
    totals: Counter[str] = field(default_factory=Counter)
    unpriced: set[str] = field(default_factory=set)

    def already_counted(self, call: _Call) -> bool:
        """Whether this span wraps an instrumented client, so another span has the same call."""
        return self._counted_below(call) or self._counted_above(call)

    def _counted_below(self, call: _Call) -> bool:
        if self.last_call is None:
            return False
        # A wrapper reports its last attempt, or the sum of its attempts.
        total = _Call(
            self.last_call.response_id, self.totals[_INPUT_TOTAL], self.totals[_OUTPUT_TOTAL]
        )
        return call.same_as(self.last_call) or call.same_as(total)

    def _counted_above(self, call: _Call) -> bool:
        """A wrapper can end before the stream it returned."""
        wrapper = self.parent
        while wrapper and wrapper.counted is None:
            wrapper = wrapper.parent
        return bool(wrapper and wrapper.counted and call.same_as(wrapper.counted))

    def mark_usage_above(self) -> None:
        ancestor = self.parent
        while ancestor:
            ancestor.usage_below = True
            ancestor = ancestor.parent

    def model_inside(self) -> AttributeValue:
        """The model for a call inside this span that names none itself."""
        if self.ended:
            return self.model
        span = self.ref()
        return _model_inside(span.attributes or {}) if span else None

    def attributes(self) -> dict[str, AttributeValue]:
        found: dict[str, AttributeValue] = {
            name: round(total, 6) for name, total in self.totals.items()
        }
        if self.unpriced:
            found[UNPRICED_MODEL_ATTRIBUTE] = sorted(self.unpriced)
        return found


class UsageEvents:
    """Tracks each model call as a ``gen_ai.usage`` event, for ``init(subscribers=...)``."""

    def __init__(self, baggage_prefix: str | None) -> None:
        self._baggage_prefix = baggage_prefix

    def baggage(self, context: Context | None) -> dict[str, str]:
        """The baggage ``init(baggage=...)`` puts on spans: whose call this is."""
        if self._baggage_prefix is None:
            return {}
        return baggage_attributes(context, {}, self._baggage_prefix)

    def send(self, span: ReadableSpan, attributes: Attributes, baggage: Mapping[str, str]) -> None:
        # Named fields only, which keeps prompts and answers out of events.
        properties = {
            name: value
            for name, value in attributes.items()
            if name in _EVENT_FIELDS or name.startswith("gen_ai.usage.")
        }
        if span.context:
            properties["trace_id"] = format(span.context.trace_id, "032x")
            properties["span_id"] = format(span.context.span_id, "016x")
        track("gen_ai.usage", {**baggage, **properties})


class LlmUsageProcessor(SpanProcessor):
    """
    Prices LLM spans and adds their usage to every open ancestor, then forwards to ``inner``.

    It reads ``gen_ai.usage.*``, so it covers ``@trace_llm``, Pydantic AI and any
    other instrumentation that follows the GenAI conventions. Totals cover the
    spans of this process that end before their ancestor does.
    """

    def __init__(self, inner: SpanProcessor, events: UsageEvents | None = None) -> None:
        self.inner = inner
        self._events = events
        self._spans: dict[tuple[int, int], _SpanUsage] = {}
        # Reentrant, because garbage collection can end a span at any point.
        self._lock = RLock()

    def on_start(self, span: Span, parent_context: Context | None = None) -> None:
        key = _key(span.get_span_context())
        ref = weakref.ref(span, lambda _: self._spans.pop(key, None))
        parent = self._spans.get(_key(span.parent)) if span.parent else None
        while parent and parent.ended:
            parent = parent.parent
        baggage = self._events.baggage(parent_context) if self._events else {}
        self._spans[key] = _SpanUsage(parent, ref, baggage)
        self.inner.on_start(span, parent_context)

    def _on_ending(self, span: Span) -> None:
        self.inner._on_ending(span)

    def on_end(self, span: ReadableSpan) -> None:
        try:
            span = self._with_usage(span)
        except Exception:
            # The span still goes out when accounting raises.
            logger.warning("LLM usage accounting failed; forwarding span as is", exc_info=True)
        self.inner.on_end(span)

    def _with_usage(self, span: ReadableSpan) -> ReadableSpan:
        this = self._spans.get(_key(span.context)) if span.context else None
        if this is None:
            return span
        attributes: Attributes = span.attributes or {}
        # One step, so an ancestor that ends on another thread has the whole call.
        with self._lock:
            found = this.attributes()
            cost = self._count_call(this, attributes)
            this.model = _model_inside(attributes)
            this.ended = True
        if cost is not None:
            found |= cost
            if self._events:
                # Sampled out or not, the call was billed.
                self._events.send(span, {**attributes, **cost}, this.baggage)
        # The span's own values win, except token totals: Pydantic AI's cover one agent
        # run, and these include its sub-agents.
        added = {
            name: value
            for name, value in found.items()
            if name not in attributes or name in (_INPUT_TOTAL, _OUTPUT_TOTAL)
        }
        return copy_span(span, {**attributes, **added}) if added else span

    def _count_call(
        self, this: _SpanUsage, attributes: Attributes
    ) -> dict[str, AttributeValue] | None:
        """Add a model call to its ancestors and return its cost. None for other spans."""
        if not _reports_usage(attributes):
            return None
        # An agent's usage is the sum of its calls. A remote agent has no calls here.
        summary = _is_agent(attributes) and this.usage_below
        call = _Call.read(attributes)
        this.mark_usage_above()
        if summary or not _used_tokens(attributes) or this.already_counted(call):
            return None
        this.counted = call
        cost: dict[str, AttributeValue] = {}
        if this.parent and not _model(attributes) and (model := this.parent.model_inside()):
            cost[sc.GEN_AI_REQUEST_MODEL] = model
        cost |= _price({**attributes, **cost})
        self._add_to_ancestors(this, call, {**attributes, **cost})
        return cost

    @staticmethod
    def _add_to_ancestors(this: _SpanUsage, call: _Call, attributes: Attributes) -> None:
        usage = {total: _number(attributes, name) for name, total in _TOTALS.items()}
        unpriced = attributes.get(UNPRICED_MODEL_ATTRIBUTE)
        ancestor = this.parent
        while ancestor:
            for name, value in usage.items():
                if value is not None:
                    ancestor.totals[name] += value  # type: ignore[assignment]
            if unpriced:
                ancestor.unpriced.add(str(unpriced))
            ancestor.last_call = call
            ancestor = ancestor.parent

    def shutdown(self) -> None:
        self.inner.shutdown()

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return self.inner.force_flush(timeout_millis)


class _Recorder(dict[str, AttributeValue]):
    """Collects what ``record_cost`` sets, for a span that is already read-only."""

    def set_attribute(self, key: str, value: str | int | float | bool) -> None:
        self[key] = value


def _reports_usage(attributes: Attributes) -> bool:
    return sc.GEN_AI_USAGE_INPUT_TOKENS in attributes or sc.GEN_AI_USAGE_OUTPUT_TOKENS in attributes


def _used_tokens(attributes: Attributes) -> bool:
    """False for a cached response, and for reading back one generated earlier."""
    fetched = attributes.get(sc.GEN_AI_OPERATION_NAME) == "fetch_response"
    return not (fetched or attributes.get(sc.GEN_AI_RESPONSE_CACHED))


def _is_agent(attributes: Attributes) -> bool:
    """An agent or workflow: ``invoke_agent``, ``invoke_workflow``."""
    return str(attributes.get(sc.GEN_AI_OPERATION_NAME, "")).startswith("invoke_")


def _model(attributes: Attributes) -> AttributeValue:
    return attributes.get(sc.GEN_AI_RESPONSE_MODEL) or attributes.get(sc.GEN_AI_REQUEST_MODEL)


def _model_inside(attributes: Attributes) -> AttributeValue:
    """The model a span's attributes name for calls inside it. An agent can use several."""
    return None if _is_agent(attributes) else _model(attributes)


def _price(attributes: Attributes) -> dict[str, AttributeValue]:
    """The call's cost, or the model's name (``unknown`` without one) when it has no price."""
    # Only prices the caller registered, so each cost is at the caller's own rate.
    model = _model(attributes) or "unknown"
    if not registered_model_pricing() or GEN_AI_COST_ATTRIBUTE in attributes:
        return {}
    recorder = _Recorder()
    try:
        cost = record_cost(recorder, registered_price(str(model)), _token_usage(attributes))
    except Exception:
        # The job keeps its tokens when a price is invalid, such as a string.
        logger.warning("Could not price a call to %s", model, exc_info=True)
        cost = None
    if cost is None:
        recorder[UNPRICED_MODEL_ATTRIBUTE] = str(model)
    return dict(recorder)


def _token_usage(attributes: Attributes) -> TokenUsage:
    def tokens(name: str) -> int:
        return int(_number(attributes, name) or 0)

    # Pydantic AI still uses the name the conventions had before `cache_write`.
    cache_write = tokens(sc.GEN_AI_USAGE_CACHE_WRITE_INPUT_TOKENS) or tokens(
        "gen_ai.usage.cache_creation.input_tokens"
    )
    return TokenUsage(
        # The conventions count cache writes as input; TokenUsage bills them on top.
        input_tokens=tokens(sc.GEN_AI_USAGE_INPUT_TOKENS) - cache_write,
        output_tokens=tokens(sc.GEN_AI_USAGE_OUTPUT_TOKENS),
        cached_input_tokens=tokens(sc.GEN_AI_USAGE_CACHE_READ_INPUT_TOKENS),
        cache_write_input_tokens=cache_write,
    )


def _key(context: SpanContext) -> tuple[int, int]:
    return context.trace_id, context.span_id


def _number(attributes: Attributes, name: str) -> float | None:
    value = attributes.get(name)
    return value if isinstance(value, int | float) else None
