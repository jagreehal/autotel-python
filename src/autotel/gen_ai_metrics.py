"""GenAI client metrics and evaluation events (OTel GenAI conventions)."""

from __future__ import annotations

from functools import lru_cache
from typing import Any

from opentelemetry import metrics
from opentelemetry.metrics import Counter, Histogram, MeterProvider
from opentelemetry.util.types import AttributeValue

from . import semconv_genai as sc
from .operation_context import current_agent_name

_INFERENCE = frozenset({"chat", "text_completion", "generate_content"})


def histogram(name: str) -> Histogram:
    """The histogram for a GenAI/MCP metric, shaped as the conventions define it."""
    return _histogram(metrics.get_meter_provider(), name)


def counter(name: str) -> Counter:
    """The counter for a GenAI/MCP metric, shaped as the conventions define it."""
    return _counter(metrics.get_meter_provider(), name)


@lru_cache(maxsize=256)
def _histogram(provider: MeterProvider, name: str) -> Histogram:
    _, unit, buckets = sc.METRICS[name]
    return provider.get_meter("autotel").create_histogram(
        name, unit=unit, explicit_bucket_boundaries_advisory=buckets
    )


@lru_cache(maxsize=256)
def _counter(provider: MeterProvider, name: str) -> Counter:
    _, unit, _ = sc.METRICS[name]
    return provider.get_meter("autotel").create_counter(name, unit=unit)


class GenAiMetrics:
    """Record GenAI client metrics. Build after ``init``.

    Inference operations (chat, text_completion, generate_content) record
    ``gen_ai.client.inference.duration``, the per-operation token histograms and
    the token usage counters; ``embeddings`` records the embeddings duration and
    input tokens; any other operation records ``gen_ai.client.operation.duration``.

    Example:
        >>> ai = GenAiMetrics()
        >>> ai.record_success("chat", "openai", "gpt-4o", 120, 40, duration=1.2)
    """

    def record_success(
        self,
        operation: str,
        provider: str,
        model: str,
        input_tokens: int,
        output_tokens: int,
        *,
        duration: float,
        response_model: str | None = None,
        modality: str = "unknown",
    ) -> None:
        attributes = _base(operation, provider, model, response_model)
        self._record(operation, attributes, duration, input_tokens, output_tokens, modality)

    def record_failure(
        self,
        operation: str,
        provider: str,
        model: str,
        *,
        duration: float,
        error_type: str,
    ) -> None:
        attributes = {**_base(operation, provider, model, None), sc.ERROR_TYPE: error_type}
        # The token histograms cover failed operations too, with 0 tokens.
        self._record(operation, attributes, duration, 0, 0, None)

    def _record(
        self,
        operation: str,
        attributes: dict[str, str],
        duration: float,
        input_tokens: int,
        output_tokens: int,
        modality: str | None,
    ) -> None:
        if operation == "embeddings":
            histogram(sc.GEN_AI_CLIENT_EMBEDDINGS_DURATION).record(duration, attributes)
            histogram(sc.GEN_AI_CLIENT_EMBEDDINGS_OPERATION_INPUT_TOKENS).record(
                input_tokens, attributes
            )
            return
        if operation not in _INFERENCE:
            histogram(sc.GEN_AI_CLIENT_OPERATION_DURATION).record(duration, attributes)
            return
        agent_name = current_agent_name()
        if agent_name:
            attributes = {**attributes, sc.GEN_AI_AGENT_NAME: agent_name}
        histogram(sc.GEN_AI_CLIENT_INFERENCE_DURATION).record(duration, attributes)
        histogram(sc.GEN_AI_CLIENT_INFERENCE_OPERATION_INPUT_TOKENS).record(
            input_tokens, attributes
        )
        histogram(sc.GEN_AI_CLIENT_INFERENCE_OPERATION_OUTPUT_TOKENS).record(
            output_tokens, attributes
        )
        if modality is not None:
            usage = {**attributes, sc.GEN_AI_TOKEN_MODALITY: modality}
            counter(sc.GEN_AI_CLIENT_INFERENCE_USAGE_INPUT_TOKENS).add(input_tokens, usage)
            counter(sc.GEN_AI_CLIENT_INFERENCE_USAGE_OUTPUT_TOKENS).add(output_tokens, usage)


def _base(operation: str, provider: str, model: str, response_model: str | None) -> dict[str, str]:
    attributes = {
        sc.GEN_AI_OPERATION_NAME: operation,
        sc.GEN_AI_PROVIDER_NAME: provider,
        sc.GEN_AI_REQUEST_MODEL: model,
    }
    if response_model:
        attributes[sc.GEN_AI_RESPONSE_MODEL] = response_model
    return attributes


def record_evaluation(
    ctx: Any,
    name: str,
    score: float | None = None,
    label: str | None = None,
    *,
    explanation: str | None = None,
    response_id: str | None = None,
    error_type: str | None = None,
) -> None:
    """Record a ``gen_ai.evaluation.result`` event on the GenAI span behind ``ctx``."""
    attributes: dict[str, AttributeValue] = {sc.GEN_AI_EVALUATION_NAME: name}
    for key, value in (
        (sc.GEN_AI_EVALUATION_SCORE_VALUE, score),
        (sc.GEN_AI_EVALUATION_SCORE_LABEL, label),
        (sc.GEN_AI_EVALUATION_EXPLANATION, explanation),
        (sc.GEN_AI_RESPONSE_ID, response_id),
        (sc.ERROR_TYPE, error_type),
    ):
        if value is not None:
            attributes[key] = value
    ctx.add_event(sc.GEN_AI_EVALUATION_RESULT_EVENT, attributes)
