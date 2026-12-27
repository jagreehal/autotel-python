"""GenAI token cost estimation helpers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

GEN_AI_COST_ATTRIBUTE = "gen_ai.usage.cost.usd"
PRICE_AS_OF_ATTRIBUTE = "gen_ai.usage.cost.price_as_of"
UNPRICED_MODEL_ATTRIBUTE = "gen_ai.usage.cost.unpriced_model"
COST_EVIDENCE_ATTRIBUTE = "autotel.evidence.cost"


class AttributeSetter(Protocol):
    """Small protocol for TraceContext-like objects."""

    def set_attribute(self, key: str, value: str | int | float | bool) -> None:
        """Set one span attribute."""


@dataclass(frozen=True)
class ModelPricing:
    """Pricing for a model in USD per one million tokens.

    ``as_of`` is the date the price was read (``YYYY-MM-DD``), recorded next to
    each cost. ``source`` says where it came from, such as a price page.
    """

    input_per_1m: float
    output_per_1m: float
    cached_input_per_1m: float | None = None
    cache_write_per_1m: float | None = None
    as_of: str | None = None
    source: str | None = None


@dataclass(frozen=True)
class TokenUsage:
    """Token counts for a single LLM call.

    ``cached_input_tokens`` is part of ``input_tokens``; ``cache_write_input_tokens``
    is billed on top of it.
    """

    input_tokens: int = 0
    output_tokens: int = 0
    cached_input_tokens: int = 0
    cache_write_input_tokens: int = 0


MODEL_PRICING: dict[str, ModelPricing] = {
    # OpenAI
    "gpt-4o": ModelPricing(input_per_1m=2.5, output_per_1m=10),
    "gpt-4o-mini": ModelPricing(input_per_1m=0.15, output_per_1m=0.6),
    "gpt-4.1": ModelPricing(input_per_1m=2, output_per_1m=8),
    "gpt-4.1-mini": ModelPricing(input_per_1m=0.4, output_per_1m=1.6),
    "gpt-4.1-nano": ModelPricing(input_per_1m=0.1, output_per_1m=0.4),
    "o3-mini": ModelPricing(input_per_1m=1.1, output_per_1m=4.4),
    # Anthropic Claude
    "claude-opus-4": ModelPricing(input_per_1m=15, output_per_1m=75),
    "claude-sonnet-4": ModelPricing(input_per_1m=3, output_per_1m=15),
    "claude-3-5-sonnet": ModelPricing(input_per_1m=3, output_per_1m=15),
    "claude-3-5-haiku": ModelPricing(input_per_1m=0.8, output_per_1m=4),
    "claude-3-opus": ModelPricing(input_per_1m=15, output_per_1m=75),
    "claude-3-haiku": ModelPricing(input_per_1m=0.25, output_per_1m=1.25),
    # Google Gemini
    "gemini-1.5-pro": ModelPricing(input_per_1m=1.25, output_per_1m=5),
    "gemini-1.5-flash": ModelPricing(input_per_1m=0.075, output_per_1m=0.3),
    "gemini-2.0-flash": ModelPricing(input_per_1m=0.1, output_per_1m=0.4),
}


_registered: dict[str, ModelPricing] = {}


def register_model_pricing(pricing: dict[str, ModelPricing]) -> None:
    """
    Set prices for the whole process, over the built-in ones. Later calls win.

    Key by model family: ``"gpt-oss-120b"`` covers ``openai.gpt-oss-120b-1:0`` and
    the ``eu.`` and ``us.`` inference profiles. The longest key wins, so give each size
    of a model its own.

    Example:
        >>> register_model_pricing({
        ...     "gpt-oss-120b": ModelPricing(0.18, 0.7, as_of="2026-12-26", source="price list"),
        ... })
    """
    _registered.update(pricing)


def registered_model_pricing() -> dict[str, ModelPricing]:
    """The prices set with ``register_model_pricing``."""
    return dict(_registered)


def estimate_llm_cost(
    model: str,
    usage: TokenUsage | dict[str, int],
    *,
    pricing: dict[str, ModelPricing] | None = None,
) -> float | None:
    """
    Estimate USD cost for a model call from token usage.

    Matching is exact first, then by longest pricing-key prefix so versioned
    model ids can resolve to a base model entry. Vendor and region prefixes
    (``eu.anthropic.``, ``publishers/.../``) are peeled off until one matches.
    """
    price = _resolve_pricing({**MODEL_PRICING, **_registered, **(pricing or {})}, model)
    return None if price is None else _cost(price, usage)


def _cost(price: ModelPricing, usage: TokenUsage | dict[str, int]) -> float:
    token_usage = _coerce_usage(usage)
    cached_input = max(0, token_usage.cached_input_tokens)
    billed_input = max(0, token_usage.input_tokens - cached_input)
    cached_rate = _rate(price.cached_input_per_1m, price)
    write_rate = _rate(price.cache_write_per_1m, price)

    cost = (
        (billed_input / 1_000_000) * price.input_per_1m
        + (cached_input / 1_000_000) * cached_rate
        + (max(0, token_usage.cache_write_input_tokens) / 1_000_000) * write_rate
        + (token_usage.output_tokens / 1_000_000) * price.output_per_1m
    )
    return round(cost, 6)


def _rate(rate: float | None, price: ModelPricing) -> float:
    return price.input_per_1m if rate is None else rate


def record_llm_cost(
    ctx: AttributeSetter,
    model: str,
    usage: TokenUsage | dict[str, int],
    *,
    pricing: dict[str, ModelPricing] | None = None,
) -> float | None:
    """
    Estimate LLM call cost and record it on a TraceContext-like object.

    ``autotel.evidence.cost`` is ``estimated`` next to a cost, and ``unobservable``
    when the model has no price, so an unpriced call can't pass for a free one.
    """
    table = {**MODEL_PRICING, **_registered, **(pricing or {})}
    return record_cost(ctx, _resolve_pricing(table, model), usage)


def record_cost(
    ctx: AttributeSetter,
    price: ModelPricing | None,
    usage: TokenUsage | dict[str, int],
) -> float | None:
    """``record_llm_cost`` at a price already looked up."""
    if price is None:
        ctx.set_attribute(COST_EVIDENCE_ATTRIBUTE, "unobservable")
        return None
    cost = _cost(price, usage)
    ctx.set_attribute(GEN_AI_COST_ATTRIBUTE, cost)
    ctx.set_attribute(COST_EVIDENCE_ATTRIBUTE, "estimated")
    if price.as_of:
        ctx.set_attribute(PRICE_AS_OF_ATTRIBUTE, price.as_of)
    return cost


def _resolve_pricing(table: dict[str, ModelPricing], model: str) -> ModelPricing | None:
    # The least-stripped match wins, so an id the table knows is never reinterpreted.
    candidate: str | None = model
    while candidate is not None:
        price = _match_pricing(table, candidate)
        if price:
            return price
        candidate = _strip_vendor_prefix(candidate)
    return None


def registered_price(model: str) -> ModelPricing | None:
    """The caller's own price for ``model``.

    None when a list price is the closer match: a price for ``gpt-4.1`` is not one
    for ``gpt-4.1-mini``.
    """
    price = _resolve_pricing({**MODEL_PRICING, **_registered}, model)
    return price if any(price is own for own in _registered.values()) else None


def _strip_vendor_prefix(model: str) -> str | None:
    if "/" in model:
        return model.rsplit("/", 1)[1]
    head, dot, rest = model.partition(".")
    # A digit means a version, not a vendor: "gpt-4.1-mini" stays whole.
    if not dot or not head or (head != "ai21" and any(c.isdigit() for c in head)):
        return None
    return rest


def _match_pricing(table: dict[str, ModelPricing], model: str) -> ModelPricing | None:
    exact = table.get(model)
    if exact:
        return exact

    best: ModelPricing | None = None
    best_length = 0
    for key, value in table.items():
        if model.startswith(key) and len(key) > best_length:
            best = value
            best_length = len(key)
    return best


def _coerce_usage(usage: TokenUsage | dict[str, int]) -> TokenUsage:
    if isinstance(usage, TokenUsage):
        return usage

    return TokenUsage(
        input_tokens=usage.get("input_tokens", usage.get("inputTokens", 0)),
        output_tokens=usage.get("output_tokens", usage.get("outputTokens", 0)),
        cached_input_tokens=usage.get(
            "cached_input_tokens",
            usage.get("cachedInputTokens", 0),
        ),
        cache_write_input_tokens=usage.get(
            "cache_write_input_tokens",
            usage.get("cacheWriteInputTokens", 0),
        ),
    )
