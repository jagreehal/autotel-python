"""Semantic convention helpers for common instrumentation patterns.

These helpers provide pre-configured decorators that automatically add
OpenTelemetry semantic convention attributes for common operation types.
"""

import functools
import inspect
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from typing import Any, ParamSpec, TypeVar

from opentelemetry import trace as otel_trace
from opentelemetry.trace import SpanKind
from opentelemetry.util.types import AttributeValue

from .context import TraceContext
from .decorators import CTX_PARAM_NAMES, _rewrite_signature_without_ctx
from .instruments import measured, record_db_operation, record_http_client
from .operation_context import current_agent_name, run_in_operation_context
from .redaction import redact_url

P = ParamSpec("P")
R = TypeVar("R")

_PRODUCER_OPERATIONS = frozenset({"create", "publish", "send"})
_CONSUMER_OPERATIONS = frozenset({"consume", "deliver", "process", "receive"})


def _messaging_kind(operation: str | None) -> SpanKind:
    if operation in _PRODUCER_OPERATIONS:
        return SpanKind.PRODUCER
    if operation in _CONSUMER_OPERATIONS:
        return SpanKind.CONSUMER
    return SpanKind.CLIENT


_LEGACY_OPERATIONS = {"completion": "text_completion", "embedding": "embeddings"}


@contextmanager
def _llm_span(name: str, attributes: Mapping[str, AttributeValue]) -> Iterator[TraceContext]:
    """A CLIENT span for one LLM call, with ``error.type`` when the call raises."""
    tracer = otel_trace.get_tracer(__name__)
    with (
        run_in_operation_context(name),
        tracer.start_as_current_span(name, kind=SpanKind.CLIENT) as span,
    ):
        for key, value in {"gen_ai.agent.name": current_agent_name(), **attributes}.items():
            if value is not None:
                primitive = isinstance(value, str | bool | int | float)
                span.set_attribute(key, value if primitive else str(value))
        try:
            yield TraceContext(span)
        except Exception as e:
            span.set_attribute("error.type", type(e).__qualname__)
            raise


def trace_llm(
    model: str,
    operation: str = "chat",
    system: str | None = None,
    attributes: dict[str, Any] | None = None,
    name: str | None = None,
    *,
    provider: str | None = None,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """
    Trace LLM/AI operations with Gen AI semantic conventions.

    Automatically adds OpenTelemetry semantic convention attributes for
    generative AI operations. Use this to instrument calls to LLM providers
    like OpenAI, Anthropic, Cohere, etc.

    Semantic conventions automatically added:
    - gen_ai.request.model: The model identifier (e.g., "gpt-4-turbo", "claude-3-opus")
    - gen_ai.operation.name: The operation type (e.g., "chat", "text_completion", "embeddings")
    - gen_ai.provider.name: The provider (e.g., "openai", "anthropic", "aws.bedrock")

    The span is a CLIENT span named ``{operation} {model}``.

    Args:
        model: Model identifier (e.g., "gpt-4-turbo", "claude-3-opus")
        operation: ``gen_ai.operation.name`` (default: "chat"). Well-known values
            include "chat", "text_completion", "generate_content" and "embeddings";
            the older "completion" and "embedding" are mapped to them.
        system: Deprecated alias of ``provider``.
        attributes: Additional custom attributes to add to the span
        name: Optional custom span name (defaults to ``{operation} {model}``)
        provider: ``gen_ai.provider.name`` (e.g., "openai", "anthropic", "aws.bedrock")

    Returns:
        Decorator function that wraps the target function with LLM tracing

    Example:
        >>> from autotel import trace_llm
        >>> import openai
        >>>
        >>> @trace_llm(model="gpt-4-turbo", operation="chat", provider="openai")
        >>> async def generate_response(ctx, prompt: str):
        ...     response = await openai.chat.completions.create(
        ...         model="gpt-4-turbo",
        ...         messages=[{"role": "user", "content": prompt}]
        ...     )
        ...     # Add token usage metrics
        ...     ctx.set_attribute("gen_ai.usage.output_tokens",
        ...                       response.usage.completion_tokens)
        ...     ctx.set_attribute("gen_ai.usage.input_tokens",
        ...                       response.usage.prompt_tokens)
        ...     return response.choices[0].message.content

        >>> # Without ctx parameter (attributes set automatically, no manual additions)
        >>> @trace_llm(model="text-embedding-3-small", operation="embeddings", provider="openai")
        >>> async def embed_text(text: str):
        ...     return await openai.embeddings.create(
        ...         model="text-embedding-3-small",
        ...         input=text
        ...     )

    Best Practices:
        - Add token usage with gen_ai.usage.* attributes
        - Add request/response metadata with gen_ai.request.* and gen_ai.response.*
        - Consider adding gen_ai.request.temperature, gen_ai.request.max_tokens, etc.
    """

    gen_ai_operation = _LEGACY_OPERATIONS.get(operation, operation)
    span_name = name or f"{gen_ai_operation} {model}"
    span_attributes = {
        "gen_ai.request.model": model,
        "gen_ai.operation.name": gen_ai_operation,
        "gen_ai.provider.name": provider or system,
        **(attributes or {}),
    }

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        # Detect if function expects ctx parameter
        params = list(inspect.signature(func).parameters)
        needs_ctx = bool(params) and params[0] in CTX_PARAM_NAMES

        @functools.wraps(func)
        async def async_wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            with _llm_span(span_name, span_attributes) as ctx:
                call = functools.partial(func, ctx) if needs_ctx else func  # type: ignore[arg-type]
                return await call(*args, **kwargs)  # type: ignore[no-any-return, misc]

        @functools.wraps(func)
        def sync_wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            with _llm_span(span_name, span_attributes) as ctx:
                call = functools.partial(func, ctx) if needs_ctx else func  # type: ignore[arg-type]
                return call(*args, **kwargs)

        wrapper = async_wrapper if inspect.iscoroutinefunction(func) else sync_wrapper
        if needs_ctx:
            _rewrite_signature_without_ctx(wrapper, func)
        return wrapper  # type: ignore[return-value]

    return decorator


def trace_db(
    system: str,
    operation: str | None = None,
    db_name: str | None = None,
    collection: str | None = None,
    attributes: dict[str, Any] | None = None,
    name: str | None = None,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """
    Trace database operations with DB semantic conventions.

    Automatically adds OpenTelemetry semantic convention attributes for
    database operations. Use this to instrument SQL queries, NoSQL operations,
    cache access, and ORM calls.

    Semantic conventions automatically added:
    - db.system: Database system identifier
    - db.operation: Operation type (e.g., "SELECT", "INSERT", "find", "get")
    - db.name: Database name
    - db.collection.name: Collection/table name (for NoSQL databases)

    Args:
        system: Database system (e.g., "postgresql", "mongodb", "redis", "mysql")
        operation: Operation type (e.g., "SELECT", "INSERT", "find", "get")
        db_name: Database name
        collection: Collection or table name (primarily for NoSQL)
        attributes: Additional custom attributes to add to the span
        name: Optional custom span name (defaults to function name)

    Returns:
        Decorator function that wraps the target function with DB tracing

    Example:
        >>> from autotel import trace_db
        >>> import asyncpg
        >>>
        >>> @trace_db(system="postgresql", operation="SELECT", db_name="production")
        >>> async def get_user(ctx, user_id: str):
        ...     conn = await asyncpg.connect(DATABASE_URL)
        ...     # Add query details
        ...     ctx.set_attribute("db.query.text", "SELECT * FROM users WHERE id = $1")
        ...     ctx.set_attribute("db.collection.name", "users")
        ...     result = await conn.fetchrow("SELECT * FROM users WHERE id = $1", user_id)
        ...     await conn.close()
        ...     return result

        >>> # NoSQL example
        >>> @trace_db(
        ...     system="mongodb",
        ...     operation="find",
        ...     db_name="app_db",
        ...     collection="orders"
        ... )
        >>> async def find_orders(ctx, customer_id: str):
        ...     return await db.orders.find({"customer_id": customer_id}).to_list()

        >>> # Redis example
        >>> @trace_db(system="redis", operation="get")
        >>> async def get_cache(ctx, key: str):
        ...     ctx.set_attribute("db.redis.key", key)
        ...     return await redis.get(key)

    Best Practices:
        - Add db.statement for SQL queries (sanitized, no PII)
        - Add db.collection.name for table/collection names
        - Add db.redis.key for Redis operations
        - Add execution time metrics if available
        - Sanitize SQL/queries to remove sensitive data
    """

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        # Detect if function expects ctx parameter
        sig = inspect.signature(func)
        params = list(sig.parameters.keys())
        needs_ctx = len(params) > 0 and params[0] in CTX_PARAM_NAMES

        # Infer span name
        span_name = name or func.__name__

        if inspect.iscoroutinefunction(func):

            @functools.wraps(func)
            async def async_wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
                tracer = otel_trace.get_tracer(__name__)
                with (
                    run_in_operation_context(span_name),
                    tracer.start_as_current_span(span_name, kind=SpanKind.CLIENT) as span,
                    measured(
                        record_db_operation,
                        {
                            "db.system.name": system,
                            "db.operation.name": operation,
                            "db.namespace": db_name,
                            "db.collection.name": collection,
                        },
                    ),
                ):
                    # Add semantic convention attributes
                    span.set_attribute("db.system.name", system)
                    if operation:
                        span.set_attribute("db.operation.name", operation)
                    if db_name:
                        span.set_attribute("db.namespace", db_name)
                    if collection:
                        span.set_attribute("db.collection.name", collection)

                    # Add custom attributes if provided
                    if attributes:
                        for key, value in attributes.items():
                            if isinstance(value, str | bool | int | float):
                                span.set_attribute(key, value)
                            else:
                                span.set_attribute(key, str(value))

                    if needs_ctx:
                        ctx = TraceContext(span)
                        result = await func(ctx, *args, **kwargs)  # type: ignore[arg-type]
                        return result  # type: ignore[no-any-return]
                    result = await func(*args, **kwargs)
                    return result  # type: ignore[no-any-return]

            if needs_ctx:
                _rewrite_signature_without_ctx(async_wrapper, func)
            return async_wrapper  # type: ignore[return-value]
        else:

            @functools.wraps(func)
            def sync_wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
                tracer = otel_trace.get_tracer(__name__)
                with (
                    run_in_operation_context(span_name),
                    tracer.start_as_current_span(span_name, kind=SpanKind.CLIENT) as span,
                    measured(
                        record_db_operation,
                        {
                            "db.system.name": system,
                            "db.operation.name": operation,
                            "db.namespace": db_name,
                            "db.collection.name": collection,
                        },
                    ),
                ):
                    # Add semantic convention attributes
                    span.set_attribute("db.system.name", system)
                    if operation:
                        span.set_attribute("db.operation.name", operation)
                    if db_name:
                        span.set_attribute("db.namespace", db_name)
                    if collection:
                        span.set_attribute("db.collection.name", collection)

                    # Add custom attributes if provided
                    if attributes:
                        for key, value in attributes.items():
                            if isinstance(value, str | bool | int | float):
                                span.set_attribute(key, value)
                            else:
                                span.set_attribute(key, str(value))

                    if needs_ctx:
                        ctx = TraceContext(span)
                        result = func(ctx, *args, **kwargs)  # type: ignore[arg-type]
                        return result
                    result = func(*args, **kwargs)
                    return result

            if needs_ctx:
                _rewrite_signature_without_ctx(sync_wrapper, func)
            return sync_wrapper

    return decorator


def trace_http(
    method: str | None = None,
    url: str | None = None,
    attributes: dict[str, Any] | None = None,
    name: str | None = None,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """
    Trace HTTP client operations with HTTP semantic conventions.

    Automatically adds OpenTelemetry semantic convention attributes for
    HTTP client requests. Use this to instrument API calls, microservice
    communication, and external HTTP requests.

    Semantic conventions automatically added:
    - http.request.method: HTTP method (GET, POST, etc.)
    - url.full: Full URL being requested

    Args:
        method: HTTP method (e.g., "GET", "POST", "PUT", "DELETE")
        url: Full URL or URL template (e.g., "https://api.example.com/users/{id}")
        attributes: Additional custom attributes to add to the span
        name: Optional custom span name (defaults to function name)

    Returns:
        Decorator function that wraps the target function with HTTP client tracing

    Example:
        >>> from autotel import trace_http
        >>> import httpx
        >>>
        >>> @trace_http(method="GET", url="https://api.github.com/users/{username}")
        >>> async def get_github_user(ctx, username: str):
        ...     url = f"https://api.github.com/users/{username}"
        ...     async with httpx.AsyncClient() as client:
        ...         response = await client.get(url)
        ...         # Add response details
        ...         ctx.set_attribute("http.response.status_code", response.status_code)
        ...         ctx.set_attribute("http.response.body.size", len(response.content))
        ...         response.raise_for_status()
        ...         return response.json()

        >>> # POST example
        >>> @trace_http(method="POST", url="https://api.stripe.com/v1/charges")
        >>> async def create_charge(ctx, data: dict[str, Any]):
        ...     async with httpx.AsyncClient() as client:
        ...         response = await client.post(
        ...             "https://api.stripe.com/v1/charges",
        ...             json=data
        ...         )
        ...         ctx.set_attribute("http.response.status_code", response.status_code)
        ...         return response.json()

    Best Practices:
        - Add http.response.status_code for the response status
        - Add http.request.body.size and http.response.body.size for payload sizes
        - Add url.full with the actual URL (can use templates in decorator)
        - Add http.route for the route template (e.g., "/users/{id}")
        - Avoid logging sensitive data in URLs (credentials, tokens, etc.)
    """

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        # Detect if function expects ctx parameter
        sig = inspect.signature(func)
        params = list(sig.parameters.keys())
        needs_ctx = len(params) > 0 and params[0] in CTX_PARAM_NAMES

        # Infer span name
        span_name = name or func.__name__

        if inspect.iscoroutinefunction(func):

            @functools.wraps(func)
            async def async_wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
                tracer = otel_trace.get_tracer(__name__)
                with (
                    run_in_operation_context(span_name),
                    tracer.start_as_current_span(span_name, kind=SpanKind.CLIENT) as span,
                    measured(record_http_client, {"http.request.method": method}),
                ):
                    # Add semantic convention attributes
                    if method:
                        span.set_attribute("http.request.method", method)
                    if url:
                        span.set_attribute("url.full", redact_url(url))

                    # Add custom attributes if provided
                    if attributes:
                        for key, value in attributes.items():
                            if isinstance(value, str | bool | int | float):
                                span.set_attribute(key, value)
                            else:
                                span.set_attribute(key, str(value))

                    if needs_ctx:
                        ctx = TraceContext(span)
                        result = await func(ctx, *args, **kwargs)  # type: ignore[arg-type]
                        return result  # type: ignore[no-any-return]
                    result = await func(*args, **kwargs)
                    return result  # type: ignore[no-any-return]

            if needs_ctx:
                _rewrite_signature_without_ctx(async_wrapper, func)
            return async_wrapper  # type: ignore[return-value]
        else:

            @functools.wraps(func)
            def sync_wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
                tracer = otel_trace.get_tracer(__name__)
                with (
                    run_in_operation_context(span_name),
                    tracer.start_as_current_span(span_name, kind=SpanKind.CLIENT) as span,
                    measured(record_http_client, {"http.request.method": method}),
                ):
                    # Add semantic convention attributes
                    if method:
                        span.set_attribute("http.request.method", method)
                    if url:
                        span.set_attribute("url.full", redact_url(url))

                    # Add custom attributes if provided
                    if attributes:
                        for key, value in attributes.items():
                            if isinstance(value, str | bool | int | float):
                                span.set_attribute(key, value)
                            else:
                                span.set_attribute(key, str(value))

                    if needs_ctx:
                        ctx = TraceContext(span)
                        result = func(ctx, *args, **kwargs)  # type: ignore[arg-type]
                        return result
                    result = func(*args, **kwargs)
                    return result

            if needs_ctx:
                _rewrite_signature_without_ctx(sync_wrapper, func)
            return sync_wrapper

    return decorator


def trace_messaging(
    system: str,
    operation: str | None = None,
    destination: str | None = None,
    attributes: dict[str, Any] | None = None,
    name: str | None = None,
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """
    Trace messaging operations with Messaging semantic conventions.

    Automatically adds OpenTelemetry semantic convention attributes for
    messaging system operations. Use this to instrument Kafka, RabbitMQ,
    SQS, and other message queue operations.

    Semantic conventions automatically added:
    - messaging.system: Messaging system identifier
    - messaging.operation: Operation type (publish, receive, process)
    - messaging.destination.name: Queue/topic name

    Args:
        system: Messaging system (e.g., "kafka", "rabbitmq", "sqs", "redis_streams")
        operation: Operation type. Common values:
            - "publish": Publishing a message
            - "receive": Receiving a message
            - "process": Processing a received message
            - "create": Creating a queue/topic
        destination: Queue, topic, or channel name
        attributes: Additional custom attributes to add to the span
        name: Optional custom span name (defaults to function name)

    Returns:
        Decorator function that wraps the target function with messaging tracing

    Example:
        >>> from autotel import trace_messaging
        >>> from kafka import KafkaProducer
        >>>
        >>> @trace_messaging(
        ...     system="kafka",
        ...     operation="publish",
        ...     destination="order-events"
        ... )
        >>> async def publish_order_event(ctx, order_id: str, event_data: dict[str, Any]):
        ...     producer = KafkaProducer(bootstrap_servers=['localhost:9092'])
        ...     # Add message details
        ...     ctx.set_attribute("messaging.message.id", order_id)
        ...     ctx.set_attribute("messaging.message.payload_size_bytes", len(str(event_data)))
        ...     producer.send('order-events', value=event_data)
        ...     producer.flush()

        >>> # Consumer example
        >>> @trace_messaging(
        ...     system="rabbitmq",
        ...     operation="receive",
        ...     destination="notifications"
        ... )
        >>> async def consume_notification(ctx, message):
        ...     ctx.set_attribute("messaging.message.id", message.message_id)
        ...     ctx.set_attribute("messaging.rabbitmq.routing_key", message.routing_key)
        ...     await process_notification(message.body)

        >>> # SQS example
        >>> @trace_messaging(
        ...     system="sqs",
        ...     operation="process",
        ...     destination="task-queue"
        ... )
        >>> async def process_task(ctx, message):
        ...     ctx.set_attribute("messaging.message.id", message['MessageId'])
        ...     await execute_task(message['Body'])

    Best Practices:
        - Add messaging.message.id for message identifiers
        - Add messaging.message.payload_size_bytes for message size
        - Add messaging.batch.message_count for batch operations
        - Add system-specific attributes (e.g., messaging.kafka.partition)
        - Add messaging.message.conversation_id for correlated messages
    """

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        # Detect if function expects ctx parameter
        sig = inspect.signature(func)
        params = list(sig.parameters.keys())
        needs_ctx = len(params) > 0 and params[0] in CTX_PARAM_NAMES

        # Infer span name
        span_name = name or func.__name__

        if inspect.iscoroutinefunction(func):

            @functools.wraps(func)
            async def async_wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
                tracer = otel_trace.get_tracer(__name__)
                with (
                    run_in_operation_context(span_name),
                    tracer.start_as_current_span(
                        span_name, kind=_messaging_kind(operation)
                    ) as span,
                ):
                    # Add semantic convention attributes
                    span.set_attribute("messaging.system", system)
                    if operation:
                        span.set_attribute("messaging.operation", operation)
                    if destination:
                        span.set_attribute("messaging.destination.name", destination)

                    # Add custom attributes if provided
                    if attributes:
                        for key, value in attributes.items():
                            if isinstance(value, str | bool | int | float):
                                span.set_attribute(key, value)
                            else:
                                span.set_attribute(key, str(value))

                    if needs_ctx:
                        ctx = TraceContext(span)
                        result = await func(ctx, *args, **kwargs)  # type: ignore[arg-type]
                        return result  # type: ignore[no-any-return]
                    result = await func(*args, **kwargs)
                    return result  # type: ignore[no-any-return]

            if needs_ctx:
                _rewrite_signature_without_ctx(async_wrapper, func)
            return async_wrapper  # type: ignore[return-value]
        else:

            @functools.wraps(func)
            def sync_wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
                tracer = otel_trace.get_tracer(__name__)
                with (
                    run_in_operation_context(span_name),
                    tracer.start_as_current_span(
                        span_name, kind=_messaging_kind(operation)
                    ) as span,
                ):
                    # Add semantic convention attributes
                    span.set_attribute("messaging.system", system)
                    if operation:
                        span.set_attribute("messaging.operation", operation)
                    if destination:
                        span.set_attribute("messaging.destination.name", destination)

                    # Add custom attributes if provided
                    if attributes:
                        for key, value in attributes.items():
                            if isinstance(value, str | bool | int | float):
                                span.set_attribute(key, value)
                            else:
                                span.set_attribute(key, str(value))

                    if needs_ctx:
                        ctx = TraceContext(span)
                        result = func(ctx, *args, **kwargs)  # type: ignore[arg-type]
                        return result
                    result = func(*args, **kwargs)
                    return result

            if needs_ctx:
                _rewrite_signature_without_ctx(sync_wrapper, func)
            return sync_wrapper

    return decorator
