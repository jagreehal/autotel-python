# autotel

Write Once, Observe Everywhere: OpenTelemetry for Python.

- One-line initialization with `init()` and `@trace` decorator
- OTLP-first design with subscribers for PostHog, Slack, Webhook, and custom destinations
- Production features: adaptive sampling, rate limiting, circuit breakers, PII redaction
- Automatic enrichment: service metadata and trace context flow into spans, metrics, logs, and events

OpenTelemetry requires significant boilerplate. autotel provides a simpler API while maintaining full control over your telemetry.

```bash
pip install autotel
# or
uv add autotel
```

## Quick Start

### 1. Initialize once at startup

```python
from autotel import init

init(service="checkout-api")
```

**Configuration options:**
- Environment variables: `OTEL_SERVICE_NAME`, `OTEL_EXPORTER_OTLP_ENDPOINT`, etc.
- `OTEL_*` variables override parameters, so deployments need no code change
- An endpoint turns on traces, metrics and logs
- Defaults to `http://localhost:4318`

### 2. Instrument code with `@trace`

```python
from autotel import trace


@trace
async def create_user(ctx, data: dict):
    ctx.set_attribute("user.email", data["email"])
    user = await db.users.create(data)
    return user
```

- `ctx` parameter is auto-detected for span operations
- Errors are recorded automatically
- Works with sync and async functions

### 3. Track product events

```python
import os

from autotel import init, track
from autotel.subscribers import PostHogSubscriber

init(service="checkout-api", subscribers=[PostHogSubscriber(api_key=os.environ["POSTHOG_KEY"])])


@trace
async def process_order(ctx, order):
    track("order.completed", {"amount": order.total})
    return await charge(order)
```

Every span, metric, log, and event includes `traceId`, `spanId`, `operation.name`, `service.version`, and `deployment.environment` automatically.

## Configuration: minimal vs advanced

The happy path is genuinely one line:

```python
init(service="checkout-api")  # reads OTEL_* env vars
init(service="checkout-api", endpoint="https://otlp.example.com")
```

`init()` accepts many more parameters, but **you only reach for them when a
specific need shows up** — the defaults are sensible and quiet. The breadth
isn't complexity for its own sake: it's where the value compounds. The same
`init()` call is the single place you later opt into product events, automatic
enrichment, adaptive sampling, PII redaction, and custom export pipelines —
without rewiring anything you already wrote.

Common advanced knobs:

| Need | Parameter |
|---|---|
| Print spans to the console while developing | `debug=True` (opt-in; off by default) |
| Local visualization via autotel-devtools | `devtools=True` |
| Product analytics / alerting destinations | `subscribers=[...]` |
| Redact PII from span attributes | `attribute_redactor="default"` (or `strict`/`pci-dss`) |
| Tail / adaptive sampling | `sampler=AdaptiveSampler(...)` |
| Drop or rename completed spans | `span_filter=...`, `span_name_normalizer="rest-api"` |
| Immediate export (serverless) | `auto_flush=True`, `span_processor_mode="simple"` |

See the full, grouped reference in [docs/configuration.md](docs/configuration.md).

## Less boilerplate

OpenTelemetry requires substantial boilerplate. Real-world examples show 60-90% of code is instrumentation, not business logic.

### Real Example: Flask + OTLP

**Without autotel** (80+ lines of setup + 25+ lines per endpoint):

```python
# 80+ lines of imports and setup
from opentelemetry import trace, metrics
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.metrics import MeterProvider
# ... 15+ more imports

# Manual resource setup
resource = Resource.create(
    {
        "service.name": "my-service",
        "deployment.environment": "production",
    }
)

# Manual tracer setup
trace_provider = TracerProvider(resource=resource)
span_exporter = OTLPSpanExporter()
trace_provider.add_span_processor(BatchSpanProcessor(span_exporter))
trace.set_tracer_provider(trace_provider)
tracer = trace.get_tracer(__name__)

# Manual metrics setup
metric_exporter = OTLPMetricExporter()
metric_reader = PeriodicExportingMetricReader(metric_exporter)
meter_provider = MeterProvider(resource=resource, metric_readers=[metric_reader])
metrics.set_meter_provider(meter_provider)
meter = metrics.get_meter(__name__)

# Manual metric creation
request_counter = meter.create_counter("http.requests")
latency_histogram = meter.create_histogram("http.duration")
# ... more setup


@app.route("/api/orders", methods=["POST"])
def create_order():
    started = time.perf_counter()

    # Manual span creation (10+ lines per endpoint!)
    with tracer.start_as_current_span(
        "create_order",
        attributes={
            "http.method": "POST",
            "http.route": "/api/orders",
        },
    ) as span:
        data = request.get_json()

        # Manual attribute setting
        span.set_attribute("order.items", len(data["items"]))
        span.set_attribute("order.total", data["total"])

        # Nested span for database call
        with tracer.start_as_current_span(
            "db.insert", attributes={"db.system": "postgresql"}
        ) as db_span:
            order = db.orders.create(data)
            db_span.set_attribute("db.statement", "INSERT INTO orders")

        # Manual metric recording
        latency_ms = (time.perf_counter() - started) * 1000
        latency_histogram.record(latency_ms, {"route": "/api/orders"})
        request_counter.add(1, {"route": "/api/orders", "status": "200"})

        return {"order_id": order.id}
```

**With autotel** (3 lines of setup + 0 lines per endpoint):

```python
import autotel

# One-line setup replaces 80+ lines!
autotel.init(service="my-service", instrumentation=["flask"])

# Your endpoint - that's it! No manual instrumentation needed.
@app.route("/api/orders", methods=["POST"])
def create_order():
    data = request.get_json()
    order = db.orders.create(data)

    # Optional: add custom business attributes
    autotel.track("order.created", {
        "order_id": order.id,
        "total": data["total"]
    })

    return {"order_id": order.id}

autotel automatically:
- Creates spans for HTTP requests (via Flask instrumentation)
- Adds semantic attributes (http.request.method, http.route, http.response.status_code)
- Tracks latency as metrics
- Captures errors with stack traces
- Propagates context to database calls
- No manual span creation, attribute setting, or metric recording
```

Result: 95% less code (from 130+ lines to 6 lines)

### Context Propagation Nightmare → Zero Lines

**Without autotel** (135 lines for MCP context propagation):

```python
# Custom decorator to extract context from _meta (40 lines)
def with_otel_context_from_meta(func):
    @functools.wraps(func)
    async def wrapper(*args, **kwargs):
        meta = kwargs.get("_meta")
        ctx = extract_otel_context_from_meta(meta)
        token = context.attach(ctx)
        try:
            return await func(*args, **kwargs)
        finally:
            context.detach(token)

    # ... handle sync functions too
    return wrapper


# Custom wrapper class to inject context (35 lines)
class TracedMCPServer:
    def __init__(self, server):
        self._server = server

    async def call_tool(self, tool_name: str, arguments: dict):
        arguments["_meta"] = inject_otel_context_to_meta()
        return await self._server.call_tool(tool_name, arguments)

    # ... more plumbing


# Usage - still requires manual work!
@with_otel_context_from_meta  # Must decorate every tool
async def my_mcp_tool(query: str, _meta: dict = None):
    # Finally, your business logic
    return process(query)


traced_server = TracedMCPServer(server)  # Must wrap every server
```

**With autotel** (0 lines - automatic):

```python
autotel.init(service="mcp-server", instrumentation=["mcp"])

# Just write your tool - context propagates automatically!
async def my_mcp_tool(query: str):
    return process(query)

autotel automatically:
- Extracts context from _meta fields
- Injects context into outgoing calls
- Handles both sync and async
- Works across HTTP, stdio, SSE
- Follows the OTel MCP semantic conventions: `tools/call get_weather` CLIENT and
  SERVER spans, `mcp.client.operation.duration`, `mcp.server.operation.duration`
  and the session durations. With the `mcp` SDK 2.x it covers requests and
  notifications in both directions
- Records tool arguments, tool results and prompt variables only when you opt in:
  `enable_mcp_auto_instrumentation(config=McpInstrumentationConfig(capture_args=True, capture_results=True))`

Need lower-level access? Use the MCP helpers directly:
- `inject_otel_context_to_meta()` / `extract_otel_context_from_meta()` for manual propagation
- `instrument_mcp_client(client)` to auto-inject `_meta` on outbound calls
- `instrument_mcp_server(server)` to extract parent context for tool handlers

**fastmcp / agents.mcp (transport-agnostic)**

```python
from autotel import init

# Enable auto-patching for MCP clients/servers (stdio/HTTP/SSE)
init(service="search-server", instrumentation=["mcp"])

# Anywhere you construct a fastmcp/agents.mcp server:
async with MCPServerStdio(
    name="Search server",
    params={"command": "fastmcp", "args": ["run", "--no-banner", "./server.py"]},
) as server:
    # autotel patches MCPServer/MCPServerStdio so handlers are traced and
    # _meta carries W3C trace context automatically—no manual wrappers needed.
    ...
```
```

Result: 100% elimination (from 135 lines to 0 lines)

### The Numbers

Based on real production codebases:

| Pattern | Manual OTEL | autotel | Reduction |
|---------|-------------|-------------|-----------|
| OTEL setup | 80+ lines | 3 lines | 96% |
| Per-endpoint instrumentation | 25-30 lines | 0-2 lines | 93% |
| Context propagation | 135 lines | 0 lines | 100% |
| LLM call tracking | 40+ lines | 0 lines | 100% |
| Error handling | 30+ lines per error | 0 lines | 100% |

**See detailed examples:** [`examples/comparison/`](./examples/comparison/)

**Migrating from manual OTEL?** See [`MIGRATION.md`](./MIGRATION.md) for step-by-step guide.

## Why autotel

| Challenge | With autotel |
|-----------|-----------------|
| Raw OpenTelemetry requires dozens of lines for basic setup | One-line `init()` with sensible defaults |
| Vendor SDKs create lock-in | OTLP-native, works with any backend |
| Need both observability **and** product analytics | Ship technical telemetry and product events through the same API |
| Production needs sampling, rate limiting, PII redaction | Guardrails enabled by default |

## Core Building Blocks

### `@trace` decorator

```python
from autotel import trace

@trace
async def get_user(user_id: str):
    return await db.users.find(user_id)

@trace
async def create_user(ctx, data: dict):
    # ctx parameter gives you span operations
    ctx.set_attribute('user.email', data['email'])
    ctx.add_event('user.created')
    # Also available: ctx.get_baggage(), ctx.set_baggage(), ctx.trace_id, ctx.span_id
    return await db.users.create(data)

@trace(name="custom.operation")
def process_data(data):
    return transform(data)

@trace("custom.operation")  # same, with the name as the first argument
def process_batch(batch):
    return [transform(item) for item in batch]
```

Wrap an existing function without the decorator syntax:

```python
verify_pin = trace("bank.verify_pin", verify_pin)
```

#### Result-returning functions

If your function returns a Result value with an `is_err()` method, `@trace` sets `result.ok` on the span. For an `Err` it also sets `error.type` and adds a `result.err` event, reading the error from `.error` or `.err_value`.

An `Err` leaves the span status unset by default, because a declined card or a missing record is usually an expected outcome. Pass `fail_on_err=True` to mark the span as an error, with either form:

```python
@trace(fail_on_err=True)
def charge(card: Card, total: int) -> Result[Receipt, CardDeclined]: ...
```

```python
charge = trace("payments.charge", charge, fail_on_err=True)
```

`@trace` returns the value unchanged. If reading it raises (in `is_err()`, `.error` or `str(error)`), the span skips the result attributes.

### Wide events with `get_request_logger()`

Collect fields as a request runs and land them on one span as dotted attributes:

```python
from autotel import get_request_logger, trace


@trace
def withdraw(request):
    log = get_request_logger()
    log.set({"atm": {"branch": request.branch}})
    log.set({"withdrawal": {"amount_pence": request.amount, "result": "dispensed"}})
    return log.emit_now()  # sets atm.branch, withdrawal.amount_pence, withdrawal.result
```

`get_request_logger()` raises `RuntimeError` outside an active span. Calls to `set()` after `emit_now()` warn and drop the fields.

### Cohort analysis

`compare_cohorts()` ranks the field values that separate slow requests from normal ones. `bucket()` turns numbers into range labels you can group by:

```python
from autotel import bucket, compare_cohorts

bucket(2500, [1000, 2000, 5000])  # "2000-5000"

for diff in compare_cohorts(outlier=slow_events, baseline=normal_events):
    print(diff.field, diff.value, round(diff.difference, 2))
```

### `span()` context manager

```python
from autotel import span


async def complex_operation():
    with span("database.query") as ctx:
        ctx.set_attribute("query.type", "SELECT")
        results = await db.query(...)

    with span("processing") as ctx:
        ctx.set_attribute("items.count", len(results))
        return process(results)
```

### Convenience Helpers

Simple functions for common operations without needing to get the span first:

```python
from autotel import (
    set_attribute,
    set_attributes,
    add_event,
    record_exception,
    get_trace_id,
    get_span_id,
    get_baggage,
)


def process_order(order_data):
    # Set single attribute
    set_attribute("order.type", "express")

    # Set multiple attributes at once
    set_attributes(
        {
            "order.id": order_data["id"],
            "order.total": order_data["total"],
            "customer.tier": "premium",
        }
    )

    # Add a span event
    add_event("order.validated", {"validator": "schema_v2"})

    # Get IDs for logging
    trace_id = get_trace_id()
    print(f"Processing order in trace: {trace_id}")

    try:
        process(order_data)
    except ValueError as e:
        # Record exception automatically (sets span status to ERROR)
        record_exception(e, {"order.id": order_data["id"]})
        raise


# Read baggage without needing TraceContext
tenant_id = get_baggage("tenant.id")
```

**Available helpers:**
- `set_attribute(key, value)` - Set single span attribute
- `set_attributes(dict)` - Set multiple span attributes
- `add_event(name, attributes)` - Add span event
- `record_exception(exception, attributes)` - Record exception and set error status
- `get_trace_id()` - Get current trace ID as hex string
- `get_span_id()` - Get current span ID as hex string
- `get_baggage(key)` - Get baggage value
- `get_all_baggage()` - Get all baggage as dict
- `set_baggage_value(key, value)` - Set baggage value

### Semantic Convention Helpers

Pre-configured decorators that automatically add [OpenTelemetry semantic conventions](https://opentelemetry.io/docs/specs/semconv/) for common operation types. These helpers work with **any** OpenTelemetry backend (Honeycomb, Datadog, New Relic, Jaeger, etc.) because they follow the standard OTel semantic conventions.

#### LLM/AI Operations (`@trace_llm`)

Automatically adds Gen AI semantic conventions for LLM operations:

```python
from autotel import trace_llm


@trace_llm(model="gpt-4-turbo", operation="chat", provider="openai")
async def generate_response(ctx, prompt: str):
    response = await openai.chat.completions.create(
        model="gpt-4-turbo", messages=[{"role": "user", "content": prompt}]
    )

    # Add token usage metrics
    ctx.set_attribute("gen_ai.usage.output_tokens", response.usage.completion_tokens)
    ctx.set_attribute("gen_ai.usage.input_tokens", response.usage.prompt_tokens)

    return response.choices[0].message.content
```

Automatically adds, on a CLIENT span named `{operation} {model}`:
- `gen_ai.request.model` - Model identifier
- `gen_ai.operation.name` - Operation type (chat, text_completion, generate_content, embeddings)
- `gen_ai.provider.name` - Provider (openai, anthropic, aws.bedrock)
- `error.type` - When the call raises

Common use cases:
- Chat completions with OpenAI, Anthropic Claude, Cohere
- Text embeddings
- Streaming LLM responses
- Multi-modal AI operations

##### Token and cost totals

`init(llm_usage=True)` adds up the LLM calls made inside each span, so you can read what a job used from one span:

```python
from autotel import ModelPricing, init, register_model_pricing

init(service="support", pydantic_ai=True, llm_usage=True)

# Optional: your prices in USD per million tokens. Leave this out to record tokens only.
register_model_pricing(
    {"gpt-oss-120b": ModelPricing(0.18, 0.70, as_of="2026-12-26", source="price list")}
)
```

| Span | Attributes |
|---|---|
| LLM call | `gen_ai.usage.cost.usd`, or `gen_ai.usage.cost.unpriced_model` for a model with no registered price |
| Spans around it | `gen_ai.aggregated_usage.input_tokens`, `.output_tokens` and `.cost.usd` |

- autotel reads `gen_ai.usage.*`, so totals cover `@trace_llm`, Pydantic AI and other GenAI instrumentation in the same process.
- A remote agent that reports usage on its own span counts as one call. Cached responses and `fetch_response` spans add no tokens.
- Each ancestor carries the total, sub-agents included. Filter to one span name before you sum.
- Prices match the start of the model name, and the longest match wins. Register each size you use.
- Name the model on the span before you make the call. autotel reports a call with no model as `unknown`.
- A model span that repeats the token counts of a call inside it counts once. To count them as two calls, give each span its own `gen_ai.response.id`.

**Send usage to your own store:** `llm_usage="events"` also tracks each model call as a `gen_ai.usage` event with its tokens, cost, model and baggage. Prompts and answers stay out of it. Pass [your own subscriber](#write-your-own-subscriber) to receive it:

```python
init(
    service="support",
    baggage=True,
    llm_usage="events",
    subscribers=[MongoSubscriber(usage)],
)
```

You get one event per call, including calls in traces that tail sampling drops, so you can add them up.

#### Database Operations (`@trace_db`)

Automatically adds DB semantic conventions for database operations:

```python
from autotel import trace_db


@trace_db(system="postgresql", operation="SELECT", db_name="production")
async def get_user_by_id(ctx, user_id: str):
    result = await conn.fetchrow("SELECT * FROM users WHERE id = $1", user_id)

    # Add query details (sanitized, no PII!)
    ctx.set_attribute("db.query.text", "SELECT * FROM users WHERE id = $1")
    ctx.set_attribute("db.collection.name", "users")

    return result


@trace_db(system="mongodb", operation="find", db_name="app_db", collection="orders")
async def find_user_orders(ctx, user_id: str):
    return await db.orders.find({"user_id": user_id}).to_list()


@trace_db(system="redis", operation="get")
async def get_from_cache(ctx, key: str):
    ctx.set_attribute("db.redis.key", key)
    return await redis.get(key)
```

Automatically adds:
- `db.system` - Database system (postgresql, mongodb, redis, mysql)
- `db.operation` - Operation type (SELECT, INSERT, find, get)
- `db.name` - Database name
- `db.collection.name` - Collection or table name

#### HTTP Client Operations (`@trace_http`)

Automatically adds HTTP semantic conventions for API calls:

```python
from autotel import trace_http


@trace_http(method="GET", url="https://api.github.com/users/{username}")
async def get_github_user(ctx, username: str):
    async with httpx.AsyncClient() as client:
        response = await client.get(f"https://api.github.com/users/{username}")

        # Add response details
        ctx.set_attribute("http.response.status_code", response.status_code)
        ctx.set_attribute("http.response.body.size", len(response.content))

        return response.json()


@trace_http(method="POST", url="https://api.stripe.com/v1/charges")
async def create_charge(ctx, amount: int):
    # HTTP request details automatically tracked
    return await stripe_client.post("/v1/charges", json={"amount": amount})
```

Automatically adds:
- `http.request.method` - HTTP method (GET, POST, PUT, DELETE)
- `url.full` - Full URL or URL template

#### Messaging Operations (`@trace_messaging`)

Automatically adds messaging semantic conventions for message queues:

```python
from autotel import trace_messaging


@trace_messaging(system="kafka", operation="publish", destination="order-events")
async def publish_order_event(ctx, order_id: str, event_data: dict):
    producer.send("order-events", value=event_data)

    # Add message details
    ctx.set_attribute("messaging.message.id", order_id)
    ctx.set_attribute("messaging.kafka.partition", 2)

    producer.flush()


@trace_messaging(system="rabbitmq", operation="receive", destination="notifications")
async def consume_notification(ctx, message):
    ctx.set_attribute("messaging.message.id", message.message_id)
    await process_notification(message.body)


@trace_messaging(system="sqs", operation="process", destination="tasks")
async def process_task(ctx, task_id: str, task_data: dict):
    # Automatic semantic conventions for SQS
    await execute_task(task_data)
```

Automatically adds:
- `messaging.system` - Messaging system (kafka, rabbitmq, sqs, redis_streams)
- `messaging.operation` - Operation type (publish, receive, process)
- `messaging.destination.name` - Queue, topic, or channel name

**Why semantic helpers?**
- Enforces OpenTelemetry standards automatically
- Ensures consistency across your codebase
- Works with any OTel backend (provider-agnostic)
- Reduces boilerplate for common patterns

See [`examples/basic/semantic_helpers_example.py`](./examples/basic/semantic_helpers_example.py) for complete examples.

## Event-Driven Observability

### Webhook/Parking Lot Pattern

When initiating async operations that return hours/days later (webhooks, payment callbacks, human approvals), you can't keep a span open. The Parking Lot pattern "parks" trace context and retrieves it when callbacks arrive.

```python
from autotel import init
from autotel.webhook import create_parking_lot, InMemoryTraceContextStore

init(service="payment-service")

# Create parking lot with in-memory storage (use Redis/DynamoDB in production)
parking_lot = create_parking_lot(
    store=InMemoryTraceContextStore(),
    default_ttl_seconds=86400,  # 24 hours
)


# When initiating payment
@trace
async def initiate_payment(ctx, order_id: str):
    # Park the current trace context
    await parking_lot.park(f"payment:{order_id}", metadata={"order_id": order_id})
    await stripe_client.create_payment_intent(metadata={"order_id": order_id})


# When Stripe webhook arrives (hours later)
@parking_lot.trace_callback(
    name="stripe.webhook.payment_intent.succeeded",
    correlation_key_from=lambda event: f"payment:{event['data']['object']['metadata']['order_id']}",
)
async def handle_stripe_webhook(ctx, event: dict):
    # ctx.parked_context contains the original trace context
    # ctx.elapsed_ms shows time since payment was initiated
    print(f"Payment completed after {ctx.elapsed_ms}ms")
    await fulfill_order(event["data"]["object"])
```

**Key features:**
- `CallbackContext` provides `parked_context`, `elapsed_ms`, and `correlation_key`
- Original span is linked via span links (visible in trace UI)
- Pluggable storage via `TraceContextStore` interface (implement for Redis, DynamoDB, etc.)
- TTL-based expiration for cleanup

### Distributed Workflow Tracing

Track workflows spanning multiple microservices by propagating workflow identity via W3C baggage in message headers.

```python
# Service A: Order Service
from autotel import trace_distributed_workflow, trace_producer


@trace_distributed_workflow(
    name="OrderFulfillment",
    workflow_id_from=lambda order: order["id"],
    version="1.0.0",
)
async def create_order(ctx, order: dict):
    # Workflow baggage is auto-set: workflow.id, workflow.name, workflow.version
    print(f"Started workflow {ctx.workflow_id}")
    await publish_to_inventory(order)


@trace_producer(system="kafka", destination="inventory-requests")
async def publish_to_inventory(ctx, order):
    headers = ctx.inject_headers()  # Includes workflow.* baggage
    await producer.send(topic="inventory-requests", value=order, headers=headers)


# Service B: Inventory Service
from autotel import trace_distributed_step


@trace_distributed_step(name="ReserveInventory")
async def process_inventory(ctx, message):
    # ctx.workflow_id is propagated from Service A
    # ctx.workflow_name === "OrderFulfillment"
    print(f"Processing step for workflow {ctx.workflow_id}")
    await reserve_items(message["items"])
```

**Key features:**
- `DistributedWorkflowContext` provides `workflow_id`, `workflow_name`, `workflow_version`, `step_name`, `step_index`
- `WorkflowBaggage` is a pre-built safe schema with validation
- Automatic step indexing and progress tracking
- Priority levels: `low`, `normal`, `high`, `critical`
- Helper functions: `generate_workflow_id()`, `get_workflow_progress()`, `is_in_distributed_workflow()`

### Messaging Adapters

Pre-built adapters for common messaging systems with system-specific attributes:

```python
from autotel import trace_consumer
from autotel.messaging_adapters import nats_adapter, temporal_adapter


# NATS JetStream
@trace_consumer(
    system="nats",
    destination="orders",
    headers_from=nats_adapter.headers_from,
    custom_attributes=nats_adapter.custom_attributes,
)
async def process_nats_message(ctx, msg):
    # Automatic attributes: messaging.nats.subject, messaging.nats.stream
    await handle_order(msg.data)


# Temporal Workflow
@trace_consumer(
    system="temporal",
    destination="order-workflow",
    headers_from=temporal_adapter.headers_from,
    custom_attributes=temporal_adapter.custom_attributes,
)
async def process_temporal_activity(ctx, info, payload):
    # Automatic attributes: temporal.workflow_id, temporal.run_id, temporal.activity_id
    await process_activity(payload)
```

**Available adapters:**
- `nats_adapter` - NATS JetStream with subject/stream attributes
- `temporal_adapter` - Temporal workflow engine integration
- `cloudflare_queues_adapter` - Cloudflare Queues support
- `sqs_adapter` - AWS SQS with message attributes
- `redis_streams_adapter` - Redis Streams with stream/group tracking

### Context Extractors (Multi-Vendor)

Parse trace context from non-W3C header formats (Datadog, Zipkin B3, AWS X-Ray, Jaeger):

```python
from autotel import trace_consumer
from autotel.messaging_adapters import (
    datadog_context_extractor,
    b3_context_extractor,
    xray_context_extractor,
    default_multi_format_extractor,
)


# Single format (Datadog)
@trace_consumer(
    system="kafka",
    destination="events",
    custom_context_extractor=datadog_context_extractor,
)
async def process_datadog_message(ctx, msg):
    # Parent span from x-datadog-trace-id/x-datadog-parent-id headers
    pass


# Multi-format (try W3C, then Datadog, then B3)
@trace_consumer(
    system="kafka",
    destination="events",
    custom_context_extractor=default_multi_format_extractor,
)
async def process_any_message(ctx, msg):
    # Works with W3C traceparent, Datadog, or B3 headers
    pass
```

**Available extractors:**
- `datadog_context_extractor` - `x-datadog-trace-id`, `x-datadog-parent-id`
- `b3_context_extractor` - Zipkin B3 (single header `b3` or multi-header)
- `xray_context_extractor` - AWS X-Ray `X-Amzn-Trace-Id`
- `jaeger_context_extractor` - Jaeger `uber-trace-id`
- `create_multi_format_extractor()` - Custom format chain
- `default_multi_format_extractor` - W3C → Datadog → B3 → X-Ray → Jaeger

### Enhanced Messaging Context

`ProducerContext` and `ConsumerContext` provide rich helpers for message-driven systems:

```python
from autotel import trace_producer, trace_consumer, DLQOptions, OrderingConfig


# Producer with automatic header injection
@trace_producer(system="kafka", destination="orders")
async def publish_order(ctx, order: dict):
    headers = ctx.inject_headers()  # W3C traceparent + baggage
    await producer.send("orders", value=order, headers=headers)


# Consumer with DLQ and retry helpers
@trace_consumer(
    system="kafka",
    destination="orders",
    dlq_options=DLQOptions(
        dlq_destination="orders-dlq",
        max_retries=3,
        should_dlq=lambda msg, error, retries: retries >= 3,
    ),
    ordering_config=OrderingConfig(
        ordering_key_from=lambda msg: msg.get("order_id"),
        detect_duplicates=True,
    ),
)
async def process_order(ctx, message: dict):
    # Check for duplicates
    if ctx.is_duplicate():
        return  # Skip duplicate

    try:
        await handle_order(message)
    except Exception as e:
        if ctx.should_retry():
            delay = ctx.get_retry_delay()  # Exponential backoff
            await schedule_retry(message, delay)
        elif ctx.should_dlq(e):
            await ctx.send_to_dlq(message, reason=str(e))
        raise
```

**ProducerContext methods:**
- `inject_headers()` - Inject W3C traceparent + baggage into message headers

**ConsumerContext methods:**
- `should_dlq(error)` - Check if message should go to DLQ
- `send_to_dlq(message, reason)` - Send message to dead-letter queue
- `record_dlq_decision(decision, reason)` - Record DLQ decision as span event
- `should_retry()` - Check if retry is available
- `get_retry_delay()` - Get exponential backoff delay
- `is_duplicate()` - Check for duplicate messages
- `get_out_of_order_info()` - Get out-of-order message details

### Batch instrumentation

```python
from autotel import instrument

# Instrument multiple functions at once
user_service = instrument(
    {
        "create": lambda ctx, data: db.users.create(data),
        "get": lambda user_id: db.users.find(user_id),
        "update": lambda ctx, user_id, data: db.users.update(user_id, data),
    }
)

user = user_service["create"]({"id": "123", "email": "test@example.com"})
```

### Root context isolation

```python
from autotel import with_new_context


def background_worker():
    with with_new_context():
        # Creates a new root trace (not child of current)
        process_job()
```

### Baggage (Context Propagation)

Baggage allows you to propagate custom key-value pairs across distributed traces. Baggage is automatically included in HTTP headers when using `inject_trace_context()` from `autotel.http`.

**Basic usage:**

```python
from autotel import trace, with_baggage
from autotel.http import inject_trace_context


@trace
async def create_order(ctx, order):
    # Set baggage for downstream services
    with with_baggage(
        {
            "tenant.id": order.tenant_id,
            "user.id": order.user_id,
        }
    ):
        # Baggage is available to all child spans and HTTP calls
        tenant_id = ctx.get_baggage("tenant.id")
        ctx.set_attribute("tenant.id", tenant_id or "unknown")

        # HTTP headers automatically include baggage
        headers = inject_trace_context()
        async with httpx.AsyncClient() as client:
            await client.post("/api/charge", headers=headers, json=order)
```

**TraceContext baggage methods:**

```python
@trace
async def process_order(ctx, order):
    # Get baggage entry
    tenant_id = ctx.get_baggage("tenant.id")

    # Set baggage entry (note: use with_baggage() for proper scoping)
    ctx.set_baggage("order.id", order.id)

    # Delete baggage entry
    ctx.delete_baggage("old.key")

    # Get all baggage entries
    all_baggage = ctx.get_all_baggage()
    # Returns: {'tenant.id': 't1', 'user.id': 'u1', ...}
```

**Automatic Baggage → Span Attributes:**

Enable baggage span attributes in `init()` to automatically copy all baggage entries to span attributes, making them visible in trace UIs (Jaeger, Grafana, DataDog, etc.) without manual `ctx.set_attribute()` calls:

```python
from autotel import init, trace, with_baggage

# Option 1: Default prefix 'baggage.'
init(
    service="my-app",
    baggage=True,  # Creates baggage.tenant.id, baggage.user.id
)

# Option 2: Custom prefix
init(
    service="my-app",
    baggage="ctx",  # Creates ctx.tenant.id, ctx.user.id
)

# Option 3: No prefix
init(
    service="my-app",
    baggage="",  # Creates tenant.id, user.id (no prefix)
)

# Option 4: Disabled (default)
init(
    service="my-app",
    baggage=False,  # or omit baggage parameter
    # Baggage won't be copied to span attributes
)
```

A span's own attributes win over baggage with the same name, and `gen_ai.*` and `autotel.*` names are reserved. autotel keeps the baggage value under `baggage_conflict.`. Callers can set `gen_ai.agent.name`, `gen_ai.conversation.id` and `autotel.debug`.

**Example usage:**

```python
init(service="my-app", baggage=True)


@trace
async def process_order(ctx, order):
    with with_baggage(
        {
            "tenant.id": order.tenant_id,
            "user.id": order.user_id,
        }
    ):
        # Span automatically has baggage.tenant.id and baggage.user.id attributes!
        # No need for: ctx.set_attribute('tenant.id', ctx.get_baggage('tenant.id'))
        await charge_customer(order)
```

**Key Points:**

- `baggage=True` in `init()` eliminates manual attribute setting for baggage
- Baggage values are strings (convert numbers/objects before setting)
- Never put PII in baggage - it propagates in HTTP headers across services!
- Use `with_baggage()` for proper scoping across async boundaries

## Business Metrics & Product Events

### OpenTelemetry Metrics (Metric class → OTLP)

```python
from autotel import Metric

metrics = Metric("checkout")


@trace
async def process_order(order):
    # Sends counter to OTLP
    metrics.trackEvent(
        "order.completed",
        {
            "orderId": order.id,
            "amount": order.total,
        },
    )

    # Sends histogram to OTLP
    metrics.trackValue("revenue", order.total, {"currency": order.currency})
```

- Emits OpenTelemetry counters/histograms via OTLP
- Infrastructure metrics enabled by default

### Product Events (Event class → Subscribers)

Track user behavior, funnels, and business outcomes alongside your OpenTelemetry traces.

**Recommended: Configure subscribers in `init()`, use global `track()` function:**

```python
from autotel import init, track
from autotel.subscribers import PostHogSubscriber

init(service="checkout", subscribers=[PostHogSubscriber(api_key="phc_...")])


@trace
async def signup(user):
    # All events use subscribers from init() automatically
    track("user.signup", {"userId": user.id, "plan": user.plan})
```

**Event instance (inherits subscribers from `init()`):**

```python
from autotel import Event

# Uses subscribers configured in init()
events = Event()
events.trackEvent("order.completed", {"amount": 99.99})
```

**Override subscribers for specific Event instance:**

```python
from autotel import Event
from autotel.subscribers import WebhookSubscriber

# Override: use different subscribers (multi-tenant, A/B testing, etc.)
marketing_events = Event(subscribers=[WebhookSubscriber(url="https://api.example.com/events")])

marketing_events.trackEvent("campaign.viewed", {"campaignId": "123"})
```

**Subscriber resolution:**
- If `subscribers` passed to Event constructor → uses those (instance override)
- If no `subscribers` passed → falls back to `init()` subscribers (global config)
- If neither configured → events logged only (graceful degradation)

Auto-enrichment adds `traceId`, `spanId`, `operation.name`, `service.version`, and `deployment.environment` to every event automatically.

##### Write your own subscriber

Subclass `EventSubscriber` and implement `send`:

```python
import asyncio

from autotel.subscribers import EventSubscriber


class MongoSubscriber(EventSubscriber):
    def __init__(self, collection):
        self.collection = collection

    async def send(self, event, properties):
        document = {"event": event, **properties}
        await asyncio.to_thread(self.collection.insert_one, document)
```

- autotel calls `send` in the background, on its own event loop. Give the subscriber its own async client, and wrap a blocking one in `asyncio.to_thread`.
- Raise when delivery fails. autotel logs the error and pauses a subscriber after repeated failures. Put retries inside `send`.
- Call `flush()` at the end of a script or Lambda handler to wait for delivery.
- Add `send_sync(event, properties)` to deliver on the caller's thread in sync code.

**Write events to a file:** `FileSubscriber` appends each event as one NDJSON line. It writes straight away when no event loop is running, so plain scripts work too:

```python
from autotel import FileSubscriber, init, track

init(service="atm", subscribers=[FileSubscriber("events.ndjson")])
track("atm.cash_withdrawn", {"amount": 40})
```

## Logging with Trace Context

**Bring your own logger** and autotel automatically instruments it to inject trace context.

### Using Python standard logging

```python
import logging
from autotel import init

logger = logging.getLogger(__name__)

init(service="user-service", logger=logger)


@trace
async def create_user(data):
    logger.info("Creating user", extra={"userId": data["id"]})
    # Log now includes trace_id, span_id, operation_name automatically
    user = await db.users.create(data)
    logger.info("User created", extra={"userId": user.id})
    return user
```

### Using structlog

```python
import structlog
from autotel import init

logger = structlog.get_logger()

init(service="user-service", logger=logger)

# All logs now include trace context
logger.info("user.created", user_id="123")
```

What you get automatically:
- Logs include `trace_id`, `span_id`, `operation_name` for correlation
- Zero configuration: just pass your logger to `init()`
- Supports standard logging, structlog, and loguru

### Exporting log records over OTLP

Add `logs=True` and autotel exports your log records through the OTLP logs pipeline, each one linked to the active span:

```python
init(service="user-service", logger=logger, logs=True)
```

Standard logging records go through a handler on the logger you pass (or the root logger). autotel bridges a structlog or loguru logger into the same pipeline, including structlog loggers you bound or cached before `init()`. Calling `init()` again replaces only the handlers autotel installed and leaves your own in place.

## Framework Integrations

Each integration records a SERVER span joined to the caller's trace, with a bounded `http.route`, stable semantic-convention attributes and `http.server.request.duration`. A 5xx marks the span as an error; a 404 doesn't. An unmatched request stays named `GET`, so scanners can't mint a span name per URL.

Install the extra for your framework: `pip install 'autotel[fastapi]'`, or `flask`, `django`, `grpc`.

### FastAPI and Starlette

```python
from fastapi import FastAPI
from autotel.integrations.fastapi import autotelMiddleware

app = FastAPI()
app.add_middleware(autotelMiddleware, service="my-api")
```

FastAPI 0.142 and later starts its own SERVER span and duration metric. Its `auto_configure` setting can also add OTLP exporters from the `OTEL_*` variables: 0.142 does this by default, and by 0.162 it's opt-in. The middleware adds to FastAPI's span instead of starting a second one, hides query values that FastAPI leaves in place, and turns those exporters off, because they would send everything twice and skip `redact_pii` and tail sampling. If you call `init()` without the middleware on a release that enables them, pass `FastAPI(telemetry={"auto_configure": False})` yourself. Because FastAPI's span starts first, `skip_routes` can't stop it there, so use FastAPI's setting:

```python
app = FastAPI(telemetry={"exclude": lambda scope: scope["path"] == "/health"})
```

### Django

```python
# settings.py
MIDDLEWARE = [
    "autotel.integrations.django.autotelMiddleware",
    # ... other middleware
]

AUTOTEL = {
    "SERVICE_NAME": "my-django-app",
    "SKIP_ROUTES": ["/health"],
}
```

The middleware works under WSGI and ASGI. `ENDPOINT`, `TRACE_RESPONSE_HEADER`, `TRUST_FORWARDED_FOR` and `RAW_QUERY` are optional, and `INIT` passes more arguments to `init()`.

### Flask

```python
from flask import Flask
from autotel.integrations.flask import init_autotel

app = Flask(__name__)
init_autotel(app, service="my-flask-app", skip_routes=["/health"])
```

### What the span records about the caller

`url.query` keeps its keys and hides its values (`token=REDACTED&expand=REDACTED`), because query strings carry tokens and search terms. `raw_query=True` records them as sent.

`client.address` is the TCP peer. Behind a proxy that sets `X-Forwarded-For`, pass `trust_forwarded_for=True` to use its first address and `X-Forwarded-Proto` for `url.scheme`. Keep it to that setup, because any client can send the headers. `trace_response_header=True` answers with `traceparent`, so a caller can quote the trace in a support ticket; it's off by default because it tells clients your trace ids.

### gRPC

```python
from concurrent import futures

import grpc
from autotel.integrations.grpc import aio_server_interceptor, server_interceptor

server = grpc.server(futures.ThreadPoolExecutor(), interceptors=[server_interceptor()])
aio_server = grpc.aio.server(interceptors=[aio_server_interceptor()])
```

Each call gets a SERVER span named `package.Service/Method`, joined to the caller's trace and baggage, with `rpc.method`, `rpc.status_code` and `rpc.server.call.duration`. The span stays open for the whole stream. Only codes that are the server's fault (`INTERNAL`, `UNAVAILABLE` and so on) mark it as an error. An unknown method becomes `rpc.method: _OTHER` on a span named `grpc`.

## Log Files

```python
from autotel import LogFile, init

init(service="orders", log_file=LogFile("logs", rotation="hourly", max_files=24))
```

`rotation` is `minutely`, `hourly`, `daily` (the default) or `never`. `max_files` is 2 or more, or 0 to keep all files. `LogFile(..., json=True)` writes JSON lines with `trace_id` and `span_id`, and `init(json_logs=True)` prints the same lines to stdout. Give each service its own directory.

## Shutdown

`autotel` flushes at normal exit. A SIGTERM kills a bare Python process without running exit handlers, which loses the last batch, so workers and scripts should ask for a flush:

```python
from autotel import install_signal_handlers

install_signal_handlers()
```

Servers like uvicorn and gunicorn handle SIGTERM themselves. Any handler you already installed still runs. In a Lambda handler, call `flush()` at the end.

## SLOs

```python
from autotel import SloTracker

short = SloTracker("checkout", target=0.999, window_seconds=300)
long = SloTracker("checkout", target=0.999, window_seconds=3600)
for tracker in (short, long):
    tracker.record(response.status_code < 500)

alert = SloTracker.evaluate(short.snapshot(), long.snapshot(), 14.4, 14.4)
forecast = long.forecast(expected_events=1000, failure_fraction=0.01)
```

## Runtime and GenAI Metrics

`register_runtime_metrics()` reports GC, CPU, thread and peak-memory metrics. `GenAiMetrics` records the GenAI client metrics: `gen_ai.client.inference.duration`, the `gen_ai.client.inference.operation.*_tokens` histograms and `gen_ai.client.inference.usage.*_tokens` counters for inference, the embeddings equivalents, and `gen_ai.client.operation.duration` for anything else. `record_evaluation(ctx, name, score, label, explanation=...)` records a `gen_ai.evaluation.result` event on a span.

## Configuration

### Environment Variables (Standard OTEL)

```bash
# Service name
export OTEL_SERVICE_NAME=my-app

# OTLP endpoint
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318

# Protocol (http/protobuf or grpc). Anything else fails init().
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf

# Headers (comma-separated key=value)
export OTEL_EXPORTER_OTLP_HEADERS=api-key=secret123

# Resource attributes (comma-separated key=value)
export OTEL_RESOURCE_ATTRIBUTES=service.version=1.0.0,deployment.environment=production

# Head sampling, read by the OpenTelemetry SDK
export OTEL_TRACES_SAMPLER=parentbased_traceidratio

# Silence one signal, for backends like Jaeger that take only traces
export OTEL_METRICS_EXPORTER=none
export OTEL_LOGS_EXPORTER=none

# Rolling log files, no code needed
export AUTOTEL_LOG_FILE_DIR=logs
export AUTOTEL_LOG_FILE_ROTATION=daily   # minutely, hourly, daily or never
export AUTOTEL_LOG_FILE_MAX_FILES=7      # 2 or more, or 0 for all
```

These variables beat the values you pass to `init()`, so a deployment changes behaviour with no code change. A preset's endpoint is the exception: it stays on that vendor. Setting an endpoint turns on traces, metrics and logs; `metrics=False` or `logs=False` leaves one out. `init` logs where telemetry is going at `INFO` on the `autotel` logger. `docker compose up -d` starts Jaeger from this repository.

Then just call `init()` with no parameters:

```python
from autotel import init

init()  # Reads all config from environment variables!
```

### Local autotel-devtools

For local traces, metrics, and logs in autotel-devtools without hand-wiring OTLP exporters:

```python
from autotel import init

init(service="my-app", devtools=True)
```

If port `4318` is already in use locally:

```python
init(service="my-app", devtools={"port": 4319})
```

For notebooks or short scripts where spans should export immediately:

```python
init(
    service="pydantic-ai-workshop",
    devtools={"port": 4319},
    span_processor_mode="simple",
    pydantic_ai=True,
)
```

### Migrate from Raw OpenTelemetry

Most manual OTEL setup can collapse to one call. Keep your existing collector endpoint,
headers, and resource metadata in the standard OTEL formats:

```python
from autotel import init

init(
    service="checkout-api",
    endpoint="https://collector.example.com:4318",
    headers="authorization=Bearer token,x-honeycomb-team=abc123",
    resource_attributes="service.version=1.8.0,deployment.environment=prod,team=payments",
    metrics=True,
    logs=True,
    span_name_normalizer="rest-api",
    attribute_redactor="default",
    span_filter=lambda span: "/health" not in span.name,
)
```

Useful migration switches:

- `metrics=True` and `logs=True` add OTLP metrics/logs alongside traces.
- `traces_endpoint=...`, `metrics_endpoint=...`, and `logs_endpoint=...` accept signal-specific OTEL endpoints and env vars.
- `span_processor_mode="simple"` exports immediately for notebooks, CLIs, and demos.
- `span_name_normalizer="rest-api"` reduces high-cardinality span names such as `/users/123`.
- `attribute_redactor="default"` masks secrets, emails, phone numbers, SSNs, and card numbers before export.
- `resource=existing_resource` lets raw OTel users reuse an existing `opentelemetry.sdk.resources.Resource`.
- `pydantic_ai=True` replaces manual `Agent.instrument_all()` wiring. Pass a mapping to set `InstrumentationSettings`, e.g. `pydantic_ai={"include_content": False}` keeps prompts and completions out of exported spans.

### Datadog

`datadog_preset()` sends traces (and logs, with `enable_logs=True`) to Datadog's OTLP intake. It also sets `dd-otlp-source: llmobs`, so `gen_ai.*` spans show up in Agent Observability as well as APM.

```python
from autotel import init
from autotel.presets import datadog_preset

init(
    service="checkout-api",
    preset=datadog_preset(
        api_key="dd_api_key",
        site="datadoghq.eu",
        environment="production",
        version="1.8.0",
        enable_logs=True,
    ),
)
```

Running a local Datadog Agent (7.35+ with OTLP enabled)? Use `datadog_preset(use_agent=True)`. The Agent handles auth, so you don't need an API key.

### Langfuse

`langfuse_preset()` points OTLP HTTP at Langfuse's public OTEL ingest with Basic auth:

```python
from autotel import init
from autotel.presets import langfuse_preset

init(
    service="agent-demo",
    preset=langfuse_preset(
        public_key="pk-lf-...",
        secret_key="sk-lf-...",
        # host="https://us.cloud.langfuse.com",  # or self-hosted
    ),
)
```

### Adaptive Sampling

```python
from autotel import AdaptiveSampler, force_keep, init

init(
    service="my-app",
    sampler=AdaptiveSampler.production().keep_when("auth.success", lambda value: value is False),
)

force_keep()  # a payment, an audit event, a request you're debugging
```

Sampling keeps or drops whole traces, so a dropped trace leaves no orphan spans. A trace is held until its local root and everything under it have ended. It's kept if any span failed, the root was slow, a `keep_when` rule matched, `force_keep()` ran, or the request carries `autotel.debug` baggage. Otherwise the trace id decides at `baseline_rate`.

`AdaptiveSampler.production()` keeps errors, anything past one second and one in ten of the rest. `AdaptiveSampler.errors_only()` drops the baseline. A trace whose root hasn't ended within 30 seconds, or the oldest once 20,000 spans are held, exports as it stands.

Each service decides on its own spans. For one decision across services, use the Collector's `tail_sampling` processor.

### Rate Limiting

```python
from autotel import RateLimiter

limiter = RateLimiter(max_spans_per_second=1000, burst_size=2000)
```

### Circuit Breaker

```python
from autotel import CircuitBreaker

breaker = CircuitBreaker(
    failure_threshold=5,  # Open after 5 failures
    recovery_timeout=60,  # Retry after 60s
    success_threshold=2,  # Close after 2 successes
)
```

### PII Redaction

`init(service="my-app", redact_pii=True)` scrubs everything at export: span attributes, span events, exception text, log messages and structured log bodies, and `track()` events. It removes emails, Luhn-valid card numbers, bearer tokens and values under keys like `password`, hides `url.query` values and URL credentials, and drops client IP attributes. `RedactPiiProcessor` and `RedactPiiLogProcessor` do the same for providers you build yourself.

For finer control over span attributes, use `attribute_redactor`, or `PIIRedactor` directly:

```python
from autotel import PIIRedactor

redactor = PIIRedactor(
    redact_email=True,
    redact_phone=True,
    redact_ssn=True,
    redact_credit_card=True,
    allowlist_keys=["user_id", "request_id"],
)

safe_value = redactor.redact_attribute("email", "user@example.com")
# Returns: "[EMAIL_REDACTED]"
```

## HTTP Instrumentation

```python
from autotel.http import http_instrumented, trace_http_request, inject_trace_context


# Class decorator for auto-instrumentation
@http_instrumented(slow_threshold_ms=1000)
class ApiClient:
    async def get_user(self, user_id: str):
        res = await httpx.get(f"https://api.example.com/users/{user_id}")
        return res.json()


# Manual tracing with W3C Trace Context propagation
async def fetch_data(url: str):
    with trace_http_request("GET", url) as ctx:
        headers = inject_trace_context()  # W3C Trace Context
        res = await httpx.get(url, headers=headers)
        ctx.set_attribute("http.response.status_code", res.status_code)
        return res.json()
```

On the receiving side, `extract_trace_context()` reads `traceparent` and baggage from incoming headers:

```python
from opentelemetry import context

from autotel.http import extract_trace_context

token = context.attach(extract_trace_context(request.headers))
try:
    handle(request)
finally:
    context.detach(token)
```

## Database Instrumentation

```python
from autotel.db import instrument_database, trace_db_query

# Runtime instrumentation
db = instrument_database(
    SQLAlchemy(...),
    db_system="postgresql",
    db_name="myapp",
    slow_threshold_ms=500,
)

# Manual tracing
with trace_db_query("SELECT", "users", "postgresql") as ctx:
    ctx.set_query_text(query)
    result = await db.execute(query)
```

## Testing

```python
from autotel import init, span
from autotel.exporters import InMemorySpanExporter
from autotel.processors import SimpleSpanProcessor
from autotel.testing import (
    assert_trace_created,
    assert_trace_succeeded,
    assert_no_errors,
    get_trace_duration,
)


def test_my_function():
    exporter = InMemorySpanExporter()
    init(service="test", span_processor=SimpleSpanProcessor(exporter))

    with span("test.operation"):
        pass

    # Assertions
    assert_trace_created(exporter, "test.operation")
    assert_trace_succeeded(exporter, "test.operation")
    assert_no_errors(exporter)

    duration = get_trace_duration(exporter, "test.operation")
    assert duration < 500  # milliseconds
```

When the code under test calls `init()` itself, wrap it in `capture_telemetry()`. autotel keeps
your `init()` options, collects the spans in memory, and restores your earlier telemetry when the
block ends:

```python
from autotel.testing import assert_trace_succeeded, capture_telemetry


def test_handler():
    with capture_telemetry() as exporter:
        handler(event, None)  # calls init(preset=datadog_preset(...))

    assert_trace_succeeded(exporter, "handle-order")
```

- Call `init()` inside the block. If your code guards it with a once-per-process flag, reset the flag first.
- Subscribers, processors and metric readers you pass to `init()` run as usual, so give tests fake ones.
- Tracers and loggers you get at import, or inside the block, record in each block. One you got after an earlier `init()` pauses until the block ends.
- Create meters and instruments at import to reuse them across blocks.
- MCP instrumentation and your structlog or loguru configuration stay in place after the block.

## Graceful Shutdown

```python
from autotel import shutdown, shutdown_sync

# Async shutdown (recommended)
await shutdown(timeout=5.0)

# Sync shutdown
shutdown_sync(timeout=5.0)
```

Shutdown ensures:
- Event queue is drained
- Pending spans are flushed
- Subscribers are properly closed
- No data loss

## Serverless Support

autotel automatically detects serverless environments and can auto-flush telemetry before function exit.

```python
from autotel import is_serverless, auto_flush_if_serverless, shutdown_sync

# Check if running in serverless
if is_serverless():
    print("Running in serverless environment")

# Auto-register flush on exit (only in serverless environments)
auto_flush_if_serverless(lambda: shutdown_sync(timeout=5.0))
```

To export buffered spans and logs at the end of each invocation and keep autotel running for the next one on a warm container, call `flush()`:

```python
from autotel import flush


def handler(event, context):
    result = process(event)
    flush(timeout=5.0)
    return result
```

Supported environments:
- AWS Lambda (`AWS_LAMBDA_FUNCTION_NAME`)
- Google Cloud Functions (`FUNCTION_NAME`)
- Azure Functions (`AZURE_FUNCTIONS_ENVIRONMENT`)

## OpenLLMetry Integration

Auto-instrument LLM SDKs (OpenAI, Anthropic, LangChain, LlamaIndex) via [OpenLLMetry/Traceloop](https://github.com/traceloop/openllmetry):

```python
from autotel import configure_openllmetry

configure_openllmetry(
    api_endpoint="https://api.traceloop.com",
    api_key="your_api_key",
)
```

This automatically instruments:
- OpenAI SDK
- Anthropic SDK
- LangChain
- LlamaIndex

Requires: `pip install traceloop`

### Agent and tool spans

`invoke_agent()` and `execute_tool()` create spans that follow the OTel GenAI conventions:

```python
from autotel import execute_tool, invoke_agent

with invoke_agent(agent_name="support", model="gpt-4o"):
    with execute_tool("refund_lookup", tool_call_id="call-1", tool_type="function"):
        result = lookup_refund("1")
```

The spans are named `invoke_agent support` and `execute_tool refund_lookup`, and record `gen_ai.invoke_agent.duration` and `gen_ai.execute_tool.duration`. `arguments=` sets the opt-in `gen_ai.tool.call.arguments`; leave it out for payloads with personal data.

The `gen_ai.*` and `mcp.*` names come from `autotel.semconv_genai`, generated from the [GenAI semantic conventions](https://github.com/open-telemetry/semantic-conventions-genai) with `make semconv SEMCONV_GENAI=path/to/semantic-conventions-genai`.

## Validation

Validate event names and attributes to catch issues before they reach your observability backend:

```python
from autotel import ValidationConfig, Validator, set_validator

# Configure validation rules
config = ValidationConfig(
    max_event_name_length=100,
    max_attribute_length=1000,
    max_nesting_depth=5,
    sensitive_patterns={
        "email": r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}",
        "ssn": r"\d{3}-\d{2}-\d{4}",
    },
    graceful_degradation=True,  # Log warnings instead of raising exceptions
)

validator = Validator(config)
set_validator(validator)

# Validate manually
validator.validate_event_name("user.signup")  # True
validator.validate_attribute("email", "test@example.com")  # False (sensitive data)
```

## Advanced TraceContext Methods

The `ctx` parameter provides additional methods beyond basic attribute setting:

```python
from autotel import trace
from opentelemetry.trace import Link, SpanContext


@trace
async def advanced_operation(ctx, data):
    # Update span name dynamically
    ctx.update_name(f"process.{data['type']}")

    # Check if span is recording (useful for expensive computations)
    if ctx.is_recording():
        ctx.set_attribute("expensive.data", compute_expensive_value())

    # Set span status explicitly
    from opentelemetry.trace import StatusCode

    ctx.set_status(StatusCode.OK, "Operation completed")

    # Add links to related spans (for batch processing, fan-out, etc.)
    ctx.add_link(other_span_context, {"relationship": "batch_member"})

    # Batch set multiple attributes
    ctx.set_attributes(
        {
            "item.count": len(data["items"]),
            "item.total_size": sum(i["size"] for i in data["items"]),
        }
    )

    return result
```

## Debug Utilities

Development helpers for debugging telemetry:

```python
from autotel import (
    is_production,
    should_enable_debug,
    DebugPrinter,
    set_debug_printer,
)

# Check environment
if not is_production():
    print("Running in development mode")

# Auto-detect debug mode (enabled in non-production)
debug_enabled = should_enable_debug()  # True if ENVIRONMENT != "production"

# Debug printer for console output
printer = DebugPrinter(enabled=True)
set_debug_printer(printer)

# Prints span/metric/event data to console
printer.print_span({"name": "my.operation", "attributes": {"key": "value"}})
```

## Isolated Tracer Provider (Library Authors)

For library authors who want to provide observability without requiring users to set up OpenTelemetry:

```python
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import ConsoleSpanExporter, SimpleSpanProcessor
from autotel import set_autotel_tracer_provider, get_autotel_tracer

# Create isolated provider for your library
provider = TracerProvider()
provider.add_span_processor(SimpleSpanProcessor(ConsoleSpanExporter()))
set_autotel_tracer_provider(provider)

# Get tracer (uses isolated provider if set, otherwise global)
tracer = get_autotel_tracer(__name__, version="1.0.0")

# Use in your library
with tracer.start_as_current_span("library.operation") as span:
    span.set_attribute("key", "value")
```

Use cases:
- Libraries that ship with embedded autotel
- SDKs that want observability without requiring users to set up OTEL
- Testing scenarios with isolated trace collection
- Multiple subsystems with different exporters

**Note:** Context (trace IDs, parent spans) is still shared globally due to OpenTelemetry's global context propagation mechanism. This only isolates the tracer provider, not the entire OTEL pipeline.

## Complete Feature List

### Core Features
- ✅ One-line initialization with environment variable support
- ✅ Ergonomic `@trace` decorator (sync & async)
- ✅ `TraceContext` for span operations (including `add_link`, `update_name`, `is_recording`)
- ✅ Functional API (`instrument()`, `span()`, `with_new_context()`)
- ✅ Baggage support (`with_baggage()`, `ctx.get_baggage()`, automatic span attributes)

### Events & Metrics
- ✅ `Event` class → sends to subscribers (PostHog, Slack, Webhook, etc.)
- ✅ `Metric` class → sends to OTLP (OpenTelemetry counters/histograms)
- ✅ Global `track()` function
- ✅ Auto-enrichment with trace context
- ✅ Queue-based event system with circuit breaker protection
- ✅ Event validation (`ValidationConfig`, `Validator`)

### Logging
- ✅ Bring your own logger (standard logging, structlog, loguru)
- ✅ Automatic trace context injection
- ✅ Zero configuration

### Production Features
- ✅ Adaptive sampling (10% baseline, 100% errors/slow)
- ✅ Rate limiting (token bucket)
- ✅ Circuit breaker (subscriber protection)
- ✅ PII redaction (email, phone, SSN, credit card, API keys)
- ✅ Serverless auto-flush (AWS Lambda, GCP Functions, Azure Functions)

### Framework Integrations
- ✅ FastAPI middleware
- ✅ Django middleware
- ✅ Flask integration
- ✅ OpenLLMetry integration (OpenAI, Anthropic, LangChain, LlamaIndex)

### Instrumentation Helpers
- ✅ HTTP instrumentation (`@http_instrumented`, `trace_http_request()`)
- ✅ Database instrumentation (`instrument_database()`, `trace_db_query()`)
- ✅ W3C Trace Context propagation
- ✅ MCP context propagation (`instrument_mcp_client()`, `instrument_mcp_server()`)

### Testing & Development
- ✅ InMemorySpanExporter for unit tests
- ✅ Test helpers (`assert_trace_created()`, `assert_trace_succeeded()`, etc.)
- ✅ ConsoleSpanExporter for debugging
- ✅ Debug utilities (`DebugPrinter`, `is_production()`, `should_enable_debug()`)
- ✅ Isolated tracer provider for library authors

### Event-Driven Observability
- ✅ Webhook/Parking Lot pattern (`ParkingLot`, `@trace_callback`)
- ✅ Distributed workflow tracing (`@trace_distributed_workflow`, `@trace_distributed_step`)
- ✅ Messaging adapters (NATS, Temporal, Cloudflare Queues, SQS, Redis Streams)
- ✅ Context extractors (Datadog, B3, X-Ray, Jaeger)
- ✅ Enhanced messaging context (`ProducerContext`, `ConsumerContext`)
- ✅ DLQ and retry helpers (dead-letter queues, exponential backoff)
- ✅ Message ordering and deduplication
- ✅ Safe baggage schema (`create_safe_baggage_schema()`)

## Comparison with Raw OpenTelemetry

| Feature | Raw OpenTelemetry | autotel |
|---------|------------------|------------|
| Initialization | 20-30 lines | 1 line |
| Decorator API | `@tracer.start_as_current_span("name")` | `@trace` |
| Context access | `trace.get_current_span()` | `ctx` parameter |
| Env config | Manual parsing | Automatic (`OTEL_*` vars) |
| OTLP traces/metrics/logs | Separate providers/exporters/readers | `init(..., metrics=True, logs=True)` |
| Local devtools | Manual endpoint/exporter setup | `init(..., devtools=True)` |
| High-cardinality span names | Custom processor code | `span_name_normalizer="rest-api"` |
| Adaptive sampling | ❌ (collector only) | ✅ Built-in |
| Rate limiting | ❌ | ✅ Built-in |
| PII redaction | ❌ | ✅ Built-in |
| Product events | ❌ | ✅ Built-in |
| Logging integration | Manual | ✅ Automatic |
| Serverless auto-flush | ❌ | ✅ Built-in |
| LLM instrumentation | Manual setup | ✅ OpenLLMetry integration |
| Event validation | ❌ | ✅ Built-in |
| Webhook/Parking Lot | ❌ | ✅ Built-in |
| Distributed workflows | ❌ | ✅ Built-in |
| Multi-vendor context | ❌ | ✅ Datadog, B3, X-Ray, Jaeger |

## Status

Production ready. All core features implemented and tested.

**Python:** 3.11+
**License:** MIT

## License

MIT License - see [LICENSE](LICENSE) file for details.
