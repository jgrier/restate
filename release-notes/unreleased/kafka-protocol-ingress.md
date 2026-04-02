# Release Notes: Kafka Protocol Ingress

## New Feature

### What Changed

Added a Kafka wire protocol-compatible TCP listener that allows standard Kafka producers and consumers
to interact with Restate topics. Topics are first-class durable logs backed by Bifrost.

**Key capabilities:**

- **Produce**: Write records to topics; records are durably stored in Bifrost logs
- **Consume**: Read records from topics via Fetch API with LSN-based offsets
- **Consumer groups**: Proper Kafka consumer group coordination (JoinGroup, SyncGroup, Heartbeat, LeaveGroup)
- **Offset management**: OffsetCommit and OffsetFetch for consumer group offset tracking
- **Optional invocation routing**: Topics can optionally route produced records to service handlers
- **Output topic routing**: When a handler completes, its return value can be written to a configured output topic, enabling `input → handler → output` pipelines

A new admin API is provided for managing topic mappings:

- `POST /kafka-ingress/topics` — create a topic mapping (handler is optional)
- `GET /kafka-ingress/topics` — list all mappings
- `GET /kafka-ingress/topics/{topic}` — get a specific mapping
- `DELETE /kafka-ingress/topics/{topic}` — remove a mapping

Supported Kafka protocol APIs:
- ApiVersions, Metadata, Produce, Fetch, ListOffsets
- InitProducerId, FindCoordinator
- JoinGroup, SyncGroup, Heartbeat, LeaveGroup
- OffsetCommit, OffsetFetch

Each topic is presented as having a single partition (partition 0), backed by its own Bifrost log.

### Why This Matters

This enables Restate to serve as a lightweight durable topic system, allowing standard Kafka producer
and consumer libraries to interact directly with Restate without an intermediate Kafka broker.

### Impact on Users

- **Opt-in**: The `kafka-ingress` role must be explicitly enabled in the node configuration
- **No breaking changes**: Existing Kafka subscriptions and HTTP ingress are unaffected
- **Topic mappings**: Must be created via the admin API before producing or consuming

### Configuration

Enable the role in your node configuration:

```toml
roles = ["worker", "admin", "http-ingress", "kafka-ingress"]

[kafka-ingress]
bind-address = "0.0.0.0:9092"
```

Create a topic mapping (with optional handler):

```bash
# Pure durable log (no invocation routing)
curl -X POST http://localhost:9070/kafka-ingress/topics \
  -H 'Content-Type: application/json' \
  -d '{"topic": "events"}'

# With invocation routing
curl -X POST http://localhost:9070/kafka-ingress/topics \
  -H 'Content-Type: application/json' \
  -d '{"topic": "greetings", "handler": "service://Greeter/greet"}'

# With handler + output topic pipeline (output topic must exist first)
curl -X POST http://localhost:9070/kafka-ingress/topics \
  -H 'Content-Type: application/json' \
  -d '{"topic": "results"}'
curl -X POST http://localhost:9070/kafka-ingress/topics \
  -H 'Content-Type: application/json' \
  -d '{"topic": "input", "handler": "service://Processor/process", "output_topic": "results"}'
```

Then produce and consume using any Kafka client targeting `localhost:9092`.
