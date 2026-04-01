# Release Notes: Kafka Protocol Ingress

## New Feature

### What Changed

Added a Kafka wire protocol-compatible TCP listener that allows standard Kafka producers to write events directly to Restate without an intermediate Kafka broker. This is a new opt-in role (`kafka-ingress`) that listens on port 9092 by default.

A new admin API is provided for managing topic-to-service mappings:

- `POST /kafka-ingress/topics` — create a topic mapping with a sink URI
- `GET /kafka-ingress/topics` — list all mappings
- `GET /kafka-ingress/topics/{topic}` — get a specific mapping
- `DELETE /kafka-ingress/topics/{topic}` — remove a mapping

The server implements a minimal subset of the Kafka broker protocol:
- ApiVersions (API key 18) — client capability negotiation
- Metadata (API key 3) — topic/partition discovery
- Produce (API key 0) — message production
- InitProducerId (API key 22) — idempotent producer setup
- FindCoordinator (API key 10) — coordinator discovery

Each mapped topic is presented as having a single partition (partition 0). Restate handles internal partitioning via partition keys. Produced messages are converted to service invocations using the same path as existing Kafka subscriptions.

### Why This Matters

This simplifies architectures where producers want to send events to Restate but do not need (or want) an intermediate Kafka broker. Any standard Kafka producer library can connect directly to Restate.

### Impact on Users

- **Opt-in**: The `kafka-ingress` role must be explicitly enabled in the node configuration
- **No breaking changes**: Existing Kafka subscriptions and HTTP ingress are unaffected
- **Topic mappings**: Must be created via the admin API before producers can write to them

### Configuration

Enable the role in your node configuration:

```toml
roles = ["worker", "admin", "http-ingress", "kafka-ingress"]

[kafka-ingress]
bind-address = "0.0.0.0:9092"
```

Create a topic mapping:

```bash
curl -X POST http://localhost:9070/kafka-ingress/topics \
  -H 'Content-Type: application/json' \
  -d '{"topic": "my-topic", "sink": "service://MyService/myHandler"}'
```

Then produce messages using any Kafka client targeting `localhost:9092`.
