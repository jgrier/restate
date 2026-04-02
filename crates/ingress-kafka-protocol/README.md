# Kafka Protocol Ingress

A Kafka wire protocol-compatible TCP server that lets standard Kafka producers and consumers
interact with Restate. Topics are first-class durable logs backed by Bifrost.

## Overview

This crate implements a subset of the Apache Kafka broker protocol, enough for standard
Kafka client libraries (librdkafka, kafka-clients, etc.) to produce to and consume from
Restate-managed topics. No external Kafka broker is required.

Each topic is backed by its own Bifrost log. Records written via the Kafka Produce API are
durably stored in Bifrost, and can be read back via the Fetch API. Topics can optionally
have a *sink* that routes produced records to a Restate service handler (invocation routing).

## Architecture

```
┌──────────────┐     Kafka wire protocol      ┌─────────────────────┐
│ Kafka Client │ ◄──────────────────────────► │  KafkaProtocolIngress│
│ (kcat, etc.) │     TCP, length-prefixed     │  (server.rs)         │
└──────────────┘                               └─────────┬───────────┘
                                                         │
                                               ┌─────────▼───────────┐
                                               │  handler.rs          │
                                               │  Dispatches by       │
                                               │  API key + version   │
                                               └─────────┬───────────┘
                                                         │
                              ┌──────────┬───────────────┼────────────────┬──────────┐
                              ▼          ▼               ▼                ▼          ▼
                         ┌─────────┐ ┌────────┐   ┌───────────┐   ┌──────────┐ ┌─────────┐
                         │ Produce │ │ Fetch  │   │ Consumer  │   │ Offsets  │ │Metadata │
                         │         │ │        │   │ Groups    │   │          │ │         │
                         └────┬────┘ └───┬────┘   └─────┬─────┘   └────┬─────┘ └─────────┘
                              │          │              │              │
                              ▼          ▼              ▼              ▼
                         ┌─────────────────┐   ┌──────────────┐  ┌──────────────┐
                         │    Bifrost      │   │  Consumer    │  │   In-memory  │
                         │  (append/read)  │   │  Group       │  │   offset     │
                         │                 │   │  Coordinator │  │   store      │
                         └─────────────────┘   └──────────────┘  └──────────────┘
```

### Key Components

- **`server.rs`** — Accepts TCP connections, creates a shared `ConsumerGroupCoordinator`,
  spawns a `handler::handle_connection` task per client.

- **`handler.rs`** — Reads length-prefixed Kafka frames, decodes the request header to
  determine the API key and version, dispatches to the appropriate handler, encodes and
  writes the response.

- **`codec.rs`** — Length-prefixed frame I/O (4-byte big-endian size prefix, 16 MB max).

- **`record.rs`** — `TopicRecord` struct stored in Bifrost. Serialized with flexbuffers
  via the `StorageEncode`/`StorageDecode` traits.

- **`consumer_group.rs`** — In-memory consumer group coordinator. Manages group membership,
  generation-based fencing, partition assignment, and committed offsets.

- **`api/`** — Individual Kafka API handlers, one file per API.

## Data Model

### Topics

Each topic is represented by a `KafkaTopicMapping` (defined in `restate-types`):

```rust
struct KafkaTopicMapping {
    topic: String,          // Topic name
    sink: Option<Sink>,     // Optional invocation routing
    log_id: LogId,          // Bifrost log backing this topic
}
```

Topics are created via the admin REST API and stored in the schema metadata (same persistence
layer as service deployments). Each topic gets a dedicated Bifrost `LogId`, allocated starting
at base `0x0100_0000` to avoid collision with partition processor LogIds.

### Records

Individual records are stored in Bifrost as `TopicRecord`:

```rust
struct TopicRecord {
    key: Option<Bytes>,
    value: Option<Bytes>,
    headers: Vec<(String, Bytes)>,
    timestamp: i64,
}
```

On produce, each Kafka record becomes one Bifrost append. On fetch, stored records are
decoded and reassembled into Kafka record batches.

### Offset Translation

Bifrost LSNs are 1-based; Kafka offsets are 0-based:

```
kafka_offset = lsn - 1
lsn = kafka_offset + 1
```

### Partitions

Each topic has exactly one partition (partition 0). This simplifies consumer group assignment
(one consumer per group gets the partition, the rest are idle standby) and maps naturally to
a single Bifrost log per topic.

## Supported Kafka APIs

| API | Key | Versions | Purpose |
|-----|-----|----------|---------|
| ApiVersions | 18 | 0-3 | Protocol version negotiation |
| Metadata | 3 | 0-8 | Topic/partition discovery, broker info |
| Produce | 0 | 3-9 | Write records to topics |
| Fetch | 1 | 4-12 | Read records from topics |
| ListOffsets | 2 | 0-5 | Query earliest/latest offsets |
| FindCoordinator | 10 | 0-3 | Locate group coordinator (always self) |
| JoinGroup | 11 | 0-7 | Join a consumer group |
| SyncGroup | 14 | 0-5 | Synchronize group assignments |
| Heartbeat | 12 | 0-4 | Keep group membership alive |
| LeaveGroup | 13 | 0-4 | Leave a consumer group |
| OffsetCommit | 8 | 0-8 | Commit consumed offsets |
| OffsetFetch | 9 | 0-7 | Retrieve committed offsets |
| InitProducerId | 22 | 0-4 | Producer initialization (returns dummy) |

## Consumer Groups

The consumer group coordinator (`consumer_group.rs`) is in-memory and single-node (V1).
It implements the standard Kafka consumer group protocol:

1. **JoinGroup** — Members join with protocol metadata. One member is elected leader.
   Generation ID increments on each membership change.
2. **SyncGroup** — Leader sends partition assignments. Coordinator distributes them.
   With 1 partition per topic, one member gets partition 0, the rest sit idle.
3. **Heartbeat** — Members send periodic heartbeats. Missed heartbeats trigger rebalance.
4. **LeaveGroup** — Graceful departure triggers rebalance.

Committed offsets are stored in-memory per group. They survive within a server session
but not across restarts (V1 limitation).

## Configuration

Enable the role in your node config:

```toml
roles = ["worker", "admin", "http-ingress", "kafka-ingress", "metadata-server", "log-server"]

[kafka-ingress]
bind-address = "0.0.0.0:9092"
```

## Topic Management

Topics are managed via the admin REST API:

```bash
# Create a pure durable log topic
curl -X POST http://localhost:9070/kafka-ingress/topics \
  -H 'Content-Type: application/json' \
  -d '{"topic": "events"}'

# Create a topic with invocation routing
curl -X POST http://localhost:9070/kafka-ingress/topics \
  -H 'Content-Type: application/json' \
  -d '{"topic": "greetings", "sink": "service://Greeter/greet"}'

# List topics
curl http://localhost:9070/kafka-ingress/topics

# Delete a topic
curl -X DELETE http://localhost:9070/kafka-ingress/topics/events
```

## Usage

Any standard Kafka client works. With `kcat`:

```bash
# Produce
echo '{"name": "Alice"}' | kcat -b localhost:9092 -t events -P

# Consume from beginning
kcat -b localhost:9092 -t events -C -o beginning

# Consumer group
kcat -b localhost:9092 -G my-group events
```

## Known Limitations (V1)

- **Single partition per topic** — each topic has exactly one partition.
- **In-memory consumer groups** — group state and committed offsets don't survive restarts.
- **Metadata v8 max** — advertises Metadata API up to v8 (non-flex) due to a flex encoding
  interop issue with librdkafka. Does not affect functionality.
- **No authentication** — no SASL or TLS support.
- **No transactions** — `InitProducerId` returns a dummy response; transactional produce
  is not supported.
- **No log compaction** — topic logs grow unbounded; no automatic trimming.
