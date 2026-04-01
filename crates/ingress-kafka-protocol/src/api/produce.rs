// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use bytes::Bytes;
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::{ProduceRequest, ProduceResponse, TopicName};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{Record, RecordBatchDecoder, NO_PRODUCER_ID};
use tracing::warn;

use restate_core::network::TransportConnect;
use restate_ingestion_client::{IngestionClient, IngestionError};
use restate_storage_api::deduplication_table::DedupInformation;
use restate_types::identifiers::{
    InvocationId, PartitionProcessorRpcRequestId, WithPartitionKey, partitioner,
};
use restate_types::invocation::{Header, InvocationTarget, ServiceInvocation};
use restate_types::schema::Schema;
use restate_types::schema::invocation_target::{DeploymentStatus, InvocationTargetResolver};
use restate_types::schema::kafka_ingress::{KafkaTopicMapping, KafkaTopicMappingResolver};
use restate_types::schema::subscriptions::{EventInvocationTargetTemplate, Sink};
use restate_wal_protocol::{Command, Destination, Envelope, Source};

/// Handle a Produce request: convert each record into a ServiceInvocation and ingest it.
pub async fn handle<T: TransportConnect>(
    request: &ProduceRequest,
    schema: &Schema,
    ingestion: &mut IngestionClient<T, Envelope>,
) -> ProduceResponse {
    let mut response = ProduceResponse::default();

    for topic_data in &request.topic_data {
        let topic_name = topic_data.name.as_str();

        let mapping = schema.get_kafka_topic_mapping(topic_name);

        let mut partition_responses = Vec::new();
        for partition_data in &topic_data.partition_data {
            let partition_idx = partition_data.index;

            if let Some(mapping) = &mapping {
                match process_partition_records(
                    mapping,
                    schema,
                    ingestion,
                    &partition_data.records,
                    topic_name,
                    partition_idx,
                )
                .await
                {
                    Ok(base_offset) => {
                        partition_responses.push(
                            PartitionProduceResponse::default()
                                .with_index(partition_idx)
                                .with_base_offset(base_offset),
                        );
                    }
                    Err(e) => {
                        warn!("Error processing produce for topic {topic_name}: {e}");
                        partition_responses.push(
                            PartitionProduceResponse::default()
                                .with_index(partition_idx)
                                .with_error_code(
                                    // UNKNOWN_SERVER_ERROR = 1  (generic server error)
                                    1,
                                ),
                        );
                    }
                }
            } else {
                // Topic not mapped
                partition_responses.push(
                    PartitionProduceResponse::default()
                        .with_index(partition_idx)
                        .with_error_code(3), // UNKNOWN_TOPIC_OR_PARTITION
                );
            }
        }

        response.responses.push(
            TopicProduceResponse::default()
                .with_name(TopicName::from(StrBytes::from_string(
                    topic_name.to_owned(),
                )))
                .with_partition_responses(partition_responses),
        );
    }

    response
}

async fn process_partition_records<T: TransportConnect>(
    mapping: &KafkaTopicMapping,
    schema: &Schema,
    ingestion: &mut IngestionClient<T, Envelope>,
    records_bytes: &Option<Bytes>,
    topic_name: &str,
    partition_idx: i32,
) -> Result<i64, anyhow::Error> {
    let Some(records_bytes) = records_bytes else {
        return Ok(0);
    };

    let record_set = RecordBatchDecoder::decode(&mut records_bytes.clone())?;

    let mut base_offset = 0i64;
    for (offset, record) in record_set.records.iter().enumerate() {
        let offset = offset as i64;
        let envelope = build_envelope(mapping, schema, record, topic_name, partition_idx, offset)?;
        let partition_key = envelope.partition_key();

        ingestion
            .ingest(partition_key, envelope)
            .await
            .map_err(|e: IngestionError| anyhow::anyhow!("ingestion error: {e}"))?;

        base_offset = offset;
    }

    Ok(base_offset)
}

fn build_envelope(
    mapping: &KafkaTopicMapping,
    schema: &Schema,
    record: &Record,
    topic_name: &str,
    partition: i32,
    offset: i64,
) -> Result<Envelope, anyhow::Error> {
    let Sink::Invocation {
        ref event_invocation_target_template,
    } = mapping.sink;

    let key = record.key.as_ref().cloned().unwrap_or_default();
    let payload = record.value.as_ref().cloned().unwrap_or_default();

    // Build headers from the record (IndexMap<StrBytes, Option<Bytes>>)
    let headers: Vec<Header> = record
        .headers
        .iter()
        .filter_map(|(name, value)| {
            let value = value.as_ref()?;
            Some(Header::new(
                name.as_str().to_owned(),
                String::from_utf8_lossy(value).into_owned(),
            ))
        })
        .collect();

    let invocation_target = match event_invocation_target_template {
        EventInvocationTargetTemplate::Service { name, handler } => {
            InvocationTarget::service(name.clone(), handler.clone())
        }
        EventInvocationTargetTemplate::VirtualObject {
            name,
            handler,
            handler_ty,
        } => InvocationTarget::virtual_object(
            name.clone(),
            std::str::from_utf8(&key)
                .map_err(|e| anyhow::anyhow!("The Kafka record key must be valid UTF-8: {e}"))?
                .to_owned(),
            handler.clone(),
            *handler_ty,
        ),
        EventInvocationTargetTemplate::Workflow {
            name,
            handler,
            handler_ty,
        } => InvocationTarget::workflow(
            name.clone(),
            std::str::from_utf8(&key)
                .map_err(|e| anyhow::anyhow!("The Kafka record key must be valid UTF-8: {e}"))?
                .to_owned(),
            handler.clone(),
            *handler_ty,
        ),
    };

    // Resolve deployment and validate
    let target = schema
        .resolve_latest_invocation_target(
            invocation_target.service_name(),
            invocation_target.handler_name(),
        )
        .ok_or_else(|| anyhow::anyhow!("Service and handler are not registered"))?;

    if let DeploymentStatus::Deprecated(dp_id) = target.deployment_status {
        anyhow::bail!(
            "the service {} is exposed by the deprecated deployment {dp_id}, please upgrade the SDK.",
            invocation_target.service_name()
        );
    }

    let invocation_retention = target.compute_retention(false);

    // Generate deterministic invocation ID using topic + partition + offset as seed
    let seed = ProducePartitionKeySeed {
        topic: topic_name,
        partition: &partition,
        offset: &offset,
    };

    let invocation_id = InvocationId::generate_or_else(&invocation_target, None, || {
        partitioner::HashPartitioner::compute_partition_key(seed)
    });

    let mut service_invocation = Box::new(ServiceInvocation::initialize(
        invocation_id,
        invocation_target,
        restate_types::invocation::Source::Ingress(PartitionProcessorRpcRequestId::new()),
    ));
    service_invocation.argument = payload;
    service_invocation.headers = headers;
    service_invocation.with_retention(invocation_retention);

    // Dedup only for idempotent producers (producer_id >= 0). The producer_id + sequence
    // pair uniquely identifies a message from an idempotent producer, enabling retry safety.
    // Non-idempotent producers (producer_id == NO_PRODUCER_ID) get no dedup.
    let dedup = if record.producer_id != NO_PRODUCER_ID {
        let dedup_key = xxhash_rust::xxh3::xxh3_128(
            format!(
                "{topic_name}:{partition}:{}:{}",
                record.producer_id, record.sequence
            )
            .as_bytes(),
        );
        Some(DedupInformation::producer(
            dedup_key,
            record.sequence as u64,
        ))
    } else {
        None
    };

    let header = restate_wal_protocol::Header {
        source: Source::Ingress {},
        dest: Destination::Processor {
            partition_key: service_invocation.partition_key(),
            dedup,
        },
    };

    Ok(Envelope::new(header, Command::Invoke(service_invocation)))
}

#[derive(Hash)]
struct ProducePartitionKeySeed<'a> {
    topic: &'a str,
    partition: &'a i32,
    offset: &'a i64,
}
