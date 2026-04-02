// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kafka_protocol::messages::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
};
use kafka_protocol::messages::{ListOffsetsRequest, ListOffsetsResponse, TopicName};
use kafka_protocol::protocol::StrBytes;
use tracing::warn;

use restate_bifrost::Bifrost;
use restate_bifrost::loglet::FindTailOptions;
use restate_types::logs::{Lsn, SequenceNumber};
use restate_types::schema::Schema;
use restate_types::schema::kafka_ingress::KafkaTopicMappingResolver;

/// Handle a ListOffsets request.
pub async fn handle(
    request: &ListOffsetsRequest,
    schema: &Schema,
    bifrost: &Bifrost,
) -> ListOffsetsResponse {
    let mut response = ListOffsetsResponse::default();

    for topic_req in &request.topics {
        let topic_name = topic_req.name.as_str();
        let mapping = schema.get_kafka_topic_mapping(topic_name);

        let mut partition_responses = Vec::new();

        for partition_req in &topic_req.partitions {
            if partition_req.partition_index != 0 {
                partition_responses.push(
                    ListOffsetsPartitionResponse::default()
                        .with_partition_index(partition_req.partition_index)
                        .with_error_code(3), // UNKNOWN_TOPIC_OR_PARTITION
                );
                continue;
            }

            let Some(mapping) = &mapping else {
                partition_responses.push(
                    ListOffsetsPartitionResponse::default()
                        .with_partition_index(0)
                        .with_error_code(3),
                );
                continue;
            };

            let log_id = mapping.log_id;
            let timestamp = partition_req.timestamp;

            match resolve_offset(bifrost, log_id, timestamp).await {
                Ok(offset) => {
                    partition_responses.push(
                        ListOffsetsPartitionResponse::default()
                            .with_partition_index(0)
                            .with_offset(offset)
                            .with_timestamp(timestamp),
                    );
                }
                Err(e) => {
                    warn!("Error in ListOffsets for topic {topic_name}: {e}");
                    partition_responses.push(
                        ListOffsetsPartitionResponse::default()
                            .with_partition_index(0)
                            .with_error_code(1),
                    );
                }
            }
        }

        response.topics.push(
            ListOffsetsTopicResponse::default()
                .with_name(TopicName::from(StrBytes::from_string(
                    topic_name.to_owned(),
                )))
                .with_partitions(partition_responses),
        );
    }

    response
}

async fn resolve_offset(
    bifrost: &Bifrost,
    log_id: restate_types::logs::LogId,
    timestamp: i64,
) -> Result<i64, anyhow::Error> {
    match timestamp {
        // Latest offset
        -1 => {
            let tail = bifrost
                .find_tail(log_id, FindTailOptions::default())
                .await
                .map_err(|e| anyhow::anyhow!("find_tail: {e}"))?;
            Ok(lsn_to_kafka_offset(tail.offset()))
        }
        // Earliest offset
        -2 => {
            let trim_point = bifrost
                .get_trim_point(log_id)
                .await
                .map_err(|e| anyhow::anyhow!("get_trim_point: {e}"))?;
            if trim_point == Lsn::INVALID {
                Ok(0)
            } else {
                Ok(lsn_to_kafka_offset(trim_point.next()))
            }
        }
        // Specific timestamp — not supported in V1, return earliest
        _ => Ok(0),
    }
}

fn lsn_to_kafka_offset(lsn: Lsn) -> i64 {
    let raw: u64 = lsn.into();
    raw as i64 - 1
}
