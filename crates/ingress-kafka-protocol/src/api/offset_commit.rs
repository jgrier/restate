// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use kafka_protocol::messages::offset_commit_response::{
    OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
use kafka_protocol::messages::{OffsetCommitRequest, OffsetCommitResponse, TopicName};
use kafka_protocol::protocol::StrBytes;

use crate::consumer_group::ConsumerGroupCoordinator;

pub async fn handle(
    request: &OffsetCommitRequest,
    coordinator: &Arc<ConsumerGroupCoordinator>,
) -> OffsetCommitResponse {
    let group_id = request.group_id.as_str();
    let generation_id = request.generation_id_or_member_epoch;
    let member_id = request.member_id.as_str();

    // Collect all offsets to commit
    let mut commit_offsets = Vec::new();
    for topic_req in &request.topics {
        let topic_name = topic_req.name.as_str();
        for partition_req in &topic_req.partitions {
            commit_offsets.push((
                topic_name.to_owned(),
                partition_req.partition_index,
                partition_req.committed_offset,
            ));
        }
    }

    let results = coordinator
        .commit_offsets(group_id, generation_id, member_id, commit_offsets)
        .await;

    // Group results back by topic
    let mut topic_map: std::collections::HashMap<String, Vec<OffsetCommitResponsePartition>> =
        std::collections::HashMap::new();
    for (topic, partition, error_code) in results {
        topic_map.entry(topic).or_default().push(
            OffsetCommitResponsePartition::default()
                .with_partition_index(partition)
                .with_error_code(error_code),
        );
    }

    let mut response = OffsetCommitResponse::default();
    response.topics = topic_map
        .into_iter()
        .map(|(topic, partitions)| {
            OffsetCommitResponseTopic::default()
                .with_name(TopicName::from(StrBytes::from_string(topic)))
                .with_partitions(partitions)
        })
        .collect();

    response
}
