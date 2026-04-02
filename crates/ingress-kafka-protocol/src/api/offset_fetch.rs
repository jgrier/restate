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

use kafka_protocol::messages::offset_fetch_response::{
    OffsetFetchResponsePartition, OffsetFetchResponseTopic,
};
use kafka_protocol::messages::{OffsetFetchRequest, OffsetFetchResponse, TopicName};
use kafka_protocol::protocol::StrBytes;

use crate::consumer_group::ConsumerGroupCoordinator;

pub async fn handle(
    request: &OffsetFetchRequest,
    coordinator: &Arc<ConsumerGroupCoordinator>,
) -> OffsetFetchResponse {
    let group_id = request.group_id.as_str();

    // Collect requested topics/partitions
    let topics: Vec<(String, Vec<i32>)> = request
        .topics
        .as_ref()
        .map(|topics| {
            topics
                .iter()
                .map(|t| {
                    let partitions = t.partition_indexes.to_vec();
                    (t.name.as_str().to_owned(), partitions)
                })
                .collect()
        })
        .unwrap_or_default();

    let results = coordinator.fetch_offsets(group_id, topics).await;

    let mut response = OffsetFetchResponse::default();
    response.topics = results
        .into_iter()
        .map(|(topic, partitions)| {
            OffsetFetchResponseTopic::default()
                .with_name(TopicName::from(StrBytes::from_string(topic)))
                .with_partitions(
                    partitions
                        .into_iter()
                        .map(|(partition, offset, error_code)| {
                            OffsetFetchResponsePartition::default()
                                .with_partition_index(partition)
                                .with_committed_offset(offset)
                                .with_error_code(error_code)
                        })
                        .collect(),
                )
        })
        .collect();

    response
}
