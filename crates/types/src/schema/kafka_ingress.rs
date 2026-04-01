// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::{Deserialize, Serialize};

use crate::schema::subscriptions::Sink;

/// A mapping from a Kafka topic name to a Restate service sink.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct KafkaTopicMapping {
    pub topic: String,
    pub sink: Sink,
}

/// Resolver trait for Kafka topic mappings.
pub trait KafkaTopicMappingResolver {
    fn get_kafka_topic_mapping(&self, topic: &str) -> Option<&KafkaTopicMapping>;
    fn list_kafka_topic_mappings(&self) -> Vec<&KafkaTopicMapping>;
}
