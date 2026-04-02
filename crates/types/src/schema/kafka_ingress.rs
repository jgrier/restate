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
use serde::{Deserialize, Serialize};

use crate::flexbuffers_storage_encode_decode;
use crate::logs::LogId;
use crate::schema::subscriptions::Sink;

/// A mapping from a Kafka topic name to a Restate service handler, backed by a Bifrost log.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct KafkaTopicMapping {
    pub topic: String,
    /// Optional handler to invoke on produce. Topics without a handler are pure durable logs.
    pub handler: Option<Sink>,
    /// The Bifrost log backing this topic.
    pub log_id: LogId,
    /// Optional output topic name. When set together with a handler, the handler's return
    /// value is written to this topic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_topic: Option<String>,
    /// Resolved LogId of the output topic. Populated at creation time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_log_id: Option<LogId>,
}

/// A single record stored in a Bifrost topic log.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicRecord {
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
    pub headers: Vec<(String, Bytes)>,
    pub timestamp: i64,
}

flexbuffers_storage_encode_decode!(TopicRecord);

/// Resolver trait for Kafka topic mappings.
pub trait KafkaTopicMappingResolver {
    fn get_kafka_topic_mapping(&self, topic: &str) -> Option<&KafkaTopicMapping>;
    fn list_kafka_topic_mappings(&self) -> Vec<&KafkaTopicMapping>;
}
