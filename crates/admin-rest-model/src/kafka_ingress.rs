// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use http::Uri;
use serde::{Deserialize, Serialize};
use serde_with::serde_as;

use restate_types::schema::kafka_ingress::KafkaTopicMapping;

#[serde_as]
#[cfg_attr(feature = "schema", derive(utoipa::ToSchema))]
#[derive(Debug, Serialize, Deserialize)]
pub struct CreateKafkaTopicMappingRequest {
    /// # Topic
    ///
    /// The Kafka topic name that producers will use when sending messages.
    pub topic: String,
    /// # Sink
    ///
    /// Optional sink uri. If provided, produced records will trigger service invocations.
    /// Accepted forms:
    ///
    /// * `service://<service_name>/<handler_name>`, e.g. `service://Counter/count`
    ///
    /// If omitted, the topic is a pure durable log.
    #[serde_as(as = "Option<serde_with::DisplayFromStr>")]
    #[cfg_attr(feature = "schema", schema(value_type = Option<String>, format = "uri"))]
    #[serde(default)]
    pub sink: Option<Uri>,
}

/// Kafka topic mapping details.
#[cfg_attr(feature = "schema", derive(utoipa::ToSchema))]
#[derive(Debug, Deserialize, Serialize)]
pub struct KafkaTopicMappingResponse {
    pub topic: String,
    pub sink: Option<String>,
}

impl From<&KafkaTopicMapping> for KafkaTopicMappingResponse {
    fn from(value: &KafkaTopicMapping) -> Self {
        Self {
            topic: value.topic.clone(),
            sink: value.sink.as_ref().map(|s| s.to_string()),
        }
    }
}

/// List of all kafka topic mappings.
#[cfg_attr(feature = "schema", derive(utoipa::ToSchema))]
#[derive(Debug, Deserialize, Serialize)]
pub struct ListKafkaTopicMappingsResponse {
    pub topics: Vec<KafkaTopicMappingResponse>,
}
