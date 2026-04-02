// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use super::error::*;
use crate::state::AdminServiceState;

use restate_admin_rest_model::kafka_ingress::*;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Json, http};
use restate_errors::warn_it;
use restate_types::schema::registry::MetadataService;

/// Create kafka topic mapping
///
/// Creates a new kafka topic mapping that routes messages from a Kafka topic to a Restate service handler.
/// Standard Kafka producers can then send messages to the configured topic through the Kafka protocol ingress.
#[utoipa::path(
    post,
    path = "/kafka-ingress/topics",
    operation_id = "create_kafka_topic_mapping",
    tag = "kafka_ingress",
    request_body = CreateKafkaTopicMappingRequest,
    responses(
        (status = 201, description = "Kafka topic mapping created successfully", body = KafkaTopicMappingResponse, headers(
            ("Location" = String, description = "URI of the created kafka topic mapping")
        )),
        MetaApiError
    )
)]
pub async fn create_kafka_topic_mapping<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Json(payload): Json<CreateKafkaTopicMappingRequest>,
) -> Result<impl axum::response::IntoResponse, MetaApiError>
where
    Metadata: MetadataService,
{
    let mapping = state
        .schema_registry
        .create_kafka_topic_mapping(payload.topic, payload.handler, payload.output_topic)
        .await
        .inspect_err(|e| warn_it!(e))?;

    Ok((
        StatusCode::CREATED,
        [(
            http::header::LOCATION,
            format!("kafka-ingress/topics/{}", mapping.topic),
        )],
        Json(KafkaTopicMappingResponse::from(&mapping)),
    ))
}

/// Get kafka topic mapping
///
/// Returns the details of a specific kafka topic mapping, including the topic name and handler target.
#[utoipa::path(
    get,
    path = "/kafka-ingress/topics/{topic}",
    operation_id = "get_kafka_topic_mapping",
    tag = "kafka_ingress",
    params(
        ("topic" = String, Path, description = "Kafka topic name"),
    ),
    responses(
        (status = 200, description = "Kafka topic mapping details", body = KafkaTopicMappingResponse),
        MetaApiError
    )
)]
pub async fn get_kafka_topic_mapping<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Path(topic): Path<String>,
) -> Result<Json<KafkaTopicMappingResponse>, MetaApiError>
where
    Metadata: MetadataService,
{
    let mapping = state
        .schema_registry
        .get_kafka_topic_mapping(&topic)
        .ok_or_else(|| MetaApiError::KafkaTopicMappingNotFound(topic))?;

    Ok(KafkaTopicMappingResponse::from(&mapping).into())
}

/// List kafka topic mappings
///
/// Returns a list of all registered kafka topic mappings.
#[utoipa::path(
    get,
    path = "/kafka-ingress/topics",
    operation_id = "list_kafka_topic_mappings",
    tag = "kafka_ingress",
    responses(
        (status = 200, description = "List of all kafka topic mappings", body = ListKafkaTopicMappingsResponse)
    )
)]
pub async fn list_kafka_topic_mappings<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
) -> Json<ListKafkaTopicMappingsResponse>
where
    Metadata: MetadataService,
{
    let mappings = state.schema_registry.list_kafka_topic_mappings();

    ListKafkaTopicMappingsResponse {
        topics: mappings
            .iter()
            .map(KafkaTopicMappingResponse::from)
            .collect(),
    }
    .into()
}

/// Delete kafka topic mapping
///
/// Deletes a kafka topic mapping. Messages sent to this topic will no longer be routed to Restate.
#[utoipa::path(
    delete,
    path = "/kafka-ingress/topics/{topic}",
    operation_id = "delete_kafka_topic_mapping",
    tag = "kafka_ingress",
    params(
        ("topic" = String, Path, description = "Kafka topic name"),
    ),
    responses(
        (status = 202, description = "Kafka topic mapping deletion accepted"),
        MetaApiError
    )
)]
pub async fn delete_kafka_topic_mapping<Metadata, Discovery, Telemetry, Invocations, Transport>(
    State(state): State<AdminServiceState<Metadata, Discovery, Telemetry, Invocations, Transport>>,
    Path(topic): Path<String>,
) -> Result<StatusCode, MetaApiError>
where
    Metadata: MetadataService,
{
    state
        .schema_registry
        .delete_kafka_topic_mapping(&topic)
        .await
        .inspect_err(|e| warn_it!(e))?;
    Ok(StatusCode::ACCEPTED)
}
