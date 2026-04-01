// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::net::SocketAddr;

use bytes::BytesMut;
use kafka_protocol::messages::*;
use kafka_protocol::protocol::{Decodable, Encodable};
use tracing::{debug, trace, warn};

use restate_core::network::TransportConnect;
use restate_ingestion_client::IngestionClient;
use restate_types::live::Live;
use restate_types::schema::Schema;
use restate_wal_protocol::Envelope;

use crate::api;
use crate::codec;

/// Handle a single Kafka protocol connection.
pub async fn handle_connection<T: TransportConnect>(
    mut stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    mut schema: Live<Schema>,
    mut ingestion: IngestionClient<T, Envelope>,
    bind_addr: SocketAddr,
) {
    loop {
        let frame = match codec::read_frame(&mut stream).await {
            Ok(frame) => frame,
            Err(e) => {
                if e.kind() == std::io::ErrorKind::UnexpectedEof {
                    debug!("Kafka client disconnected");
                } else {
                    warn!("Error reading Kafka frame: {e}");
                }
                return;
            }
        };

        if let Err(e) =
            dispatch_request(frame, &mut stream, &mut schema, &mut ingestion, bind_addr).await
        {
            warn!("Error handling Kafka request: {e}");
            return;
        }
    }
}

async fn dispatch_request<T: TransportConnect>(
    mut frame: BytesMut,
    stream: &mut (impl tokio::io::AsyncWrite + Unpin),
    schema: &mut Live<Schema>,
    ingestion: &mut IngestionClient<T, Envelope>,
    bind_addr: SocketAddr,
) -> Result<(), anyhow::Error> {
    // Decode request header (version 1 for most, version 2 for tagged fields)
    // We need to peek at the api_key first to determine header version
    if frame.len() < 4 {
        anyhow::bail!("frame too short for request header");
    }

    let api_key = i16::from_be_bytes([frame[0], frame[1]]);
    let api_version = i16::from_be_bytes([frame[2], frame[3]]);

    let api_key_enum =
        ApiKey::try_from(api_key).map_err(|_| anyhow::anyhow!("unsupported API key: {api_key}"))?;
    let header_version = api_key_enum.request_header_version(api_version);

    let header = RequestHeader::decode(&mut frame, header_version)?;
    let correlation_id = header.correlation_id;

    trace!(
        api_key = api_key,
        api_version = api_version,
        correlation_id = correlation_id,
        "Kafka request"
    );

    let response_header_version = api_key_enum.response_header_version(api_version);

    match api_key_enum {
        ApiKey::ApiVersions => {
            let response = api::api_versions::handle(api_version);
            send_response(
                stream,
                correlation_id,
                response_header_version,
                &response,
                api_version,
            )
            .await?;
        }
        ApiKey::Metadata => {
            let request = MetadataRequest::decode(&mut frame, api_version)?;
            let schema_ref = schema.live_load();
            let response = api::metadata::handle(&request, schema_ref, bind_addr);
            send_response(
                stream,
                correlation_id,
                response_header_version,
                &response,
                api_version,
            )
            .await?;
        }
        ApiKey::Produce => {
            let request = ProduceRequest::decode(&mut frame, api_version)?;
            let schema_ref = schema.live_load();
            let response = api::produce::handle(&request, schema_ref, ingestion).await;
            send_response(
                stream,
                correlation_id,
                response_header_version,
                &response,
                api_version,
            )
            .await?;
        }
        ApiKey::InitProducerId => {
            let _request = InitProducerIdRequest::decode(&mut frame, api_version)?;
            let response = api::init_producer::handle();
            send_response(
                stream,
                correlation_id,
                response_header_version,
                &response,
                api_version,
            )
            .await?;
        }
        ApiKey::FindCoordinator => {
            let _request = FindCoordinatorRequest::decode(&mut frame, api_version)?;
            let response = api::find_coordinator::handle(bind_addr);
            send_response(
                stream,
                correlation_id,
                response_header_version,
                &response,
                api_version,
            )
            .await?;
        }
        _ => {
            warn!("Unsupported Kafka API key: {api_key}");
            // We can't easily produce a generic error response for arbitrary API keys,
            // so we just close the connection.
            anyhow::bail!("unsupported API key: {api_key}");
        }
    }

    Ok(())
}

async fn send_response(
    stream: &mut (impl tokio::io::AsyncWrite + Unpin),
    correlation_id: i32,
    header_version: i16,
    response: &impl Encodable,
    api_version: i16,
) -> Result<(), anyhow::Error> {
    let response_header = ResponseHeader::default().with_correlation_id(correlation_id);

    let header_size = response_header.compute_size(header_version)?;
    let body_size = response.compute_size(api_version)?;
    let mut buf = BytesMut::with_capacity(header_size + body_size);
    response_header.encode(&mut buf, header_version)?;
    response.encode(&mut buf, api_version)?;

    codec::write_frame(stream, &buf).await?;
    Ok(())
}
