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
use std::sync::Arc;

use tracing::{debug, info};

use restate_bifrost::Bifrost;
use restate_core::network::TransportConnect;
use restate_core::{TaskCenter, TaskKind, cancellation_watcher};
use restate_ingestion_client::IngestionClient;
use restate_types::live::Live;
use restate_types::net::address::KafkaIngressPort;
use restate_types::net::listener::Listeners;
use restate_types::schema::Schema;
use restate_wal_protocol::Envelope;

use crate::consumer_group::ConsumerGroupCoordinator;
use crate::handler;

/// Kafka wire protocol-compatible ingress server.
pub struct KafkaProtocolIngress<T: TransportConnect> {
    listeners: Listeners<KafkaIngressPort>,
    schema: Live<Schema>,
    ingestion: IngestionClient<T, Envelope>,
    bifrost: Bifrost,
}

impl<T: TransportConnect> KafkaProtocolIngress<T> {
    pub fn new(
        listeners: Listeners<KafkaIngressPort>,
        schema: Live<Schema>,
        ingestion: IngestionClient<T, Envelope>,
        bifrost: Bifrost,
    ) -> Self {
        Self {
            listeners,
            schema,
            ingestion,
            bifrost,
        }
    }

    pub async fn run(mut self) -> anyhow::Result<()> {
        let mut shutdown = std::pin::pin!(cancellation_watcher());

        let bind_addr = self
            .listeners
            .tcp_address()
            .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 0)));

        let coordinator = Arc::new(ConsumerGroupCoordinator::new());

        info!("Kafka protocol ingress listening on {bind_addr}");

        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    info!("Kafka protocol ingress shutting down");
                    return Ok(());
                }
                accept_result = self.listeners.accept() => {
                    let (stream, peer_addr) = accept_result?;
                    debug!("Kafka client connected from {peer_addr}");

                    let schema = self.schema.clone();
                    let ingestion = self.ingestion.clone();
                    let bifrost = self.bifrost.clone();
                    let coordinator = coordinator.clone();

                    let _ = TaskCenter::spawn(
                        TaskKind::Ingress,
                        "kafka-protocol-connection",
                        async move {
                            handler::handle_connection(
                                stream, schema, ingestion, bifrost, coordinator, bind_addr,
                            )
                            .await;
                            debug!("Kafka client {peer_addr} disconnected");
                            Ok(())
                        },
                    );
                }
            }
        }
    }
}
