// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use restate_bifrost::Bifrost;
use restate_core::network::TransportConnect;
use restate_core::{TaskCenter, TaskKind};
use restate_ingestion_client::IngestionClient;
use restate_ingress_kafka_protocol::KafkaProtocolIngress;
use restate_types::live::Live;
use restate_types::net::listener::AddressBook;
use restate_types::schema::Schema;
use restate_wal_protocol::Envelope;

pub struct KafkaProtocolIngressRole<T: TransportConnect> {
    server: KafkaProtocolIngress<T>,
}

impl<T: TransportConnect> KafkaProtocolIngressRole<T> {
    pub fn create(
        address_book: &mut AddressBook,
        schema: Live<Schema>,
        ingestion: IngestionClient<T, Envelope>,
        bifrost: Bifrost,
    ) -> Self {
        let listeners = address_book.take_listeners();
        let server = KafkaProtocolIngress::new(listeners, schema, ingestion, bifrost);
        Self { server }
    }

    pub fn start(self) -> Result<(), anyhow::Error> {
        TaskCenter::spawn(
            TaskKind::KafkaProtocolIngressRole,
            "kafka-protocol-ingress",
            self.server.run(),
        )?;
        Ok(())
    }
}
