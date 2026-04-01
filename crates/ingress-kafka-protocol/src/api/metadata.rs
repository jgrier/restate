// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::{BrokerId, MetadataRequest, MetadataResponse, TopicName};
use kafka_protocol::protocol::StrBytes;

use restate_types::schema::Schema;
use restate_types::schema::kafka_ingress::KafkaTopicMappingResolver;

const BROKER_ID: i32 = 0;

/// Build a Metadata response. Each mapped topic is presented as having 1 partition (partition 0).
pub fn handle(
    request: &MetadataRequest,
    schema: &Schema,
    bind_addr: SocketAddr,
) -> MetadataResponse {
    let mut response = MetadataResponse::default();

    // Advertise loopback when bound to unspecified, since 0.0.0.0 is not connectable.
    let advertised_ip = if bind_addr.ip().is_unspecified() {
        IpAddr::V4(Ipv4Addr::LOCALHOST)
    } else {
        bind_addr.ip()
    };

    // We present ourselves as the single broker
    response.brokers = vec![
        MetadataResponseBroker::default()
            .with_node_id(BrokerId(BROKER_ID))
            .with_host(StrBytes::from_string(advertised_ip.to_string()))
            .with_port(bind_addr.port() as i32),
    ];

    response.controller_id = BrokerId(BROKER_ID);

    // If the client requests specific topics, return only those.
    // If topics is None (= request all topics), return all mapped topics.
    let mappings = schema.list_kafka_topic_mappings();

    let requested_topics: Vec<MetadataResponseTopic> = if let Some(ref topics) = request.topics {
        topics
            .iter()
            .map(|req_topic| {
                let topic_name = req_topic.name.as_ref().map(|n| n.as_str()).unwrap_or("");
                if let Some(_mapping) = schema.get_kafka_topic_mapping(topic_name) {
                    make_topic_response(topic_name)
                } else {
                    // Unknown topic
                    let mut topic_resp = MetadataResponseTopic::default();
                    topic_resp.error_code = 3; // UNKNOWN_TOPIC_OR_PARTITION
                    topic_resp.name = req_topic.name.clone();
                    topic_resp
                }
            })
            .collect()
    } else {
        mappings
            .iter()
            .map(|m| make_topic_response(&m.topic))
            .collect()
    };

    response.topics = requested_topics;
    response
}

fn make_topic_response(topic_name: &str) -> MetadataResponseTopic {
    let partition = MetadataResponsePartition::default()
        .with_partition_index(0)
        .with_leader_id(BrokerId(BROKER_ID))
        .with_replica_nodes(vec![BrokerId(BROKER_ID)])
        .with_isr_nodes(vec![BrokerId(BROKER_ID)]);

    MetadataResponseTopic::default()
        .with_name(Some(TopicName::from(StrBytes::from_string(
            topic_name.to_owned(),
        ))))
        .with_partitions(vec![partition])
}
