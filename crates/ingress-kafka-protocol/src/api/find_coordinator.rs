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

use kafka_protocol::messages::{BrokerId, FindCoordinatorResponse};
use kafka_protocol::protocol::StrBytes;

/// Handle FindCoordinator: return self as the coordinator.
pub fn handle(bind_addr: SocketAddr) -> FindCoordinatorResponse {
    let advertised_ip = if bind_addr.ip().is_unspecified() {
        IpAddr::V4(Ipv4Addr::LOCALHOST)
    } else {
        bind_addr.ip()
    };

    FindCoordinatorResponse::default()
        .with_node_id(BrokerId(0))
        .with_host(StrBytes::from_string(advertised_ip.to_string()))
        .with_port(bind_addr.port() as i32)
}
