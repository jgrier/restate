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
use std::time::Duration;

use kafka_protocol::messages::JoinGroupRequest;
use kafka_protocol::messages::join_group_response::{JoinGroupResponse, JoinGroupResponseMember};
use kafka_protocol::protocol::StrBytes;

use crate::consumer_group::ConsumerGroupCoordinator;

pub async fn handle(
    request: &JoinGroupRequest,
    coordinator: &Arc<ConsumerGroupCoordinator>,
) -> JoinGroupResponse {
    let group_id = request.group_id.as_str();
    let member_id = request.member_id.as_str();
    let session_timeout = Duration::from_millis(request.session_timeout_ms.max(0) as u64);

    let protocols: Vec<_> = request
        .protocols
        .iter()
        .map(|p| (p.name.clone(), p.metadata.clone()))
        .collect();

    let result = coordinator
        .join_group(group_id, member_id, protocols, session_timeout)
        .await;

    let mut response = JoinGroupResponse::default();
    response.error_code = result.error_code;
    response.generation_id = result.generation_id;
    response.protocol_name = Some(StrBytes::from_static_str("range"));
    response.leader = StrBytes::from_string(result.leader);
    response.member_id = StrBytes::from_string(result.member_id);
    response.members = result
        .members
        .into_iter()
        .map(|m| {
            JoinGroupResponseMember::default()
                .with_member_id(StrBytes::from_string(m.member_id))
                .with_metadata(m.metadata)
        })
        .collect();

    response
}
