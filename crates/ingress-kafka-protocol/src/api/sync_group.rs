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

use kafka_protocol::messages::SyncGroupRequest;
use kafka_protocol::messages::sync_group_response::SyncGroupResponse;

use crate::consumer_group::ConsumerGroupCoordinator;

pub async fn handle(
    request: &SyncGroupRequest,
    coordinator: &Arc<ConsumerGroupCoordinator>,
) -> SyncGroupResponse {
    let group_id = request.group_id.as_str();
    let generation_id = request.generation_id;
    let member_id = request.member_id.as_str();

    let assignments: Vec<_> = request
        .assignments
        .iter()
        .map(|a| (a.member_id.as_str().to_owned(), a.assignment.clone()))
        .collect();

    let (error_code, assignment) = coordinator
        .sync_group(group_id, generation_id, member_id, assignments)
        .await;

    SyncGroupResponse::default()
        .with_error_code(error_code)
        .with_assignment(assignment)
}
