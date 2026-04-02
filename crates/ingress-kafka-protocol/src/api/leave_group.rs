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

use kafka_protocol::messages::{LeaveGroupRequest, LeaveGroupResponse};

use crate::consumer_group::ConsumerGroupCoordinator;

pub async fn handle(
    request: &LeaveGroupRequest,
    coordinator: &Arc<ConsumerGroupCoordinator>,
) -> LeaveGroupResponse {
    let error_code = coordinator
        .leave_group(request.group_id.as_str(), request.member_id.as_str())
        .await;

    LeaveGroupResponse::default().with_error_code(error_code)
}
