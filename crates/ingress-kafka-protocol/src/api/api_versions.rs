// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kafka_protocol::messages::api_versions_response::ApiVersion;
use kafka_protocol::messages::{ApiKey, ApiVersionsResponse};

/// Build an ApiVersions response advertising our supported APIs.
pub fn handle(_api_version: i16) -> ApiVersionsResponse {
    let mut response = ApiVersionsResponse::default();
    response.error_code = 0;

    response.api_keys = vec![
        ApiVersion::default()
            .with_api_key(ApiKey::ApiVersions as i16)
            .with_min_version(0)
            .with_max_version(3),
        ApiVersion::default()
            .with_api_key(ApiKey::Metadata as i16)
            .with_min_version(0)
            .with_max_version(8),
        ApiVersion::default()
            .with_api_key(ApiKey::Produce as i16)
            .with_min_version(3)
            .with_max_version(9),
        ApiVersion::default()
            .with_api_key(ApiKey::Fetch as i16)
            .with_min_version(4)
            .with_max_version(12),
        ApiVersion::default()
            .with_api_key(ApiKey::ListOffsets as i16)
            .with_min_version(0)
            .with_max_version(5),
        ApiVersion::default()
            .with_api_key(ApiKey::InitProducerId as i16)
            .with_min_version(0)
            .with_max_version(4),
        ApiVersion::default()
            .with_api_key(ApiKey::FindCoordinator as i16)
            .with_min_version(0)
            .with_max_version(3),
        ApiVersion::default()
            .with_api_key(ApiKey::JoinGroup as i16)
            .with_min_version(0)
            .with_max_version(7),
        ApiVersion::default()
            .with_api_key(ApiKey::SyncGroup as i16)
            .with_min_version(0)
            .with_max_version(5),
        ApiVersion::default()
            .with_api_key(ApiKey::Heartbeat as i16)
            .with_min_version(0)
            .with_max_version(4),
        ApiVersion::default()
            .with_api_key(ApiKey::LeaveGroup as i16)
            .with_min_version(0)
            .with_max_version(4),
        ApiVersion::default()
            .with_api_key(ApiKey::OffsetCommit as i16)
            .with_min_version(0)
            .with_max_version(8),
        ApiVersion::default()
            .with_api_key(ApiKey::OffsetFetch as i16)
            .with_min_version(0)
            .with_max_version(7),
    ];

    response
}
