// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use restate_types::flexbuffers_storage_encode_decode;

/// A single record stored in a Bifrost topic log.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicRecord {
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
    pub headers: Vec<(String, Bytes)>,
    pub timestamp: i64,
}

flexbuffers_storage_encode_decode!(TopicRecord);
