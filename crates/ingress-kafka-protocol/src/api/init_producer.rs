// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::atomic::{AtomicI64, Ordering};

use kafka_protocol::messages::{InitProducerIdResponse, ProducerId};

/// Monotonically increasing synthetic producer ID counter.
static NEXT_PRODUCER_ID: AtomicI64 = AtomicI64::new(1);

/// Handle InitProducerId: assign a synthetic producer ID.
pub fn handle() -> InitProducerIdResponse {
    let id = NEXT_PRODUCER_ID.fetch_add(1, Ordering::Relaxed);

    InitProducerIdResponse::default()
        .with_producer_id(ProducerId(id))
        .with_producer_epoch(0)
}
