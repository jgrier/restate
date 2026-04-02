// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Kafka wire protocol-compatible ingress for Restate.
//!
//! This crate implements a subset of the Kafka broker protocol so that
//! standard Kafka producers and consumers can interact with Restate topics
//! backed by durable Bifrost logs.

mod api;
mod codec;
mod consumer_group;
mod handler;
pub mod metric_definitions;
mod record;
mod server;

pub use server::KafkaProtocolIngress;
