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
//! This crate implements a minimal subset of the Kafka broker protocol so that
//! standard Kafka producers can write events directly to Restate without an
//! intermediate Kafka broker.

mod api;
mod codec;
mod handler;
pub mod metric_definitions;
mod server;

pub use server::KafkaProtocolIngress;
