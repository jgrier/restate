// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::{Deserialize, Serialize};

use crate::net::address::{BindAddress, KafkaIngressPort};

use super::{CommonOptions, ListenerOptions};

/// # Kafka Protocol Ingress options
///
/// Configuration for the Kafka wire protocol-compatible ingress.
/// When enabled, standard Kafka producers can write events directly to Restate.
#[derive(Debug, Default, Clone, Serialize, Deserialize, derive_builder::Builder)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schemars", schemars(rename = "KafkaIngressOptions"))]
#[cfg_attr(feature = "schemars", schemars(default))]
#[serde(rename_all = "kebab-case")]
#[builder(default)]
pub struct KafkaIngressOptions {
    #[serde(flatten)]
    listener_options: ListenerOptions<KafkaIngressPort>,
}

impl KafkaIngressOptions {
    pub fn bind_address(&self) -> BindAddress<KafkaIngressPort> {
        self.listener_options.bind_address()
    }

    pub fn listener_options(&self) -> &ListenerOptions<KafkaIngressPort> {
        &self.listener_options
    }

    /// Set derived values if they are not configured, to reduce verbose configurations.
    pub fn set_derived_values(&mut self, common: &CommonOptions) {
        self.listener_options
            .merge(common.fabric_listener_options());
    }
}
