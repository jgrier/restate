// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use bytes::BytesMut;
use futures::StreamExt;
use kafka_protocol::messages::fetch_response::{
    FetchableTopicResponse, PartitionData as FetchPartitionData,
};
use kafka_protocol::messages::{FetchRequest, FetchResponse, TopicName};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{
    Compression, Record, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};
use tracing::warn;

use restate_bifrost::Bifrost;
use restate_bifrost::loglet::FindTailOptions;
use restate_types::logs::{KeyFilter, LogId, Lsn, SequenceNumber};
use restate_types::schema::Schema;
use restate_types::schema::kafka_ingress::KafkaTopicMappingResolver;
use restate_types::storage::StorageCodec;

use crate::record::TopicRecord;

/// Handle a Fetch request: read records from Bifrost logs.
pub async fn handle(request: &FetchRequest, schema: &Schema, bifrost: &Bifrost) -> FetchResponse {
    let mut response = FetchResponse::default();

    for topic_req in &request.topics {
        let topic_name = topic_req.topic.as_str();
        let mapping = schema.get_kafka_topic_mapping(topic_name);

        let mut partition_data = Vec::new();

        for partition_req in &topic_req.partitions {
            if partition_req.partition != 0 {
                partition_data.push(
                    FetchPartitionData::default()
                        .with_partition_index(partition_req.partition)
                        .with_error_code(3), // UNKNOWN_TOPIC_OR_PARTITION
                );
                continue;
            }

            let Some(mapping) = &mapping else {
                partition_data.push(
                    FetchPartitionData::default()
                        .with_partition_index(0)
                        .with_error_code(3),
                );
                continue;
            };

            let log_id = mapping.log_id;
            let fetch_offset = partition_req.fetch_offset;
            let max_bytes = partition_req.partition_max_bytes.max(0) as usize;

            match fetch_partition(bifrost, log_id, fetch_offset, max_bytes).await {
                Ok((records_bytes, high_watermark)) => {
                    partition_data.push(
                        FetchPartitionData::default()
                            .with_partition_index(0)
                            .with_high_watermark(high_watermark)
                            .with_last_stable_offset(high_watermark)
                            .with_records(Some(records_bytes.freeze())),
                    );
                }
                Err(e) => {
                    warn!("Error fetching from topic {topic_name}: {e}");
                    partition_data.push(
                        FetchPartitionData::default()
                            .with_partition_index(0)
                            .with_error_code(1), // UNKNOWN_SERVER_ERROR
                    );
                }
            }
        }

        response.responses.push(
            FetchableTopicResponse::default()
                .with_topic(TopicName::from(StrBytes::from_string(
                    topic_name.to_owned(),
                )))
                .with_partitions(partition_data),
        );
    }

    response
}

async fn fetch_partition(
    bifrost: &Bifrost,
    log_id: LogId,
    fetch_offset: i64,
    max_bytes: usize,
) -> Result<(BytesMut, i64), anyhow::Error> {
    let tail_state = bifrost
        .find_tail(log_id, FindTailOptions::default())
        .await
        .map_err(|e| anyhow::anyhow!("find_tail error: {e}"))?;
    let tail_lsn = tail_state.offset();
    let high_watermark = lsn_to_kafka_offset(tail_lsn);

    let start_lsn = kafka_offset_to_lsn(fetch_offset);

    // Nothing to read if start is at or past tail
    if start_lsn >= tail_lsn {
        let empty = BytesMut::new();
        return Ok((empty, high_watermark));
    }

    let end_lsn = tail_lsn.prev();
    let mut reader = bifrost
        .create_reader(log_id, KeyFilter::Any, start_lsn, end_lsn)
        .map_err(|e| anyhow::anyhow!("create_reader error: {e}"))?;

    let mut records: Vec<Record> = Vec::new();
    let mut total_bytes = 0usize;

    while let Some(entry) = reader.next().await {
        let entry = entry.map_err(|e| anyhow::anyhow!("read error: {e}"))?;
        let lsn = entry.sequence_number();

        let Some(log_record) = entry.into_record() else {
            continue;
        };

        let topic_record: TopicRecord = {
            let mut body_buf = BytesMut::new();
            let body_bytes = log_record
                .body()
                .encode_to_bytes(&mut body_buf)
                .map_err(|e| anyhow::anyhow!("encode error: {e}"))?;
            let mut cursor = &body_bytes[..];
            StorageCodec::decode::<TopicRecord, _>(&mut cursor)
                .map_err(|e| anyhow::anyhow!("decode error: {e}"))?
        };

        let kafka_offset = lsn_to_kafka_offset(lsn);
        let record = Record {
            transactional: false,
            control: false,
            partition_leader_epoch: 0,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: TimestampType::Creation,
            offset: kafka_offset,
            sequence: 0,
            timestamp: topic_record.timestamp,
            key: topic_record.key,
            value: topic_record.value,
            headers: topic_record
                .headers
                .into_iter()
                .map(|(name, value)| (StrBytes::from_string(name), Some(value)))
                .collect(),
        };

        let estimated_size = record.value.as_ref().map_or(0, |v| v.len())
            + record.key.as_ref().map_or(0, |k| k.len())
            + 64; // overhead

        records.push(record);
        total_bytes += estimated_size;

        if total_bytes >= max_bytes {
            break;
        }
    }

    if records.is_empty() {
        return Ok((BytesMut::new(), high_watermark));
    }

    let mut buf = BytesMut::new();
    RecordBatchEncoder::encode(
        &mut buf,
        records.iter(),
        &RecordEncodeOptions {
            version: 2,
            compression: Compression::None,
        },
    )
    .map_err(|e| anyhow::anyhow!("record batch encode error: {e}"))?;

    Ok((buf, high_watermark))
}

fn lsn_to_kafka_offset(lsn: Lsn) -> i64 {
    let raw: u64 = lsn.into();
    raw as i64 - 1
}

fn kafka_offset_to_lsn(offset: i64) -> Lsn {
    Lsn::new((offset + 1).max(1) as u64)
}
