// Copyright (c) 2023 - 2026 Restate Software, Inc., Restate GmbH.
// All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kafka_protocol::protocol::StrBytes;
use tokio::sync::Mutex;

/// Member ID type — opaque string.
type MemberId = String;
type GroupId = String;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GroupState {
    Empty,
    PreparingRebalance,
    CompletingRebalance,
    Stable,
}

#[derive(Debug)]
struct MemberMetadata {
    protocols: Vec<(StrBytes, bytes::Bytes)>,
    session_timeout: Duration,
    last_heartbeat: Instant,
    assignment: Option<bytes::Bytes>,
}

#[derive(Debug)]
struct GroupData {
    state: GroupState,
    generation_id: i32,
    leader: Option<MemberId>,
    members: HashMap<MemberId, MemberMetadata>,
    /// Committed offsets: (topic, partition) → offset
    offsets: HashMap<(String, i32), i64>,
}

impl GroupData {
    fn new() -> Self {
        Self {
            state: GroupState::Empty,
            generation_id: 0,
            leader: None,
            members: HashMap::new(),
            offsets: HashMap::new(),
        }
    }

    fn remove_expired_members(&mut self) {
        let now = Instant::now();
        let expired: Vec<_> = self
            .members
            .iter()
            .filter(|(_, m)| now.duration_since(m.last_heartbeat) > m.session_timeout)
            .map(|(id, _)| id.clone())
            .collect();

        for id in &expired {
            self.members.remove(id);
        }

        if !expired.is_empty() {
            if let Some(ref leader) = self.leader
                && !self.members.contains_key(leader)
            {
                self.leader = self.members.keys().next().cloned();
            }
            if self.members.is_empty() {
                self.state = GroupState::Empty;
                self.leader = None;
            } else {
                self.state = GroupState::PreparingRebalance;
            }
        }
    }
}

pub struct JoinGroupResult {
    pub error_code: i16,
    pub generation_id: i32,
    pub leader: String,
    pub member_id: String,
    pub members: Vec<JoinGroupMember>,
}

pub struct JoinGroupMember {
    pub member_id: String,
    pub metadata: bytes::Bytes,
}

pub struct ConsumerGroupCoordinator {
    groups: Arc<Mutex<HashMap<GroupId, GroupData>>>,
}

impl ConsumerGroupCoordinator {
    pub fn new() -> Self {
        Self {
            groups: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn join_group(
        &self,
        group_id: &str,
        member_id: &str,
        protocols: Vec<(StrBytes, bytes::Bytes)>,
        session_timeout: Duration,
    ) -> JoinGroupResult {
        let mut groups = self.groups.lock().await;
        let group = groups
            .entry(group_id.to_owned())
            .or_insert_with(GroupData::new);

        group.remove_expired_members();

        // Assign member ID if empty
        let actual_member_id = if member_id.is_empty() {
            format!("consumer-{}-{}", group_id, group.members.len() + 1)
        } else {
            member_id.to_owned()
        };

        // Add or update member
        group.members.insert(
            actual_member_id.clone(),
            MemberMetadata {
                protocols: protocols.clone(),
                session_timeout,
                last_heartbeat: Instant::now(),
                assignment: None,
            },
        );

        // Bump generation and set leader
        group.generation_id += 1;
        if group.leader.is_none() || !group.members.contains_key(group.leader.as_deref().unwrap()) {
            group.leader = Some(actual_member_id.clone());
        }

        let is_leader = group.leader.as_deref() == Some(&actual_member_id);
        group.state = GroupState::CompletingRebalance;

        // Leader gets the member list; followers get empty list
        let members = if is_leader {
            group
                .members
                .iter()
                .map(|(id, meta)| JoinGroupMember {
                    member_id: id.clone(),
                    metadata: meta
                        .protocols
                        .first()
                        .map(|(_, m)| m.clone())
                        .unwrap_or_default(),
                })
                .collect()
        } else {
            vec![]
        };

        JoinGroupResult {
            error_code: 0,
            generation_id: group.generation_id,
            leader: group.leader.clone().unwrap_or_default(),
            member_id: actual_member_id,
            members,
        }
    }

    pub async fn sync_group(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        assignments: Vec<(String, bytes::Bytes)>,
    ) -> (i16, bytes::Bytes) {
        let mut groups = self.groups.lock().await;
        let Some(group) = groups.get_mut(group_id) else {
            return (16, bytes::Bytes::new()); // NOT_COORDINATOR
        };

        if group.generation_id != generation_id {
            return (22, bytes::Bytes::new()); // ILLEGAL_GENERATION
        }

        if !group.members.contains_key(member_id) {
            return (25, bytes::Bytes::new()); // UNKNOWN_MEMBER_ID
        }

        // Store assignments from leader
        if !assignments.is_empty() {
            for (mid, assignment) in assignments {
                if let Some(member) = group.members.get_mut(&mid) {
                    member.assignment = Some(assignment);
                }
            }
        }

        group.state = GroupState::Stable;

        // Return this member's assignment
        let assignment = group
            .members
            .get(member_id)
            .and_then(|m| m.assignment.clone())
            .unwrap_or_default();

        (0, assignment)
    }

    pub async fn heartbeat(&self, group_id: &str, generation_id: i32, member_id: &str) -> i16 {
        let mut groups = self.groups.lock().await;
        let Some(group) = groups.get_mut(group_id) else {
            return 16; // NOT_COORDINATOR
        };

        if group.generation_id != generation_id {
            return 22; // ILLEGAL_GENERATION
        }

        let Some(member) = group.members.get_mut(member_id) else {
            return 25; // UNKNOWN_MEMBER_ID
        };

        member.last_heartbeat = Instant::now();

        if group.state == GroupState::PreparingRebalance {
            27 // REBALANCE_IN_PROGRESS
        } else {
            0 // OK
        }
    }

    pub async fn leave_group(&self, group_id: &str, member_id: &str) -> i16 {
        let mut groups = self.groups.lock().await;
        let Some(group) = groups.get_mut(group_id) else {
            return 16; // NOT_COORDINATOR
        };

        group.members.remove(member_id);

        if group.members.is_empty() {
            group.state = GroupState::Empty;
            group.leader = None;
        } else {
            if group.leader.as_deref() == Some(member_id) {
                group.leader = group.members.keys().next().cloned();
            }
            group.state = GroupState::PreparingRebalance;
        }

        0
    }

    pub async fn commit_offsets(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        offsets: Vec<(String, i32, i64)>,
    ) -> Vec<(String, i32, i16)> {
        let mut groups = self.groups.lock().await;
        let Some(group) = groups.get_mut(group_id) else {
            return offsets
                .iter()
                .map(|(t, p, _)| (t.clone(), *p, 16))
                .collect();
        };

        // generation_id of -1 means simple consumer (no fencing)
        if generation_id >= 0 && group.generation_id != generation_id {
            return offsets
                .iter()
                .map(|(t, p, _)| (t.clone(), *p, 22))
                .collect();
        }

        if generation_id >= 0 && !group.members.contains_key(member_id) {
            return offsets
                .iter()
                .map(|(t, p, _)| (t.clone(), *p, 25))
                .collect();
        }

        offsets
            .into_iter()
            .map(|(topic, partition, offset)| {
                group.offsets.insert((topic.clone(), partition), offset);
                (topic, partition, 0i16)
            })
            .collect()
    }

    pub async fn fetch_offsets(
        &self,
        group_id: &str,
        topics: Vec<(String, Vec<i32>)>,
    ) -> Vec<(String, Vec<(i32, i64, i16)>)> {
        let groups = self.groups.lock().await;
        let group = groups.get(group_id);

        topics
            .into_iter()
            .map(|(topic, partitions)| {
                let partition_results = partitions
                    .into_iter()
                    .map(|partition| {
                        let offset = group
                            .and_then(|g| g.offsets.get(&(topic.clone(), partition)))
                            .copied()
                            .unwrap_or(-1);
                        (partition, offset, 0i16)
                    })
                    .collect();
                (topic, partition_results)
            })
            .collect()
    }
}
