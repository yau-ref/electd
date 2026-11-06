use std::time::Instant;

use crate::types::NodeId;

pub enum NodeRaftState {
    Leader,
    Candidate {
        term: u32,
        votes_received: usize,
    },
    Follower {
        last_heartbeat: Instant,
        leader_id: Option<NodeId>,
    },
}

impl Default for NodeRaftState {
    fn default() -> Self {
        Self::Follower {
            last_heartbeat: Instant::now(),
            leader_id: None,
        }
    }
}
