use crate::types::NodeId;
use std::fmt::Display;
use std::time::Instant;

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

impl Display for NodeRaftState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            NodeRaftState::Leader => "LEADER",
            NodeRaftState::Candidate { .. } => "CANDIDATE",
            NodeRaftState::Follower { .. } => "FOLLOWER",
        };
        write!(f, "{}", name)
    }
}
