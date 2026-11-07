use crate::types::NodeId;
use std::fmt::Display;
use std::time::Instant;

pub enum NodeRaftState {
    Leader {
        term: u32,
    },
    Candidate {
        term: u32,
        votes_received: usize,
        election_started: Instant,
    },
    Follower {
        term: u32,
        last_heartbeat: Instant,
        leader_id: Option<NodeId>,
    },
}

impl Default for NodeRaftState {
    fn default() -> Self {
        Self::Follower {
            term: 0,
            last_heartbeat: Instant::now(),
            leader_id: None,
        }
    }
}

impl Display for NodeRaftState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            NodeRaftState::Leader { term } => format!("LEADER#{}", term),
            NodeRaftState::Candidate { term, .. } => format!("CANDIDATE#{}", term),
            NodeRaftState::Follower { term, .. } => format!("FOLLOWER#{}", term),
        };
        write!(f, "{}", name)
    }
}
