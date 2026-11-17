use crate::types::{LogIndex, NodeId};
use std::collections::HashMap;
use std::fmt::Display;
use std::time::Instant;

// todo: need rename this file to avoid confusion with stm in terms of raft

type Term = u32;

#[derive(Debug, PartialEq)]
pub struct Leader {
    pub term: Term,
    pub sent_length: HashMap<NodeId, LogIndex>,
}

#[derive(Debug, PartialEq)]
pub struct Candidate {
    pub term: Term,
    pub votes_received: usize,
    pub election_started: Instant,
}

#[derive(Debug, PartialEq)]
pub struct Follower {
    pub term: Term,
    pub last_heartbeat: Instant,
    pub leader_id: Option<NodeId>,
    pub voted_for: Option<NodeId>,
}

#[derive(Debug, PartialEq)]
pub enum NodeRaftState {
    Leader(Leader),
    Candidate(Candidate),
    Follower(Follower),
}

impl Default for NodeRaftState {
    fn default() -> Self {
        Self::Follower(Follower {
            term: 0,
            last_heartbeat: Instant::now(),
            leader_id: None,
            voted_for: None,
        })
    }
}

impl Display for NodeRaftState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            NodeRaftState::Leader(Leader { term, .. }) => format!("LEADER#{}", term),
            NodeRaftState::Candidate(Candidate { term, .. }) => format!("CANDIDATE#{}", term),
            NodeRaftState::Follower(Follower { term, .. }) => format!("FOLLOWER#{}", term),
        };
        write!(f, "{}", name)
    }
}
