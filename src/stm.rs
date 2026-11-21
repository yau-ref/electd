use crate::types::{LogIndex, NodeId, PersistentState};
use std::collections::{HashMap, HashSet};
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
    pub votes: HashSet<NodeId>,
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

impl NodeRaftState {
    pub fn persistent_state(&self, own_id: &NodeId) -> PersistentState {
        match self {
            NodeRaftState::Follower(Follower {
                term, voted_for, ..
            }) => PersistentState {
                term: *term,
                vote: voted_for.clone(),
            },
            NodeRaftState::Candidate(Candidate { term, .. })
            | NodeRaftState::Leader(Leader { term, .. }) => PersistentState {
                term: *term,
                vote: Some(own_id.clone()),
            },
        }
    }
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
        match self {
            NodeRaftState::Leader(Leader { term, .. }) => write!(f, "LEADER#{}", term),
            NodeRaftState::Candidate(Candidate { term, .. }) => write!(f, "CANDIDATE#{}", term),
            NodeRaftState::Follower(Follower { term, .. }) => write!(f, "FOLLOWER#{}", term),
        }
    }
}
