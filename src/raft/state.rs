use std::fmt::Display;

use super::candidate::Candidate;
use super::follower::Follower;
use super::leader::Leader;
use super::{NodeId, PersistentState};

#[derive(Debug, PartialEq)]
pub(super) enum NodeRaftState {
    Leader(Leader),
    Candidate(Candidate),
    Follower(Follower),
}

impl NodeRaftState {
    pub(super) fn persistent_state(&self, own_id: &NodeId) -> PersistentState {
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

    pub(super) fn leader_id(&self, own_id: &NodeId) -> Option<NodeId> {
        match self {
            NodeRaftState::Leader(_) => Some(own_id.clone()),
            NodeRaftState::Follower(Follower { leader_id, .. }) => leader_id.clone(),
            NodeRaftState::Candidate(_) => None,
        }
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
