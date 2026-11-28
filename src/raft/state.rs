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

// ANSI escape codes for colored terminal output
const RESET: &str = "\x1b[0m";
const RED: &str = "\x1b[31m";
const GREEN: &str = "\x1b[32m";
const BLUE: &str = "\x1b[34m";

impl Display for Leader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{GREEN}LEADER#{}{RESET}", self.term)
    }
}

impl Display for Candidate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{RED}CANDIDATE#{}{RESET}", self.term)
    }
}

impl Display for Follower {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{BLUE}FOLLOWER#{}{RESET}", self.term)
    }
}

impl Display for NodeRaftState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NodeRaftState::Leader(leader) => write!(f, "{}", leader),
            NodeRaftState::Candidate(candidate) => write!(f, "{}", candidate),
            NodeRaftState::Follower(follower) => write!(f, "{}", follower),
        }
    }
}
