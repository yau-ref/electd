use std::fmt::{Debug, Display};
use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

pub type Term = u32;
pub type LogIndex = u64;
pub type NodeId = Arc<str>;

pub trait Command: Clone + Debug + Serialize + DeserializeOwned + Send + 'static {}

// Blanket impl: any type with these traits is a Command automatically.
impl<T> Command for T where T: Clone + Debug + Serialize + DeserializeOwned + Send + 'static {}

#[derive(Debug)]
pub(super) enum Event<C> {
    Tick,
    Msg(RaftMsg<C>),
    // Command from a client to append to the log
    Command(C),
}

#[derive(Debug, Serialize, Deserialize)]
pub enum RaftMsg<C> {
    VoteRequest {
        candidate_id: NodeId,
        term: Term,
        log_length: u64,
        log_term: Term,
    },
    VoteResponse {
        sender: NodeId,
        term: Term,
        granted: bool,
    },

    AppendRequest(AppendRequest<C>),
    AppendResponse {
        sender: NodeId,
        term: Term,
        accepted: bool,
        log_length: u64,
    },
}

impl<C> RaftMsg<C> {
    pub fn term(&self) -> Term {
        match self {
            RaftMsg::VoteRequest { term, .. }
            | RaftMsg::VoteResponse { term, .. }
            | RaftMsg::AppendResponse { term, .. } => *term,
            RaftMsg::AppendRequest(req) => req.term,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AppendRequest<C> {
    pub leader_id: NodeId,
    pub term: Term,
    pub log_prefix_len: LogIndex,
    pub log_prefix_term: Term,
    pub commit_len: LogIndex,
    pub log_entries: Vec<Entry<C>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PersistentState {
    pub term: Term,
    pub vote: Option<NodeId>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Entry<C> {
    pub term: Term,
    pub payload: Payload<C>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Payload<C> {
    // Created by Raft itself (e.g. by a new leader), not applied to the state machine
    Noop,
    // Client command, applied to the state machine once committed
    Command(C),
}

impl<C> Payload<C> {
    pub fn into_command(self) -> Option<C> {
        match self {
            Payload::Command(cmd) => Some(cmd),
            Payload::Noop => None,
        }
    }
}

/// newly committed commands sent to the state machine
#[derive(Clone, Debug, PartialEq)]
pub struct Committed<C> {
    pub commit_len: LogIndex,
    pub commands: Vec<C>,
}

impl<C> Display for RaftMsg<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RaftMsg::VoteRequest { term, .. } => write!(f, "VoteRequest term={}", term),
            RaftMsg::VoteResponse {
                sender,
                term,
                granted,
            } => {
                write!(
                    f,
                    "VoteResponse sender={} term={} granted={}",
                    sender, term, granted
                )
            }
            RaftMsg::AppendRequest(req) => write!(f, "AppendRequest term={}", req.term),
            RaftMsg::AppendResponse {
                term,
                accepted,
                log_length,
                ..
            } => {
                write!(
                    f,
                    "AppendResponse term={} accepted={} log_length={}",
                    term, accepted, log_length
                )
            }
        }
    }
}
