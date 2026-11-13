use std::fmt::{Debug, Display};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::raft::log_storage::LogIndex;
pub type Term = u32;
pub type NodeId = String;

pub trait Command: Clone + Debug + Serialize + DeserializeOwned + Send + 'static {}

// Blanket impl: any type with these traits is a Command automatically.
impl<T> Command for T where T: Clone + Debug + Serialize + DeserializeOwned + Send + 'static {}

#[derive(Debug)]
pub enum Event<C> {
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

#[derive(Debug, Serialize, Deserialize)]
pub struct AppendRequest<C> {
    pub leader_id: NodeId,
    pub term: Term,
    pub log_prefix_len: LogIndex,
    pub log_prefix_term: Term,
    pub commit_index: LogIndex,
    pub log_entries: Vec<Entry<C>>,
}

// need command index
// also need last committed index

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

impl<C> Display for RaftMsg<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let x = match self {
            RaftMsg::VoteRequest { term, .. } => format!("VoteReques term={}", term),
            RaftMsg::VoteResponse { term, granted } => {
                format!("VoteResponse term={} granted={}", term, granted)
            }
            RaftMsg::AppendRequest(req) => format!("AppendRequest term={} ", req.term),
            RaftMsg::AppendResponse {
                term,
                accepted,
                log_length,
                ..
            } => {
                format!(
                    "AppendResponse term={} accepted={} log_length={}",
                    term, accepted, log_length
                )
            }
        };

        write!(f, "{}", x)
    }
}
