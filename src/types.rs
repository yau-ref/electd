use std::fmt::Display;

use serde::{Deserialize, Serialize};

use crate::raft::log_storage::LogIndex;
pub type Term = u32;
pub type NodeId = String;

#[derive(Debug)]
pub enum Event {
    Tick,
    Msg(RaftMsg),
    Command(AppCommand),
}

#[derive(Debug, Serialize, Deserialize)]
pub enum RaftMsg {
    VoteRequest {
        candidate_id: NodeId,
        term: Term,
    },
    VoteResponse {
        term: Term,
        granted: bool,
    },

    AppendRequest(AppendRequest),
    AppendResponse {
        sender: NodeId,
        term: Term,
        accepted: bool,
        log_length: u64,
    },
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AppendRequest {
    pub leader_id: NodeId,
    pub term: Term,
    pub log_prefix_len: LogIndex,
    pub log_prefix_term: Term,
    pub commit_index: LogIndex,
    pub log_entries: Vec<Entry>,
}

#[derive(Debug)]
pub enum AppCommand {
    // Commands to append value to the log
    Put { key: String, value: String },
}
// need command index
// also need last committed index

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Entry {
    Set {
        term: Term,
        key: String,
        value: String,
    },
}

impl Display for RaftMsg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let x = match self {
            RaftMsg::VoteRequest { term, .. } => format!("{}({})", "VoteRequest", term),
            RaftMsg::VoteResponse { .. } => format!("{}()", "VoteResponse"),
            RaftMsg::AppendRequest(req) => format!("{}({})", "AppendRequest", req.term),
            RaftMsg::AppendResponse {
                term,
                accepted,
                sender,
                log_length,
            } => {
                format!(
                    "{}({}, accepted={} log={})",
                    "AppendResponse", term, accepted, log_length
                )
            }
        };

        write!(f, "{}", x)
    }
}
