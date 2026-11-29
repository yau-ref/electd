use std::fmt::Display;

use serde::{Deserialize, Serialize};

use super::entry::Entry;
use super::types::{LogIndex, NodeId, Term};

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
