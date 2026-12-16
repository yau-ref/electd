use super::messages::RaftMsg;
use super::types::{LogIndex, NodeId, Term};

#[derive(Debug)]
pub enum NodeOutput<C> {
    All(RaftMsg<C>),
    One((NodeId, RaftMsg<C>)),
}

/// newly committed commands sent to the state machine
#[derive(Clone, Debug, PartialEq)]
pub struct Committed<C> {
    pub commit_len: LogIndex,
    pub commands: Vec<C>,
}

/// What a single step of Raft produced.
#[derive(Debug)]
pub(super) struct StepOutput<C> {
    // messages for other nodes
    pub(super) msgs: Vec<NodeOutput<C>>,
    pub(super) commit_len: Option<LogIndex>,
    /// (index, term) of the entry, when the leader appended a client command
    pub(super) appended: Option<(LogIndex, Term)>,
}

// written by hand: #[derive(Default)] would require C: Default
impl<C> Default for StepOutput<C> {
    fn default() -> Self {
        StepOutput {
            msgs: vec![],
            commit_len: None,
            appended: None,
        }
    }
}

impl<C> StepOutput<C> {
    /// Output with messages only, nothing committed.
    pub(super) fn msgs(msgs: Vec<NodeOutput<C>>) -> Self {
        StepOutput {
            msgs,
            commit_len: None,
            appended: None,
        }
    }
}
