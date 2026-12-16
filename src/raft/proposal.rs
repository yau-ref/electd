use tokio::sync::oneshot;

#[derive(Debug, PartialEq)]
pub enum WriteError {
    /// This node is not the leader, so the command is not in the log
    NotLeader,
}

/// `Ok` means the leader appended the command. It is not committed yet.
pub type WriteResult = Result<(), WriteError>;

/// A command from a client, with a channel for its result
#[derive(Debug)]
pub struct Proposal<C> {
    pub command: C,
    pub reply: oneshot::Sender<WriteResult>,
}
