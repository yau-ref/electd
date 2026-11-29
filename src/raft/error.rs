use super::log_storage::LogStorageError;

#[derive(Debug, thiserror::Error)]
pub enum TimeoutsError {
    #[error("election timeout min ({min}ms) is greater than max ({max}ms)")]
    EmptyElectionRange { min: u64, max: u64 },
    #[error("heartbeat must be greater than 0")]
    ZeroHeartbeat,
}

#[derive(Debug, thiserror::Error)]
pub enum RaftError {
    #[error("{0}")]
    LogStorage(LogStorageError),
    #[error("node output channel is closed")]
    NodeOutputClosed,
    #[error("state machine output channel is closed")]
    StateMachineOutputClosed,
}

impl From<LogStorageError> for RaftError {
    fn from(err: LogStorageError) -> Self {
        RaftError::LogStorage(err)
    }
}
