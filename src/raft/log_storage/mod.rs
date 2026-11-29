pub mod mem;
pub mod rocks;

pub use mem::MemLogStorage;
pub use rocks::RocksDbLogStorage;

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};

use crate::raft::{Entry, LogIndex, NodeId, Term};

type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

#[derive(Debug, thiserror::Error)]
pub enum LogStorageError {
    #[error("log storage backend failed: {0}")]
    Backend(BoxError),
    #[error("cannot encode log entry {index}: {cause}")]
    EncodeEntry { index: LogIndex, cause: BoxError },
    #[error("cannot decode log entry {index}: {cause}")]
    DecodeEntry { index: LogIndex, cause: BoxError },
    #[error("cannot encode persistent state: {0}")]
    EncodeState(BoxError),
    #[error("cannot decode persistent state: {0}")]
    DecodeState(BoxError),
    #[error("log entry {index} is missing")]
    MissingEntry { index: LogIndex },
    #[error("log key {key:02x?} is not a valid entry index")]
    InvalidKey { key: Vec<u8> },
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PersistentState {
    pub term: Term,
    pub vote: Option<NodeId>,
}

pub type PersistFuture<'a> = BoxFuture<'a, Result<(), LogStorageError>>;

pub trait LogStorage<C>: Send {
    fn append(&mut self, entry: Entry<C>) -> Result<LogIndex, LogStorageError>;
    fn truncate(&mut self, len: LogIndex) -> Result<(), LogStorageError>;
    fn entry(&self, index: LogIndex) -> Result<Option<Entry<C>>, LogStorageError>;
    fn entries(&self, from_index: LogIndex) -> Result<Vec<Entry<C>>, LogStorageError>;
    fn entries_range(
        &self,
        from_index: LogIndex,
        to_index: LogIndex,
    ) -> Result<Vec<Entry<C>>, LogStorageError>;
    fn len(&self) -> LogIndex;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn term(&self, index: LogIndex) -> Result<Option<Term>, LogStorageError>;

    /// Term of the last entry among the first `len` entries.
    /// None if `len == 0` or the log is shorter than `len`.
    fn prefix_term(&self, len: LogIndex) -> Result<Option<Term>, LogStorageError> {
        match len.checked_sub(1) {
            Some(index) => self.term(index),
            None => Ok(None),
        }
    }

    fn persistent_state(&self) -> &PersistentState;
    /// Writes the state. It is durable only after the next `persist()`.
    fn set_persistent_state(&mut self, state: PersistentState) -> Result<(), LogStorageError>;

    fn persist(&mut self) -> PersistFuture<'_>;
}

impl<C, S: LogStorage<C> + ?Sized> LogStorage<C> for Box<S> {
    fn append(&mut self, entry: Entry<C>) -> Result<LogIndex, LogStorageError> {
        (**self).append(entry)
    }

    fn truncate(&mut self, len: LogIndex) -> Result<(), LogStorageError> {
        (**self).truncate(len)
    }

    fn entry(&self, index: LogIndex) -> Result<Option<Entry<C>>, LogStorageError> {
        (**self).entry(index)
    }

    fn entries(&self, from_index: LogIndex) -> Result<Vec<Entry<C>>, LogStorageError> {
        (**self).entries(from_index)
    }

    fn entries_range(
        &self,
        from_index: LogIndex,
        to_index: LogIndex,
    ) -> Result<Vec<Entry<C>>, LogStorageError> {
        (**self).entries_range(from_index, to_index)
    }

    fn len(&self) -> LogIndex {
        (**self).len()
    }

    fn is_empty(&self) -> bool {
        (**self).is_empty()
    }

    fn term(&self, index: LogIndex) -> Result<Option<Term>, LogStorageError> {
        (**self).term(index)
    }

    fn prefix_term(&self, len: LogIndex) -> Result<Option<Term>, LogStorageError> {
        (**self).prefix_term(len)
    }

    fn persistent_state(&self) -> &PersistentState {
        (**self).persistent_state()
    }

    fn set_persistent_state(&mut self, state: PersistentState) -> Result<(), LogStorageError> {
        (**self).set_persistent_state(state)
    }

    fn persist(&mut self) -> PersistFuture<'_> {
        (**self).persist()
    }
}
