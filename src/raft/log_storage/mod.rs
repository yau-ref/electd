pub mod mem;
pub mod rocks;

pub use mem::MemLogStorage;
pub use rocks::RocksDbLogStorage;

use std::pin::Pin;

use crate::types::{Entry, LogIndex, PersistentState, Term};

type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

#[derive(Debug, thiserror::Error)]
pub enum LogStorageError {
    #[error("log storage backend failed: {0}")]
    Backend(BoxError),
    #[error("cannot serialize log entry {index}: {cause}")]
    Serialization { index: LogIndex, cause: BoxError },
    #[error("cannot serialize persistent state: {0}")]
    StateSerialization(BoxError),
    #[error("log entry {index} is missing")]
    MissingEntry { index: LogIndex },
}

impl LogStorageError {
    pub(crate) fn backend(err: impl Into<BoxError>) -> Self {
        Self::Backend(err.into())
    }

    pub(crate) fn serialization(index: LogIndex, err: impl Into<BoxError>) -> Self {
        Self::Serialization {
            index,
            cause: err.into(),
        }
    }

    pub(crate) fn state_serialization(err: impl Into<BoxError>) -> Self {
        Self::StateSerialization(err.into())
    }
}

// todo: use BoxFuture here
pub type PersistFuture<'a> = Pin<Box<dyn Future<Output = Result<(), LogStorageError>> + Send + 'a>>;

pub trait LogStorage<C>: Send {
    fn append(&mut self, entry: Entry<C>) -> Result<LogIndex, LogStorageError>;
    fn truncate(&mut self, len: LogIndex) -> Result<(), LogStorageError>;
    fn entry(&self, index: LogIndex) -> Result<Option<Entry<C>>, LogStorageError>;
    fn entries(&self, from_index: LogIndex) -> Result<Vec<Entry<C>>, LogStorageError>;
    fn len(&self) -> LogIndex;
    fn term(&self, index: LogIndex) -> Result<Option<Term>, LogStorageError>;

    /// Term of the last entry among the first `len` entries.
    /// None if `len == 0` or the log is shorter than `len`.
    fn prefix_term(&self, len: LogIndex) -> Result<Option<Term>, LogStorageError> {
        match len.checked_sub(1) {
            Some(index) => self.term(index),
            None => Ok(None),
        }
    }

    /// Commits the first `len` entries.
    /// Returns the entries this call committed, empty if `len` is not past `committed()`.
    fn commit(&mut self, len: LogIndex) -> Result<Vec<Entry<C>>, LogStorageError>;
    fn committed(&self) -> LogIndex;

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

    fn len(&self) -> LogIndex {
        (**self).len()
    }

    fn term(&self, index: LogIndex) -> Result<Option<Term>, LogStorageError> {
        (**self).term(index)
    }

    fn prefix_term(&self, len: LogIndex) -> Result<Option<Term>, LogStorageError> {
        (**self).prefix_term(len)
    }

    fn commit(&mut self, len: LogIndex) -> Result<Vec<Entry<C>>, LogStorageError> {
        (**self).commit(len)
    }

    fn committed(&self) -> LogIndex {
        (**self).committed()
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
