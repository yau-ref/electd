pub mod mem;
pub mod rocks;

pub use mem::MemLogStorage;
pub use rocks::RocksDbLogStorage;

use std::io;
use std::pin::Pin;

use crate::types::{Entry, LogIndex, PersistentState, Term};

// todo: use BoxFuture here
pub type PersistFuture<'a> = Pin<Box<dyn Future<Output = Result<(), io::Error>> + Send + 'a>>;

pub trait LogStorage<C>: Send {
    fn append(&mut self, entry: Entry<C>) -> LogIndex;
    fn truncate(&mut self, len: LogIndex);
    fn entry(&self, index: LogIndex) -> Option<Entry<C>>;
    fn entries(&self, from_index: LogIndex) -> Vec<Entry<C>>;
    fn len(&self) -> LogIndex;
    fn term(&self, index: LogIndex) -> Option<Term>;

    /// Term of the last entry among the first `len` entries.
    /// None if `len == 0` or the log is shorter than `len`.
    fn prefix_term(&self, len: LogIndex) -> Option<Term> {
        len.checked_sub(1).and_then(|i| self.term(i))
    }

    /// Commits the first `len` entries.
    /// Returns the entries this call committed, empty if `len` is not past `committed()`.
    fn commit(&mut self, len: LogIndex) -> Vec<Entry<C>>;
    fn committed(&self) -> LogIndex;

    fn persistent_state(&self) -> &PersistentState;
    fn set_persistent_state(&mut self, state: PersistentState);

    fn persist(&mut self) -> PersistFuture<'_>;
}

impl<C, S: LogStorage<C> + ?Sized> LogStorage<C> for Box<S> {
    fn append(&mut self, entry: Entry<C>) -> LogIndex {
        (**self).append(entry)
    }

    fn truncate(&mut self, len: LogIndex) {
        (**self).truncate(len)
    }

    fn entry(&self, index: LogIndex) -> Option<Entry<C>> {
        (**self).entry(index)
    }

    fn entries(&self, from_index: LogIndex) -> Vec<Entry<C>> {
        (**self).entries(from_index)
    }

    fn len(&self) -> LogIndex {
        (**self).len()
    }

    fn term(&self, index: LogIndex) -> Option<Term> {
        (**self).term(index)
    }

    fn prefix_term(&self, len: LogIndex) -> Option<Term> {
        (**self).prefix_term(len)
    }

    fn commit(&mut self, len: LogIndex) -> Vec<Entry<C>> {
        (**self).commit(len)
    }

    fn committed(&self) -> LogIndex {
        (**self).committed()
    }

    fn persistent_state(&self) -> &PersistentState {
        (**self).persistent_state()
    }

    fn set_persistent_state(&mut self, state: PersistentState) {
        (**self).set_persistent_state(state)
    }

    fn persist(&mut self) -> PersistFuture<'_> {
        (**self).persist()
    }
}
