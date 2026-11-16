pub mod mem;
pub mod rocks;

pub use mem::MemLogStorage;
pub use rocks::RocksDbLogStorage;

use crate::types::{Entry, LogIndex, Term};

pub trait LogStorage<C> {
    fn append(&self, entry: Entry<C>) -> LogIndex;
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

    fn persist(&self) -> impl Future<Output = Result<(), std::io::Error>>;
}
