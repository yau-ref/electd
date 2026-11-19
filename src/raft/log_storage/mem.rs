use log::debug;

use super::{LogStorage, LogStorageError, PersistFuture};
use crate::types::{Command, Entry, LogIndex, PersistentState, Term};

pub struct MemLogStorage<C> {
    entries: Vec<Entry<C>>,
    committed_length: LogIndex,
    persistent_state: PersistentState,
}

impl<C> Default for MemLogStorage<C> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            committed_length: 0,
            persistent_state: PersistentState::default(),
        }
    }
}

impl<C: Command> MemLogStorage<C> {
    pub fn new() -> Self {
        Self::default()
    }

    // todo: return slice?
    fn entries_range(&self, from_index: LogIndex, to_index: LogIndex) -> Vec<Entry<C>> {
        let to = (to_index as usize).min(self.entries.len());
        let from = (from_index as usize).min(to);
        self.entries[from..to].to_vec()
    }
}

// memory storage cannot fail, so every method returns Ok
impl<C: Command> LogStorage<C> for MemLogStorage<C> {
    fn append(&mut self, entry: Entry<C>) -> Result<LogIndex, LogStorageError> {
        self.entries.push(entry);
        Ok(self.entries.len() as u64)
    }

    fn truncate(&mut self, len: LogIndex) -> Result<(), LogStorageError> {
        self.entries.truncate(len as usize);
        Ok(())
    }

    // todo: can avoid clonning?
    fn entry(&self, index: LogIndex) -> Result<Option<Entry<C>>, LogStorageError> {
        Ok(self.entries.get(index as usize).cloned())
    }

    fn entries(&self, from_index: LogIndex) -> Result<Vec<Entry<C>>, LogStorageError> {
        Ok(self
            .entries
            .iter()
            .skip(from_index as usize)
            .cloned()
            .collect())
    }

    fn len(&self) -> LogIndex {
        self.entries.len() as LogIndex
    }

    fn term(&self, index: LogIndex) -> Result<Option<Term>, LogStorageError> {
        Ok(self.entries.get(index as usize).map(|entry| entry.term))
    }

    fn commit(&mut self, length: LogIndex) -> Result<Vec<Entry<C>>, LogStorageError> {
        let old_committed = self.committed_length;
        self.committed_length = old_committed.max(length);
        Ok(self.entries_range(old_committed, self.committed_length))
    }

    fn committed(&self) -> LogIndex {
        self.committed_length
    }

    fn persistent_state(&self) -> &PersistentState {
        &self.persistent_state
    }

    fn set_persistent_state(&mut self, state: PersistentState) -> Result<(), LogStorageError> {
        self.persistent_state = state;
        Ok(())
    }

    fn persist(&mut self) -> PersistFuture<'_> {
        Box::pin(async {
            debug!("Persisted");
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::raft::log_storage::{LogStorage, LogStorageError, MemLogStorage};
    use crate::raft::test_utils::set_entry;

    #[test]
    fn truncate_removes_entries_after_from_index() -> Result<(), LogStorageError> {
        let entries: Vec<_> = (1..=5)
            .map(|i| set_entry(1, &format!("key{}", i), &i.to_string()))
            .collect();
        let mut storage = MemLogStorage::new();
        for entry in &entries {
            storage.append(entry.clone())?;
        }

        storage.truncate(3)?;

        assert_eq!(storage.len(), 3);
        assert_eq!(storage.entries(0)?, entries[..3].to_vec());
        Ok(())
    }
}
