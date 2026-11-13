use super::*;

pub type LogIndex = u64;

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
}
pub struct MemLogStorage<C> {
    entries: std::sync::Mutex<Vec<Entry<C>>>,
    committed_length: LogIndex,
}

impl<C> Default for MemLogStorage<C> {
    fn default() -> Self {
        Self {
            entries: std::sync::Mutex::new(Vec::new()),
            committed_length: 0,
        }
    }
}

impl<C: Command> MemLogStorage<C> {
    pub fn new() -> Self {
        Self::default()
    }

    fn entries_range(&self, from_index: LogIndex, to_index: LogIndex) -> Vec<Entry<C>> {
        let entries = self.entries.lock().unwrap();
        let to = (to_index as usize).min(entries.len());
        let from = (from_index as usize).min(to);
        entries[from..to].to_vec()
    }
}

impl<C: Command> LogStorage<C> for MemLogStorage<C> {
    fn append(&self, entry: Entry<C>) -> LogIndex {
        let mut entries = self.entries.lock().unwrap();
        entries.push(entry);
        entries.len() as u64
    }

    fn truncate(&mut self, len: LogIndex) {
        let mut entries = self.entries.lock().unwrap();
        entries.truncate(len as usize);
    }

    fn entry(&self, index: LogIndex) -> Option<Entry<C>> {
        self.entries.lock().unwrap().get(index as usize).cloned()
    }

    fn entries(&self, from_index: LogIndex) -> Vec<Entry<C>> {
        self.entries
            .lock()
            .unwrap()
            .iter()
            .skip(from_index as usize)
            .cloned()
            .collect()
    }

    fn len(&self) -> LogIndex {
        self.entries.lock().unwrap().len() as LogIndex
    }

    fn term(&self, index: LogIndex) -> Option<Term> {
        self.entry(index).map(|entry| entry.term)
    }

    fn commit(&mut self, length: LogIndex) -> Vec<Entry<C>> {
        let old_committed = self.committed_length;
        self.committed_length = old_committed.max(length);
        self.entries_range(old_committed, self.committed_length)
    }

    fn committed(&self) -> LogIndex {
        self.committed_length
    }
}

#[cfg(test)]
mod tests {
    use crate::raft::log_storage::{LogStorage, MemLogStorage};
    use crate::raft::test_utils::set_entry;

    #[test]
    fn truncate_removes_entries_after_from_index() {
        let entries: Vec<_> = (1..=5)
            .map(|i| set_entry(1, &format!("key{}", i), &i.to_string()))
            .collect();
        let mut storage = MemLogStorage::new();
        for entry in &entries {
            storage.append(entry.clone());
        }

        storage.truncate(3);

        assert_eq!(storage.len(), 3);
        assert_eq!(storage.entries(0), entries[..3].to_vec());
    }
}
