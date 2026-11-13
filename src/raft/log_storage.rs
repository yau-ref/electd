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
}
pub struct MemLogStorage<C> {
    entries: std::sync::Mutex<Vec<Entry<C>>>,
}

impl<C> Default for MemLogStorage<C> {
    fn default() -> Self {
        Self {
            entries: std::sync::Mutex::new(Vec::new()),
        }
    }
}

impl<C> MemLogStorage<C> {
    pub fn new() -> Self {
        Self::default()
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
