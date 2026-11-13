use super::*;

pub type LogIndex = u64;

pub trait LogStorage {
    fn append(&self, entry: Entry) -> LogIndex;
    fn truncate(&mut self, len: LogIndex);
    fn entry(&self, index: LogIndex) -> Option<Entry>;
    fn entries(&self, from_index: LogIndex) -> Vec<Entry>;
    fn len(&self) -> LogIndex;
    fn term(&self, index: LogIndex) -> Option<Term>;

    /// Term of the last entry among the first `len` entries.
    /// None if `len == 0` or the log is shorter than `len`.
    fn prefix_term(&self, len: LogIndex) -> Option<Term> {
        len.checked_sub(1).and_then(|i| self.term(i))
    }
}
pub struct MemLogStorage {
    entries: std::sync::Mutex<Vec<Entry>>,
}

impl Default for MemLogStorage {
    fn default() -> Self {
        Self {
            entries: std::sync::Mutex::new(Vec::new()),
        }
    }
}

impl MemLogStorage {
    pub fn new() -> Self {
        Self::default()
    }
}

impl LogStorage for MemLogStorage {
    fn append(&self, entry: Entry) -> LogIndex {
        let mut entries = self.entries.lock().unwrap();
        entries.push(entry);
        entries.len() as u64
    }

    fn truncate(&mut self, len: LogIndex) {
        let mut entries = self.entries.lock().unwrap();
        entries.truncate(len as usize);
    }

    fn entry(&self, index: LogIndex) -> Option<Entry> {
        self.entries.lock().unwrap().get(index as usize).cloned()
    }

    fn entries(&self, from_index: LogIndex) -> Vec<Entry> {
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
        self.entry(index).map(|Entry::Set { term, .. }| term)
    }
}

#[cfg(test)]
mod tests {
    use crate::raft::log_storage::{LogStorage, MemLogStorage};
    use crate::types::Entry;

    #[test]
    fn truncate_removes_entries_after_from_index() {
        let mut storage = MemLogStorage::new();
        for i in 1..=5 {
            storage.append(Entry::Set {
                term: 1,
                key: format!("key{}", i),
                value: i.to_string(),
            });
        }

        storage.truncate(3);

        assert_eq!(storage.len(), 3);
        let keys: Vec<String> = storage
            .entries(0)
            .into_iter()
            .map(|Entry::Set { key, .. }| key)
            .collect();
        assert_eq!(keys, vec!["key1", "key2", "key3"]);
    }
}
