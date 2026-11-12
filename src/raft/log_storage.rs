use super::*;

pub type LogIndex = u64;

pub trait LogStorage {
    fn append(&self, entry: Entry) -> LogIndex;
    fn truncate(&mut self, from_index: LogIndex);
    fn entry(&self, index: LogIndex) -> Option<Entry>;
    fn entries(&self, from_index: LogIndex) -> Vec<Entry>;
    fn last_index(&self) -> LogIndex;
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

    fn truncate(&mut self, from_index: LogIndex) {
        let mut entries = self.entries.lock().unwrap();
        entries.truncate(from_index.saturating_sub(1) as usize);
    }

    fn entry(&self, index: LogIndex) -> Option<Entry> {
        self.entries
            .lock()
            .unwrap()
            .get(index.saturating_sub(1) as usize)
            .cloned()
    }

    fn entries(&self, from_index: LogIndex) -> Vec<Entry> {
        self.entries
            .lock()
            .unwrap()
            .iter()
            .skip(from_index.saturating_sub(1) as usize)
            .cloned()
            .collect()
    }

    fn last_index(&self) -> LogIndex {
        self.entries.lock().unwrap().len() as LogIndex
    }
}
