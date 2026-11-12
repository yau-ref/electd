use super::*;

pub type LogIndex = u64;

pub trait LogStorage {
    fn append(&self, entry: Entry) -> u32;
    fn truncate(&mut self, from_index: LogIndex);
    fn entry(&self, index: LogIndex) -> Option<Entry>;
    fn entries(&mut self, from_index: LogIndex) -> Vec<Entry>;
    fn last_index(&self) -> LogIndex;
}

pub struct MemLogStorage {}

impl LogStorage for MemLogStorage {
    fn append(&self, entry: Entry) -> u32 {
        info!("append");
        0
    }

    fn truncate(&mut self, from_index: LogIndex) {
        info!("truncate");
    }

    fn entry(&self, index: LogIndex) -> Option<Entry> {
        info!("entry");
        None
    }

    fn entries(&mut self, from_index: LogIndex) -> Vec<Entry> {
        vec![]
    }

    fn last_index(&self) -> LogIndex {
        info!("last_index");
        0
    }
}
