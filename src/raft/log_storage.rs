use super::*;

type LogIndex = u64;

pub trait LogStorage {
    fn append(&self, value: Entry);
    fn truncate(&mut self, from_index: LogIndex);
    fn entry(&self, index: LogIndex) -> Option<Entry>;
    fn last_index(&self) -> LogIndex;
}

pub struct MemLogStorage {}

impl LogStorage for MemLogStorage {
    fn append(&self, value: Entry) {
        info!("append");
    }

    fn truncate(&mut self, from_index: LogIndex) {
        info!("truncate");
    }

    fn entry(&self, index: LogIndex) -> Option<Entry> {
        info!("entry");
        None
    }

    fn last_index(&self) -> LogIndex {
        info!("last_index");
        0
    }
}
