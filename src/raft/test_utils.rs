use futures::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

use crate::{
    raft::{LogStorage, NodeOutput, Raft, event_stream, log_storage::LogIndex},
    types::{Entry, Event},
};

pub struct StubLogStorage {}

impl LogStorage for StubLogStorage {
    fn append(&self, _entry: crate::types::Entry) -> LogIndex {
        0
    }

    fn entry(&self, _index: u64) -> Option<crate::types::Entry> {
        None
    }

    fn entries(&self, from_index: LogIndex) -> Vec<Entry> {
        vec![]
    }

    fn last_index(&self) -> u64 {
        0
    }

    fn truncate(&mut self, _index: u64) {}
}

pub(super) fn test_raft(num_peers: usize) -> (Raft<StubLogStorage>, ReceiverStream<NodeOutput>) {
    let (_, app_msgs) = event_stream::<Event>();
    let (_, node_msgs) = event_stream::<Event>();
    let (output_sender, output) = event_stream::<NodeOutput>();

    let peers: Vec<String> = (1..=num_peers)
        .map(|index| format!("node{}", index))
        .collect();

    let raft = Raft::new_simple(
        "node0".to_string(),
        peers,
        app_msgs.boxed(),
        node_msgs.boxed(),
        output_sender,
        StubLogStorage {},
    );
    (raft, output)
}
