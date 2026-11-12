use futures::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

use crate::{
    raft::{NodeOutput, Raft, event_stream, log_storage::MemLogStorage},
    types::Event,
};

pub(super) fn test_raft(num_peers: usize) -> (Raft<MemLogStorage>, ReceiverStream<NodeOutput>) {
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
        MemLogStorage::new(),
    );
    (raft, output)
}
