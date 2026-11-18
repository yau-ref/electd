use futures::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

use crate::{
    io::event_stream,
    kv::KvCommand,
    raft::{NodeOutput, Raft, log_storage::MemLogStorage},
    types::{Entry, Event, NodeId, Payload, Term},
};

pub(super) fn test_raft(
    num_peers: usize,
) -> (
    Raft<KvCommand, MemLogStorage<KvCommand>>,
    ReceiverStream<NodeOutput<KvCommand>>,
    ReceiverStream<Vec<KvCommand>>,
) {
    let (_, app_msgs) = event_stream::<Event<KvCommand>>();
    let (_, node_msgs) = event_stream::<Event<KvCommand>>();
    let (node_output_sender, node_output) = event_stream::<NodeOutput<KvCommand>>();
    let (stm_output_sender, stm_output) = event_stream::<Vec<KvCommand>>();

    let peers: Vec<NodeId> = (1..=num_peers)
        .map(|index| format!("node{}", index).into())
        .collect();

    let raft = Raft::new_simple(
        "node0".into(),
        peers,
        app_msgs.boxed(),
        node_msgs.boxed(),
        node_output_sender,
        stm_output_sender,
        MemLogStorage::new(),
    );
    (raft, node_output, stm_output)
}

/// No-op log entry, as a new leader appends it.
pub(super) fn noop_entry(term: Term) -> Entry<KvCommand> {
    Entry {
        term,
        payload: Payload::Noop,
    }
}

/// Log entry holding a `Set` command.
pub(super) fn set_entry(term: Term, key: &str, value: &str) -> Entry<KvCommand> {
    Entry {
        term,
        payload: Payload::Command(KvCommand::Set {
            key: key.to_string(),
            value: value.to_string(),
        }),
    }
}
