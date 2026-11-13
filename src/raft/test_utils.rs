use futures::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

use crate::{
    kv::KvCommand,
    raft::{NodeOutput, Raft, event_stream, log_storage::MemLogStorage},
    types::{Entry, Event, Payload, Term},
};

pub(super) fn test_raft(
    num_peers: usize,
) -> (
    Raft<KvCommand, MemLogStorage<KvCommand>>,
    ReceiverStream<NodeOutput<KvCommand>>,
) {
    let (_, app_msgs) = event_stream::<Event<KvCommand>>();
    let (_, node_msgs) = event_stream::<Event<KvCommand>>();
    let (output_sender, output) = event_stream::<NodeOutput<KvCommand>>();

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
