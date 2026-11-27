use std::time::Duration;

use futures::StreamExt;
use tokio_stream::wrappers::ReceiverStream;

use crate::{
    io::event_stream,
    kv::KvCommand,
    raft::{
        Entry, NodeId, NodeOutput, Payload, Raft, RaftInputs, RaftMsg, RaftOutputs, Term,
        Timeouts, log_storage::MemLogStorage,
    },
};

/// Fixed timeouts, so tests don't depend on a random value.
pub(super) const TEST_TIMEOUTS: Timeouts = Timeouts {
    election: Duration::from_millis(5000),
    heartbeat: Duration::from_millis(3000),
};

pub(super) fn test_raft(
    num_peers: usize,
) -> (
    Raft<KvCommand, MemLogStorage<KvCommand>>,
    ReceiverStream<NodeOutput<KvCommand>>,
    ReceiverStream<Vec<KvCommand>>,
) {
    let (_, commands) = event_stream::<KvCommand>();
    let (_, inbox) = event_stream::<RaftMsg<KvCommand>>();
    let (node_output_sender, node_output) = event_stream::<NodeOutput<KvCommand>>();
    let (committed_sender, committed) = event_stream::<Vec<KvCommand>>();

    let peers: Vec<NodeId> = (1..=num_peers)
        .map(|index| format!("node{}", index).into())
        .collect();

    let raft = Raft::new(
        "node0".into(),
        peers,
        RaftInputs {
            commands: commands.boxed(),
            inbox: inbox.boxed(),
        },
        RaftOutputs {
            node_output: node_output_sender,
            committed: committed_sender,
        },
        MemLogStorage::new(),
        TEST_TIMEOUTS,
    );
    (raft, node_output, committed)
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
