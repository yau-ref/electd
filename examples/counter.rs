//! a replicated counter: 3 Raft nodes in one process
//! run it with `cargo run --example counter`

use std::time::Duration;

use electd::io::{Peer, event_stream, udp};
use electd::node::{Node, NodeError};
use electd::raft::log_storage::MemLogStorage;
use electd::raft::{Committed, NodeId, Timeouts};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Serialize, Deserialize)]
enum CounterCmd {
    Add(i64),
}

/// node ids and addresses for Raft messages
const NODES: [(&str, &str); 3] = [
    ("node0", "127.0.0.1:18720"),
    ("node1", "127.0.0.1:18721"),
    ("node2", "127.0.0.1:18722"),
];

struct RunningNode {
    id: NodeId,
    commands: mpsc::Sender<CounterCmd>,
    leader: watch::Receiver<Option<NodeId>>,
    shutdown: CancellationToken,
    task: JoinHandle<Result<(), NodeError>>,
}

async fn start_node(own_id: &str, own_addr: &str) -> RunningNode {
    let peers: Vec<Peer> = NODES
        .iter()
        .filter(|(id, _)| *id != own_id)
        .map(|(id, addr)| Peer::new(id, addr).expect("invalid peer address"))
        .collect();
    let peer_ids = peers.iter().map(|peer| peer.id.clone()).collect();
    let socket = udp::node_socket(own_addr.parse().expect("invalid address"))
        .await
        .expect("failed to bind the UDP socket");
    let transport = udp::transport::<CounterCmd>(socket, peers);

    // raft sends committed commands here, in log order
    let (committed, mut committed_stream) = event_stream::<Committed<CounterCmd>>();

    let node = Node::new(
        own_id.into(),
        peer_ids,
        Box::new(MemLogStorage::<CounterCmd>::new()),
        transport,
        committed,
        0, // the state machine has applied nothing yet
        Timeouts::default_randomized(),
    );

    // the state machine which applies each committed command
    let id = own_id.to_string();
    tokio::spawn(async move {
        let mut counter = 0;
        while let Some(batch) = committed_stream.next().await {
            for CounterCmd::Add(n) in batch.commands {
                counter += n;
            }
            println!("{id}: counter = {counter}");
        }
    });

    RunningNode {
        id: own_id.into(),
        commands: node.commands(),
        leader: node.leader(),
        shutdown: node.cancellation_token(),
        task: tokio::spawn(node.run()),
    }
}

#[tokio::main]
async fn main() {
    let mut nodes = Vec::new();
    for (id, addr) in NODES {
        nodes.push(start_node(id, addr).await);
    }

    // Wait until the nodes elect a leader
    let leader_id = nodes[0]
        .leader
        .wait_for(|leader| leader.is_some())
        .await
        .expect("node stopped before it found a leader")
        .clone()
        .expect("leader is known");
    println!("leader: {leader_id}");

    // only the leader accepts commands. Followers ignore them.
    let leader = nodes
        .iter()
        .find(|node| node.id == leader_id)
        .expect("leader is one of the nodes");
    for n in 1..=3 {
        leader
            .commands
            .send(CounterCmd::Add(n))
            .await
            .expect("leader stopped");
    }

    tokio::time::sleep(Duration::from_secs(1)).await;

    for node in &nodes {
        node.shutdown.cancel();
    }
    for node in nodes {
        node.task
            .await
            .expect("node task panicked")
            .expect("node failed");
    }
}
