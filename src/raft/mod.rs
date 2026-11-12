mod candidate;
mod follower;
mod leader;
use serde::{Deserialize, Serialize};
use serde_json;
pub mod log_storage;
#[cfg(test)]
mod test_utils;

use crate::raft::log_storage::LogIndex;
use crate::stm::{Candidate, Follower, Leader, NodeRaftState};
use crate::{conf, types::*};
use futures::{StreamExt, stream::BoxStream};
use log::{Log, debug, error, info};
use log_storage::LogStorage;
use rand;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::net::ToSocketAddrs;
use std::sync::Arc;
use std::time::Instant;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_stream::wrappers::{IntervalStream, ReceiverStream};

// election timeout is a random value between 150ms and 300ms
// which serves two purposes: start election when no heartbeat come from leader and
// to restart an ongoing election if it takes too long
const ELECTION_TIMEOUT_MIN_MILLIS: usize = 5000; // 150ms in the paper
const ELECTION_TIMEOUT_MAX_MILLIS: usize = 6000; // 300ms in the paper
const HEARTBEAT_MILLIS: u64 = 3000; // supposed to be /10 of election timeout

pub struct Node {
    pub id: NodeId,
    pub addr: SocketAddr,
}

pub struct Raft<S: LogStorage> {
    peers: Vec<NodeId>,
    // log
    sent_length: std::collections::HashMap<NodeId, u64>,
    prev_log_index: LogIndex,
    prev_log_term: Term,

    // todo: might need mutex here
    own_id: NodeId,
    election_timeout: usize,
    events: EventStream,
    log_storage: S,
    output: mpsc::Sender<NodeOutput>,
}

#[derive(Debug)]
pub enum NodeOutput {
    All(RaftMsg),
    One((NodeId, RaftMsg)),
}

fn tick_stream() -> IntervalStream {
    // todo: consider setting interval.set_missed_tick_behavior
    let interval = interval(Duration::from_millis(HEARTBEAT_MILLIS));
    IntervalStream::new(interval)
}

pub type EventStream = BoxStream<'static, Event>;

pub fn event_stream<S: Send>() -> (mpsc::Sender<S>, ReceiverStream<S>) {
    // todo: replace magic number
    // todo: handle what happens when its empty
    let (sender, receiver) = mpsc::channel(128);
    (sender, ReceiverStream::new(receiver))
}

pub fn node_udp_output(
    socket: Arc<UdpSocket>,
    nodes: &Vec<Node>,
) -> (
    mpsc::Sender<NodeOutput>,
    impl Future<Output = Result<(), std::io::Error>>,
) {
    let (node_output, node_output_stream) = event_stream::<NodeOutput>();
    let out_hanlder = handle_node_output(socket, nodes, node_output_stream);
    (node_output, out_hanlder)
}

async fn handle_node_output(
    socket: Arc<UdpSocket>,
    nodes: &Vec<Node>,
    mut node_output_stream: ReceiverStream<NodeOutput>,
) -> Result<(), std::io::Error> {
    while let Some(out) = node_output_stream.next().await {
        match out {
            NodeOutput::All(msg) => {
                for node in nodes {
                    send_to_node(&socket, &msg, node).await;
                }
            }
            NodeOutput::One((node_id, msg)) => {
                match nodes.iter().find(|node| node.id == *node_id) {
                    Some(node) => send_to_node(&socket, &msg, node).await,
                    None => error!("Cannot send msg to unknown node {}", node_id),
                }
            }
        }
    }

    Ok(())
}

async fn send_to_node(socket: &Arc<UdpSocket>, msg: &RaftMsg, node: &Node) {
    debug!("Sending msg {} to {}", msg, node.addr);
    // todo: handle err
    let bytes = serde_json::to_vec(msg).unwrap();
    socket
        .send_to(bytes.as_slice(), node.addr)
        .await
        .expect("msg should be sent");
}

pub fn node_events_stream(
    socket: Arc<UdpSocket>,
) -> (
    ReceiverStream<Event>,
    impl Future<Output = Result<(), std::io::Error>>,
) {
    let (sender, node_msgs) = event_stream::<Event>();
    let events_future = node_events(sender, socket);
    (node_msgs, events_future)
}

async fn node_events(
    sender: mpsc::Sender<Event>,
    socket: Arc<UdpSocket>,
) -> Result<(), std::io::Error> {
    let mut buf: [u8; 4096] = [0; 4096];
    // todo: consider using tokio_util::sync::CancellationToken to graceful shutdown and error handling
    while let Ok(len) = socket.recv(&mut buf).await {
        // todo: err handle
        let msg: RaftMsg = serde_json::from_slice(&buf[..len]).unwrap();
        // todo: err handle
        let _ = sender.send(Event::Msg(msg)).await;
    }
    Ok(())
}

pub fn parse_node_addr(node_address: &String) -> SocketAddr {
    // todo: make it better
    node_address
        .to_socket_addrs()
        .expect("parsed result")
        .next()
        .unwrap()
}

pub async fn node_socket(cfg: &conf::ElectdConfig) -> UdpSocket {
    let this_node_addr = cfg
        .nodes
        .get(&cfg.id)
        .expect("node id should be in the list of nodes");

    let udp = tokio::net::UdpSocket::bind(this_node_addr).await.unwrap();
    info!("UDP socket bound to {}", udp.local_addr().unwrap());
    udp
}

impl<S: LogStorage> Raft<S> {
    pub async fn new(
        cfg: &crate::conf::ElectdConfig,
        app_msgs: EventStream,
        node_msgs: EventStream,
        output: mpsc::Sender<NodeOutput>,
        log_storage: S,
    ) -> Self {
        let peers: Vec<String> = cfg
            .nodes
            .iter()
            .map(|(node_id, _)| node_id.clone()) // todo: reconsider cloning
            .filter(|node_id| **node_id != cfg.id)
            .collect();
        let sent_length: HashMap<NodeId, u64> =
            peers.iter().map(|node| (node.clone(), 0 as u64)).collect();
        let ticks = tick_stream().map(|_| Event::Tick);
        let events: EventStream =
            futures::stream::select(ticks, futures::stream::select(app_msgs, node_msgs)).boxed();
        Raft {
            peers,
            log_storage,
            sent_length,
            own_id: cfg.id.clone(),
            election_timeout: rand::random_range(
                ELECTION_TIMEOUT_MIN_MILLIS..=ELECTION_TIMEOUT_MAX_MILLIS,
            ),
            events: events,
            output: output,
            prev_log_index: 0,
            prev_log_term: 0,
        }
    }

    // todo: this is for tests only
    pub fn new_simple(
        node_id: String,
        peers: Vec<String>,
        app_msgs: EventStream,
        node_msgs: EventStream,
        output: mpsc::Sender<NodeOutput>,
        log_storage: S,
    ) -> Self {
        let sent_length: HashMap<NodeId, u64> =
            peers.iter().map(|node| (node.clone(), 0 as u64)).collect();
        Raft {
            peers,
            output,
            log_storage,
            sent_length,
            own_id: node_id,
            election_timeout: 1000,
            events: futures::stream::select(app_msgs, node_msgs).boxed(),
            prev_log_index: 0,
            prev_log_term: 0,
        }
    }

    pub async fn act(&mut self) -> Result<(), std::io::Error> {
        // stm
        let mut state = NodeRaftState::default();
        while let Some(event) = self.events.next().await {
            if let Event::Msg(_) = event {
                info!("\x1b[31m{}\x1b[0m | event = {:?}", &state, event);
            }
            let (new_state, output) = self.tick(state, event, Instant::now());
            self.send_output(output).await;
            state = new_state
        }
        // todo: add proper error handling and join
        Ok(())
    }

    fn tick(
        &mut self,
        state: NodeRaftState,
        event: Event,
        now: Instant,
    ) -> (NodeRaftState, Vec<NodeOutput>) {
        match state {
            NodeRaftState::Leader(leader) => leader.act(self, event),
            NodeRaftState::Candidate(candidate) => candidate.act(self, event, now),
            NodeRaftState::Follower(follower) => follower.act(self, event, now),
        }
    }

    async fn send_output(self: &Self, output: Vec<NodeOutput>) {
        for out in output {
            // todo: consider using try_send
            // todo: handle err
            let _ = self.output.send(out).await;
        }
    }
}
