mod candidate;
mod follower;
mod leader;

use crate::stm::NodeRaftState::{self, Leader};
use crate::types::Event::Tick;
use crate::{conf, types::*};
use futures::FutureExt;
use futures::{Stream, StreamExt, stream::BoxStream};
use log::{error, info};
use rand::{self, RngExt};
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
const ELECTION_TIMEOUT_MIN_MILLIS: usize = 1500; // 150ms in the paper
const ELECTION_TIMEOUT_MAX_MILLIS: usize = 3000; // 300ms in the paper
const HEARTBEAT_MILLIS: u64 = 300; // supposed to be /10 of election timeout

struct Node {
    id: NodeId,
    addr: SocketAddr,
    last_seen: Instant,
    leader: bool,
}

pub struct Raft {
    socket: Arc<UdpSocket>,
    nodes: Vec<Node>,
    entries: Entries,
    own_id: NodeId,
    election_timeout: usize,
}

fn tick_stream() -> IntervalStream {
    let interval = interval(Duration::from_millis(HEARTBEAT_MILLIS));
    IntervalStream::new(interval)
}

pub type EventStream = BoxStream<'static, Event>;

pub fn event_stream<S: Send>() -> (mpsc::Sender<Event>, ReceiverStream<Event>) {
    let (sender, receiver) = mpsc::channel(128);
    (sender, ReceiverStream::new(receiver))
}

async fn node_events(sender: mpsc::Sender<Event>, socket: Arc<UdpSocket>) {
    let mut buf: [u8; 4096] = [0; 4096];
    while let Ok(len) = socket.recv(&mut buf).await {
        let data = String::from_utf8(buf[..len].to_vec()).unwrap();
        println!("XXX Recv {}", data);
        let event: Event = Event::Msg(RaftMsg::VoteResponse {
            term: 0,
            granted: false,
        });
        sender.send(event).await;
    }
}

pub fn parse_node_addr(node_address: &String) -> SocketAddr {
    // todo: make it better
    node_address
        .to_socket_addrs()
        .expect("parsed result")
        .next()
        .unwrap()
}

impl Raft {
    pub async fn new(cfg: &crate::conf::ElectdConfig) -> Self {
        let now = Instant::now();
        let nodes: Vec<Node> = cfg
            .nodes
            .iter()
            .filter(|(node_id, _)| **node_id != cfg.id)
            .map(|(node_id, node_address)| Node {
                id: node_id.clone(),
                addr: parse_node_addr(node_address),
                last_seen: now,
                leader: false,
            })
            .collect();

        let this_node_addr = cfg
            .nodes
            .get(&cfg.id)
            .expect("node id should be in the list of nodes");

        let udp = tokio::net::UdpSocket::bind(this_node_addr).await.unwrap();
        info!("UDP socket bound to {}", udp.local_addr().unwrap());

        Raft {
            own_id: cfg.id.clone(),
            socket: Arc::new(udp),
            nodes: nodes,
            entries: Entries {
                entries: vec!["hi".to_string()],
            },
            election_timeout: rand::random_range(
                ELECTION_TIMEOUT_MIN_MILLIS..=ELECTION_TIMEOUT_MAX_MILLIS,
            ),
        }
    }

    /// `app_msgs` - a stream of messages from the application.
    pub async fn act(&mut self, app_msgs: EventStream) -> Result<(), std::io::Error> {
        let ticks = tick_stream().map(|_| Event::Tick);

        let (sender, node_msgs): (mpsc::Sender<Event>, ReceiverStream<Event>) =
            event_stream::<RaftMsg>();

        let nd_events = node_events(sender, self.socket.clone());
        // todo: make proper join and error handling - if this or the main processing loop
        // crashes both of them should be gracefully shutdown
        let nd_events_join_hanlder = tokio::spawn(nd_events);

        // todo: select all?
        let mut events =
            futures::stream::select(ticks, futures::stream::select(app_msgs, node_msgs));

        // stm
        let mut state = NodeRaftState::default();
        while let Some(event) = events.next().await {
            if let Event::Msg(_) = event {
                info!("\x1b[31m{}\x1b[0m | event = {:?}", &state, event);
            }
            state = match state {
                NodeRaftState::Leader { term } => self.act_leader(term, event).await,
                NodeRaftState::Candidate {
                    term,
                    votes_received,
                    election_started,
                } => {
                    self.act_candidate(term, votes_received, election_started, event)
                        .await
                }
                NodeRaftState::Follower {
                    term,
                    last_heartbeat,
                    leader_id,
                    voted_for,
                } => {
                    self.act_follower(term, last_heartbeat, leader_id, voted_for, event)
                        .await
                }
            }
        }

        // todo: add proper error handling and join
        nd_events_join_hanlder
            .await
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::Other, err))
    }

    fn become_follower(
        &self,
        term: Term,
        last_heartbeat: Instant,
        leader_id: Option<NodeId>,
        voted_for: Option<(Term, NodeId)>,
    ) -> NodeRaftState {
        NodeRaftState::Follower {
            term,
            last_heartbeat,
            leader_id,
            voted_for,
        }
    }

    fn become_candidate(
        &self,
        term: Term,
        votes_received: usize,
        election_started: Instant,
    ) -> NodeRaftState {
        NodeRaftState::Candidate {
            term: term,
            votes_received: votes_received,
            election_started: election_started,
        }
    }

    fn become_leader(&self, term: Term) -> NodeRaftState {
        NodeRaftState::Leader { term: term }
    }

    // todo: refactor them
    async fn send_one(self: &Self, node: &Node, msg: RaftMsg) {
        let msg_text = format!("{}", msg);
        info!("Sending msg {} to {}", msg_text, node.addr);
        self.socket
            .send_to(msg_text.as_bytes(), node.addr)
            .await
            .expect("msg should be sent");
    }

    async fn send(self: &Self, nodes: &Vec<Node>, msg: RaftMsg) {
        let msg_text = format!("{}", msg);
        for node in nodes {
            info!("Sending msg {} to {}", msg_text, node.addr);
            self.socket
                .send_to(msg_text.as_bytes(), node.addr)
                .await
                .expect("msg should be sent");
        }
    }

    fn node(self: &Self, node_id: &NodeId) -> Option<&Node> {
        self.nodes.iter().find(|node| node.id == *node_id)
    }
}
