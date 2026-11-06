use crate::stm::NodeRaftState;
use crate::types::*;
use futures::{Stream, StreamExt, stream::BoxStream};
use log::{error, info};
use std::net::SocketAddr;
use std::net::ToSocketAddrs;
use std::time::Instant;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_stream::wrappers::{IntervalStream, ReceiverStream};

// random 150ms and 300ms
const DEFAULT_INTERVAL_MILLIS: u64 = 2000;

struct Node {
    addr: SocketAddr,
    last_seen: Instant,
    leader: bool,
}

pub struct Raft {
    socket: UdpSocket,
    nodes: Vec<Node>,
    term: u32,
    entries: Entries,

    behavior: Option<Box<dyn NodeBehavior>>,
}

trait NodeBehavior {
    fn act(self: Box<Self>, state: &mut Raft, event: Event) -> Box<dyn NodeBehavior>;
}

struct Follower {
    last_heartbeat: Instant,
    leader_id: Option<NodeId>,
}

impl NodeBehavior for Follower {
    fn act(self: Box<Self>, state: &mut Raft, event: Event) -> Box<dyn NodeBehavior> {
        todo!()
    }
}

struct Candidate {
    votes_received: usize,
}

struct Leader {
    next_index: Vec<u32>,
}

fn tick_stream() -> IntervalStream {
    let interval = interval(Duration::from_millis(DEFAULT_INTERVAL_MILLIS));
    IntervalStream::new(interval)
}

pub type EventStream = BoxStream<'static, Event>;

pub fn event_stream<S: Send>() -> (mpsc::Sender<Event>, ReceiverStream<Event>) {
    let (sender, receiver) = mpsc::channel(128);
    (sender, ReceiverStream::new(receiver))
}

impl Raft {
    pub async fn new(cfg: &crate::conf::ElectdConfig) -> Self {
        let now = Instant::now();
        let nodes: Vec<Node> = cfg
            .nodes
            .iter()
            .flat_map(|node_addr| node_addr.to_socket_addrs())
            .flatten()
            .map(|addr| Node {
                addr: addr,
                last_seen: now,
                leader: false,
            })
            .collect();

        let udp = tokio::net::UdpSocket::bind("127.0.0.1:8888").await.unwrap();
        // let mut buf = [0; 1024];
        info!("UDP socket bound to {}", udp.local_addr().unwrap());

        Raft {
            socket: udp,
            nodes: nodes,
            term: 0,
            entries: Entries {
                entries: vec!["hi".to_string()],
            },
            behavior: Some(Box::new(Follower {
                leader_id: None,
                last_heartbeat: Instant::now(),
            })),
        }
    }

    pub async fn act(&mut self, msgs: EventStream) -> Result<(), std::io::Error> {
        let ticks = tick_stream().map(|_| Event::Tick);
        let mut events = futures::stream::select(ticks, msgs);

        while let Some(event) = events.next().await {
            println!("Event = {:?}", event);
            let behavior = self.behavior.take().unwrap();
            self.behavior = Some(behavior.act(self, event));
        }
        // todo: add proper error handling
        Ok(())
    }

    // async fn act_leader<Context>(state: &mut State, event: Event<Context>)
    // where
    //     Context: Debug,
    // {
    //     match event {
    //         Event::Tick => {
    //             let append_request = RaftMsg::AppendRequest {
    //                 leader_id: "xxx".to_string(),
    //                 term: state.term,
    //                 prev_log_index: 0,
    //                 prev_log_term: state.term,
    //                 commit_index: 0,
    //                 entries: &state.entries.entries, // do not send all entries
    //             };
    //             send(&state.socket, &state.nodes, &append_request).await
    //         }
    //         Event::Msg(_) => todo!(),
    //     }
    // }

    // todo:
    // VoteRequest(candidate id, candidate term, num log entries of candidate, candidate's log term)
    // when new vote comes we check candidate term with the current one and assign the new one (even though election is not yet completed)
    //

    // todo: election timer
    // heartbeat timeout
    //     async fn act_follower<Context>(state: &mut State, event: Event<Context>)
    //     where
    //         Context: Debug,
    //     {
    //         match event {
    //             Event::Tick => {
    //                 // todo: check if leader is still valid
    //                 let leader = state.nodes.iter_mut().find(|x| x.leader);
    //                 if let Some(leader) = leader {
    //                     if leader.last_seen + Duration::from_secs(30) > Instant::now() {
    //                         // todo: init election
    //                     }
    //                 }
    //
    //                 // send(&state.socket, &state.nodes, "ack".to_string()).await
    //             }
    //             Event::Msg(msg) => {
    //                 // todo: impl
    //                 // msg can be:
    //                 //  - tick from other node => update last_seen of the node
    //                 //  - candidate => elect and send confirmation
    //                 //  - election confirmation => ok
    //
    //                 format!("{:?}", msg);
    //             }
    //         }
    //     }

    // async fn send<'a>(socket: &UdpSocket, nodes: &Vec<Node>, msg: &RaftMsg<'a>) {
    //     let msg_text = format!("{:?}", msg);
    //     for node in nodes {
    //         info!("Sending msg {:?} to {:?}", msg_text, node.addr);
    //         let res = socket.send_to(msg_text.as_bytes(), node.addr).await;
    //         info!("Sent = {:?}", res)
    //     }
    // }
}
