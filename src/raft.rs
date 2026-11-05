use crate::stm::NodeRaftState;
use futures::{Stream, StreamExt, stream::BoxStream};
use log::{error, info};
use std::fmt::Debug;
use std::net::SocketAddr;
use std::net::ToSocketAddrs;
use std::time::Instant;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time::{Duration, interval};
use tokio_stream::wrappers::{IntervalStream, ReceiverStream};

type Term = usize;
type Cmd = String;
type NodeId = String

const DEFAULT_INTERVAL_MILLIS: u64 = 2000;

#[derive(Debug)]
pub enum Event<Context> {
    Tick,
    Msg(Context),
}

enum RaftMsg<'a> {
    VoteRequest,
    VoteResponse,

    AppendRequest {
        leader_id: NodeId,
        current_term: Term,
        prefix_len: usize,
        prefix_term: Term,
        commit_length: usize,
        suffix: &'a [Cmd],
    },
    AppendResponse {
      term:  Term,
      accepted: bool
    }
}

struct Node {
    addr: SocketAddr,
    last_seen: Instant,
    leader: bool,
}

struct State {
    node_state: NodeRaftState,
    socket: UdpSocket,
    nodes: Vec<Node>,
    term: i32,
}

fn tick_stream() -> IntervalStream {
    let interval = interval(Duration::from_millis(DEFAULT_INTERVAL_MILLIS));
    IntervalStream::new(interval)
}

pub type EventStream = BoxStream<'static, Event<()>>;

pub fn event_stream<S: Send>() -> (mpsc::Sender<Event<S>>, ReceiverStream<Event<S>>) {
    let (sender, receiver) = mpsc::channel(128);
    (sender, ReceiverStream::new(receiver))
}

pub async fn act<Context, Events>(
    msgs: Events,
    cfg: &crate::conf::ElectdConfig,
) -> Result<(), std::io::Error>
where
    Context: Debug,
    Events: Stream<Item = Event<Context>> + Unpin,
{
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

    let mut state = State {
        node_state: NodeRaftState::Follower,
        socket: udp,
        nodes: nodes,
        term: 0,
    };

    // let mut buf = [0; 1024];
    info!(
        "UDP socket bound to {}",
        &state.socket.local_addr().unwrap()
    );
    // loop {
    // let (len, _) = udp.recv_from(&mut buf).await.unwrap();
    // let msg = String::from_utf8(buf[0..len].to_vec()).unwrap();
    // println!("msg = {}", &msg);
    // for node in &nodes {
    //     info!("Sending msg {:?} to {:?}", msg, node.addr);
    //     let res = udp.send_to(&buf[0..len], node.addr).await;
    //     info!("Err sending = {:?}", res);
    // }
    // }

    let ticks = tick_stream().map(|_| Event::Tick);
    let mut events = futures::stream::select(ticks, msgs);
    while let Some(event) = events.next().await {
        println!("Event = {:?}", event);
        match state.node_state {
            NodeRaftState::Leader => todo!(),
            NodeRaftState::Candidate { term } => todo!(),
            NodeRaftState::Follower => act_follower(&mut state, event).await,
        }
    }
    // todo: add proper error handling
    Ok(())
}



async fn act_leader<Context>(state: &mut State, event: Event<Context>)
where
    Context: Debug,
{

    match event {
        Event::Tick => {

            RaftMsg::
            send(&state.socket, &state.nodes, ALIVE_MSG.to_string()).await
        }
        Event::Msg(_) => todo!(),
    }

}

// todo:
// VoteRequest(candidate id, candidate term, num log entries of candidate, candidate's log term)
// when new vote comes we check candidate term with the current one and assign the new one (even though election is not yet completed)
//

// todo: election timer
// heartbeat timeout
async fn act_follower<Context>(state: &mut State, event: Event<Context>)
where
    Context: Debug,
{
    match event {
        Event::Tick => {
            // todo: check if leader is still valid
            let leader = state.nodes.iter_mut().find(|x| x.leader);
            if let Some(leader) = leader {
                if leader.last_seen + Duration::from_secs(30) > Instant::now() {
                    // todo: init election
                }
            }

            send(&state.socket, &state.nodes, ALIVE_MSG.to_string()).await
        }
        Event::Msg(msg) => {
            // todo: impl
            // msg can be:
            //  - tick from other node => update last_seen of the node
            //  - candidate => elect and send confirmation
            //  - election confirmation => ok

            format!("{:?}", msg);
        }
    }
}

async fn send(socket: &UdpSocket, nodes: &Vec<Node>, msg_text: String) {
    for node in nodes {
        info!("Sending msg {:?} to {:?}", msg_text, node.addr);
        let res = socket.send_to(msg_text.as_bytes(), node.addr).await;
        info!("Sent = {:?}", res)
    }
}
