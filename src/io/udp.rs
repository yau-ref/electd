use super::event_stream;
use crate::conf;
use crate::raft::NodeOutput;
use crate::types::{Command, Event, NodeId, RaftMsg};
use futures::StreamExt;
use log::{debug, error, info};
use std::net::SocketAddr;
use std::net::ToSocketAddrs;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

pub struct Peer {
    pub id: NodeId,
    pub addr: SocketAddr,
}

pub fn node_udp_output<C: Command>(
    socket: Arc<UdpSocket>,
    peers: Vec<Peer>,
) -> (
    mpsc::Sender<NodeOutput<C>>,
    impl Future<Output = Result<(), std::io::Error>>,
) {
    let (node_output, node_output_stream) = event_stream::<NodeOutput<C>>();
    let out_hanlder = handle_node_output(socket, peers, node_output_stream);
    (node_output, out_hanlder)
}

async fn handle_node_output<C: Command>(
    socket: Arc<UdpSocket>,
    peers: Vec<Peer>,
    mut node_output_stream: ReceiverStream<NodeOutput<C>>,
) -> Result<(), std::io::Error> {
    while let Some(out) = node_output_stream.next().await {
        let (msg, targets) = match out {
            NodeOutput::All(msg) => (msg, peers.as_slice()),
            NodeOutput::One((node_id, msg)) => match peers.iter().find(|peer| peer.id == node_id) {
                Some(peer) => (msg, std::slice::from_ref(peer)),
                None => {
                    error!("Cannot send msg to unknown node {}", node_id);
                    continue;
                }
            },
        };
        // Serialize once, even when sending to all peers.
        // Only bytes are borrowed across `.await`: a `&RaftMsg<C>` there
        // would need `C: Sync` for this future to be Send.
        // todo: handle err
        let bytes = serde_json::to_vec(&msg).unwrap();
        for peer in targets {
            debug!("Sending msg {} to {}", msg, peer.addr);
            send_to_peer(&socket, &bytes, peer.addr).await;
        }
    }

    Ok(())
}

async fn send_to_peer(socket: &UdpSocket, bytes: &[u8], addr: SocketAddr) {
    socket
        .send_to(bytes, addr)
        .await
        .expect("msg should be sent");
}

pub fn node_events_stream<C: Command>(
    socket: Arc<UdpSocket>,
    shutdown: CancellationToken,
) -> (
    ReceiverStream<Event<C>>,
    impl Future<Output = Result<(), std::io::Error>>,
) {
    let (sender, node_msgs) = event_stream::<Event<C>>();
    let events_future = async move {
        shutdown
            .run_until_cancelled(route_node_events(sender, socket))
            .await
            .unwrap_or(Ok(()))
    };
    (node_msgs, events_future)
}

async fn route_node_events<C: Command>(
    sender: mpsc::Sender<Event<C>>,
    socket: Arc<UdpSocket>,
) -> Result<(), std::io::Error> {
    // todo: make buffer configurable
    let mut buf: [u8; 4096] = [0; 4096];
    while let Ok(len) = socket.recv(&mut buf).await {
        // todo: err handle
        let msg: RaftMsg<C> = serde_json::from_slice(&buf[..len]).unwrap();
        if sender.send(Event::Msg(msg)).await.is_err() {
            // nobody reads the messages anymore
            break;
        }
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
