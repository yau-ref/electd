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

pub struct Node {
    pub id: NodeId,
    pub addr: SocketAddr,
}

pub fn node_udp_output<C: Command>(
    socket: Arc<UdpSocket>,
    nodes: &Vec<Node>,
) -> (
    mpsc::Sender<NodeOutput<C>>,
    impl Future<Output = Result<(), std::io::Error>>,
) {
    let (node_output, node_output_stream) = event_stream::<NodeOutput<C>>();
    let out_hanlder = handle_node_output(socket, nodes, node_output_stream);
    (node_output, out_hanlder)
}

async fn handle_node_output<C: Command>(
    socket: Arc<UdpSocket>,
    nodes: &Vec<Node>,
    mut node_output_stream: ReceiverStream<NodeOutput<C>>,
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

async fn send_to_node<C: Command>(socket: &Arc<UdpSocket>, msg: &RaftMsg<C>, node: &Node) {
    debug!("Sending msg {} to {}", msg, node.addr);
    // todo: handle err
    let bytes = serde_json::to_vec(msg).unwrap();
    socket
        .send_to(bytes.as_slice(), node.addr)
        .await
        .expect("msg should be sent");
}

pub fn node_events_stream<C: Command>(
    socket: Arc<UdpSocket>,
) -> (
    ReceiverStream<Event<C>>,
    impl Future<Output = Result<(), std::io::Error>>,
) {
    let (sender, node_msgs) = event_stream::<Event<C>>();
    let events_future = node_events(sender, socket);
    (node_msgs, events_future)
}

async fn node_events<C: Command>(
    sender: mpsc::Sender<Event<C>>,
    socket: Arc<UdpSocket>,
) -> Result<(), std::io::Error> {
    let mut buf: [u8; 4096] = [0; 4096];
    // todo: consider using tokio_util::sync::CancellationToken to graceful shutdown and error handling
    while let Ok(len) = socket.recv(&mut buf).await {
        // todo: err handle
        let msg: RaftMsg<C> = serde_json::from_slice(&buf[..len]).unwrap();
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
