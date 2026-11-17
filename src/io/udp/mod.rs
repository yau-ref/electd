mod input;
mod output;

pub use input::node_events_stream;
pub use output::node_udp_output;

use crate::conf;
use crate::types::NodeId;
use log::info;
use std::net::SocketAddr;
use std::net::ToSocketAddrs;
use tokio::net::UdpSocket;

pub struct Peer {
    pub id: NodeId,
    pub addr: SocketAddr,
}

// todo: move it somewhere from udp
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
