use crate::conf::ElectdConfig;
use crate::io::udp::Peer;
use crate::types::NodeId;
use std::net::SocketAddr;
use std::net::ToSocketAddrs;

/// all nodes except this one.
pub fn peers(cfg: &ElectdConfig) -> Vec<Peer> {
    cfg.nodes
        .iter()
        .filter(|(node_id, _)| **node_id != cfg.id)
        .map(|(node_id, node_address)| Peer {
            id: NodeId::from(node_id.as_str()),
            addr: parse_node_addr(node_address),
        })
        .collect()
}

pub fn parse_node_addr(node_address: &String) -> SocketAddr {
    // todo: make it better
    node_address
        .to_socket_addrs()
        .expect("parsed result")
        .next()
        .unwrap()
}
