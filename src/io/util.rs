use std::net::SocketAddr;
use std::net::ToSocketAddrs;

pub fn parse_node_addr(node_address: &str) -> SocketAddr {
    // todo: make it better
    node_address
        .to_socket_addrs()
        .expect("parsed result")
        .next()
        .expect("node address resolves to no socket address")
}
