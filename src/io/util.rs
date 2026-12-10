use std::net::SocketAddr;
use std::net::ToSocketAddrs;

#[derive(Debug, thiserror::Error)]
pub enum AddrError {
    #[error("cannot resolve address {addr}: {source}")]
    Resolve {
        addr: String,
        source: std::io::Error,
    },
    #[error("address {0} resolves to no socket address")]
    NoSocketAddr(String),
}

pub fn parse_node_addr(node_address: &str) -> Result<SocketAddr, AddrError> {
    node_address
        .to_socket_addrs()
        .map_err(|source| AddrError::Resolve {
            addr: node_address.to_string(),
            source,
        })?
        .next()
        .ok_or_else(|| AddrError::NoSocketAddr(node_address.to_string()))
}
