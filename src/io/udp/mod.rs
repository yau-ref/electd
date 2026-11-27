mod input;
mod output;

pub use input::node_events_stream;
pub use output::node_udp_output;

use super::Transport;
use crate::conf;
use crate::raft::{Command, NodeId, PeerChannels};
use futures::{FutureExt, StreamExt};
use log::info;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;

pub struct Peer {
    pub id: NodeId,
    pub addr: SocketAddr,
}

pub fn transport<C: Command>(socket: UdpSocket, peers: Vec<Peer>) -> Transport<C> {
    let socket = Arc::new(socket);
    let (inbox, recv_loop) = node_events_stream::<C>(socket.clone());
    let (outbox, send_loop) = node_udp_output::<C>(socket, peers);
    Transport {
        channels: PeerChannels {
            inbox: inbox.boxed(),
            outbox,
        },
        recv_loop: recv_loop.boxed(),
        send_loop: send_loop.boxed(),
    }
}

pub async fn node_socket(cfg: &conf::ElectdConfig) -> std::io::Result<UdpSocket> {
    let this_node_addr = cfg
        .nodes
        .get(&cfg.id)
        .expect("node id should be in the list of nodes");

    let udp = tokio::net::UdpSocket::bind(this_node_addr).await?;
    info!("UDP socket bound to {}", udp.local_addr()?);
    Ok(udp)
}
